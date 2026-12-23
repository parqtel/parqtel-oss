//! Opening a block: the footer cache and the indexes lifted out of a footer.

use crate::error::{Error, Result};
use crate::storage::block_source::BlockSource;
use crate::storage::log_index::{LogIndexTable, LogSkipIndex, LOG_INDEX_FOOTER_KEY};
use crate::storage::series_index::{SeriesIndex, SeriesTable, SERIES_INDEX_FOOTER_KEY};
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::file::metadata::PageIndexPolicy;
use parquet::file::metadata::ParquetMetaData;
use std::collections::HashMap;
use std::sync::{Arc, Weak};

/// A block's parsed footer is cached apart from the indexes lifted out of it.
///
/// Block files are immutable once renamed into place, so neither goes stale for
/// a given (path, length, mtime). Re-reading and re-decoding a footer for every
/// block of every query was a fixed cost paid before any data moved, and the
/// series table is costlier still to rebuild (JSON parse, label interning,
/// postings), so both are parsed once and shared.
///
/// They have separate byte budgets because they differ by orders of magnitude: a
/// footer is kilobytes, the index of a 280 K-series block tens of megabytes. One
/// shared budget let a handful of indexes push every hot footer out.
type BlockKey = (std::path::PathBuf, u64, i128);

/// The queryable indexes of one block; either is `None` when the block has none
/// or its copy was unreadable.
#[derive(Clone, Default)]
struct IndexParts {
    series: Option<Arc<SeriesIndex>>,
    log_index: Option<Arc<LogSkipIndex>>,
}

impl IndexParts {
    fn approx_bytes(&self) -> usize {
        self.series.as_ref().map_or(0, |s| s.approx_bytes())
            + self.log_index.as_ref().map_or(0, |s| s.approx_bytes())
    }
}

/// Smallest charge for a cache entry, so entries that cost nothing (a block with
/// no index) still count against the budget and cannot pile up unbounded.
const MIN_ENTRY_BYTES: usize = 64;

struct Slot<V> {
    value: V,
    bytes: usize,
    used: u64,
}

/// A byte-budgeted LRU keyed by block identity.
struct Lru<V> {
    entries: HashMap<BlockKey, Slot<V>>,
    bytes: usize,
    budget_bytes: usize,
    started: bool,
    configured: bool,
    tick: u64,
}

impl<V: Clone> Lru<V> {
    fn new(budget_bytes: usize) -> Self {
        Self {
            entries: HashMap::new(),
            bytes: 0,
            budget_bytes,
            started: false,
            configured: false,
            tick: 0,
        }
    }

    fn get(&mut self, key: &BlockKey) -> Option<V> {
        self.started = true;
        self.tick += 1;
        let tick = self.tick;
        self.entries.get_mut(key).map(|slot| {
            slot.used = tick;
            slot.value.clone()
        })
    }

    /// Inserts `value`, evicting the least recently used entries until the cache
    /// is back under budget. An entry larger than the whole budget is not kept.
    fn insert(&mut self, key: BlockKey, value: V, bytes: usize) {
        self.started = true;
        let bytes = bytes.max(MIN_ENTRY_BYTES);
        if bytes > self.budget_bytes {
            return;
        }
        self.tick += 1;
        let used = self.tick;
        if let Some(old) = self.entries.insert(key, Slot { value, bytes, used }) {
            self.bytes -= old.bytes;
        }
        self.bytes += bytes;
        if self.bytes <= self.budget_bytes {
            return;
        }
        // Drop the least recently used until a quarter of the budget is free, so
        // eviction is not triggered again by the very next insert.
        let mut by_age: Vec<(u64, BlockKey)> = self
            .entries
            .iter()
            .map(|(k, e)| (e.used, k.clone()))
            .collect();
        by_age.sort_unstable_by_key(|(used, _)| *used);
        let target = self.budget_bytes / 4 * 3;
        for (_, k) in by_age {
            if self.bytes <= target {
                break;
            }
            if let Some(e) = self.entries.remove(&k) {
                self.bytes -= e.bytes;
            }
        }
    }
}

const LOAD_LOCK_CLEANUP_THRESHOLD: usize = 1024;

fn footer_cache() -> &'static std::sync::Mutex<Lru<Arc<ParquetMetaData>>> {
    static CACHE: std::sync::OnceLock<std::sync::Mutex<Lru<Arc<ParquetMetaData>>>> =
        std::sync::OnceLock::new();
    CACHE.get_or_init(|| {
        std::sync::Mutex::new(Lru::new(
            crate::config::QueryConfig::DEFAULT_FOOTER_CACHE_BYTES,
        ))
    })
}

fn index_cache() -> &'static std::sync::Mutex<Lru<IndexParts>> {
    static CACHE: std::sync::OnceLock<std::sync::Mutex<Lru<IndexParts>>> =
        std::sync::OnceLock::new();
    CACHE.get_or_init(|| {
        std::sync::Mutex::new(Lru::new(
            crate::config::QueryConfig::DEFAULT_INDEX_CACHE_BYTES,
        ))
    })
}

fn configure_budget<V: Clone>(
    cache: &std::sync::Mutex<Lru<V>>,
    name: &'static str,
    bytes: usize,
) -> std::result::Result<(), &'static str> {
    if bytes == 0 {
        return Err(match name {
            "footer" => "footer cache budget must be greater than 0",
            _ => "index cache budget must be greater than 0",
        });
    }
    let mut cache = cache.lock().unwrap_or_else(|e| e.into_inner());
    if cache.configured {
        return Err(match name {
            "footer" => "footer cache budget is already configured",
            _ => "index cache budget is already configured",
        });
    }
    if cache.started {
        return Err(match name {
            "footer" => "footer cache budget must be configured before the first scan",
            _ => "index cache budget must be configured before the first scan",
        });
    }
    cache.budget_bytes = bytes;
    cache.configured = true;
    Ok(())
}

pub(super) fn configure_footer_cache_budget(bytes: usize) -> std::result::Result<(), &'static str> {
    configure_budget(footer_cache(), "footer", bytes)
}

pub(super) fn configure_index_cache_budget(bytes: usize) -> std::result::Result<(), &'static str> {
    configure_budget(index_cache(), "index", bytes)
}

fn block_load_locks() -> &'static std::sync::Mutex<HashMap<BlockKey, Weak<std::sync::Mutex<()>>>> {
    static LOCKS: std::sync::OnceLock<
        std::sync::Mutex<HashMap<BlockKey, Weak<std::sync::Mutex<()>>>>,
    > = std::sync::OnceLock::new();
    LOCKS.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

fn block_load_lock(key: &BlockKey) -> Arc<std::sync::Mutex<()>> {
    let mut locks = block_load_locks().lock().unwrap_or_else(|e| e.into_inner());
    if locks.len() >= LOAD_LOCK_CLEANUP_THRESHOLD {
        locks.retain(|_, lock| lock.strong_count() > 0);
    }
    if let Some(lock) = locks.get(key).and_then(Weak::upgrade) {
        return lock;
    }
    let lock = Arc::new(std::sync::Mutex::new(()));
    locks.insert(key.clone(), Arc::downgrade(&lock));
    lock
}

fn cached_footer(key: &BlockKey) -> Option<Arc<ParquetMetaData>> {
    footer_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(key)
}

fn cached_indexes(key: &BlockKey) -> Option<IndexParts> {
    index_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(key)
}

pub(super) fn cached_bytes() -> usize {
    footer_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .bytes
}

pub(super) fn cache_budget_bytes() -> usize {
    footer_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .budget_bytes
}

pub(super) fn index_cached_bytes() -> usize {
    index_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .bytes
}

pub(super) fn index_cache_budget_bytes() -> usize {
    index_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .budget_bytes
}

/// Drops `path`'s parsed indexes from the index cache, leaving its footer.
#[cfg(test)]
#[allow(clippy::unwrap_used)]
pub(super) fn evict_indexes_for_test(path: &std::path::Path) {
    let metadata = std::fs::metadata(path).unwrap();
    let mtime = metadata
        .modified()
        .unwrap()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i128;
    let key = (path.to_path_buf(), metadata.len(), mtime);
    let mut cache = index_cache().lock().unwrap();
    if let Some(slot) = cache.entries.remove(&key) {
        cache.bytes -= slot.bytes;
    }
}

/// Whether `path`'s footer is already cached, decided by a `stat` alone.
///
/// The footer key is `(path, length, mtime)`, so a block that is already warm
/// can be recognised without opening it. The scan prefetch phase uses this to
/// stay out of the way of queries the cache already serves.
pub(super) fn footer_cached(path: &std::path::Path) -> bool {
    let Ok(metadata) = std::fs::metadata(path) else {
        return false;
    };
    let mtime = metadata
        .modified()
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map_or(0, |d| d.as_nanos() as i128);
    let key = (path.to_path_buf(), metadata.len(), mtime);
    footer_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .entries
        .contains_key(&key)
}

/// What a block file looked like when it was opened: its length. A plan that
/// outlives its open file keeps this, and reads the block again only if the file
/// still matches.
///
/// Length only, deliberately. A block's name carries a uuid and the object store
/// writes it with `PutMode::Create`, so one path never holds different content:
/// the signal that a block was retired is that the path is gone. The
/// modification time is no signal of change. A reader's cache file is evicted and
/// refilled under pressure, which gives the same bytes a new mtime; keying on it
/// would report a block that never changed as changed, on every attempt, for a
/// reader with a small cache. A length mismatch still catches a path that was
/// rewritten as a different file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct BlockStamp {
    len: u64,
}

impl BlockStamp {
    fn of(source: &BlockSource) -> Option<Self> {
        match source {
            BlockSource::Local(file) => file.metadata().ok().map(|m| Self { len: m.len() }),
            BlockSource::Remote(_) => Some(Self {
                len: parquet::file::reader::Length::len(source),
            }),
        }
    }
}

/// A block opened for reading.
pub(super) struct OpenedBlock {
    /// Identity of the file as opened; `None` when the file could not be stat-ed.
    pub(super) stamp: Option<BlockStamp>,
    pub(super) source: BlockSource,
    pub(super) meta: ArrowReaderMetadata,
    /// The block's series table, when it has a valid one.
    pub(super) series: Option<Arc<SeriesIndex>>,
    /// The block's log skip index, when it has a valid one.
    pub(super) log_index: Option<Arc<LogSkipIndex>>,
}

/// A block's footer and the indexes lifted out of it.
struct LoadedBlock {
    meta: Arc<ParquetMetaData>,
    indexes: IndexParts,
}

/// Parses the footer of `file`, lifting its series table or log index out.
///
/// Either can be megabytes of text. It is parsed into its queryable form and then
/// **removed from the cached footer**, so the text is not held a second time next
/// to the structure built from it. An index that does not parse, or that does not
/// account for exactly the file's rows, is dropped (and logged): the block is then
/// scanned without it.
fn load_block(file: &BlockSource) -> Result<LoadedBlock> {
    let md = parquet::file::metadata::ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Optional)
        .parse_and_finish(file)
        .map_err(|e| Error::Parquet(e.to_string()))?;

    // The index is a raw region the footer points at, or (older blocks) the
    // footer text itself. A region that cannot be read or fails its checksum is
    // dropped like an unparsable index: the block is scanned without it.
    let read = |key: &str| match crate::storage::index_text(file, &md, key) {
        Ok(text) => text,
        Err(e) => {
            tracing::warn!("unreadable {key} region, scanning without it: {e}");
            None
        }
    };
    let (series_text, log_text) = (read(SERIES_INDEX_FOOTER_KEY), read(LOG_INDEX_FOOTER_KEY));
    if series_text.is_none() && log_text.is_none() {
        return Ok(LoadedBlock {
            meta: Arc::new(md),
            indexes: IndexParts::default(),
        });
    }
    let rows = md.file_metadata().num_rows().max(0) as u64;

    let series = series_text.and_then(|text| {
        match SeriesTable::from_footer_value(&text).and_then(SeriesIndex::from_owned_table) {
            // The table must account for every row, or it describes some other file.
            Ok(idx) if idx.total_rows() == rows => Some(Arc::new(idx)),
            Ok(_) => {
                tracing::warn!("series table disagrees with the block's row count; ignoring it");
                None
            }
            Err(e) => {
                tracing::warn!("unreadable series table, scanning without it: {e}");
                None
            }
        }
    });
    let log_index = log_text.and_then(|text| {
        match LogIndexTable::from_footer_value(&text).and_then(|t| LogSkipIndex::from_table(&t)) {
            Ok(idx) if idx.rows() == rows => Some(Arc::new(idx)),
            Ok(_) => {
                tracing::warn!("log index disagrees with the block's row count; ignoring it");
                None
            }
            Err(e) => {
                tracing::warn!("unreadable log index, scanning without it: {e}");
                None
            }
        }
    });

    // Rebuild the footer without the index text.
    let fm = md.file_metadata();
    let kept: Vec<_> = fm
        .key_value_metadata()
        .map(|kv| {
            kv.iter()
                .filter(|k| k.key != SERIES_INDEX_FOOTER_KEY && k.key != LOG_INDEX_FOOTER_KEY)
                .cloned()
                .collect()
        })
        .unwrap_or_default();
    let stripped = parquet::file::metadata::FileMetaData::new(
        fm.version(),
        fm.num_rows(),
        fm.created_by().map(str::to_string),
        Some(kept),
        fm.schema_descr_ptr(),
        fm.column_orders().cloned(),
    );
    let mut builder = md.into_builder();
    let row_groups = builder.take_row_groups();
    let page_index = builder.take_page_index();
    let md = parquet::file::metadata::ParquetMetaDataBuilder::new(stripped)
        .set_row_groups(row_groups)
        .set_page_index(page_index)
        .build();
    Ok(LoadedBlock {
        meta: Arc::new(md),
        indexes: IndexParts { series, log_index },
    })
}

/// The footer and indexes of `key`'s block, from the caches where they are held
/// and from the file where one has been evicted.
///
/// An evicted index is rebuilt from the file without touching the footer entry,
/// so index churn never costs a footer its place.
fn cached_or_load(
    path: &std::path::Path,
    file: &BlockSource,
    key: &BlockKey,
) -> Result<(Arc<ParquetMetaData>, IndexParts)> {
    if let (Some(meta), Some(indexes)) = (cached_footer(key), cached_indexes(key)) {
        super::record_footer_cache_hit(path);
        return Ok((meta, indexes));
    }
    let lock = block_load_lock(key);
    let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
    let (meta, indexes) = (cached_footer(key), cached_indexes(key));
    if let (Some(meta), Some(indexes)) = (&meta, &indexes) {
        super::record_footer_cache_hit(path);
        return Ok((Arc::clone(meta), indexes.clone()));
    }
    if meta.is_some() {
        super::record_footer_cache_hit(path);
    } else {
        super::record_footer_cache_miss(path);
    }
    let started = std::time::Instant::now();
    let loaded = load_block(file)?;
    let index_bytes = loaded.indexes.approx_bytes();
    super::record_footer_load(path, started.elapsed(), index_bytes);
    tracing::debug!(
        path = ?path,
        index_estimated_bytes = index_bytes,
        load_ms = started.elapsed().as_millis(),
        "block footer cache miss"
    );
    index_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(key.clone(), loaded.indexes.clone(), index_bytes);
    // A footer already cached stays the one in use (and keeps its place).
    if let Some(meta) = meta {
        return Ok((meta, loaded.indexes));
    }
    let bytes = loaded.meta.memory_size();
    footer_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(key.clone(), Arc::clone(&loaded.meta), bytes);
    Ok((loaded.meta, loaded.indexes))
}

/// Opens a block and returns its reader metadata, or `None` if the file is gone.
///
/// A legacy `labels` column is requested as a dictionary: every row of a series
/// carries the same JSON text, and Parquet already stores it dictionary-encoded,
/// so this hands the reader's dictionary straight through instead of expanding
/// one string per row. New indexed blocks omit the column. Falls back to the
/// file's own schema if the override is not accepted.
pub(super) fn open_block(path: &std::path::Path, size_hint: u64) -> Result<Option<OpenedBlock>> {
    let file = match crate::storage::block_store::open_source(path, size_hint) {
        Ok(f) => f,
        Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
            tracing::warn!("Block file not found, skipping: {:?}", path);
            return Ok(None);
        }
        Err(e) => return Err(e),
    };
    // Metadata is kept, not just the builder: bloom filters and the column
    // index live on it, and both prune row groups before any page is decoded.
    //
    // The page index is what makes column- and page-level pruning possible;
    // without it only row-group statistics exist. `Optional` rather than
    // `Required`, so a block without one (an older build's) is still readable.
    let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional);
    // A local file is identified by its length and mtime; a ranged block by its
    // length alone, since its path embeds a ULID and never changes content.
    let stamp = match &file {
        BlockSource::Local(f) => f.metadata().ok().map(|m| {
            let mtime = m
                .modified()
                .ok()
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map_or(0, |d| d.as_nanos() as i128);
            (m.len(), mtime)
        }),
        BlockSource::Remote(_) => Some((parquet::file::reader::Length::len(&file), 0)),
    };
    let key = stamp.map(|(len, mtime)| (path.to_path_buf(), len, mtime));

    let loaded = match key.as_ref() {
        Some(k) => cached_or_load(path, &file, k),
        None => {
            super::record_footer_cache_miss(path);
            load_block(&file).map(|loaded| (loaded.meta, loaded.indexes))
        }
    };
    let (parsed, indexes) = match loaded {
        Ok(loaded) => loaded,
        // A ranged block whose object is gone reads as missing, like a deleted
        // file: the catalog is stale, not the block corrupt.
        Err(_) if file.was_missing() => {
            tracing::warn!("Block object not found, skipping: {:?}", path);
            return Ok(None);
        }
        Err(e) => return Err(e),
    };
    let IndexParts { series, log_index } = indexes;
    let base = ArrowReaderMetadata::try_new(parsed, options.clone())
        .map_err(|e| Error::Parquet(e.to_string()))?;

    let meta = match dictionary_labels_schema(base.schema()) {
        Some(schema) => {
            ArrowReaderMetadata::try_new(Arc::clone(base.metadata()), options.with_schema(schema))
                .unwrap_or(base)
        }
        None => base,
    };
    Ok(Some(OpenedBlock {
        stamp: BlockStamp::of(&file),
        source: file,
        meta,
        series,
        log_index,
    }))
}

/// `schema` with the `labels` column typed as `Dictionary(Int32, Utf8)`.
fn dictionary_labels_schema(schema: &arrow_schema::SchemaRef) -> Option<arrow_schema::SchemaRef> {
    use arrow_schema::DataType;
    let idx = schema.index_of("labels").ok()?;
    let field = schema.field(idx);
    if field.data_type() != &DataType::Utf8 {
        return None;
    }
    let mut fields: Vec<arrow_schema::FieldRef> = schema.fields().iter().cloned().collect();
    fields[idx] = Arc::new(field.as_ref().clone().with_data_type(DataType::Dictionary(
        Box::new(DataType::Int32),
        Box::new(DataType::Utf8),
    )));
    Some(Arc::new(arrow_schema::Schema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    )))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::*;

    fn test_key(name: &str) -> BlockKey {
        (name.into(), 0, 0)
    }

    #[test]
    fn cache_respects_budget_and_evicts_lru_entries() {
        let mut cache: Lru<u8> = Lru::new(8 * MIN_ENTRY_BYTES);
        cache.insert(test_key("oldest"), 0, 3 * MIN_ENTRY_BYTES);
        cache.insert(test_key("newer"), 0, 3 * MIN_ENTRY_BYTES);
        assert!(cache.get(&test_key("oldest")).is_some());
        cache.insert(test_key("newest"), 0, 3 * MIN_ENTRY_BYTES);

        assert_eq!(cache.bytes, 6 * MIN_ENTRY_BYTES);
        assert!(cache.entries.contains_key(&test_key("oldest")));
        assert!(!cache.entries.contains_key(&test_key("newer")));
        assert!(cache.entries.contains_key(&test_key("newest")));
    }

    #[test]
    fn cache_does_not_keep_oversized_entries() {
        let mut cache: Lru<u8> = Lru::new(8 * MIN_ENTRY_BYTES);
        cache.insert(test_key("oversized"), 0, 9 * MIN_ENTRY_BYTES);

        assert!(cache.entries.is_empty());
        assert_eq!(cache.bytes, 0);
    }

    #[test]
    fn free_entries_still_count_against_the_budget() {
        let mut cache: Lru<u8> = Lru::new(2 * MIN_ENTRY_BYTES);
        for i in 0..10 {
            cache.insert(test_key(&i.to_string()), 0, 0);
        }
        assert!(cache.entries.len() <= 2);
        assert!(cache.bytes <= 2 * MIN_ENTRY_BYTES);
    }

    #[test]
    fn concurrent_misses_for_one_block_share_load_lock() {
        let dir = tempfile::tempdir().unwrap();
        let key = (dir.path().join("block.parquet"), 1, 1);
        let first = block_load_lock(&key);
        let second = block_load_lock(&key);
        assert!(Arc::ptr_eq(&first, &second));
    }
}
