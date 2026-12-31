use crate::error::{Error, Result};
use crate::models::storage::{BlockMetadata, SignalType};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

/// Per-field cap on the global label-value dictionary, matching the flush path.
const MAX_LABEL_VALUES_PER_FIELD: usize = 10_000;

/// The index's blocks: readable as a slice, changed only through [`BlockIndex`].
#[derive(Default, Clone)]
pub struct Blocks(Vec<BlockMetadata>);

impl std::ops::Deref for Blocks {
    type Target = [BlockMetadata];
    fn deref(&self) -> &[BlockMetadata] {
        &self.0
    }
}

impl<'a> IntoIterator for &'a Blocks {
    type Item = &'a BlockMetadata;
    type IntoIter = std::slice::Iter<'a, BlockMetadata>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

/// Label name -> distinct values, for autocomplete.
pub type LabelValueMap = BTreeMap<String, BTreeSet<String>>;

/// On-disk sidecar shape. The legacy shape was a bare array of blocks, each
/// carrying its own label values; it is still accepted by [`BlockIndex::load`].
#[derive(serde::Serialize)]
struct SidecarRef<'a> {
    blocks: &'a [BlockMetadata],
}

#[derive(serde::Deserialize)]
struct Sidecar {
    blocks: Vec<BlockMetadata>,
    #[serde(default)]
    label_values: LabelValueMap,
}

/// What the index holds for one service; see [`BlockIndex::dataset_stats`].
#[derive(Debug, Default, PartialEq, Eq)]
pub struct DatasetStats {
    pub blocks: usize,
    pub rows: usize,
    pub bytes: u64,
    pub newest_timestamp_ns: i64,
    pub metrics: BTreeSet<String>,
}

/// In-memory index of all Parquet blocks on disk.
///
/// Deliberately free of filesystem I/O. The index is read by every query
/// handler and written by the background index task, so persisting from inside
/// a mutation made every flush pay an O(total index size) serialise plus a
/// blocking `write` + `rename` **while holding the write lock**. The caller
/// now mutates in memory only and hands persistence to [`BlockIndexStore`],
/// which debounces it onto the blocking pool.
///
/// Label values are held once, in one capped dictionary, not per block: per
/// block they were ~85% of a 611 MB sidecar on uat-oman, re-serialised on every
/// persist, while readers only ever consulted the newest five blocks.
///
/// Ordering invariant: `blocks` is kept sorted by `start_timestamp_ns` after
/// every mutation, which [`Self::query`]'s binary search relies on.
pub struct BlockIndex {
    /// The blocks, ordered by start time. [`Blocks`] derefs to a slice and has no
    /// `DerefMut`, so callers read it as before but every change goes through a
    /// [`BlockIndex`] method that restores the ordering and `end_prefix_max`. A
    /// public `Vec` let callers drop k blocks and add k, leaving the prefix stale
    /// at the same length, which no length check can detect.
    pub blocks: Blocks,
    /// `end_prefix_max[i]` is the largest `end_timestamp_ns` among `blocks[..=i]`.
    /// It never decreases, so [`Self::query`] binary-searches it for the first
    /// block that can overlap.
    end_prefix_max: Vec<i64>,
    label_values: LabelValueMap,
    sidecar_path: PathBuf,
    label_values_path: PathBuf,
    /// File names of recently removed blocks, with when each left.
    departed: Vec<(std::time::Instant, String)>,
    /// File names the object catalog lists as retired, maybe never seen here.
    retired: Vec<String>,
    /// When the catalog read this index last caught up with was started.
    synced_at: Option<std::time::Instant>,
}

/// What a reader tells writers it already has, and how old that view is.
#[derive(Debug, Clone, Default)]
pub struct Listed {
    pub names: Vec<String>,
    pub synced_at: Option<std::time::Instant>,
}

static REMEMBER_SECS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(600);

/// Sizes how long this process remembers removed and merged-away block names:
/// twice as long as a writer on the same catalog interval keeps flushed rows,
/// and never under ten minutes.
// shortcut: the folding node's interval is used for every writer's rows.
pub fn set_catalog_interval(secs: u64) {
    let remember = secs.saturating_mul(6).max(600);
    REMEMBER_SECS.store(remember, std::sync::atomic::Ordering::Relaxed);
}

pub(crate) fn remember_secs() -> u64 {
    REMEMBER_SECS.load(std::sync::atomic::Ordering::Relaxed)
}

impl BlockIndex {
    /// Creates a new [BlockIndex] for the given data directory.
    pub fn new(data_dir: &Path) -> Self {
        Self {
            blocks: Blocks::default(),
            end_prefix_max: Vec::new(),
            label_values: LabelValueMap::new(),
            sidecar_path: data_dir.join("index.json"),
            label_values_path: data_dir.join("label_values.json"),
            departed: Vec::new(),
            retired: Vec::new(),
            synced_at: None,
        }
    }

    /// Loads the index from the JSON sidecar file.
    pub fn load(&mut self) -> Result<()> {
        if self.sidecar_path.exists() {
            let content = decode_sidecar(&fs::read(&self.sidecar_path)?)?;
            let legacy = content.trim_start().starts_with('[');
            self.load_serialized(&content)?;
            // The current format keeps the autocomplete dictionary in a
            // sibling file; legacy sidecars still carry it inline.
            if !legacy {
                if let Ok(values) = fs::read_to_string(&self.label_values_path) {
                    if let Ok(values) = serde_json::from_str::<LabelValueMap>(&values) {
                        self.label_values = values;
                    }
                }
            }
        }
        self.reindex();
        Ok(())
    }

    /// Serialises the label-value dictionary separately.
    pub fn serialize_label_values(&self) -> Result<String> {
        serde_json::to_string(&self.label_values).map_err(Error::Serde)
    }

    pub fn label_values_path(&self) -> &Path {
        &self.label_values_path
    }

    /// Path of the JSON sidecar this index persists to.
    pub fn sidecar_path(&self) -> &Path {
        &self.sidecar_path
    }

    /// Serialises the index payload. Pure CPU, no filesystem access, so it is
    /// safe to call while holding a lock — though a *read* lock is preferred.
    pub fn serialize(&self) -> Result<String> {
        self.serialize_with_capacity(0)
    }

    /// As [`Self::serialize`], into a buffer pre-sized to `capacity` bytes, so
    /// a large index is not reallocated (and briefly held twice) while it grows.
    pub fn serialize_with_capacity(&self, capacity: usize) -> Result<String> {
        let mut buf = Vec::with_capacity(capacity);
        let sidecar = SidecarRef {
            blocks: &self.blocks,
        };
        serde_json::to_writer(&mut buf, &sidecar).map_err(Error::Serde)?;
        String::from_utf8(buf).map_err(|e| Error::Internal(e.to_string()))
    }

    /// Size of the label-value sibling in bytes, 0 when absent.
    pub fn label_values_size_bytes(&self) -> u64 {
        fs::metadata(&self.label_values_path)
            .map(|m| m.len())
            .unwrap_or(0)
    }

    /// Restores a previously serialised payload, dropping the in-memory
    /// index. Accepts both the current object form and the legacy bare array,
    /// whose per-block label values are folded into the dictionary.
    pub fn load_serialized(&mut self, payload: &str) -> Result<()> {
        // Dispatch on the first character rather than an untagged enum: serde
        // would buffer the whole document to try each variant.
        let (mut blocks, label_values) = if payload.trim_start().starts_with('[') {
            let blocks: Vec<BlockMetadata> = serde_json::from_str(payload).map_err(Error::Serde)?;
            (blocks, LabelValueMap::new())
        } else {
            let sidecar: Sidecar = serde_json::from_str(payload).map_err(Error::Serde)?;
            (sidecar.blocks, sidecar.label_values)
        };
        self.label_values = label_values;
        // Oldest first, so the newest values survive the per-field cap.
        blocks.sort_by_key(|b| b.start_timestamp_ns);
        for block in &mut blocks {
            self.absorb_label_values(block);
        }
        self.blocks = Blocks(blocks);
        self.reindex();
        Ok(())
    }

    /// Keeps the blocks `keep` accepts. **Does not persist.**
    pub fn retain(&mut self, keep: impl FnMut(&BlockMetadata) -> bool) {
        self.blocks.0.retain(keep);
        self.reindex();
    }

    /// Re-sorts `blocks` by start time and rebuilds the end-time prefix maximum
    /// [`Self::query`] searches.
    fn reindex(&mut self) {
        self.blocks.0.sort_by_key(|b| b.start_timestamp_ns);
        self.end_prefix_max.clear();
        self.end_prefix_max.reserve(self.blocks.len());
        let mut max = i64::MIN;
        for block in &self.blocks {
            max = max.max(block.end_timestamp_ns);
            self.end_prefix_max.push(max);
        }
    }

    /// Moves a block's label values into the shared dictionary. A full field
    /// evicts an existing value so the newest values are always present.
    fn absorb_label_values(&mut self, meta: &mut BlockMetadata) {
        for (name, values) in std::mem::take(&mut meta.label_values) {
            let known = self.label_values.entry(name).or_default();
            for value in values {
                if known.len() >= MAX_LABEL_VALUES_PER_FIELD && !known.contains(&value) {
                    known.pop_first();
                }
                known.insert(value);
            }
        }
    }

    /// Known values of `label` across every block ever indexed, if any.
    // shortcut: values outlive the blocks that held them (bounded by the
    // per-field cap); rebuild from recent blocks if stale autocomplete matters.
    pub fn label_values(&self, label: &str) -> Option<&BTreeSet<String>> {
        self.label_values.get(label)
    }

    /// Adds a new block to the index. **Does not persist** — see
    /// [BlockIndexStore].
    ///
    /// The vector is sorted in place, which is what keeps [`Self::query`]'s
    /// start-ordered candidate bound correct. The sort is O(n log n) on an already sorted
    /// vector for all but the inserted element in practice; a bsearch insert
    /// would be marginal here and is left as a follow-up.
    pub fn add(&mut self, mut meta: BlockMetadata) {
        self.absorb_label_values(&mut meta);
        self.blocks.0.push(meta);
        self.reindex();
    }

    /// Removes a block from the index. **Does not persist.**
    pub fn remove(&mut self, path: &Path) {
        let kept = std::time::Duration::from_secs(remember_secs());
        self.departed.retain(|(at, _)| at.elapsed() < kept);
        if let Some(name) = path.file_name() {
            let name = name.to_string_lossy().into_owned();
            self.departed.push((std::time::Instant::now(), name));
        }
        self.blocks.0.retain(|b| b.path != path);
        self.reindex();
    }

    /// The names a reader tells writers it has: those of `blocks`, taken from
    /// this index, and of blocks removed lately, whose rows a merged block in
    /// `blocks` holds. Call it under the guard that listed `blocks`: a block
    /// added and removed later was never read.
    pub fn names_for(&self, blocks: &[BlockMetadata]) -> Listed {
        Listed {
            names: blocks
                .iter()
                .filter_map(|b| Some(b.path.file_name()?.to_string_lossy().into_owned()))
                .chain(self.departed.iter().map(|(_, name)| name.clone()))
                .chain(self.retired.iter().cloned())
                .collect(),
            synced_at: self.synced_at,
        }
    }

    /// Records that this index holds everything the catalog listed at `read_at`,
    /// and which blocks it lists as retired.
    pub fn synced(&mut self, read_at: std::time::Instant, retired: Vec<String>) {
        self.synced_at = Some(read_at);
        self.retired = retired;
    }

    /// Replaces a set of blocks with `new`, dropping any whose path is in
    /// `removed_paths`. Used by compaction and retention to publish a change
    /// in a single swap instead of many `retain` scans.
    pub fn replace(&mut self, removed_paths: &[PathBuf], new: Option<BlockMetadata>) {
        if !removed_paths.is_empty() {
            self.blocks.0.retain(|b| !removed_paths.contains(&b.path));
        }
        if let Some(mut meta) = new {
            self.absorb_label_values(&mut meta);
            self.blocks.0.push(meta);
        }
        self.reindex();
    }

    /// Finds blocks overlapping the inclusive range `[start_ns, end_ns]`,
    /// optionally filtered by metric name.
    ///
    /// Blocks are ordered by start time only, and end times are not monotonic in
    /// that order (a long block can end after later, shorter ones). The start
    /// order bounds the candidates above (`start <= end_ns`). The prefix maximum
    /// of the end times, which never decreases, bounds them below: no block before
    /// the first prefix maximum `>= start_ns` can reach the range. A query for
    /// the newest hour then visits that hour's blocks, not all of retention.
    pub fn query(
        &self,
        start_ns: i64,
        end_ns: i64,
        metric_name: Option<&str>,
    ) -> Vec<BlockMetadata> {
        let upper = self
            .blocks
            .partition_point(|b| b.start_timestamp_ns <= end_ns);
        let lower = self.end_prefix_max.partition_point(|&max| max < start_ns);
        self.blocks[lower.min(upper)..upper]
            .iter()
            .filter(|b| b.end_timestamp_ns >= start_ns)
            .filter(|b| {
                // An **empty** `metric_names` means "this block's metrics are not
                // known", not "it has none": a block recovered by `reconcile`
                // can only learn the min and max from its footer, so listing
                // just those two would make every other metric in the block
                // unfindable. Treating empty as unknown keeps the block
                // visible and only loses the name-based pruning until the block
                // is rewritten by compaction.
                metric_name
                    .as_ref()
                    .is_none_or(|n| b.metric_names.is_empty() || b.metric_names.contains(*n))
            })
            .cloned()
            .collect()
    }

    /// Number of blocks per signal type, for `/metrics` and `/api/v1/stats`.
    pub fn blocks_by_signal(&self) -> [usize; 3] {
        let mut counts = [0usize; 3];
        for b in &self.blocks {
            counts[b.signal_type.index()] += 1;
        }
        counts
    }

    /// Totals for the blocks that hold rows of `service`.
    ///
    /// `Err(n)` when `n` blocks have unknown membership (indexed before the
    /// field existed, adopted from a footer with no series table, or past the
    /// per-field cap): a count
    /// that skipped them would look exact and be low, so none is reported. It
    /// clears as compaction and retention replace those blocks.
    pub fn dataset_stats(&self, service: &str) -> std::result::Result<DatasetStats, usize> {
        let unknown = self.blocks.iter().filter(|b| b.services.is_none()).count();
        if unknown > 0 {
            return Err(unknown);
        }
        let mut stats = DatasetStats::default();
        for block in self
            .blocks
            .iter()
            .filter(|b| b.services.as_ref().is_some_and(|s| s.contains(service)))
        {
            stats.blocks += 1;
            stats.rows += block.row_count;
            stats.bytes += block.size_bytes;
            stats.newest_timestamp_ns = stats.newest_timestamp_ns.max(block.end_timestamp_ns);
            stats.metrics.extend(block.metric_names.iter().cloned());
        }
        Ok(stats)
    }

    pub fn total_blocks(&self) -> usize {
        self.blocks.len()
    }
    pub fn total_rows(&self) -> usize {
        self.blocks.iter().map(|b| b.row_count).sum()
    }
    pub fn total_bytes(&self) -> u64 {
        self.blocks.iter().map(|b| b.size_bytes).sum()
    }
    pub fn all_metrics(&self) -> HashSet<String> {
        let mut names = HashSet::new();
        for b in &self.blocks {
            names.extend(b.metric_names.iter().cloned());
        }
        names
    }

    pub fn all_labels(&self) -> HashSet<String> {
        let mut names = HashSet::new();
        for b in &self.blocks {
            names.extend(b.label_names.iter().cloned());
        }
        names
    }
}

/// Moves `signal`'s WAL commit point forward over blocks that are already on
/// disk, and returns it.
///
/// A block becomes durable (renamed, indexed) before the WAL commit that records
/// it, so a crash in between leaves rows both in a block and in the WAL. Each
/// block carries the WAL span it covers; following the chain of those spans from
/// the commit point finds that case, and replay then skips what the block holds.
/// Call after [`reconcile`], so blocks adopted from the directory count too.
pub fn advance_wal_commit(
    data_dir: &Path,
    signal: &str,
    index: &BlockIndex,
) -> crate::wal::WalPosition {
    let commit = crate::wal::read_commit(data_dir, signal);
    let ranges: Vec<(u64, u64)> = index.blocks.iter().filter_map(|b| b.wal_range).collect();
    let through = crate::wal::covered_through(commit, &ranges);
    if through > commit {
        match crate::wal::commit_position(data_dir, signal, through) {
            Ok(()) => tracing::warn!(
                signal,
                from = %commit,
                to = %through,
                "blocks already on disk cover part of the WAL; it will not be replayed again"
            ),
            Err(e) => tracing::warn!(signal, error = %e, "could not advance the WAL commit point"),
        }
    }
    through
}

/// What a reconcile pass found.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReconcileStats {
    /// Block files present on disk but absent from the index, adopted.
    pub adopted: usize,
    /// Index entries whose file no longer exists, dropped.
    pub dropped: usize,
    /// Footers actually read. Zero when the index already matched the disk,
    /// which is the normal case — the common path is one `read_dir`.
    pub scanned: usize,
    /// Files whose footer could not be read.
    pub unreadable: usize,
}

/// Whether a filename suggests it could hold `signal`.
///
/// A cheap pre-filter only. See the caller for why it is safe: the schema is
/// still checked before anything is adopted.
fn filename_may_hold_signal(path: &Path, signal: SignalType) -> bool {
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default();
    match signal {
        SignalType::Metrics => !(name.starts_with("logs_") || name.starts_with("traces_")),
        SignalType::Logs => name.starts_with("logs_"),
        SignalType::Traces => name.starts_with("traces_"),
    }
}

fn is_levelled_metric_block(path: &Path) -> bool {
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default();
    name.starts_with("m_n_")
        || name.starts_with("m_l1_")
        || name.starts_with("m_l2_")
        || name.starts_with("logs_l1_")
        || name.starts_with("logs_l2_")
        || name.starts_with("traces_l1_")
}

/// Identifies which signal a Parquet file holds, from its schema.
///
/// The data directory is shared by the metrics and trace writers, and relying
/// on the filename prefix to tell them apart would break on a rename or an older
/// naming scheme. Each schema has a column nothing else has, so the footer is
/// authoritative.
fn detect_signal(schema: &parquet::schema::types::SchemaDescriptor) -> Option<SignalType> {
    let names: Vec<&str> = schema.columns().iter().map(|c| c.name()).collect();
    // Order matters, and it is the reverse of what you would guess: the log
    // schema has a `span_id` column too (OTLP logs are correlated to spans), so
    // testing for `span_id` first classifies log blocks as traces. These are
    // each checked for a column only that signal's schema has:
    // `severity_text` only logs, `metric_kind` only metrics, `start_time_ns`
    // only traces (logs use `timestamp_ns`).
    if names.contains(&"severity_text") {
        Some(SignalType::Logs)
    } else if names.contains(&"metric_kind") {
        Some(SignalType::Metrics)
    } else if names.contains(&"start_time_ns") {
        Some(SignalType::Traces)
    } else {
        None
    }
}

/// Rebuilds missing index entries from the block files on disk, and drops
/// entries whose file has gone.
///
/// The sidecar is a cache of on-disk state, so any crash, restore-from-backup or
/// manual deletion can leave it disagreeing with the directory. Reading back only
/// from the sidecar means a lost index silently hides blocks that are present and
/// perfectly readable. This walks the difference in both directions.
///
/// Cost is one `read_dir` when the index already agrees with the disk, which is
/// the normal case; footers are parsed only for files the index does not know
/// about.
///
/// Two things cannot be recovered from a footer and come back empty:
///
/// - `label_names` / `label_values`. These are built at flush time and stored
///   only in the sidecar, so a recovered block loses its autocomplete entry
///   until it is rewritten by compaction. Queries are unaffected; only
///   `/api/v1/label/:name/values` degrades for that block.
/// - the set of `metric_names`. The column's min/max statistics describe a
///   *range*, not the names present, and `query` tests set membership — so
///   recording just those two would hide every other metric in the block.
///   Recovered blocks therefore carry an **empty** set, which `query` treats as
///   "unknown" so the block stays visible. Name-based pruning is lost until
///   compaction rewrites the block with a real flush-time index.
pub fn reconcile(index: &mut BlockIndex, signal: SignalType) -> Result<ReconcileStats> {
    let mut stats = ReconcileStats::default();
    let Some(dir) = index.sidecar_path().parent() else {
        return Ok(stats);
    };
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Ok(stats);
    };

    let mut on_disk: std::collections::HashSet<PathBuf> = std::collections::HashSet::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().is_some_and(|e| e == "parquet") {
            if path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with(".tmp_"))
            {
                continue;
            }
            on_disk.insert(path);
        }
    }

    // Compaction provenance makes a renamed output authoritative even if a
    // crash left its source files behind or the sidecar still lists them.
    let mut superseded = std::collections::HashSet::new();
    if matches!(
        signal,
        SignalType::Metrics | SignalType::Logs | SignalType::Traces
    ) {
        for path in on_disk.iter().filter(|path| is_levelled_metric_block(path)) {
            // The file is already on this node's disk (it came from the
            // directory listing), so read it directly: going through the block
            // store would fetch every levelled object from a bucket at startup,
            // and an unreachable bucket would silently drop the provenance
            // filter.
            match std::fs::File::open(path)
                .map_err(Error::Io)
                .and_then(|file| super::block_file::read_compacted_sources_from(&file))
            {
                Ok(sources) => superseded.extend(sources.into_iter().map(|name| dir.join(name))),
                Err(e) => {
                    tracing::warn!(path = ?path, error = %e, "cannot read compaction provenance")
                }
            }
        }
    }

    // Drop entries whose file is gone or was superseded by a complete output.
    let before = index.blocks.len();
    index.retain(|b| on_disk.contains(&b.path) && !superseded.contains(&b.path));
    stats.dropped = before - index.blocks.len();

    // Adopt files the index does not know about.
    let known: std::collections::HashSet<PathBuf> =
        index.blocks.iter().map(|b| b.path.clone()).collect();
    for path in on_disk {
        if known.contains(&path) || superseded.contains(&path) {
            continue;
        }
        // Cheap pre-filter before touching the file. Without it every startup
        // re-parses the footer of every *other* signal's blocks, since metrics
        // and traces share a directory. The filename is only a hint here; the
        // schema below remains the authority, so a wrong name can cause a block
        // to be missed (a lost recovery) but never a wrong adoption.
        if !filename_may_hold_signal(&path, signal) {
            continue;
        }
        stats.scanned += 1;
        match read_block_metadata(&path, signal) {
            Ok(Some(meta)) => {
                index.blocks.0.push(meta); // reindexed once after the loop
                stats.adopted += 1;
            }
            Ok(None) => {}
            Err(_) => stats.unreadable += 1,
        }
    }

    // `query` binary-searches on this ordering, so it must hold afterwards.
    index.reindex();
    Ok(stats)
}

/// Parses `{start}_{end}_{uuid}.parquet` and the `m_l0_`, `m_n_`, `m_l1_`,
/// `m_l2_`, `logs_` (and `logs_l1_`, `logs_l2_`) and `traces_` prefixed variants.
///
/// A last resort for a block whose timestamp statistics are missing, so a
/// recovered block is not left claiming a zero-width range.
fn timestamps_from_filename(path: &Path) -> Option<(i64, i64)> {
    let name = path.file_name()?.to_str()?;
    let stem = name.strip_suffix(".parquet")?;
    let stem = stem
        .strip_prefix("m_l0_")
        .or_else(|| stem.strip_prefix("m_n_"))
        .or_else(|| stem.strip_prefix("m_l1_"))
        .or_else(|| stem.strip_prefix("m_l2_"))
        .unwrap_or(stem);
    let stem = stem
        .strip_prefix("logs_")
        .or_else(|| stem.strip_prefix("traces_"))
        .unwrap_or(stem);
    let stem = stem
        .strip_prefix("l1_")
        .or_else(|| stem.strip_prefix("l2_"))
        .unwrap_or(stem);
    let mut parts = stem.split('_');
    let start = parts.next()?.parse().ok()?;
    let end = parts.next()?.parse().ok()?;
    Some((start, end))
}

/// Reads what a block's footer can tell us, or `None` if it is not this signal.
fn read_block_metadata(path: &Path, signal: SignalType) -> Result<Option<BlockMetadata>> {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let file = std::fs::File::open(path)?;
    let builder_file = file.try_clone()?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| crate::error::Error::Parquet(e.to_string()))?;
    let md = builder.metadata().clone();
    let schema = md.file_metadata().schema_descr();
    if detect_signal(schema) != Some(signal) {
        return Ok(None);
    }

    let size_bytes = std::fs::metadata(path).map(|m| m.len()).unwrap_or(0);
    let mut meta = BlockMetadata {
        path: path.to_path_buf(),
        start_timestamp_ns: 0,
        end_timestamp_ns: 0,
        // A single record batch per row group, so summing the row groups'
        // row counts is the file's row count.
        row_count: (0..md.num_row_groups())
            .map(|rg| md.row_group(rg).num_rows() as usize)
            .sum(),
        size_bytes,
        metric_names: HashSet::new(),
        label_names: HashSet::new(),
        label_values: Default::default(),
        // Filled from the series table below when the footer has one.
        services: None,
        signal_type: signal,
        // A block adopted without an index entry still says what it covers.
        wal_range: md
            .file_metadata()
            .key_value_metadata()
            .and_then(|kv| {
                kv.iter()
                    .find(|e| e.key == crate::wal::WAL_RANGE_FOOTER_KEY)
                    .and_then(|e| e.value.as_deref())
            })
            .and_then(crate::wal::decode_wal_range),
        log_counts: None,
        source_crc: None,
    };

    let columns = schema.columns();
    // Aggregate across **every** row group. Reading only row group 0 makes a
    // recovered block claim to end where its first group ends, which prunes it
    // for any later query - the block looks present in the index and silently
    // returns nothing.
    let column_range = |name: &str| -> Option<(i64, i64)> {
        let idx = columns.iter().position(|c| c.name() == name)?;
        let mut lo = i64::MAX;
        let mut hi = i64::MIN;
        let mut seen = false;
        for rg in 0..md.num_row_groups() {
            let Some(stats) = md.row_group(rg).column(idx).statistics() else {
                continue;
            };
            let (Some(min), Some(max)) = (stats.min_bytes_opt(), stats.max_bytes_opt()) else {
                continue;
            };
            let (Some(min_bytes), Some(max_bytes)) = (min.get(..8), max.get(..8)) else {
                continue;
            };
            let (Ok(min_arr), Ok(max_arr)) = (
                <[u8; 8]>::try_from(min_bytes),
                <[u8; 8]>::try_from(max_bytes),
            ) else {
                continue;
            };
            let (min, max) = (i64::from_le_bytes(min_arr), i64::from_le_bytes(max_arr));
            lo = lo.min(min);
            hi = hi.max(max);
            seen = true;
        }
        seen.then_some((lo, hi))
    };

    // Metrics sort by `timestamp_ns`; trace rows carry `start_time_ns` instead.
    if let Some((lo, hi)) = column_range("timestamp_ns").or_else(|| column_range("start_time_ns")) {
        meta.start_timestamp_ns = lo;
        meta.end_timestamp_ns = hi;
    } else {
        // No usable statistics: fall back to the filename, which encodes
        // `{start}_{end}_...`, so the block at least gets a sane range.
        if let Some((start, end)) = timestamps_from_filename(path) {
            meta.start_timestamp_ns = start;
            meta.end_timestamp_ns = end;
        }
    }

    // A metric block's series table lists every series' labels with the resource's
    // `service.name` merged in, so it names the services exactly. Without one
    // (a block written before series tables) the services stay unknown.
    if signal == SignalType::Metrics {
        let table = super::index_text_from(
            &builder_file,
            md.file_metadata(),
            super::series_index::SERIES_INDEX_FOOTER_KEY,
        )
        .ok()
        .flatten()
        .and_then(|value| super::series_index::SeriesTable::from_footer_value(&value).ok());
        meta.services = table
            .and_then(|table| table.distinct_label_values("service.name"))
            .and_then(|values| {
                let labelled = BTreeMap::from([("service.name".to_string(), values)]);
                BlockMetadata::services_from_label_values(&labelled)
            });
    }

    // `metric_names` is deliberately left **empty**. The metric_name column's
    // statistics describe the lexicographic min and max, which is a *range*,
    // not the set of names present - and `query` tests set membership, so
    // recording just those two would make every other metric in the block
    // unfindable. Empty means "unknown", which keeps the block visible; the
    // name-based pruning returns when compaction rewrites the block with a real
    // flush-time index.
    let _ = signal;

    Ok(Some(meta))
}

/// A block being handed to the index, plus an optional signal to fire once
/// the sidecar containing it is **durable**.
///
/// The WAL contract requires the index to be persisted before the WAL is
/// committed for those rows. Without that ordering, a crash in the window
/// between the two leaves a block on disk that is absent from the sidecar and
/// already committed in the WAL - so nothing replays it and no query can find
/// it.
///
/// `durable` is `None` when no WAL is attached: there is no ordering
/// requirement, so the sender does not wait.
#[derive(Debug)]
pub struct PendingIndex {
    pub meta: BlockMetadata,
    /// Fired by the index task with the outcome of the sidecar write that
    /// covers this block. `Ok` only after the sidecar generation holding it is
    /// durable; `Err` when the save failed or never ran.
    pub durable: Option<tokio::sync::oneshot::Sender<IndexReceipt>>,
    /// The buffered rows the block holds, to hide as the index lists it.
    pub buffered: Option<BufferedRows>,
}

/// Rows still in the memory buffer that a new block also holds.
#[derive(Clone)]
pub enum BufferedRows {
    /// Buffer sequence ranges `[from, to)` of log records.
    Logs(crate::MemoryBuffer, Vec<(u64, u64)>),
    /// The `(writer shard, epoch)` runs of metric points.
    Metrics(crate::MemoryBuffer, Vec<(u16, u64)>),
    /// Buffer sequence ranges `[from, to)` of spans.
    Spans(crate::MemoryBuffer, Vec<(u64, u64)>),
}

impl BufferedRows {
    /// Hides these rows, held by `block`, from queries that also read blocks.
    pub async fn hide(self, block: &std::path::Path) {
        let name = block.file_name().unwrap_or_default().to_string_lossy();
        let name: std::sync::Arc<str> = name.into();
        match self {
            Self::Logs(buffer, ranges) => buffer.hide_flushed_logs(&ranges, name).await,
            Self::Metrics(buffer, runs) => buffer.hide_flushed_metrics(&runs, name),
            Self::Spans(buffer, ranges) => buffer.hide_flushed_spans(&ranges, name).await,
        }
    }
}

impl std::fmt::Debug for BufferedRows {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Logs(_, ranges) => f.debug_tuple("Logs").field(ranges).finish(),
            Self::Metrics(_, runs) => f.debug_tuple("Metrics").field(runs).finish(),
            Self::Spans(_, ranges) => f.debug_tuple("Spans").field(ranges).finish(),
        }
    }
}

/// The shared durability receipt for one block.
///
/// Success names the sidecar generation that holds the block, the block's
/// path, and the WAL span `(from, to]` the block covers. A consumer that
/// commits the WAL must check the receipt, not the channel: a closed channel,
/// a timeout, and a failed save are all different from success.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IndexReceipt {
    /// The sidecar generation `generation` is durable and contains `path`.
    Durable {
        generation: u64,
        path: PathBuf,
        wal_range: Option<(u64, u64)>,
    },
    /// The sidecar save for this block failed. The WAL must stay uncommitted.
    Failed { path: PathBuf, reason: String },
}

impl PendingIndex {
    /// A block with no durability handshake: the caller is not waiting, so
    /// there is nothing to order against.
    pub fn untracked(meta: BlockMetadata) -> Self {
        Self {
            meta,
            durable: None,
            buffered: None,
        }
    }

    /// A block whose sender must wait for the sidecar to become durable.
    pub fn tracked(meta: BlockMetadata) -> (Self, tokio::sync::oneshot::Receiver<IndexReceipt>) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        (
            Self {
                meta,
                durable: Some(tx),
                buffered: None,
            },
            rx,
        )
    }
}

impl From<BlockMetadata> for PendingIndex {
    fn from(meta: BlockMetadata) -> Self {
        Self::untracked(meta)
    }
}

/// Magic prefix for the zstd-compressed sidecar. Plain JSON (written by older
/// builds) has no prefix and is still accepted by [`decode_sidecar`].
const SIDECAR_MAGIC: &[u8; 4] = b"PQZ1";

fn encode_sidecar(payload: &str) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(4 + payload.len() / 4);
    out.extend_from_slice(SIDECAR_MAGIC);
    let compressed = zstd::encode_all(payload.as_bytes(), 3).map_err(Error::Io)?;
    out.extend_from_slice(&compressed);
    Ok(out)
}

fn decode_sidecar(bytes: &[u8]) -> Result<String> {
    if let Some(compressed) = bytes.strip_prefix(SIDECAR_MAGIC) {
        let decoded = zstd::decode_all(compressed).map_err(Error::Io)?;
        String::from_utf8(decoded).map_err(|e| Error::Internal(e.to_string()))
    } else {
        String::from_utf8(bytes.to_vec()).map_err(|e| Error::Internal(e.to_string()))
    }
}

/// The WAL span a block's footer records, read from the file as startup does.
///
/// Exposed for tests and tooling that must check the on-disk span, not the
/// in-memory metadata. `None` when the footer carries no span.
pub fn block_footer_wal_range(path: &Path) -> Result<Option<(u64, u64)>> {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let file = fs::File::open(path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| Error::Parquet(e.to_string()))?;
    Ok(builder
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .and_then(|kv| {
            kv.iter()
                .find(|e| e.key == crate::wal::WAL_RANGE_FOOTER_KEY)
                .and_then(|e| e.value.as_deref())
        })
        .and_then(crate::wal::decode_wal_range))
}

/// Owns persistence of a [`BlockIndex`] sidecar.
///
/// Mutations mark the store dirty; a background pass serialises under a
/// **read** lock (so queries are never blocked) and writes on the blocking
/// pool. This turns an O(total index size) serialise + blocking write pair per
/// flush into an amortised pass, and takes it off both the index write lock
/// and the tokio worker threads.
#[derive(Debug)]
pub struct BlockIndexStore {
    path: PathBuf,
    /// Set when the in-memory index has diverged from the sidecar.
    dirty: std::sync::atomic::AtomicBool,
    /// Whether any pass has completed. Only a flag: keeping the last payload
    /// itself held a full copy of the sidecar (611 MB on uat-oman) for the
    /// process lifetime and OOM-killed the pod.
    persisted: std::sync::atomic::AtomicBool,
    /// Byte length of the last payload, used to pre-size the next serialisation
    /// so building it does not reallocate up to twice its final size.
    last_len: std::sync::atomic::AtomicUsize,
    /// Incremented once per successful sidecar write. A receipt names the
    /// generation whose write covers its mutation, so success is never inferred
    /// from a pass that did nothing.
    generation: std::sync::atomic::AtomicU64,
    /// Serialises persistence passes, so a waiter's view of the generation is
    /// the result of a pass that covers its mutation.
    pass: tokio::sync::Mutex<()>,
}

impl BlockIndexStore {
    /// Creates a store for the sidecar belonging to `index`.
    pub fn new(index: &BlockIndex) -> Self {
        Self::at_path(index.sidecar_path().to_path_buf())
    }

    /// Creates a store for an explicit sidecar path.
    ///
    /// Lets a caller build the store while it still holds the `BlockIndex`
    /// directly, which keeps the sidecar path defined in exactly one place.
    pub fn at_path(path: PathBuf) -> Self {
        Self {
            path,
            dirty: std::sync::atomic::AtomicBool::new(false),
            persisted: std::sync::atomic::AtomicBool::new(false),
            last_len: std::sync::atomic::AtomicUsize::new(0),
            generation: std::sync::atomic::AtomicU64::new(0),
            pass: tokio::sync::Mutex::new(()),
        }
    }

    /// The lock that orders persistence passes.
    pub fn pass_lock(&self) -> &tokio::sync::Mutex<()> {
        &self.pass
    }

    /// Path of the sidecar this store writes.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Path of the label-value sibling written beside the block sidecar.
    pub fn label_values_path(&self) -> PathBuf {
        self.path
            .parent()
            .map(|parent| parent.join("label_values.json"))
            .unwrap_or_else(|| PathBuf::from("label_values.json"))
    }

    /// Writes the label-value dictionary separately. Blocking; same caller
    /// contract as [`Self::write_payload`].
    pub fn write_label_values(&self, payload: &str) -> Result<()> {
        let path = self.label_values_path();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let tmp = path.with_extension("tmp");
        fs::write(&tmp, payload)?;
        fs::rename(tmp, &path)?;
        Ok(())
    }

    /// Records that the in-memory index changed.
    ///
    /// Cheap and synchronous, so it can be called while the write lock is
    /// held: it only flips a flag.
    pub fn mark_dirty(&self) {
        self.dirty.store(true, std::sync::atomic::Ordering::Release);
    }

    /// Whether a persistence pass has work to do.
    pub fn is_dirty(&self) -> bool {
        self.dirty.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Takes the dirty flag, returning whether it was set.
    ///
    /// The caller is expected to capture a payload immediately afterwards and
    /// call [`Self::complete`] with it, so a concurrent [`Self::mark_dirty`]
    /// between the two is not lost.
    pub fn begin(&self) -> bool {
        self.dirty.swap(false, std::sync::atomic::Ordering::AcqRel)
    }

    /// Records that a payload of `payload_len` bytes was written. Dirtiness set
    /// while it was in flight is left alone, so another pass follows.
    pub fn complete(&self, payload_len: usize) -> u64 {
        self.last_len
            .store(payload_len, std::sync::atomic::Ordering::Relaxed);
        self.persisted
            .store(true, std::sync::atomic::Ordering::Release);
        self.generation
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel)
            + 1
    }

    /// The last sidecar generation written by this store, 0 before any write.
    pub fn generation(&self) -> u64 {
        self.generation.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Capacity to reserve for the next payload: the last size plus headroom
    /// for blocks added since.
    pub fn payload_capacity_hint(&self) -> usize {
        let last = self.last_len.load(std::sync::atomic::Ordering::Relaxed);
        last.saturating_add(last / 8)
    }

    /// Whether the sidecar has ever been written by this store.
    pub fn has_persisted(&self) -> bool {
        self.persisted.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Writes `payload` to the sidecar atomically (tmp file + rename).
    ///
    /// Blocking. Call from `spawn_blocking` or a startup path — never from an
    /// async task on a worker thread.
    pub fn write_payload(&self, payload: &str) -> Result<()> {
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent)?;
        }
        let tmp_path = self.path.with_extension("tmp");
        let compressed = encode_sidecar(payload)?;
        fs::write(&tmp_path, compressed)?;
        fs::rename(tmp_path, &self.path)?;
        Ok(())
    }

    /// Size of the sidecar on disk, 0 when absent. Used for the
    /// `parqtel_index_bytes` gauge.
    pub fn size_bytes(&self) -> u64 {
        fs::metadata(&self.path).map(|m| m.len()).unwrap_or(0)
    }

    /// Size of the label-value sibling on disk, 0 when absent.
    pub fn label_values_size_bytes(&self) -> u64 {
        fs::metadata(self.label_values_path())
            .map(|m| m.len())
            .unwrap_or(0)
    }
}

#[cfg(test)]
mod tests;
