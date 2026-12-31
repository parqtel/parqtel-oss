//! Durable numeric rollups of metric blocks.
//!
//! Two tiers sit beside the raw blocks, each in its own directory with its own
//! [`BlockIndex`] and sidecar so raw reconcile never adopts them:
//!
//! * `rollups/5m`: 5-minute buckets, one block per UTC hour window, built from
//!   raw blocks;
//! * `rollups/1h`: 1-hour buckets, one block per UTC day window, built from the
//!   5-minute blocks.
//!
//! A block holds one row per `(series, bucket)`, laid out series by series and
//! carrying the series table footer for label lookup. The aggregate columns
//! are what [`Bucket`] names; they merge associatively, so a coarser bucket is
//! exactly the bucket a direct computation over the raw samples would give.
//!
//! A block is also the coverage record of its window: it exists only once the
//! window is fully built, an empty window gets an empty marker block, and a
//! metric that could not be summarised (complex values, or more samples than
//! `rollup.max_points_per_build`) is listed in the footer's `skipped` set so
//! readers fall back to raw data for it instead of reading a gap.
//!
//! Only whole, settled windows are built, once. A sample that arrives after its
//! window was built stays in the raw blocks but is not in the rollup.

use crate::config::{BlockConfig, RollupConfig};
use crate::error::{Error, Result};
use crate::models::labels::LabelSet;
use crate::models::metrics::MetricValue;
use crate::models::storage::{BlockMetadata, SignalType};
use crate::storage::block_file::{sync_parent_dir, BlockFileWriter};
use crate::storage::index::{BlockIndex, BlockIndexStore};
use crate::storage::persist::run_index_persist_loop;
use crate::storage::retention::{RetentionHold, RetentionPolicy};
use crate::storage::scanner::{RowBudget, SeriesFilter};
use crate::storage::series_index::{
    SeriesSelector, SeriesTable, SeriesTableBuilder, SERIES_INDEX_FOOTER_KEY,
};
use crate::storage::{OwnershipRegistry, Scanner};
use arrow_array::{Array, TimestampNanosecondArray};
use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use parquet::arrow::arrow_reader::{ParquetRecordBatchReaderBuilder, RowSelection, RowSelector};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;

const NS: i64 = 1_000_000_000;
const HOUR_NS: i64 = 3600 * NS;
const DAY_NS: i64 = 24 * HOUR_NS;
/// Footer key holding a block's [`RollupInfo`].
pub const ROLLUP_FOOTER_KEY: &str = "parqtel.rollup";
/// Hour windows built per pass. Bounds one pass's work; a backlog drains over
/// several passes and is visible as `parqtel_rollup_backlog_age_seconds`.
const MAX_HOUR_WINDOWS_PER_PASS: usize = 24;
const MAX_DAY_WINDOWS_PER_PASS: usize = 2;
const ROW_GROUP_ROWS: usize = 100_000;
/// Wall-clock margin past the flush interval before a window is trusted.
const SETTLE_MARGIN_SECS: u64 = 300;

/// A rollup tier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tier {
    FiveMin,
    OneHour,
}

impl Tier {
    pub const NAMES: [&'static str; 2] = ["5m", "1h"];

    pub fn name(self) -> &'static str {
        Self::NAMES[self.index()]
    }

    pub const fn index(self) -> usize {
        match self {
            Tier::FiveMin => 0,
            Tier::OneHour => 1,
        }
    }

    /// Width of one bucket.
    pub const fn bucket_ns(self) -> i64 {
        match self {
            Tier::FiveMin => 300 * NS,
            Tier::OneHour => HOUR_NS,
        }
    }

    /// Width of the window one block covers.
    pub const fn window_ns(self) -> i64 {
        match self {
            Tier::FiveMin => HOUR_NS,
            Tier::OneHour => DAY_NS,
        }
    }

    fn prefix(self) -> &'static str {
        match self {
            Tier::FiveMin => "r5m_",
            Tier::OneHour => "r1h_",
        }
    }

    fn dir_name(self) -> &'static str {
        self.name()
    }
}

/// Aggregates of the samples of one series in one bucket.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Bucket {
    /// Bucket start.
    pub ts: i64,
    pub count: i64,
    pub sum: f64,
    pub min: f64,
    pub max: f64,
    pub first_ts: i64,
    pub first: f64,
    pub last_ts: i64,
    pub last: f64,
    /// Counter increase between this bucket's own samples, a drop in value
    /// counting as a reset to zero. The step from the previous bucket's last
    /// sample is not included; [`Bucket::then`] adds it when buckets join.
    pub increase: f64,
}

/// Increase from one counter sample to the next, treating a drop as a reset.
fn reset_delta(prev: f64, next: f64) -> f64 {
    if next >= prev {
        next - prev
    } else {
        next
    }
}

impl Bucket {
    /// Aggregates `samples`, which must be sorted by time and unique per time.
    pub fn from_samples(ts: i64, samples: &[(i64, f64)]) -> Option<Self> {
        let (first, last) = (samples.first()?, samples.last()?);
        let mut b = Bucket {
            ts,
            count: samples.len() as i64,
            sum: 0.0,
            min: first.1,
            max: first.1,
            first_ts: first.0,
            first: first.1,
            last_ts: last.0,
            last: last.1,
            increase: 0.0,
        };
        let mut prev = first.1;
        for (i, (_, v)) in samples.iter().enumerate() {
            b.sum += v;
            b.min = b.min.min(*v);
            b.max = b.max.max(*v);
            if i > 0 {
                b.increase += reset_delta(prev, *v);
            }
            prev = *v;
        }
        Some(b)
    }

    /// The bucket covering `self` followed by the later bucket `next`, stamped
    /// `ts`. Associative, so any grouping of consecutive buckets gives the same
    /// result as aggregating the raw samples at once.
    pub fn then(&self, next: &Bucket, ts: i64) -> Bucket {
        Bucket {
            ts,
            count: self.count + next.count,
            sum: self.sum + next.sum,
            min: self.min.min(next.min),
            max: self.max.max(next.max),
            first_ts: self.first_ts,
            first: self.first,
            last_ts: next.last_ts,
            last: next.last,
            increase: self.increase + next.increase + reset_delta(self.last, next.first),
        }
    }
}

/// Merges consecutive buckets into one stamped `ts`.
pub fn merge_buckets(ts: i64, buckets: &[Bucket]) -> Option<Bucket> {
    let mut it = buckets.iter();
    let mut acc = *it.next()?;
    acc.ts = ts;
    for b in it {
        acc = acc.then(b, ts);
    }
    Some(acc)
}

/// What a rollup block says about itself in its footer.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RollupInfo {
    pub v: u32,
    pub tier: String,
    /// Window start, inclusive.
    pub start_ns: i64,
    /// Window end, exclusive.
    pub end_ns: i64,
    /// Metrics with rows in the block.
    pub metrics: Vec<String>,
    /// Metrics the window holds data for that the block does not summarise.
    pub skipped: Vec<String>,
}

/// One series of one metric in a rollup block.
#[derive(Debug, Clone)]
pub struct RollupSeries {
    pub kind: String,
    pub labels: LabelSet,
    pub buckets: Vec<Bucket>,
}

fn parquet_err(e: impl std::fmt::Display) -> Error {
    Error::Parquet(e.to_string())
}

fn schema() -> SchemaRef {
    let f64c = |n: &str| Field::new(n, DataType::Float64, false);
    let i64c = |n: &str| Field::new(n, DataType::Int64, false);
    Arc::new(Schema::new(vec![
        Field::new(
            "bucket_ns",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        ),
        i64c("count"),
        f64c("sum"),
        f64c("min"),
        f64c("max"),
        i64c("first_ts_ns"),
        f64c("first"),
        i64c("last_ts_ns"),
        f64c("last"),
        f64c("increase"),
        Field::new("kind", DataType::Utf8, false),
    ]))
}

fn batch_of(kind: &str, series: &[SeriesOut]) -> Result<RecordBatch> {
    let rows: Vec<&Bucket> = series.iter().flat_map(|s| &s.buckets).collect();
    let f = |get: fn(&Bucket) -> f64| -> ArrayRef {
        Arc::new(Float64Array::from_iter_values(rows.iter().map(|b| get(b))))
    };
    let i = |get: fn(&Bucket) -> i64| -> ArrayRef {
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|b| get(b))))
    };
    let columns: Vec<ArrayRef> = vec![
        Arc::new(TimestampNanosecondArray::from_iter_values(
            rows.iter().map(|b| b.ts),
        )),
        i(|b| b.count),
        f(|b| b.sum),
        f(|b| b.min),
        f(|b| b.max),
        i(|b| b.first_ts),
        f(|b| b.first),
        i(|b| b.last_ts),
        f(|b| b.last),
        f(|b| b.increase),
        Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
            kind,
            rows.len(),
        ))),
    ];
    RecordBatch::try_new(schema(), columns).map_err(|e| Error::Arrow(e.to_string()))
}

fn column<'a, T: 'static>(batch: &'a RecordBatch, name: &str) -> Result<&'a T> {
    batch
        .column_by_name(name)
        .and_then(|c| c.as_any().downcast_ref::<T>())
        .ok_or_else(|| Error::Arrow(format!("rollup column {name} is missing or mistyped")))
}

/// Parses the footer of a rollup block.
pub fn read_rollup_info(path: &Path) -> Result<RollupInfo> {
    let file = crate::storage::block_store::open(path)?;
    let md = parquet::file::metadata::ParquetMetaDataReader::new()
        .parse_and_finish(&file)
        .map_err(parquet_err)?;
    let text = md
        .file_metadata()
        .key_value_metadata()
        .and_then(|kv| kv.iter().find(|k| k.key == ROLLUP_FOOTER_KEY))
        .and_then(|k| k.value.as_deref())
        .ok_or_else(|| Error::Internal("block has no rollup footer".into()))?;
    serde_json::from_str(text).map_err(Error::Serde)
}

/// Reads the series of `metric` that `keep` accepts from a rollup block,
/// charging only the buckets it returns to `budget`.
pub fn read_rollup_metric(
    path: &Path,
    metric: &str,
    keep: Option<&SeriesFilter>,
    budget: &RowBudget,
) -> Result<Vec<RollupSeries>> {
    let file = crate::storage::block_store::open(path)?;
    let index_file = file.try_clone()?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(parquet_err)?;
    let text =
        crate::storage::index_text(&index_file, builder.metadata(), SERIES_INDEX_FOOTER_KEY)?
            .ok_or_else(|| Error::Internal("rollup block has no series table".into()))?;
    let table = SeriesTable::from_footer_value(&text)?;
    let file_rows = builder.metadata().file_metadata().num_rows().max(0) as u64;

    let mut entries = Vec::new();
    for i in 0..table.metric_run_count() {
        let Some(run) = table.metric_run(i) else {
            continue;
        };
        if run.metric_name != metric {
            continue;
        }
        for s in run.first_series..run.first_series + run.series_count {
            let entry = table.series_entry(s)?;
            if keep.is_none_or(|f| f(&entry.labels)) {
                entries.push(entry);
            }
        }
    }
    if entries.is_empty() {
        return Ok(Vec::new());
    }
    // Row runs of the kept series, ascending, merged where adjacent.
    let mut selectors: Vec<RowSelector> = Vec::new();
    let mut pos = 0u64;
    let mut total = 0u64;
    for e in &entries {
        let rows = u64::from(e.rows);
        if e.start < pos || e.start + rows > file_rows {
            return Err(Error::Internal(
                "rollup series table rows are out of order or out of range".into(),
            ));
        }
        if e.start > pos {
            selectors.push(RowSelector::skip((e.start - pos) as usize));
        }
        match selectors.last_mut() {
            Some(last) if !last.skip && e.start == pos => last.row_count += rows as usize,
            _ => selectors.push(RowSelector::select(rows as usize)),
        }
        pos = e.start + rows;
        total += rows;
    }
    if file_rows > pos {
        selectors.push(RowSelector::skip((file_rows - pos) as usize));
    }
    budget.take(total as usize)?;
    let reader = builder
        .with_row_selection(RowSelection::from(selectors))
        .with_batch_size(8192)
        .build()
        .map_err(parquet_err)?;

    let mut flat = Vec::with_capacity(total as usize);
    let mut kind = String::new();
    for batch in reader {
        let batch = batch.map_err(parquet_err)?;
        let ts = column::<TimestampNanosecondArray>(&batch, "bucket_ns")?;
        let count = column::<Int64Array>(&batch, "count")?;
        let f = |n: &str| column::<Float64Array>(&batch, n);
        let (sum, min, max, first_v, last_v, inc) = (
            f("sum")?,
            f("min")?,
            f("max")?,
            f("first")?,
            f("last")?,
            f("increase")?,
        );
        let first_ts = column::<Int64Array>(&batch, "first_ts_ns")?;
        let last_ts = column::<Int64Array>(&batch, "last_ts_ns")?;
        let kinds = column::<StringArray>(&batch, "kind")?;
        if kind.is_empty() && !kinds.is_empty() {
            kind = kinds.value(0).to_string();
        }
        crate::storage::scanner::charge(batch.num_rows() * std::mem::size_of::<Bucket>());
        for r in 0..batch.num_rows() {
            flat.push(Bucket {
                ts: ts.value(r),
                count: count.value(r),
                sum: sum.value(r),
                min: min.value(r),
                max: max.value(r),
                first_ts: first_ts.value(r),
                first: first_v.value(r),
                last_ts: last_ts.value(r),
                last: last_v.value(r),
                increase: inc.value(r),
            });
        }
    }
    if flat.len() as u64 != total {
        return Err(Error::Internal(
            "rollup block holds fewer rows than its series table lists".into(),
        ));
    }
    let mut at = 0usize;
    Ok(entries
        .into_iter()
        .map(|e| {
            let n = e.rows as usize;
            let buckets = flat[at..at + n].to_vec();
            at += n;
            RollupSeries {
                kind: kind.clone(),
                labels: e.labels,
                buckets,
            }
        })
        .collect())
}

/// What reading one tier for some time segments found.
#[derive(Debug, Default)]
pub struct TierRead {
    /// Series of the metric, one per fingerprint, buckets in time order.
    pub series: Vec<RollupSeries>,
    /// Windows `[start, end)` whose block summarises the metric. A window with
    /// no rows is covered too: the metric had no data there.
    pub covered: Vec<(i64, i64)>,
    /// Windows whose block holds data of the metric that it did not summarise
    /// (complex values, or over the build budget). Raw data is the only source.
    pub skipped: Vec<(i64, i64)>,
    /// Bucket rows read.
    pub rows_read: u64,
}

fn overlaps(window: (i64, i64), segments: &[(i64, i64)]) -> bool {
    segments.iter().any(|s| window.0 < s.1 && s.0 < window.1)
}

/// Reads `metric` from the blocks of one tier that overlap `segments`
/// (half-open `[start, end)` ranges). Only buckets that start inside a segment
/// are kept, so segments aligned to the tier's bucket width never split one.
/// `blocks` must come from the tier's own index.
pub fn read_tier(
    blocks: &[BlockMetadata],
    metric: &str,
    segments: &[(i64, i64)],
    keep: Option<&SeriesFilter>,
    budget: &RowBudget,
) -> Result<TierRead> {
    let mut out = TierRead::default();
    let mut by_series: BTreeMap<u64, RollupSeries> = BTreeMap::new();
    for block in blocks {
        crate::storage::scanner::check_cancelled()?;
        crate::storage::scanner::count(crate::storage::scanner::Count::BlocksScanned, 1);
        crate::storage::scanner::count(
            crate::storage::scanner::Count::BlockRows,
            block.row_count as u64,
        );
        let window = (block.start_timestamp_ns, block.end_timestamp_ns + 1);
        if !overlaps(window, segments) {
            continue;
        }
        if !block.metric_names.contains(metric) {
            // Either the window had no data of the metric, or it was skipped.
            if read_rollup_info(&block.path)?
                .skipped
                .iter()
                .any(|m| m == metric)
            {
                out.skipped.push(window);
            } else {
                out.covered.push(window);
            }
            continue;
        }
        out.covered.push(window);
        for mut s in read_rollup_metric(&block.path, metric, keep, budget)? {
            out.rows_read += s.buckets.len() as u64;
            s.buckets
                .retain(|b| segments.iter().any(|seg| b.ts >= seg.0 && b.ts < seg.1));
            match by_series.entry(s.labels.fingerprint()) {
                std::collections::btree_map::Entry::Occupied(mut e) => {
                    e.get_mut().buckets.extend(s.buckets)
                }
                std::collections::btree_map::Entry::Vacant(e) => {
                    e.insert(s);
                }
            }
        }
    }
    out.series = by_series
        .into_values()
        .map(|mut s| {
            s.buckets.sort_by_key(|b| b.first_ts);
            s
        })
        .collect();
    Ok(out)
}

struct SeriesOut {
    labels: LabelSet,
    buckets: Vec<Bucket>,
}

/// Removes its file on drop unless disarmed, so a failed build leaves nothing.
struct TempFile {
    path: PathBuf,
    keep: bool,
}

impl Drop for TempFile {
    fn drop(&mut self) {
        if !self.keep {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// Streams one rollup block to disk a metric at a time.
struct BlockBuilder {
    tier: Tier,
    start: i64,
    tmp: TempFile,
    final_path: PathBuf,
    writer: BlockFileWriter,
    table: SeriesTableBuilder,
    rows: u64,
    metrics: Vec<String>,
}

impl BlockBuilder {
    fn create(dir: &Path, tier: Tier, start: i64, cfg: &BlockConfig) -> Result<Self> {
        let name = format!("{}{start}.parquet", tier.prefix());
        let tmp_path = dir.join(format!(".tmp_{name}"));
        let writer = BlockFileWriter::create(
            &tmp_path,
            schema(),
            &cfg.compression,
            cfg.compression_level,
            ROW_GROUP_ROWS,
            None,
            None,
            &[],
        )?;
        Ok(Self {
            tier,
            start,
            tmp: TempFile {
                path: tmp_path,
                keep: false,
            },
            final_path: dir.join(name),
            writer,
            table: SeriesTableBuilder::new(),
            rows: 0,
            metrics: Vec::new(),
        })
    }

    fn add_metric(&mut self, name: &str, kind: &str, series: &[SeriesOut]) -> Result<()> {
        if series.is_empty() {
            return Ok(());
        }
        self.table.begin_metric(name);
        let mut row = self.rows;
        for s in series {
            let (Some(first), Some(last)) = (s.buckets.first(), s.buckets.last()) else {
                continue;
            };
            self.table
                .push_series(&s.labels, row, s.buckets.len() as u32, first.ts, last.ts);
            row += s.buckets.len() as u64;
        }
        self.writer.write(&batch_of(kind, series)?)?;
        self.rows = row;
        self.metrics.push(name.to_string());
        Ok(())
    }

    fn finish(mut self, skipped: Vec<String>) -> Result<BlockMetadata> {
        let end = self.start + self.tier.window_ns();
        let info = RollupInfo {
            v: 1,
            tier: self.tier.name().to_string(),
            start_ns: self.start,
            end_ns: end,
            metrics: self.metrics.clone(),
            skipped,
        };
        self.writer.append_index(
            SERIES_INDEX_FOOTER_KEY,
            self.table.finish().to_footer_value()?,
        );
        self.writer.append_footer(
            ROLLUP_FOOTER_KEY,
            serde_json::to_string(&info).map_err(Error::Serde)?,
        );
        let source_crc = self.writer.close_and_sync()?;
        std::fs::rename(&self.tmp.path, &self.final_path)?;
        self.tmp.keep = true;
        sync_parent_dir(&self.final_path)?;
        let mut meta = block_meta(&self.final_path, &info, self.rows as usize);
        meta.source_crc = Some(source_crc);
        Ok(meta)
    }
}

fn block_meta(path: &Path, info: &RollupInfo, rows: usize) -> BlockMetadata {
    BlockMetadata {
        path: path.to_path_buf(),
        start_timestamp_ns: info.start_ns,
        end_timestamp_ns: info.end_ns - 1,
        row_count: rows,
        size_bytes: std::fs::metadata(path).map(|m| m.len()).unwrap_or(0),
        metric_names: info.metrics.iter().cloned().collect(),
        label_names: Default::default(),
        label_values: Default::default(),
        signal_type: SignalType::Metrics,
        wal_range: None,
        services: None,
        log_counts: None,
        source_crc: None,
    }
}

/// Buckets sorted, de-duplicated samples (later duplicates win).
fn bucket_samples(mut samples: Vec<(i64, f64)>, bucket_ns: i64) -> Vec<Bucket> {
    samples.sort_by_key(|s| s.0);
    let mut unique: Vec<(i64, f64)> = Vec::with_capacity(samples.len());
    for s in samples {
        match unique.last_mut() {
            Some(last) if last.0 == s.0 => *last = s,
            _ => unique.push(s),
        }
    }
    let mut out = Vec::new();
    let mut from = 0;
    while from < unique.len() {
        let start = unique[from].0.div_euclid(bucket_ns) * bucket_ns;
        let to = from + unique[from..].partition_point(|s| s.0 < start + bucket_ns);
        out.extend(Bucket::from_samples(start, &unique[from..to]));
        from = to;
    }
    out
}

/// `Ok(None)`: the metric cannot be summarised (complex values or over budget).
fn scan_raw_metric(
    blocks: &[BlockMetadata],
    metric: &str,
    start: i64,
    end: i64,
    max_points: usize,
    bucket_ns: i64,
) -> Result<Option<Vec<SeriesOut>>> {
    let budget = RowBudget::new(max_points as u64);
    let mut by_series: BTreeMap<u64, (LabelSet, Vec<(i64, f64)>)> = BTreeMap::new();
    for block in blocks {
        let scan = match Scanner::scan_block_within(
            block.clone(),
            metric,
            start,
            end,
            &SeriesSelector::all(),
            &budget,
        ) {
            Ok(scan) => scan,
            Err(Error::Validation(_)) => return Ok(None),
            Err(e) => return Err(e),
        };
        for p in scan.points {
            let v = match p.value {
                MetricValue::Double(d) => d,
                MetricValue::Int(i) => i as f64,
                MetricValue::Histogram(_)
                | MetricValue::Summary(_)
                | MetricValue::NativeHistogram(_) => return Ok(None),
            };
            by_series
                .entry(p.labels.fingerprint())
                .or_insert_with(|| (p.labels.clone(), Vec::new()))
                .1
                .push((p.timestamp_ns, v));
        }
    }
    Ok(Some(
        by_series
            .into_values()
            .map(|(labels, samples)| SeriesOut {
                labels,
                buckets: bucket_samples(samples, bucket_ns),
            })
            .collect(),
    ))
}

/// Merges the 5-minute buckets of `metric` in `blocks` (time-ordered) into
/// hourly buckets.
fn merge_rollup_metric(
    blocks: &[BlockMetadata],
    metric: &str,
    max_points: usize,
) -> Result<Option<(String, Vec<SeriesOut>)>> {
    let budget = RowBudget::new(max_points as u64);
    let mut by_series: BTreeMap<u64, (LabelSet, Vec<Bucket>)> = BTreeMap::new();
    let mut kind = String::new();
    for block in blocks {
        let series = match read_rollup_metric(&block.path, metric, None, &budget) {
            Ok(s) => s,
            Err(Error::Validation(_)) => return Ok(None),
            Err(e) => return Err(e),
        };
        for s in series {
            if kind.is_empty() {
                kind = s.kind.clone();
            }
            by_series
                .entry(s.labels.fingerprint())
                .or_insert_with(|| (s.labels.clone(), Vec::new()))
                .1
                .extend(s.buckets);
        }
    }
    let out = by_series
        .into_values()
        .map(|(labels, buckets)| {
            let mut merged = Vec::new();
            let mut from = 0;
            while from < buckets.len() {
                let start = buckets[from].ts.div_euclid(HOUR_NS) * HOUR_NS;
                let to = from + buckets[from..].partition_point(|b| b.ts < start + HOUR_NS);
                merged.extend(merge_buckets(start, &buckets[from..to]));
                from = to;
            }
            SeriesOut {
                labels,
                buckets: merged,
            }
        })
        .collect();
    Ok(Some((kind, out)))
}

enum Source {
    Raw(Vec<BlockMetadata>),
    Rollup(Vec<BlockMetadata>),
}

/// Builds and publishes (renames into place) the block of one window.
fn build_window(
    storage: &BlockConfig,
    cfg: &RollupConfig,
    dir: &Path,
    tier: Tier,
    start: i64,
    source: &Source,
) -> Result<BlockMetadata> {
    let end = start + tier.window_ns();
    let mut builder = BlockBuilder::create(dir, tier, start, storage)?;
    let mut skipped: BTreeSet<String> = BTreeSet::new();
    let mut names: BTreeSet<String> = BTreeSet::new();
    match source {
        Source::Raw(blocks) => {
            for b in blocks {
                if !std::fs::exists(&b.path)? {
                    return Err(Error::Internal(format!(
                        "source block {} is missing",
                        b.path.display()
                    )));
                }
                if b.metric_names.is_empty() {
                    let found = Scanner::indexed_metric_names(&b.path)?.ok_or_else(|| {
                        Error::Internal(format!(
                            "block {} lists no metrics and has no series table",
                            b.path.display()
                        ))
                    })?;
                    names.extend(found);
                } else {
                    names.extend(b.metric_names.iter().cloned());
                }
            }
        }
        Source::Rollup(blocks) => {
            for b in blocks {
                names.extend(b.metric_names.iter().cloned());
                skipped.extend(read_rollup_info(&b.path)?.skipped);
            }
        }
    }
    let mut kinds: HashMap<PathBuf, HashMap<String, String>> = HashMap::new();
    for metric in names {
        if skipped.contains(&metric) {
            continue;
        }
        let (kind, series) = match source {
            Source::Raw(blocks) => {
                let Some(series) = scan_raw_metric(
                    blocks,
                    &metric,
                    start,
                    end - 1,
                    cfg.max_points_per_build,
                    tier.bucket_ns(),
                )?
                else {
                    skipped.insert(metric);
                    continue;
                };
                let mut kind = String::from("Gauge");
                for b in blocks {
                    if !kinds.contains_key(&b.path) {
                        kinds.insert(b.path.clone(), Scanner::metric_kinds(&b.path)?);
                    }
                    if let Some(k) = kinds.get(&b.path).and_then(|m| m.get(&metric)) {
                        kind = k.clone();
                        break;
                    }
                }
                (kind, series)
            }
            Source::Rollup(blocks) => {
                let Some(found) = merge_rollup_metric(blocks, &metric, cfg.max_points_per_build)?
                else {
                    skipped.insert(metric);
                    continue;
                };
                found
            }
        };
        builder.add_metric(&metric, &kind, &series)?;
    }
    builder.finish(skipped.into_iter().collect())
}

/// Process-wide rollup counters, rendered by the metrics endpoint.
struct Counters {
    built: [AtomicU64; 2],
    deferred: [AtomicU64; 2],
    backlog_age_secs: [AtomicU64; 2],
    bytes: [AtomicU64; 2],
    queries: [AtomicU64; 2],
    rows_read: [AtomicU64; 2],
}

static COUNTERS: Counters = Counters {
    built: [AtomicU64::new(0), AtomicU64::new(0)],
    deferred: [AtomicU64::new(0), AtomicU64::new(0)],
    backlog_age_secs: [AtomicU64::new(0), AtomicU64::new(0)],
    bytes: [AtomicU64::new(0), AtomicU64::new(0)],
    queries: [AtomicU64::new(0), AtomicU64::new(0)],
    rows_read: [AtomicU64::new(0), AtomicU64::new(0)],
};

/// Records that a query read `rows` buckets from `tier`.
pub fn record_rollup_read(tier: Tier, rows: u64) {
    crate::storage::scanner::count(crate::storage::scanner::Count::RowsDecoded, rows);
    COUNTERS.queries[tier.index()].fetch_add(1, Ordering::Relaxed);
    COUNTERS.rows_read[tier.index()].fetch_add(rows, Ordering::Relaxed);
}

/// Rollup counters by tier (`Tier::NAMES` order).
#[derive(Debug, Clone, Copy, Default)]
pub struct RollupMetricsSnapshot {
    pub windows_built: [u64; 2],
    pub windows_deferred: [u64; 2],
    /// Age of the oldest settled window that is not built yet.
    pub backlog_age_secs: [u64; 2],
    pub bytes: [u64; 2],
    /// Queries that read the tier.
    pub queries: [u64; 2],
    /// Bucket rows those queries read.
    pub rows_read: [u64; 2],
}

pub fn rollup_metrics_snapshot() -> RollupMetricsSnapshot {
    let load = |a: &[AtomicU64; 2]| [a[0].load(Ordering::Relaxed), a[1].load(Ordering::Relaxed)];
    RollupMetricsSnapshot {
        windows_built: load(&COUNTERS.built),
        windows_deferred: load(&COUNTERS.deferred),
        backlog_age_secs: load(&COUNTERS.backlog_age_secs),
        bytes: load(&COUNTERS.bytes),
        queries: load(&COUNTERS.queries),
        rows_read: load(&COUNTERS.rows_read),
    }
}

/// What one build pass did.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct PassStats {
    pub built_5m: usize,
    pub built_1h: usize,
    pub deferred: usize,
}

/// Rollup builder state: the tier indexes and what feeds them.
pub struct RollupService {
    raw: Arc<RwLock<BlockIndex>>,
    raw_hold: RetentionHold,
    five_hold: RetentionHold,
    storage: BlockConfig,
    cfg: RollupConfig,
    five: Arc<RwLock<BlockIndex>>,
    hour: Arc<RwLock<BlockIndex>>,
    five_store: Arc<BlockIndexStore>,
    hour_store: Arc<BlockIndexStore>,
    five_dir: PathBuf,
    hour_dir: PathBuf,
}

/// Loads a tier's index and brings it in line with its directory: stale temp
/// files go, blocks whose file vanished are dropped, and blocks a crash left
/// unindexed are adopted from their footers.
fn reconcile_tier(index: &mut BlockIndex, dir: &Path, tier: Tier) -> Result<()> {
    index.retain(|b| b.path.exists());
    let known: HashSet<PathBuf> = index.blocks.iter().map(|b| b.path.clone()).collect();
    for entry in std::fs::read_dir(dir)?.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if name.starts_with(".tmp_") {
            let _ = std::fs::remove_file(&path);
        } else if name.starts_with(tier.prefix())
            && name.ends_with(".parquet")
            && !known.contains(&path)
        {
            match read_rollup_info(&path) {
                Ok(info) => {
                    let rows = parquet::file::metadata::ParquetMetaDataReader::new()
                        .parse_and_finish(&std::fs::File::open(&path)?)
                        .map(|m| m.file_metadata().num_rows().max(0) as usize)
                        .unwrap_or(0);
                    index.add(block_meta(&path, &info, rows));
                }
                Err(e) => tracing::warn!(path = %path.display(), "unreadable rollup block: {e}"),
            }
        }
    }
    Ok(())
}

/// Which hour windows are done.
struct BuiltHours {
    /// Start of every 5m block.
    five: HashSet<i64>,
    /// Start of every 1h block (a day). A day in the 1h tier covers all of its
    /// hours even after retention removed their 5m blocks.
    days: HashSet<i64>,
}

impl BuiltHours {
    fn contains(&self, hour: &i64) -> bool {
        self.five.contains(hour)
            || self
                .days
                .contains(&hour.div_euclid(DAY_NS).saturating_mul(DAY_NS))
    }
}

fn first_gap(from: i64, until: i64, built: &BuiltHours) -> Option<i64> {
    let mut w = from;
    while w < until {
        if !built.contains(&w) {
            return Some(w);
        }
        w += HOUR_NS;
    }
    None
}

impl RollupService {
    pub fn open(
        data_dir: &Path,
        raw: Arc<RwLock<BlockIndex>>,
        raw_hold: RetentionHold,
        storage: BlockConfig,
        cfg: RollupConfig,
    ) -> Result<Arc<Self>> {
        let open_tier =
            |tier: Tier| -> Result<(PathBuf, Arc<RwLock<BlockIndex>>, Arc<BlockIndexStore>)> {
                let dir = data_dir.join("rollups").join(tier.dir_name());
                std::fs::create_dir_all(&dir)?;
                let mut index = BlockIndex::new(&dir);
                index.load()?;
                reconcile_tier(&mut index, &dir, tier)?;
                let store = Arc::new(BlockIndexStore::new(&index));
                store.mark_dirty();
                Ok((dir, Arc::new(RwLock::new(index)), store))
            };
        let (five_dir, five, five_store) = open_tier(Tier::FiveMin)?;
        let (hour_dir, hour, hour_store) = open_tier(Tier::OneHour)?;
        Ok(Arc::new(Self {
            raw,
            raw_hold,
            five_hold: RetentionHold::new(),
            storage,
            cfg,
            five,
            hour,
            five_store,
            hour_store,
            five_dir,
            hour_dir,
        }))
    }

    /// The tier indexes, 5-minute then 1-hour.
    pub fn tiers(&self) -> (Arc<RwLock<BlockIndex>>, Arc<RwLock<BlockIndex>>) {
        (self.five.clone(), self.hour.clone())
    }

    /// One pass at wall-clock `now_ns`: builds due windows (bounded), moves the
    /// retention holds, applies tier retention and refreshes the gauges.
    pub async fn pass(&self, now_ns: i64) -> PassStats {
        let mut stats = PassStats::default();
        let settle = self
            .cfg
            .settle_secs
            .max(self.storage.block_duration_secs + SETTLE_MARGIN_SECS) as i64
            * NS;
        // Windows that start before the horizon end before `now - settle`.
        let horizon = (now_ns - settle).div_euclid(HOUR_NS) * HOUR_NS;

        let raw_origin = self
            .raw
            .read()
            .await
            .blocks
            .first()
            .map(|b| b.start_timestamp_ns);
        let mut stalled = false;
        if let Some(origin) = raw_origin {
            let first = self.first_retained_hour(origin, now_ns);
            let built = self.built_hours().await;
            let mut w = first;
            while w < horizon && stats.built_5m < MAX_HOUR_WINDOWS_PER_PASS && !stalled {
                if !built.contains(&w) {
                    match self.build_hour(w).await {
                        Ok(true) => stats.built_5m += 1,
                        Ok(false) => {
                            stats.deferred += 1;
                            stalled = true;
                        }
                        Err(e) => {
                            tracing::warn!(window_start_ns = w, "rollup 5m build failed: {e}");
                            stats.deferred += 1;
                        }
                    }
                }
                w += HOUR_NS;
            }
        }

        let five_origin = self
            .five
            .read()
            .await
            .blocks
            .first()
            .map(|b| b.start_timestamp_ns);
        if let Some(origin) = five_origin {
            let origin_hour = origin.div_euclid(HOUR_NS) * HOUR_NS;
            let mut d = self.first_hour_day(origin, now_ns);
            while d + DAY_NS <= horizon && stats.built_1h < MAX_DAY_WINDOWS_PER_PASS && !stalled {
                let done = self
                    .hour
                    .read()
                    .await
                    .blocks
                    .iter()
                    .any(|b| b.start_timestamp_ns == d);
                if !done {
                    match self.build_day(d, origin_hour).await {
                        Ok(Some(true)) => stats.built_1h += 1,
                        Ok(Some(false)) => {
                            stats.deferred += 1;
                            stalled = true;
                        }
                        Ok(None) => {}
                        Err(e) => {
                            tracing::warn!(window_start_ns = d, "rollup 1h build failed: {e}");
                            stats.deferred += 1;
                        }
                    }
                }
                d += DAY_NS;
            }
        }

        self.refresh_holds_and_gauges(now_ns, horizon).await;
        let everything = OwnershipRegistry::everything();
        if let Err(e) = RetentionPolicy::enforce_scoped_at(
            &self.five,
            &self.five_store,
            self.cfg.retention_5m_days,
            &everything,
            Some(&self.five_hold),
            now_ns,
        )
        .await
        {
            tracing::error!("5m rollup retention failed: {e}");
        }
        if let Err(e) = RetentionPolicy::enforce_scoped_at(
            &self.hour,
            &self.hour_store,
            self.cfg.retention_1h_days,
            &everything,
            None,
            now_ns,
        )
        .await
        {
            tracing::error!("1h rollup retention failed: {e}");
        }
        COUNTERS.built[0].fetch_add(stats.built_5m as u64, Ordering::Relaxed);
        COUNTERS.built[1].fetch_add(stats.built_1h as u64, Ordering::Relaxed);
        COUNTERS.deferred[0].fetch_add(stats.deferred as u64, Ordering::Relaxed);
        stats
    }

    async fn built_hours(&self) -> BuiltHours {
        let starts = |idx: &BlockIndex| -> HashSet<i64> {
            idx.blocks.iter().map(|b| b.start_timestamp_ns).collect()
        };
        BuiltHours {
            five: starts(&*self.five.read().await),
            days: starts(&*self.hour.read().await),
        }
    }

    /// `Ok(false)`: no scan slot is free; try again next pass.
    async fn build_hour(&self, start: i64) -> Result<bool> {
        let Some(_slot) = Scanner::try_reserve_compaction_slots(1) else {
            return Ok(false);
        };
        let blocks = self
            .raw
            .read()
            .await
            .query(start, start + HOUR_NS - 1, None);
        let (storage, cfg, dir) = (
            self.storage.clone(),
            self.cfg.clone(),
            self.five_dir.clone(),
        );
        let meta = tokio::task::spawn_blocking(move || {
            build_window(
                &storage,
                &cfg,
                &dir,
                Tier::FiveMin,
                start,
                &Source::Raw(blocks),
            )
        })
        .await
        .map_err(|e| Error::Internal(format!("rollup build panicked: {e}")))??;
        self.five.write().await.add(meta);
        self.five_store.mark_dirty();
        Ok(true)
    }

    /// The first hour the 5m tier builds, for a raw tier starting at `origin`. A 1h day
    /// needs all 24 of its 5m hours, so 5m must reach back to the first day the 1h tier
    /// keeps; a shorter 5m start would leave those days unbuildable. Hours wholly before
    /// that day are not built, so the builder and the raw hold start at the same hour.
    fn first_retained_hour(&self, origin: i64, now_ns: i64) -> i64 {
        let origin_hour = origin.div_euclid(HOUR_NS) * HOUR_NS;
        origin_hour.max(self.first_hour_day(origin, now_ns))
    }

    /// The first day the 1h tier builds, for a 5m tier starting at `origin`. Retention
    /// keeps a block whose end is at or after `now - retention_1h_days`, so the day
    /// holding that instant is the first worth building. Days wholly before it would be
    /// deleted on the pass that built them, then rebuilt forever. The builder and the 5m
    /// hold must agree on this day, or the 5m tier keeps its oldest blocks.
    fn first_hour_day(&self, origin: i64, now_ns: i64) -> i64 {
        let kept_from = now_ns - self.cfg.retention_1h_days as i64 * DAY_NS;
        let origin_day = origin.div_euclid(DAY_NS) * DAY_NS;
        origin_day.max(kept_from.div_euclid(DAY_NS) * DAY_NS)
    }

    /// `Ok(None)`: the day is not complete yet.
    async fn build_day(&self, start: i64, origin_hour: i64) -> Result<Option<bool>> {
        let blocks = self
            .five
            .read()
            .await
            .query(start, start + DAY_NS - 1, None);
        let have: HashSet<i64> = blocks.iter().map(|b| b.start_timestamp_ns).collect();
        // Hours before the first 5m block hold nothing to wait for.
        let missing = (0..24)
            .map(|h| start + h * HOUR_NS)
            .any(|w| w >= origin_hour && !have.contains(&w));
        if missing {
            return Ok(None);
        }
        let Some(_slot) = Scanner::try_reserve_compaction_slots(1) else {
            return Ok(Some(false));
        };
        let (storage, cfg, dir) = (
            self.storage.clone(),
            self.cfg.clone(),
            self.hour_dir.clone(),
        );
        let meta = tokio::task::spawn_blocking(move || {
            build_window(
                &storage,
                &cfg,
                &dir,
                Tier::OneHour,
                start,
                &Source::Rollup(blocks),
            )
        })
        .await
        .map_err(|e| Error::Internal(format!("rollup build panicked: {e}")))??;
        self.hour.write().await.add(meta);
        self.hour_store.mark_dirty();
        Ok(Some(true))
    }

    /// A source tier may only be retired up to where its successor is durable.
    async fn refresh_holds_and_gauges(&self, now_ns: i64, horizon: i64) {
        let raw_origin = self
            .raw
            .read()
            .await
            .blocks
            .first()
            .map(|b| b.start_timestamp_ns);
        let built = self.built_hours().await;
        let hour_starts = &built.days;

        let raw_gap = raw_origin
            .and_then(|o| first_gap(self.first_retained_hour(o, now_ns), horizon, &built));
        self.raw_hold.set(raw_gap.unwrap_or(horizon));

        let five_origin = self
            .five
            .read()
            .await
            .blocks
            .first()
            .map(|b| b.start_timestamp_ns);
        let mut day_gap = None;
        if let Some(o) = five_origin {
            let mut d = self.first_hour_day(o, now_ns);
            while hour_starts.contains(&d) {
                d += DAY_NS;
            }
            self.five_hold.set(d);
            if d + DAY_NS <= horizon {
                day_gap = Some(d);
            }
        }
        let age = |gap: Option<i64>| gap.map_or(0, |g| ((now_ns - g).max(0) / NS) as u64);
        COUNTERS.backlog_age_secs[0].store(age(raw_gap), Ordering::Relaxed);
        COUNTERS.backlog_age_secs[1].store(age(day_gap), Ordering::Relaxed);
        for (i, idx) in [&self.five, &self.hour].into_iter().enumerate() {
            let bytes = idx.read().await.total_bytes();
            COUNTERS.bytes[i].store(bytes, Ordering::Relaxed);
        }
    }
}

/// Running rollup tasks.
pub struct RollupHandle {
    service: Arc<RollupService>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
}

impl RollupHandle {
    pub fn service(&self) -> &Arc<RollupService> {
        &self.service
    }

    /// Stops the build loop and flushes both sidecars, bounded by `timeout`.
    pub async fn shutdown(self, timeout: Duration) {
        let _ = self.shutdown_tx.send(true);
        let _ = tokio::time::timeout(timeout, async {
            for task in self.tasks {
                let _ = task.await;
            }
        })
        .await;
    }
}

/// Opens the tier indexes under `data_dir/rollups` and starts the build loop
/// and one persistence loop per tier.
pub fn start_rollups(
    data_dir: &Path,
    raw: Arc<RwLock<BlockIndex>>,
    raw_hold: RetentionHold,
    storage: BlockConfig,
    cfg: RollupConfig,
    persist_interval_secs: u64,
) -> Result<RollupHandle> {
    let interval = Duration::from_secs(cfg.interval_secs.max(10));
    let service = RollupService::open(data_dir, raw, raw_hold, storage, cfg)?;
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let persist = Duration::from_secs(persist_interval_secs.max(1));
    let mut tasks = vec![
        tokio::spawn(run_index_persist_loop(
            service.five.clone(),
            service.five_store.clone(),
            persist,
            shutdown_rx.clone(),
        )),
        tokio::spawn(run_index_persist_loop(
            service.hour.clone(),
            service.hour_store.clone(),
            persist,
            shutdown_rx.clone(),
        )),
    ];
    let svc = service.clone();
    let mut shutdown = shutdown_rx;
    tasks.push(tokio::spawn(async move {
        // Off-phase from the compactor so the two do not always collide.
        let mut wait = interval / 2;
        loop {
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        return;
                    }
                }
            }
            wait = interval;
            let now = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0);
            let stats = svc.pass(now).await;
            if stats != PassStats::default() {
                tracing::info!(?stats, "rollup pass complete");
            }
        }
    }));
    Ok(RollupHandle {
        service,
        tasks,
        shutdown_tx,
    })
}

#[cfg(test)]
mod cancel_tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use crate::storage::scanner::{cancel_on_drop, carry_cancel};

    #[tokio::test]
    async fn a_dropped_query_stops_a_rollup_read() {
        let block = BlockMetadata {
            path: "no-such-block".into(),
            start_timestamp_ns: 1,
            end_timestamp_ns: 1,
            row_count: 1,
            size_bytes: 0,
            metric_names: Default::default(),
            label_names: Default::default(),
            label_values: Default::default(),
            services: Default::default(),
            signal_type: crate::models::storage::SignalType::Metrics,
            wal_range: None,
            log_counts: None,
            source_crc: None,
        };
        let read = cancel_on_drop(async {
            carry_cancel(move || read_tier(&[block], "up", &[(0, 2)], None, &RowBudget::new(10)))
        })
        .await;
        let error = read().err().unwrap();
        assert!(error.to_string().contains("query cancelled"), "{error}");
    }
}
