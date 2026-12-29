//! Writing a block file: one Parquet file with the layout the scanner prunes on.

use crate::config::compression_from_name;
use crate::error::{Error, Result};
use crate::storage::index_region::{RegionPointer, REGION_FORMAT_VERSION, REGION_ZSTD_VERSION};
use crate::storage::log_index::{LogIndexTable, LOG_INDEX_FOOTER_KEY};
use crate::storage::series_index::{SeriesTable, SERIES_INDEX_FOOTER_KEY};
use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use parquet::schema::types::ColumnPath;
use std::fs::File;
use std::path::{Path, PathBuf};

/// Columns that carry a bloom filter.
///
/// Chosen because they are the columns a query filters on *before* it can skip
/// anything: the metric name selects which blocks are relevant at all, and the
/// service name is the second-level discriminator. `timestamp_ns` is already
/// covered exactly by row-group statistics, which are cheaper and exact, so a
/// bloom filter there would add size for no pruning power.
const BLOOM_METRIC_NAME: &str = "metric_name";
const BLOOM_SERVICE_NAME: &str = "service_name";
const BLOOM_TRACE_ID: &str = "trace_id";

/// The log body column, which is written without a dictionary.
const PLAIN_BODY_COLUMN: &str = "body";

/// Bloom filter false-positive probability.
///
/// The reader treats a positive as "the value might be present" and decodes the
/// row group anyway, so this only affects how often that happens — never
/// correctness.
const BLOOM_FPP: f64 = 0.01;
/// Footer key listing source block filenames replaced by a compacted block.
pub const COMPACTED_SOURCES_FOOTER_KEY: &str = "parqtel.compacted_sources";

/// Truncation length for the column index, in bytes.
///
/// Long enough to keep a full path, short enough that a pathological label
/// value cannot bloat the footer.
const COLUMN_INDEX_TRUNCATE_LENGTH: usize = 64;

/// Target data page size, in bytes.
///
/// Smaller than the Parquet default so the column index has pages finer than
/// `row_group_size` to point at.
const DATA_PAGE_SIZE_LIMIT: usize = 512 * 1024;

/// The per-block index a file carries in its footer.
#[derive(Clone, Copy)]
pub enum FooterIndex<'a> {
    /// A metric block's series table.
    Series(&'a SeriesTable),
    /// A log block's skip index.
    Logs(&'a LogIndexTable),
}

/// Footer key/values known before any row is written: the WAL span the block
/// makes durable and the sources it replaces. The per-block index is not here:
/// it is written as a region after the last row group, and its pointer is added
/// to the footer when the file closes.
fn footer_metadata_with_sources(
    wal_range: Option<(u64, u64)>,
    compacted_sources: &[PathBuf],
) -> Result<Option<Vec<parquet::file::metadata::KeyValue>>> {
    use parquet::file::metadata::KeyValue;
    let mut out = Vec::new();
    if let Some(range) = wal_range {
        out.push(KeyValue::new(
            crate::wal::WAL_RANGE_FOOTER_KEY.to_string(),
            crate::wal::encode_wal_range(range),
        ));
    }
    if !compacted_sources.is_empty() {
        let names = compacted_sources
            .iter()
            .map(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .ok_or_else(|| Error::Internal("invalid compacted source filename".into()))
            })
            .collect::<Result<Vec<_>>>()?;
        out.push(KeyValue::new(
            COMPACTED_SOURCES_FOOTER_KEY.to_string(),
            serde_json::to_string(&names).map_err(Error::Serde)?,
        ));
    }
    Ok(if out.is_empty() { None } else { Some(out) })
}

/// Reads compacted source filenames from a block footer, opening the block
/// through the configured store. A block that lives in a bucket has no file at
/// its logical local path, so a plain `File::open` there reads nothing, or the
/// wrong file.
pub fn read_compacted_sources(path: &Path) -> Result<Vec<PathBuf>> {
    let file = crate::storage::block_store::open(path)?;
    read_compacted_sources_from(&file)
}

/// As [`read_compacted_sources`], for a block that is already open.
pub fn read_compacted_sources_from<R: parquet::file::reader::ChunkReader>(
    file: &R,
) -> Result<Vec<PathBuf>> {
    let metadata = parquet::file::metadata::ParquetMetaDataReader::new()
        .parse_and_finish(file)
        .map_err(|e| Error::Parquet(e.to_string()))?;
    let value = metadata
        .file_metadata()
        .key_value_metadata()
        .and_then(|items| {
            items
                .iter()
                .find(|item| item.key == COMPACTED_SOURCES_FOOTER_KEY)
        })
        .and_then(|item| item.value.as_deref());
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    let names: Vec<String> = serde_json::from_str(value).map_err(Error::Serde)?;
    names
        .into_iter()
        .map(|name| {
            let path = PathBuf::from(name);
            if path.components().count() != 1
                || path.file_name() != Some(path.as_os_str())
                || path
                    .extension()
                    .is_none_or(|extension| extension != "parquet")
                || path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.starts_with(".tmp_"))
            {
                return Err(Error::Internal(
                    "compacted source footer contains an invalid block filename".into(),
                ));
            }
            Ok(path)
        })
        .collect()
}

pub(crate) fn sync_parent_dir(path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        File::open(parent)?.sync_all()?;
    }
    Ok(())
}

/// The block file, taking the CRC32 of the bytes as they are written.
struct Checksummed {
    file: File,
    crc: crc32fast::Hasher,
}

impl std::io::Write for Checksummed {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let written = self.file.write(buf)?;
        self.crc.update(&buf[..written]);
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

/// Incremental Parquet block writer used by streaming compaction.
pub(crate) struct BlockFileWriter {
    writer: ArrowWriter<Checksummed>,
    sync_file: File,
    /// Index texts (footer key, text) written as regions when the file closes,
    /// after the last row group.
    regions: Vec<(&'static str, String)>,
}

impl BlockFileWriter {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn create(
        path: &Path,
        schema: arrow::datatypes::SchemaRef,
        compression: &str,
        compression_level: Option<i32>,
        row_group_size: usize,
        wal_range: Option<(u64, u64)>,
        index: Option<FooterIndex<'_>>,
        compacted_sources: &[PathBuf],
    ) -> Result<Self> {
        let footer = footer_metadata_with_sources(wal_range, compacted_sources)?;
        let properties = writer_properties(
            &schema,
            compression,
            compression_level,
            row_group_size,
            footer,
        );
        let file = File::create(path)?;
        let sync_file = file.try_clone()?;
        let file = Checksummed {
            file,
            crc: Default::default(),
        };
        let writer = ArrowWriter::try_new(file, schema, Some(properties))
            .map_err(|e| Error::Parquet(e.to_string()))?;
        let mut this = Self {
            writer,
            sync_file,
            regions: Vec::new(),
        };
        match index {
            Some(FooterIndex::Series(t)) => {
                this.append_index(SERIES_INDEX_FOOTER_KEY, t.to_footer_value()?)
            }
            Some(FooterIndex::Logs(t)) => {
                this.append_index(LOG_INDEX_FOOTER_KEY, t.to_footer_value()?)
            }
            None => {}
        }
        Ok(this)
    }

    /// Queues a per-block index (`key` is its footer key). It is written as a raw
    /// region after the last row group when the file closes, and the footer keeps
    /// a pointer to it.
    pub(crate) fn append_index(&mut self, key: &'static str, text: String) {
        self.regions.push((key, text));
    }

    /// Writes the queued index regions after the last row group, and adds their
    /// pointers to the footer.
    fn write_regions(&mut self) -> Result<()> {
        if self.regions.is_empty() {
            return Ok(());
        }
        // The regions must start after the last row group's bytes.
        self.writer
            .flush()
            .map_err(|e| Error::Parquet(e.to_string()))?;
        for (key, text) in std::mem::take(&mut self.regions) {
            let offset = self.writer.bytes_written() as u64;
            // Format 2 stores the zstd payload directly. Text that is plain JSON
            // (a series table that did not compress) stays format 1.
            let (v, bytes) =
                match text.strip_prefix(crate::storage::series_index::COMPRESSED_FOOTER_PREFIX) {
                    Some(payload) => {
                        let zstd = STANDARD
                            .decode(payload)
                            .map_err(|e| Error::Internal(format!("index zstd encoding: {e}")))?;
                        (REGION_ZSTD_VERSION, zstd)
                    }
                    None => (REGION_FORMAT_VERSION, text.into_bytes()),
                };
            self.writer.write_all(&bytes)?;
            let pointer = RegionPointer::for_bytes(v, offset, &bytes);
            self.append_footer(key, pointer.to_footer_value()?);
        }
        Ok(())
    }

    /// Adds a footer key written when the file closes.
    pub(crate) fn append_footer(&mut self, key: &str, value: String) {
        self.writer
            .append_key_value_metadata(parquet::file::metadata::KeyValue::new(
                key.to_string(),
                value,
            ));
    }

    pub(crate) fn write(&mut self, batch: &arrow::record_batch::RecordBatch) -> Result<()> {
        self.writer
            .write(batch)
            .map_err(|e| Error::Parquet(e.to_string()))
    }

    /// Finishes the file and returns the CRC32 of its bytes.
    pub(crate) fn close(mut self) -> Result<u32> {
        self.write_regions()?;
        let file = self
            .writer
            .into_inner()
            .map_err(|e| Error::Parquet(e.to_string()))?;
        Ok(file.crc.finalize())
    }

    /// [`Self::close`], and waits for the file to reach disk.
    pub(crate) fn close_and_sync(mut self) -> Result<u32> {
        self.write_regions()?;
        let Self {
            writer, sync_file, ..
        } = self;
        let file = writer
            .into_inner()
            .map_err(|e| Error::Parquet(e.to_string()))?;
        sync_file.sync_all()?;
        Ok(file.crc.finalize())
    }
}

/// Writes one block to Parquet, splitting it into `row_group_size`-row groups.
///
/// `row_group_size` is not cosmetic: the scanner skips whole row groups whose
/// timestamp statistics fall outside a query window, so this is what decides
/// whether a narrow query decodes a slice of the block or all of it. It comes
/// from `BlockConfig::row_group_size` (100k for metrics, 20k for logs by
/// default). A zero would be rejected by Parquet itself, so it is clamped.
pub fn write_block_file(
    path: &Path,
    record_batch: arrow::record_batch::RecordBatch,
    compression: &str,
    compression_level: Option<i32>,
    row_group_size: usize,
    wal_range: Option<(u64, u64)>,
    index: Option<FooterIndex<'_>>,
) -> Result<u32> {
    let mut writer = BlockFileWriter::create(
        path,
        record_batch.schema(),
        compression,
        compression_level,
        row_group_size,
        wal_range,
        index,
        &[],
    )?;
    writer.write(&record_batch)?;
    writer.close()
}

fn writer_properties(
    schema: &arrow::datatypes::Schema,
    compression: &str,
    compression_level: Option<i32>,
    row_group_size: usize,
    footer: Option<Vec<parquet::file::metadata::KeyValue>>,
) -> WriterProperties {
    // Only span blocks: logs carry a nullable trace_id too, but nothing prunes
    // log row groups by it. `parent_span_id` exists only in the span schema.
    let is_span_block = schema.column_with_name("parent_span_id").is_some();
    WriterProperties::builder()
        .set_key_value_metadata(footer)
        .set_compression(compression_from_name(compression, compression_level))
        .set_writer_version(WriterVersion::PARQUET_2_0)
        .set_max_row_group_row_count(Some(row_group_size.max(1)))
        // A bloom filter per row group lets the reader reject a row group for a
        // metric it does not contain without decoding any page. A metrics block
        // holds many metric names, so time-range statistics alone cannot narrow
        // a single-metric query: every row group overlaps in time and all of
        // them were being decoded.
        // Per-column, so only these two pay the size cost. Enabling it for
        // every column would bloat blocks with filters nothing reads.
        // Log bodies are nearly all distinct, so a dictionary only costs a hash
        // per row to write and a copy per row to read, and falls back to plain
        // pages once it outgrows its page anyway.
        .set_column_dictionary_enabled(ColumnPath::from(PLAIN_BODY_COLUMN), false)
        // `set_bloom_filter_fpp` at the default level enables a filter on every
        // column in parquet 60, so the default is switched off again below and
        // each column gets its own fpp.
        .set_bloom_filter_enabled(false)
        .set_column_bloom_filter_enabled(ColumnPath::from(BLOOM_METRIC_NAME), true)
        .set_column_bloom_filter_fpp(ColumnPath::from(BLOOM_METRIC_NAME), BLOOM_FPP)
        .set_column_bloom_filter_enabled(ColumnPath::from(BLOOM_SERVICE_NAME), true)
        .set_column_bloom_filter_fpp(ColumnPath::from(BLOOM_SERVICE_NAME), BLOOM_FPP)
        // Default false-positive probability. Named so the trade is visible:
        // a filter this good costs roughly 10 bits per distinct value. Set
        // before the enable flag: the fpp setter turns the filter on.
        .set_column_bloom_filter_fpp(ColumnPath::from(BLOOM_TRACE_ID), BLOOM_FPP)
        .set_column_bloom_filter_enabled(ColumnPath::from(BLOOM_TRACE_ID), is_span_block)
        // Page-level statistics plus a bounded column index. Row-group
        // statistics are all-or-nothing at `row_group_size` granularity; the
        // column index lets a reader skip a *page* inside a group.
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_column_index_truncate_length(Some(COLUMN_INDEX_TRUNCATE_LENGTH))
        // Bound the page size so the column index has finer granularity than a
        // whole row group would otherwise give.
        .set_data_page_size_limit(DATA_PAGE_SIZE_LIMIT)
        .build()
}

/// Not a regression test: a measurement. Rewrites the block named by
/// `ZSTD_BLOCK` through the production writer settings at each zstd level, then
/// reads every row back, and prints size, write time and decode time.
///
/// `ZSTD_BLOCK=<path> cargo test -p parqtel-core --release --lib zstd_levels_by_size_and_decode_time -- --ignored --nocapture`
#[cfg(test)]
mod zstd_measurement {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::print_stdout)]
    use super::*;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use std::time::Instant;

    #[test]
    #[ignore = "measurement, needs ZSTD_BLOCK"]
    fn zstd_levels_by_size_and_decode_time() {
        let path = std::env::var("ZSTD_BLOCK").expect("set ZSTD_BLOCK to a block file");
        let builder =
            ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&path).unwrap()).unwrap();
        let schema = builder.schema().clone();
        let group = builder.metadata().row_group(0).num_rows() as usize;
        let rows = builder.metadata().file_metadata().num_rows();
        let batches: Vec<_> = builder.build().unwrap().map(|b| b.unwrap()).collect();
        println!("rows={rows} row_group_rows={group}");
        let dir = tempfile::tempdir().unwrap();
        for level in [1, 3, 6, 9, 12] {
            let out = dir.path().join(format!("level{level}.parquet"));
            let started = Instant::now();
            let mut writer = BlockFileWriter::create(
                &out,
                schema.clone(),
                "zstd",
                Some(level),
                group,
                None,
                None,
                &[],
            )
            .unwrap();
            for batch in &batches {
                writer.write(batch).unwrap();
            }
            writer.close().unwrap();
            let write_ms = started.elapsed().as_millis();
            let bytes = std::fs::metadata(&out).unwrap().len();
            let started = Instant::now();
            let reader =
                ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&out).unwrap())
                    .unwrap()
                    .build()
                    .unwrap();
            let decoded: usize = reader.map(|b| b.unwrap().num_rows()).sum();
            println!(
                "level={level} bytes={bytes} write_ms={write_ms} decode_ms={} rows_decoded={decoded}",
                started.elapsed().as_millis()
            );
        }
    }

    /// As above, but varies `row_group_size` at zstd level 3 and reports the
    /// footer size, which every cold range read pays, next to decode time.
    ///
    /// `ZSTD_BLOCK=<path> cargo test -p parqtel-core --release --lib row_group_size_by_footer_and_decode -- --ignored --nocapture`
    #[test]
    #[ignore = "measurement, needs ZSTD_BLOCK"]
    fn row_group_size_by_footer_and_decode() {
        let path = std::env::var("ZSTD_BLOCK").expect("set ZSTD_BLOCK to a block file");
        let builder =
            ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&path).unwrap()).unwrap();
        let schema = builder.schema().clone();
        let rows = builder.metadata().file_metadata().num_rows();
        let batches: Vec<_> = builder.build().unwrap().map(|b| b.unwrap()).collect();
        println!("rows={rows}");
        let dir = tempfile::tempdir().unwrap();
        for group in [10_000usize, 50_000, 100_000, 250_000, 1_000_000] {
            let out = dir.path().join(format!("group{group}.parquet"));
            let mut writer = BlockFileWriter::create(
                &out,
                schema.clone(),
                "zstd",
                Some(3),
                group,
                None,
                None,
                &[],
            )
            .unwrap();
            for batch in &batches {
                writer.write(batch).unwrap();
            }
            writer.close().unwrap();
            let bytes = std::fs::metadata(&out).unwrap().len();
            let raw = std::fs::read(&out).unwrap();
            // The last 8 bytes are the footer length (u32 LE) and the magic.
            let footer = u32::from_le_bytes(raw[raw.len() - 8..raw.len() - 4].try_into().unwrap());
            let started = Instant::now();
            let reader =
                ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&out).unwrap())
                    .unwrap();
            let groups = reader.metadata().num_row_groups();
            // Where the bytes go, so a size change can be put on a column.
            let mut per_column: std::collections::BTreeMap<String, i64> = Default::default();
            for rg in reader.metadata().row_groups() {
                for column in rg.columns() {
                    *per_column.entry(column.column_path().string()).or_default() +=
                        column.compressed_size();
                }
            }
            let mut top: Vec<_> = per_column.into_iter().collect();
            top.sort_by_key(|(_, bytes)| std::cmp::Reverse(*bytes));
            let top: Vec<String> = top
                .iter()
                .take(3)
                .map(|(name, bytes)| format!("{name}={bytes}"))
                .collect();
            println!("  largest columns: {}", top.join(" "));
            let decoded: usize = reader.build().unwrap().map(|b| b.unwrap().num_rows()).sum();
            println!(
                "row_group_size={group} row_groups={groups} bytes={bytes} footer_bytes={footer} decode_ms={} rows_decoded={decoded}",
                started.elapsed().as_millis()
            );
        }
    }

    /// Rewrites the first `ZSTD_MAX_ROWS` rows of a block through the production
    /// writer properties at several row group sizes, with and without
    /// `DELTA_BINARY_PACKED` (dictionary off) on `timestamp_ns`, and prints bytes per
    /// row and the `timestamp_ns` column's share. It separates row group geometry
    /// and column encoding from the merge that produced a block.
    ///
    /// `ZSTD_BLOCK=<path> ZSTD_MAX_ROWS=8000000 cargo test -p parqtel-core --release --lib timestamp_encoding_by_group_size -- --ignored --nocapture`
    #[test]
    #[ignore = "measurement, needs ZSTD_BLOCK"]
    fn timestamp_encoding_by_group_size() {
        use parquet::arrow::ArrowWriter;
        use parquet::basic::Encoding;
        let path = std::env::var("ZSTD_BLOCK").expect("set ZSTD_BLOCK to a block file");
        let max_rows: usize = std::env::var("ZSTD_MAX_ROWS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(8_000_000);
        let builder =
            ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&path).unwrap()).unwrap();
        let schema = builder.schema().clone();
        let mut batches = Vec::new();
        let mut rows = 0usize;
        for batch in builder.build().unwrap() {
            let batch = batch.unwrap();
            rows += batch.num_rows();
            batches.push(batch);
            if rows >= max_rows {
                break;
            }
        }
        println!("rows={rows}");
        let dir = tempfile::tempdir().unwrap();
        for group in [4_000usize, 100_000, 4_000_000] {
            for delta in [false, true] {
                let out = dir.path().join(format!("g{group}_{delta}.parquet"));
                let mut props =
                    writer_properties(&schema, "zstd", Some(1), group, None).into_builder();
                if let Some(bytes) = std::env::var("ZSTD_PAGE_BYTES")
                    .ok()
                    .and_then(|v| v.parse::<usize>().ok())
                {
                    props = props.set_data_page_size_limit(bytes);
                }
                if delta {
                    let ts = ColumnPath::from("timestamp_ns");
                    props = props
                        .set_column_dictionary_enabled(ts.clone(), false)
                        .set_column_encoding(ts, Encoding::DELTA_BINARY_PACKED);
                }
                let mut writer = ArrowWriter::try_new(
                    std::fs::File::create(&out).unwrap(),
                    schema.clone(),
                    Some(props.build()),
                )
                .unwrap();
                for batch in &batches {
                    writer.write(batch).unwrap();
                }
                writer.close().unwrap();
                let bytes = std::fs::metadata(&out).unwrap().len();
                let meta =
                    ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&out).unwrap())
                        .unwrap();
                let mut ts_bytes = 0i64;
                for rg in meta.metadata().row_groups() {
                    for column in rg.columns() {
                        if column.column_path().string() == "timestamp_ns" {
                            ts_bytes += column.compressed_size();
                        }
                    }
                }
                println!(
                    "group={group} delta_ts={delta} groups={} bytes_per_row={:.3} timestamp_ns_per_row={:.3}",
                    meta.metadata().num_row_groups(),
                    bytes as f64 / rows as f64,
                    ts_bytes as f64 / rows as f64
                );
            }
        }
    }

    /// Describes the order of `timestamp_ns` down a block's rows: how often it goes
    /// backwards (once per series boundary if rows are series-then-time), repeats,
    /// and how the forward steps are spread. Reads the first `ZSTD_MAX_ROWS` rows.
    ///
    /// `ZSTD_BLOCK=<path> cargo test -p parqtel-core --release --lib timestamp_order -- --ignored --nocapture`
    #[test]
    #[ignore = "measurement, needs ZSTD_BLOCK"]
    fn timestamp_order() {
        use arrow::array::Int64Array;
        let path = std::env::var("ZSTD_BLOCK").expect("set ZSTD_BLOCK to a block file");
        let max_rows: usize = std::env::var("ZSTD_MAX_ROWS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(8_000_000);
        let builder =
            ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&path).unwrap()).unwrap();
        let column = builder.schema().index_of("timestamp_ns").unwrap();
        let (mut rows, mut back, mut same, mut forward) = (0usize, 0usize, 0usize, 0usize);
        let (mut min_step, mut max_step, mut sum_step) = (i64::MAX, 0i64, 0i128);
        let mut steps = std::collections::HashSet::new();
        let mut distinct = std::collections::HashSet::new();
        let mut previous: Option<i64> = None;
        'read: for batch in builder.build().unwrap() {
            let batch = batch.unwrap();
            let cast =
                arrow::compute::cast(batch.column(column), &arrow::datatypes::DataType::Int64)
                    .unwrap();
            let values = cast.as_any().downcast_ref::<Int64Array>().unwrap();
            for value in values.iter().flatten() {
                if let Some(before) = previous {
                    match value.cmp(&before) {
                        std::cmp::Ordering::Less => back += 1,
                        std::cmp::Ordering::Equal => same += 1,
                        std::cmp::Ordering::Greater => {
                            let step = value - before;
                            forward += 1;
                            min_step = min_step.min(step);
                            max_step = max_step.max(step);
                            sum_step += i128::from(step);
                            if steps.len() < 1_000_000 {
                                steps.insert(step);
                            }
                        }
                    }
                }
                if distinct.len() < 2_000_000 {
                    distinct.insert(value);
                }
                previous = Some(value);
                rows += 1;
                if rows >= max_rows {
                    break 'read;
                }
            }
        }
        println!(
            "rows={rows} goes_back={back} repeats={same} forward={forward} \
             distinct_timestamps={} distinct_forward_steps={} step_min={min_step} step_max={max_step} step_mean={}",
            distinct.len(),
            steps.len(),
            if forward > 0 {
                (sum_step / forward as i128) as i64
            } else {
                0
            }
        );
    }

    /// Sums, over every block in a directory, the bytes a reader must fetch before
    /// it reads any data page: the footer, the index region, the bloom filters and
    /// the page indexes. This is the fixed cost of opening a block.
    ///
    /// `ZSTD_DIR=<dir> cargo test -p parqtel-core --release --lib fixed_open_cost_by_part -- --ignored --nocapture`
    #[test]
    #[ignore = "measurement, needs ZSTD_DIR"]
    fn fixed_open_cost_by_part() {
        let dir = std::env::var("ZSTD_DIR").expect("set ZSTD_DIR to a block directory");
        let mut totals = [0u64; 6];
        let mut kv_total = 0u64;
        let mut by_level: std::collections::BTreeMap<String, (u64, [u64; 6])> = Default::default();
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_string_lossy().to_string();
            if !name.starts_with("m_l") || !name.ends_with(".parquet") {
                continue;
            }
            let file = std::fs::File::open(&path).unwrap();
            let size = file.metadata().unwrap().len();
            let raw = std::fs::read(&path).unwrap();
            let footer = u32::from_le_bytes(raw[raw.len() - 8..raw.len() - 4].try_into().unwrap())
                as u64
                + 8;
            let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(
                file,
                parquet::arrow::arrow_reader::ArrowReaderOptions::new()
                    .with_page_index_policy(parquet::file::metadata::PageIndexPolicy::Optional),
            )
            .unwrap();
            let meta = builder.metadata();
            let (mut bloom, mut colidx, mut offidx) = (0u64, 0u64, 0u64);
            for rg in meta.row_groups() {
                for c in rg.columns() {
                    bloom += c.bloom_filter_length().unwrap_or(0).max(0) as u64;
                    colidx += c.column_index_length().unwrap_or(0).max(0) as u64;
                    offidx += c.offset_index_length().unwrap_or(0).max(0) as u64;
                }
            }
            let region = meta
                .file_metadata()
                .key_value_metadata()
                .and_then(|kv| kv.iter().find(|k| k.key == "parqtel.series_index"))
                .and_then(|k| k.value.as_deref())
                .and_then(|v| {
                    crate::storage::index_region::RegionPointer::from_footer_value(v)
                        .ok()
                        .flatten()
                })
                .map(|p| p.length)
                .unwrap_or(0);
            // Bytes of key/value metadata inside the footer: the series table when
            // it is inline, a short pointer when it is a region.
            let kv: u64 = meta
                .file_metadata()
                .key_value_metadata()
                .map(|kv| {
                    kv.iter()
                        .map(|k| (k.key.len() + k.value.as_deref().map_or(0, str::len)) as u64)
                        .sum()
                })
                .unwrap_or(0);
            kv_total += kv;
            let parts = [size, footer, region, bloom, colidx, offidx];
            let level = name[..4].to_string();
            let entry = by_level.entry(level).or_default();
            entry.0 += 1;
            for (i, v) in parts.iter().enumerate() {
                totals[i] += v;
                entry.1[i] += v;
            }
        }
        let show = |label: &str, n: u64, t: &[u64; 6]| {
            let fixed = t[1] + t[2] + t[3] + t[4] + t[5];
            println!(
                "{label}: blocks={n} file={} footer={} index_region={} bloom={} column_index={} offset_index={} fixed_total={} ({:.1}% of file)",
                t[0], t[1], t[2], t[3], t[4], t[5], fixed, 100.0 * fixed as f64 / t[0] as f64
            );
        };
        for (level, (n, t)) in &by_level {
            show(level, *n, t);
        }
        show("all", by_level.values().map(|v| v.0).sum(), &totals);
        println!("footer key/value metadata bytes, all blocks: {kv_total}");
    }

    /// Rewrites every block in `ZSTD_DIR` through the current writer, keeping its
    /// series table, into `ZSTD_OUT`, so `fixed_open_cost_by_part` can compare blocks
    /// that carry the table inline in the footer with ones that carry it as a region.
    ///
    /// `ZSTD_DIR=<in> ZSTD_OUT=<out> cargo test -p parqtel-core --release --lib rewrite_with_index_region -- --ignored --nocapture`
    #[test]
    #[ignore = "measurement, needs ZSTD_DIR and ZSTD_OUT"]
    fn rewrite_with_index_region() {
        let dir = std::env::var("ZSTD_DIR").expect("set ZSTD_DIR");
        let out = std::path::PathBuf::from(std::env::var("ZSTD_OUT").expect("set ZSTD_OUT"));
        std::fs::create_dir_all(&out).unwrap();
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_string_lossy().to_string();
            if !name.starts_with("m_l") || !name.ends_with(".parquet") {
                continue;
            }
            let file = std::fs::File::open(&path).unwrap();
            let builder =
                ParquetRecordBatchReaderBuilder::try_new(file.try_clone().unwrap()).unwrap();
            // The schema read back carries the source file's key/value metadata,
            // series table included; written as is, the writer would embed that
            // text a second time inside `ARROW:schema`.
            let schema = std::sync::Arc::new(
                builder
                    .schema()
                    .as_ref()
                    .clone()
                    .with_metadata(std::collections::HashMap::<String, String>::new()),
            );
            let group = builder.metadata().row_group(0).num_rows() as usize;
            let text = crate::storage::index_region::index_text(
                &file,
                builder.metadata(),
                crate::storage::SERIES_INDEX_FOOTER_KEY,
            )
            .unwrap()
            .expect("block has a series table");
            let table = crate::storage::SeriesTable::from_footer_value(&text).unwrap();
            let batches: Vec<_> = builder.build().unwrap().map(|b| b.unwrap()).collect();
            let dest = out.join(&name);
            let mut writer = BlockFileWriter::create(
                &dest,
                schema,
                "zstd",
                Some(3),
                group,
                None,
                Some(FooterIndex::Series(&table)),
                &[],
            )
            .unwrap();
            for batch in &batches {
                writer.write(batch).unwrap();
            }
            writer.close().unwrap();
        }
    }

    /// Sums the bytes each column spends on bloom filters, so a block's size can
    /// be attributed to them.
    ///
    /// `ZSTD_BLOCK=<path> cargo test -p parqtel-core --release --lib bloom_filter_bytes_by_column -- --ignored --nocapture`
    #[test]
    #[ignore = "measurement, needs ZSTD_BLOCK"]
    fn bloom_filter_bytes_by_column() {
        let path = std::env::var("ZSTD_BLOCK").expect("set ZSTD_BLOCK to a block file");
        let builder =
            ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&path).unwrap()).unwrap();
        let meta = builder.metadata();
        let mut per_column: std::collections::BTreeMap<String, (i64, i64)> = Default::default();
        for group in meta.row_groups() {
            for column in group.columns() {
                let entry = per_column.entry(column.column_path().string()).or_default();
                entry.0 += column.bloom_filter_length().unwrap_or(0) as i64;
                entry.1 += column.compressed_size();
            }
        }
        let file = std::fs::metadata(&path).unwrap().len();
        println!(
            "file_bytes={file} row_groups={} rows={}",
            meta.num_row_groups(),
            meta.file_metadata().num_rows()
        );
        let mut total = 0;
        for (column, (bloom, data)) in &per_column {
            total += bloom;
            println!("  {column}: bloom_bytes={bloom} data_bytes={data}");
        }
        println!("  total_bloom_bytes={total}");
        // Codec and encodings of the first row group, to tell a codec or encoding
        // change from a change in the data's order.
        // Data pages by encoding in the first group: PLAIN data pages mean the
        // dictionary overflowed and the writer fell back.
        for column in meta.row_group(0).columns() {
            if column.column_path().string() == "timestamp_ns" {
                println!(
                    "  first group timestamp_ns page stats: {:?}",
                    column.page_encoding_stats()
                );
            }
        }
        for column in meta.row_group(0).columns() {
            println!(
                "  first group {}: codec={:?} encodings={:?} uncompressed={} compressed={}",
                column.column_path().string(),
                column.compression(),
                column.encodings().collect::<Vec<_>>(),
                column.uncompressed_size(),
                column.compressed_size()
            );
        }
    }
}
