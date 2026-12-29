use parqtel_core::models::storage::MetricRun;
use parqtel_core::storage::{write_block_file, FooterIndex};
pub use parqtel_core::BlockMetadata;
use parqtel_core::{
    BlockConfig, DataPoint, Error, LabelSet, LogBlockConfig, LogRecord, Metric, MetricKind, Result,
    Span, StorageModel,
};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::sync::Arc;
use uuid::Uuid;

/// Upper bound on distinct values remembered per label in the block index.
const MAX_VALUES_PER_FIELD: usize = 10_000;

/// Uploads a closed block, and removes the local file when the upload fails.
///
/// A block that never reached the authoritative store must not stay on disk. It
/// has no index entry, because its metadata is not returned to the caller, so a
/// later reconcile would adopt it beside the block a replay writes for the same
/// WAL frames and the rows would be stored twice. The WAL still holds those
/// frames, so the replay after the failed flush re-encodes them.
fn publish_or_discard(path: &std::path::Path) -> Result<()> {
    let published = parqtel_core::storage::block_store::store().publish(path);
    if published.is_err() {
        let _ = fs::remove_file(path);
    }
    published
}

/// Distinct label names and (bounded) values seen while writing a block.
///
/// Each distinct [`LabelSet`] is observed once, however many rows share it, and
/// nothing is allocated for a name or value that is already recorded.
#[derive(Default)]
struct LabelIndex {
    names: HashSet<String>,
    values: BTreeMap<String, std::collections::BTreeSet<String>>,
}

impl LabelIndex {
    fn observe(&mut self, labels: &LabelSet) {
        for (k, v) in labels.iter() {
            if !self.names.contains(k) {
                self.names.insert(k.to_string());
            }
            match self.values.get_mut(k) {
                Some(set) => {
                    if set.len() < MAX_VALUES_PER_FIELD && !set.contains(v) {
                        set.insert(v.to_string());
                    }
                }
                None => {
                    let mut set = std::collections::BTreeSet::new();
                    set.insert(v.to_string());
                    self.values.insert(k.to_string(), set);
                }
            }
        }
    }
}

/// Buffers metrics in memory and flushes them to Parquet blocks.
pub struct BlockWriter {
    config: BlockConfig,
    /// Points exactly as they were pushed, one entry per push (or per capacity
    /// split of a push). Nothing is copied or re-encoded until the flush.
    batches: Vec<PushedBatch>,
    rows: usize,
    capacity: usize,
    /// WAL span the block written by the next flush covers; see
    /// [`Self::set_wal_range`].
    wal_range: Option<(u64, u64)>,
    /// Which generation of this shard's writer this is. Starts at 1 and moves on
    /// every time the writer's rows are written out, so the memory buffer can tell
    /// the points a block holds from the ones that arrived afterwards.
    epoch: u64,
}

struct PushedBatch {
    name: Arc<str>,
    kind: MetricKind,
    resource: LabelSet,
    points: Vec<DataPoint>,
}

impl BlockWriter {
    pub fn new(config: BlockConfig) -> Self {
        Self::with_epoch(config, 1)
    }

    /// A writer for generation `epoch` of its shard.
    pub fn with_epoch(config: BlockConfig, epoch: u64) -> Self {
        let capacity = config.max_rows_per_block;
        // Grows on demand: pre-allocating `max_rows_per_block` slots would park
        // hundreds of MB per writer, and every flush swaps in a fresh writer.
        Self {
            config,
            batches: Vec::new(),
            rows: 0,
            capacity,
            wal_range: None,
            epoch,
        }
    }

    /// Records the WAL span `(from, to]` that the next flush makes durable.
    pub fn set_wal_range(&mut self, range: Option<(u64, u64)>) {
        self.wal_range = range;
    }

    /// This writer's generation; see the field docs.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Appends a metric, splitting it across blocks when it does not fit.
    ///
    /// A single metric can carry more points than a whole block (a high-card
    /// burst), which the previous code handled by pushing points until the
    /// buffer filled and then returning an error — leaving the request
    /// *partially* accepted and telling the client to retry a batch that was
    /// already half-ingested. Splitting keeps the invariant the caller relies
    /// on: every point handed to `push` is either fully accepted into a block
    /// or reported as an error, never both.
    ///
    /// Returns the block metadata of each block written along the way.
    pub fn push(&mut self, metric: Metric) -> Result<Vec<BlockMetadata>> {
        let name: Arc<str> = Arc::from(metric.name);
        let resource = metric.resource_attributes;
        let kind = metric.kind;

        let mut flushed = Vec::new();
        let mut remaining = metric.data_points.into_iter();
        let mut left = remaining.len();
        while left > 0 {
            let room = self.capacity.saturating_sub(self.rows);
            if room == 0 {
                flushed.push(self.flush()?);
                continue;
            }
            // One forward pass: each point moves once into the chunk that owns
            // it. Splitting off the tail instead would copy it once per block.
            let take = left.min(room);
            let points: Vec<DataPoint> = remaining.by_ref().take(take).collect();
            left -= take;
            self.rows += take;
            self.batches.push(PushedBatch {
                name: Arc::clone(&name),
                kind,
                resource: resource.clone(),
                points,
            });
        }
        Ok(flushed)
    }

    /// How [`Self::push`] will split `points` points: one `(len, epoch)` per
    /// chunk, where `epoch` is the writer generation the chunk lands in. A
    /// chunk that meets a full writer closes it first, so it lands one epoch
    /// later. The caller feeds the live buffer with exactly these tags, which is
    /// what lets each closed block retire only the rows it owns.
    pub fn split_plan(&self, points: usize) -> Vec<(usize, u64)> {
        let mut plan = Vec::new();
        let (mut rows, mut epoch, mut left) = (self.rows, self.epoch, points);
        while left > 0 {
            let room = self.capacity.saturating_sub(rows);
            if room == 0 {
                rows = 0;
                epoch += 1;
                continue;
            }
            let take = left.min(room);
            plan.push((take, epoch));
            rows += take;
            left -= take;
        }
        plan
    }

    /// Combines several shard writers into one, so a sharded rotator still
    /// produces a **single** Parquet block per flush.
    ///
    /// Sharding the ingest lock without merging here would multiply the block
    /// count — and therefore query fan-out — by the shard count, trading one
    /// problem for a worse one. Merging keeps the on-disk shape identical to
    /// the unsharded rotator: same file count, same size, same row-group
    /// layout.
    ///
    /// Shard writers hold disjoint metric sets by construction (a metric is
    /// always routed to the same shard), so no deduplication is needed; the
    /// merged writer simply re-groups on flush as it always did.
    pub fn merge(writers: Vec<BlockWriter>) -> Result<BlockWriter> {
        let mut config: Option<BlockConfig> = None;
        let mut batches = Vec::new();
        let mut rows = 0;
        for mut w in writers {
            config = Some(w.config.clone());
            rows += w.rows;
            batches.append(&mut w.batches);
        }
        let config =
            config.ok_or_else(|| Error::Internal("Cannot merge an empty writer set".into()))?;
        let capacity = config.max_rows_per_block;
        Ok(BlockWriter {
            config,
            batches,
            rows,
            capacity,
            wal_range: None,
            epoch: 1,
        })
    }

    pub fn len(&self) -> usize {
        self.rows
    }
    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    pub fn flush(&mut self) -> Result<BlockMetadata> {
        if self.rows == 0 {
            return Err(Error::Internal("Cannot flush empty buffer".into()));
        }
        let row_count = self.rows;

        // One pass over the pushed batches: time bounds, and the label index.
        // Label sets are shared between rows of a series, so each distinct set
        // is walked once instead of once per row.
        let mut start_ts = i64::MAX;
        let mut end_ts = i64::MIN;
        let mut metric_names: HashSet<String> = HashSet::new();
        let mut index = LabelIndex::default();
        {
            let mut seen: HashSet<&LabelSet> = HashSet::new();
            for batch in &self.batches {
                if !metric_names.contains(&*batch.name) {
                    metric_names.insert(batch.name.to_string());
                }
                if seen.insert(&batch.resource) {
                    index.observe(&batch.resource);
                }
                for dp in &batch.points {
                    start_ts = start_ts.min(dp.timestamp_ns);
                    end_ts = end_ts.max(dp.timestamp_ns);
                    if seen.insert(&dp.labels) {
                        index.observe(&dp.labels);
                    }
                }
            }
        }

        // Rows are written grouped by metric identity and, inside a group, in
        // time order. That layout is what lets the reader prune row groups by
        // `metric_name`/`service_name` statistics. Groups are ordered by
        // (name, kind, resource); each group sorts by the final query-visible
        // series fingerprint, then time and arrival order. The service label
        // must be merged before sorting, because it is added from the resource.
        type GroupKey<'a> = (&'a str, MetricKind, &'a LabelSet);
        let mut groups: BTreeMap<GroupKey<'_>, Vec<(u64, i64, u32, u32)>> = BTreeMap::new();
        for (bi, batch) in self.batches.iter().enumerate() {
            let keys = groups
                .entry((&batch.name, batch.kind, &batch.resource))
                .or_default();
            keys.reserve(batch.points.len());
            let service = batch
                .resource
                .get("service.name")
                .filter(|value| !value.is_empty());
            let mut fingerprints = HashMap::new();
            for (pi, dp) in batch.points.iter().enumerate() {
                let fingerprint = *fingerprints.entry(dp.labels.addr()).or_insert_with(|| {
                    service.map_or_else(
                        || dp.labels.fingerprint(),
                        |service| dp.labels.with("service.name", service).fingerprint(),
                    )
                });
                keys.push((fingerprint, dp.timestamp_ns, bi as u32, pi as u32));
            }
        }
        let runs: Vec<MetricRun<'_>> = groups
            .into_iter()
            .map(|((name, kind, resource), mut keys)| {
                keys.sort_unstable();
                MetricRun {
                    name,
                    kind,
                    resource,
                    points: keys
                        .iter()
                        .map(|&(_, _, bi, pi)| &self.batches[bi as usize].points[pi as usize])
                        .collect(),
                }
            })
            .collect();
        let (chunk, series) = StorageModel::metric_runs_to_block(&runs)?;
        drop(runs);

        let filename = format!(
            "m_l0_{}_{}_{}.parquet",
            start_ts,
            end_ts,
            Uuid::new_v4().simple()
        );
        let final_path = self.config.data_dir.join(&filename);
        let tmp_path = self.config.data_dir.join(format!(".tmp_{}", filename));

        fs::create_dir_all(&self.config.data_dir)?;
        let source_crc = write_block_file(
            &tmp_path,
            chunk,
            &self.config.compression,
            self.config.compression_level,
            self.config.row_group_size,
            self.wal_range,
            Some(FooterIndex::Series(&series)),
        )?;
        fs::rename(&tmp_path, &final_path)?;
        publish_or_discard(&final_path)?;
        let size_bytes = fs::metadata(&final_path)?.len();
        let source = parqtel_core::storage::block_filter::Source {
            size: size_bytes,
            crc: Some(source_crc),
        };
        parqtel_core::storage::block_filter::write(
            &final_path,
            source,
            &parqtel_core::storage::block_filter::of_series(&series),
        );
        self.batches.clear();
        self.rows = 0;
        self.epoch += 1;

        Ok(BlockMetadata {
            path: final_path,
            start_timestamp_ns: start_ts,
            end_timestamp_ns: end_ts,
            row_count,
            size_bytes,
            metric_names,
            label_names: index.names,
            services: BlockMetadata::services_from_label_values(&index.values),
            label_values: index.values,
            signal_type: parqtel_core::models::storage::SignalType::Metrics,
            wal_range: self.wal_range,
            log_counts: None,
            source_crc: Some(source_crc),
        })
    }
}

/// Buffers logs in memory and flushes them to Parquet blocks.
pub struct LogWriter {
    config: LogBlockConfig,
    buffer: Vec<LogRecord>,
    capacity: usize,
    wal_range: Option<(u64, u64)>,
}

impl LogWriter {
    pub fn new(config: LogBlockConfig) -> Self {
        let capacity = config.max_rows_per_block;
        // Grown on demand — a 200K-row pre-allocation is tens of MB parked
        // per writer and re-allocated on every rotator flush swap.
        Self {
            config,
            buffer: Vec::new(),
            capacity,
            wal_range: None,
        }
    }

    /// Records the WAL span `(from, to]` that the next flush makes durable.
    pub fn set_wal_range(&mut self, range: Option<(u64, u64)>) {
        self.wal_range = range;
    }

    /// Appends a log record, flushing first when the buffer is full.
    ///
    /// Mirrors [`BlockWriter::push`]: rather than rejecting the record the
    /// caller already pushed, the block is closed and the record starts the
    /// next one, so a full buffer can never fail a request.
    pub fn push(&mut self, log: LogRecord) -> Result<Option<BlockMetadata>> {
        let mut flushed = None;
        if self.buffer.len() >= self.capacity {
            flushed = Some(self.flush()?);
        }
        self.buffer.push(log);
        Ok(flushed)
    }

    pub fn len(&self) -> usize {
        self.buffer.len()
    }
    pub fn is_empty(&self) -> bool {
        self.buffer.is_empty()
    }

    pub fn flush(&mut self) -> Result<BlockMetadata> {
        if self.buffer.is_empty() {
            return Err(Error::Internal("Cannot flush empty buffer".into()));
        }
        self.buffer.sort_by_key(|log| log.timestamp_ns);

        let start_ts = self.buffer[0].timestamp_ns;
        let end_ts = self
            .buffer
            .last()
            .ok_or_else(|| Error::Internal("Buffer empty".into()))?
            .timestamp_ns;
        let row_count = self.buffer.len();

        let mut label_names = HashSet::new();
        // Label-value index: distinct values per field collected at
        // flush time so label-value queries stop decoding whole blocks.
        // Capped per field to bound metadata size.
        const MAX_VALUES_PER_FIELD: usize = 10_000;
        let mut label_values: std::collections::BTreeMap<
            String,
            std::collections::BTreeSet<String>,
        > = std::collections::BTreeMap::new();
        for log in &self.buffer {
            for label in log.attributes.keys() {
                label_names.insert(label.clone());
                let entry = label_values.entry(label.clone()).or_default();
                if entry.len() < MAX_VALUES_PER_FIELD {
                    entry.insert(
                        log.attributes
                            .get(label)
                            .map(|s| s.to_string())
                            .unwrap_or_default(),
                    );
                }
            }
            for label in log.resource_attributes.keys() {
                label_names.insert(label.clone());
                let entry = label_values.entry(label.clone()).or_default();
                if entry.len() < MAX_VALUES_PER_FIELD {
                    entry.insert(
                        log.resource_attributes
                            .get(label)
                            .map(|s| s.to_string())
                            .unwrap_or_default(),
                    );
                }
            }
        }

        let (chunk, skip_index) = StorageModel::logs_to_block(&self.buffer)?;
        let filename = format!(
            "logs_{}_{}_{}.parquet",
            start_ts,
            end_ts,
            Uuid::new_v4().simple()
        );
        let final_path = self.config.data_dir.join(&filename);
        let tmp_path = self.config.data_dir.join(format!(".tmp_{}", filename));

        fs::create_dir_all(&self.config.data_dir)?;
        let source_crc = write_block_file(
            &tmp_path,
            chunk,
            &self.config.compression,
            self.config.compression_level,
            self.config.row_group_size,
            self.wal_range,
            Some(FooterIndex::Logs(&skip_index)),
        )?;
        fs::rename(&tmp_path, &final_path)?;
        publish_or_discard(&final_path)?;
        let size_bytes = fs::metadata(&final_path)?.len();
        let source = parqtel_core::storage::block_filter::Source {
            size: size_bytes,
            crc: Some(source_crc),
        };
        parqtel_core::storage::block_filter::write_log(&final_path, source, &skip_index);
        let log_counts = BlockMetadata::count_logs(&self.buffer);
        self.buffer.clear();

        Ok(BlockMetadata {
            log_counts,
            source_crc: Some(source_crc),
            path: final_path,
            start_timestamp_ns: start_ts,
            end_timestamp_ns: end_ts,
            row_count,
            size_bytes,
            metric_names: HashSet::new(),
            label_names,
            label_values,
            signal_type: parqtel_core::models::storage::SignalType::Logs,
            wal_range: self.wal_range,
            services: None,
        })
    }
}

/// Buffers traces in memory and flushes them to Parquet blocks.
pub struct TraceWriter {
    config: BlockConfig,
    buffer: Vec<Span>,
    capacity: usize,
    wal_range: Option<(u64, u64)>,
}

impl TraceWriter {
    pub fn new(config: BlockConfig) -> Self {
        let capacity = config.max_rows_per_block;
        // Span is a large struct (inline arrays + Strings + LabelSet + Vec
        // events/links); at 1M rows a pre-allocation here reserves a
        // multi-hundred-MB chunk every flush cycle. Grow on demand.
        Self {
            config,
            buffer: Vec::new(),
            capacity,
            wal_range: None,
        }
    }

    /// Records the WAL span `(from, to]` that the next flush makes durable.
    pub fn set_wal_range(&mut self, range: Option<(u64, u64)>) {
        self.wal_range = range;
    }

    /// Appends a span, flushing first when the buffer is full.
    ///
    /// Mirrors [`LogWriter::push`].
    pub fn push(&mut self, span: Span) -> Result<Option<BlockMetadata>> {
        let mut flushed = None;
        if self.buffer.len() >= self.capacity {
            flushed = Some(self.flush()?);
        }
        self.buffer.push(span);
        Ok(flushed)
    }

    pub fn len(&self) -> usize {
        self.buffer.len()
    }
    pub fn is_empty(&self) -> bool {
        self.buffer.is_empty()
    }

    pub fn flush(&mut self) -> Result<BlockMetadata> {
        if self.buffer.is_empty() {
            return Err(Error::Internal("Cannot flush empty buffer".into()));
        }
        self.buffer.sort_by_key(|span| span.start_time_ns);

        let start_ts = self.buffer[0].start_time_ns;
        let end_ts = self
            .buffer
            .last()
            .ok_or_else(|| Error::Internal("Buffer empty".into()))?
            .end_time_ns;
        let row_count = self.buffer.len();

        let mut label_names = HashSet::new();
        for span in &self.buffer {
            for label in span.attributes.keys() {
                label_names.insert(label.clone());
            }
        }

        let chunk = StorageModel::traces_to_chunk(&self.buffer)?;
        let filename = format!(
            "traces_{}_{}_{}.parquet",
            start_ts,
            end_ts,
            Uuid::new_v4().simple()
        );
        let final_path = self.config.data_dir.join(&filename);
        let tmp_path = self.config.data_dir.join(format!(".tmp_{}", filename));

        fs::create_dir_all(&self.config.data_dir)?;
        let source_crc = write_block_file(
            &tmp_path,
            chunk,
            &self.config.compression,
            self.config.compression_level,
            self.config.row_group_size,
            self.wal_range,
            None,
        )?;
        fs::rename(&tmp_path, &final_path)?;
        publish_or_discard(&final_path)?;
        let size_bytes = fs::metadata(&final_path)?.len();
        self.buffer.clear();

        Ok(BlockMetadata {
            path: final_path,
            start_timestamp_ns: start_ts,
            end_timestamp_ns: end_ts,
            row_count,
            size_bytes,
            metric_names: HashSet::new(),
            label_names,
            label_values: Default::default(),
            signal_type: parqtel_core::models::storage::SignalType::Traces,
            wal_range: self.wal_range,
            services: None,
            log_counts: None,
            source_crc: Some(source_crc),
        })
    }
}

/// Writes recovered log rows as one block that covers exactly `(from, to]`.
///
/// Startup recovery only. The rows keep their original WAL coverage, so the
/// block's footer names the frames it makes durable and nothing is appended to
/// the WAL. Going through the live rotator would append fresh frames and derive
/// the coverage from the rotator's own cursor, which is what replay must avoid.
///
/// Rows must fit in one block. `LogWriter::push` auto-flushes at capacity, and
/// that flush would write a second block under the same `(from, to]`, breaking
/// exact coverage. Callers split larger spans into batches first.
///
/// The caller owns the commit decision: the WAL may advance to `to` only after
/// the returned block's index receipt is `Durable`.
pub fn write_recovered_logs(
    config: LogBlockConfig,
    rows: Vec<parqtel_core::LogRecord>,
    covers: (u64, u64),
) -> Result<BlockMetadata> {
    if rows.is_empty() {
        return Err(Error::Internal(
            "a recovered block must hold at least one row".into(),
        ));
    }
    if rows.len() > config.max_rows_per_block {
        return Err(Error::Internal(format!(
            "recovered span of {} rows exceeds the block cap of {}; split it into batches",
            rows.len(),
            config.max_rows_per_block
        )));
    }
    let mut writer = LogWriter::new(config);
    writer.set_wal_range(Some(covers));
    for row in rows {
        writer.push(row)?;
    }
    writer.flush()
}

/// Writes one recovered metrics frame as one block that covers exactly `covers`.
///
/// Startup recovery only. A frame is never split across blocks: every block
/// from a frame would carry the same `(from, to]`, so coverage would double.
/// The writer's capacity is raised to the frame's point count when the frame is
/// larger than the configured block size, so one flush writes the whole frame.
/// The block's row groups still follow `row_group_size`.
///
/// The caller owns the commit decision, as for [`write_recovered_logs`].
pub fn write_recovered_metrics(
    mut config: BlockConfig,
    metrics: Vec<Metric>,
    covers: (u64, u64),
) -> Result<BlockMetadata> {
    let points: usize = metrics.iter().map(|m| m.data_points.len()).sum();
    if points == 0 {
        return Err(Error::Internal(
            "a recovered metrics block must hold at least one point".into(),
        ));
    }
    // One frame, one block: lift the cap to this frame's points so `push`
    // never closes a block partway through it.
    config.max_rows_per_block = config.max_rows_per_block.max(points);
    let mut writer = BlockWriter::new(config);
    writer.set_wal_range(Some(covers));
    for metric in metrics {
        let flushed = writer.push(metric)?;
        if !flushed.is_empty() {
            return Err(Error::Internal(
                "recovered frame split across blocks despite the raised cap".into(),
            ));
        }
    }
    writer.flush()
}

/// Writes recovered spans as one block that covers exactly `covers`.
///
/// Startup recovery only, and the same contract as [`write_recovered_metrics`]:
/// one batch is one block, so every block's `(from, to]` is exact. The writer's
/// capacity is raised to the batch size when it exceeds the configured block
/// size, so `push` cannot close a block partway through the batch.
///
/// Recovery writes blocks directly: it does not run the RED bridge or tail
/// sampling, so recovered spans are never re-derived into new metrics and are
/// not re-sampled.
pub fn write_recovered_spans(
    mut config: BlockConfig,
    spans: Vec<parqtel_core::Span>,
    covers: (u64, u64),
) -> Result<BlockMetadata> {
    if spans.is_empty() {
        return Err(Error::Internal(
            "a recovered span block must hold at least one span".into(),
        ));
    }
    config.max_rows_per_block = config.max_rows_per_block.max(spans.len());
    let mut writer = TraceWriter::new(config);
    writer.set_wal_range(Some(covers));
    for span in spans {
        let flushed = writer.push(span)?;
        if flushed.is_some() {
            return Err(Error::Internal(
                "recovered span batch split across blocks despite the raised cap".into(),
            ));
        }
    }
    writer.flush()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::*;
    use parqtel_core::{DataPoint, LabelSet, LogRecord, Metric, MetricKind, MetricValue};
    use tempfile::tempdir;

    fn recovered_log(ts: i64, body: &str) -> LogRecord {
        LogRecord::new(
            ts,
            ts,
            9,
            "INFO".into(),
            body.into(),
            LabelSet::default(),
            LabelSet::default(),
            [0u8; 16],
            [0u8; 8],
            0,
            "".into(),
            "".into(),
        )
    }

    /// Recovered rows must land in a block that covers exactly the original
    /// `(from, to]` they came from. Both the metadata and the footer are checked:
    /// the footer is what startup reads back on the next restart.
    #[test]
    fn recovered_block_covers_exactly_its_original_wal_span() {
        let dir = tempdir().unwrap();
        let config = LogBlockConfig {
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        };
        let rows = vec![recovered_log(10, "a"), recovered_log(10, "a")];
        let meta = write_recovered_logs(config, rows, (10, 50)).unwrap();
        let parquet_files = std::fs::read_dir(dir.path())
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .path()
                    .extension()
                    .is_some_and(|x| x == "parquet")
            })
            .count();
        assert_eq!(parquet_files, 1, "one block, not one per row");

        assert_eq!(
            meta.row_count, 2,
            "both identical observations must survive"
        );
        assert_eq!(meta.wal_range, Some((10, 50)));
        let file = std::fs::File::open(&meta.path).unwrap();
        let builder =
            parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
        let md = builder.metadata().clone();
        let on_disk = md
            .file_metadata()
            .key_value_metadata()
            .and_then(|kv| {
                kv.iter()
                    .find(|e| e.key == parqtel_core::wal::WAL_RANGE_FOOTER_KEY)
                    .and_then(|e| e.value.as_deref())
            })
            .and_then(parqtel_core::wal::decode_wal_range);
        assert_eq!(on_disk, Some((10, 50)), "the footer must carry the span");
    }

    /// A metrics frame larger than `max_rows_per_block` is one block, not one
    /// block per cap-full of points. Every block from a frame would claim the
    /// same `(from, to]`, so the frame must flush once with its exact range.
    #[test]
    fn recovered_metrics_frame_above_the_cap_is_exactly_one_block() {
        let dir = tempdir().unwrap();
        let config = BlockConfig {
            data_dir: dir.path().to_path_buf(),
            max_rows_per_block: 3,
            ..Default::default()
        };
        let points: Vec<DataPoint> = (0..10)
            .map(|i| DataPoint {
                timestamp_ns: 1_000 + i,
                value: MetricValue::Double(i as f64),
                labels: LabelSet::try_from_iter([("pod", "p")]).unwrap(),
            })
            .collect();
        let metric = Metric {
            name: "frame_metric".into(),
            data_points: points,
            ..Default::default()
        };

        let meta = write_recovered_metrics(config, vec![metric], (40, 90)).unwrap();

        assert_eq!(meta.row_count, 10, "every point of the frame survives");
        assert_eq!(meta.wal_range, Some((40, 90)), "one exact span");
        let parquet_files = std::fs::read_dir(dir.path())
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .path()
                    .extension()
                    .is_some_and(|x| x == "parquet")
            })
            .count();
        assert_eq!(parquet_files, 1, "one block for the frame, not one per cap");
    }

    /// A span larger than one block is refused, not split into two blocks that
    /// both claim the same `(from, to]`.
    #[test]
    fn recovered_block_refuses_a_span_larger_than_one_block() {
        let dir = tempdir().unwrap();
        let config = LogBlockConfig {
            data_dir: dir.path().to_path_buf(),
            max_rows_per_block: 1,
            ..Default::default()
        };
        let rows = vec![recovered_log(10, "a"), recovered_log(10, "a")];
        assert!(write_recovered_logs(config, rows, (10, 50)).is_err());
    }

    #[test]
    fn test_block_writer_flush() {
        let dir = tempdir().unwrap();
        let config = BlockConfig {
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        };
        let mut writer = BlockWriter::new(config);
        let metric = Metric {
            name: "test_metric".into(),
            kind: MetricKind::Gauge,
            resource_attributes: LabelSet::try_from_iter(vec![
                ("host", "localhost"),
                ("service.name", "test-svc"),
            ])
            .unwrap_or_default(),
            data_points: vec![DataPoint::new(
                100,
                MetricValue::Double(42.0),
                LabelSet::try_from_iter(vec![("env", "prod")]).unwrap_or_default(),
            )
            .unwrap()],
            ..Default::default()
        };
        writer.push(metric).unwrap();
        let meta = writer.flush().unwrap();
        assert!(meta.path.exists());
        assert_eq!(meta.row_count, 1);
        // The filter was written for this block: nothing to write again.
        assert!(meta.source_crc.is_some());
        assert!(!parqtel_core::storage::Scanner::backfill_filter(&meta).unwrap());
    }

    /// A flushed metric block names the services it holds, taken from the resource
    /// and from point labels; a block with no `service.name` holds none.
    #[test]
    fn flushed_block_records_its_services() {
        let dir = tempdir().unwrap();
        let mut writer = BlockWriter::new(BlockConfig {
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        });
        let metric = |svc: Option<&str>| Metric {
            name: "m".into(),
            kind: MetricKind::Gauge,
            resource_attributes: match svc {
                Some(s) => LabelSet::try_from_iter(vec![("service.name", s)]).unwrap(),
                None => LabelSet::default(),
            },
            data_points: vec![DataPoint::new(
                1,
                MetricValue::Double(1.0),
                LabelSet::try_from_iter(vec![("host", "h")]).unwrap(),
            )
            .unwrap()],
            ..Default::default()
        };
        writer.push(metric(Some("api"))).unwrap();
        writer.push(metric(Some("web"))).unwrap();
        let meta = writer.flush().unwrap();
        assert_eq!(
            meta.services,
            Some(["api".to_string(), "web".to_string()].into())
        );

        writer.push(metric(None)).unwrap();
        let meta = writer.flush().unwrap();
        assert_eq!(meta.services, Some(Default::default()));
    }

    /// The layout the reader's row-group pruning relies on: rows grouped by
    /// (metric, kind, resource) in key order, time-ordered inside a group, ties
    /// kept in arrival order - however the pushes interleaved.
    #[test]
    fn test_flush_groups_rows_by_series_identity_in_time_order() {
        let dir = tempdir().unwrap();
        let mut writer = BlockWriter::new(BlockConfig {
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        });
        let res = |svc: &str| LabelSet::try_from_iter(vec![("service.name", svc)]).unwrap();
        let lab = |h: &str| LabelSet::try_from_iter(vec![("host", h)]).unwrap();
        let pt =
            |ts: i64, v: f64, h: &str| DataPoint::new(ts, MetricValue::Double(v), lab(h)).unwrap();
        let mk = |name: &str, svc: &str, dps: Vec<DataPoint>| Metric {
            name: name.into(),
            kind: MetricKind::Gauge,
            resource_attributes: res(svc),
            data_points: dps,
            ..Default::default()
        };
        // "b" is pushed before "a"; "a" is pushed twice with out-of-order and
        // tied timestamps.
        writer
            .push(mk("b", "s1", vec![pt(50, 1.0, "x"), pt(10, 2.0, "x")]))
            .unwrap();
        writer
            .push(mk("a", "s1", vec![pt(30, 3.0, "y"), pt(20, 4.0, "y")]))
            .unwrap();
        writer
            .push(mk("a", "s1", vec![pt(20, 5.0, "z"), pt(40, 6.0, "z")]))
            .unwrap();
        writer.push(mk("a", "s0", vec![pt(25, 7.0, "w")])).unwrap();
        let meta = writer.flush().unwrap();

        assert_eq!(meta.row_count, 7);
        assert_eq!(meta.start_timestamp_ns, 10);
        assert_eq!(meta.end_timestamp_ns, 50);
        assert_eq!(meta.metric_names.len(), 2);
        let mut names: Vec<_> = meta.label_names.iter().cloned().collect();
        names.sort();
        assert_eq!(names, vec!["host", "service.name"]);
        let hosts: Vec<_> = meta.label_values["host"].iter().cloned().collect();
        assert_eq!(hosts, vec!["w", "x", "y", "z"]);

        let file = std::fs::File::open(&meta.path).unwrap();
        let builder = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            file.try_clone().unwrap(),
        )
        .unwrap();
        let footer = parqtel_core::storage::index_text(
            &file,
            builder.metadata(),
            parqtel_core::storage::SERIES_INDEX_FOOTER_KEY,
        )
        .unwrap()
        .unwrap();
        let mut rows = Vec::new();
        for name in ["a", "b"] {
            let scan = parqtel_core::storage::Scanner::scan_block_filtered(
                meta.clone(),
                name,
                0,
                i64::MAX,
                &parqtel_core::storage::SeriesSelector::all(),
            )
            .unwrap();
            for dp in scan.points {
                let MetricValue::Double(v) = dp.value else {
                    panic!("not a double")
                };
                let host = dp.labels.get("host").unwrap().to_string();
                rows.push((name.to_string(), host, dp.timestamp_ns, v));
            }
        }
        let row = |n: &str, h: &str, t: i64, v: f64| (n.to_string(), h.to_string(), t, v);
        // Groups by (metric, resource): a/s0, a/s1, b/s1. Inside a group each
        // series is one contiguous, time-ordered run. Series order uses final
        // query-visible labels, including `service.name`.
        assert_eq!(rows[0], row("a", "w", 25, 7.0));
        let host_labels = |host: &str| {
            LabelSet::try_from_iter(vec![("host", host), ("service.name", "s1")]).unwrap()
        };
        let hosts = if host_labels("y").fingerprint() < host_labels("z").fingerprint() {
            ["y", "z"]
        } else {
            ["z", "y"]
        };
        let series_rows = |host: &str| match host {
            "y" => vec![row("a", host, 20, 4.0), row("a", host, 30, 3.0)],
            _ => vec![row("a", host, 20, 5.0), row("a", host, 40, 6.0)],
        };
        assert_eq!(
            [rows[1..3].to_vec(), rows[3..5].to_vec()],
            [series_rows(hosts[0]), series_rows(hosts[1])]
        );
        assert_eq!(rows[5..], [row("b", "x", 10, 2.0), row("b", "x", 50, 1.0)]);

        // The table in the footer describes exactly that layout: one entry per
        // series, covering the rows it occupies, with service.name merged in.
        let table = parqtel_core::storage::SeriesTable::from_footer_value(&footer).unwrap();
        let index = parqtel_core::storage::SeriesIndex::from_table(&table).unwrap();
        assert_eq!(index.series_count(), 4);
        assert_eq!(index.total_rows(), 7);
        for id in 0..index.series_count() {
            let (start, row_count, min_ts, max_ts) = index.bounds(id as u32).unwrap();
            let labels = index.labels(id as u32).unwrap();
            let (a, b) = (start as usize, start as usize + row_count as usize);
            for r in &rows[a..b] {
                assert_eq!(labels.get("host"), Some(r.1.as_str()));
                assert!(min_ts <= r.2 && r.2 <= max_ts);
            }
            assert!(labels.get("service.name").is_some());
        }
    }

    /// `BlockConfig::row_group_size` has to reach the Parquet writer, because
    /// the scanner prunes whole row groups by timestamp statistics: a block
    /// written as a single row group can never be narrowed down, and readers
    /// silently fall back to decoding it in full.
    #[test]
    fn test_flush_honours_configured_row_group_size() {
        let dir = tempdir().unwrap();
        let config = BlockConfig {
            data_dir: dir.path().to_path_buf(),
            row_group_size: 100,
            ..Default::default()
        };
        let mut writer = BlockWriter::new(config);
        writer
            .push(Metric {
                name: "rg.cpu".into(),
                kind: MetricKind::Gauge,
                data_points: (0..250)
                    .map(|i| {
                        DataPoint::new(i + 1, MetricValue::Double(i as f64), LabelSet::default())
                            .unwrap()
                    })
                    .collect(),
                ..Default::default()
            })
            .unwrap();
        let meta = writer.flush().unwrap();
        assert_eq!(meta.row_count, 250);

        let file = std::fs::File::open(&meta.path).unwrap();
        let builder =
            parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
        assert_eq!(
            builder.metadata().num_row_groups(),
            3,
            "250 rows at 100 rows/group must produce 3 row groups"
        );
    }
}
