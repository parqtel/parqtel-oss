//! Bounded metrics compaction over series runs.

use super::block_file::{read_compacted_sources, sync_parent_dir, BlockFileWriter, FooterIndex};
use super::index::{BlockIndex, BlockIndexStore};
use super::OwnershipRegistry;
use crate::config::BlockConfig;
use crate::error::{Error, Result};
use crate::models::labels::LabelSet;
use crate::models::logs::LogRecord;
use crate::models::metrics::{DataPoint, MetricKind, MetricValue};
use crate::models::storage::{BlockMetadata, MetricRun, SignalType, StorageModel};
use crate::storage::scanner::Scanner;
use crate::storage::{LogIndexBuilder, SeriesTable, SeriesTableBuilder, LOG_INDEX_FOOTER_KEY};
use arrow_array::{Array, Float64Array, Int64Array, StringArray, TimestampNanosecondArray};
use parquet::arrow::arrow_reader::{
    ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder, RowSelection,
};
use parquet::arrow::ProjectionMask;
use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashSet};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use uuid::Uuid;

const MAX_MERGE_FAN_IN: usize = 8;
const LEVEL_ONE_WINDOW_NS: i64 = 5 * 60 * 1_000_000_000;
const LEVEL_TWO_WINDOW_NS: i64 = 2 * 60 * 60 * 1_000_000_000;
const LOG_LEVEL_ONE_WINDOW_NS: i64 = 30 * 60 * 1_000_000_000;
const LOG_LEVEL_TWO_WINDOW_NS: i64 = 6 * 60 * 60 * 1_000_000_000;
const SOURCE_DELETE_GRACE: Duration = crate::storage::block_store::DELETE_GRACE;
const TRACE_WINDOW_NS: i64 = 60 * 60 * 1_000_000_000;
/// A trace group is sorted in memory, so one merge reads at most this many rows.
/// shortcut: a fixed cap, raise it with a streaming external sort. A window whose
/// blocks do not fit leaves the rest as L0 for the next pass.
const TRACE_MERGE_MAX_ROWS: u64 = 2_000_000;
const MERGE_BATCH_ROWS: usize = 8192;
const MAX_NORMALIZE_ROWS: usize = 500_000;
const MAX_NORMALIZATIONS_PER_PASS: usize = 1;
const METRIC_GROUP_COLUMNS: [&str; 9] = [
    "metric_kind",
    "service_name",
    "service_version",
    "k8s_namespace",
    "k8s_pod_name",
    "k8s_pod_uid",
    "k8s_container_name",
    "k8s_node_name",
    "resource_attributes",
];
const METRIC_VALUE_COLUMNS: [&str; 4] =
    ["timestamp_ns", "value_float", "value_int", "value_complex"];

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct MetricGroupKey {
    name: String,
    kind: MetricKind,
    resource: LabelSet,
}

struct SourceGroup {
    key: MetricGroupKey,
    first_series: usize,
    end_series: usize,
}

struct SourceTable {
    meta: BlockMetadata,
    table: SeriesTable,
    groups: Vec<SourceGroup>,
}

#[derive(Clone)]
struct SourceSeries {
    id: usize,
    group: usize,
    labels: LabelSet,
    fingerprint: u64,
    rows: u32,
    min_ts: i64,
    max_ts: i64,
}

struct SeriesCursor<'a> {
    source: &'a SourceTable,
    next_id: usize,
    group: usize,
    current: Option<SourceSeries>,
    previous_group: Option<usize>,
    previous_fingerprint: u64,
}

struct OutputSeries {
    group: usize,
    labels: LabelSet,
    sources: [Option<u32>; MAX_MERGE_FAN_IN],
    row_start: u64,
    rows: u32,
    min_ts: i64,
    max_ts: i64,
}

struct OutputPlan {
    table: SeriesTable,
    groups: Vec<MetricGroupKey>,
    series: Vec<OutputSeries>,
    total_rows: u64,
    start_ts: i64,
    end_ts: i64,
    metric_names: HashSet<String>,
    label_names: HashSet<String>,
    label_values: BTreeMap<String, BTreeSet<String>>,
    services: Option<BTreeSet<String>>,
}

#[derive(Default)]
struct LabelCatalog {
    names: HashSet<String>,
    values: BTreeMap<String, BTreeSet<String>>,
}

impl LabelCatalog {
    fn observe(&mut self, labels: &LabelSet) {
        for (name, value) in labels.iter() {
            self.names.insert(name.to_string());
            let values = self.values.entry(name.to_string()).or_default();
            if values.len() < 10_000 {
                values.insert(value.to_string());
            }
        }
    }

    fn merge_metadata(&mut self, metadata: &BlockMetadata) {
        self.names.extend(metadata.label_names.iter().cloned());
        for (name, values) in &metadata.label_values {
            let target = self.values.entry(name.clone()).or_default();
            for value in values {
                if target.len() >= 10_000 {
                    break;
                }
                target.insert(value.clone());
            }
        }
    }
}

impl SourceTable {
    fn load(meta: BlockMetadata) -> Result<Self> {
        let file = crate::storage::block_store::open(&meta.path)?;
        let index_file = file.try_clone()?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| Error::Parquet(e.to_string()))?;
        let row_count = builder.metadata().file_metadata().num_rows().max(0) as u64;
        let footer = crate::storage::index_text(
            &index_file,
            builder.metadata(),
            crate::storage::SERIES_INDEX_FOOTER_KEY,
        )?
        .ok_or_else(|| {
            Error::Internal(format!(
                "metrics block {:?} has no series index; leaving it unmodified",
                meta.path
            ))
        })?;
        let table = SeriesTable::from_footer_value(&footer)?;
        if table.total_rows() != row_count {
            return Err(Error::Internal(format!(
                "series index row count disagrees with compaction source {:?}",
                meta.path
            )));
        }

        let mut next_row = 0u64;
        for series_id in 0..table.series_count() {
            let (start, rows, _, _) = table.series_bounds(series_id).ok_or_else(|| {
                Error::Internal("corrupt series index: series range missing".into())
            })?;
            if start != next_row || rows == 0 {
                return Err(Error::Internal(format!(
                    "series index row ranges are not contiguous in {:?}",
                    meta.path
                )));
            }
            next_row = next_row
                .checked_add(u64::from(rows))
                .ok_or_else(|| Error::Internal("series index row range overflow".into()))?;
        }
        if next_row != row_count {
            return Err(Error::Internal(format!(
                "series index does not cover compaction source {:?}",
                meta.path
            )));
        }

        let groups = read_metric_groups(&meta.path, &table, row_count)?;
        Ok(Self {
            meta,
            table,
            groups,
        })
    }

    fn group_for_series(&self, series_id: usize) -> Option<usize> {
        let group = self
            .groups
            .partition_point(|group| group.end_series <= series_id);
        self.groups
            .get(group)
            .filter(|item| item.first_series <= series_id)
            .map(|_| group)
    }
}

fn read_metric_groups(
    path: &Path,
    table: &SeriesTable,
    row_count: u64,
) -> Result<Vec<SourceGroup>> {
    // A source may live in a bucket: read it through the store, as every other
    // source read does, never by its logical local path.
    let file = crate::storage::block_store::open(path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| Error::Parquet(e.to_string()))?;
    let runs: Vec<_> = (0..table.metric_run_count())
        .map(|index| {
            table
                .metric_run(index)
                .ok_or_else(|| Error::Internal("corrupt series index: invalid metric run".into()))
        })
        .collect::<Result<_>>()?;
    let mut expected_series = 0usize;
    let mut run_starts = Vec::with_capacity(runs.len());
    for run in &runs {
        if run.first_series != expected_series || run.series_count == 0 {
            return Err(Error::Internal(format!(
                "series index metric runs are not contiguous in {path:?}"
            )));
        }
        let end = run
            .first_series
            .checked_add(run.series_count)
            .ok_or_else(|| Error::Internal("series id range overflow".into()))?;
        run_starts.push(run.first_row);
        expected_series = end;
    }
    if expected_series != table.series_count() {
        return Err(Error::Internal(format!(
            "series index metric runs do not cover {path:?}"
        )));
    }

    let row_ranges = run_starts
        .iter()
        .map(|start| {
            let start = usize::try_from(*start)
                .map_err(|_| Error::Internal("compaction row offset overflow".into()))?;
            Ok(start..start + 1)
        })
        .collect::<Result<Vec<_>>>()?;
    let row_count = usize::try_from(row_count)
        .map_err(|_| Error::Internal("compaction row count overflow".into()))?;
    let selection = RowSelection::from_consecutive_ranges(row_ranges.into_iter(), row_count);
    let schema = builder.parquet_schema();
    let columns = crate::storage::scanner::project_present(schema, &METRIC_GROUP_COLUMNS);
    let mask = ProjectionMask::leaves(schema, columns);
    let reader = builder
        .with_row_selection(selection)
        .with_projection(mask)
        .with_batch_size(MERGE_BATCH_ROWS)
        .build()
        .map_err(|e| Error::Parquet(e.to_string()))?;

    let mut groups = Vec::with_capacity(runs.len());
    for batch in reader {
        let batch = batch.map_err(|e| Error::Parquet(e.to_string()))?;
        for row in 0..batch.num_rows() {
            let index = groups.len();
            let run = runs.get(index).ok_or_else(|| {
                Error::Internal("series metadata scan returned extra rows".into())
            })?;
            let (kind, resource) = StorageModel::metric_group_from_row(&batch, row)?;
            groups.push(SourceGroup {
                key: MetricGroupKey {
                    name: run.metric_name.to_string(),
                    kind,
                    resource,
                },
                first_series: run.first_series,
                end_series: run.first_series + run.series_count,
            });
        }
    }
    if groups.len() != runs.len() {
        return Err(Error::Internal(format!(
            "series metadata scan returned {} of {} runs in {path:?}",
            groups.len(),
            runs.len()
        )));
    }
    Ok(groups)
}

impl<'a> SeriesCursor<'a> {
    fn new(source: &'a SourceTable) -> Result<Self> {
        let mut cursor = Self {
            source,
            next_id: 0,
            group: 0,
            current: None,
            previous_group: None,
            previous_fingerprint: 0,
        };
        cursor.advance()?;
        Ok(cursor)
    }

    fn advance(&mut self) -> Result<()> {
        let series_id = self.next_id;
        if series_id >= self.source.table.series_count() {
            self.current = None;
            return Ok(());
        }
        while self
            .source
            .groups
            .get(self.group)
            .is_some_and(|group| series_id >= group.end_series)
        {
            self.group += 1;
        }
        let group = self
            .source
            .groups
            .get(self.group)
            .ok_or_else(|| Error::Internal("series index is missing a metric group".into()))?;
        if series_id < group.first_series {
            return Err(Error::Internal(
                "series index has a gap between metric groups".into(),
            ));
        }
        let entry = self.source.table.series_entry(series_id)?;
        let fingerprint = entry.labels.fingerprint();
        if let Some(previous_group) = self.previous_group {
            let order = self.source.groups[previous_group]
                .key
                .cmp(&group.key)
                .then(self.previous_fingerprint.cmp(&fingerprint));
            if order == Ordering::Greater {
                return Err(Error::Internal(format!(
                    "series runs are not sorted in compaction source {:?}",
                    self.source.meta.path
                )));
            }
        }
        self.current = Some(SourceSeries {
            id: series_id,
            group: self.group,
            fingerprint,
            labels: entry.labels,
            rows: entry.rows,
            min_ts: entry.min_ts,
            max_ts: entry.max_ts,
        });
        self.previous_group = Some(self.group);
        self.previous_fingerprint = fingerprint;
        self.next_id += 1;
        Ok(())
    }
}

fn compare_series_keys(
    source_a: &SourceTable,
    series_a: &SourceSeries,
    source_b: &SourceTable,
    series_b: &SourceSeries,
) -> Ordering {
    source_a.groups[series_a.group]
        .key
        .cmp(&source_b.groups[series_b.group].key)
        .then(series_a.fingerprint.cmp(&series_b.fingerprint))
}

fn same_series_key(
    source_a: &SourceTable,
    series_a: &SourceSeries,
    source_b: &SourceTable,
    series_b: &SourceSeries,
) -> bool {
    source_a.groups[series_a.group].key == source_b.groups[series_b.group].key
        && series_a.fingerprint == series_b.fingerprint
        && series_a.labels == series_b.labels
}

/// The union of the sources' service membership, unknown if any source's is.
fn services_of(sources: &[SourceTable]) -> Option<BTreeSet<String>> {
    let mut out = BTreeSet::new();
    for source in sources {
        out.extend(source.meta.services.as_ref()?.iter().cloned());
    }
    Some(out)
}

fn build_output_plan(sources: &[SourceTable]) -> Result<OutputPlan> {
    if sources.is_empty() || sources.len() > MAX_MERGE_FAN_IN {
        return Err(Error::Internal("invalid metrics compaction fan-in".into()));
    }
    let mut cursors = sources
        .iter()
        .map(SeriesCursor::new)
        .collect::<Result<Vec<_>>>()?;
    let mut table_builder = SeriesTableBuilder::new();
    let mut groups: Vec<MetricGroupKey> = Vec::new();
    let mut series = Vec::new();
    let mut metric_names = HashSet::new();
    let mut catalog = LabelCatalog::default();
    for source in sources {
        metric_names.extend(source.meta.metric_names.iter().cloned());
        catalog.merge_metadata(&source.meta);
    }

    let mut total_rows = 0u64;
    let mut start_ts = i64::MAX;
    let mut end_ts = i64::MIN;
    loop {
        let mut first: Option<usize> = None;
        for index in 0..cursors.len() {
            let Some(candidate) = cursors[index].current.as_ref() else {
                continue;
            };
            let Some(best_index) = first else {
                first = Some(index);
                continue;
            };
            let best = cursors[best_index]
                .current
                .as_ref()
                .ok_or_else(|| Error::Internal("series merge cursor disappeared".into()))?;
            if compare_series_keys(
                cursors[index].source,
                candidate,
                cursors[best_index].source,
                best,
            ) == Ordering::Less
            {
                first = Some(index);
            }
        }
        let Some(first) = first else {
            break;
        };
        let first_series = cursors[first]
            .current
            .as_ref()
            .ok_or_else(|| Error::Internal("series merge cursor disappeared".into()))?
            .clone();
        let matching: Vec<usize> = (0..cursors.len())
            .filter(|&index| {
                cursors[index].current.as_ref().is_some_and(|candidate| {
                    same_series_key(
                        cursors[index].source,
                        candidate,
                        cursors[first].source,
                        &first_series,
                    )
                })
            })
            .collect();

        let group_key = cursors[first].source.groups[first_series.group].key.clone();
        let group_index = match groups.last() {
            Some(previous) if previous == &group_key => groups.len() - 1,
            _ => {
                table_builder.begin_metric(&group_key.name);
                groups.push(group_key.clone());
                groups.len() - 1
            }
        };
        metric_names.insert(group_key.name.clone());
        catalog.observe(&group_key.resource);
        catalog.observe(&first_series.labels);

        let mut source_series = [None; MAX_MERGE_FAN_IN];
        let mut rows = 0u64;
        let mut min_ts = i64::MAX;
        let mut max_ts = i64::MIN;
        for &index in &matching {
            let candidate = cursors[index]
                .current
                .as_ref()
                .ok_or_else(|| Error::Internal("series merge cursor disappeared".into()))?;
            source_series[index] = Some(
                u32::try_from(candidate.id)
                    .map_err(|_| Error::Internal("too many series in compaction source".into()))?,
            );
            rows = rows
                .checked_add(u64::from(candidate.rows))
                .ok_or_else(|| Error::Internal("compacted series row count overflow".into()))?;
            min_ts = min_ts.min(candidate.min_ts);
            max_ts = max_ts.max(candidate.max_ts);
        }
        let rows_u32 = u32::try_from(rows)
            .map_err(|_| Error::Internal("compacted series exceeds u32 row count".into()))?;
        table_builder.push_series(&first_series.labels, total_rows, rows_u32, min_ts, max_ts);
        series.push(OutputSeries {
            group: group_index,
            labels: first_series.labels,
            sources: source_series,
            row_start: total_rows,
            rows: rows_u32,
            min_ts,
            max_ts,
        });
        total_rows = total_rows
            .checked_add(rows)
            .ok_or_else(|| Error::Internal("compacted row count overflow".into()))?;
        start_ts = start_ts.min(min_ts);
        end_ts = end_ts.max(max_ts);
        for index in matching {
            cursors[index].advance()?;
        }
    }

    let table = table_builder.finish();
    if table.total_rows() != total_rows {
        return Err(Error::Internal(
            "compacted series table row count mismatch".into(),
        ));
    }
    if total_rows == 0 {
        return Err(Error::Internal(
            "cannot compact empty metrics blocks".into(),
        ));
    }
    Ok(OutputPlan {
        table,
        groups,
        series,
        total_rows,
        start_ts,
        end_ts,
        metric_names,
        label_names: catalog.names,
        label_values: catalog.values,
        services: services_of(sources),
    })
}

struct ActiveSeries {
    id: usize,
    remaining: u32,
}

struct MetricDataCursor<'a> {
    source: &'a SourceTable,
    reader: ParquetRecordBatchReader,
    batch: Option<arrow::record_batch::RecordBatch>,
    batch_row: usize,
    columns: Option<[usize; 4]>,
    row_position: u64,
    next_series: usize,
    active: Option<ActiveSeries>,
}

impl<'a> MetricDataCursor<'a> {
    fn new(source: &'a SourceTable) -> Result<Self> {
        let file = crate::storage::block_store::open(&source.meta.path)?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| Error::Parquet(e.to_string()))?;
        let schema = builder.parquet_schema();
        let columns = crate::storage::scanner::project_present(schema, &METRIC_VALUE_COLUMNS);
        let mask = ProjectionMask::leaves(schema, columns);
        let reader = builder
            .with_projection(mask)
            .with_batch_size(MERGE_BATCH_ROWS)
            .build()
            .map_err(|e| Error::Parquet(e.to_string()))?;
        Ok(Self {
            source,
            reader,
            batch: None,
            batch_row: 0,
            columns: None,
            row_position: 0,
            next_series: 0,
            active: None,
        })
    }

    fn begin_series(&mut self, series_id: usize) -> Result<()> {
        if self.active.is_some() || series_id != self.next_series {
            return Err(Error::Internal(
                "metrics compaction series cursor is out of order".into(),
            ));
        }
        let (start, rows, _, _) = self
            .source
            .table
            .series_bounds(series_id)
            .ok_or_else(|| Error::Internal("compaction source series is missing".into()))?;
        if start != self.row_position {
            return Err(Error::Internal(
                "metrics compaction row cursor disagrees with series index".into(),
            ));
        }
        self.active = Some(ActiveSeries {
            id: series_id,
            remaining: rows,
        });
        Ok(())
    }

    fn next_sample(&mut self) -> Result<Option<(i64, MetricValue)>> {
        let remaining = self
            .active
            .as_ref()
            .ok_or_else(|| Error::Internal("metrics compaction has no active series".into()))?
            .remaining;
        if remaining == 0 {
            return Ok(None);
        }
        if !self.ensure_batch()? {
            return Err(Error::Internal(
                "metrics compaction source ended before its series index".into(),
            ));
        }
        let batch = self
            .batch
            .as_ref()
            .ok_or_else(|| Error::Internal("metrics compaction batch missing".into()))?;
        let [ts_idx, float_idx, int_idx, complex_idx] = self
            .columns
            .ok_or_else(|| Error::Internal("metrics compaction columns missing".into()))?;
        let row = self.batch_row;
        let timestamp = batch
            .column(ts_idx)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .ok_or_else(|| Error::Arrow("Invalid timestamp_ns column".into()))?
            .value(row);
        let float = batch
            .column(float_idx)
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| Error::Arrow("Invalid value_float column".into()))?;
        let int = batch
            .column(int_idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| Error::Arrow("Invalid value_int column".into()))?;
        let complex = batch
            .column(complex_idx)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| Error::Arrow("Invalid value_complex column".into()))?;
        let value = if !float.is_null(row) {
            MetricValue::Double(float.value(row))
        } else if !int.is_null(row) {
            MetricValue::Int(int.value(row))
        } else {
            serde_json::from_str(complex.value(row)).map_err(Error::Serde)?
        };

        self.batch_row += 1;
        self.row_position += 1;
        if let Some(active) = &mut self.active {
            active.remaining -= 1;
        }
        Ok(Some((timestamp, value)))
    }

    fn finish_series(&mut self, series_id: usize) -> Result<()> {
        let active = self
            .active
            .take()
            .ok_or_else(|| Error::Internal("metrics compaction has no active series".into()))?;
        if active.id != series_id || active.remaining != 0 {
            return Err(Error::Internal(
                "metrics compaction did not consume a complete series".into(),
            ));
        }
        self.next_series += 1;
        Ok(())
    }

    fn finish(&mut self) -> Result<()> {
        if self.active.is_some()
            || self.next_series != self.source.table.series_count()
            || self.row_position != self.source.table.total_rows()
        {
            return Err(Error::Internal(
                "metrics compaction did not consume every source row".into(),
            ));
        }
        Ok(())
    }

    fn ensure_batch(&mut self) -> Result<bool> {
        if self
            .batch
            .as_ref()
            .is_some_and(|batch| self.batch_row < batch.num_rows())
        {
            return Ok(true);
        }
        let Some(batch) = self.reader.next() else {
            self.batch = None;
            return Ok(false);
        };
        let batch = batch.map_err(|e| Error::Parquet(e.to_string()))?;
        let schema = batch.schema();
        let mut columns = [0usize; 4];
        for (index, name) in columns.iter_mut().zip(METRIC_VALUE_COLUMNS) {
            *index = schema
                .index_of(name)
                .map_err(|_| Error::Arrow(format!("Missing {name} column")))?;
        }
        self.columns = Some(columns);
        self.batch_row = 0;
        self.batch = Some(batch);
        Ok(self
            .batch
            .as_ref()
            .is_some_and(|batch| self.batch_row < batch.num_rows()))
    }
}

struct BatchRun {
    group: usize,
    start: usize,
    end: usize,
}

struct MetricBatchAccumulator {
    points: Vec<DataPoint>,
    runs: Vec<BatchRun>,
    max_rows: usize,
}

impl MetricBatchAccumulator {
    fn new(max_rows: usize) -> Self {
        Self {
            points: Vec::new(),
            runs: Vec::new(),
            max_rows: max_rows.max(1),
        }
    }

    fn push(
        &mut self,
        group: usize,
        groups: &[MetricGroupKey],
        labels: &LabelSet,
        timestamp_ns: i64,
        value: MetricValue,
    ) -> Result<Option<arrow::record_batch::RecordBatch>> {
        if let Some(run) = self.runs.last_mut().filter(|run| run.group == group) {
            run.end += 1;
        } else {
            let start = self.points.len();
            self.runs.push(BatchRun {
                group,
                start,
                end: start + 1,
            });
        }
        self.points
            .push(DataPoint::new(timestamp_ns, value, labels.clone())?);
        if self.points.len() >= self.max_rows {
            self.flush(groups)
        } else {
            Ok(None)
        }
    }

    fn finish(
        &mut self,
        groups: &[MetricGroupKey],
    ) -> Result<Option<arrow::record_batch::RecordBatch>> {
        self.flush(groups)
    }

    fn flush(
        &mut self,
        groups: &[MetricGroupKey],
    ) -> Result<Option<arrow::record_batch::RecordBatch>> {
        if self.points.is_empty() {
            return Ok(None);
        }
        let runs: Vec<MetricRun<'_>> = self
            .runs
            .iter()
            .map(|run| {
                let group = &groups[run.group];
                MetricRun {
                    name: &group.name,
                    kind: group.kind,
                    resource: &group.resource,
                    points: self.points[run.start..run.end].iter().collect(),
                }
            })
            .collect();
        let (batch, _) = StorageModel::metric_runs_to_block(&runs)?;
        drop(runs);
        self.points.clear();
        self.runs.clear();
        Ok(Some(batch))
    }
}

fn write_batch(
    writer: &mut Option<BlockFileWriter>,
    batch: arrow::record_batch::RecordBatch,
    temp_path: &Path,
    config: &BlockConfig,
    table: &SeriesTable,
    wal_range: Option<(u64, u64)>,
    compacted_sources: &[PathBuf],
) -> Result<()> {
    if writer.is_none() {
        *writer = Some(BlockFileWriter::create(
            temp_path,
            batch.schema(),
            &config.compression,
            config.compression_level,
            config.row_group_size,
            wal_range,
            Some(FooterIndex::Series(table)),
            compacted_sources,
        )?);
    }
    writer
        .as_mut()
        .ok_or_else(|| Error::Internal("streaming block writer missing".into()))?
        .write(&batch)
}

fn write_metric_compaction(
    sources: &[SourceTable],
    plan: &OutputPlan,
    config: &BlockConfig,
    temp_path: &Path,
    wal_range: Option<(u64, u64)>,
    compacted_sources: &[PathBuf],
) -> Result<u32> {
    let mut cursors = sources
        .iter()
        .map(MetricDataCursor::new)
        .collect::<Result<Vec<_>>>()?;
    let mut accumulator = MetricBatchAccumulator::new(config.row_group_size);
    let mut writer = None;
    let mut output_row = 0u64;
    for series in &plan.series {
        if series.row_start != output_row {
            return Err(Error::Internal(
                "compaction output series row ranges are not contiguous".into(),
            ));
        }
        let group = plan
            .groups
            .get(series.group)
            .ok_or_else(|| Error::Internal("compaction metric group missing".into()))?;
        let mut heads: Vec<Option<MetricValue>> = std::iter::repeat_with(|| None)
            .take(sources.len())
            .collect();
        let mut queue = BinaryHeap::new();
        for (source_index, source_series) in series.sources.iter().enumerate() {
            let Some(source_series) = source_series else {
                continue;
            };
            let source_table = sources
                .get(source_index)
                .ok_or_else(|| Error::Internal("compaction source index out of range".into()))?;
            let source_group = source_table
                .group_for_series(*source_series as usize)
                .and_then(|index| source_table.groups.get(index))
                .ok_or_else(|| Error::Internal("compaction source group missing".into()))?;
            if source_group.key != *group {
                return Err(Error::Internal(
                    "compaction output series disagrees with source index".into(),
                ));
            }
            let cursor = cursors
                .get_mut(source_index)
                .ok_or_else(|| Error::Internal("compaction data cursor out of range".into()))?;
            cursor.begin_series(*source_series as usize)?;
            let (timestamp_ns, value) = cursor.next_sample()?.ok_or_else(|| {
                Error::Internal("compaction source series contains no rows".into())
            })?;
            heads[source_index] = Some(value);
            queue.push(Reverse((timestamp_ns, source_index)));
        }

        let mut written = 0u64;
        let mut min_ts = i64::MAX;
        let mut max_ts = i64::MIN;
        while let Some(Reverse((timestamp_ns, source_index))) = queue.pop() {
            let value = heads[source_index]
                .take()
                .ok_or_else(|| Error::Internal("compaction sample missing".into()))?;
            if let Some(batch) = accumulator.push(
                series.group,
                &plan.groups,
                &series.labels,
                timestamp_ns,
                value,
            )? {
                write_batch(
                    &mut writer,
                    batch,
                    temp_path,
                    config,
                    &plan.table,
                    wal_range,
                    compacted_sources,
                )?;
            }
            written += 1;
            min_ts = min_ts.min(timestamp_ns);
            max_ts = max_ts.max(timestamp_ns);
            if let Some((next_ts, next_value)) = cursors[source_index].next_sample()? {
                heads[source_index] = Some(next_value);
                queue.push(Reverse((next_ts, source_index)));
            }
        }
        if written != u64::from(series.rows) {
            return Err(Error::Internal(
                "streamed series row count disagrees with compaction plan".into(),
            ));
        }
        if min_ts != series.min_ts || max_ts != series.max_ts {
            return Err(Error::Internal(
                "streamed series timestamps disagree with compaction index".into(),
            ));
        }
        output_row = output_row
            .checked_add(written)
            .ok_or_else(|| Error::Internal("compaction output row count overflow".into()))?;
        for (source_index, source_series) in series.sources.iter().enumerate() {
            if let Some(source_series) = source_series {
                cursors[source_index].finish_series(*source_series as usize)?;
            }
        }
    }

    if let Some(batch) = accumulator.finish(&plan.groups)? {
        write_batch(
            &mut writer,
            batch,
            temp_path,
            config,
            &plan.table,
            wal_range,
            compacted_sources,
        )?;
    }
    for cursor in &mut cursors {
        cursor.finish()?;
    }
    if output_row != plan.total_rows {
        return Err(Error::Internal(
            "streamed block row count disagrees with compaction plan".into(),
        ));
    }
    writer
        .ok_or_else(|| Error::Internal("compaction produced no Parquet batches".into()))?
        .close_and_sync()
}

/// How a merged metrics block's WAL span is validated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalCheck {
    /// Local writer: the merged sources must be covered by this node's WAL
    /// commit, otherwise the group is rejected.
    LocalWal(u64),
    /// Shared catalog: sources were written by different nodes, so no single
    /// WAL covers them. A mixed or gapped span yields `None` instead of
    /// rejecting the merge; cross-writer output carries no replayable span.
    Published,
}

fn compact_metric_blocks(
    blocks: &[BlockMetadata],
    config: &BlockConfig,
    target_level: u8,
    wal_check: WalCheck,
) -> Result<BlockMetadata> {
    let wal_range = merged_wal_range(blocks, wal_check)?;
    let sources = blocks
        .iter()
        .cloned()
        .map(SourceTable::load)
        .collect::<Result<Vec<_>>>()?;
    let plan = build_output_plan(&sources)?;
    let superseded = collect_superseded_sources(&sources)?;
    let filename = format!(
        "m_l{target_level}_{}_{}_{}.parquet",
        plan.start_ts,
        plan.end_ts,
        Uuid::new_v4().simple()
    );
    let final_path = config.data_dir.join(&filename);
    let temp_path = config.data_dir.join(format!(".tmp_{filename}"));
    fs::create_dir_all(&config.data_dir)?;
    let _temp = TempBlock(temp_path.clone());

    let source_crc =
        write_metric_compaction(&sources, &plan, config, &temp_path, wal_range, &superseded)?;
    validate_compacted_file(&temp_path, &plan)?;
    fs::rename(&temp_path, &final_path)?;
    sync_parent_dir(&final_path)?;
    crate::storage::block_store::store().publish(&final_path)?;
    let size_bytes = fs::metadata(&final_path)?.len();
    let filter = crate::storage::block_filter::of_series(&plan.table);
    let source = crate::storage::block_filter::Source {
        size: size_bytes,
        crc: Some(source_crc),
    };
    crate::storage::block_filter::write(&final_path, source, &filter);
    let row_count = usize::try_from(plan.total_rows)
        .map_err(|_| Error::Internal("compacted row count exceeds usize".into()))?;
    Ok(BlockMetadata {
        path: final_path,
        start_timestamp_ns: plan.start_ts,
        end_timestamp_ns: plan.end_ts,
        row_count,
        size_bytes,
        metric_names: plan.metric_names,
        label_names: plan.label_names,
        label_values: plan.label_values,
        signal_type: SignalType::Metrics,
        wal_range,
        services: plan.services,
        log_counts: None,
        source_crc: Some(source_crc),
    })
}

struct TempBlock(PathBuf);

impl Drop for TempBlock {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

fn validate_compacted_file(path: &Path, plan: &OutputPlan) -> Result<()> {
    let file = File::open(path)?;
    let index_file = file.try_clone()?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| Error::Parquet(e.to_string()))?;
    let rows = builder.metadata().file_metadata().num_rows().max(0) as u64;
    if rows != plan.total_rows {
        return Err(Error::Internal(
            "compacted Parquet row count disagrees with output plan".into(),
        ));
    }
    let value = crate::storage::index_text(
        &index_file,
        builder.metadata(),
        crate::storage::SERIES_INDEX_FOOTER_KEY,
    )?
    .ok_or_else(|| Error::Internal("compacted block has no series index".into()))?;
    let table = SeriesTable::from_footer_value(&value)?;
    if table != plan.table || table.total_rows() != rows {
        return Err(Error::Internal(
            "compacted series index disagrees with output plan".into(),
        ));
    }
    Ok(())
}

/// The WAL span the merged block makes durable.
///
/// Contiguous ranges merge into one span. Under [`WalCheck::LocalWal`], mixed
/// or gapped ranges cannot be described by one span; if every range is already
/// at or below the WAL commit point none of those records can be replayed
/// again, so the output needs no span at all, otherwise the group is rejected.
/// Under [`WalCheck::Published`] a cross-writer group has no local WAL to
/// prove anything against, so an unprovable span simply becomes `None`.
fn merged_wal_range(blocks: &[BlockMetadata], check: WalCheck) -> Result<Option<(u64, u64)>> {
    let ranges: Vec<_> = blocks.iter().filter_map(|block| block.wal_range).collect();
    if ranges.is_empty() {
        return Ok(None);
    }
    let published = matches!(check, WalCheck::Published);
    let all_committed = match check {
        WalCheck::Published => true,
        WalCheck::LocalWal(committed) => ranges.iter().all(|&(_, to)| {
            crate::wal::WalPosition(to).is_covered_by(crate::wal::WalPosition(committed))
        }),
    };
    if ranges.len() != blocks.len() {
        if published || all_committed {
            return Ok(None);
        }
        return Err(Error::Internal(
            "cannot compact blocks with mixed WAL metadata".into(),
        ));
    }
    let mut ranges = ranges;
    ranges.sort_unstable_by_key(|range| range.0);
    if ranges.windows(2).any(|pair| pair[0].1 != pair[1].0) {
        if published || all_committed {
            return Ok(None);
        }
        return Err(Error::Internal(
            "cannot compact non-contiguous WAL ranges".into(),
        ));
    }
    Ok(Some((ranges[0].0, ranges[ranges.len() - 1].1)))
}

fn collect_superseded_sources(sources: &[SourceTable]) -> Result<Vec<PathBuf>> {
    let blocks: Vec<_> = sources.iter().map(|source| source.meta.clone()).collect();
    collect_superseded_paths(&blocks)
}

fn collect_superseded_paths(blocks: &[BlockMetadata]) -> Result<Vec<PathBuf>> {
    let mut paths = BTreeSet::new();
    for block in blocks {
        let name = block
            .path
            .file_name()
            .ok_or_else(|| Error::Internal("compaction source has no filename".into()))?;
        paths.insert(PathBuf::from(name));
        for path in read_compacted_sources(&block.path)? {
            paths.insert(path);
        }
    }
    Ok(paths.into_iter().collect())
}

fn metric_compaction_level(path: &Path) -> u8 {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    if name.starts_with("m_l2_") {
        2
    } else if name.starts_with("m_l1_") {
        1
    } else {
        0
    }
}

fn log_compaction_level(path: &Path) -> u8 {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    if name.starts_with("logs_l2_") {
        2
    } else if name.starts_with("logs_l1_") {
        1
    } else {
        0
    }
}

fn trace_compaction_level(path: &Path) -> u8 {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    u8::from(name.starts_with("traces_l1_"))
}

fn compaction_level(path: &Path, signal: SignalType) -> u8 {
    match signal {
        SignalType::Logs => log_compaction_level(path),
        SignalType::Traces => trace_compaction_level(path),
        SignalType::Metrics => metric_compaction_level(path),
    }
}

/// Every log block is a compaction source; metric blocks must be normalised
/// first.
fn is_compactable_path(path: &Path, signal: SignalType) -> bool {
    signal != SignalType::Metrics || is_normalized_metric_path(path)
}

fn is_levelled_log_path(path: &Path) -> bool {
    matches!(log_compaction_level(path), 1 | 2)
}

fn is_levelled_trace_path(path: &Path) -> bool {
    trace_compaction_level(path) == 1
}

fn completed_bucket(timestamp_ns: i64, window_ns: i64, now_ns: i64) -> Option<i64> {
    let start = timestamp_ns.div_euclid(window_ns) * window_ns;
    let end = start.checked_add(window_ns)?;
    (end <= now_ns).then_some(start)
}

/// Two-hour groups of normalized metric blocks below level two.
///
/// A group is only offered when it contains at least one level-one source, so
/// an already merged `m_l2_` block is never rewritten on its own and repeated
/// passes converge instead of looping.
#[cfg(test)]
fn tier_two_candidate_groups(
    index: &BlockIndex,
    now_ns: i64,
    fan_in: usize,
    skipped: &BTreeSet<i64>,
) -> Vec<(i64, Vec<BlockMetadata>)> {
    collect_candidate_groups(
        index,
        now_ns,
        &GroupSpec {
            signal: SignalType::Metrics,
            window_ns: LEVEL_TWO_WINDOW_NS,
            levels: 1..=2,
            fan_in,
            skipped,
            require_lower_source: true,
            ownership: None,
            max_rewrite_rows: u64::MAX,
        },
    )
}

fn tier_two_candidate_groups_scoped(
    index: &BlockIndex,
    now_ns: i64,
    fan_in: usize,
    skipped: &BTreeSet<i64>,
    ownership: &OwnershipRegistry,
) -> Vec<(i64, Vec<BlockMetadata>)> {
    collect_candidate_groups(
        index,
        now_ns,
        &GroupSpec {
            signal: SignalType::Metrics,
            window_ns: LEVEL_TWO_WINDOW_NS,
            levels: 1..=2,
            fan_in,
            skipped,
            require_lower_source: true,
            ownership: Some(ownership),
            max_rewrite_rows: u64::MAX,
        },
    )
}

/// Which blocks a compaction pass may group, and how many.
struct GroupSpec<'a> {
    signal: SignalType,
    window_ns: i64,
    levels: std::ops::RangeInclusive<u8>,
    fan_in: usize,
    skipped: &'a BTreeSet<i64>,
    require_lower_source: bool,
    ownership: Option<&'a OwnershipRegistry>,
    /// A level-one block at or above this many rows is not merged again with
    /// newer level-zero blocks. Rewriting it each pass costs more rows than the
    /// window holds; the level-two pass folds the several L1 files later.
    /// `u64::MAX` keeps every block eligible.
    max_rewrite_rows: u64,
}

fn collect_candidate_groups(
    index: &BlockIndex,
    now_ns: i64,
    spec: &GroupSpec<'_>,
) -> Vec<(i64, Vec<BlockMetadata>)> {
    let GroupSpec {
        window_ns,
        fan_in,
        require_lower_source,
        ..
    } = *spec;
    let max_level = *spec.levels.end();
    let mut by_bucket: BTreeMap<i64, Vec<BlockMetadata>> = BTreeMap::new();
    for block in &index.blocks {
        if block.signal_type != spec.signal
            || !is_compactable_path(&block.path, spec.signal)
            || !spec
                .levels
                .contains(&compaction_level(&block.path, spec.signal))
            || block.end_timestamp_ns > now_ns
            || spec
                .ownership
                .is_some_and(|registry| !registry.may_retire(&block.path))
        {
            continue;
        }
        let Some(bucket) = completed_bucket(block.start_timestamp_ns, window_ns, now_ns) else {
            continue;
        };
        if !spec.skipped.contains(&bucket) {
            by_bucket.entry(bucket).or_default().push(block.clone());
        }
    }
    by_bucket
        .into_iter()
        .filter_map(|(bucket, blocks)| {
            let (small, large): (Vec<_>, Vec<_>) = blocks.into_iter().partition(|block| {
                compaction_level(&block.path, spec.signal) != 1
                    || (block.row_count as u64) < spec.max_rewrite_rows
            });
            let mut blocks = small;
            let lone_level_zero =
                blocks.len() == 1 && compaction_level(&blocks[0].path, spec.signal) == 0;
            // A lone L0 left beside large L1 blocks would never compact: the L2
            // pass ignores L0. Let it absorb the smallest L1 once.
            if lone_level_zero {
                blocks.extend(large.into_iter().min_by_key(|block| block.row_count));
            }
            // A lone L0 with nothing beside it is rewritten on its own once its
            // two-hour window has closed too. Otherwise a slow source leaves
            // every flush at level zero for good, and the level-two pass, which
            // ignores L0, never folds it either. Waiting for the wider window
            // leaves a writer's recent lone block alone and costs no copy while
            // newer blocks may still arrive beside it.
            let promote = lone_level_zero
                && spec.signal == SignalType::Metrics
                && *spec.levels.start() == 0
                && completed_bucket(blocks[0].start_timestamp_ns, LEVEL_TWO_WINDOW_NS, now_ns)
                    .is_some();
            if blocks.len() < 2 && !promote {
                return None;
            }
            blocks.sort_by_key(|block| block.start_timestamp_ns);
            if require_lower_source {
                let has_lower = blocks
                    .iter()
                    .any(|block| compaction_level(&block.path, spec.signal) < max_level);
                if !has_lower {
                    return None;
                }
                if blocks.len() > fan_in
                    && blocks
                        .iter()
                        .take(fan_in)
                        .all(|block| compaction_level(&block.path, spec.signal) == max_level)
                {
                    // Keep a level-one source in the batch so the window keeps
                    // converging even when older level-two blocks sort first.
                    let lower = blocks
                        .iter()
                        .find(|block| compaction_level(&block.path, spec.signal) < max_level)?
                        .clone();
                    blocks.truncate(fan_in - 1);
                    blocks.push(lower);
                }
            }
            blocks.truncate(fan_in);
            Some((bucket, blocks))
        })
        .collect()
}

/// Runs a bounded L0-to-L1 metrics compaction pass.
pub(crate) async fn compact_metrics_levels_once(
    index: &Arc<RwLock<BlockIndex>>,
    store: &BlockIndexStore,
    config: &BlockConfig,
) -> Result<usize> {
    compact_metrics_levels_once_scoped(index, store, config, &OwnershipRegistry::everything()).await
}

/// As [`compact_metrics_levels_once`], but only owned blocks are merged.
pub(crate) async fn compact_metrics_levels_once_scoped(
    index: &Arc<RwLock<BlockIndex>>,
    store: &BlockIndexStore,
    config: &BlockConfig,
    ownership: &OwnershipRegistry,
) -> Result<usize> {
    Ok(
        compact_metrics_levels_pass_scoped(index, store, config, ownership)
            .await?
            .merges,
    )
}

/// What one level pass did, and whether another immediate pass is worth running.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct LevelPass {
    /// Merges that completed (L0 to L1 plus L1 to L2).
    pub merges: usize,
    /// True only when this pass completed at least one merge and stopped on a
    /// merge cap or the row budget, so more ready work may remain. A pass whose
    /// groups all failed reports false: those groups fail again next pass, and
    /// rerunning immediately would spin on them.
    pub more_pending: bool,
}

/// As [`compact_metrics_levels_once_scoped`], and reports whether more work is
/// pending so the caller can run another pass without its interval wait.
pub(crate) async fn compact_metrics_levels_pass_scoped(
    index: &Arc<RwLock<BlockIndex>>,
    store: &BlockIndexStore,
    config: &BlockConfig,
    ownership: &OwnershipRegistry,
) -> Result<LevelPass> {
    let has_metrics = index
        .read()
        .await
        .blocks
        .iter()
        .any(|block| block.signal_type == SignalType::Metrics);
    if !has_metrics {
        return Ok(LevelPass::default());
    }
    // Compaction draws on its own budget: query load cannot starve it, and it
    // cannot take slots a dashboard query is waiting for.
    let Some(_scan_slots) = Scanner::try_reserve_compaction_slots(2) else {
        tracing::debug!("metrics compaction deferred while the compaction budget is busy");
        return Ok(LevelPass::default());
    };
    let now_ns = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0);
    // A compactor merges blocks several writers produced: there is no single
    // WAL commit here, so an unprovable span must not reject the merge.
    let wal_check = if ownership.is_compactor() {
        WalCheck::Published
    } else {
        WalCheck::LocalWal(crate::wal::read_commit(&config.data_dir, "metrics").0)
    };
    let fan_in = config
        .compaction_max_merge_blocks
        .clamp(2, MAX_MERGE_FAN_IN);
    let normalization_limit = config
        .compaction_max_merges_per_pass
        .clamp(1, MAX_NORMALIZATIONS_PER_PASS);
    let max_level_one_merges = config.compaction_max_level_one_merges_per_pass;
    let max_rows_per_pass = config.compaction_max_rows_per_pass;
    let (normalized, mut rows_processed) = normalize_legacy_metrics_once(
        index,
        store,
        config,
        normalization_limit,
        max_rows_per_pass,
        ownership,
    )
    .await?;
    let mut completed = 0usize;
    let mut stopped_on_limit = false;

    let (done, stopped) = merge_round(
        index,
        store,
        &MergeRound {
            signal: "metrics",
            target_level: 1,
            max_merges: max_level_one_merges,
            max_rows_per_pass,
        },
        &mut rows_processed,
        |idx, skipped| {
            collect_candidate_groups(
                idx,
                now_ns,
                &GroupSpec {
                    signal: SignalType::Metrics,
                    window_ns: LEVEL_ONE_WINDOW_NS,
                    levels: 0..=1,
                    fan_in,
                    skipped,
                    require_lower_source: false,
                    ownership: Some(ownership),
                    max_rewrite_rows: max_rows_per_pass / 2,
                },
            )
        },
        {
            let config = config.clone();
            move |blocks| compact_metric_blocks(&blocks, &config, 1, wal_check)
        },
    )
    .await?;
    completed += done;
    stopped_on_limit |= stopped;

    // L1 -> L2: merge completed two-hour windows. Runs after the L0 -> L1
    // round so the blocks produced above are eligible in the same pass.
    let (done, stopped) = merge_round(
        index,
        store,
        &MergeRound {
            signal: "metrics",
            target_level: 2,
            max_merges: config.compaction_max_tier_two_merges_per_pass,
            max_rows_per_pass,
        },
        &mut rows_processed,
        |idx, skipped| tier_two_candidate_groups_scoped(idx, now_ns, fan_in, skipped, ownership),
        {
            let config = config.clone();
            move |blocks| compact_metric_blocks(&blocks, &config, 2, wal_check)
        },
    )
    .await?;
    completed += done;
    stopped_on_limit |= stopped;

    let data_dir = config.data_dir.clone();
    tokio::task::spawn_blocking(move || prune_compacted_sources(&data_dir))
        .await
        .map_err(|e| Error::Internal(format!("compaction cleanup task panicked: {e}")))??;
    Ok(LevelPass {
        merges: normalized + completed,
        // Progress is required: a pass that only hit failing groups must not
        // rerun, because those groups fail again.
        more_pending: completed > 0 && stopped_on_limit,
    })
}

async fn normalize_legacy_metrics_once(
    index: &Arc<RwLock<BlockIndex>>,
    store: &BlockIndexStore,
    config: &BlockConfig,
    max_blocks: usize,
    row_budget: u64,
    ownership: &OwnershipRegistry,
) -> Result<(usize, u64)> {
    let mut candidates = {
        let idx = index.read().await;
        idx.blocks
            .iter()
            .filter(|block| {
                block.signal_type == SignalType::Metrics
                    && !is_normalized_metric_path(&block.path)
                    && block.row_count > 0
                    && block.row_count <= MAX_NORMALIZE_ROWS
                    && ownership.may_retire(&block.path)
            })
            .cloned()
            .collect::<Vec<_>>()
    };
    candidates.sort_by_key(|block| block.start_timestamp_ns);

    let mut normalized = 0usize;
    let mut rows_processed = 0u64;
    for (attempted, source) in candidates.into_iter().enumerate() {
        if attempted >= max_blocks
            || rows_processed.saturating_add(source.row_count as u64) > row_budget
        {
            break;
        }
        rows_processed += source.row_count as u64;
        let config = config.clone();
        let source_for_rewrite = source.clone();
        let rewritten = tokio::task::spawn_blocking(move || {
            normalize_legacy_metric_block(&source_for_rewrite, &config)
        })
        .await
        .map_err(|e| Error::Internal(format!("metric normalization task panicked: {e}")))?;
        let rewritten = match rewritten {
            Ok(meta) => meta,
            Err(error) => {
                tracing::warn!(
                    path = ?source.path,
                    rows = source.row_count,
                    error = %error,
                    "legacy metrics block normalization skipped"
                );
                continue;
            }
        };
        {
            let mut idx = index.write().await;
            idx.replace(std::slice::from_ref(&source.path), Some(rewritten.clone()));
            store.mark_dirty();
        }
        normalized += 1;
        tracing::info!(
            rows = source.row_count,
            bytes = rewritten.size_bytes,
            path = ?source.path,
            "legacy metrics block normalized"
        );
    }
    Ok((normalized, rows_processed))
}

fn normalize_legacy_metric_block(
    source: &BlockMetadata,
    config: &BlockConfig,
) -> Result<BlockMetadata> {
    if source.row_count > MAX_NORMALIZE_ROWS {
        return Err(Error::Internal(format!(
            "legacy block exceeds normalization bound of {MAX_NORMALIZE_ROWS} rows"
        )));
    }
    // shortcut: buffers one <=500K-row legacy block; leave larger blocks untouched until normalization streams.
    let points = read_normalization_points(source)?;
    if points.len() != source.row_count {
        return Err(Error::Internal(
            "legacy metrics normalization row count mismatch".into(),
        ));
    }
    let sources = collect_superseded_paths(std::slice::from_ref(source))?;
    let mut catalog = LabelCatalog::default();
    catalog.merge_metadata(source);
    for (_, _, resource, point) in &points {
        catalog.observe(resource);
        catalog.observe(&point.labels);
    }
    // Every point was observed above, so this is the block's exact membership.
    let services = BlockMetadata::services_from_label_values(&catalog.values);
    let mut merged = super::Compactor::write_merged_with_provenance(
        config,
        SignalType::Metrics,
        points,
        Vec::new(),
        Vec::new(),
        catalog.values,
        source.wal_range,
        Some("m_n"),
        &sources,
    )?;
    merged.services = services;
    Ok(merged)
}

fn read_normalization_points(
    source: &BlockMetadata,
) -> Result<Vec<(String, MetricKind, LabelSet, DataPoint)>> {
    let source_table = match SourceTable::load(source.clone()) {
        Ok(table) => table,
        Err(index_error) => {
            let file = crate::storage::block_store::open(&source.path)?;
            let builder = ParquetRecordBatchReaderBuilder::try_new(file)
                .map_err(|e| Error::Parquet(e.to_string()))?;
            if builder.schema().index_of("labels").is_err() {
                return Err(index_error);
            }
            let (points, logs, spans) = super::Compactor::read_source_blocks(
                std::slice::from_ref(source),
                SignalType::Metrics,
            )?;
            if points.len() != source.row_count || !logs.is_empty() || !spans.is_empty() {
                return Err(Error::Internal(
                    "legacy metrics normalization row count mismatch".into(),
                ));
            }
            return Ok(points);
        }
    };
    let mut cursor = MetricDataCursor::new(&source_table)?;
    let mut points = Vec::new();
    for series_id in 0..source_table.table.series_count() {
        let group_index = source_table
            .group_for_series(series_id)
            .ok_or_else(|| Error::Internal("normalization source group missing".into()))?;
        let group = &source_table.groups[group_index].key;
        let entry = source_table.table.series_entry(series_id)?;
        cursor.begin_series(series_id)?;
        for _ in 0..entry.rows {
            let (timestamp_ns, value) = cursor.next_sample()?.ok_or_else(|| {
                Error::Internal("normalization source ended before its series index".into())
            })?;
            points.push((
                group.name.clone(),
                group.kind,
                group.resource.clone(),
                DataPoint::new(timestamp_ns, value, entry.labels.clone())?,
            ));
        }
        cursor.finish_series(series_id)?;
    }
    cursor.finish()?;
    Ok(points)
}

fn prune_compacted_sources(data_dir: &Path) -> Result<usize> {
    // Outputs whose sources are gone. With an object store every delete leaves a
    // marker that is acted on each catalog tick, so asking again every pass
    // would delete the same objects for as long as the output lives.
    static PRUNED: std::sync::Mutex<std::collections::BTreeSet<PathBuf>> =
        std::sync::Mutex::new(std::collections::BTreeSet::new());
    let pruned = || PRUNED.lock().unwrap_or_else(|e| e.into_inner());
    pruned().retain(|output| output.exists());
    let now = std::time::SystemTime::now();
    let mut deleted = 0usize;
    for entry in fs::read_dir(data_dir)? {
        let path = entry?.path();
        // The level tests read the name's prefix, which a block's filter file
        // shares.
        let is_block = path.extension().is_some_and(|e| e == "parquet");
        if !is_block
            || !(is_levelled_metric_path(&path)
                || is_levelled_log_path(&path)
                || is_levelled_trace_path(&path))
        {
            continue;
        }
        let modified = match fs::metadata(&path).and_then(|metadata| metadata.modified()) {
            Ok(modified) => modified,
            Err(error) => {
                tracing::debug!(path = ?path, error = %error, "cannot age compacted block");
                continue;
            }
        };
        if now.duration_since(modified).unwrap_or_default() < SOURCE_DELETE_GRACE
            || pruned().contains(&path)
        {
            continue;
        }
        let mut failed = false;
        for source in read_compacted_sources(&path)? {
            match crate::storage::block_store::delete(&data_dir.join(source)) {
                Ok(true) => deleted += 1,
                Ok(false) => {}
                Err(error) => {
                    failed = true;
                    tracing::warn!(path = ?path, error = %error, "cannot remove superseded source block")
                }
            }
        }
        if !failed {
            pruned().insert(path);
        }
    }
    if deleted > 0 {
        tracing::info!(
            deleted_sources = deleted,
            "removed superseded metrics blocks"
        );
    }
    Ok(deleted)
}

fn is_levelled_metric_path(path: &Path) -> bool {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    name.starts_with("m_n_") || matches!(metric_compaction_level(path), 1 | 2)
}

fn is_normalized_metric_path(path: &Path) -> bool {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    name.starts_with("m_l0_") || is_levelled_metric_path(path)
}

/// Limits and labels for one round of merges at a single target level.
struct MergeRound<'a> {
    signal: &'a str,
    target_level: u8,
    max_merges: usize,
    max_rows_per_pass: u64,
}

/// Runs merges for one target level until no candidate group is left or a limit
/// stops it. Returns `(merges completed, stopped on a limit with work left)`.
///
/// The first group of a pass is always admitted: a window larger than the row
/// budget would otherwise be skipped on every pass and never compact. A group
/// whose merge fails is skipped for the rest of the pass.
async fn merge_round<C, M>(
    index: &Arc<RwLock<BlockIndex>>,
    store: &BlockIndexStore,
    round: &MergeRound<'_>,
    rows_processed: &mut u64,
    mut candidates: C,
    merge: M,
) -> Result<(usize, bool)>
where
    C: FnMut(&BlockIndex, &BTreeSet<i64>) -> Vec<(i64, Vec<BlockMetadata>)>,
    M: Fn(Vec<BlockMetadata>) -> Result<BlockMetadata> + Send + Clone + 'static,
{
    let mut skipped = BTreeSet::new();
    let mut attempted = 0usize;
    let mut completed = 0usize;
    let mut stopped_on_limit = false;
    loop {
        let next = {
            let idx = index.read().await;
            candidates(&idx, &skipped).into_iter().next()
        };
        let Some((bucket, blocks)) = next else {
            break;
        };
        if attempted >= round.max_merges {
            // Work remains but the cap blocks it: the pass is not finished.
            stopped_on_limit = true;
            break;
        }
        attempted += 1;
        let group_rows = blocks
            .iter()
            .try_fold(0u64, |sum, block| sum.checked_add(block.row_count as u64))
            .ok_or_else(|| Error::Internal("compaction row count overflow".into()))?;
        if *rows_processed > 0
            && rows_processed.saturating_add(group_rows) > round.max_rows_per_pass
        {
            skipped.insert(bucket);
            stopped_on_limit = true;
            continue;
        }
        let paths: Vec<_> = blocks.iter().map(|block| block.path.clone()).collect();
        let merge = merge.clone();
        let merged = tokio::task::spawn_blocking(move || merge(blocks))
            .await
            .map_err(|e| {
                Error::Internal(format!("{} compaction task panicked: {e}", round.signal))
            })?;
        let new_meta = match merged {
            Ok(meta) => meta,
            Err(error) => {
                tracing::warn!(
                    signal = round.signal,
                    target_level = round.target_level,
                    bucket_start_ns = bucket,
                    error = %error,
                    "compaction group skipped"
                );
                skipped.insert(bucket);
                continue;
            }
        };
        {
            let mut idx = index.write().await;
            idx.replace(&paths, Some(new_meta.clone()));
            store.mark_dirty();
        }
        completed += 1;
        *rows_processed += group_rows;
        tracing::info!(
            signal = round.signal,
            target_level = round.target_level,
            source_blocks = paths.len(),
            rows = new_meta.row_count,
            bytes = new_meta.size_bytes,
            "blocks compacted"
        );
    }
    Ok((completed, stopped_on_limit))
}

/// One bounded pass over log blocks: L0 -> L1 in 30 minute windows, then
/// L1 -> L2 in 6 hour windows. Mirrors the metrics pass.
pub(crate) async fn compact_logs_levels_pass_scoped(
    index: &Arc<RwLock<BlockIndex>>,
    store: &BlockIndexStore,
    config: &BlockConfig,
    ownership: &OwnershipRegistry,
) -> Result<LevelPass> {
    let has_logs = index
        .read()
        .await
        .blocks
        .iter()
        .any(|block| block.signal_type == SignalType::Logs);
    if !has_logs {
        return Ok(LevelPass::default());
    }
    let Some(_scan_slots) = Scanner::try_reserve_compaction_slots(1) else {
        tracing::debug!("log compaction deferred while the compaction budget is busy");
        return Ok(LevelPass::default());
    };
    let now_ns = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0);
    let wal_check = if ownership.is_compactor() {
        WalCheck::Published
    } else {
        WalCheck::LocalWal(crate::wal::read_commit(&config.data_dir, "logs").0)
    };
    let fan_in = config.compaction_max_merge_blocks.max(2);
    let max_rows_per_pass = config.compaction_max_rows_per_pass;
    let mut rows_processed = 0u64;
    let mut completed = 0usize;
    let mut stopped_on_limit = false;

    let (done, stopped) = merge_round(
        index,
        store,
        &MergeRound {
            signal: "logs",
            target_level: 1,
            max_merges: config.compaction_max_level_one_merges_per_pass,
            max_rows_per_pass,
        },
        &mut rows_processed,
        |idx, skipped| {
            collect_candidate_groups(
                idx,
                now_ns,
                &GroupSpec {
                    signal: SignalType::Logs,
                    window_ns: LOG_LEVEL_ONE_WINDOW_NS,
                    levels: 0..=1,
                    fan_in,
                    skipped,
                    require_lower_source: false,
                    ownership: Some(ownership),
                    max_rewrite_rows: max_rows_per_pass / 2,
                },
            )
        },
        {
            let config = config.clone();
            move |blocks| compact_log_blocks(&blocks, &config, 1, wal_check)
        },
    )
    .await?;
    completed += done;
    stopped_on_limit |= stopped;

    let (done, stopped) = merge_round(
        index,
        store,
        &MergeRound {
            signal: "logs",
            target_level: 2,
            max_merges: config.compaction_max_tier_two_merges_per_pass,
            max_rows_per_pass,
        },
        &mut rows_processed,
        |idx, skipped| {
            collect_candidate_groups(
                idx,
                now_ns,
                &GroupSpec {
                    signal: SignalType::Logs,
                    window_ns: LOG_LEVEL_TWO_WINDOW_NS,
                    levels: 1..=2,
                    fan_in,
                    skipped,
                    require_lower_source: true,
                    ownership: Some(ownership),
                    max_rewrite_rows: u64::MAX,
                },
            )
        },
        {
            let config = config.clone();
            move |blocks| compact_log_blocks(&blocks, &config, 2, wal_check)
        },
    )
    .await?;
    completed += done;
    stopped_on_limit |= stopped;

    let data_dir = config.data_dir.clone();
    tokio::task::spawn_blocking(move || prune_compacted_sources(&data_dir))
        .await
        .map_err(|e| Error::Internal(format!("compaction cleanup task panicked: {e}")))??;
    Ok(LevelPass {
        merges: completed,
        more_pending: completed > 0 && stopped_on_limit,
    })
}

/// A log source block read one Arrow batch at a time, in stored order.
struct LogCursor {
    path: PathBuf,
    reader: ParquetRecordBatchReader,
    rows: std::vec::IntoIter<LogRecord>,
    last_ts: i64,
}

impl LogCursor {
    fn open(path: &Path) -> Result<(Self, u64)> {
        let file = crate::storage::block_store::open(path)?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| Error::Parquet(e.to_string()))?
            .with_batch_size(MERGE_BATCH_ROWS);
        let rows = builder.metadata().file_metadata().num_rows().max(0) as u64;
        let reader = builder.build().map_err(|e| Error::Parquet(e.to_string()))?;
        Ok((
            Self {
                path: path.to_path_buf(),
                reader,
                rows: Vec::new().into_iter(),
                last_ts: i64::MIN,
            },
            rows,
        ))
    }

    /// The next row. Errors if the block is not in timestamp order, because the
    /// merge would then write an unordered output.
    fn next_record(&mut self) -> Result<Option<LogRecord>> {
        loop {
            if let Some(record) = self.rows.next() {
                if record.timestamp_ns < self.last_ts {
                    return Err(Error::Internal(format!(
                        "log block {:?} is not in timestamp order",
                        self.path
                    )));
                }
                self.last_ts = record.timestamp_ns;
                return Ok(Some(record));
            }
            let Some(batch) = self.reader.next() else {
                return Ok(None);
            };
            let batch = batch.map_err(|e| Error::Parquet(e.to_string()))?;
            let mut attr_cache = std::collections::HashMap::new();
            let mut res_cache = std::collections::HashMap::new();
            let mut decoded = Vec::with_capacity(batch.num_rows());
            for row in 0..batch.num_rows() {
                decoded.push(StorageModel::row_to_log(
                    &batch,
                    row,
                    &mut attr_cache,
                    &mut res_cache,
                )?);
            }
            self.rows = decoded.into_iter();
        }
    }
}

/// Merges log blocks into one block at `target_level`, in time order, one
/// Arrow batch per source in memory. The skip index (`parqtel.log_index`) is
/// rebuilt from the rows as they are written, so its granules match the output.
fn compact_log_blocks(
    blocks: &[BlockMetadata],
    config: &BlockConfig,
    target_level: u8,
    wal_check: WalCheck,
) -> Result<BlockMetadata> {
    let wal_range = merged_wal_range(blocks, wal_check)?;
    let superseded = collect_superseded_paths(blocks)?;
    let mut ordered: Vec<&BlockMetadata> = blocks.iter().collect();
    ordered.sort_by_key(|block| block.start_timestamp_ns);

    let mut cursors = Vec::with_capacity(ordered.len());
    let mut expected_rows = 0u64;
    for block in &ordered {
        let (cursor, rows) = LogCursor::open(&block.path)?;
        expected_rows += rows;
        cursors.push(cursor);
    }
    let mut heads: Vec<Option<LogRecord>> = Vec::with_capacity(cursors.len());
    let mut queue = BinaryHeap::new();
    for (i, cursor) in cursors.iter_mut().enumerate() {
        let head = cursor.next_record()?;
        if let Some(record) = &head {
            queue.push(Reverse((record.timestamp_ns, i)));
        }
        heads.push(head);
    }

    let mut index_builder = LogIndexBuilder::new();
    let mut label_names = HashSet::new();
    let mut pending: Vec<LogRecord> = Vec::with_capacity(MERGE_BATCH_ROWS);
    let mut writer: Option<BlockFileWriter> = None;
    let mut written = 0u64;
    let mut start_ts = i64::MAX;
    let mut end_ts = i64::MIN;

    let filename = format!(
        "logs_l{target_level}_{{}}_{{}}_{}.parquet",
        Uuid::new_v4().simple()
    );
    let temp_path = config
        .data_dir
        .join(format!(".tmp_{}", filename.replace("{}", "x")));
    fs::create_dir_all(&config.data_dir)?;
    let _temp = TempBlock(temp_path.clone());

    let flush = |pending: &mut Vec<LogRecord>,
                 writer: &mut Option<BlockFileWriter>,
                 index_builder: &mut LogIndexBuilder|
     -> Result<()> {
        if pending.is_empty() {
            return Ok(());
        }
        let batch = StorageModel::logs_to_chunk(pending)?;
        for record in pending.iter() {
            index_builder.push_record(record);
        }
        if writer.is_none() {
            *writer = Some(BlockFileWriter::create(
                &temp_path,
                batch.schema(),
                &config.compression,
                config.compression_level,
                config.row_group_size,
                wal_range,
                None,
                &superseded,
            )?);
        }
        writer
            .as_mut()
            .ok_or_else(|| Error::Internal("log block writer missing".into()))?
            .write(&batch)?;
        pending.clear();
        Ok(())
    };

    while let Some(Reverse((_, i))) = queue.pop() {
        let record = heads[i]
            .take()
            .ok_or_else(|| Error::Internal("log compaction head missing".into()))?;
        if let Some(next) = cursors[i].next_record()? {
            queue.push(Reverse((next.timestamp_ns, i)));
            heads[i] = Some(next);
        }
        start_ts = start_ts.min(record.timestamp_ns);
        end_ts = end_ts.max(record.timestamp_ns);
        label_names.extend(record.attributes.keys().cloned());
        label_names.extend(record.resource_attributes.keys().cloned());
        pending.push(record);
        written += 1;
        if pending.len() >= MERGE_BATCH_ROWS {
            flush(&mut pending, &mut writer, &mut index_builder)?;
        }
    }
    flush(&mut pending, &mut writer, &mut index_builder)?;
    if written != expected_rows {
        return Err(Error::Internal(
            "merged log row count disagrees with its sources".into(),
        ));
    }
    let mut writer =
        writer.ok_or_else(|| Error::Internal("log compaction produced no rows".into()))?;
    let index = index_builder.finish();
    writer.append_index(LOG_INDEX_FOOTER_KEY, index.to_footer_value()?);
    let source_crc = writer.close_and_sync()?;

    let final_path =
        config
            .data_dir
            .join(filename.replacen("{}", &start_ts.to_string(), 1).replacen(
                "{}",
                &end_ts.to_string(),
                1,
            ));
    fs::rename(&temp_path, &final_path)?;
    sync_parent_dir(&final_path)?;
    crate::storage::block_store::store().publish(&final_path)?;
    let size_bytes = fs::metadata(&final_path)?.len();
    let source = crate::storage::block_filter::Source {
        size: size_bytes,
        crc: Some(source_crc),
    };
    crate::storage::block_filter::write_log(&final_path, source, &index);
    let owned: Vec<BlockMetadata> = blocks.to_vec();
    Ok(BlockMetadata {
        path: final_path,
        start_timestamp_ns: start_ts,
        end_timestamp_ns: end_ts,
        row_count: usize::try_from(written)
            .map_err(|_| Error::Internal("compacted row count exceeds usize".into()))?,
        size_bytes,
        metric_names: HashSet::new(),
        label_names,
        label_values: super::compactor::union_label_values(
            &owned,
            super::compactor::MAX_LABEL_VALUES_PER_FIELD,
        ),
        signal_type: SignalType::Logs,
        wal_range,
        services: BlockMetadata::union_services(&owned),
        log_counts: None,
        source_crc: Some(source_crc),
    })
}

/// One bounded pass over trace blocks: L0 -> L1 in one-hour windows.
///
/// Trace blocks are written time-ordered; the merged block is sorted by
/// `(service, trace_id, start_time)`, so a trace is contiguous and `trace_id`
/// statistics and bloom filters prune whole row groups.
pub(crate) async fn compact_traces_levels_pass_scoped(
    index: &Arc<RwLock<BlockIndex>>,
    store: &BlockIndexStore,
    config: &BlockConfig,
    ownership: &OwnershipRegistry,
) -> Result<LevelPass> {
    let has_traces = index
        .read()
        .await
        .blocks
        .iter()
        .any(|block| block.signal_type == SignalType::Traces);
    if !has_traces {
        return Ok(LevelPass::default());
    }
    let Some(_scan_slots) = Scanner::try_reserve_compaction_slots(1) else {
        tracing::debug!("trace compaction deferred while the compaction budget is busy");
        return Ok(LevelPass::default());
    };
    let now_ns = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0);
    // The trace WAL sits in the parent of the trace block directory.
    let wal_check = if ownership.is_compactor() {
        WalCheck::Published
    } else {
        let wal_dir = config.data_dir.parent().unwrap_or(&config.data_dir);
        WalCheck::LocalWal(crate::wal::read_commit(wal_dir, "traces").0)
    };
    let fan_in = config.compaction_max_merge_blocks.max(2);
    let max_rows_per_pass = config
        .compaction_max_rows_per_pass
        .min(TRACE_MERGE_MAX_ROWS);
    let mut rows_processed = 0u64;

    let (completed, stopped_on_limit) = merge_round(
        index,
        store,
        &MergeRound {
            signal: "traces",
            target_level: 1,
            max_merges: config.compaction_max_level_one_merges_per_pass,
            max_rows_per_pass,
        },
        &mut rows_processed,
        |idx, skipped| {
            collect_candidate_groups(
                idx,
                now_ns,
                &GroupSpec {
                    signal: SignalType::Traces,
                    window_ns: TRACE_WINDOW_NS,
                    levels: 0..=1,
                    fan_in,
                    skipped,
                    require_lower_source: false,
                    ownership: Some(ownership),
                    // A large L1 stays out, and a lone L0 beside it absorbs the
                    // smallest one so the window still converges.
                    max_rewrite_rows: TRACE_MERGE_MAX_ROWS / 2,
                },
            )
            .into_iter()
            .filter_map(|(bucket, blocks)| {
                // The merge holds its group in memory, and `merge_round` always
                // admits a pass's first group, so the cap is applied here.
                // A lone L0 paired with one large L1 is exempt: it can only
                // converge by merging with that L1, and the pair is bounded by
                // one L1 (at most the cap) plus one L0 (at most a block).
                let absorb_pair = blocks.len() == 2
                    && blocks
                        .iter()
                        .any(|block| trace_compaction_level(&block.path) == 1);
                if absorb_pair {
                    return Some((bucket, blocks));
                }
                let mut rows = 0u64;
                let fitting: Vec<_> = blocks
                    .into_iter()
                    .take_while(|block| {
                        rows += block.row_count as u64;
                        rows <= TRACE_MERGE_MAX_ROWS
                    })
                    .collect();
                (fitting.len() >= 2).then_some((bucket, fitting))
            })
            .collect()
        },
        {
            let config = config.clone();
            move |blocks| compact_trace_blocks(&blocks, &config, wal_check)
        },
    )
    .await?;

    let data_dir = config.data_dir.clone();
    tokio::task::spawn_blocking(move || prune_compacted_sources(&data_dir))
        .await
        .map_err(|e| Error::Internal(format!("compaction cleanup task panicked: {e}")))??;
    Ok(LevelPass {
        merges: completed,
        more_pending: completed > 0 && stopped_on_limit,
    })
}

/// Merges trace blocks into one `traces_l1_` block ordered by
/// `(service, trace_id, start_time)`.
///
/// The group is decoded and sorted in memory. The pass trims every candidate
/// group to `TRACE_MERGE_MAX_ROWS`, because a span row is far wider than a log
/// row.
fn compact_trace_blocks(
    blocks: &[BlockMetadata],
    config: &BlockConfig,
    wal_check: WalCheck,
) -> Result<BlockMetadata> {
    let wal_range = merged_wal_range(blocks, wal_check)?;
    let superseded = collect_superseded_paths(blocks)?;
    let mut expected_rows = 0u64;
    let mut spans = Vec::new();
    for block in blocks {
        let file = crate::storage::block_store::open(&block.path)?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| Error::Parquet(e.to_string()))?
            .with_batch_size(MERGE_BATCH_ROWS);
        expected_rows += builder.metadata().file_metadata().num_rows().max(0) as u64;
        let reader = builder.build().map_err(|e| Error::Parquet(e.to_string()))?;
        for batch in reader {
            let batch = batch.map_err(|e| Error::Parquet(e.to_string()))?;
            for row in 0..batch.num_rows() {
                spans.push(StorageModel::row_to_span(&batch, row)?);
            }
        }
    }
    if spans.len() as u64 != expected_rows {
        return Err(Error::Internal(
            "decoded span count disagrees with its sources".into(),
        ));
    }
    spans.sort_by(|a, b| {
        let service = |span: &crate::models::traces::Span| {
            span.attributes
                .get("service.name")
                .unwrap_or_default()
                .to_string()
        };
        service(a)
            .cmp(&service(b))
            .then(a.trace_id.cmp(&b.trace_id))
            .then(a.start_time_ns.cmp(&b.start_time_ns))
    });
    let start_ts = spans.iter().map(|s| s.start_time_ns).min().unwrap_or(0);
    let end_ts = spans.iter().map(|s| s.end_time_ns).max().unwrap_or(0);
    let mut label_names = HashSet::new();
    for span in &spans {
        label_names.extend(span.attributes.keys().cloned());
    }

    let filename = format!(
        "traces_l1_{start_ts}_{end_ts}_{}.parquet",
        Uuid::new_v4().simple()
    );
    let final_path = config.data_dir.join(&filename);
    let temp_path = config.data_dir.join(format!(".tmp_{filename}"));
    fs::create_dir_all(&config.data_dir)?;
    let _temp = TempBlock(temp_path.clone());
    let batch = StorageModel::traces_to_chunk(&spans)?;
    let mut writer = BlockFileWriter::create(
        &temp_path,
        batch.schema(),
        &config.compression,
        config.compression_level,
        config.row_group_size,
        wal_range,
        None,
        &superseded,
    )?;
    writer.write(&batch)?;
    let source_crc = writer.close_and_sync()?;
    fs::rename(&temp_path, &final_path)?;
    sync_parent_dir(&final_path)?;
    crate::storage::block_store::store().publish(&final_path)?;
    let size_bytes = fs::metadata(&final_path)?.len();
    Ok(BlockMetadata {
        path: final_path,
        start_timestamp_ns: start_ts,
        end_timestamp_ns: end_ts,
        row_count: spans.len(),
        size_bytes,
        metric_names: HashSet::new(),
        label_names,
        label_values: super::compactor::union_label_values(
            blocks,
            super::compactor::MAX_LABEL_VALUES_PER_FIELD,
        ),
        signal_type: SignalType::Traces,
        wal_range,
        services: BlockMetadata::union_services(blocks),
        log_counts: None,
        source_crc: Some(source_crc),
    })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::*;
    use crate::storage::block_file::write_block_file;
    use crate::storage::{
        CatalogBlock, ObjectCatalog, RetentionPolicy, SeriesIndex, SeriesSelector, SeriesTable,
        SERIES_INDEX_FOOTER_KEY,
    };
    use std::collections::BTreeSet;

    fn write_metrics_block(
        dir: &Path,
        filename: &str,
        start: i64,
        wal_range: (u64, u64),
        canonical_order: bool,
    ) -> BlockMetadata {
        let resource =
            LabelSet::try_from_iter(vec![("service.name", "api"), ("zone", "east")]).unwrap();
        let mut points: Vec<_> = ["h0", "h1"]
            .into_iter()
            .flat_map(|host| {
                [1i64, 2].into_iter().map(move |offset| {
                    let value = match (host, offset) {
                        ("h0", 2) => MetricValue::Int(start + offset),
                        ("h1", 1) => MetricValue::histogram(
                            3,
                            12.0,
                            Some(1.0),
                            Some(8.0),
                            vec![2.0],
                            vec![1, 2],
                        ),
                        ("h1", 2) => MetricValue::summary(3, 12.0, vec![(0.5, 3.0)]),
                        _ => MetricValue::Double((start + offset) as f64),
                    };
                    DataPoint::new(
                        start + offset,
                        value,
                        LabelSet::try_from_iter(vec![("host", host)]).unwrap(),
                    )
                    .unwrap()
                })
            })
            .collect();
        points.sort_by(|a, b| {
            let fingerprint = |point: &DataPoint| {
                if canonical_order {
                    resource
                        .get("service.name")
                        .filter(|value| !value.is_empty())
                        .map_or_else(
                            || point.labels.fingerprint(),
                            |service| point.labels.with("service.name", service).fingerprint(),
                        )
                } else {
                    point.labels.fingerprint()
                }
            };
            fingerprint(a)
                .cmp(&fingerprint(b))
                .then(a.timestamp_ns.cmp(&b.timestamp_ns))
        });
        let refs = points.iter().collect();
        let run = MetricRun {
            name: "cpu",
            kind: MetricKind::Gauge,
            resource: &resource,
            points: refs,
        };
        let (batch, table) = StorageModel::metric_runs_to_block(&[run]).unwrap();
        let path = dir.join(filename);
        write_block_file(
            &path,
            batch,
            "uncompressed",
            None,
            2,
            Some(wal_range),
            Some(FooterIndex::Series(&table)),
        )
        .unwrap();
        BlockMetadata {
            path: path.clone(),
            start_timestamp_ns: start + 1,
            end_timestamp_ns: start + 2,
            row_count: points.len(),
            size_bytes: fs::metadata(&path).unwrap().len(),
            metric_names: HashSet::from(["cpu".into()]),
            label_names: HashSet::from(["host".into(), "service.name".into(), "zone".into()]),
            label_values: BTreeMap::from([
                ("host".into(), BTreeSet::from(["h0".into(), "h1".into()])),
                ("service.name".into(), BTreeSet::from(["api".into()])),
                ("zone".into(), BTreeSet::from(["east".into()])),
            ]),
            signal_type: SignalType::Metrics,
            wal_range: Some(wal_range),
            services: None,
            log_counts: None,
            source_crc: None,
        }
    }

    #[test]
    fn sources_of_a_merge_are_deleted_once() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("m_l0_source.parquet");
        std::fs::write(&source, b"x").unwrap();
        let output = dir.path().join("m_l1_output.parquet");
        let batch = arrow::record_batch::RecordBatch::try_from_iter([(
            "x",
            std::sync::Arc::new(arrow::array::Int64Array::from(vec![0])) as arrow::array::ArrayRef,
        )])
        .unwrap();
        let mut writer = BlockFileWriter::create(
            &output,
            batch.schema(),
            "zstd",
            None,
            8,
            None,
            None,
            std::slice::from_ref(&source),
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let old = std::time::SystemTime::now() - SOURCE_DELETE_GRACE * 2;
        let file = std::fs::File::options().write(true).open(&output).unwrap();
        file.set_modified(old).unwrap();

        assert_eq!(prune_compacted_sources(dir.path()).unwrap(), 1);
        std::fs::write(&source, b"x").unwrap();
        assert_eq!(prune_compacted_sources(dir.path()).unwrap(), 0);
    }

    #[test]
    fn an_aged_filter_beside_a_compacted_block_does_not_stop_pruning() {
        let dir = tempfile::tempdir().unwrap();
        let sidecar = dir.path().join("logs_l1_1_2_x.parquet.filter");
        std::fs::write(&sidecar, b"PQF1").unwrap();
        std::fs::File::options()
            .write(true)
            .open(&sidecar)
            .unwrap()
            .set_modified(std::time::SystemTime::now() - SOURCE_DELETE_GRACE * 2)
            .unwrap();
        assert_eq!(prune_compacted_sources(dir.path()).unwrap(), 0);
        assert!(sidecar.exists());
    }

    #[test]
    fn streaming_merge_coalesces_series_and_preserves_wal_provenance() {
        let dir = tempfile::tempdir().unwrap();
        let config = BlockConfig {
            data_dir: dir.path().to_path_buf(),
            compression: "uncompressed".into(),
            row_group_size: 2,
            ..Default::default()
        };
        let first = write_metrics_block(dir.path(), "first.parquet", 100, (0, 4), true);
        let second = write_metrics_block(dir.path(), "second.parquet", 200, (4, 8), true);

        let merged = compact_metric_blocks(
            &[first.clone(), second.clone()],
            &config,
            1,
            WalCheck::LocalWal(0),
        )
        .unwrap();
        assert_eq!(merged.row_count, 8);
        assert!(
            !Scanner::backfill_filter(&merged).unwrap(),
            "filter is bound"
        );
        assert_eq!(merged.wal_range, Some((0, 8)));
        assert!(merged
            .path
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("m_l1_"));
        assert!(
            first.path.exists(),
            "sources stay readable during query grace"
        );
        assert!(
            second.path.exists(),
            "sources stay readable during query grace"
        );

        let footer = crate::storage::index_region::test_support::index_text_at(
            &merged.path,
            SERIES_INDEX_FOOTER_KEY,
        )
        .unwrap();
        let index = SeriesIndex::from_owned_table(SeriesTable::from_footer_value(&footer).unwrap())
            .unwrap();
        assert_eq!(index.series_count(), 2, "one entry per logical series");
        assert!((0..index.series_count()).all(|id| {
            index
                .bounds(id as u32)
                .is_some_and(|(_, rows, _, _)| rows == 4)
        }));
        assert_eq!(
            read_compacted_sources(&merged.path).unwrap(),
            vec![
                PathBuf::from("first.parquet"),
                PathBuf::from("second.parquet")
            ]
        );

        let scan = Scanner::scan_block_filtered(merged, "cpu", 0, i64::MAX, &SeriesSelector::all())
            .unwrap();
        assert_eq!(scan.points.len(), 8);
        for host in ["h0", "h1"] {
            let timestamps: Vec<_> = scan
                .points
                .iter()
                .filter(|point| point.labels.get("host") == Some(host))
                .map(|point| point.timestamp_ns)
                .collect();
            assert_eq!(timestamps, vec![101, 102, 201, 202]);
        }
        let values_for = |host| {
            scan.points
                .iter()
                .filter(|point| point.labels.get("host") == Some(host))
                .map(|point| point.value.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            values_for("h0"),
            vec![
                MetricValue::Double(101.0),
                MetricValue::Int(102),
                MetricValue::Double(201.0),
                MetricValue::Int(202),
            ]
        );
        assert_eq!(
            values_for("h1"),
            vec![
                MetricValue::histogram(3, 12.0, Some(1.0), Some(8.0), vec![2.0], vec![1, 2]),
                MetricValue::summary(3, 12.0, vec![(0.5, 3.0)]),
                MetricValue::histogram(3, 12.0, Some(1.0), Some(8.0), vec![2.0], vec![1, 2]),
                MetricValue::summary(3, 12.0, vec![(0.5, 3.0)]),
            ]
        );

        let mut recovered = BlockIndex::new(dir.path());
        recovered.add(first);
        recovered.add(second);
        let stats = super::super::index::reconcile(&mut recovered, SignalType::Metrics).unwrap();
        assert_eq!(stats.dropped, 2);
        assert_eq!(stats.adopted, 1);
        assert_eq!(recovered.total_blocks(), 1);
        assert_eq!(recovered.blocks[0].row_count, 8);
    }

    #[test]
    fn streaming_merge_rejects_noncontiguous_wal_without_touching_sources() {
        let dir = tempfile::tempdir().unwrap();
        let config = BlockConfig {
            data_dir: dir.path().to_path_buf(),
            compression: "uncompressed".into(),
            ..Default::default()
        };
        let first = write_metrics_block(dir.path(), "first.parquet", 100, (0, 4), true);
        let second = write_metrics_block(dir.path(), "second.parquet", 200, (5, 8), true);

        assert!(compact_metric_blocks(
            &[first.clone(), second.clone()],
            &config,
            1,
            WalCheck::LocalWal(0),
        )
        .is_err());
        assert!(first.path.exists());
        assert!(second.path.exists());
        assert_eq!(
            fs::read_dir(dir.path())
                .unwrap()
                .filter_map(std::result::Result::ok)
                .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "parquet"))
                .count(),
            2
        );
    }

    #[test]
    fn published_mode_merges_cross_writer_noncontiguous_ranges_without_a_span() {
        let dir = tempfile::tempdir().unwrap();
        let config = BlockConfig {
            data_dir: dir.path().to_path_buf(),
            compression: "uncompressed".into(),
            ..Default::default()
        };
        // Two writers each staged a block with its own WAL span; on a
        // compactor the ranges are not contiguous and the local commit
        // position is zero.
        let first = write_metrics_block(dir.path(), "writer0.parquet", 100, (0, 4), true);
        let second = write_metrics_block(dir.path(), "writer1.parquet", 200, (5, 8), true);

        let merged = compact_metric_blocks(
            &[first.clone(), second.clone()],
            &config,
            1,
            WalCheck::Published,
        )
        .unwrap();
        assert_eq!(merged.row_count, 8);
        assert_eq!(merged.wal_range, None);

        assert!(
            compact_metric_blocks(&[first, second], &config, 1, WalCheck::LocalWal(0)).is_err(),
            "the single-node path still rejects the same input"
        );
    }

    #[test]
    fn mixed_wal_metadata_is_rejected_before_source_io() {
        let dir = tempfile::tempdir().unwrap();
        let config = BlockConfig {
            data_dir: dir.path().to_path_buf(),
            compression: "uncompressed".into(),
            ..Default::default()
        };
        let block = |name: &str, wal_range| BlockMetadata {
            path: dir.path().join(name),
            start_timestamp_ns: 1,
            end_timestamp_ns: 1,
            row_count: 1,
            size_bytes: 0,
            metric_names: HashSet::new(),
            label_names: HashSet::new(),
            label_values: BTreeMap::new(),
            signal_type: SignalType::Metrics,
            wal_range,
            services: None,
            log_counts: None,
            source_crc: None,
        };

        let error = compact_metric_blocks(
            &[
                block("missing-a.parquet", Some((0, 1))),
                block("missing-b.parquet", None),
            ],
            &config,
            1,
            WalCheck::LocalWal(0),
        )
        .unwrap_err();
        assert!(error
            .to_string()
            .contains("cannot compact blocks with mixed WAL metadata"));
    }

    #[test]
    fn committed_mixed_or_gapped_wal_ranges_merge_without_a_span() {
        let dir = tempfile::tempdir().unwrap();
        let config = BlockConfig {
            data_dir: dir.path().to_path_buf(),
            compression: "uncompressed".into(),
            ..Default::default()
        };
        let with_range = write_metrics_block(dir.path(), "a.parquet", 100, (0, 4), true);
        let mut without_range = write_metrics_block(dir.path(), "b.parquet", 200, (4, 8), true);
        without_range.wal_range = None;
        let gapped = write_metrics_block(dir.path(), "c.parquet", 300, (9, 12), true);

        // Commit below the ranges: still not mergeable, still rejected.
        crate::wal::commit_position(dir.path(), "metrics", crate::wal::WalPosition(3)).unwrap();
        let mixed = [with_range.clone(), without_range.clone()];
        assert!(compact_metric_blocks(&mixed, &config, 1, WalCheck::LocalWal(3)).is_err());

        // Every range committed: nothing can be replayed, so merge with no span.
        crate::wal::commit_position(dir.path(), "metrics", crate::wal::WalPosition(12)).unwrap();
        let merged = compact_metric_blocks(&mixed, &config, 1, WalCheck::LocalWal(12)).unwrap();
        assert_eq!(merged.row_count, 8);
        assert_eq!(merged.wal_range, None);

        let merged =
            compact_metric_blocks(&[with_range, gapped], &config, 1, WalCheck::LocalWal(12))
                .unwrap();
        assert_eq!(merged.row_count, 8);
        assert_eq!(merged.wal_range, None);
    }

    #[test]
    fn legacy_normalization_skips_blocks_above_memory_bound() {
        let dir = tempfile::tempdir().unwrap();
        let config = BlockConfig {
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        };
        let block = BlockMetadata {
            path: dir.path().join("missing.parquet"),
            start_timestamp_ns: 1,
            end_timestamp_ns: 1,
            row_count: MAX_NORMALIZE_ROWS + 1,
            size_bytes: 0,
            metric_names: HashSet::new(),
            label_names: HashSet::new(),
            label_values: BTreeMap::new(),
            signal_type: SignalType::Metrics,
            wal_range: None,
            services: None,
            log_counts: None,
            source_crc: None,
        };

        let error = normalize_legacy_metric_block(&block, &config).unwrap_err();
        assert!(error
            .to_string()
            .contains("legacy block exceeds normalization bound of 500000 rows"));
        assert!(!block.path.exists());
    }

    #[test]
    fn legacy_normalization_orders_series_by_query_visible_labels() {
        let dir = tempfile::tempdir().unwrap();
        let config = BlockConfig {
            data_dir: dir.path().to_path_buf(),
            compression: "uncompressed".into(),
            row_group_size: 2,
            ..Default::default()
        };
        let legacy = write_metrics_block(dir.path(), "legacy.parquet", 100, (0, 4), false);
        let footer = crate::storage::index_region::test_support::index_text_at(
            &legacy.path,
            SERIES_INDEX_FOOTER_KEY,
        )
        .unwrap();
        let legacy_table = SeriesTable::from_footer_value(&footer).unwrap();
        let legacy_fingerprints: Vec<_> = (0..legacy_table.series_count())
            .map(|id| legacy_table.series_entry(id).unwrap().labels.fingerprint())
            .collect();
        let mut sorted = legacy_fingerprints.clone();
        sorted.sort_unstable();
        assert_ne!(legacy_fingerprints, sorted, "fixture must use legacy order");

        let normalized = normalize_legacy_metric_block(&legacy, &config).unwrap();
        assert!(normalized
            .path
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("m_n_"));
        assert!(
            legacy.path.exists(),
            "legacy source stays readable during grace"
        );
        assert_eq!(
            read_compacted_sources(&normalized.path).unwrap(),
            vec![PathBuf::from("legacy.parquet")]
        );

        let footer = crate::storage::index_region::test_support::index_text_at(
            &normalized.path,
            SERIES_INDEX_FOOTER_KEY,
        )
        .unwrap();
        let table = SeriesTable::from_footer_value(&footer).unwrap();
        let fingerprints: Vec<_> = (0..table.series_count())
            .map(|id| table.series_entry(id).unwrap().labels.fingerprint())
            .collect();
        let mut ordered = fingerprints.clone();
        ordered.sort_unstable();
        assert_eq!(fingerprints, ordered);
        assert_eq!(table.series_count(), 2);
        let normalized_source = SourceTable::load(normalized).unwrap();
        assert_eq!(
            build_output_plan(&[normalized_source]).unwrap().total_rows,
            4
        );

        let mut recovered = BlockIndex::new(dir.path());
        recovered.add(legacy);
        let stats = super::super::index::reconcile(&mut recovered, SignalType::Metrics).unwrap();
        assert_eq!(stats.dropped, 1);
        assert_eq!(stats.adopted, 1);
        assert_eq!(recovered.total_blocks(), 1);
    }

    fn completed_two_hour_window() -> i64 {
        let now = chrono::Utc::now().timestamp_nanos_opt().unwrap();
        (now.div_euclid(LEVEL_TWO_WINDOW_NS) - 1) * LEVEL_TWO_WINDOW_NS
    }

    fn write_tier_two_sources(dir: &Path, window_start: i64) -> (Vec<String>, BlockIndex) {
        let mut index = BlockIndex::new(dir);
        let mut names = Vec::new();
        for i in 0..24i64 {
            let name = format!("m_l1_{i}.parquet");
            let start = window_start + i * LEVEL_ONE_WINDOW_NS;
            let wal = ((i * 4) as u64, ((i + 1) * 4) as u64);
            index.add(write_metrics_block(dir, &name, start, wal, true));
            names.push(name);
        }
        (names, index)
    }

    async fn run_compaction_passes(
        index: &Arc<RwLock<BlockIndex>>,
        store: &BlockIndexStore,
        config: &BlockConfig,
    ) {
        for _ in 0..8 {
            compact_metrics_levels_once(index, store, config)
                .await
                .unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn tier_two_compacts_one_completed_window_into_a_single_block() {
        let _guard = crate::storage::COMPACTION_BUDGET_TEST.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let config = BlockConfig {
            data_dir: dir.path().to_path_buf(),
            compression: "uncompressed".into(),
            row_group_size: 2,
            ..Default::default()
        };
        let (names, built) = write_tier_two_sources(dir.path(), completed_two_hour_window());
        let store = BlockIndexStore::new(&built);
        let index = Arc::new(RwLock::new(built));
        run_compaction_passes(&index, &store, &config).await;

        let idx = index.read().await;
        assert_eq!(idx.total_blocks(), 1, "24 L1 blocks collapse into one L2");
        let l2 = &idx.blocks[0];
        assert!(l2
            .path
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("m_l2_"));
        assert_eq!(l2.row_count, 24 * 4, "every source row is preserved");
        let sources = read_compacted_sources(&l2.path).unwrap();
        for name in &names {
            assert!(
                sources.contains(&PathBuf::from(name)),
                "footer must list L1 source {name}"
            );
        }
        let scan =
            Scanner::scan_block_filtered(l2.clone(), "cpu", 0, i64::MAX, &SeriesSelector::all())
                .unwrap();
        assert_eq!(scan.points.len(), 96);
        let hosts: BTreeSet<_> = scan
            .points
            .iter()
            .filter_map(|point| point.labels.get("host"))
            .collect();
        assert_eq!(hosts, BTreeSet::from(["h0", "h1"]));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn tier_two_skips_window_containing_now() {
        let _guard = crate::storage::COMPACTION_BUDGET_TEST.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let config = BlockConfig {
            data_dir: dir.path().to_path_buf(),
            compression: "uncompressed".into(),
            row_group_size: 2,
            ..Default::default()
        };
        let now = chrono::Utc::now().timestamp_nanos_opt().unwrap();
        let window_start = now.div_euclid(LEVEL_TWO_WINDOW_NS) * LEVEL_TWO_WINDOW_NS;
        let (_, built) = write_tier_two_sources(dir.path(), window_start);
        let store = BlockIndexStore::new(&built);
        let index = Arc::new(RwLock::new(built));
        run_compaction_passes(&index, &store, &config).await;

        let idx = index.read().await;
        assert_eq!(idx.total_blocks(), 24);
        assert!(idx
            .blocks
            .iter()
            .all(|block| metric_compaction_level(&block.path) == 1));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn tier_two_second_pass_is_a_noop() {
        let _guard = crate::storage::COMPACTION_BUDGET_TEST.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let config = BlockConfig {
            data_dir: dir.path().to_path_buf(),
            compression: "uncompressed".into(),
            row_group_size: 2,
            ..Default::default()
        };
        let (_, built) = write_tier_two_sources(dir.path(), completed_two_hour_window());
        let store = BlockIndexStore::new(&built);
        let index = Arc::new(RwLock::new(built));
        run_compaction_passes(&index, &store, &config).await;
        let converged = index.read().await.blocks[0].path.clone();

        let now = chrono::Utc::now().timestamp_nanos_opt().unwrap();
        {
            let idx = index.read().await;
            assert!(
                tier_two_candidate_groups(&idx, now, MAX_MERGE_FAN_IN, &BTreeSet::new()).is_empty(),
                "a lone L2 block in a completed window must not be re-merged"
            );
        }

        let completed = compact_metrics_levels_once(&index, &store, &config)
            .await
            .unwrap();
        assert_eq!(completed, 0);
        let idx = index.read().await;
        assert_eq!(idx.total_blocks(), 1);
        assert_eq!(idx.blocks[0].path, converged);
        assert_eq!(idx.blocks[0].row_count, 96);
    }

    /// A sharded compactor shares the catalog with other writers. It may merge
    /// only the blocks it owns; foreign sources stay untouched, even when they
    /// sit in the same completed window.
    #[tokio::test(flavor = "multi_thread")]
    async fn scoped_compaction_merges_only_owned_sources() {
        let _guard = crate::storage::COMPACTION_BUDGET_TEST.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let config = BlockConfig {
            data_dir: dir.path().to_path_buf(),
            compression: "uncompressed".into(),
            row_group_size: 2,
            ..Default::default()
        };
        let (names, built) = write_tier_two_sources(dir.path(), completed_two_hour_window());
        let store = BlockIndexStore::new(&built);
        let index = Arc::new(RwLock::new(built));

        let ownership = OwnershipRegistry::scoped();
        ownership.set_unsettled(Default::default());
        let owned = [names[0].clone(), names[1].clone()];
        for name in &names {
            let writer = if owned.contains(name) { "me" } else { "other" };
            ownership.adopt(name, Some(writer), "me");
        }

        for _ in 0..8 {
            compact_metrics_levels_once_scoped(&index, &store, &config, &ownership)
                .await
                .unwrap();
        }

        let idx = index.read().await;
        assert_eq!(
            idx.total_blocks(),
            23,
            "22 foreign L1 blocks survive untouched"
        );
        let foreign: Vec<_> = idx
            .blocks
            .iter()
            .filter(|block| {
                block
                    .path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| names[2..].iter().any(|source| source == name))
            })
            .collect();
        assert_eq!(foreign.len(), 22);
        assert!(foreign.iter().all(|block| block.path.exists()));

        let merged: Vec<_> = idx
            .blocks
            .iter()
            .filter(|block| {
                block
                    .path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.starts_with("m_l2_"))
            })
            .collect();
        assert_eq!(merged.len(), 1, "the two owned L1 blocks still merge");
        assert_eq!(merged[0].row_count, 8);
    }

    /// A compactor never merges a source past its writer's published commit:
    /// retiring it would leave the writer unable to tell "never published" from
    /// "retired" after a crash. The same two sources merge once they settle.
    #[tokio::test(flavor = "multi_thread")]
    async fn compaction_leaves_unsettled_sources_alone_until_they_settle() {
        let _guard = crate::storage::COMPACTION_BUDGET_TEST.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let config = BlockConfig {
            data_dir: dir.path().to_path_buf(),
            compression: "uncompressed".into(),
            row_group_size: 2,
            ..Default::default()
        };
        let (names, built) = write_tier_two_sources(dir.path(), completed_two_hour_window());
        let store = BlockIndexStore::new(&built);
        let index = Arc::new(RwLock::new(built));
        let total = index.read().await.total_blocks();

        let ownership = OwnershipRegistry::compactor();
        for name in &names {
            ownership.adopt(name, Some("writer"), "compactor");
        }
        ownership.set_unsettled(names.iter().cloned().collect());
        for _ in 0..4 {
            compact_metrics_levels_once_scoped(&index, &store, &config, &ownership)
                .await
                .unwrap();
        }
        assert_eq!(
            index.read().await.total_blocks(),
            total,
            "nothing merges while every source is past its writer's commit"
        );
        assert!(names.iter().all(|name| dir.path().join(name).exists()));

        ownership.set_unsettled(Default::default());
        for _ in 0..8 {
            compact_metrics_levels_once_scoped(&index, &store, &config, &ownership)
                .await
                .unwrap();
        }
        assert!(
            index.read().await.total_blocks() < total,
            "settled sources merge"
        );
    }

    /// A lone metric L0 is offered on its own exactly when its two-hour window
    /// closes: not a nanosecond before, even though its five-minute window
    /// closed long ago.
    #[test]
    fn a_lone_level_zero_block_is_offered_only_once_its_two_hour_window_closes() {
        let dir = tempfile::tempdir().unwrap();
        let window = 1_800_000_000 * 1_000_000_000 / LEVEL_TWO_WINDOW_NS * LEVEL_TWO_WINDOW_NS;
        let block = write_metrics_block(
            dir.path(),
            "m_l0_lone.parquet",
            window + 10 * 60 * 1_000_000_000,
            (0, 4),
            true,
        );
        let mut index = BlockIndex::new(dir.path());
        index.add(block);
        let skipped = BTreeSet::new();
        let ownership = OwnershipRegistry::compactor();
        ownership.set_unsettled(Default::default());
        let groups = |now_ns| {
            collect_candidate_groups(
                &index,
                now_ns,
                &GroupSpec {
                    signal: SignalType::Metrics,
                    window_ns: LEVEL_ONE_WINDOW_NS,
                    levels: 0..=1,
                    fan_in: MAX_MERGE_FAN_IN,
                    skipped: &skipped,
                    require_lower_source: false,
                    ownership: Some(&ownership),
                    max_rewrite_rows: u64::MAX,
                },
            )
        };
        let closes = window + LEVEL_TWO_WINDOW_NS;
        assert!(
            groups(closes - 1).is_empty(),
            "offered before its two-hour window closed"
        );
        let offered = groups(closes);
        assert_eq!(offered.len(), 1, "a settled lone L0 must be offered");
        assert_eq!(offered[0].1.len(), 1);
    }

    /// R-2 end-to-end: two writers and one compactor share the object catalog.
    /// The compactor merges a cross-writer L0 pair, retires those sources in the
    /// manifest, and a subsequent writer catalog tick cannot resurrect them.
    #[tokio::test(flavor = "multi_thread")]
    async fn sharded_compaction_retires_sources_and_writers_never_resurrect_them() {
        let _guard = crate::storage::COMPACTION_BUDGET_TEST.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let config = BlockConfig {
            data_dir: dir.path().to_path_buf(),
            compression: "uncompressed".into(),
            row_group_size: 2,
            compaction_max_level_one_merges_per_pass: 8,
            ..Default::default()
        };

        // Two L0 blocks per writer. The "a" pair shares one completed
        // five-minute bucket so the compactor merges across writers; the "b"
        // blocks sit alone in older two-hour windows that have closed, so each
        // is promoted to L1 on its own. No two blocks share a completed
        // two-hour window afterwards, so the L1 -> L2 pass has nothing to merge.
        let window_start = completed_two_hour_window();
        let merged_ts = window_start + 10 * 60 * 1_000_000_000;
        let older = window_start - LEVEL_TWO_WINDOW_NS;
        let w0_a = write_metrics_block(
            dir.path(),
            "m_l0_writer0_a.parquet",
            merged_ts,
            (0, 4),
            true,
        );
        let w1_a = write_metrics_block(
            dir.path(),
            "m_l0_writer1_a.parquet",
            merged_ts + 1_000_000_000,
            (5, 8),
            true,
        );
        let w0_b = write_metrics_block(
            dir.path(),
            "m_l0_writer0_b.parquet",
            older + 10 * 60 * 1_000_000_000,
            (20, 24),
            true,
        );
        let w1_b = write_metrics_block(
            dir.path(),
            "m_l0_writer1_b.parquet",
            older - LEVEL_TWO_WINDOW_NS + 10 * 60 * 1_000_000_000,
            (30, 34),
            true,
        );

        let mut built = BlockIndex::new(dir.path());
        for block in [&w0_a, &w1_a, &w0_b, &w1_b] {
            built.add(block.clone());
        }
        let store = BlockIndexStore::at_path(dir.path().join("index.json"));
        let index = Arc::new(RwLock::new(built));

        // Shared catalog over in-memory object storage: each writer publishes
        // its own two L0 keys under its lease.
        let catalog = ObjectCatalog::new(
            std::sync::Arc::new(object_store::memory::InMemory::new()),
            "p",
        );
        let published = |meta: &BlockMetadata, writer: &str| {
            let mut block = CatalogBlock::from_metadata(meta).unwrap();
            block.writer = Some(writer.to_string());
            block
        };
        catalog
            .publish(
                vec![published(&w0_a, "writer-0"), published(&w0_b, "writer-0")],
                Some("writer-0".into()),
            )
            .await
            .unwrap();
        catalog
            .publish(
                vec![published(&w1_a, "writer-1"), published(&w1_b, "writer-1")],
                Some("writer-1".into()),
            )
            .await
            .unwrap();
        let manifest = catalog.manifest().await.unwrap().unwrap();
        assert_eq!(
            manifest.blocks.len(),
            4,
            "manifest holds both writers' L0 keys"
        );
        let writers: HashSet<&str> = manifest
            .blocks
            .iter()
            .filter_map(|block| block.writer.as_deref())
            .collect();
        assert_eq!(writers, HashSet::from(["writer-0", "writer-1"]));

        // The compactor sees the whole catalog but no local WAL, so it merges
        // the cross-writer pair with WalCheck::Published.
        let ownership = OwnershipRegistry::compactor();
        ownership.set_unsettled(Default::default());
        let completed = compact_metrics_levels_once_scoped(&index, &store, &config, &ownership)
            .await
            .unwrap();
        assert_eq!(
            completed, 3,
            "the cross-writer L0 pair merges and each lone settled L0 is promoted"
        );

        let l1 = {
            let idx = index.read().await;
            assert!(
                idx.blocks
                    .iter()
                    .all(|block| metric_compaction_level(&block.path) == 1),
                "no L0 block is left behind"
            );
            idx.blocks
                .iter()
                .find(|block| {
                    read_compacted_sources(&block.path)
                        .unwrap()
                        .iter()
                        .any(|path| path.to_string_lossy() == "m_l0_writer0_a.parquet")
                })
                .cloned()
                .expect("compactor must produce the cross-writer L1 block")
        };
        assert!(l1.path.exists(), "the L1 output is written to the data dir");
        assert_eq!(l1.row_count, 8, "both sources' rows survive the merge");
        assert_eq!(
            l1.wal_range, None,
            "non-contiguous cross-writer WAL spans yield no replayable range"
        );

        let sources: Vec<String> = read_compacted_sources(&l1.path)
            .unwrap()
            .iter()
            .map(|path| path.to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            sources,
            vec![
                "m_l0_writer0_a.parquet".to_string(),
                "m_l0_writer1_a.parquet".to_string()
            ],
            "the merged block's footer names exactly the two retired sources"
        );
        let retired: HashSet<String> = sources.iter().cloned().collect();

        // Publishing the compactor's output retires the merged sources in the
        // same CAS update.
        let l1_key = l1.path.file_name().unwrap().to_string_lossy().into_owned();
        let mut merged = CatalogBlock::from_metadata(&l1).unwrap();
        merged.writer = Some("compactor".into());
        let manifest = catalog
            .publish_with_retirements(vec![merged], Some("compactor".into()), &retired)
            .await
            .unwrap();
        let keys: HashSet<&str> = manifest
            .blocks
            .iter()
            .map(|block| block.key.as_str())
            .collect();
        assert!(
            keys.contains(l1_key.as_str()),
            "the merged block is published"
        );
        for source in &sources {
            assert!(
                !keys.contains(source.as_str()),
                "retired source {source} must be gone from the manifest"
            );
        }
        assert!(keys.contains("m_l0_writer0_b.parquet"));
        assert!(keys.contains("m_l0_writer1_b.parquet"));
        assert_eq!(keys.len(), 3);

        // Resurrection check: writer-0's next catalog tick republishes its own
        // live block. The retired sources are already absent from the manifest,
        // so nothing brings them back.
        let manifest = catalog
            .publish(vec![published(&w0_b, "writer-0")], Some("writer-0".into()))
            .await
            .unwrap();
        let keys: HashSet<&str> = manifest
            .blocks
            .iter()
            .map(|block| block.key.as_str())
            .collect();
        assert!(
            keys.contains(l1_key.as_str()),
            "the compactor's output survives a writer tick"
        );
        assert!(keys.contains("m_l0_writer0_b.parquet"));
        for source in &sources {
            assert!(
                !keys.contains(source.as_str()),
                "writer-0's tick must not resurrect retired source {source}"
            );
        }

        // Retention evidence: the compactor registry retires an expired block
        // while in-window blocks (including its own merged output) survive.
        let now = chrono::Utc::now().timestamp_nanos_opt().unwrap();
        let expired_ts = now - 30 * 24 * 3600 * 1_000_000_000;
        let expired = write_metrics_block(
            dir.path(),
            "retention_expired.parquet",
            expired_ts,
            (100, 104),
            true,
        );
        let fresh = write_metrics_block(
            dir.path(),
            "retention_fresh.parquet",
            now - 1_000_000_000,
            (200, 204),
            true,
        );
        {
            let mut idx = index.write().await;
            idx.add(expired.clone());
            idx.add(fresh.clone());
        }
        let ownership = OwnershipRegistry::compactor();
        ownership.set_unsettled(Default::default());
        RetentionPolicy::enforce_scoped(&index, &store, 7, &ownership, None)
            .await
            .unwrap();
        assert!(!expired.path.exists(), "the expired block file is deleted");
        assert!(fresh.path.exists(), "the in-window block survives");
        assert!(
            l1.path.exists(),
            "the compactor's merged output survives the sweep"
        );
        {
            let idx = index.read().await;
            assert!(
                !idx.blocks.iter().any(|block| block.path == expired.path),
                "the expired block leaves the index"
            );
            assert!(idx.blocks.iter().any(|block| block.path == fresh.path));
            assert!(idx.blocks.iter().any(|block| block.path == l1.path));
        }
    }
}
