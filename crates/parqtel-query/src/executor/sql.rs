//! SQL over the `metrics`, `logs` and `traces` views (feature `sql`).
//!
//! Each view loads on the first DataFusion scan that reads it, from the same
//! block index, scanners and memory buffer the native queries use, restricted
//! to the request's time range. Only the columns the plan projects are built.
//! Source reads share one request budget (rows, blocks, input bytes); exceeding
//! it is an error, never a partial table.

use super::QueryExecutor;
use datafusion::arrow::array::{
    ArrayRef, Float64Array, Int32Array, Int64Array, StringArray, TimestampNanosecondArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::catalog::Session;
use datafusion::common::ScalarValue;
use datafusion::datasource::{MemTable, TableProvider, TableType};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::execution::context::SQLOptions;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::logical_expr::{Expr, Operator, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::StreamExt;
use parqtel_core::storage::{LogColumnPrefilter, Pushdown};
use parqtel_core::storage::{LogParts, LogScan, SpanColumns, SpanParts, SpanScan};
use parqtel_core::text::fold_case;
use parqtel_core::{
    DataPoint, Error, LabelSet, LogRecord, MetricValue, Result, RowBudget, Scanner, Span,
};
use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;

/// Maximum rows returned to the client; a larger result is cut and flagged.
pub const MAX_RESULT_ROWS: usize = 1000;
/// Ceiling on source rows one SQL request may read across all views.
const MAX_SOURCE_ROWS: usize = 250_000;
/// Maximum result columns; wider output is rejected rather than truncated.
const MAX_RESULT_COLUMNS: usize = 64;
/// Maximum input bytes (built Arrow arrays) one SQL request may materialize.
const MAX_INPUT_BYTES: usize = 64 << 20;
/// DataFusion working memory for one request; a sort or aggregate past it fails.
const SQL_MEMORY_BYTES: usize = 128 << 20;
/// SQL requests executing at once per process; more get HTTP 429.
pub(super) const SQL_CONCURRENCY: usize = 2;

/// One result column: the name and its coarse type for the client.
#[derive(Debug, Clone, serde::Serialize)]
pub struct SqlColumn {
    pub name: String,
    #[serde(rename = "type")]
    pub kind: &'static str,
}

/// A SQL result page: columns, up to [`MAX_RESULT_ROWS`] rows, and whether more existed.
#[derive(Debug, Clone, serde::Serialize)]
pub struct SqlResult {
    pub columns: Vec<SqlColumn>,
    pub rows: Vec<Vec<serde_json::Value>>,
    pub truncated: bool,
}

fn ts_type() -> DataType {
    DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
}

fn metrics_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("timestamp_ns", ts_type(), false),
        Field::new("metric_name", DataType::Utf8, false),
        Field::new("service_name", DataType::Utf8, true),
        Field::new("value_float", DataType::Float64, true),
        Field::new("value_int", DataType::Int64, true),
        Field::new("labels", DataType::Utf8, false),
    ]))
}

fn logs_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("timestamp_ns", ts_type(), false),
        Field::new("severity_number", DataType::Int32, false),
        Field::new("severity_text", DataType::Utf8, false),
        Field::new("service_name", DataType::Utf8, true),
        Field::new("body", DataType::Utf8, false),
        Field::new("trace_id", DataType::Utf8, true),
        Field::new("span_id", DataType::Utf8, true),
        Field::new("attributes", DataType::Utf8, false),
        Field::new("resource_attributes", DataType::Utf8, false),
    ]))
}

fn traces_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("start_time_ns", ts_type(), false),
        Field::new("end_time_ns", ts_type(), false),
        Field::new("duration_ns", DataType::Int64, false),
        Field::new("trace_id", DataType::Utf8, false),
        Field::new("span_id", DataType::Utf8, false),
        Field::new("parent_span_id", DataType::Utf8, true),
        Field::new("span_name", DataType::Utf8, false),
        Field::new("service_name", DataType::Utf8, true),
        Field::new("status_code", DataType::Int32, false),
        Field::new("attributes", DataType::Utf8, false),
    ]))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Hex ID, or null for the all-zero "no ID" value.
fn opt_hex(bytes: &[u8]) -> Option<String> {
    if bytes.iter().all(|&b| b == 0) {
        None
    } else {
        Some(hex(bytes))
    }
}

/// Counts source rows, blocks and input bytes against the per-request limits.
#[derive(Debug)]
struct Budget {
    rows: usize,
    row_limit: usize,
    blocks: usize,
    block_limit: usize,
    bytes: usize,
}

impl Budget {
    fn remaining(&self) -> usize {
        self.row_limit.saturating_sub(self.rows)
    }

    fn exceeded(&self) -> Error {
        Error::Validation(format!(
            "SQL reads more than {} source rows; narrow the time range",
            self.row_limit
        ))
    }

    fn charge(&mut self, rows: usize) -> Result<()> {
        self.rows = self.rows.saturating_add(rows);
        if self.rows > self.row_limit {
            return Err(self.exceeded());
        }
        Ok(())
    }

    fn charge_blocks(&mut self, blocks: usize) -> Result<()> {
        self.blocks = self.blocks.saturating_add(blocks);
        if self.blocks > self.block_limit {
            return Err(Error::Validation(format!(
                "SQL reads more than {} blocks (query.max_scan_blocks); narrow the time range",
                self.block_limit
            )));
        }
        Ok(())
    }

    fn charge_bytes(&mut self, bytes: usize) -> Result<()> {
        self.bytes = self.bytes.saturating_add(bytes);
        if self.bytes > MAX_INPUT_BYTES {
            return Err(Error::Validation(
                "SQL input exceeds 64 MiB; select fewer columns or narrow the time range".into(),
            ));
        }
        Ok(())
    }
}

/// Column `col` (schema order) of the metric rows.
fn metric_column(rows: &[(String, DataPoint)], col: usize) -> Result<ArrayRef> {
    Ok(match col {
        0 => Arc::new(
            TimestampNanosecondArray::from_iter_values(rows.iter().map(|(_, d)| d.timestamp_ns))
                .with_timezone("UTC"),
        ) as ArrayRef,
        1 => Arc::new(StringArray::from_iter_values(
            rows.iter().map(|(m, _)| m.as_str()),
        )),
        2 => Arc::new(
            rows.iter()
                .map(|(_, d)| d.labels.get("service.name"))
                .collect::<StringArray>(),
        ),
        3 => Arc::new(
            rows.iter()
                .map(|(_, d)| match d.value {
                    MetricValue::Double(v) => Some(v),
                    _ => None,
                })
                .collect::<Float64Array>(),
        ),
        4 => Arc::new(
            rows.iter()
                .map(|(_, d)| match d.value {
                    MetricValue::Int(v) => Some(v),
                    _ => None,
                })
                .collect::<Int64Array>(),
        ),
        5 => Arc::new(StringArray::from_iter_values(
            rows.iter().map(|(_, d)| d.labels.json_str()),
        )),
        _ => return Err(Error::Query(format!("SQL column {col} out of range"))),
    })
}

/// Column `col` (schema order) of the log rows.
fn log_column(rows: &[LogRecord], col: usize) -> Result<ArrayRef> {
    Ok(match col {
        0 => Arc::new(
            TimestampNanosecondArray::from_iter_values(rows.iter().map(|l| l.timestamp_ns))
                .with_timezone("UTC"),
        ) as ArrayRef,
        1 => Arc::new(Int32Array::from_iter_values(
            rows.iter().map(|l| l.severity_number),
        )),
        2 => Arc::new(StringArray::from_iter_values(
            rows.iter().map(|l| l.severity_text.as_str()),
        )),
        3 => Arc::new(
            rows.iter()
                .map(|l| l.resource_attributes.get("service.name"))
                .collect::<StringArray>(),
        ),
        4 => Arc::new(StringArray::from_iter_values(
            rows.iter().map(|l| l.body.as_str()),
        )),
        5 => Arc::new(
            rows.iter()
                .map(|l| opt_hex(&l.trace_id))
                .collect::<StringArray>(),
        ),
        6 => Arc::new(
            rows.iter()
                .map(|l| opt_hex(&l.span_id))
                .collect::<StringArray>(),
        ),
        7 => Arc::new(StringArray::from_iter_values(
            rows.iter().map(|l| l.attributes.json_str()),
        )),
        8 => Arc::new(StringArray::from_iter_values(
            rows.iter().map(|l| l.resource_attributes.json_str()),
        )),
        _ => return Err(Error::Query(format!("SQL column {col} out of range"))),
    })
}

/// Column `col` (schema order) of the span rows.
fn trace_column(rows: &[Span], col: usize) -> Result<ArrayRef> {
    Ok(match col {
        0 => Arc::new(
            TimestampNanosecondArray::from_iter_values(rows.iter().map(|s| s.start_time_ns))
                .with_timezone("UTC"),
        ) as ArrayRef,
        1 => Arc::new(
            TimestampNanosecondArray::from_iter_values(rows.iter().map(|s| s.end_time_ns))
                .with_timezone("UTC"),
        ),
        2 => Arc::new(Int64Array::from_iter_values(
            rows.iter().map(|s| s.duration_ns()),
        )),
        3 => Arc::new(StringArray::from_iter_values(
            rows.iter().map(|s| hex(&s.trace_id)),
        )),
        4 => Arc::new(StringArray::from_iter_values(
            rows.iter().map(|s| hex(&s.span_id)),
        )),
        5 => Arc::new(
            rows.iter()
                .map(|s| opt_hex(&s.parent_span_id))
                .collect::<StringArray>(),
        ),
        6 => Arc::new(StringArray::from_iter_values(
            rows.iter().map(|s| s.name.as_str()),
        )),
        7 => Arc::new(
            rows.iter()
                .map(|s| s.attributes.get("service.name"))
                .collect::<StringArray>(),
        ),
        8 => Arc::new(Int32Array::from_iter_values(
            rows.iter().map(|s| s.status.code),
        )),
        9 => Arc::new(StringArray::from_iter_values(
            rows.iter().map(|s| s.attributes.json_str()),
        )),
        _ => return Err(Error::Query(format!("SQL column {col} out of range"))),
    })
}

/// Builds a batch holding only the schema columns `cols` (sorted, in schema order).
fn project_batch(
    schema: &SchemaRef,
    cols: &[usize],
    rows: usize,
    column: impl Fn(usize) -> Result<ArrayRef>,
) -> Result<RecordBatch> {
    let projected = Arc::new(
        schema
            .project(cols)
            .map_err(|e| Error::Arrow(e.to_string()))?,
    );
    let arrays = cols
        .iter()
        .map(|&c| column(c))
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new_with_options(
        projected,
        arrays,
        &RecordBatchOptions::new().with_row_count(Some(rows)),
    )
    .map_err(|e| Error::Arrow(e.to_string()))
}

/// Maps a DataFusion failure to the error the client sees. Budget and source
/// errors raised inside a scan are unwrapped; memory exhaustion gets its own message.
fn df_error(e: DataFusionError) -> Error {
    match e.find_root() {
        DataFusionError::ResourcesExhausted(_) => Error::Validation(format!(
            "SQL needs more than {} MiB of working memory; narrow the time range or aggregate further",
            SQL_MEMORY_BYTES >> 20
        )),
        DataFusionError::External(b) => match b.downcast_ref::<Error>() {
            Some(Error::Validation(m)) => Error::Validation(m.clone()),
            Some(Error::SourceChanged(m)) => Error::SourceChanged(m.clone()),
            _ => Error::Query(e.to_string()),
        },
        _ => Error::Query(e.to_string()),
    }
}

impl QueryExecutor {
    fn sql_sources(&self) -> SqlSources {
        SqlSources {
            index: Arc::clone(&self.index),
            log_index: Arc::clone(&self.log_index),
            trace_index: Arc::clone(&self.trace_index),
            buffer: self.buffer.clone(),
        }
    }

    /// Runs one read-only SQL statement over the three views for `[start_ns, end_ns)`.
    ///
    /// Views load on scan and build only the columns the plan projects. Limits
    /// fail the request rather than truncate it, and at most
    /// [`SQL_CONCURRENCY`] requests run at once.
    pub async fn execute_sql(&self, query: &str, start_ns: i64, end_ns: i64) -> Result<SqlResult> {
        self.mark_without_writers("SQL");
        let row_limit = self
            .max_pipeline_rows
            .min(self.max_raw_samples)
            .min(MAX_SOURCE_ROWS);
        self.execute_sql_with_limits(
            query,
            start_ns,
            end_ns,
            row_limit,
            Scanner::scan_block_limit(),
        )
        .await
    }

    /// [`Self::execute_sql`] with explicit row and block limits.
    pub(crate) async fn execute_sql_with_limits(
        &self,
        query: &str,
        start_ns: i64,
        end_ns: i64,
        row_limit: usize,
        block_limit: usize,
    ) -> Result<SqlResult> {
        let _permit = self.sql_slots.try_acquire().map_err(|_| {
            Error::Overloaded("too many concurrent SQL queries; retry shortly".into())
        })?;
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(SQL_MEMORY_BYTES, 1.0)
            .with_disk_manager_builder(
                DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
            )
            .build_arc()
            .map_err(df_error)?;
        let ctx = SessionContext::new_with_config_rt(
            SessionConfig::new()
                .with_target_partitions(1)
                .with_information_schema(false),
            runtime,
        );
        // One budget for the request, shared by whichever views DataFusion scans.
        let budget = Arc::new(tokio::sync::Mutex::new(Budget {
            rows: 0,
            row_limit,
            blocks: 0,
            block_limit,
            bytes: 0,
        }));
        for (name, schema, kind) in [
            ("metrics", metrics_schema(), View::Metrics),
            ("logs", logs_schema(), View::Logs),
            ("traces", traces_schema(), View::Traces),
        ] {
            let provider = SignalTable {
                sources: self.sql_sources(),
                budget: Arc::clone(&budget),
                schema,
                view: kind,
                start_ns,
                end_ns,
            };
            ctx.register_table(name, Arc::new(provider))
                .map_err(|e| Error::Query(e.to_string()))?;
        }

        // Read-only: DDL, DML, statements and COPY are refused before planning.
        let options = SQLOptions::new()
            .with_allow_ddl(false)
            .with_allow_dml(false)
            .with_allow_statements(false);
        let df = ctx
            .sql_with_options(query, options)
            .await
            .map_err(|e| Error::Validation(e.to_string()))?;
        let schema = df.schema().inner().clone();
        if schema.fields().len() > MAX_RESULT_COLUMNS {
            return Err(Error::Validation(format!(
                "result has more than {MAX_RESULT_COLUMNS} columns; select fewer"
            )));
        }
        let columns: Vec<SqlColumn> = schema
            .fields()
            .iter()
            .map(|f| SqlColumn {
                name: f.name().clone(),
                kind: sql_type(f.data_type()),
            })
            .collect();

        // One extra row proves truncation without collecting the whole result.
        let mut stream = df
            .limit(0, Some(MAX_RESULT_ROWS + 1))
            .map_err(df_error)?
            .execute_stream()
            .await
            .map_err(df_error)?;
        let mut rows: Vec<Vec<serde_json::Value>> = Vec::new();
        let mut truncated = false;
        while let Some(batch) = stream.next().await {
            let batch = batch.map_err(df_error)?;
            for r in 0..batch.num_rows() {
                if rows.len() == MAX_RESULT_ROWS {
                    truncated = true;
                    break;
                }
                let row = (0..batch.num_columns())
                    .map(|c| cell_json(batch.column(c).as_ref(), r))
                    .collect();
                rows.push(row);
            }
            if truncated {
                break;
            }
        }
        Ok(SqlResult {
            columns,
            rows,
            truncated,
        })
    }
}

impl SqlSources {
    /// Metric points for `[start_ns, end_ns)`, buffer and disk merged.
    ///
    /// The buffer is read before the block index: a flush between the two reads
    /// duplicates rows (removed below), never drops them. `pushed` narrows the
    /// block read; DataFusion still applies the full predicate.
    async fn sql_metric_rows(
        &self,
        start_ns: i64,
        end_ns: i64,
        pushed: &Pushdown,
        budget: &mut Budget,
    ) -> Result<Vec<(String, DataPoint)>> {
        let last = end_ns - 1;
        let only = pushed.metric_name();
        let mut names: BTreeSet<String> = BTreeSet::new();
        let mut live: Vec<(String, DataPoint)> = Vec::new();
        for name in self
            .buffer
            .metric_names()
            .await
            .into_iter()
            .filter(|n| only.is_none_or(|o| n == o))
        {
            let points = self
                .buffer
                .scan_metrics_bounded(&name, start_ns, last, budget.remaining())
                .await
                .ok_or_else(|| budget.exceeded())?;
            budget.charge(points.len())?;
            names.insert(name.clone());
            live.extend(points.into_iter().map(|p| (name.clone(), p)));
        }

        let blocks = {
            let idx = self.index.read().await;
            let blocks = idx.query(start_ns, last, only);
            for b in &blocks {
                if b.metric_names.is_empty() {
                    // Names unknown for this block: a per-name scan could not
                    // tell whether it holds the metric, so refuse, do not guess.
                    return Err(Error::SourceChanged(
                        "SQL cannot read a block with unknown metric names; retry after compaction"
                            .into(),
                    ));
                }
                names.extend(b.metric_names.iter().cloned());
            }
            blocks
        };
        if let Some(o) = only {
            names.retain(|n| n == o);
        }

        // A block holding several names is one block read, however many names it serves.
        let touched = blocks
            .iter()
            .filter(|b| b.metric_names.iter().any(|n| names.contains(n)))
            .count();
        budget.charge_blocks(touched)?;
        let row_budget = Arc::new(RowBudget::new(budget.remaining() as u64));
        let mut disk: Vec<(String, DataPoint)> = Vec::new();
        for name in &names {
            let blocks_for: Vec<_> = blocks
                .iter()
                .filter(|b| b.metric_names.contains(name))
                .cloned()
                .collect();
            if blocks_for.is_empty() {
                continue;
            }
            let scan = Scanner::scan_filtered_budgeted(
                blocks_for,
                name.clone(),
                start_ns,
                last,
                pushed.series(),
                Some(row_budget.clone()),
            )
            .await?;
            if scan.truncated_blocks > 0 {
                return Err(Error::SourceChanged(
                    "SQL metric scan dropped blocks; narrow the time range".into(),
                ));
            }
            budget.charge(scan.points.len())?;
            disk.extend(scan.points.into_iter().map(|p| (name.clone(), p)));
        }

        // A live point with the same metric, labels and timestamp as a disk point
        // is the same row still in the buffer; it is kept once, from disk.
        let seen: HashSet<(String, LabelSet, i64)> = disk
            .iter()
            .map(|(n, p)| (n.clone(), p.labels.clone(), p.timestamp_ns))
            .collect();
        for (name, p) in live {
            if !seen.contains(&(name.clone(), p.labels.clone(), p.timestamp_ns)) {
                disk.push((name, p));
            }
        }
        Ok(disk)
    }

    /// Log records for `[start_ns, end_ns)`. Disk and buffer copies of the same
    /// record are merged as a multiset: each identity appears as many times as
    /// its larger source holds it, so duplicate records in one source survive.
    async fn sql_log_rows(
        &self,
        start_ns: i64,
        end_ns: i64,
        pushed: LogColumnPrefilter,
        budget: &mut Budget,
    ) -> Result<Vec<LogRecord>> {
        let last = end_ns - 1;
        // As for metrics: one guard over the buffer read and the block list.
        let idx = self.log_index.read().await;
        let live = self
            .buffer
            .scan_logs_bounded(start_ns, last, budget.remaining(), |_| true)
            .await
            .ok_or_else(|| budget.exceeded())?;
        budget.charge(live.len())?;

        let blocks = idx.query(start_ns, last, None);
        drop(idx);
        budget.charge_blocks(blocks.len())?;
        let remaining = budget.remaining();
        // One row past the allowance: enough to prove the budget is exceeded
        // without holding more matches than that in memory.
        // Blocks are narrowed by the pushed conditions, the buffer is not:
        // DataFusion filters both, and the merge keeps one copy of each row.
        let (disk, stats) = Scanner::scan_logs_counted_prefiltered(
            blocks,
            LogScan {
                start_ns,
                end_ns: last,
                limit: remaining.saturating_add(1),
                signal: LogParts {
                    keep_newest: false,
                    filter: None,
                    prefilter: Some(pushed),
                    project: None,
                },
            },
        )
        .await?;
        if stats.truncated_blocks > 0 {
            return Err(Error::SourceChanged(
                "SQL log scan dropped blocks; narrow the time range".into(),
            ));
        }
        if stats.total_matched > remaining {
            return Err(budget.exceeded());
        }
        if stats.total_matched != disk.len() {
            return Err(Error::SourceChanged(
                "SQL log scan returned fewer rows than matched; retry the query".into(),
            ));
        }
        budget.charge(disk.len())?;
        Ok(merge_log_multiset(disk, live))
    }

    /// Spans whose **start** lies in `[start_ns, end_ns)`, buffer and disk merged
    /// by `(trace_id, span_id)`.
    async fn sql_span_rows(
        &self,
        start_ns: i64,
        end_ns: i64,
        trace_ids: Option<Vec<[u8; 16]>>,
        requested: SpanColumns,
        budget: &mut Budget,
    ) -> Result<Vec<Span>> {
        let last = end_ns - 1;
        let live = self
            .buffer
            .scan_spans_started_bounded(start_ns, last, budget.remaining())
            .await
            .ok_or_else(|| budget.exceeded())?;
        budget.charge(live.len())?;

        let blocks = {
            let idx = self.trace_index.read().await;
            idx.query(start_ns, last, None)
        };
        budget.charge_blocks(blocks.len())?;
        let remaining = budget.remaining();
        let in_range = move |s: &Span| s.start_time_ns >= start_ns && s.start_time_ns < end_ns;
        let search = Scanner::search_traces_in(
            blocks,
            SpanScan {
                start_ns,
                end_ns: last,
                limit: remaining.saturating_add(1),
                signal: SpanParts {
                    trace_ids,
                    examine_cap: 1_000_000, // Every candidate is already inside the window.
                    residual: None,
                    requested: Some(requested),
                    keep: Arc::new(in_range),
                },
            },
        )
        .await?;
        if !search.complete {
            return Err(Error::SourceChanged(
                "SQL trace scan stopped early; narrow the time range".into(),
            ));
        }
        if search.spans.len() > remaining {
            return Err(budget.exceeded());
        }
        budget.charge(search.spans.len())?;
        let mut seen: HashSet<([u8; 16], [u8; 8])> = search
            .spans
            .iter()
            .map(|s| (s.trace_id, s.span_id))
            .collect();
        let mut spans = search.spans;
        for s in live {
            if seen.insert((s.trace_id, s.span_id)) {
                spans.push(s);
            }
        }
        Ok(spans)
    }
}

/// The read-side handles the view loaders need. Each is `Arc`-shared, so a
/// provider holds a cheap clone instead of the executor itself.
#[derive(Clone)]
struct SqlSources {
    index: Arc<tokio::sync::RwLock<parqtel_core::BlockIndex>>,
    log_index: Arc<tokio::sync::RwLock<parqtel_core::BlockIndex>>,
    trace_index: Arc<tokio::sync::RwLock<parqtel_core::BlockIndex>>,
    buffer: parqtel_core::MemoryBuffer,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum View {
    Metrics,
    Logs,
    Traces,
}

/// A view that reads its rows only when DataFusion scans it.
struct SignalTable {
    sources: SqlSources,
    budget: Arc<tokio::sync::Mutex<Budget>>,
    schema: SchemaRef,
    view: View,
    start_ns: i64,
    end_ns: i64,
}

/// `column = 'literal'` on one of the named columns, as a `(column, value)` pair.
fn string_equality<'a>(expr: &'a Expr, column: &str) -> Option<&'a str> {
    let Expr::BinaryExpr(b) = expr else {
        return None;
    };
    if b.op != Operator::Eq {
        return None;
    }
    let (col, lit) = match (b.left.as_ref(), b.right.as_ref()) {
        (Expr::Column(c), Expr::Literal(v, _)) | (Expr::Literal(v, _), Expr::Column(c)) => (c, v),
        _ => return None,
    };
    if col.name != column {
        return None;
    }
    match lit {
        ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) => Some(s.as_str()),
        _ => None,
    }
}

/// What rows of `view` passing `expr` are sure to satisfy. DataFusion still
/// applies the whole expression.
fn sql_pushdown(view: View, expr: &Expr) -> Pushdown {
    if let Expr::BinaryExpr(b) = expr {
        let both = || vec![sql_pushdown(view, &b.left), sql_pushdown(view, &b.right)];
        match b.op {
            Operator::And => return Pushdown::And(both()),
            Operator::Or => return Pushdown::Or(both()),
            _ => {}
        }
    }
    let service = || {
        string_equality(expr, "service_name").map(|value| Pushdown::Service {
            value: value.to_string(),
            indexed: false,
        })
    };
    let pushed = match view {
        View::Metrics => string_equality(expr, "metric_name")
            .map(|name| Pushdown::MetricName(name.to_string()))
            .or_else(service),
        View::Logs => service()
            .or_else(|| min_severity(expr).map(Pushdown::MinSeverity))
            .or_else(|| body_literal(expr).map(|t| Pushdown::BodyContains(fold_case(t)))),
        View::Traces => trace_id_equality(expr).map(Pushdown::TraceId),
    };
    pushed.unwrap_or(Pushdown::Opaque)
}

/// The tree for a scan's filters, all of which a row must pass.
fn sql_filters(view: View, filters: &[Expr]) -> Pushdown {
    Pushdown::And(filters.iter().map(|f| sql_pushdown(view, f)).collect())
}

/// `severity_number` compared with a literal it must be at least.
fn min_severity(expr: &Expr) -> Option<i32> {
    let Expr::BinaryExpr(b) = expr else {
        return None;
    };
    let (Expr::Column(c), Expr::Literal(v, _)) = (b.left.as_ref(), b.right.as_ref()) else {
        return None;
    };
    let value = match v {
        ScalarValue::Int32(Some(v)) => *v,
        ScalarValue::Int64(Some(v)) => i32::try_from(*v).ok()?,
        _ => return None,
    };
    match b.op {
        Operator::Eq | Operator::GtEq if c.name == "severity_number" => Some(value),
        Operator::Gt if c.name == "severity_number" => value.checked_add(1),
        _ => None,
    }
}

/// The longest run of plain text a `body LIKE` pattern requires.
fn body_literal(expr: &Expr) -> Option<&str> {
    let Expr::Like(like) = expr else {
        return None;
    };
    let (Expr::Column(c), Expr::Literal(v, _)) = (like.expr.as_ref(), like.pattern.as_ref()) else {
        return None;
    };
    let pattern = match v {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::LargeUtf8(Some(s))
        | ScalarValue::Utf8View(Some(s)) => s,
        _ => return None,
    };
    // A backslash escapes the next character: push nothing rather than parse it.
    // `ILIKE` folds more than the scan does (the Kelvin sign matches `k`).
    if like.negated
        || like.case_insensitive
        || like.escape_char.is_some()
        || c.name != "body"
        || pattern.contains('\\')
    {
        return None;
    }
    pattern
        .split(['%', '_'])
        .max_by_key(|run| run.len())
        .filter(|run| !run.is_empty())
}

/// `trace_id = '<32 hex digits>'`.
fn trace_id_equality(expr: &Expr) -> Option<[u8; 16]> {
    let mut id = [0u8; 16];
    hex::decode_to_slice(string_equality(expr, "trace_id")?, &mut id).ok()?;
    Some(id)
}

impl std::fmt::Debug for SignalTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SignalTable")
            .field("view", &self.view)
            .field("start_ns", &self.start_ns)
            .field("end_ns", &self.end_ns)
            .finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl TableProvider for SignalTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    /// Some conditions narrow the source read. DataFusion still applies every
    /// predicate, so the hint is `Inexact`.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DfResult<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|f| {
                let pushed = sql_pushdown(self.view, f);
                let narrows = match self.view {
                    View::Metrics => {
                        pushed.metric_name().is_some() || pushed.series().service.is_some()
                    }
                    View::Logs => !pushed.log_columns().is_empty(),
                    View::Traces => pushed.trace_ids().is_some(),
                };
                if narrows {
                    TableProviderFilterPushDown::Inexact
                } else {
                    TableProviderFilterPushDown::Unsupported
                }
            })
            .collect())
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let width = self.schema.fields().len();
        let wanted: Vec<usize> = projection.map_or_else(|| (0..width).collect(), <[usize]>::to_vec);
        // Build only the columns the plan reads. `COUNT(*)` reads none, so one
        // column stands in to carry the row count.
        let mut build = wanted.clone();
        build.sort_unstable();
        build.dedup();
        if build.is_empty() {
            build.push(0);
        }
        let batch = self
            .load(filters, &build)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let inner = wanted
            .iter()
            .map(|c| {
                build.binary_search(c).map_err(|_| {
                    DataFusionError::Internal(format!("projected column {c} was not built"))
                })
            })
            .collect::<DfResult<Vec<usize>>>()?;
        let table = MemTable::try_new(batch.schema(), vec![vec![batch]])?;
        table.scan(state, Some(&inner), filters, limit).await
    }
}

impl SignalTable {
    /// Reads the `cols` (sorted, schema order) of this view's rows for the range,
    /// narrowed by any pushed equality.
    async fn load(&self, filters: &[Expr], cols: &[usize]) -> Result<RecordBatch> {
        let pushed = sql_filters(self.view, filters);
        let mut budget = self.budget.lock().await;
        let batch = match self.view {
            View::Metrics => {
                let rows = self
                    .sources
                    .sql_metric_rows(self.start_ns, self.end_ns, &pushed, &mut budget)
                    .await?;
                project_batch(&self.schema, cols, rows.len(), |c| metric_column(&rows, c))?
            }
            View::Logs => {
                let rows = self
                    .sources
                    .sql_log_rows(
                        self.start_ns,
                        self.end_ns,
                        Pushdown::And(vec![Pushdown::Opaque, pushed]).log_columns(),
                        &mut budget,
                    )
                    .await?;
                project_batch(&self.schema, cols, rows.len(), |c| log_column(&rows, c))?
            }
            View::Traces => {
                // `service_name` and `attributes` come from the attributes;
                // every other column of the view is a core one.
                let requested = if cols.iter().any(|c| matches!(c, 7 | 9)) {
                    SpanColumns::Attributes
                } else {
                    SpanColumns::Core
                };
                let rows = self
                    .sources
                    .sql_span_rows(
                        self.start_ns,
                        self.end_ns,
                        pushed.trace_ids(),
                        requested,
                        &mut budget,
                    )
                    .await?;
                project_batch(&self.schema, cols, rows.len(), |c| trace_column(&rows, c))?
            }
        };
        budget.charge_bytes(batch.get_array_memory_size())?;
        Ok(batch)
    }
}

/// Merges disk and live log copies as a multiset keyed by the full record
/// identity: an identity keeps max(disk count, live count) copies.
fn merge_log_multiset(disk: Vec<LogRecord>, live: Vec<LogRecord>) -> Vec<LogRecord> {
    let mut count: std::collections::HashMap<LogKey, usize> = std::collections::HashMap::new();
    let mut disk_count: std::collections::HashMap<LogKey, usize> = std::collections::HashMap::new();
    for l in &disk {
        *disk_count.entry(LogKey::of(l)).or_default() += 1;
    }
    let mut live_count: std::collections::HashMap<LogKey, usize> = std::collections::HashMap::new();
    for l in &live {
        *live_count.entry(LogKey::of(l)).or_default() += 1;
    }
    for (k, d) in disk_count.iter() {
        let l = live_count.get(k).copied().unwrap_or(0);
        count.insert(k.clone(), (*d).max(l));
    }
    for (k, l) in live_count.iter() {
        count.entry(k.clone()).or_insert(*l);
    }
    // Emit disk rows first, then live rows beyond the disk count for each key.
    let mut out = Vec::new();
    let mut emitted: std::collections::HashMap<LogKey, usize> = std::collections::HashMap::new();
    for l in disk {
        let k = LogKey::of(&l);
        let e = emitted.entry(k.clone()).or_default();
        if *e < count[&k] {
            out.push(l);
            *e += 1;
        }
    }
    for l in live {
        let k = LogKey::of(&l);
        let e = emitted.entry(k.clone()).or_default();
        if *e < count[&k] {
            out.push(l);
            *e += 1;
        }
    }
    out
}

/// Identity of a log record for overlap detection.
#[derive(Clone, PartialEq, Eq, Hash)]
struct LogKey {
    ts: i64,
    observed: i64,
    sev: i32,
    sev_text: String,
    body: String,
    attrs: String,
    res: String,
    trace: [u8; 16],
    span: [u8; 8],
    flags: u32,
    scope: String,
    scope_version: String,
}

impl LogKey {
    fn of(l: &LogRecord) -> Self {
        Self {
            ts: l.timestamp_ns,
            observed: l.observed_timestamp_ns,
            sev: l.severity_number,
            sev_text: l.severity_text.clone(),
            body: l.body.clone(),
            attrs: l.attributes.json_str().to_string(),
            res: l.resource_attributes.json_str().to_string(),
            trace: l.trace_id,
            span: l.span_id,
            flags: l.flags,
            scope: l.scope_name.clone(),
            scope_version: l.scope_version.clone(),
        }
    }
}

/// Coarse client type for an Arrow type.
fn sql_type(dt: &DataType) -> &'static str {
    match dt {
        DataType::Timestamp(..) => "timestamp",
        DataType::Float16 | DataType::Float32 | DataType::Float64 => "number",
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => "integer",
        DataType::Decimal128(..) | DataType::Decimal256(..) => "decimal",
        DataType::Boolean => "boolean",
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "text",
        _ => "other",
    }
}

fn int_json(v: i64) -> serde_json::Value {
    // JSON numbers are exact only to 2^53; larger magnitudes travel as strings.
    if v.unsigned_abs() <= (1u64 << 53) {
        serde_json::Value::from(v)
    } else {
        serde_json::Value::String(v.to_string())
    }
}

/// JSON value of one Arrow cell. Nulls and nonfinite floats are JSON null;
/// integers beyond the JSON-safe range are exact strings.
fn cell_json(arr: &dyn datafusion::arrow::array::Array, row: usize) -> serde_json::Value {
    use datafusion::arrow::array::cast::AsArray;
    use datafusion::arrow::datatypes::{Float64Type, Int64Type};
    if arr.is_null(row) {
        return serde_json::Value::Null;
    }
    match arr.data_type() {
        DataType::Float64 => {
            let v = arr.as_primitive::<Float64Type>().value(row);
            serde_json::Number::from_f64(v)
                .map(serde_json::Value::Number)
                .unwrap_or(serde_json::Value::Null)
        }
        DataType::Int64 => int_json(arr.as_primitive::<Int64Type>().value(row)),
        DataType::UInt64 => {
            let v = arr
                .as_primitive::<datafusion::arrow::datatypes::UInt64Type>()
                .value(row);
            match i64::try_from(v) {
                Ok(v) => int_json(v),
                Err(_) => serde_json::Value::String(v.to_string()),
            }
        }
        DataType::Int32 => serde_json::Value::from(
            arr.as_primitive::<datafusion::arrow::datatypes::Int32Type>()
                .value(row),
        ),
        DataType::UInt32 => serde_json::Value::from(
            arr.as_primitive::<datafusion::arrow::datatypes::UInt32Type>()
                .value(row),
        ),
        DataType::Boolean => serde_json::Value::Bool(arr.as_boolean().value(row)),
        DataType::Utf8 => serde_json::Value::String(arr.as_string::<i32>().value(row).to_string()),
        _ => {
            let s = datafusion::arrow::util::display::array_value_to_string(arr, row)
                .unwrap_or_default();
            serde_json::Value::String(s)
        }
    }
}
