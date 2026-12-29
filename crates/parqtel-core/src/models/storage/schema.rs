use arrow_schema::{DataType, Field, Schema, TimeUnit};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::PathBuf;

/// Metadata about a written Parquet block.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct BlockMetadata {
    pub path: PathBuf,
    pub start_timestamp_ns: i64,
    pub end_timestamp_ns: i64,
    pub row_count: usize,
    pub size_bytes: u64,
    pub metric_names: HashSet<String>,
    #[serde(default)]
    pub label_names: HashSet<String>,
    /// Per-field distinct values collected at flush time (label-value
    /// index). Capped per field at flush to bound memory; merged on read.
    #[serde(default)]
    pub label_values: BTreeMap<String, BTreeSet<String>>,
    #[serde(default)]
    pub signal_type: SignalType,
    /// The span of the write-ahead log this block makes durable, as
    /// `(from, to]` WAL positions: every record in it is in this block or in an
    /// earlier one. Also stored in the Parquet footer, so a block found on disk
    /// without an index entry still says what it covers. `None` for blocks that
    /// were not cut from a WAL range (compaction output, inline closes).
    #[serde(default)]
    pub wal_range: Option<(u64, u64)>,
    /// The `service.name` values with rows in this block. `None` means unknown,
    /// which is what a block indexed before this field existed, a block adopted
    /// from a footer with no series table, and a block whose service set hit the
    /// per-field cap all carry; it is never read as "no services". `Some` and empty means the block
    /// holds no rows of its own to attribute (a rollup summarises other blocks).
    /// Tracked for metric blocks only. Unlike `label_values`, the index keeps it
    /// per block: it is one short set, and dataset statistics need to know which
    /// block each service is in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub services: Option<BTreeSet<String>>,
    /// Rows of a log block per `service.name` and severity, so a count over
    /// those need not open it. `None` means unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_counts: Option<Vec<LogCount>>,
    /// CRC32 of the block's bytes, taken as it was written; `None` for a block
    /// adopted from disk or written before the field. Index files beside the
    /// block are bound to it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_crc: Option<u32>,
}

/// How many rows of a log block share a service and severity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogCount {
    pub service: Option<String>,
    pub severity: i32,
    pub rows: u64,
}

/// Distinct (service, severity) pairs above which a block records no counts.
// shortcut: kept in the JSON block index, which is rewritten whole; move them to
// a per-block sidecar if that file's size starts to show in flush latency.
const MAX_LOG_COUNTS: usize = 256;

impl BlockMetadata {
    /// What index files beside this block are bound to.
    pub fn source(&self) -> crate::storage::block_filter::Source {
        crate::storage::block_filter::Source {
            size: self.size_bytes,
            crc: self.source_crc,
        }
    }

    /// The [`Self::log_counts`] of a block holding `logs`.
    pub fn count_logs(logs: &[crate::models::logs::LogRecord]) -> Option<Vec<LogCount>> {
        let mut counts = std::collections::BTreeMap::new();
        for log in logs {
            let service = log.resource_attributes.get("service.name");
            *counts.entry((service, log.severity_number)).or_insert(0u64) += 1;
            if counts.len() > MAX_LOG_COUNTS {
                return None;
            }
        }
        Some(
            counts
                .into_iter()
                .map(|((service, severity), rows)| LogCount {
                    service: service.map(str::to_string),
                    severity,
                    rows,
                })
                .collect(),
        )
    }
}

/// Per-field cap on distinct label values recorded for one block. A block whose
/// `service.name` set reaches it may have lost services, so its membership is
/// reported as unknown.
pub const MAX_BLOCK_LABEL_VALUES: usize = 10_000;

impl BlockMetadata {
    /// Service membership from a flush-time label-value map: unknown when the
    /// `service.name` set reached the cap, otherwise the set (empty when the block
    /// has no `service.name` at all).
    pub fn services_from_label_values(
        label_values: &BTreeMap<String, BTreeSet<String>>,
    ) -> Option<BTreeSet<String>> {
        match label_values.get("service.name") {
            Some(values) if values.len() >= MAX_BLOCK_LABEL_VALUES => None,
            Some(values) => Some(values.clone()),
            None => Some(BTreeSet::new()),
        }
    }

    /// Membership of a block merged from `sources`: the union, or unknown when any
    /// source is unknown.
    pub fn union_services(sources: &[BlockMetadata]) -> Option<BTreeSet<String>> {
        let mut out = BTreeSet::new();
        for source in sources {
            out.extend(source.services.as_ref()?.iter().cloned());
        }
        Some(out)
    }
}

/// Supported signal types in parqtel.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
pub enum SignalType {
    #[default]
    Metrics,
    Logs,
    Traces,
}

impl SignalType {
    /// Every signal, in the canonical order used by telemetry arrays.
    ///
    /// `index()` is the position in this array, so
    /// `SIGNAL_COUNT == SignalType::ALL.len()` keeps per-signal counter
    /// arrays in step with the enum.
    pub const ALL: [SignalType; 3] = [SignalType::Metrics, SignalType::Logs, SignalType::Traces];

    /// Stable lowercase name, used as a telemetry label value.
    pub const fn as_str(self) -> &'static str {
        match self {
            SignalType::Metrics => "metrics",
            SignalType::Logs => "logs",
            SignalType::Traces => "traces",
        }
    }

    /// Dense index into a per-signal array.
    ///
    /// Const-evaluable, so it can size arrays at compile time.
    pub const fn index(self) -> usize {
        match self {
            SignalType::Metrics => 0,
            SignalType::Logs => 1,
            SignalType::Traces => 2,
        }
    }
}

/// Returns the Arrow [Schema] for metric chunks and legacy metric blocks.
pub fn metrics_schema() -> Schema {
    metrics_schema_with_labels(true)
}

/// Schema persisted by new indexed metric blocks.
pub(crate) fn metrics_block_schema() -> Schema {
    metrics_schema_with_labels(false)
}

fn metrics_schema_with_labels(include_labels: bool) -> Schema {
    let mut fields = vec![
        Field::new(
            "timestamp_ns",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        ),
        Field::new(
            "metric_name",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            false,
        ),
        Field::new("metric_kind", DataType::Utf8, false),
        Field::new(
            "service_name",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
        Field::new(
            "service_version",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
        Field::new(
            "k8s_namespace",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
        Field::new(
            "k8s_pod_name",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
        Field::new(
            "k8s_pod_uid",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
        Field::new(
            "k8s_container_name",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
        Field::new(
            "k8s_node_name",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
        Field::new(
            "resource_attributes",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            false,
        ),
    ];
    if include_labels {
        fields.push(Field::new("labels", DataType::Utf8, false));
    }
    fields.extend([
        Field::new("value_float", DataType::Float64, true),
        Field::new("value_int", DataType::Int64, true),
        Field::new("value_complex", DataType::Utf8, true),
    ]);
    Schema::new(fields)
}

/// Returns the canonical Arrow [Schema] for log storage.
pub fn logs_schema() -> Schema {
    Schema::new(vec![
        Field::new(
            "timestamp_ns",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        ),
        Field::new(
            "observed_timestamp_ns",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        ),
        Field::new("severity_number", DataType::Int32, false),
        Field::new(
            "severity_text",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
        Field::new("body", DataType::Utf8, false),
        Field::new(
            "service_name",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
        Field::new(
            "service_version",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
        Field::new(
            "k8s_namespace",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
        Field::new(
            "k8s_pod_name",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
        Field::new(
            "k8s_pod_uid",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
        Field::new(
            "k8s_container_name",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
        Field::new(
            "k8s_node_name",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
        Field::new("trace_id", DataType::FixedSizeBinary(16), true),
        Field::new("span_id", DataType::FixedSizeBinary(8), true),
        Field::new("flags", DataType::UInt32, true),
        Field::new("scope_name", DataType::Utf8, true),
        Field::new("scope_version", DataType::Utf8, true),
        Field::new("attributes", DataType::Utf8, false),
        Field::new("resource_attributes", DataType::Utf8, false),
    ])
}

/// Returns the canonical Arrow [Schema] for trace storage.
pub fn traces_schema() -> Schema {
    Schema::new(vec![
        Field::new(
            "timestamp_ns",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        ),
        Field::new("span_id", DataType::FixedSizeBinary(8), false),
        Field::new(
            "span_name",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            false,
        ),
        Field::new("span_kind", DataType::Utf8, false),
        Field::new(
            "start_time_ns",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        ),
        Field::new(
            "end_time_ns",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        ),
        Field::new("duration_ns", DataType::Int64, false),
        Field::new("status_code", DataType::Utf8, false),
        Field::new("status_message", DataType::Utf8, true),
        Field::new(
            "service_name",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
        Field::new(
            "service_version",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
        Field::new(
            "k8s_namespace",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
        Field::new(
            "k8s_pod_name",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
        Field::new(
            "k8s_pod_uid",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
        Field::new(
            "k8s_container_name",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
        Field::new(
            "k8s_node_name",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
        Field::new("trace_id", DataType::FixedSizeBinary(16), false),
        Field::new("parent_span_id", DataType::FixedSizeBinary(8), true),
        Field::new("flags", DataType::UInt32, true),
        Field::new("trace_state", DataType::Utf8, true),
        Field::new("attributes", DataType::Utf8, false),
        Field::new("resource_attributes", DataType::Utf8, false),
        Field::new("events", DataType::Utf8, false),
        Field::new("links", DataType::Utf8, false),
    ])
}
