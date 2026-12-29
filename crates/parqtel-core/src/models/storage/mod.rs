pub(crate) mod correlation;
mod reader;
mod schema;
mod writer;

pub use schema::{
    logs_schema, metrics_schema, traces_schema, BlockMetadata, LogCount, SignalType,
    MAX_BLOCK_LABEL_VALUES,
};
pub use writer::{logs_to_block, metric_runs_to_block, metric_runs_to_chunk, MetricRun};

use crate::error::Result;
use crate::models::labels::LabelSet;
use crate::models::logs::LogRecord;
use crate::models::metrics::{DataPoint, Metric, MetricKind};
use crate::models::traces::Span;
use arrow::record_batch::RecordBatch;
use arrow_schema::Schema;

/// Facade that delegates to schema/writer/reader submodules.
pub struct StorageModel;

impl StorageModel {
    pub fn metrics_schema() -> Schema {
        schema::metrics_schema()
    }
    pub fn logs_schema() -> Schema {
        schema::logs_schema()
    }
    pub fn traces_schema() -> Schema {
        schema::traces_schema()
    }
    pub fn schema() -> Schema {
        schema::metrics_schema()
    }

    pub fn metrics_to_chunk(metrics: &[Metric]) -> Result<RecordBatch> {
        writer::metrics_to_chunk(metrics)
    }
    pub fn metric_runs_to_chunk(runs: &[MetricRun<'_>]) -> Result<RecordBatch> {
        writer::metric_runs_to_chunk(runs)
    }
    pub fn metric_runs_to_block(
        runs: &[MetricRun<'_>],
    ) -> Result<(RecordBatch, crate::storage::SeriesTable)> {
        writer::metric_runs_to_block(runs)
    }
    pub fn logs_to_block(
        logs: &[LogRecord],
    ) -> Result<(RecordBatch, crate::storage::LogIndexTable)> {
        writer::logs_to_block(logs)
    }
    pub fn logs_to_chunk(logs: &[LogRecord]) -> Result<RecordBatch> {
        writer::logs_to_chunk(logs)
    }
    pub fn traces_to_chunk(spans: &[Span]) -> Result<RecordBatch> {
        writer::traces_to_chunk(spans)
    }

    pub fn row_to_point(
        batch: &RecordBatch,
        row: usize,
    ) -> Result<(String, MetricKind, LabelSet, DataPoint)> {
        reader::row_to_point(batch, row)
    }
    pub(crate) fn row_to_point_with_labels(
        batch: &RecordBatch,
        row: usize,
        labels: LabelSet,
    ) -> Result<(String, MetricKind, LabelSet, DataPoint)> {
        reader::row_to_point_with_labels(batch, row, Some(labels))
    }
    pub(crate) fn metric_group_from_row(
        batch: &RecordBatch,
        row: usize,
    ) -> Result<(MetricKind, LabelSet)> {
        reader::metric_group_from_row(batch, row)
    }
    pub fn row_to_log<'a>(
        batch: &'a RecordBatch,
        row: usize,
        attr_cache: &mut std::collections::HashMap<&'a str, crate::LabelSet>,
        res_cache: &mut std::collections::HashMap<&'a str, crate::LabelSet>,
    ) -> Result<LogRecord> {
        reader::row_to_log(batch, row, attr_cache, res_cache)
    }
    /// See [`reader::row_to_log_partial`].
    pub fn row_to_log_partial(
        batch: &RecordBatch,
        row: usize,
        cache: &mut std::collections::HashMap<String, LabelSet>,
    ) -> Result<LogRecord> {
        reader::row_to_log_partial(batch, row, cache)
    }
    /// See [`reader::row_to_span_partial`].
    pub fn row_to_span_partial(batch: &RecordBatch, row: usize) -> Result<Span> {
        reader::row_to_span_partial(batch, row)
    }

    pub fn row_to_span(batch: &RecordBatch, row: usize) -> Result<Span> {
        reader::row_to_span(batch, row)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::*;
    use crate::models::metrics::{MetricKind, MetricValue};
    use crate::models::traces::SpanStatus;

    #[test]
    fn test_metrics_schema_definition() {
        assert_eq!(StorageModel::metrics_schema().fields.len(), 15);
        assert!(StorageModel::metrics_schema().index_of("labels").is_ok());
    }

    #[test]
    fn test_logs_schema_definition() {
        assert_eq!(StorageModel::logs_schema().fields.len(), 19);
    }

    #[test]
    fn test_traces_schema_definition() {
        assert_eq!(StorageModel::traces_schema().fields.len(), 24);
    }

    #[test]
    fn test_metrics_roundtrip() {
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
        let batch = StorageModel::metrics_to_chunk(&[metric]).unwrap();
        let (name, kind, res, dp) = StorageModel::row_to_point(&batch, 0).unwrap();
        assert_eq!(name, "test_metric");
        assert_eq!(kind, MetricKind::Gauge);
        assert_eq!(res.get("service.name"), Some("test-svc"));
        assert_eq!(dp.timestamp_ns, 100);
    }

    #[test]
    fn test_traces_to_chunk() {
        let span = Span::new(
            [1; 16],
            [1; 8],
            "".into(),
            "test-span".into(),
            2,
            1000,
            2000,
            LabelSet::default(),
            vec![],
            vec![],
            SpanStatus {
                code: 1,
                message: "OK".into(),
            },
            [0; 8],
            0,
        );
        let batch = StorageModel::traces_to_chunk(&[span]).unwrap();
        assert_eq!(batch.num_rows(), 1);
    }

    #[test]
    fn test_traces_roundtrip() {
        let span = Span::new(
            [1; 16],
            [2; 8],
            "state".into(),
            "my-span".into(),
            2,
            1000,
            2000,
            LabelSet::try_from_iter(vec![("key", "val")]).unwrap_or_default(),
            vec![],
            vec![],
            SpanStatus {
                code: 1,
                message: "OK".into(),
            },
            [3; 8],
            5,
        );
        let batch = StorageModel::traces_to_chunk(std::slice::from_ref(&span)).unwrap();
        let decoded = StorageModel::row_to_span(&batch, 0).unwrap();
        assert_eq!(decoded.trace_id, [1; 16]);
        assert_eq!(decoded.span_id, [2; 8]);
        assert_eq!(decoded.parent_span_id, [3; 8]);
        assert_eq!(decoded.name, "my-span");
        assert_eq!(decoded.kind, 2);
        assert_eq!(decoded.start_time_ns, 1000);
        assert_eq!(decoded.end_time_ns, 2000);
        assert_eq!(decoded.status.code, 1);
        assert_eq!(decoded.status.message, "OK");
        assert_eq!(decoded.flags, 5);
        assert_eq!(decoded.trace_state, "state");
        assert_eq!(decoded.attributes.get("key"), Some("val"));
    }

    #[test]
    fn metric_group_reader_restores_correlation_resource_labels() {
        let resource = LabelSet::try_from_iter(vec![
            ("service.name", "api"),
            ("k8s.namespace.name", "prod"),
            ("zone", "east"),
        ])
        .unwrap();
        let metric = Metric {
            name: "cpu".into(),
            kind: MetricKind::Sum,
            resource_attributes: resource.clone(),
            data_points: vec![
                DataPoint::new(100, MetricValue::Double(1.0), LabelSet::default()).unwrap(),
            ],
            ..Default::default()
        };
        let batch = StorageModel::metrics_to_chunk(&[metric]).unwrap();
        let (kind, got_resource) = StorageModel::metric_group_from_row(&batch, 0).unwrap();
        assert_eq!(kind, MetricKind::Sum);
        assert_eq!(got_resource, resource);
    }

    #[test]
    fn test_logs_to_chunk() {
        let log = LogRecord::new(
            5000,
            5001,
            9,
            "INFO".into(),
            "hello".into(),
            LabelSet::default(),
            LabelSet::try_from_iter(vec![("service.name", "web")]).unwrap_or_default(),
            [0u8; 16],
            [0u8; 8],
            0,
            "scope".into(),
            "1.0".into(),
        );
        let batch = StorageModel::logs_to_chunk(&[log]).unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(
            batch.columns().len(),
            StorageModel::logs_schema().fields.len()
        );
    }

    #[test]
    fn test_block_metadata_serialization() {
        let meta = BlockMetadata {
            path: std::path::PathBuf::from("/data/block1.parquet"),
            start_timestamp_ns: 1000,
            end_timestamp_ns: 2000,
            row_count: 100,
            size_bytes: 4096,
            metric_names: std::collections::HashSet::from(["cpu".into()]),
            label_names: std::collections::HashSet::from(["host".into()]),
            label_values: Default::default(),
            signal_type: SignalType::Metrics,
            wal_range: None,
            services: None,
            log_counts: None,
            source_crc: None,
        };
        let json = serde_json::to_string(&meta).unwrap();
        let decoded: BlockMetadata = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded.row_count, 100);
    }
}
