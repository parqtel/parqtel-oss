use std::sync::Arc;

use async_trait::async_trait;
use parqtel_core::{DataPoint, LabelSet, Metric, MetricKind, MetricValue, StorageEngine};
use tracing::{error, info};

use crate::expr::PromQlExpr;
use crate::rule::schema::RecordingRuleGroup;

/// Trait for executing PromQL queries (implemented by the query engine).
#[async_trait]
pub trait QueryExecutor: Send + Sync {
    /// Execute an instant query at the given timestamp. Returns (labels, value) pairs.
    async fn instant_query(
        &self,
        expr: &str,
        timestamp_ns: i64,
    ) -> crate::Result<Vec<(LabelSet, f64)>>;
}

/// Where recording-rule results go. The server implements this by forwarding
/// to the live metrics ingestion service, so results share its WAL and buffer;
/// tests can implement it with an in-memory collector.
#[async_trait]
pub trait MetricSink: Send + Sync {
    async fn write_metrics(&self, metrics: Vec<Metric>) -> crate::Result<()>;
}

/// Direct Parquet sink used by the backfill tool and tests. The server uses a
/// channel sink so results share the live WAL, buffer, and index.
#[async_trait]
impl MetricSink for parqtel_core::engine::parquet::ParquetStorageEngine {
    async fn write_metrics(&self, metrics: Vec<Metric>) -> crate::Result<()> {
        self.write_metrics_batch(metrics)
            .await
            .map(|_| ())
            .map_err(|e| crate::Error::Storage(e.to_string()))
    }
}

/// An evaluation that stopped early: the rule whose output was not accepted,
/// and why. A retry resumes at `next_rule` so the rules before it, whose output
/// the sink already accepted, are not written a second time.
#[derive(Debug)]
pub struct GroupFailure {
    pub next_rule: usize,
    pub error: crate::Error,
}

/// Evaluates recording rules and writes results to a metric sink.
pub struct RulerEvaluator {
    query_executor: Arc<dyn QueryExecutor>,
    sink: Arc<dyn MetricSink>,
}

impl RulerEvaluator {
    pub fn new(query_executor: Arc<dyn QueryExecutor>, sink: Arc<dyn MetricSink>) -> Self {
        Self {
            query_executor,
            sink,
        }
    }

    /// Evaluate all rules in a group at the given timestamp.
    ///
    /// Fails when the sink does not accept a rule's output; see
    /// [`Self::evaluate_group_from`].
    pub async fn evaluate_group(
        &self,
        group: &RecordingRuleGroup,
        eval_timestamp_ns: i64,
    ) -> crate::Result<()> {
        self.evaluate_group_from(group, eval_timestamp_ns, 0)
            .await
            .map_err(|failure| failure.error)
    }

    /// Evaluates the rules of `group` from index `start_rule` on.
    ///
    /// Stops at the first rule whose output the sink refuses and reports it, so
    /// the caller does not treat the evaluation as done. A rule that cannot be
    /// evaluated (bad expression, failed query) is logged and skipped as before:
    /// retrying it would not change the outcome of the sink.
    pub async fn evaluate_group_from(
        &self,
        group: &RecordingRuleGroup,
        eval_timestamp_ns: i64,
        start_rule: usize,
    ) -> std::result::Result<(), GroupFailure> {
        for (index, rule) in group.rules.iter().enumerate().skip(start_rule) {
            // Validate expression
            if let Err(e) = PromQlExpr::parse(&rule.expr) {
                error!("Invalid expression for rule '{}': {}", rule.record, e);
                continue;
            }

            // Execute query
            let results = match self
                .query_executor
                .instant_query(&rule.expr, eval_timestamp_ns)
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    error!("Query failed for rule '{}': {}", rule.record, e);
                    continue;
                }
            };

            if results.is_empty() {
                tracing::debug!(rule = %rule.record, "recording rule produced no results");
                continue;
            }

            // Build metrics from results
            let mut metrics = Vec::with_capacity(results.len());
            for (labels, value) in &results {
                // Merge result labels with static rule labels
                let static_labels =
                    LabelSet::try_from_iter(rule.labels.clone()).unwrap_or_default();
                let merged = labels.merge(&static_labels);

                let dp = DataPoint {
                    timestamp_ns: eval_timestamp_ns,
                    value: MetricValue::Double(*value),
                    labels: merged,
                };

                metrics.push(Metric {
                    name: rule.record.clone(),
                    description: rule.description.clone().unwrap_or_default(),
                    unit: String::new(),
                    kind: MetricKind::Gauge,
                    resource_attributes: LabelSet::default(),
                    data_points: vec![dp],
                });
            }

            info!(
                "Rule '{}' produced {} series at ts={}",
                rule.record,
                metrics.len(),
                eval_timestamp_ns
            );

            // Write through the sink so the server path uses its WAL/buffer.
            if let Err(error) = self.sink.write_metrics(metrics).await {
                error!("Failed to write rule '{}' results: {}", rule.record, error);
                return Err(GroupFailure {
                    next_rule: index,
                    error,
                });
            }
        }
        info!(
            "Recording rule group '{}' evaluation complete ({} rules)",
            group.name,
            group.rules.len()
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::*;
    use crate::rule::schema::{RecordingRule, RecordingRuleGroup};
    use parqtel_core::config::BlockConfig;
    use parqtel_core::engine::parquet::ParquetStorageEngine;
    use parqtel_core::StorageEngine;
    use std::collections::BTreeMap;
    use tempfile::tempdir;

    struct ParquetSink(Arc<ParquetStorageEngine>);

    #[async_trait]
    impl MetricSink for ParquetSink {
        async fn write_metrics(&self, metrics: Vec<Metric>) -> crate::Result<()> {
            self.0
                .write_metrics_batch(metrics)
                .await
                .map(|_| ())
                .map_err(|e| crate::Error::Storage(e.to_string()))
        }
    }

    struct MockQueryExecutor {
        results: Vec<(LabelSet, f64)>,
    }

    #[async_trait]
    impl QueryExecutor for MockQueryExecutor {
        async fn instant_query(
            &self,
            _expr: &str,
            _timestamp_ns: i64,
        ) -> crate::Result<Vec<(LabelSet, f64)>> {
            Ok(self.results.clone())
        }
    }

    #[tokio::test]
    async fn test_recording_rule_writes_new_series() {
        let dir = tempdir().unwrap();
        let config = BlockConfig {
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        };
        let storage = Arc::new(ParquetStorageEngine::new(config));

        let labels = LabelSet::try_from_iter(vec![("service", "api")]).unwrap();
        let executor = Arc::new(MockQueryExecutor {
            results: vec![(labels, 0.05)],
        });

        let evaluator = RulerEvaluator::new(executor, Arc::new(ParquetSink(storage.clone())));
        let group = RecordingRuleGroup {
            name: "test_group".into(),
            interval: "1m".into(),
            rules: vec![RecordingRule {
                record: "service:error_rate:rate5m".into(),
                expr: "rate(errors[5m])".into(),
                labels: BTreeMap::from([("generated_by".into(), "ruler".into())]),
                description: None,
                retention_override_days: None,
                for_duration: None,
            }],
        };

        evaluator
            .evaluate_group(&group, 1_000_000_000)
            .await
            .unwrap();

        let results = storage
            .scan_metrics(parqtel_core::engine::MetricScanRequest {
                metric_name: "service:error_rate:rate5m".into(),
                start_ns: 0,
                end_ns: i64::MAX,
                service_name: None,
            })
            .await
            .unwrap();
        assert_eq!(results.len(), 1);
    }

    #[tokio::test]
    async fn test_recording_rule_idempotent_evaluation() {
        let dir = tempdir().unwrap();
        let config = BlockConfig {
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        };
        let storage = Arc::new(ParquetStorageEngine::new(config));

        let labels = LabelSet::try_from_iter(vec![("svc", "web")]).unwrap();
        let executor = Arc::new(MockQueryExecutor {
            results: vec![(labels, 1.0)],
        });

        let evaluator = RulerEvaluator::new(executor, Arc::new(ParquetSink(storage.clone())));
        let group = RecordingRuleGroup {
            name: "idempotent".into(),
            interval: "1m".into(),
            rules: vec![RecordingRule {
                record: "test:metric".into(),
                expr: "sum(x)".into(),
                labels: BTreeMap::new(),
                description: None,
                retention_override_days: None,
                for_duration: None,
            }],
        };

        // Evaluate same timestamp twice
        evaluator
            .evaluate_group(&group, 1_000_000_000)
            .await
            .unwrap();
        evaluator
            .evaluate_group(&group, 1_000_000_000)
            .await
            .unwrap();

        let results = storage
            .scan_metrics(parqtel_core::engine::MetricScanRequest {
                metric_name: "test:metric".into(),
                start_ns: 0,
                end_ns: i64::MAX,
                service_name: None,
            })
            .await
            .unwrap();
        // Both writes succeed (storage doesn't deduplicate, but both have same ts)
        assert!(!results.is_empty());
    }

    #[tokio::test]
    async fn test_ruler_expression_error_does_not_crash() {
        let dir = tempdir().unwrap();
        let config = BlockConfig {
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        };
        let storage = Arc::new(ParquetStorageEngine::new(config));

        let executor = Arc::new(MockQueryExecutor { results: vec![] });
        let evaluator = RulerEvaluator::new(executor, Arc::new(ParquetSink(storage)));

        let group = RecordingRuleGroup {
            name: "bad".into(),
            interval: "1m".into(),
            rules: vec![RecordingRule {
                record: "bad:rule".into(),
                expr: "((( unbalanced".into(), // invalid
                labels: BTreeMap::new(),
                description: None,
                retention_override_days: None,
                for_duration: None,
            }],
        };

        // Should not panic
        let result = evaluator.evaluate_group(&group, 1_000_000_000).await;
        assert!(result.is_ok()); // errors are logged, not propagated
    }
}
