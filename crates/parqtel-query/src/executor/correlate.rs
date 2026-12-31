//! Cross-signal correlation by trace id, or by resource and time when there is none.

use super::QueryExecutor;
use crate::matcher::LabelMatcher;
use crate::models::{CorrelatedEvent, CorrelationResult};
use crate::plan::QueryPlan;
use parqtel_core::storage::Pushdown;
use parqtel_core::storage::SpanColumns;
use parqtel_core::{LabelSet, LogRecord, Result, Span};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Instant;

/// The spellings a resource dimension goes by: the OTLP attribute first, then
/// the underscored name the API has always accepted.
type Keys = &'static [&'static str];
const POD_UID: Keys = &["k8s.pod.uid", "k8s_pod_uid"];
const POD: Keys = &["k8s.pod.name", "k8s_pod_name"];
const NAMESPACE: Keys = &["k8s.namespace.name", "k8s_namespace"];
const SERVICE: Keys = &["service.name", "service_name"];
const ENVIRONMENT: Keys = &[
    "deployment.environment.name",
    "deployment.environment",
    "environment",
];

/// What a record must share with the anchor.
struct Dimension {
    name: &'static str,
    weight: i32,
    /// Every pair must hold.
    pairs: Vec<(Keys, String)>,
}

fn value_of(labels: &LabelSet, keys: Keys) -> Option<&str> {
    keys.iter().find_map(|k| labels.get(k))
}

/// The strongest resource dimension the anchor names. Namespace and environment,
/// when given, always constrain it, so a same-named service elsewhere is not
/// associated.
fn resource_dimension(anchor: &LabelSet) -> Option<Dimension> {
    let get = |keys: Keys| value_of(anchor, keys).map(str::to_string);
    let (name, weight, mut pairs) = if let Some(uid) = get(POD_UID) {
        ("k8s_pod_uid", 80, vec![(POD_UID, uid)])
    } else if let (Some(pod), Some(_)) = (get(POD), get(NAMESPACE)) {
        ("k8s_pod_name+namespace", 60, vec![(POD, pod)])
    } else if let Some(service) = get(SERVICE) {
        ("service_name", 40, vec![(SERVICE, service)])
    } else if get(NAMESPACE).is_some() {
        ("k8s_namespace", 20, Vec::new())
    } else {
        return None;
    };
    for keys in [NAMESPACE, ENVIRONMENT] {
        if let Some(v) = get(keys) {
            pairs.push((keys, v));
        }
    }
    Some(Dimension {
        name,
        weight,
        pairs,
    })
}

impl Dimension {
    fn holds<'a>(&self, get: impl Fn(Keys) -> Option<&'a str>) -> bool {
        self.pairs
            .iter()
            .all(|(keys, v)| get(keys) == Some(v.as_str()))
    }
}

fn parse_trace_id(anchor: &LabelSet) -> Option<[u8; 16]> {
    let id: [u8; 16] = hex::decode(anchor.get("trace_id")?).ok()?.try_into().ok()?;
    (id != [0u8; 16]).then_some(id)
}

/// The most events one correlation returns, the cap log and trace search use.
/// A larger `limit` is lowered to it and `truncated` says whether more matched.
const MAX_CORRELATED: usize = 10_000;

impl QueryExecutor {
    /// Finds records of `target_signal` (`logs`, `traces` or `metrics`) related
    /// to an anchor, within `window_ns` of its timestamp.
    ///
    /// Logs and traces join on `trace_id` when the anchor has one. Otherwise, and
    /// for metrics, the association is inferred from shared resource labels.
    pub async fn correlate(
        &self,
        _anchor_signal: &str,
        anchor_timestamp_ns: i64,
        anchor_labels: LabelSet,
        target_signal: &str,
        window_ns: i64,
        limit: usize,
    ) -> Result<CorrelationResult> {
        let start_time = Instant::now();
        let target = target_signal.trim_end_matches('s');
        if !matches!(target, "log" | "trace" | "metric") {
            return Err(parqtel_core::Error::Validation(format!(
                "unknown target_signal {target_signal:?}: use logs, traces or metrics"
            )));
        }
        let window_ns = window_ns.max(1);
        let limit = limit.min(MAX_CORRELATED);
        let start_ns = anchor_timestamp_ns.saturating_sub(window_ns);
        let end_ns = anchor_timestamp_ns.saturating_add(window_ns);

        // Metric series carry no trace id, so they always join by resource.
        let trace_id = parse_trace_id(&anchor_labels).filter(|_| target != "metric");
        let dimension = match trace_id {
            Some(_) => Some(Dimension {
                name: "trace_id",
                weight: 100,
                pairs: Vec::new(),
            }),
            None => resource_dimension(&anchor_labels),
        };
        let Some(dimension) = dimension else {
            return Ok(CorrelationResult {
                correlation_dimension_used: "none".into(),
                inferred: false,
                truncated: false,
                correlated: Vec::new(),
                execution_time: start_time.elapsed(),
            });
        };
        let weight = f64::from(dimension.weight);
        let event = |signal: &str, record: Value, timestamp_ns: i64| {
            let delta = timestamp_ns.saturating_sub(anchor_timestamp_ns);
            let closeness = (window_ns - delta.saturating_abs()).max(0) as f64 / window_ns as f64;
            CorrelatedEvent {
                signal: signal.into(),
                record,
                score: weight * 1000.0 + closeness * 100.0,
                time_delta_ns: delta,
            }
        };

        let mut truncated = false;
        let mut results = Vec::new();
        let dimension = Arc::new(dimension);
        match target {
            "log" => {
                let (logs, more) = self
                    .logs_near(
                        anchor_timestamp_ns,
                        start_ns,
                        end_ns,
                        limit,
                        trace_id,
                        &dimension,
                    )
                    .await?;
                truncated = more;
                for log in logs {
                    let record = serde_json::to_value(&log).unwrap_or_default();
                    results.push(event("log", record, log.timestamp_ns));
                }
            }
            "trace" => {
                let wanted = dimension.clone();
                let id_hex = trace_id.map(hex::encode);
                let found = self
                    .search_spans(
                        start_ns,
                        end_ns,
                        id_hex.as_deref(),
                        limit,
                        Some(SpanColumns::Attributes),
                        move |s: &Span| wanted.holds(|keys| value_of(&s.attributes, keys)),
                    )
                    .await?;
                truncated = found.truncated || !found.scan_complete;
                for s in found.spans {
                    let record = json!({
                        "trace_id": hex::encode(s.trace_id),
                        "span_id": hex::encode(s.span_id),
                        "parent_span_id": hex::encode(s.parent_span_id),
                        "name": s.name,
                        "start_time_ns": s.start_time_ns,
                        "end_time_ns": s.end_time_ns,
                        "status_code": s.status.code,
                        "attributes": s.attributes,
                    });
                    results.push(event("trace", record, s.start_time_ns));
                }
            }
            _ => {
                let mut names: BTreeSet<String> = {
                    let idx = self.index.read().await;
                    idx.query(start_ns, end_ns, None)
                        .into_iter()
                        .flat_map(|b| b.metric_names.clone())
                        .collect()
                };
                names.extend(self.buffer.metric_names().await);
                self.mark_without_writers("the search for metric names");
                for metric_name in names {
                    // Matchers are exact names, so try each spelling in turn.
                    for spelling in 0..2 {
                        let matchers = dimension
                            .pairs
                            .iter()
                            .map(|(keys, v)| {
                                LabelMatcher::equal(keys[spelling.min(keys.len() - 1)], v)
                            })
                            .collect();
                        let plan = QueryPlan::new(
                            metric_name.clone(),
                            matchers,
                            start_ns,
                            end_ns,
                            None,
                            limit,
                            100,
                            None,
                            None,
                        )?;
                        let res = self.execute(plan).await?;
                        if res.series.is_empty() {
                            continue;
                        }
                        for series in res.series {
                            for sample in series.samples {
                                let record = json!({
                                    "metric": series.labels,
                                    "value": sample.value,
                                    "timestamp_ns": sample.timestamp_ns,
                                });
                                results.push(event("metric", record, sample.timestamp_ns));
                            }
                        }
                        break;
                    }
                }
            }
        }

        results.sort_by(|a, b| {
            b.score
                .total_cmp(&a.score)
                .then(a.time_delta_ns.cmp(&b.time_delta_ns))
        });
        truncated |= results.len() > limit;
        results.truncate(limit);

        Ok(CorrelationResult {
            correlation_dimension_used: dimension.name.into(),
            inferred: trace_id.is_none(),
            truncated,
            correlated: results,
            execution_time: start_time.elapsed(),
        })
    }

    /// The `limit` matching logs on each side of the anchor that are nearest to
    /// it, and whether either side had more.
    async fn logs_near(
        &self,
        anchor_ns: i64,
        start_ns: i64,
        end_ns: i64,
        limit: usize,
        trace_id: Option<[u8; 16]>,
        dimension: &Arc<Dimension>,
    ) -> Result<(Vec<LogRecord>, bool)> {
        let wanted = dimension.clone();
        let keep: parqtel_core::storage::LogRowFilter = Arc::new(move |log: &LogRecord| {
            trace_id.is_none_or(|id| log.trace_id == id)
                && wanted.holds(|keys| {
                    value_of(&log.attributes, keys)
                        .or_else(|| value_of(&log.resource_attributes, keys))
                })
        });
        // The block index narrows a trace lookup to the granules that hold it.
        let lookup = trace_id.map_or(Pushdown::Opaque, |id| {
            Pushdown::Pair("trace_id".to_string(), hex::encode(id))
        });
        let mut prefilter = Pushdown::And(vec![Pushdown::Opaque, lookup]).log_columns();
        // What `keep` reads.
        prefilter.residual =
            [&parqtel_core::storage::LOG_LABEL_COLUMNS[..], &["trace_id"]].concat();
        let before = self
            .logs_matching(
                start_ns,
                anchor_ns,
                limit,
                true,
                keep.clone(),
                prefilter.clone(),
            )
            .await?;
        let after = self
            .logs_matching(
                anchor_ns.saturating_add(1),
                end_ns,
                limit,
                false,
                keep,
                prefilter,
            )
            .await?;
        let truncated = before.total_logs_count > limit || after.total_logs_count > limit;
        let mut logs = before.logs;
        logs.extend(after.logs);
        Ok((logs, truncated))
    }
}
