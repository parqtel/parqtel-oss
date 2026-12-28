mod common;
mod logs;
mod metrics;
mod traces;

use crate::otel::collector::logs::v1::ExportLogsServiceRequest;
use crate::otel::collector::metrics::v1::ExportMetricsServiceRequest;
use crate::otel::collector::trace::v1::ExportTraceServiceRequest;
use parqtel_core::{LogRecord, Metric, Result, Span};

pub(crate) use common::{json_attrs_to_labels, kv_labels, parse_json_hex, parse_json_timestamp};
pub(crate) use metrics::{
    decode_metrics_json_flagged, delta_metrics, expand_summaries, le_label, recorded,
    with_classic_series,
};

/// Decodes OTLP metric, log, and trace payloads into internal types.
pub struct OtlpDecoder;

impl OtlpDecoder {
    pub fn decode_metrics(request: ExportMetricsServiceRequest) -> Result<Vec<Metric>> {
        metrics::decode_metrics(request)
    }
    pub fn decode_metrics_json(json: serde_json::Value) -> Result<Vec<Metric>> {
        metrics::decode_metrics_json(json)
    }
    pub fn decode_logs(request: ExportLogsServiceRequest) -> Result<Vec<LogRecord>> {
        logs::decode_logs(request)
    }
    pub fn decode_logs_json(json: serde_json::Value) -> Result<Vec<LogRecord>> {
        logs::decode_logs_json(json)
    }
    pub fn decode_traces(request: ExportTraceServiceRequest) -> Result<Vec<Span>> {
        traces::decode_traces(request)
    }
    pub fn decode_traces_json(json: serde_json::Value) -> Result<Vec<Span>> {
        traces::decode_traces_json(json)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::*;

    #[test]
    fn test_decode_metrics_proto_gauge() {
        use crate::otel::metrics::v1::{
            number_data_point, Gauge, Metric as PM, NumberDataPoint, ResourceMetrics, ScopeMetrics,
        };
        let req = ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                resource: None,
                scope_metrics: vec![ScopeMetrics {
                    scope: None,
                    metrics: vec![PM {
                        name: "cpu".into(),
                        description: "".into(),
                        unit: "".into(),
                        data: Some(crate::otel::metrics::v1::metric::Data::Gauge(Gauge {
                            data_points: vec![NumberDataPoint {
                                time_unix_nano: 1000,
                                value: Some(number_data_point::Value::AsDouble(42.5)),
                                attributes: vec![],
                                start_time_unix_nano: 0,
                                exemplars: vec![],
                                flags: 0,
                            }],
                        })),
                    }],
                    schema_url: "".into(),
                }],
                schema_url: "".into(),
            }],
        };
        let metrics = OtlpDecoder::decode_metrics(req).unwrap();
        assert_eq!(metrics.len(), 1);
        assert_eq!(metrics[0].name, "cpu");
        assert_eq!(metrics[0].kind, parqtel_core::MetricKind::Gauge);
    }

    #[test]
    fn test_decode_logs_proto() {
        use crate::otel::logs::v1::{LogRecord as PLR, ResourceLogs, ScopeLogs};
        let req = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: None,
                scope_logs: vec![ScopeLogs {
                    scope: None,
                    log_records: vec![PLR {
                        time_unix_nano: 5000,
                        observed_time_unix_nano: 5001,
                        severity_number: 9,
                        severity_text: "INFO".into(),
                        body: Some(crate::otel::common::v1::AnyValue {
                            value: Some(crate::otel::common::v1::any_value::Value::StringValue(
                                "hello".into(),
                            )),
                        }),
                        attributes: vec![],
                        flags: 0,
                        trace_id: vec![0; 16],
                        span_id: vec![0; 8],
                        dropped_attributes_count: 0,
                    }],
                    schema_url: "".into(),
                }],
                schema_url: "".into(),
            }],
        };
        let logs = OtlpDecoder::decode_logs(req).unwrap();
        assert_eq!(logs.len(), 1);
        assert_eq!(logs[0].body, "hello");
    }

    #[test]
    fn test_decode_traces_proto() {
        use crate::otel::trace::v1::{ResourceSpans, ScopeSpans, Span as PS};
        let req = ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                resource: None,
                scope_spans: vec![ScopeSpans {
                    scope: None,
                    spans: vec![PS {
                        trace_id: vec![1; 16],
                        span_id: vec![2; 8],
                        parent_span_id: vec![],
                        name: "test-span".into(),
                        kind: 2,
                        start_time_unix_nano: 1000,
                        end_time_unix_nano: 2000,
                        attributes: vec![],
                        events: vec![],
                        links: vec![],
                        status: None,
                        trace_state: "".into(),
                        flags: 0,
                        dropped_attributes_count: 0,
                        dropped_events_count: 0,
                        dropped_links_count: 0,
                    }],
                    schema_url: "".into(),
                }],
                schema_url: "".into(),
            }],
        };
        let spans = OtlpDecoder::decode_traces(req).unwrap();
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].name, "test-span");
    }

    #[test]
    fn test_decode_metrics_json_gauge() {
        let json = serde_json::json!({
            "resourceMetrics": [{
                "resource": {"attributes": []},
                "scopeMetrics": [{"metrics": [{
                    "name": "cpu",
                    "data": {"gauge": {"dataPoints": [{"timeUnixNano": "1000", "asDouble": 42.5}]}}
                }]}]
            }]
        });
        let metrics = OtlpDecoder::decode_metrics_json(json).unwrap();
        assert_eq!(metrics.len(), 1);
        assert_eq!(metrics[0].name, "cpu");
    }

    #[test]
    fn test_decode_logs_json() {
        let json = serde_json::json!({
            "resourceLogs": [{
                "resource": {"attributes": []},
                "scopeLogs": [{"scope": {"name": "test"}, "logRecords": [{
                    "timeUnixNano": "5000", "severityNumber": 9, "severityText": "INFO",
                    "body": {"stringValue": "hello"}
                }]}]
            }]
        });
        let logs = OtlpDecoder::decode_logs_json(json).unwrap();
        assert_eq!(logs.len(), 1);
        assert_eq!(logs[0].body, "hello");
    }

    #[test]
    fn test_decode_metrics_json_histogram() {
        // OTLP/JSON histogram data points must decode into the structured
        // MetricValue::Histogram (count/sum/bucket_counts/explicit_bounds)
        // — previously they collapsed to Double(0.0), losing the buckets.
        let json = serde_json::json!({
            "resourceMetrics": [{
                "resource": {"attributes": []},
                "scopeMetrics": [{"metrics": [{
                    "name": "latency_ms",
                    "histogram": {"dataPoints": [{
                        "timeUnixNano": "1000",
                        "count": 10,
                        "sum": 4.2,
                        "bucketCounts": [4, 5, 1],
                        "explicitBounds": [0.5, 2.5],
                        "attributes": [{"key": "service", "value": {"stringValue": "svc-0"}}]
                    }]}
                }]}]
            }]
        });
        let metrics = OtlpDecoder::decode_metrics_json(json).unwrap();
        assert_eq!(metrics.len(), 1);
        assert_eq!(metrics[0].name, "latency_ms");
        assert_eq!(metrics[0].kind, parqtel_core::MetricKind::Histogram);
        assert_eq!(metrics[0].data_points.len(), 1);
        match &metrics[0].data_points[0].value {
            parqtel_core::MetricValue::Histogram(h) => {
                assert_eq!(h.count, 10, "histogram count");
                assert!((h.sum - 4.2).abs() < 1e-9, "histogram sum");
                assert_eq!(h.boundaries, vec![0.5, 2.5], "explicit bounds");
                assert_eq!(h.counts, vec![4, 5, 1], "bucket counts");
            }
            other => panic!("expected Histogram value, got {other:?}"),
        }
        // snake_case (spec-conformant) variant as well.
        let json_snake = serde_json::json!({
            "resourceMetrics": [{
                "resource": {"attributes": []},
                "scopeMetrics": [{"metrics": [{
                    "name": "latency_ms",
                    "histogram": {"dataPoints": [{
                        "timeUnixNano": "1000",
                        "count": 3,
                        "sum": 1.0,
                        "bucket_counts": [1, 2],
                        "explicit_bounds": [1.0]
                    }]}
                }]}]
            }]
        });
        let metrics = OtlpDecoder::decode_metrics_json(json_snake).unwrap();
        match &metrics[0].data_points[0].value {
            parqtel_core::MetricValue::Histogram(h) => {
                assert_eq!(h.count, 3);
                assert_eq!(h.boundaries, vec![1.0]);
                assert_eq!(h.counts, vec![1, 2]);
            }
            other => panic!("expected Histogram value, got {other:?}"),
        }
    }

    #[test]
    fn test_decode_histogram_expands_classic_series() {
        let json = serde_json::json!({
            "resourceMetrics": [{
                "resource": {"attributes": []},
                "scopeMetrics": [{"metrics": [{
                    "name": "latency_ms",
                    "histogram": {"dataPoints": [{
                        "timeUnixNano": "1000",
                        "count": 10,
                        "sum": 4.2,
                        "bucketCounts": [4, 5, 1],
                        "explicitBounds": [0.5, 2.5],
                        "attributes": [{"key": "service", "value": {"stringValue": "svc-0"}}]
                    }]}
                }]}]
            }]
        });
        let metrics = with_classic_series(OtlpDecoder::decode_metrics_json(json).unwrap());
        assert_eq!(
            metrics.len(),
            4,
            "the histogram plus _bucket, _sum and _count"
        );
        let by_name = |n: &str| metrics.iter().find(|m| m.name == n).unwrap();
        // Buckets are cumulative, le is Prometheus text, and the +Inf bucket equals the count.
        let buckets: Vec<(String, f64)> = by_name("latency_ms_bucket")
            .data_points
            .iter()
            .map(|d| {
                let parqtel_core::MetricValue::Double(v) = d.value else {
                    panic!("bucket value must be a double")
                };
                assert_eq!(d.labels.get("service"), Some("svc-0"));
                (d.labels.get("le").unwrap().to_string(), v)
            })
            .collect();
        assert_eq!(
            buckets,
            vec![
                ("0.5".into(), 4.0),
                ("2.5".into(), 9.0),
                ("+Inf".into(), 10.0)
            ]
        );
        let single = |n: &str| match by_name(n).data_points[..] {
            [ref d] => match d.value {
                parqtel_core::MetricValue::Double(v) => v,
                _ => panic!("expected a double"),
            },
            _ => panic!("expected one point"),
        };
        assert_eq!(single("latency_ms_sum"), 4.2);
        assert_eq!(single("latency_ms_count"), 10.0);

        // A summary is replaced by its quantile, sum and count series.
        let summary = parqtel_core::Metric {
            name: "rpc".into(),
            data_points: vec![parqtel_core::DataPoint::new(
                1,
                parqtel_core::MetricValue::summary(7, 9.5, vec![(0.99, 2.5)]),
                Default::default(),
            )
            .unwrap()],
            ..Default::default()
        };
        let got: Vec<(String, Option<String>, parqtel_core::MetricValue)> =
            expand_summaries(vec![summary])
                .into_iter()
                .flat_map(|m| {
                    m.data_points.into_iter().map(move |d| {
                        let quantile = d.labels.get("quantile").map(str::to_string);
                        (m.name.clone(), quantile, d.value)
                    })
                })
                .collect();
        let double = parqtel_core::MetricValue::Double;
        assert_eq!(
            got,
            [
                ("rpc".into(), Some("0.99".into()), double(2.5)),
                ("rpc_sum".into(), None, double(9.5)),
                ("rpc_count".into(), None, double(7.0)),
            ]
        );

        // A histogram with no bounds (one log-pipeline observation) gets no classic series.
        let one = parqtel_core::Metric {
            name: "obs".into(),
            description: String::new(),
            unit: String::new(),
            kind: parqtel_core::MetricKind::Histogram,
            resource_attributes: parqtel_core::LabelSet::default(),
            data_points: vec![parqtel_core::DataPoint::new(
                1000,
                parqtel_core::MetricValue::histogram(1, 2.0, Some(2.0), Some(2.0), vec![], vec![1]),
                parqtel_core::LabelSet::default(),
            )
            .unwrap()],
        };
        let out = with_classic_series(vec![one]);
        assert_eq!(
            out.len(),
            1,
            "no _bucket, _sum or _count for an unbounded observation"
        );
    }

    #[test]
    fn test_decode_exponential_histogram_proto() {
        use crate::otel::metrics::v1::{
            exponential_histogram_data_point::Buckets, metric::Data, ExponentialHistogram,
            ExponentialHistogramDataPoint, Metric as PM, ResourceMetrics, ScopeMetrics,
        };
        let point = ExponentialHistogramDataPoint {
            time_unix_nano: 1000,
            count: 9,
            sum: Some(6.5),
            scale: 1,
            zero_count: 1,
            zero_threshold: 0.25,
            positive: Some(Buckets {
                offset: 2,
                bucket_counts: vec![3, 0, 4],
            }),
            negative: Some(Buckets {
                offset: -2,
                bucket_counts: vec![1, 0],
            }),
            ..Default::default()
        };
        let req = ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![PM {
                        name: "requests".into(),
                        data: Some(Data::ExponentialHistogram(ExponentialHistogram {
                            data_points: vec![point],
                            ..Default::default()
                        })),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let metrics = OtlpDecoder::decode_metrics(req).unwrap();
        assert_eq!(metrics[0].kind, parqtel_core::MetricKind::Histogram);
        let parqtel_core::MetricValue::NativeHistogram(h) = &metrics[0].data_points[0].value else {
            panic!("expected native histogram");
        };
        assert_eq!((h.schema, h.count, h.sum, h.zero_count), (1, 9.0, 6.5, 1.0));
        assert_eq!(h.zero_threshold, 1e-128);
        assert_eq!(h.positive, vec![(3, 3.0), (5, 4.0)]);
        assert_eq!(h.negative, vec![(-1, 1.0)]);
    }

    #[test]
    fn test_decode_exponential_histogram_json_and_downscale() {
        let json = serde_json::json!({
            "resource_metrics": [{
                "scope_metrics": [{"metrics": [{
                    "name": "requests",
                    "exponential_histogram": {"data_points": [{
                        "time_unix_nano": "1000", "scale": 10, "count": "9",
                        "sum": 6.5, "zero_count": "1", "zero_threshold": 0.25,
                        "positive": {"offset": 0, "bucket_counts": ["1", "2", "3", "0", "1"]},
                        "negative": {"offset": -2, "bucket_counts": ["1", "0"]}
                    }]}
                }]}]
            }]
        });
        let metrics = OtlpDecoder::decode_metrics_json(json).unwrap();
        let parqtel_core::MetricValue::NativeHistogram(h) = &metrics[0].data_points[0].value else {
            panic!("expected native histogram");
        };
        assert_eq!(h.schema, 8);
        assert_eq!(h.positive, vec![(1, 6.0), (2, 1.0)]);
        assert_eq!(h.negative, vec![(0, 1.0)]);
        assert_eq!(h.zero_count, 1.0);
        let bad = serde_json::json!({"resourceMetrics":[{"scopeMetrics":[{"metrics":[
            {"name":"bad","exponentialHistogram":{"dataPoints":[{"timeUnixNano":"1000","scale":-5}]}}
        ]}]}]});
        assert!(matches!(
            OtlpDecoder::decode_metrics_json(bad),
            Err(parqtel_core::Error::Validation(_))
        ));
    }

    #[test]
    fn a_point_without_a_value_is_left_out_not_stored_as_zero() {
        let json = serde_json::json!({ "resourceMetrics": [{ "scopeMetrics": [{ "metrics": [{
            "name": "m",
            "gauge": { "dataPoints": [
                { "timeUnixNano": 1, "asDouble": 1.5 },
                { "timeUnixNano": 2 },
                { "timeUnixNano": 3, "asDouble": 9.0, "flags": 1 },
                { "timeUnixNano": 4, "asDouble": "NaN" },
                { "timeUnixNano": 5, "asInt": "7" },
            ] }
        }] }] }] });
        let metrics = OtlpDecoder::decode_metrics_json(json).unwrap();
        let points: Vec<(i64, String)> = metrics[0]
            .data_points
            .iter()
            .map(|p| (p.timestamp_ns, format!("{:?}", p.value)))
            .collect();
        assert_eq!(
            points,
            [
                (1, "Double(1.5)".to_string()),
                (4, "Double(NaN)".to_string()),
                (5, "Int(7)".to_string()),
            ]
        );
        let bad = serde_json::json!({ "resourceMetrics": [{ "scopeMetrics": [{ "metrics": [{
            "name": "m",
            "gauge": { "dataPoints": [{ "timeUnixNano": 1, "asDouble": "many" }] }
        }] }] }] });
        assert!(OtlpDecoder::decode_metrics_json(bad).is_err());
    }
}
