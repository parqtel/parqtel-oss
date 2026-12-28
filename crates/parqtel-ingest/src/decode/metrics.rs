use super::common::{json_attrs_to_labels, kv_labels, parse_json_timestamp};
use crate::otel::collector::metrics::v1::ExportMetricsServiceRequest;
use crate::otel::metrics::v1::{
    metric::Data, number_data_point, ExponentialHistogramDataPoint as ProtoExpDataPoint,
    HistogramDataPoint as ProtoHistogramDataPoint, Metric as ProtoMetric,
    NumberDataPoint as ProtoNumberDataPoint, SummaryDataPoint as ProtoSummaryDataPoint,
};
use parqtel_core::{
    DataPoint, Error, LabelSet, Metric, MetricKind, MetricValue, NativeHistogramValue, Result,
};

/// `DATA_POINT_FLAGS_NO_RECORDED_VALUE_MASK`: the series has no value at this
/// time. There is no stale marker to store, so the point is left out.
const NO_RECORDED_VALUE: u32 = 1;

pub(crate) fn recorded(flags: u32) -> bool {
    flags & NO_RECORDED_VALUE == 0
}

/// Prometheus native histogram schema range for exponential buckets.
const EXP_SCHEMA_MIN: i32 = -4;
const EXP_SCHEMA_MAX: i32 = 8;
/// Zero bucket width Prometheus's OTLP translator uses; the OTLP zero_threshold is ignored.
const PROM_ZERO_THRESHOLD: f64 = 1e-128;

pub(crate) fn decode_metrics(request: ExportMetricsServiceRequest) -> Result<Vec<Metric>> {
    let mut metrics = Vec::new();
    for resource_metrics in request.resource_metrics {
        let resource_attributes = match resource_metrics.resource.as_ref() {
            Some(resource) => kv_labels(&resource.attributes)?,
            None => LabelSet::default(),
        };
        for scope_metrics in resource_metrics.scope_metrics {
            for proto_metric in scope_metrics.metrics {
                validate_proto_metric(&proto_metric)?;
                metrics.push(convert_metric(proto_metric, resource_attributes.clone())?);
            }
        }
    }
    Ok(metrics)
}

pub(crate) fn decode_metrics_json(json: serde_json::Value) -> Result<Vec<Metric>> {
    decode_metrics_json_flagged(json).map(|(metrics, _)| metrics)
}

/// Positions of the delta sums and histograms of `request`, in
/// the order [`decode_metrics`] returns its metrics.
pub(crate) fn delta_metrics(request: &ExportMetricsServiceRequest) -> Vec<usize> {
    request
        .resource_metrics
        .iter()
        .flat_map(|r| &r.scope_metrics)
        .flat_map(|s| &s.metrics)
        .enumerate()
        .filter(|(_, m)| {
            let temporality = match &m.data {
                Some(Data::Sum(sum)) => sum.aggregation_temporality,
                Some(Data::Histogram(hist)) => hist.aggregation_temporality,
                Some(Data::ExponentialHistogram(hist)) => hist.aggregation_temporality,
                _ => return false,
            };
            temporality == DELTA
        })
        .map(|(i, _)| i)
        .collect()
}

/// `AGGREGATION_TEMPORALITY_DELTA`.
const DELTA: i32 = 1;

/// As [`decode_metrics_json`], also returning the positions of the delta sums
/// and histograms.
pub(crate) fn decode_metrics_json_flagged(
    json: serde_json::Value,
) -> Result<(Vec<Metric>, Vec<usize>)> {
    let mut metrics = Vec::new();
    let mut delta = Vec::new();
    let resource_metrics = json
        .get("resource_metrics")
        .or(json.get("resourceMetrics"))
        .and_then(|v| v.as_array())
        .ok_or_else(|| Error::Validation("Missing resource_metrics".into()))?;

    for rm in resource_metrics {
        let resource_labels = rm
            .get("resource")
            .and_then(|r| r.get("attributes"))
            .and_then(|a| a.as_array())
            .map(|attrs| json_attrs_to_labels(attrs))
            .transpose()?
            .unwrap_or_default();

        let scope_metrics = rm
            .get("scope_metrics")
            .or(rm.get("scopeMetrics"))
            .and_then(|v| v.as_array());
        if let Some(sms) = scope_metrics {
            for sm in sms {
                if let Some(ms) = sm.get("metrics").and_then(|v| v.as_array()) {
                    for m in ms {
                        let name = m
                            .get("name")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                            .to_string();
                        if name.is_empty() {
                            continue;
                        }
                        let data_source = m.get("data").unwrap_or(m);

                        let kinds = [
                            ("gauge", MetricKind::Gauge, false),
                            ("sum", MetricKind::Sum, false),
                            ("histogram", MetricKind::Histogram, false),
                            ("exponentialHistogram", MetricKind::Histogram, true),
                            ("exponential_histogram", MetricKind::Histogram, true),
                            ("summary", MetricKind::Summary, false),
                        ];
                        for (key, kind, exponential) in kinds {
                            if let Some(section) = data_source.get(key) {
                                if let Some(dps) = section
                                    .get("data_points")
                                    .or(section.get("dataPoints"))
                                    .and_then(|v| v.as_array())
                                {
                                    let points: Result<Vec<_>> = dps
                                        .iter()
                                        .filter(|dp| {
                                            dp.get("flags")
                                                .and_then(json_u64)
                                                .is_none_or(|f| recorded(f as u32))
                                        })
                                        .filter_map(|dp| {
                                            json_dp_to_point(dp, exponential).transpose()
                                        })
                                        .collect();
                                    let temporality = section
                                        .get("aggregationTemporality")
                                        .or_else(|| section.get("aggregation_temporality"));
                                    if key != "gauge"
                                        && key != "summary"
                                        && temporality.is_some_and(|t| {
                                            t.as_i64() == Some(i64::from(DELTA))
                                                || t == "AGGREGATION_TEMPORALITY_DELTA"
                                        })
                                    {
                                        delta.push(metrics.len());
                                    }
                                    metrics.push(Metric {
                                        name: name.clone(),
                                        description: "".into(),
                                        unit: "".into(),
                                        kind,
                                        resource_attributes: resource_labels.clone(),
                                        data_points: points?,
                                    });
                                }
                                break;
                            }
                        }
                    }
                }
            }
        }
    }
    Ok((metrics, delta))
}

/// Prometheus's `le` label text: `+Inf` for infinity, otherwise the shortest float form.
pub(crate) fn le_label(bound: f64) -> String {
    if bound == f64::INFINITY {
        "+Inf".into()
    } else {
        bound.to_string()
    }
}

/// A summary becomes `<name>{quantile}`, `<name>_sum` and `<name>_count`, which replace it: as
/// in Prometheus, its own name has to mean the quantiles.
pub(crate) fn expand_summaries(mut metrics: Vec<Metric>) -> Vec<Metric> {
    let mut extra = Vec::new();
    for m in &mut metrics {
        let (mut quantiles, mut sums, mut counts) = (Vec::new(), Vec::new(), Vec::new());
        m.data_points.retain(|dp| {
            let MetricValue::Summary(s) = &dp.value else {
                return true;
            };
            let number = |value: f64, labels| DataPoint {
                timestamp_ns: dp.timestamp_ns,
                value: MetricValue::Double(value),
                labels,
            };
            for &(q, value) in &s.quantiles {
                quantiles.push(number(value, dp.labels.with("quantile", &q.to_string())));
            }
            sums.push(number(s.sum, dp.labels.clone()));
            counts.push(number(s.count as f64, dp.labels.clone()));
            false
        });
        for (suffix, kind, data_points) in [
            ("", MetricKind::Gauge, quantiles),
            ("_sum", MetricKind::Sum, sums),
            ("_count", MetricKind::Sum, counts),
        ] {
            if !data_points.is_empty() {
                extra.push(derived(m, suffix, kind, data_points));
            }
        }
    }
    metrics.retain(|m| !m.data_points.is_empty());
    metrics.append(&mut extra);
    metrics
}

fn derived(source: &Metric, suffix: &str, kind: MetricKind, data_points: Vec<DataPoint>) -> Metric {
    Metric {
        name: format!("{}{suffix}", source.name),
        description: source.description.clone(),
        unit: String::new(),
        kind,
        resource_attributes: source.resource_attributes.clone(),
        data_points,
    }
}

/// Appends the classic `<name>_bucket{le}` (cumulative), `<name>_sum` and `<name>_count` series for every
/// explicit-bucket histogram, so PromQL selectors on those names (`rate(x_bucket[5m])`, regex `.*_bucket`)
/// find data as they do against Prometheus. The histogram itself stays stored under its own name.
pub(crate) fn with_classic_series(mut metrics: Vec<Metric>) -> Vec<Metric> {
    let mut extra = Vec::new();
    for m in &metrics {
        let mut buckets = Vec::new();
        let mut sums = Vec::new();
        let mut counts = Vec::new();
        for dp in &m.data_points {
            let MetricValue::Histogram(h) = &dp.value else {
                continue;
            };
            // A histogram with no bounds is a single observation (the log-pipeline extractor builds
            // these per record), not a cumulative OTLP histogram; its per-record values would make
            // rate() meaningless.
            if h.boundaries.is_empty() {
                continue;
            }
            let mut cumulative = 0u64;
            for (i, c) in h.counts.iter().enumerate() {
                cumulative += c;
                let le = h.boundaries.get(i).copied().unwrap_or(f64::INFINITY);
                buckets.push(DataPoint {
                    timestamp_ns: dp.timestamp_ns,
                    value: MetricValue::Double(cumulative as f64),
                    labels: dp.labels.with("le", &le_label(le)),
                });
            }
            sums.push(DataPoint {
                timestamp_ns: dp.timestamp_ns,
                value: MetricValue::Double(h.sum),
                labels: dp.labels.clone(),
            });
            counts.push(DataPoint {
                timestamp_ns: dp.timestamp_ns,
                value: MetricValue::Double(h.count as f64),
                labels: dp.labels.clone(),
            });
        }
        for (suffix, data_points) in [("_bucket", buckets), ("_sum", sums), ("_count", counts)] {
            if !data_points.is_empty() {
                extra.push(derived(m, suffix, MetricKind::Sum, data_points));
            }
        }
    }
    metrics.append(&mut extra);
    metrics
}

fn validate_proto_metric(metric: &ProtoMetric) -> Result<()> {
    if metric.name.is_empty() {
        return Err(Error::Validation("Metric name cannot be empty".into()));
    }
    if metric.data.is_none() {
        return Err(Error::Validation(format!(
            "Metric {} has no data",
            metric.name
        )));
    }
    Ok(())
}

fn convert_metric(proto: ProtoMetric, resource_attributes: LabelSet) -> Result<Metric> {
    let (kind, data_points) = match proto.data {
        Some(Data::Gauge(gauge)) => (
            MetricKind::Gauge,
            convert_number_data_points(gauge.data_points)?,
        ),
        Some(Data::Sum(sum)) => (
            MetricKind::Sum,
            convert_number_data_points(sum.data_points)?,
        ),
        Some(Data::Histogram(hist)) => (
            MetricKind::Histogram,
            convert_histogram_data_points(hist.data_points)?,
        ),
        Some(Data::ExponentialHistogram(hist)) => (
            MetricKind::Histogram,
            convert_exponential_data_points(hist.data_points)?,
        ),
        Some(Data::Summary(summary)) => (
            MetricKind::Summary,
            convert_summary_data_points(summary.data_points)?,
        ),
        _ => {
            return Err(Error::Validation(format!(
                "Unsupported metric kind for {}",
                proto.name
            )))
        }
    };
    Ok(Metric {
        name: proto.name,
        description: proto.description,
        unit: proto.unit,
        kind,
        resource_attributes,
        data_points,
    })
}

fn convert_number_data_points(protos: Vec<ProtoNumberDataPoint>) -> Result<Vec<DataPoint>> {
    protos
        .into_iter()
        .filter(|proto| recorded(proto.flags))
        .filter_map(|proto| {
            let value = match proto.value? {
                number_data_point::Value::AsDouble(f) => MetricValue::Double(f),
                number_data_point::Value::AsInt(i) => MetricValue::Int(i),
            };
            Some(
                kv_labels(&proto.attributes)
                    .and_then(|labels| DataPoint::new(proto.time_unix_nano as i64, value, labels)),
            )
        })
        .collect()
}

fn convert_histogram_data_points(protos: Vec<ProtoHistogramDataPoint>) -> Result<Vec<DataPoint>> {
    protos
        .into_iter()
        .filter(|proto| recorded(proto.flags))
        .map(|proto| {
            let value = MetricValue::histogram(
                proto.count,
                proto.sum.unwrap_or(0.0),
                proto.min,
                proto.max,
                proto.explicit_bounds,
                proto.bucket_counts,
            );
            let labels = kv_labels(&proto.attributes)?;
            DataPoint::new(proto.time_unix_nano as i64, value, labels)
        })
        .collect()
}

fn convert_exponential_data_points(protos: Vec<ProtoExpDataPoint>) -> Result<Vec<DataPoint>> {
    protos
        .into_iter()
        .filter(|proto| recorded(proto.flags))
        .map(|proto| {
            let positive = proto.positive.unwrap_or_default();
            let negative = proto.negative.unwrap_or_default();
            let value = native_histogram_value(
                i64::from(proto.scale),
                proto.count,
                proto.sum.unwrap_or(0.0),
                proto.zero_count,
                ExpBuckets {
                    offset: i64::from(positive.offset),
                    counts: &positive.bucket_counts,
                },
                ExpBuckets {
                    offset: i64::from(negative.offset),
                    counts: &negative.bucket_counts,
                },
            )?;
            let labels = kv_labels(&proto.attributes)?;
            DataPoint::new(proto.time_unix_nano as i64, value, labels)
        })
        .collect()
}

fn convert_summary_data_points(protos: Vec<ProtoSummaryDataPoint>) -> Result<Vec<DataPoint>> {
    protos
        .into_iter()
        .filter(|proto| recorded(proto.flags))
        .map(|proto| {
            let quantiles = proto
                .quantile_values
                .into_iter()
                .map(|q| (q.quantile, q.value))
                .collect();
            let value = MetricValue::summary(proto.count, proto.sum, quantiles);
            let labels = kv_labels(&proto.attributes)?;
            DataPoint::new(proto.time_unix_nano as i64, value, labels)
        })
        .collect()
}

/// One OTLP/JSON data point; `None` when it carries no value.
fn json_dp_to_point(dp: &serde_json::Value, exponential: bool) -> Result<Option<DataPoint>> {
    let ts = parse_json_timestamp(dp.get("time_unix_nano").or(dp.get("timeUnixNano")))?;
    // Histogram data points carry count/sum/bucket_counts/explicit_bounds
    // (snake or camel keys); number points carry as_double/as_int.
    let value = if exponential {
        json_exp_value(dp)?
    } else if dp.get("bucket_counts").is_some() || dp.get("bucketCounts").is_some() {
        json_hist_value(dp)
    } else {
        let source = dp.get("value").unwrap_or(dp);
        let bad = |v: &serde_json::Value| Error::Validation(format!("invalid metric value {v}"));
        if let Some(v) = source.get("asInt").or_else(|| source.get("as_int")) {
            MetricValue::Int(json_i64(v).ok_or_else(|| bad(v))?)
        } else if let Some(v) = source.get("asDouble").or_else(|| source.get("as_double")) {
            // Proto3 JSON writes the non-finite values as strings.
            MetricValue::Double(json_f64(v).ok_or_else(|| bad(v))?)
        } else {
            return Ok(None);
        }
    };
    let labels = if let Some(attrs) = dp.get("attributes").and_then(|a| a.as_array()) {
        json_attrs_to_labels(attrs)?
    } else {
        LabelSet::default()
    };
    Ok(Some(DataPoint::new(ts, value, labels)?))
}

/// Builds a Histogram value from an OTLP/JSON histogram data point
/// (accepts snake_case and camelCase field names).
fn json_hist_value(dp: &serde_json::Value) -> MetricValue {
    let num_f64 = |v: &serde_json::Value| -> Option<f64> {
        v.as_f64()
            .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
    };
    let counts: Vec<u64> = dp
        .get("bucket_counts")
        .or(dp.get("bucketCounts"))
        .and_then(|v| v.as_array())
        .map(|a| {
            a.iter()
                .map(|c| {
                    c.as_u64()
                        .or_else(|| c.as_str().and_then(|s| s.parse().ok()))
                        .unwrap_or(0)
                })
                .collect()
        })
        .unwrap_or_default();
    let boundaries: Vec<f64> = dp
        .get("explicit_bounds")
        .or(dp.get("explicitBounds"))
        .and_then(|v| v.as_array())
        .map(|a| a.iter().filter_map(num_f64).collect())
        .unwrap_or_default();
    MetricValue::histogram(
        dp.get("count")
            .and_then(|c| {
                c.as_u64()
                    .or_else(|| c.as_str().and_then(|s| s.parse().ok()))
            })
            .unwrap_or_else(|| counts.iter().sum::<u64>()),
        dp.get("sum").and_then(num_f64).unwrap_or(0.0),
        dp.get("min").and_then(num_f64),
        dp.get("max").and_then(num_f64),
        boundaries,
        counts,
    )
}

/// OTLP bucket run: `counts[i]` is the count of OTLP bucket index `offset + i`.
struct ExpBuckets<'a> {
    offset: i64,
    counts: &'a [u64],
}

/// Builds a native histogram from OTLP exponential buckets the way Prometheus's OTLP translator
/// does: OTLP index `k` becomes Prometheus index `k + 1`, scales above 8 merge
/// `2^(scale - 8)` buckets, and scales below -4 are rejected.
fn native_histogram_value(
    scale: i64,
    count: u64,
    sum: f64,
    zero_count: u64,
    positive: ExpBuckets<'_>,
    negative: ExpBuckets<'_>,
) -> Result<MetricValue> {
    if scale < i64::from(EXP_SCHEMA_MIN) {
        return Err(Error::Validation(format!(
            "exponential histogram scale must be >= {EXP_SCHEMA_MIN}, was {scale}"
        )));
    }
    let scale_down = (scale - i64::from(EXP_SCHEMA_MAX)).clamp(0, 63) as u32;
    Ok(MetricValue::NativeHistogram(Box::new(
        NativeHistogramValue {
            count: count as f64,
            sum,
            schema: scale.min(i64::from(EXP_SCHEMA_MAX)) as i32,
            zero_threshold: PROM_ZERO_THRESHOLD,
            zero_count: zero_count as f64,
            positive: prom_buckets(positive, scale_down)?,
            negative: prom_buckets(negative, scale_down)?,
        },
    )))
}

fn prom_buckets(buckets: ExpBuckets<'_>, scale_down: u32) -> Result<Vec<(i32, f64)>> {
    let mut out: Vec<(i32, f64)> = Vec::new();
    for (i, &c) in buckets.counts.iter().enumerate() {
        if c == 0 {
            continue;
        }
        let index = (buckets.offset.saturating_add(i as i64) >> scale_down).saturating_add(1);
        let index = i32::try_from(index).map_err(|_| {
            Error::Validation("exponential histogram bucket index out of range".into())
        })?;
        match out.last_mut() {
            Some((last, n)) if *last == index => *n += c as f64,
            _ => out.push((index, c as f64)),
        }
    }
    Ok(out)
}

fn json_u64(v: &serde_json::Value) -> Option<u64> {
    v.as_u64()
        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
}

fn json_i64(v: &serde_json::Value) -> Option<i64> {
    v.as_i64()
        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
}

fn json_f64(v: &serde_json::Value) -> Option<f64> {
    v.as_f64()
        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
}

/// Builds a native histogram from an OTLP/JSON exponential histogram data point
/// (accepts snake_case and camelCase field names).
fn json_exp_value(dp: &serde_json::Value) -> Result<MetricValue> {
    let buckets = |v: Option<&serde_json::Value>| -> (i64, Vec<u64>) {
        let offset = v
            .and_then(|b| b.get("offset"))
            .and_then(json_i64)
            .unwrap_or(0);
        let counts = v
            .and_then(|b| b.get("bucketCounts").or_else(|| b.get("bucket_counts")))
            .and_then(|a| a.as_array())
            .map(|a| a.iter().map(|c| json_u64(c).unwrap_or(0)).collect())
            .unwrap_or_default();
        (offset, counts)
    };
    let (pos_offset, pos_counts) = buckets(dp.get("positive"));
    let (neg_offset, neg_counts) = buckets(dp.get("negative"));
    native_histogram_value(
        dp.get("scale").and_then(json_i64).unwrap_or(0),
        dp.get("count").and_then(json_u64).unwrap_or(0),
        dp.get("sum").and_then(json_f64).unwrap_or(0.0),
        dp.get("zeroCount")
            .or_else(|| dp.get("zero_count"))
            .and_then(json_u64)
            .unwrap_or(0),
        ExpBuckets {
            offset: pos_offset,
            counts: &pos_counts,
        },
        ExpBuckets {
            offset: neg_offset,
            counts: &neg_counts,
        },
    )
}
