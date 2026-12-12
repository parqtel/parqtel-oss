//! Prometheus remote-write receiver.
//!
//! One route (`POST /api/v1/write`) accepts the standard snappy-compressed
//! protobuf `WriteRequest`. Samples and native histograms are consumed; metadata is ignored.

use crate::state::AppState;
use axum::{
    body::Bytes,
    extract::State,
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use parqtel_core::{DataPoint, LabelSet, Metric, MetricKind, MetricValue, NativeHistogramValue};
use prost::Message;
use serde_json::json;

/// Prometheus exponential schema range.
const EXP_SCHEMA_MIN: i32 = -4;
const EXP_SCHEMA_MAX: i32 = 8;
/// Schema marking a histogram with explicit custom bucket bounds.
const CUSTOM_BUCKETS_SCHEMA: i32 = -53;

#[derive(Clone, PartialEq, Message)]
pub struct WriteRequest {
    #[prost(message, repeated, tag = "1")]
    pub timeseries: Vec<TimeSeries>,
}

#[derive(Clone, PartialEq, Message)]
pub struct TimeSeries {
    #[prost(message, repeated, tag = "1")]
    pub labels: Vec<Label>,
    #[prost(message, repeated, tag = "2")]
    pub samples: Vec<Sample>,
    #[prost(message, repeated, tag = "4")]
    pub histograms: Vec<Histogram>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Label {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(string, tag = "2")]
    pub value: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct Sample {
    #[prost(double, tag = "1")]
    pub value: f64,
    #[prost(int64, tag = "2")]
    pub timestamp: i64,
}

/// Prometheus `prompb.Histogram`. `reset_hint` is decoded but not used: counter reset
/// hints are out of scope.
#[derive(Clone, PartialEq, Message)]
pub struct Histogram {
    #[prost(oneof = "histogram::Count", tags = "1, 2")]
    pub count: Option<histogram::Count>,
    #[prost(double, tag = "3")]
    pub sum: f64,
    #[prost(sint32, tag = "4")]
    pub schema: i32,
    #[prost(double, tag = "5")]
    pub zero_threshold: f64,
    #[prost(oneof = "histogram::ZeroCount", tags = "6, 7")]
    pub zero_count: Option<histogram::ZeroCount>,
    #[prost(message, repeated, tag = "8")]
    pub negative_spans: Vec<BucketSpan>,
    #[prost(sint64, repeated, tag = "9")]
    pub negative_deltas: Vec<i64>,
    #[prost(double, repeated, tag = "10")]
    pub negative_counts: Vec<f64>,
    #[prost(message, repeated, tag = "11")]
    pub positive_spans: Vec<BucketSpan>,
    #[prost(sint64, repeated, tag = "12")]
    pub positive_deltas: Vec<i64>,
    #[prost(double, repeated, tag = "13")]
    pub positive_counts: Vec<f64>,
    #[prost(int32, tag = "14")]
    pub reset_hint: i32,
    #[prost(int64, tag = "15")]
    pub timestamp: i64,
    #[prost(double, repeated, tag = "16")]
    pub custom_values: Vec<f64>,
}

pub mod histogram {
    #[derive(Clone, Copy, PartialEq, ::prost::Oneof)]
    pub enum Count {
        #[prost(uint64, tag = "1")]
        CountInt(u64),
        #[prost(double, tag = "2")]
        CountFloat(f64),
    }

    #[derive(Clone, Copy, PartialEq, ::prost::Oneof)]
    pub enum ZeroCount {
        #[prost(uint64, tag = "6")]
        ZeroCountInt(u64),
        #[prost(double, tag = "7")]
        ZeroCountFloat(f64),
    }
}

/// A run of `length` consecutive buckets. `offset` is absolute for the first span and a gap
/// from the end of the previous span for the rest.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct BucketSpan {
    #[prost(sint32, tag = "1")]
    pub offset: i32,
    #[prost(uint32, tag = "2")]
    pub length: u32,
}

pub async fn remote_write(
    State(state): State<AppState>,
    headers: axum::http::HeaderMap,
    body: Bytes,
) -> Response {
    let encoding = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("snappy");
    if !encoding.eq_ignore_ascii_case("snappy") {
        return (
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            Json(json!({"status": "error", "error": "Content-Encoding must be snappy"})),
        )
            .into_response();
    }
    let decoded = match snap::raw::Decoder::new().decompress_vec(&body) {
        Ok(decoded) => decoded,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"status": "error", "error": format!("snappy decode failed: {e}")})),
            )
                .into_response()
        }
    };
    let request = match WriteRequest::decode(decoded.as_slice()) {
        Ok(request) => request,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"status": "error", "error": format!("protobuf decode failed: {e}")})),
            )
                .into_response()
        }
    };

    let mut metrics = Vec::with_capacity(request.timeseries.len());
    let mut points = 0u64;
    for series in request.timeseries {
        let mut name = None;
        let mut labels = Vec::with_capacity(series.labels.len());
        for label in series.labels {
            if label.name == "__name__" {
                name = Some(label.value);
            } else {
                labels.push((label.name, label.value));
            }
        }
        let Some(name) = name else {
            continue;
        };
        let labels = match LabelSet::try_from_iter(labels) {
            Ok(labels) => labels,
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"status": "error", "error": e.to_string()})),
                )
                    .into_response()
            }
        };
        let data_points: Vec<DataPoint> = series
            .samples
            .into_iter()
            .map(|sample| DataPoint {
                timestamp_ns: sample.timestamp.saturating_mul(1_000_000),
                value: MetricValue::Double(sample.value),
                labels: labels.clone(),
            })
            .collect();
        let mut histogram_points = Vec::with_capacity(series.histograms.len());
        for histogram in series.histograms {
            let timestamp_ns = histogram.timestamp.saturating_mul(1_000_000);
            let value = match histogram_value(histogram) {
                Ok(value) => value,
                Err(e) => {
                    return (
                        StatusCode::BAD_REQUEST,
                        Json(json!({"status": "error", "error": e})),
                    )
                        .into_response()
                }
            };
            histogram_points.push(DataPoint {
                timestamp_ns,
                value,
                labels: labels.clone(),
            });
        }
        points += (data_points.len() + histogram_points.len()) as u64;
        if !data_points.is_empty() {
            metrics.push(Metric {
                name: name.clone(),
                description: String::new(),
                unit: String::new(),
                kind: MetricKind::Gauge,
                resource_attributes: LabelSet::default(),
                data_points,
            });
        }
        if !histogram_points.is_empty() {
            metrics.push(Metric {
                name,
                description: String::new(),
                unit: String::new(),
                kind: MetricKind::Histogram,
                resource_attributes: LabelSet::default(),
                data_points: histogram_points,
            });
        }
    }

    match state.inner.ingestion_service.ingest_metrics(metrics).await {
        Ok(_) => (StatusCode::OK, Json(json!({"ingested": points}))).into_response(),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({"status": "error", "error": e.to_string()})),
        )
            .into_response(),
    }
}

/// Converts a remote-write histogram: schema -53 becomes an explicit-bounds histogram, the
/// exponential schemas become a native histogram.
fn histogram_value(h: Histogram) -> Result<MetricValue, String> {
    if h.schema == CUSTOM_BUCKETS_SCHEMA {
        custom_buckets_value(h)
    } else if (EXP_SCHEMA_MIN..=EXP_SCHEMA_MAX).contains(&h.schema) {
        exponential_value(&h)
    } else {
        Err(format!("unsupported native histogram schema {}", h.schema))
    }
}

fn exponential_value(h: &Histogram) -> Result<MetricValue, String> {
    let zero_count = zero_count_f64(h.zero_count);
    Ok(MetricValue::NativeHistogram(Box::new(
        NativeHistogramValue {
            count: count_f64(h.count),
            sum: h.sum,
            schema: h.schema,
            zero_threshold: h.zero_threshold,
            zero_count,
            positive: populated(side_buckets(
                &h.positive_spans,
                &h.positive_deltas,
                &h.positive_counts,
            )?),
            negative: populated(side_buckets(
                &h.negative_spans,
                &h.negative_deltas,
                &h.negative_counts,
            )?),
        },
    )))
}

/// Custom bucket `i` holds observations up to `custom_values[i]`, with index `len` the +Inf
/// bucket. Counts must be whole numbers because the explicit-bounds path stores `u64`.
fn custom_buckets_value(h: Histogram) -> Result<MetricValue, String> {
    if !h.negative_spans.is_empty()
        || !h.negative_deltas.is_empty()
        || !h.negative_counts.is_empty()
    {
        return Err("custom-bucket histogram must not have negative buckets".into());
    }
    if zero_count_f64(h.zero_count) != 0.0 {
        return Err("custom-bucket histogram must have zero count of 0".into());
    }
    let buckets = side_buckets(&h.positive_spans, &h.positive_deltas, &h.positive_counts)?;
    let mut counts = vec![0u64; h.custom_values.len() + 1];
    for (index, count) in buckets {
        let slot = usize::try_from(index)
            .ok()
            .and_then(|i| counts.get_mut(i))
            .ok_or_else(|| format!("custom-bucket index {index} is out of range"))?;
        *slot = whole_count(count)?;
    }
    Ok(MetricValue::histogram(
        whole_count(count_f64(h.count))?,
        h.sum,
        None,
        None,
        h.custom_values,
        counts,
    ))
}

/// Expands one side of a native histogram into `(Prometheus bucket index, count)` pairs,
/// zero counts included. Values come from the absolute `counts` when present, else from the
/// cumulative `deltas`.
fn side_buckets(
    spans: &[BucketSpan],
    deltas: &[i64],
    counts: &[f64],
) -> Result<Vec<(i32, f64)>, String> {
    let values: Vec<f64> = if counts.is_empty() {
        let mut running = 0i64;
        deltas
            .iter()
            .map(|delta| {
                running = running
                    .checked_add(*delta)
                    .ok_or_else(|| "histogram bucket count overflows".to_string())?;
                Ok(running as f64)
            })
            .collect::<Result<_, String>>()?
    } else {
        counts.to_vec()
    };

    let mut out = Vec::with_capacity(values.len());
    let mut index = 0i64;
    let mut pos = 0usize;
    for span in spans {
        index += i64::from(span.offset);
        for _ in 0..span.length {
            let value = *values
                .get(pos)
                .ok_or_else(|| "histogram spans cover more buckets than provided".to_string())?;
            let bucket = i32::try_from(index)
                .map_err(|_| "histogram bucket index out of range".to_string())?;
            out.push((bucket, value));
            pos += 1;
            index += 1;
        }
    }
    if pos != values.len() {
        return Err("histogram spans cover fewer buckets than provided".into());
    }
    Ok(out)
}

fn populated(buckets: Vec<(i32, f64)>) -> Vec<(i32, f64)> {
    buckets.into_iter().filter(|(_, c)| *c != 0.0).collect()
}

fn count_f64(count: Option<histogram::Count>) -> f64 {
    match count {
        Some(histogram::Count::CountInt(n)) => n as f64,
        Some(histogram::Count::CountFloat(f)) => f,
        None => 0.0,
    }
}

fn zero_count_f64(count: Option<histogram::ZeroCount>) -> f64 {
    match count {
        Some(histogram::ZeroCount::ZeroCountInt(n)) => n as f64,
        Some(histogram::ZeroCount::ZeroCountFloat(f)) => f,
        None => 0.0,
    }
}

fn whole_count(value: f64) -> Result<u64, String> {
    if value >= 0.0 && value.fract() == 0.0 && value < u64::MAX as f64 {
        Ok(value as u64)
    } else {
        Err(format!(
            "custom-bucket histogram counts must be whole non-negative numbers, got {value}"
        ))
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::*;

    /// Prometheus encodes a stale marker as a NaN with payload 0x...02 and sends NaN and +Inf as
    /// ordinary doubles. The decode must keep each bit pattern: a stale marker that loses its
    /// payload reads as a plain NaN, and the stale semantics are gone.
    #[test]
    fn non_finite_and_stale_marker_bits_survive_decode() {
        let stale = f64::from_bits(0x7ff0_0000_0000_0002);
        let request = WriteRequest {
            timeseries: vec![TimeSeries {
                labels: vec![Label {
                    name: "__name__".into(),
                    value: "m".into(),
                }],
                samples: vec![
                    Sample {
                        value: stale,
                        timestamp: 1,
                    },
                    Sample {
                        value: f64::NAN,
                        timestamp: 2,
                    },
                    Sample {
                        value: f64::INFINITY,
                        timestamp: 3,
                    },
                ],
                histograms: vec![],
            }],
        };
        let bytes = prost::Message::encode_to_vec(&request);
        let decoded = WriteRequest::decode(bytes.as_slice()).unwrap();
        let v: Vec<u64> = decoded.timeseries[0]
            .samples
            .iter()
            .map(|s| s.value.to_bits())
            .collect();
        assert_eq!(v[0], 0x7ff0_0000_0000_0002, "stale marker payload lost");
        assert!(f64::from_bits(v[1]).is_nan());
        assert_eq!(f64::from_bits(v[2]), f64::INFINITY);
    }

    #[test]
    fn write_request_round_trips_through_snappy() {
        let request = WriteRequest {
            timeseries: vec![TimeSeries {
                labels: vec![
                    Label {
                        name: "__name__".into(),
                        value: "http_requests_total".into(),
                    },
                    Label {
                        name: "job".into(),
                        value: "api".into(),
                    },
                ],
                samples: vec![Sample {
                    value: 7.0,
                    timestamp: 1_700_000_000_000,
                }],
                histograms: vec![],
            }],
        };
        let encoded = request.encode_to_vec();
        let compressed = snap::raw::Encoder::new().compress_vec(&encoded).unwrap();
        let decoded = WriteRequest::decode(
            snap::raw::Decoder::new()
                .decompress_vec(&compressed)
                .unwrap()
                .as_slice(),
        )
        .unwrap();
        assert_eq!(decoded.timeseries[0].labels[0].value, "http_requests_total");
        assert_eq!(decoded.timeseries[0].samples[0].value, 7.0);
    }

    /// Positive spans `[-2, -1]` (offset -2, length 2) and `[3]` (gap 3 from index 0), deltas
    /// 5, -2, 1 give counts 5, 3, 4. The negative side uses absolute float counts.
    #[test]
    fn exponential_histogram_decodes_spans_deltas_and_float_counts() {
        let h = Histogram {
            count: Some(histogram::Count::CountInt(12)),
            sum: 20.0,
            schema: 2,
            zero_threshold: 0.001,
            zero_count: Some(histogram::ZeroCount::ZeroCountInt(1)),
            negative_spans: vec![BucketSpan {
                offset: 1,
                length: 1,
            }],
            negative_deltas: vec![],
            negative_counts: vec![0.75],
            positive_spans: vec![
                BucketSpan {
                    offset: -2,
                    length: 2,
                },
                BucketSpan {
                    offset: 3,
                    length: 1,
                },
            ],
            positive_deltas: vec![5, -2, 1],
            positive_counts: vec![],
            reset_hint: 0,
            timestamp: 1,
            custom_values: vec![],
        };
        let bytes = h.encode_to_vec();
        let h = Histogram::decode(bytes.as_slice()).unwrap();
        let MetricValue::NativeHistogram(v) = histogram_value(h).unwrap() else {
            panic!("expected native histogram");
        };
        assert_eq!(v.count, 12.0);
        assert_eq!(v.schema, 2);
        assert_eq!(v.zero_count, 1.0);
        assert_eq!(v.zero_threshold, 0.001);
        assert_eq!(v.positive, vec![(-2, 5.0), (-1, 3.0), (3, 4.0)]);
        assert_eq!(v.negative, vec![(1, 0.75)]);
    }

    #[test]
    fn custom_bucket_histogram_becomes_explicit_bounds() {
        let h = Histogram {
            count: Some(histogram::Count::CountInt(5)),
            sum: 7.0,
            schema: CUSTOM_BUCKETS_SCHEMA,
            zero_threshold: 0.0,
            zero_count: None,
            negative_spans: vec![],
            negative_deltas: vec![],
            negative_counts: vec![],
            positive_spans: vec![BucketSpan {
                offset: 1,
                length: 2,
            }],
            positive_deltas: vec![1, 3],
            positive_counts: vec![],
            reset_hint: 0,
            timestamp: 1,
            custom_values: vec![1.0, 5.0],
        };
        let bytes = h.encode_to_vec();
        let h = Histogram::decode(bytes.as_slice()).unwrap();
        let MetricValue::Histogram(v) = histogram_value(h).unwrap() else {
            panic!("expected explicit-bounds histogram");
        };
        assert_eq!(v.count, 5);
        assert_eq!(v.sum, 7.0);
        assert_eq!(v.boundaries, vec![1.0, 5.0]);
        assert_eq!(v.counts, vec![0, 1, 4]);
    }
}
