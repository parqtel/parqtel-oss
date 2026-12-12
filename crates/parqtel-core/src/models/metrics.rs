use crate::error::{Error, Result};
use crate::models::labels::LabelSet;
use serde::{Deserialize, Serialize};

/// serde_json encodes non-finite floats as `null`; restore that value when
/// persisted metric payloads are read back.
fn deserialize_float_or_nan<'de, D>(deserializer: D) -> std::result::Result<f64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Option::<f64>::deserialize(deserializer)?.unwrap_or(f64::NAN))
}

fn deserialize_float_vec_or_nan<'de, D>(deserializer: D) -> std::result::Result<Vec<f64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Vec::<Option<f64>>::deserialize(deserializer)?
        .into_iter()
        .map(|value| value.unwrap_or(f64::NAN))
        .collect())
}

fn deserialize_quantiles_or_nan<'de, D>(
    deserializer: D,
) -> std::result::Result<Vec<(f64, f64)>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(
        Vec::<(Option<f64>, Option<f64>)>::deserialize(deserializer)?
            .into_iter()
            .map(|(quantile, value)| (quantile.unwrap_or(f64::NAN), value.unwrap_or(f64::NAN)))
            .collect(),
    )
}

/// Lossless JSON encoding for floats that may be non-finite: finite values are numbers, NaN and
/// ±Inf are the strings `"NaN"`, `"+Inf"`, `"-Inf"` (serde_json would write `null`, losing which).
/// `null` still reads as NaN.
mod lossless_f64 {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    #[derive(Serialize, Deserialize)]
    #[serde(untagged)]
    pub(super) enum Wire {
        Num(f64),
        Text(String),
        Null,
    }

    pub(super) fn to_wire(v: f64) -> Wire {
        if v.is_finite() {
            Wire::Num(v)
        } else if v.is_nan() {
            Wire::Text("NaN".into())
        } else if v > 0.0 {
            Wire::Text("+Inf".into())
        } else {
            Wire::Text("-Inf".into())
        }
    }

    pub(super) fn from_wire<E: serde::de::Error>(w: Wire) -> Result<f64, E> {
        match w {
            Wire::Num(v) => Ok(v),
            Wire::Null => Ok(f64::NAN),
            Wire::Text(t) => match t.as_str() {
                "NaN" => Ok(f64::NAN),
                "+Inf" | "Inf" => Ok(f64::INFINITY),
                "-Inf" => Ok(f64::NEG_INFINITY),
                other => Err(E::custom(format!("invalid float {other:?}"))),
            },
        }
    }

    pub fn serialize<S: Serializer>(v: &f64, s: S) -> Result<S::Ok, S::Error> {
        to_wire(*v).serialize(s)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<f64, D::Error> {
        from_wire(Wire::deserialize(d)?)
    }

    /// `(bucket index, count)` lists with the same count encoding.
    pub mod buckets {
        use super::{from_wire, to_wire, Wire};
        use serde::{Deserialize, Deserializer, Serializer};

        pub fn serialize<S: Serializer>(v: &[(i32, f64)], s: S) -> Result<S::Ok, S::Error> {
            s.collect_seq(v.iter().map(|(i, c)| (*i, to_wire(*c))))
        }

        pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<(i32, f64)>, D::Error> {
            Vec::<(i32, Wire)>::deserialize(d)?
                .into_iter()
                .map(|(i, w)| Ok((i, from_wire(w)?)))
                .collect()
        }
    }
}

/// Represents the kind of a metric as defined by OpenTelemetry.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize, Default)]
pub enum MetricKind {
    /// A gauge represents a single numerical value that can arbitrarily go up and down.
    #[default]
    Gauge,
    /// A sum represents the total of a property over time.
    Sum,
    /// A histogram represents a distribution of values.
    Histogram,
    /// A summary represents a distribution of values with quantiles.
    Summary,
}

/// Histogram bucket data.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HistogramValue {
    /// Number of samples.
    pub count: u64,
    /// Sum of all samples.
    #[serde(deserialize_with = "deserialize_float_or_nan")]
    pub sum: f64,
    /// Optional minimum value in the distribution.
    pub min: Option<f64>,
    /// Optional maximum value in the distribution.
    pub max: Option<f64>,
    /// Explicit bucket boundaries.
    #[serde(deserialize_with = "deserialize_float_vec_or_nan")]
    pub boundaries: Vec<f64>,
    /// Counts for each bucket defined by boundaries.
    pub counts: Vec<u64>,
}

/// Prometheus native histogram with exponential buckets (schema -4..=8).
///
/// Bucket `i` of the positive side covers `(base^(i-1), base^i]`, the negative side
/// `[-base^i, -base^(i-1))`, with `base = 2^(2^-schema)` (Prometheus convention; an OTLP
/// exponential bucket index is one less). Counts are floats: rates and sums of histograms are
/// fractional, and Prometheus float histograms carry them as such.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NativeHistogramValue {
    /// Number of observations.
    #[serde(with = "lossless_f64")]
    pub count: f64,
    /// Sum of observations.
    #[serde(with = "lossless_f64")]
    pub sum: f64,
    /// Resolution: each power of two is split into `2^schema` buckets.
    pub schema: i32,
    /// Observations with absolute value at most this fall in the zero bucket.
    #[serde(with = "lossless_f64")]
    pub zero_threshold: f64,
    /// Count of the zero bucket.
    #[serde(with = "lossless_f64")]
    pub zero_count: f64,
    /// `(bucket index, count)` of the populated positive buckets, index ascending.
    #[serde(with = "lossless_f64::buckets")]
    pub positive: Vec<(i32, f64)>,
    /// `(bucket index, count)` of the populated negative buckets, index ascending.
    #[serde(with = "lossless_f64::buckets")]
    pub negative: Vec<(i32, f64)>,
}

/// Summary quantile data.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SummaryValue {
    /// Number of samples.
    pub count: u64,
    /// Sum of all samples.
    #[serde(deserialize_with = "deserialize_float_or_nan")]
    pub sum: f64,
    /// Quantile values.
    #[serde(deserialize_with = "deserialize_quantiles_or_nan")]
    pub quantiles: Vec<(f64, f64)>,
}

/// The value of a single data point, varying by [MetricKind].
///
/// Histogram and summary payloads are boxed: they are an order of magnitude
/// larger than a number, and almost every point is a number. Inline, they made
/// every [`DataPoint`] 112 bytes; boxed, a point is 32. The serialised form is
/// unchanged - a boxed struct encodes exactly like the struct.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum MetricValue {
    /// A single floating point value (Gauge or Sum).
    Double(#[serde(deserialize_with = "deserialize_float_or_nan")] f64),
    /// A single integer value (Sum).
    Int(i64),
    /// Histogram bucket data.
    Histogram(Box<HistogramValue>),
    /// Summary quantile data.
    Summary(Box<SummaryValue>),
    /// Exponential native histogram.
    NativeHistogram(Box<NativeHistogramValue>),
}

impl MetricValue {
    /// Builds a histogram value.
    pub fn histogram(
        count: u64,
        sum: f64,
        min: Option<f64>,
        max: Option<f64>,
        boundaries: Vec<f64>,
        counts: Vec<u64>,
    ) -> Self {
        Self::Histogram(Box::new(HistogramValue {
            count,
            sum,
            min,
            max,
            boundaries,
            counts,
        }))
    }

    /// Builds a summary value.
    pub fn summary(count: u64, sum: f64, quantiles: Vec<(f64, f64)>) -> Self {
        Self::Summary(Box::new(SummaryValue {
            count,
            sum,
            quantiles,
        }))
    }
}

/// A single data point for a metric.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DataPoint {
    /// Nanosecond timestamp of the data point.
    pub timestamp_ns: i64,
    /// Value of the data point.
    pub value: MetricValue,
    /// Labels associated with this specific data point.
    pub labels: LabelSet,
}

impl DataPoint {
    /// Creates a new [DataPoint] and validates the timestamp.
    pub fn new(timestamp_ns: i64, value: MetricValue, labels: LabelSet) -> Result<Self> {
        if timestamp_ns <= 0 {
            return Err(Error::Validation(
                "Data point timestamp must be greater than zero".into(),
            ));
        }
        Ok(Self {
            timestamp_ns,
            value,
            labels,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct Metric {
    /// Unique name of the metric.
    pub name: String,
    /// Description of the metric.
    pub description: String,
    /// Unit of measure.
    pub unit: String,
    /// Kind of the metric.
    pub kind: MetricKind,
    /// Attributes of the resource that produced this metric (e.g. service.name).
    pub resource_attributes: LabelSet,
    /// List of data points for this metric.
    pub data_points: Vec<DataPoint>,
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::*;

    #[test]
    fn test_data_point_valid() {
        let dp = DataPoint::new(100, MetricValue::Double(42.0), LabelSet::default());
        assert!(dp.is_ok());
    }

    #[test]
    fn test_data_point_zero_timestamp_invalid() {
        let dp = DataPoint::new(0, MetricValue::Double(1.0), LabelSet::default());
        assert!(dp.is_err());
    }

    #[test]
    fn test_data_point_negative_timestamp_invalid() {
        let dp = DataPoint::new(-1, MetricValue::Int(1), LabelSet::default());
        assert!(dp.is_err());
    }

    #[test]
    fn test_metric_kind_default() {
        assert_eq!(MetricKind::default(), MetricKind::Gauge);
    }

    #[test]
    fn test_metric_value_serialization() {
        let values = vec![
            MetricValue::Double(3.15),
            MetricValue::Int(42),
            MetricValue::histogram(
                10,
                100.0,
                Some(1.0),
                Some(20.0),
                vec![5.0, 10.0],
                vec![3, 5, 2],
            ),
            MetricValue::summary(5, 50.0, vec![(0.5, 10.0), (0.99, 20.0)]),
        ];
        for v in values {
            let json = serde_json::to_string(&v).unwrap();
            let decoded: MetricValue = serde_json::from_str(&json).unwrap();
            assert_eq!(v, decoded);
        }
    }

    #[test]
    fn non_finite_metric_values_round_trip_through_json_null() {
        let value = MetricValue::Double(f64::NAN);
        let json = serde_json::to_string(&value).unwrap();
        let decoded: MetricValue = serde_json::from_str(&json).unwrap();
        assert!(matches!(decoded, MetricValue::Double(value) if value.is_nan()));

        let summary = MetricValue::summary(1, f64::NAN, vec![(0.5, f64::NAN)]);
        let json = serde_json::to_string(&summary).unwrap();
        let decoded: MetricValue = serde_json::from_str(&json).unwrap();
        let MetricValue::Summary(decoded) = decoded else {
            panic!("expected summary");
        };
        assert!(decoded.sum.is_nan());
        assert!(decoded.quantiles[0].1.is_nan());

        let histogram = MetricValue::histogram(1, f64::NAN, None, None, vec![f64::NAN], vec![1]);
        let json = serde_json::to_string(&histogram).unwrap();
        let decoded: MetricValue = serde_json::from_str(&json).unwrap();
        let MetricValue::Histogram(decoded) = decoded else {
            panic!("expected histogram");
        };
        assert!(decoded.sum.is_nan());
        assert!(decoded.boundaries[0].is_nan());
    }

    #[test]
    fn native_histogram_round_trips_non_finite_values_and_negative_indices() {
        // Stored in the value_complex JSON column and the WAL. Upstream fixtures carry sum:Inf,
        // z_bucket:Inf and NaN bucket counts; each must come back as itself, not as NaN or an error.
        let v = NativeHistogramValue {
            count: f64::INFINITY,
            sum: f64::NEG_INFINITY,
            schema: -1,
            zero_threshold: 0.001,
            zero_count: f64::INFINITY,
            positive: vec![(-2, 1.5), (3, f64::NAN)],
            negative: vec![(0, f64::NEG_INFINITY)],
        };
        let json = serde_json::to_string(&MetricValue::NativeHistogram(Box::new(v))).unwrap();
        let MetricValue::NativeHistogram(back) = serde_json::from_str(&json).unwrap() else {
            panic!("expected native histogram");
        };
        assert_eq!(
            (
                back.count,
                back.sum,
                back.schema,
                back.zero_threshold,
                back.zero_count
            ),
            (f64::INFINITY, f64::NEG_INFINITY, -1, 0.001, f64::INFINITY)
        );
        assert_eq!(back.positive[0], (-2, 1.5));
        assert!(back.positive[1].0 == 3 && back.positive[1].1.is_nan());
        assert_eq!(back.negative, vec![(0, f64::NEG_INFINITY)]);
    }
}

#[cfg(test)]
mod layout_tests {
    use super::*;

    /// Points are held by the million in buffers and writers; this is the size
    /// that keeps them cheap. A new inline variant would silently undo it.
    #[test]
    fn data_point_stays_small() {
        assert!(std::mem::size_of::<MetricValue>() <= 16);
        assert!(std::mem::size_of::<DataPoint>() <= 32);
    }

    /// WAL records written by earlier builds hold the struct-variant encoding.
    #[test]
    fn serialised_form_matches_the_struct_variant_encoding() {
        let v = MetricValue::histogram(3, 1.5, None, Some(2.0), vec![1.0], vec![1, 2]);
        let json = serde_json::to_string(&v).unwrap_or_default();
        assert_eq!(
            json,
            r#"{"Histogram":{"count":3,"sum":1.5,"min":null,"max":2.0,"boundaries":[1.0],"counts":[1,2]}}"#
        );
        let back: MetricValue = serde_json::from_str(&json).unwrap_or(MetricValue::Int(0));
        assert_eq!(back, v);
        let s = MetricValue::summary(2, 3.0, vec![(0.5, 1.0)]);
        assert_eq!(
            serde_json::to_string(&s).unwrap_or_default(),
            r#"{"Summary":{"count":2,"sum":3.0,"quantiles":[[0.5,1.0]]}}"#
        );
    }
}
