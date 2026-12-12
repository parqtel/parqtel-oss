//! Canonical form of a Prometheus HTTP API response, and the comparison rule.
//!
//! Series are keyed by sorted label pairs; float values use rel 1e-9 / abs 1e-12;
//! NaN equals NaN; series order matters only when `ordered` (sort*, sort_by_label*).

use anyhow::{anyhow, bail, Result};
use serde_json::Value;

const REL: f64 = 1e-9;
const ABS: f64 = 1e-12;

#[derive(Debug, Clone)]
pub struct Series {
    pub labels: Vec<(String, String)>,
    pub points: Vec<(f64, f64)>,
}

#[derive(Debug, Clone)]
pub struct Norm {
    pub status: String,
    pub error_type: Option<String>,
    pub result_type: Option<String>,
    pub series: Vec<Series>,
}

fn pair(v: &Value) -> Result<(f64, f64)> {
    let a = v.as_array().ok_or_else(|| anyhow!("sample is not an array"))?;
    let ts = a.first().and_then(Value::as_f64).ok_or_else(|| anyhow!("bad timestamp"))?;
    let s = a.get(1).and_then(Value::as_str).ok_or_else(|| anyhow!("bad value"))?;
    // Rust's f64 parser accepts "NaN", "+Inf" and "-Inf" case-insensitively.
    Ok((ts, s.parse::<f64>().map_err(|e| anyhow!("value {s:?}: {e}"))?))
}

pub fn normalise(resp: &Value, ordered: bool) -> Result<Norm> {
    let status = resp["status"].as_str().ok_or_else(|| anyhow!("no status"))?.to_string();
    if status != "success" {
        return Ok(Norm {
            status,
            error_type: resp["errorType"].as_str().map(str::to_string),
            result_type: None,
            series: vec![],
        });
    }
    let data = &resp["data"];
    let rt = data["resultType"].as_str().ok_or_else(|| anyhow!("no resultType"))?;
    let res = &data["result"];
    let mut series = Vec::new();
    match rt {
        "vector" | "matrix" => {
            for item in res.as_array().ok_or_else(|| anyhow!("result is not an array"))? {
                let mut labels: Vec<(String, String)> = item["metric"]
                    .as_object()
                    .ok_or_else(|| anyhow!("no metric"))?
                    .iter()
                    .map(|(k, v)| (k.clone(), v.as_str().unwrap_or_default().to_string()))
                    .collect();
                labels.sort();
                let points = if rt == "vector" {
                    vec![pair(&item["value"])?]
                } else {
                    item["values"].as_array().ok_or_else(|| anyhow!("no values"))?.iter().map(pair).collect::<Result<_>>()?
                };
                series.push(Series { labels, points });
            }
        }
        "scalar" => series.push(Series { labels: vec![], points: vec![pair(res)?] }),
        "string" => {
            let a = res.as_array().ok_or_else(|| anyhow!("bad string result"))?;
            let ts = a.first().and_then(Value::as_f64).unwrap_or_default();
            let s = a.get(1).and_then(Value::as_str).unwrap_or_default();
            series.push(Series { labels: vec![("__string__".into(), s.into())], points: vec![(ts, 0.0)] });
        }
        other => bail!("unsupported resultType {other}"),
    }
    if !ordered {
        series.sort_by(|a, b| a.labels.cmp(&b.labels));
    }
    Ok(Norm { status, error_type: None, result_type: Some(rt.to_string()), series })
}

pub fn float_eq(a: f64, b: f64) -> bool {
    if a.is_nan() || b.is_nan() {
        return a.is_nan() && b.is_nan();
    }
    if a.is_infinite() || b.is_infinite() {
        return a == b;
    }
    let d = (a - b).abs();
    d <= ABS || d <= REL * a.abs().max(b.abs())
}

/// Upstream promqltest value check (util/almost.Equal with test.go `defaultEpsilon` 1e-6): relative
/// to the sum of magnitudes, NaN equals NaN.
pub fn almost_eq(a: f64, b: f64) -> bool {
    const EPSILON: f64 = 1e-6;
    if a.is_nan() && b.is_nan() || a == b {
        return true;
    }
    let abs_sum = a.abs() + b.abs();
    let diff = (a - b).abs();
    if a == 0.0 || b == 0.0 || abs_sum < f64::MIN_POSITIVE {
        return diff < EPSILON * f64::MIN_POSITIVE;
    }
    diff / abs_sum.min(f64::MAX) < EPSILON
}

/// `Ok(())` when equal, else a short reason naming the first difference.
pub fn compare(want: &Norm, got: &Norm) -> Result<(), String> {
    compare_with(want, got, float_eq)
}

/// [`compare`] with a caller-chosen value equality; timestamps still use [`float_eq`].
pub fn compare_with(want: &Norm, got: &Norm, value_eq: fn(f64, f64) -> bool) -> Result<(), String> {
    if want.status != got.status {
        return Err(format!("status: want {} got {}", want.status, got.status));
    }
    if want.status != "success" {
        return if want.error_type == got.error_type {
            Ok(())
        } else {
            Err(format!("errorType: want {:?} got {:?}", want.error_type, got.error_type))
        };
    }
    if want.result_type != got.result_type {
        return Err(format!("resultType: want {:?} got {:?}", want.result_type, got.result_type));
    }
    if want.series.len() != got.series.len() {
        return Err(format!("series count: want {} got {}", want.series.len(), got.series.len()));
    }
    for (i, (w, g)) in want.series.iter().zip(&got.series).enumerate() {
        if w.labels != g.labels {
            return Err(format!("series {i} labels: want {:?} got {:?}", w.labels, g.labels));
        }
        if w.points.len() != g.points.len() {
            return Err(format!("series {:?}: want {} points got {}", w.labels, w.points.len(), g.points.len()));
        }
        for (j, ((wt, wv), (gt, gv))) in w.points.iter().zip(&g.points).enumerate() {
            if !float_eq(*wt, *gt) || !value_eq(*wv, *gv) {
                return Err(format!("series {:?} point {j}: want ({wt}, {wv}) got ({gt}, {gv})", w.labels));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod ordered_tests {
    use super::*;
    use serde_json::json;

    /// `expect ordered` keeps the server's series order: a reversed vector must not compare equal to the
    /// expected order, while the unordered comparison sorts both sides and accepts it.
    #[test]
    fn ordered_comparison_rejects_a_reversed_vector() {
        // Each job keeps its own value; only the position in the response changes.
        let resp = |first: (&str, &str), second: (&str, &str)| json!({"status": "success", "data": {"resultType": "vector", "result": [
            {"metric": {"job": first.0}, "value": [1, first.1]},
            {"metric": {"job": second.0}, "value": [1, second.1]}
        ]}});
        let in_order = resp(("a", "1"), ("b", "2"));
        let reversed = resp(("b", "2"), ("a", "1"));
        let want_ordered = normalise(&in_order, true).unwrap();
        let got_reversed = normalise(&reversed, true).unwrap();
        assert!(compare(&want_ordered, &got_reversed).is_err(), "reversed order must fail under ordered");
        let want_unordered = normalise(&in_order, false).unwrap();
        let got_unordered = normalise(&reversed, false).unwrap();
        assert!(compare(&want_unordered, &got_unordered).is_ok(), "unordered comparison sorts both sides");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn vec_resp(items: Value) -> Value {
        json!({"status":"success","data":{"resultType":"vector","result":items}})
    }
    fn n(v: &Value, ordered: bool) -> Norm {
        normalise(v, ordered).unwrap()
    }

    #[test]
    fn order_labels_and_nan_are_normalised() {
        let a = vec_resp(json!([
            {"metric":{"b":"2","a":"1"},"value":[1,"NaN"]},
            {"metric":{"a":"0"},"value":[1,"+Inf"]}
        ]));
        let b = vec_resp(json!([
            {"metric":{"a":"0"},"value":[1,"+Inf"]},
            {"metric":{"a":"1","b":"2"},"value":[1,"NaN"]}
        ]));
        assert!(compare(&n(&a, false), &n(&b, false)).is_ok());
        assert!(compare(&n(&a, true), &n(&b, true)).is_err(), "sort* keeps order");
    }

    #[test]
    fn tolerance_boundaries() {
        assert!(float_eq(1.0, 1.0 + 5e-10));
        assert!(!float_eq(1.0, 1.0 + 5e-9));
        assert!(float_eq(0.0, 5e-13));
        assert!(!float_eq(0.0, 5e-12));
        assert!(!float_eq(f64::INFINITY, f64::NEG_INFINITY));
        assert!(!float_eq(f64::NAN, 0.0));
        // Upstream almost.Equal: 1.189207 vs 1.189207115 is within 1e-6 of the magnitude sum.
        assert!(almost_eq(1.189207, 1.189207115002721));
        assert!(!almost_eq(1.0, 1.00001));
        assert!(almost_eq(f64::NAN, f64::NAN));
        assert!(!almost_eq(0.0, 1e-300));
    }

    #[test]
    fn errors_compare_by_type_only() {
        let e = |t: &str, m: &str| json!({"status":"error","errorType":t,"error":m});
        assert!(compare(&n(&e("bad_data", "x"), false), &n(&e("bad_data", "y"), false)).is_ok());
        assert!(compare(&n(&e("bad_data", "x"), false), &n(&e("execution", "x"), false)).is_err());
    }
}
