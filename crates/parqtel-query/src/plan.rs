use crate::matcher::LabelMatcher;
use parqtel_core::{Error, Result};

/// A validated, normalized representation of a metrics query.
#[derive(Debug)]
pub struct QueryPlan {
    pub metric_name: String,
    pub matchers: Vec<LabelMatcher>,
    pub start_ns: i64,
    pub end_ns: i64,
    pub step_ns: Option<i64>,
    pub max_series: usize,
    pub max_samples_per_series: usize,
    pub aggregation: Option<AggregationOp>,
    pub quantile: Option<f64>,
    /// `topk`/`bottomk` N parameter.
    pub topk_n: Option<usize>,
    /// `by (label, ...)` grouping labels. Empty = no grouping.
    pub group_by: Vec<String>,
    /// `without (label, ...)` exclusion labels.
    pub group_without: Vec<String>,
    /// `label_replace` parameters: (dst_label, replacement, src_label, regex).
    pub label_replace: Option<(String, String, String, String)>,
    /// Scalar parameter for `round(metric, to_nearest)`.
    pub scalar_param: Option<f64>,
    /// Clamp bounds: (min, max).
    pub clamp: Option<(Option<f64>, Option<f64>)>,
    /// Range-selector duration from `[5m]` (nanoseconds). Windowed
    /// functions (rate/increase/delta/irate) evaluate per-step windows of
    /// this length; None falls back to the query range (legacy behaviour
    /// for callers that never parsed a selector).
    pub range_ns: Option<i64>,
}

/// All supported aggregation / transform operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregationOp {
    // ── Range aggregations ────────────────────────────────────────────────────
    Avg,
    Sum,
    Min,
    Max,
    Count,
    Stddev,
    Stdvar,
    // ── Range functions ───────────────────────────────────────────────────────
    Rate,
    Irate,
    Increase,
    Delta,
    // ── Histogram ─────────────────────────────────────────────────────────────
    HistogramQuantile,
    // ── Instant transforms (per-sample, applied after windowing) ─────────────
    Abs,
    Ceil,
    Floor,
    Round,
    ClampMin,
    ClampMax,
    // ── Ranking (applied to result-set after all per-series aggregation) ──────
    TopK,
    BottomK,
    // ── Label manipulation ────────────────────────────────────────────────────
    LabelReplace,
}

/// The step a range query over `[start_ns, end_ns)` is evaluated at: the
/// requested step, widened so the query yields at most `max_points` points per
/// series. A step longer than the range is clamped to it (one evaluation at
/// `start` either way), which also keeps `ts += step` from overflowing.
pub fn bounded_step(
    start_ns: i64,
    end_ns: i64,
    requested_ns: i64,
    max_points: usize,
) -> Result<i64> {
    if requested_ns <= 0 {
        return Err(Error::Validation(
            "Step size must be greater than zero".into(),
        ));
    }
    if max_points == 0 {
        return Err(Error::Validation(
            "Point limit must be greater than zero".into(),
        ));
    }
    let span = end_ns
        .checked_sub(start_ns)
        .filter(|span| *span > 0)
        .ok_or_else(|| Error::Validation("Start time must be before end time".into()))?;
    let max_points = i64::try_from(max_points).unwrap_or(i64::MAX);
    // ceil(span / max_points) without overflowing near i64::MAX.
    let floor = span / max_points + i64::from(span % max_points != 0);
    Ok(requested_ns.max(floor).min(span))
}

impl QueryPlan {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        metric_name: String,
        matchers: Vec<LabelMatcher>,
        start_ns: i64,
        end_ns: i64,
        step_ns: Option<i64>,
        max_series: usize,
        max_samples_per_series: usize,
        aggregation: Option<AggregationOp>,
        quantile: Option<f64>,
    ) -> Result<Self> {
        Self::new_full(
            metric_name,
            matchers,
            start_ns,
            end_ns,
            step_ns,
            max_series,
            max_samples_per_series,
            aggregation,
            quantile,
            None,
            vec![],
            vec![],
            None,
            None,
            None,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_full(
        metric_name: String,
        matchers: Vec<LabelMatcher>,
        start_ns: i64,
        end_ns: i64,
        step_ns: Option<i64>,
        max_series: usize,
        max_samples_per_series: usize,
        aggregation: Option<AggregationOp>,
        quantile: Option<f64>,
        topk_n: Option<usize>,
        group_by: Vec<String>,
        group_without: Vec<String>,
        label_replace: Option<(String, String, String, String)>,
        scalar_param: Option<f64>,
        clamp: Option<(Option<f64>, Option<f64>)>,
        range_ns: Option<i64>,
    ) -> Result<Self> {
        if metric_name.is_empty() {
            return Err(Error::Validation("Metric name cannot be empty".into()));
        }
        if start_ns >= end_ns {
            return Err(Error::Validation(
                "Start time must be before end time".into(),
            ));
        }
        if let Some(step) = step_ns {
            if step <= 0 {
                return Err(Error::Validation(
                    "Step size must be greater than zero".into(),
                ));
            }
        }
        let thirty_days_ns = 30 * 24 * 3600 * 1_000_000_000i64;
        if end_ns - start_ns > thirty_days_ns {
            return Err(Error::Validation(
                "Time range cannot span more than 30 days".into(),
            ));
        }
        if let Some(q) = quantile {
            if q <= 0.0 || q >= 1.0 {
                return Err(Error::Validation(
                    "Quantile must be in the open interval (0, 1)".into(),
                ));
            }
        }
        Ok(Self {
            metric_name,
            matchers,
            start_ns,
            end_ns,
            step_ns,
            max_series,
            max_samples_per_series,
            aggregation,
            quantile,
            topk_n,
            group_by,
            group_without,
            label_replace,
            scalar_param,
            clamp,
            range_ns,
        })
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::*;

    #[test]
    fn test_plan_validation() {
        assert!(QueryPlan::new("".into(), vec![], 100, 200, None, 100, 100, None, None).is_err());
        assert!(
            QueryPlan::new("test".into(), vec![], 200, 100, None, 100, 100, None, None).is_err()
        );
        assert!(QueryPlan::new(
            "test".into(),
            vec![],
            100,
            200,
            Some(0),
            100,
            100,
            None,
            None
        )
        .is_err());
        assert!(QueryPlan::new(
            "test".into(),
            vec![],
            0,
            40 * 24 * 3600 * 1_000_000_000,
            None,
            100,
            100,
            None,
            None
        )
        .is_err());
        assert!(QueryPlan::new(
            "test".into(),
            vec![],
            0,
            100,
            None,
            100,
            100,
            None,
            Some(1.5)
        )
        .is_err());
    }

    #[test]
    fn bounded_step_widens_to_the_point_cap() {
        let day = 86_400_000_000_000;
        // 90 days at 15s asks for 518_400 points; a cap of 1500 widens it.
        let step = bounded_step(0, 90 * day, 15_000_000_000, 1500).unwrap();
        assert_eq!(step, 90 * day / 1500);
        assert!((90 * day + step - 1) / step <= 1500);
        // A coarse enough request is untouched.
        assert_eq!(bounded_step(0, 100, 10, 10).unwrap(), 10);
        // Exact cap: 10 points over [0, 100) at step 10.
        assert_eq!(bounded_step(0, 100, 1, 10).unwrap(), 10);
        // Non-divisible span rounds the step up so the cap still holds.
        let step = bounded_step(0, 101, 1, 10).unwrap();
        assert_eq!(step, 11);
        assert!((101 + step - 1) / step <= 10);
        // One point: a single evaluation at `start`.
        assert_eq!(bounded_step(0, 100, 1, 1).unwrap(), 100);
        // A step longer than the range is clamped to it.
        assert_eq!(bounded_step(0, 100, 1_000, 10).unwrap(), 100);
    }

    #[test]
    fn bounded_step_rejects_invalid_input() {
        assert!(bounded_step(0, 100, 0, 10).is_err());
        assert!(bounded_step(0, 100, -5, 10).is_err());
        assert!(bounded_step(0, 100, 5, 0).is_err());
        assert!(bounded_step(100, 100, 5, 10).is_err());
        assert!(bounded_step(100, 0, 5, 10).is_err());
        // end - start overflows i64.
        assert!(bounded_step(i64::MIN, i64::MAX, 5, 10).is_err());
        // Near-maximal spans do not overflow.
        assert_eq!(bounded_step(0, i64::MAX, 1, 7).unwrap(), i64::MAX / 7);
    }

    #[test]
    fn test_plan_ok() {
        let p = QueryPlan::new(
            "cpu".into(),
            vec![],
            0,
            100,
            None,
            10,
            100,
            Some(AggregationOp::Avg),
            None,
        )
        .unwrap();
        assert_eq!(p.metric_name, "cpu");
        assert_eq!(p.aggregation, Some(AggregationOp::Avg));
        assert!(p.group_by.is_empty());
    }
}
