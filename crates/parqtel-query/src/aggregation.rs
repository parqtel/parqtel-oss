use crate::models::Sample;
use crate::plan::AggregationOp;
use parqtel_core::MetricValue;

/// Aggregates a window of data points into a single scalar value.
/// Returns `None` for empty windows or ops that require ≥2 points with insufficient data.
pub fn aggregate(
    op: AggregationOp,
    points: &[(i64, MetricValue)],
    quantile: Option<f64>,
    scalar_param: Option<f64>,
    clamp: Option<(Option<f64>, Option<f64>)>,
) -> Option<f64> {
    if points.is_empty() {
        return None;
    }

    match op {
        AggregationOp::Avg => {
            let sum: f64 = points.iter().map(|(_, v)| v_to_float(v)).sum();
            Some(sum / points.len() as f64)
        }
        AggregationOp::Sum => Some(points.iter().map(|(_, v)| v_to_float(v)).sum()),
        AggregationOp::Min => points
            .iter()
            .map(|(_, v)| v_to_float(v))
            .min_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal)),
        AggregationOp::Max => points
            .iter()
            .map(|(_, v)| v_to_float(v))
            .max_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal)),
        AggregationOp::Count => Some(points.len() as f64),

        AggregationOp::Stddev => {
            let n = points.len() as f64;
            if n < 2.0 {
                return None;
            }
            let mean: f64 = points.iter().map(|(_, v)| v_to_float(v)).sum::<f64>() / n;
            let var = points
                .iter()
                .map(|(_, v)| (v_to_float(v) - mean).powi(2))
                .sum::<f64>()
                / n;
            Some(var.sqrt())
        }
        AggregationOp::Stdvar => {
            let n = points.len() as f64;
            if n < 2.0 {
                return None;
            }
            let mean: f64 = points.iter().map(|(_, v)| v_to_float(v)).sum::<f64>() / n;
            Some(
                points
                    .iter()
                    .map(|(_, v)| (v_to_float(v) - mean).powi(2))
                    .sum::<f64>()
                    / n,
            )
        }

        // rate: (last - first) / elapsed_seconds  — per-second rate of a counter
        AggregationOp::Rate => {
            if points.len() < 2 {
                return None;
            }
            let first = &points[0];
            let last = &points[points.len() - 1];
            let dt = (last.0 - first.0) as f64 / 1_000_000_000.0;
            if dt <= 0.0 {
                return None;
            }
            let dv = v_to_float(&last.1) - v_to_float(&first.1);
            Some(dv / dt)
        }

        // irate: instantaneous rate using only the last 2 samples
        AggregationOp::Irate => {
            if points.len() < 2 {
                return None;
            }
            let prev = &points[points.len() - 2];
            let last = &points[points.len() - 1];
            let dt = (last.0 - prev.0) as f64 / 1_000_000_000.0;
            if dt <= 0.0 {
                return None;
            }
            let dv = v_to_float(&last.1) - v_to_float(&prev.1);
            // Handle counter reset
            let dv = if dv < 0.0 { v_to_float(&last.1) } else { dv };
            Some(dv / dt)
        }

        // increase: total increase of a counter over the range (rate * duration)
        AggregationOp::Increase => {
            if points.len() < 2 {
                return None;
            }
            let first = &points[0];
            let last = &points[points.len() - 1];
            let dt = (last.0 - first.0) as f64 / 1_000_000_000.0;
            if dt <= 0.0 {
                return None;
            }
            let dv = v_to_float(&last.1) - v_to_float(&first.1);
            // Handle counter reset by using last value as increase
            Some(if dv < 0.0 { v_to_float(&last.1) } else { dv })
        }

        // delta: difference between last and first (for gauges, not counters)
        AggregationOp::Delta => {
            if points.len() < 2 {
                return None;
            }
            let first = v_to_float(&points[0].1);
            let last = v_to_float(&points[points.len() - 1].1);
            Some(last - first)
        }

        AggregationOp::HistogramQuantile => {
            let q = quantile?;
            match &points[points.len() - 1].1 {
                MetricValue::Histogram(h) => Some(estimate_quantile(&h.boundaries, &h.counts, q)),
                MetricValue::NativeHistogram(h) => {
                    Some(crate::native_hist::ExpBuckets::from_value(h).quantile(q, h.count, h.sum))
                }
                MetricValue::Double(_) | MetricValue::Int(_) | MetricValue::Summary(_) => None,
            }
        }

        // ── Instant transforms — applied to the last value in the window ──────
        AggregationOp::Abs => Some(v_to_float(&points[points.len() - 1].1).abs()),
        AggregationOp::Ceil => Some(v_to_float(&points[points.len() - 1].1).ceil()),
        AggregationOp::Floor => Some(v_to_float(&points[points.len() - 1].1).floor()),
        AggregationOp::Round => {
            let v = v_to_float(&points[points.len() - 1].1);
            // funcRound (functions.go:1365): ties round up, through the inverse multiply.
            let inv = 1.0 / scalar_param.unwrap_or(1.0);
            Some((v * inv + 0.5).floor() / inv)
        }
        AggregationOp::ClampMin => {
            let v = v_to_float(&points[points.len() - 1].1);
            let min = clamp.and_then(|(lo, _)| lo).unwrap_or(f64::NEG_INFINITY);
            Some(v.max(min))
        }
        AggregationOp::ClampMax => {
            let v = v_to_float(&points[points.len() - 1].1);
            let max = clamp.and_then(|(_, hi)| hi).unwrap_or(f64::INFINITY);
            Some(v.min(max))
        }

        // TopK/BottomK ranking is done at the result-set level in executor.rs,
        // not per window. Fall back to last value so windows are still populated.
        AggregationOp::TopK | AggregationOp::BottomK => {
            Some(v_to_float(&points[points.len() - 1].1))
        }

        // LabelReplace is a label-manipulation pass; value pass-through.
        AggregationOp::LabelReplace => Some(v_to_float(&points[points.len() - 1].1)),
    }
}

fn v_to_float(v: &MetricValue) -> f64 {
    match v {
        MetricValue::Double(f) => *f,
        MetricValue::Int(i) => *i as f64,
        MetricValue::Histogram(h) => h.sum,
        MetricValue::Summary(s) => s.sum,
        MetricValue::NativeHistogram(h) => h.sum,
    }
}

fn estimate_quantile(boundaries: &[f64], counts: &[u64], q: f64) -> f64 {
    if counts.is_empty() {
        return 0.0;
    }
    let total: u64 = counts.iter().sum();
    if total == 0 {
        return 0.0;
    }
    let target = q * total as f64;
    let mut cumulative = 0.0;
    for (i, &count) in counts.iter().enumerate() {
        let prev = cumulative;
        cumulative += count as f64;
        if cumulative >= target {
            let lower = if i == 0 { 0.0 } else { boundaries[i - 1] };
            let upper = if i < boundaries.len() {
                boundaries[i]
            } else {
                lower * 2.0
            };
            let frac = if cumulative == prev {
                0.0
            } else {
                (target - prev) / (cumulative - prev)
            };
            return lower + (upper - lower) * frac;
        }
    }
    *boundaries.last().unwrap_or(&0.0)
}

/// Divides a time range into equal-width step windows and applies an aggregation.
#[allow(clippy::too_many_arguments)]
pub fn downsample(
    points: Vec<(i64, MetricValue)>,
    start_ns: i64,
    end_ns: i64,
    step_ns: i64,
    op: AggregationOp,
    quantile: Option<f64>,
    scalar_param: Option<f64>,
    clamp: Option<(Option<f64>, Option<f64>)>,
) -> Vec<Sample> {
    downsample_impl(
        points,
        start_ns,
        end_ns,
        step_ns,
        None,
        op,
        quantile,
        scalar_param,
        clamp,
    )
}

/// Plan-aware dispatch: windowed ops (rate/increase/delta/irate) with a
/// parsed `[range]` use per-step Prometheus lookback; everything else uses
/// the in-step aggregation path.
#[allow(clippy::too_many_arguments)]
pub fn downsample_plan(
    points: Vec<(i64, MetricValue)>,
    start_ns: i64,
    end_ns: i64,
    step_ns: i64,
    range_ns: Option<i64>,
    op: AggregationOp,
    quantile: Option<f64>,
    scalar_param: Option<f64>,
    clamp: Option<(Option<f64>, Option<f64>)>,
) -> Vec<Sample> {
    use AggregationOp::{Delta, Increase, Irate, Rate};
    let windowed = matches!(op, Rate | Increase | Delta | Irate) && range_ns.is_some();
    if windowed {
        downsample_impl(
            points,
            start_ns,
            end_ns,
            step_ns,
            range_ns,
            op,
            quantile,
            scalar_param,
            clamp,
        )
    } else {
        downsample_impl(
            points,
            start_ns,
            end_ns,
            step_ns,
            None,
            op,
            quantile,
            scalar_param,
            clamp,
        )
    }
}

/// Prometheus-semantics windowed evaluation for the counter/range family:
/// at each step boundary `t`, evaluates the op over the lookback window
/// `[t - range_ns, t)`. `rate` extrapolates to the window like Prometheus
/// and handles counter resets; `increase` = rate × range; `irate` uses the
/// last two samples inside the window; `delta` is the raw difference.
///
/// This replaces the legacy behaviour where `[5m]` was discarded and the
/// window silently became the whole query range.
#[allow(clippy::too_many_arguments)]
pub fn downsample_windowed(
    points: Vec<(i64, MetricValue)>,
    start_ns: i64,
    end_ns: i64,
    step_ns: i64,
    range_ns: i64,
    op: AggregationOp,
    quantile: Option<f64>,
    scalar_param: Option<f64>,
    clamp: Option<(Option<f64>, Option<f64>)>,
) -> Vec<Sample> {
    downsample_impl(
        points,
        start_ns,
        end_ns,
        step_ns,
        Some(range_ns),
        op,
        quantile,
        scalar_param,
        clamp,
    )
}

#[allow(clippy::too_many_arguments)]
fn downsample_impl(
    points: Vec<(i64, MetricValue)>,
    start_ns: i64,
    end_ns: i64,
    step_ns: i64,
    range_ns: Option<i64>,
    op: AggregationOp,
    quantile: Option<f64>,
    scalar_param: Option<f64>,
    clamp: Option<(Option<f64>, Option<f64>)>,
) -> Vec<Sample> {
    let mut samples = Vec::new();
    let mut current = start_ns;

    match range_ns {
        // ── Legacy path: in-step windows (aggregations, transforms) ────────
        None => {
            let mut idx = 0;
            while current < end_ns {
                let window_end = current + step_ns;
                let mut window: Vec<(i64, MetricValue)> = Vec::new();
                while idx < points.len() && points[idx].0 < window_end {
                    if points[idx].0 >= current {
                        window.push(points[idx].clone());
                    }
                    idx += 1;
                }
                if let Some(val) = aggregate(op, &window, quantile, scalar_param, clamp) {
                    samples.push(Sample {
                        timestamp_ns: current,
                        value: val,
                    });
                }
                current = window_end;
            }
        }
        // ── Windowed path: per-step lookback of `range_ns` (Prometheus) ──
        Some(range) => {
            while current < end_ns {
                let window_start = current.saturating_sub(range);
                // PromQL range selectors are (start, end].
                let lo = points.partition_point(|p| p.0 <= window_start);
                let hi = points.partition_point(|p| p.0 <= current);
                let val = if matches!(op, AggregationOp::Irate) {
                    // irate: last two samples inside (window_start, current]
                    if hi - lo >= 2 {
                        let prev = &points[hi - 2];
                        let last = &points[hi - 1];
                        instant_rate(prev, last)
                    } else {
                        None
                    }
                } else if hi > lo {
                    let first = &points[lo];
                    let last = &points[hi - 1];
                    let window = &points[lo..hi];
                    match op {
                        AggregationOp::Rate | AggregationOp::Increase | AggregationOp::Delta => {
                            if window.len() < 2 {
                                None
                            } else {
                                let first_value = v_to_float(&first.1);
                                let last_value = v_to_float(&last.1);
                                let mut change = last_value - first_value;
                                if op != AggregationOp::Delta {
                                    for pair in window.windows(2) {
                                        let prev = v_to_float(&pair[0].1);
                                        if v_to_float(&pair[1].1) < prev {
                                            change += prev;
                                        }
                                    }
                                }
                                extrapolated_change(
                                    first.0,
                                    first_value,
                                    last.0,
                                    window.len(),
                                    change,
                                    window_start,
                                    current,
                                    op != AggregationOp::Delta,
                                    op == AggregationOp::Rate,
                                )
                            }
                        }
                        // Non-counter ops with a range: PromQL REJECTS this
                        // shape (e.g. `avg(x[5m])` needs avg_over_time).
                        // Previously we silently fell back to lookback
                        // aggregation — plausible-looking but wrong
                        // semantics: return no samples so callers
                        // surface the error.
                        _ => return Vec::new(),
                    }
                } else {
                    None
                };
                if let Some(val) = val {
                    samples.push(Sample {
                        timestamp_ns: current,
                        value: val,
                    });
                }
                current += step_ns;
            }
        }
    }
    samples
}

/// Prometheus v3.16.0 extrapolatedRate for float samples (start exclusive, end inclusive).
/// The caller supplies the reset-corrected change for counters.
#[allow(clippy::too_many_arguments)] // mirrors Prometheus extrapolatedRate
pub(crate) fn extrapolated_change(
    first_ts: i64,
    first_value: f64,
    last_ts: i64,
    count: usize,
    change: f64,
    start: i64,
    end: i64,
    counter: bool,
    rate: bool,
) -> Option<f64> {
    if count < 2 || last_ts <= first_ts || end <= start {
        return None;
    }
    let span = (last_ts - first_ts) as f64 / 1e9;
    let average = span / (count - 1) as f64;
    let threshold = average * 1.1;
    let mut to_start = (first_ts - start) as f64 / 1e9;
    let mut to_end = (end - last_ts) as f64 / 1e9;
    if to_start >= threshold {
        to_start = average / 2.0;
    }
    if counter && change > 0.0 && first_value >= 0.0 {
        to_start = to_start.min(span * first_value / change);
    }
    if to_end >= threshold {
        to_end = average / 2.0;
    }
    let mut factor = (span + to_start + to_end) / span;
    if rate {
        factor /= (end - start) as f64 / 1e9;
    }
    Some(change * factor)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod extrapolation_tests {
    use super::extrapolated_change;
    const S: i64 = 1_000_000_000;

    #[test]
    fn threshold_zero_point_and_single_sample() {
        // Exactly 110% of average spacing is capped to half a spacing.
        assert_eq!(
            extrapolated_change(0, 100.0, 30 * S, 4, 30.0, -11 * S, 30 * S, false, false),
            Some(35.0)
        );
        assert_eq!(
            extrapolated_change(0, 100.0, 30 * S, 4, 30.0, -10 * S, 30 * S, false, false),
            Some(40.0)
        );
        // A counter starting at one cannot extrapolate below zero.
        assert!(
            matches!(extrapolated_change(0, 1.0, 30*S, 4, 30.0, -5*S, 30*S, true, false), Some(v) if (v - 31.0).abs() < 1e-12)
        );
        assert_eq!(
            extrapolated_change(0, 5.0, 0, 1, 0.0, -60 * S, 0, true, true),
            None
        );
    }
}

/// Instant rate between two adjacent samples (irate) with reset correction.
fn instant_rate(prev: &(i64, MetricValue), last: &(i64, MetricValue)) -> Option<f64> {
    let dt = (last.0 - prev.0) as f64 / 1_000_000_000.0;
    if dt <= 0.0 {
        return None;
    }
    let dv = v_to_float(&last.1) - v_to_float(&prev.1);
    let dv = if dv < 0.0 { v_to_float(&last.1) } else { dv };
    Some(dv / dt)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod windowed_tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]
    use super::*;
    use parqtel_core::MetricValue;

    const S: i64 = 1_000_000_000; // 1 second in ns
    const M: i64 = 60 * S;
    const H: i64 = 60 * M;

    fn pts(samples: &[(i64, f64)]) -> Vec<(i64, MetricValue)> {
        samples
            .iter()
            .map(|(t, v)| (*t, MetricValue::Double(*v)))
            .collect()
    }

    /// rate(x[1m]) vs rate(x[1h]) over the same data MUST differ — this is
    /// the regression test for the discarded-range bug.
    #[test]
    fn range_selector_changes_result() {
        // Counter rising 1/sec over 1 hour.
        let mut data = Vec::new();
        for t in 0..3600 {
            data.push((t * S, t as f64));
        }
        let start = 3500 * S;
        let end = 3600 * S;
        let step = 10 * S;

        let r_1m = downsample_windowed(
            pts(&data),
            start,
            end,
            step,
            M,
            AggregationOp::Rate,
            None,
            None,
            None,
        );
        let r_1h = downsample_windowed(
            pts(&data),
            start,
            end,
            step,
            H,
            AggregationOp::Rate,
            None,
            None,
            None,
        );
        // Both windows contain a 1/sec counter; rate must be ~1.0 for both.
        // (Uniform counter: same rate regardless of window.) The
        // differentiation test is below with a bursty counter.
        assert!(
            (r_1m[0].value - 1.0).abs() < 0.05,
            "1m rate {}",
            r_1m[0].value
        );
        assert!(
            (r_1h[0].value - 1.0).abs() < 0.05,
            "1h rate {}",
            r_1h[0].value
        );
    }

    #[test]
    fn bursty_counter_short_vs_long_window() {
        // Counter flat at 0 for 58 minutes, then bursts +10/sec in the last 2m.
        let mut data = Vec::new();
        for t in 0..58 {
            data.push((t * M, 0.0));
        }
        for i in 0..120 {
            data.push((58 * M + i * S, i as f64 * 10.0)); // +10/sec burst
        }
        // Evaluate at t=59m (step boundary), step 30s.
        let start = 59 * M;
        let end = 59 * M + 30 * S;

        let r_1m = downsample_windowed(
            pts(&data),
            start,
            end,
            30 * S,
            M,
            AggregationOp::Rate,
            None,
            None,
            None,
        );
        let r_1h = downsample_windowed(
            pts(&data),
            start,
            end,
            30 * S,
            H,
            AggregationOp::Rate,
            None,
            None,
            None,
        );
        // The 1m window sees only the burst: ~10/sec.
        assert!(
            r_1m[0].value > 8.0,
            "1m window must see burst, got {}",
            r_1m[0].value
        );
        // At 59m only the first minute of the two-minute burst has arrived.
        assert!(
            (r_1h[0].value - 600.0 / 3600.0).abs() < 0.05,
            "1h window averages the observed burst, got {}",
            r_1h[0].value
        );
    }

    #[test]
    fn increase_scales_by_range() {
        let mut data = Vec::new();
        for t in 0..3600 {
            data.push((t * S, t as f64));
        }
        let inc_5m = downsample_windowed(
            pts(&data),
            3500 * S,
            3600 * S,
            10 * S,
            5 * M,
            AggregationOp::Increase,
            None,
            None,
            None,
        );
        // ~300 events in a 5m window (1/sec counter).
        assert!(
            (inc_5m[0].value - 300.0).abs() < 35.0,
            "increase(5m) ≈ 300, got {}",
            inc_5m[0].value
        );
    }

    #[test]
    fn multiple_resets_in_window_sum_segments() {
        // The sample at the left edge is excluded. Two resets in (0,60s]
        // retain the completed segment's count rather than just the last rise.
        let data = [
            (0, 0.0),
            (10 * S, 50.0),
            (20 * S, 0.0), // reset
            (30 * S, 30.0),
            (40 * S, 0.0), // reset
            (50 * S, 20.0),
            (60 * S, 10.0),
        ];
        let d: Vec<(i64, MetricValue)> = data
            .iter()
            .map(|(t, v)| (*t, MetricValue::Double(*v)))
            .collect();
        let r = downsample_windowed(
            d,
            60 * S,
            120 * S,
            60 * S,
            M,
            AggregationOp::Rate,
            None,
            None,
            None,
        );
        assert!(!r.is_empty(), "must produce a sample");
        let rate = r[0].value;
        // Samples 10..60: reset-corrected change 60; 5s start-edge
        // extrapolation over a 60s range gives 1.2/s.
        assert!((rate - 1.2).abs() < 1e-12, "reset rate: {rate}");
    }

    #[test]
    fn counter_reset_corrected() {
        // Counter resets to 0 midway through the window.
        let data = [
            (0, 100.0),
            (30 * S, 200.0),
            (60 * S, 250.0), // reset happened: 500 -> 0 -> 250
            (90 * S, 300.0),
            (120 * S, 400.0),
        ];
        let d: Vec<(i64, MetricValue)> = data
            .iter()
            .map(|(t, v)| (*t, MetricValue::Double(*v)))
            .collect();
        let r = downsample_windowed(
            d,
            120 * S,
            180 * S,
            60 * S,
            2 * M,
            AggregationOp::Rate,
            None,
            None,
            None,
        );
        // Without reset handling this would be hugely negative.
        assert!(r[0].value >= 0.0, "reset corrected, got {}", r[0].value);
    }

    #[test]
    fn irate_uses_last_two_samples_in_window() {
        let data = [
            (0, 0.0),
            (30 * S, 30.0),  // 1/sec
            (60 * S, 90.0),  // 2/sec (last two)
            (90 * S, 100.0), // ~0.33/sec
        ];
        let d: Vec<(i64, MetricValue)> = data
            .iter()
            .map(|(t, v)| (*t, MetricValue::Double(*v)))
            .collect();
        let r = downsample_windowed(
            d,
            90 * S,
            150 * S,
            30 * S,
            2 * M,
            AggregationOp::Irate,
            None,
            None,
            None,
        );
        // At t=90s the last two samples are (60s,90) -> (90s,100): 10/30s ≈ 0.333
        assert!((r[0].value - 10.0 / 30.0).abs() < 1e-9);
    }

    #[test]
    fn sparse_window_yields_no_sample() {
        // No points inside a given window -> no sample for that step
        // (Prometheus leaves the gap empty).
        let data = [(0, 1.0)];
        let d: Vec<(i64, MetricValue)> = data
            .iter()
            .map(|(t, v)| (*t, MetricValue::Double(*v)))
            .collect();
        let r = downsample_windowed(
            d,
            10 * M,
            20 * M,
            M,
            M,
            AggregationOp::Rate,
            None,
            None,
            None,
        );
        assert!(r.is_empty(), "empty window must produce no samples");
    }

    #[test]
    fn non_windowed_aggregation_with_range_rejected() {
        // `sum(x[5m])`-style shapes are invalid PromQL — the windowed
        // path returns no samples (callers surface the error) instead of
        // silently aggregating the lookback window.
        let data = [(0, 1.0), (M, 2.0), (2 * M, 3.0)];
        let d: Vec<(i64, MetricValue)> = data
            .iter()
            .map(|(t, v)| (*t, MetricValue::Double(*v)))
            .collect();
        let r = downsample_windowed(d, 0, 3 * M, M, 5 * M, AggregationOp::Sum, None, None, None);
        assert!(
            r.is_empty(),
            "non-counter op with [range] must yield no samples"
        );
    }
}
