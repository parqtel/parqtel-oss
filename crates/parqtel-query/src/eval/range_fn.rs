//! Range-vector functions: the rate family and the `_over_time` functions.

use super::functions::quantile_of;
use super::Evaluator;
use crate::ast::*;
use parqtel_core::{Error, LabelSet, Result};

/// Extracts (range_expr, fn_name) when a call's argument is a Range.
/// Most range functions take the range vector first — rate(x[5m]) —
/// while quantile_over_time-style functions take a scalar param first
/// and the range second.
pub(super) fn range_fn_args(call: &CallExpr) -> Option<(&RangeExpr, String)> {
    let range_arg = call.args.iter().find_map(|a| match a {
        Expr::Range(r) => Some(r),
        _ => None,
    })?;
    Some((range_arg, call.name.clone()))
}

/// Applies a range-window function over one series' samples.
/// Timestamp (seconds) of the sample a left-to-right scan keeps for max/min. Seeded from the first
/// sample, so a NaN seed is replaced by the next value, as in `compareOverTime`.
fn ts_of_extreme(vals: &[(i64, f64)], replaces: impl Fn(f64, f64) -> bool) -> f64 {
    let (mut best_t, mut best_v) = vals[0];
    for &(t, v) in &vals[1..] {
        if replaces(v, best_v) || best_v.is_nan() {
            best_t = t;
            best_v = v;
        }
    }
    best_t as f64 / 1e9
}

/// Neumaier-compensated add (`kahansum.Inc`, util/kahansum/kahansum.go:25-54). Returns (sum, c);
/// the compensation is zeroed when the running sum overflows to Inf.
/// Population variance with Welford's update and Kahan-compensated mean and sum of squares, as
/// upstream varianceOverTime (functions.go:2046): equal samples give exactly 0.
pub(super) fn welford_variance(vals: impl Iterator<Item = f64>) -> f64 {
    let (mut count, mut mean, mut c_mean, mut aux, mut c_aux) = (0.0, 0.0, 0.0, 0.0, 0.0);
    for f in vals {
        count += 1.0;
        let delta = f - (mean + c_mean);
        (mean, c_mean) = kahan_inc(delta / count, mean, c_mean);
        (aux, c_aux) = kahan_inc(delta * (f - (mean + c_mean)), aux, c_aux);
    }
    (aux + c_aux) / count
}

pub(super) fn kahan_inc(inc: f64, sum: f64, c: f64) -> (f64, f64) {
    let t = sum + inc;
    if t.is_infinite() {
        return (t, 0.0);
    }
    let c = if sum.abs() >= inc.abs() {
        c + ((sum - t) + inc)
    } else {
        c + ((inc - t) + sum)
    };
    (t, c)
}

/// Go funcSumOverTime (functions.go:1853-1859): Neumaier-compensated sum. An infinite running sum is
/// returned as is, otherwise the compensation is added back.
fn sum_over_time_go(vals: impl Iterator<Item = f64>) -> f64 {
    let (mut sum, mut c) = (0.0, 0.0);
    for v in vals {
        (sum, c) = kahan_inc(v, sum, c);
    }
    if sum.is_infinite() {
        return sum;
    }
    sum + c
}

/// Go funcAvgOverTime (functions.go:1545-1575): a compensated direct mean, switching to an incremental
/// mean once the running sum would overflow. The first sample seeds both.
fn avg_over_time_go(mut vals: impl Iterator<Item = f64>) -> f64 {
    let Some(first) = vals.next() else {
        return f64::NAN;
    };
    let (mut sum, mut count, mut mean, mut kahan_c) = (first, 1.0f64, 0.0f64, 0.0f64);
    let mut incremental = false;
    for v in vals {
        count += 1.0;
        if !incremental {
            let (new_sum, new_c) = kahan_inc(v, sum, kahan_c);
            if !new_sum.is_infinite() {
                sum = new_sum;
                kahan_c = new_c;
                continue;
            }
            incremental = true;
            mean = sum / (count - 1.0);
            kahan_c /= count - 1.0;
        }
        let q = (count - 1.0) / count;
        let (m, c) = kahan_inc(v / count, q * mean, q * kahan_c);
        mean = m;
        kahan_c = c;
    }
    if incremental {
        mean + kahan_c
    } else {
        sum / count + kahan_c / count
    }
}

/// `integral(v[r], s)`: the time integral in value-seconds (functions.go:1869-2000). `s` picks the
/// quadrature rule: 0 left point, 1 right point, 2 trapezoidal (default). Any other or non-integer
/// value falls back to trapezoidal; Prometheus only warns there, and this engine has no annotation
/// channel, so the fallback is silent. NaN is treated as zero, as in Prometheus.
fn integral(vals: &[(i64, f64)], strategy: Option<f64>) -> f64 {
    let strategy = match strategy {
        Some(s) if s.is_finite() && s.trunc() == s && (0.0..=2.0).contains(&s) => s as i64,
        _ => 2,
    };
    let nan_as_zero = |v: f64| if v.is_nan() { 0.0 } else { v };
    let (mut sum, mut c) = (0.0f64, 0.0f64);
    let mut prev: Option<(i64, f64)> = None;
    for &(t, v) in vals {
        let curr = nan_as_zero(v);
        let prev_val = prev.map_or(0.0, |(_, pv)| nan_as_zero(pv));
        let (value, c_value) = match strategy {
            0 => (prev_val, 0.0),
            1 => (curr, 0.0),
            _ if prev_val != 0.0 || curr != 0.0 => {
                let (t2, c2) = kahan_inc(curr, prev_val, 0.0);
                if t2.is_infinite() && !curr.is_infinite() && !prev_val.is_infinite() {
                    kahan_inc(curr / 2.0, prev_val / 2.0, 0.0)
                } else {
                    (t2 / 2.0, c2 / 2.0)
                }
            }
            _ => (0.0, 0.0),
        };
        if let Some((pt, _)) = prev {
            if value != 0.0 || c_value != 0.0 {
                let delta_t = (t - pt) as f64 / 1e9;
                (sum, c) = kahan_inc(value * delta_t, sum, c + c_value * delta_t);
            }
        }
        prev = Some((t, v));
    }
    if sum.is_infinite() {
        return sum;
    }
    sum + c
}

fn apply_range_fn(
    name: &str,
    vals: &[(i64, f64)],
    range_expr: &RangeExpr,
    range_ns: i64,
    ctx: EvalContext,
    lookback_ns: i64,
    scalars: &[f64],
) -> Result<Option<f64>> {
    if vals.is_empty() {
        return Ok(None);
    }
    let result = match name {
        "rate" => extrapolated_val(vals, range_expr, range_ns, ctx, true, true, lookback_ns)?
            .unwrap_or(f64::NAN),
        "irate" => {
            if vals.len() < 2 {
                return Ok(None);
            }
            let (pt, pv) = vals[vals.len() - 2];
            let (lt, lv) = vals[vals.len() - 1];
            let dt = (lt - pt) as f64 / 1e9;
            if dt <= 0.0 {
                return Ok(None);
            }
            let mut dv = lv - pv;
            if dv < 0.0 {
                dv = lv;
            }
            dv / dt
        }
        "increase" => extrapolated_val(vals, range_expr, range_ns, ctx, true, false, lookback_ns)?
            .unwrap_or(f64::NAN),
        "delta" => extrapolated_val(vals, range_expr, range_ns, ctx, false, false, lookback_ns)?
            .unwrap_or(f64::NAN),
        "idelta" => {
            // Last sample minus the one before it (counter resets
            // corrected to the current value, like rate's per-segment fix).
            if vals.len() < 2 {
                return Ok(None);
            }
            // instantValue(isRate=false): a plain difference, negative after a reset (no correction).
            vals[vals.len() - 1].1 - vals[vals.len() - 2].1
        }
        "quantile_over_time" => {
            // φ is the FIRST arg, range second: quantile_over_time(φ, x[5m]).
            // φ is evaluated per step by the caller, so it may be any scalar expression.
            let Some(q) = scalars.first().copied() else {
                return Ok(None);
            };
            // Go quantile(): NaN for a NaN φ or no samples, -Inf below 0, +Inf above 1.
            if q.is_nan() {
                return Ok(Some(f64::NAN));
            }
            if q < 0.0 {
                return Ok(Some(f64::NEG_INFINITY));
            }
            if q > 1.0 {
                return Ok(Some(f64::INFINITY));
            }
            let mut sorted: Vec<f64> = vals.iter().map(|(_, v)| *v).collect();
            sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
            quantile_of(q, &sorted)
        }
        "mad_over_time" => {
            // Median absolute deviation over the window. A NaN sample makes the median undefined, so the
            // whole window is NaN (funcMadOverTime), not a value computed around it.
            if vals.iter().any(|(_, v)| v.is_nan()) {
                return Ok(Some(f64::NAN));
            }
            let mut sorted: Vec<f64> = vals.iter().map(|(_, v)| *v).collect();
            sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
            let med = quantile_of(0.5, &sorted);
            let mut devs: Vec<f64> = sorted.iter().map(|v| (v - med).abs()).collect();
            devs.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
            quantile_of(0.5, &devs)
        }
        "avg_over_time" => avg_over_time_go(vals.iter().map(|(_, v)| *v)),
        // compareOverTime: seeded with the first sample, replaced when strictly better or when the
        // current best is NaN, so a NaN-only window stays NaN.
        "min_over_time" => compare_over_time(vals, |cur, best| cur < best),
        "max_over_time" => compare_over_time(vals, |cur, best| cur > best),
        "sum_over_time" => sum_over_time_go(vals.iter().map(|(_, v)| *v)),
        "count_over_time" => vals.len() as f64,
        "first_over_time" => vals.first().map(|x| x.1).unwrap_or(0.0),
        "last_over_time" => vals.last().map(|x| x.1).unwrap_or(0.0),
        // Timestamps in seconds (functions.go:1677-1760). Samples are time-ordered. The max/min
        // sample is the one a left-to-right scan keeps: the seed is the first sample, and a later
        // sample replaces it on `>=` (max) or `<=` (min), so the last tied sample wins.
        "ts_of_first_over_time" => vals.first().map(|x| x.0 as f64 / 1e9).unwrap_or(f64::NAN),
        "ts_of_last_over_time" => vals.last().map(|x| x.0 as f64 / 1e9).unwrap_or(f64::NAN),
        "ts_of_max_over_time" => ts_of_extreme(vals, |cur, best| cur >= best),
        "ts_of_min_over_time" => ts_of_extreme(vals, |cur, best| cur <= best),
        "integral" => integral(vals, scalars.first().copied()),
        "present_over_time" => 1.0,
        "stddev_over_time" => welford_variance(vals.iter().map(|(_, v)| *v)).sqrt(),
        "stdvar_over_time" => welford_variance(vals.iter().map(|(_, v)| *v)),
        "changes" => {
            let mut n = 0.0;
            for w in vals.windows(2) {
                if w[0].1 != w[1].1 && !(w[0].1.is_nan() && w[1].1.is_nan()) {
                    n += 1.0;
                }
            }
            n
        }
        "resets" => {
            let mut n = 0.0;
            for w in vals.windows(2) {
                if w[1].1 < w[0].1 {
                    n += 1.0;
                }
            }
            n
        }
        "deriv" => {
            if vals.len() < 2 {
                return Ok(None);
            }
            linear_regression_go(vals).0
        }
        "predict_linear" => {
            // Linear regression over the window, extrapolated to
            // (evaluation timestamp + horizon) — Prometheus semantics.
            if vals.len() < 2 {
                return Ok(None);
            }
            let (slope, intercept) = linear_regression(vals);
            let horizon = scalars.first().copied().unwrap_or(0.0);
            // linear_regression() returns the intercept at the LAST
            // sample (value-at-window-end convention), so the prediction
            // point is (eval_ts + horizon - last_sample_ts).
            let t_last = vals.last().map(|v| v.0).unwrap_or(0) as f64 / 1e9;
            let eval_secs = ctx.ts_ns as f64 / 1e9;
            let x = eval_secs + horizon - t_last;
            intercept + slope * x
        }
        "double_exponential_smoothing" | "holt_winters" => {
            // Prometheus's renamed holt_winters: trend-corrected double
            // exponential smoothing with clamped factors.
            if vals.len() < 2 {
                return Ok(None);
            }
            let sf = scalars.first().copied().unwrap_or(0.1).clamp(0.0, 1.0);
            let tf = scalars.get(1).copied().unwrap_or(0.3).clamp(0.0, 1.0);
            let mut s = vals[0].1;
            let mut b = vals[1].1 - vals[0].1;
            for w in vals.windows(2) {
                let cur = w[1].1;
                let prev_s = s;
                s = sf * cur + (1.0 - sf) * (prev_s + b);
                b = tf * (s - prev_s) + (1.0 - tf) * b;
            }
            s
        }
        other => {
            return Err(Error::Validation(format!(
                "unsupported range function {other:?}"
            )))
        }
    };
    // Functions built on aggrOverTime, plus deriv and integral, return a NaN as a sample (an Inf window,
    // a NaN sample, a constant infinite series). The rest keep the drop, which matches their Go return
    // paths (rate and friends return no sample when the window is too short).
    let keeps_nan = matches!(
        name,
        "integral"
            | "deriv"
            | "avg_over_time"
            | "min_over_time"
            | "max_over_time"
            | "sum_over_time"
            | "stddev_over_time"
            | "stdvar_over_time"
            | "quantile_over_time"
            | "last_over_time"
            | "first_over_time"
            | "mad_over_time"
    );
    if result.is_nan() && !keeps_nan {
        Ok(None)
    } else {
        Ok(Some(result))
    }
}

/// Extrapolate counter changes or gauge deltas using the same window math as
/// the legacy downsampler. The reset correction is applied before extrapolation.
fn extrapolated_val(
    vals: &[(i64, f64)],
    range_expr: &RangeExpr,
    range: i64,
    ctx: EvalContext,
    counter: bool,
    rate: bool,
    lookback_ns: i64,
) -> Result<Option<f64>> {
    let anchored = range_expr.modifier == Some(crate::ast::RangeModifier::Anchored);
    let smoothed = range_expr.modifier == Some(crate::ast::RangeModifier::Smoothed);
    let end = ctx.ts_ns - ctx.offset_ns;
    // `anchored` keeps samples back to the lookback-extended start (Prometheus), so
    // the trim below must use that start, not the plain range start.
    let start = if anchored || smoothed {
        end - range - lookback_ns
    } else {
        end - range
    };
    let vals = &vals[vals.partition_point(|(t, _)| *t <= start)..];
    let (Some(&(first_ts, first_value)), Some(&(last_ts, last_value))) =
        (vals.first(), vals.last())
    else {
        return Ok(None);
    };
    // Go extendedRate: a newest sample at or before the plain window start yields no series.
    if anchored && last_ts <= end - range {
        return Ok(None);
    }
    let mut change = last_value - first_value;
    if counter {
        for pair in vals.windows(2) {
            if pair[1].1 < pair[0].1 {
                change += pair[0].1;
            }
        }
    }
    if smoothed {
        // Prometheus interpolates both window edges (interpolate, pickOrInterpolateLeft/Right)
        // and counts the in-window samples between them.
        let end_ts = end;
        let mint = end_ts - range;
        let maxt = end_ts;
        let interp = |p1: (i64, f64), p2: (i64, f64), t: i64| -> f64 {
            let (t1, y1) = p1;
            let (t2, y2) = p2;
            let y1 = if counter && y2 < y1 { 0.0 } else { y1 };
            y1 + (y2 - y1) * (t - t1) as f64 / (t2 - t1) as f64
        };
        let all = vals;
        // Prometheus emits no series when the last sample at or before the right edge
        // is not after the range start (extendedRate: f[lastSampleIndex].T <= rangeStart).
        if !all.iter().any(|(t, _)| *t > mint) || !all.iter().any(|(t, _)| *t <= maxt) {
            return Ok(None);
        }
        let before = all.iter().rev().find(|(t, _)| *t <= mint).copied();
        let after = all.iter().find(|(t, _)| *t > mint).copied();
        let left = match (before, after) {
            (Some(b), Some(a)) if b.0 != mint => (mint, interp(b, a, mint)),
            (Some(b), _) => (mint, b.1),
            (None, Some(a)) => (mint, a.1),
            (None, None) => return Ok(None),
        };
        let le = all.iter().rev().find(|(t, _)| *t <= maxt).copied();
        let gt = all.iter().find(|(t, _)| *t > maxt).copied();
        let right = match (le, gt) {
            (Some(l), Some(g)) if l.0 != maxt => (maxt, interp(l, g, maxt)),
            (Some(l), _) => (maxt, l.1),
            (None, _) => return Ok(None),
        };
        let mut seq = vec![left];
        seq.extend(all.iter().copied().filter(|(t, _)| *t > mint && *t < maxt));
        seq.push(right);
        let mut inc = 0.0;
        for pair in seq.windows(2) {
            let d = pair[1].1 - pair[0].1;
            inc += if counter && d < 0.0 { pair[1].1 } else { d };
        }
        let span = (seq[seq.len() - 1].0 - seq[0].0) as f64 / 1e9;
        return Ok(Some(if rate { inc / span } else { inc }));
    }
    if anchored {
        // Prometheus anchors the left boundary on the last sample at or before the
        // plain window start, then counts the in-range samples after it (extendFloats,
        // pickOrInterpolateLeft). No extrapolation to the window edges.
        let plain_start = end - range;
        let boundary = vals.partition_point(|(t, _)| *t <= plain_start);
        let mut pts: Vec<(i64, f64)> = Vec::new();
        if boundary > 0 {
            pts.push(vals[boundary - 1]);
        }
        pts.extend_from_slice(&vals[boundary..]);
        if pts.len() < 2 {
            return Ok(Some(0.0));
        }
        let mut inc = 0.0;
        for pair in pts.windows(2) {
            let d = pair[1].1 - pair[0].1;
            inc += if counter && d < 0.0 { pair[1].1 } else { d };
        }
        let span = (pts[pts.len() - 1].0 - pts[0].0) as f64 / 1e9;
        return Ok(Some(if rate { inc / span } else { inc }));
    }
    Ok(crate::aggregation::extrapolated_change(
        first_ts,
        first_value,
        last_ts,
        vals.len(),
        change,
        start,
        end,
        counter,
        rate,
    ))
}

/// Ordinary least squares over (t_seconds, value) for predict_linear.
/// compareOverTime (functions.go:1737) over one window, without the timestamp variant.
fn compare_over_time(vals: &[(i64, f64)], better: impl Fn(f64, f64) -> bool) -> f64 {
    let mut best = vals[0].1;
    for &(_, v) in vals {
        if better(v, best) || best.is_nan() {
            best = v;
        }
    }
    best
}

/// Upstream `linearRegression` (functions.go:2307): Kahan-summed least squares around the first
/// sample's time, the slope 0 for a constant series, and NaN for a constant infinite one.
fn linear_regression_go(vals: &[(i64, f64)]) -> (f64, f64) {
    let init = vals[0].1;
    if vals.iter().all(|&(_, v)| v == init) {
        return if init.is_infinite() {
            (f64::NAN, f64::NAN)
        } else {
            (0.0, init)
        };
    }
    let t0 = vals[0].0;
    let (mut n, mut sx, mut cx, mut sy, mut cy, mut sxy, mut cxy, mut sx2, mut cx2) =
        (0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0);
    for &(t, v) in vals {
        n += 1.0;
        let x = (t - t0) as f64 / 1e3 / 1e6;
        (sx, cx) = kahan_inc(x, sx, cx);
        (sy, cy) = kahan_inc(v, sy, cy);
        (sxy, cxy) = kahan_inc(x * v, sxy, cxy);
        (sx2, cx2) = kahan_inc(x * x, sx2, cx2);
    }
    let (sx, sy, sxy, sx2) = (sx + cx, sy + cy, sxy + cxy, sx2 + cx2);
    let cov = sxy - sx * sy / n;
    let var = sx2 - sx * sx / n;
    let slope = cov / var;
    (slope, sy / n - slope * sx / n)
}

fn linear_regression(vals: &[(i64, f64)]) -> (f64, f64) {
    let n = vals.len() as f64;
    let t0 = vals.first().map(|v| v.0).unwrap_or(0);
    let xs: Vec<f64> = vals.iter().map(|(t, _)| (*t - t0) as f64 / 1e9).collect();
    let ys: Vec<f64> = vals.iter().map(|(_, v)| *v).collect();
    let sx: f64 = xs.iter().sum();
    let sy: f64 = ys.iter().sum();
    let sxy: f64 = xs.iter().zip(&ys).map(|(a, b)| a * b).sum();
    let sxx: f64 = xs.iter().map(|a| a * a).sum();
    let denom = n * sxx - sx * sx;
    if denom.abs() < 1e-12 {
        return (0.0, sy / n);
    }
    let slope = (n * sxy - sx * sy) / denom;
    let intercept = (sy - slope * sx) / n;
    (
        slope,
        intercept + slope * ((vals.last().map(|v| v.0).unwrap_or(0) - t0) as f64 / 1e9),
    )
}

/// The one-sample part holding the sample at `end`, from the bucket that starts there.
/// The midpoint rule never selects that bucket, so the endpoint is added here, once.
fn rolled_end_sample(
    buckets: &[RolledBucket],
    end: i64,
) -> Option<parqtel_core::storage::rollup::Bucket> {
    let i = buckets.partition_point(|b| b.bucket.ts < end);
    let b = buckets
        .get(i)
        .filter(|b| b.bucket.ts == end && b.bucket.first_ts == end)?;
    parqtel_core::storage::rollup::Bucket::from_samples(0, &[(end, b.bucket.first)])
}

/// The window function applied to the merged aggregate of a window, mirroring
/// [`apply_range_fn`] sample for sample.
fn apply_bucket_fn(
    name: &str,
    m: &parqtel_core::storage::rollup::Bucket,
    start: i64,
    end: i64,
) -> Option<f64> {
    let v = match name {
        "sum_over_time" => m.sum,
        "count_over_time" => m.count as f64,
        "avg_over_time" => m.sum / m.count as f64,
        "min_over_time" => m.min,
        "max_over_time" => m.max,
        "last_over_time" => m.last,
        "present_over_time" => 1.0,
        "rate" | "increase" => {
            if m.count < 2 {
                return None;
            }
            crate::aggregation::extrapolated_change(
                m.first_ts,
                m.first,
                m.last_ts,
                m.count as usize,
                m.increase,
                start,
                end,
                true,
                name == "rate",
            )?
        }
        "delta" => {
            if m.count < 2 {
                return None;
            }
            crate::aggregation::extrapolated_change(
                m.first_ts,
                m.first,
                m.last_ts,
                m.count as usize,
                m.last - m.first,
                start,
                end,
                false,
                false,
            )?
        }
        _ => return None,
    };
    (!v.is_nan()).then_some(v)
}

impl<'a> Evaluator<'a> {
    /// Range function over a series whose older history is rollup buckets.
    ///
    /// Raw samples use the inclusive window `[start, end]`. Rollups include
    /// whole buckets with midpoints in `(start, end]`; the sample at `end` comes
    /// from the bucket that starts there when raw does not hold it.
    fn eval_rolled_range_fn(
        &self,
        name: &str,
        metric: &str,
        sel: &SelectorExpr,
        range_expr: &RangeExpr,
        ctx: EvalContext,
        rolled: &crate::ast::RollupData,
    ) -> Result<InstantVector> {
        use parqtel_core::storage::rollup::Bucket;
        if !crate::lang::is_rollup(name) {
            return Err(Error::Validation(format!(
                "{name}() cannot be computed from rollups"
            )));
        }
        let (Some(series), Some(all_buckets)) = (
            self.data.get(metric),
            rolled.get(metric).map(|r| &r.buckets),
        ) else {
            return Ok(InstantVector::default());
        };
        if series.len() != all_buckets.len() {
            return Err(Error::Internal(
                "rollup buckets are not parallel to the series data".into(),
            ));
        }
        let window_end = ctx.ts_ns - ctx.offset_ns;
        let window_start = window_end - range_expr.range_ns.ns()?;
        let mut out = Vec::new();
        let kept = self.kept_series(sel, metric);
        for ((labels, points), buckets) in series.iter().zip(all_buckets) {
            if !Self::selects(sel, kept, labels, metric) {
                continue;
            }
            let lo = points.partition_point(|(t, _)| *t <= window_start);
            let hi = points.partition_point(|(t, _)| *t <= window_end);
            let mid = |b: &RolledBucket| b.bucket.ts + b.width_ns / 2;
            let first = buckets.partition_point(|b| mid(b) <= window_start);
            let last = buckets.partition_point(|b| mid(b) <= window_end);
            let held = &points[lo..hi];
            let mut raw = held;
            let mut merged: Option<Bucket> = None;
            let mut append = |part: Bucket| {
                merged = Some(merged.map_or(part, |prev| prev.then(&part, 0)));
            };
            for b in &buckets[first..last] {
                let split = raw.partition_point(|(ts, _)| *ts < b.bucket.ts);
                if let Some(part) = Bucket::from_samples(0, &raw[..split]) {
                    append(part);
                }
                raw = &raw[split..];
                append(b.bucket);
            }
            if let Some(part) = Bucket::from_samples(0, raw) {
                append(part);
            }
            // The sample at the window end sits in the bucket that starts there, which the
            // midpoint rule leaves out. Count only that one sample, and only when raw does not.
            let at_end = (held.last().map(|(t, _)| *t) != Some(window_end))
                .then(|| rolled_end_sample(buckets, window_end))
                .flatten();
            if let Some(part) = at_end {
                append(part);
            }
            let Some(merged) = merged else {
                continue;
            };
            if let Some(v) = apply_bucket_fn(name, &merged, window_start, window_end) {
                out.push((
                    crate::ast::shared_labels(labels.with("__name__", metric)),
                    v,
                ));
            }
        }
        Ok(InstantVector { series: out })
    }

    pub(super) fn eval_range_fn(
        &self,
        name: &str,
        range_expr: &RangeExpr,
        call: &CallExpr,
        ctx: EvalContext,
        step_ctx: EvalContext,
    ) -> Result<InstantVector> {
        if let (Some(rolled), Expr::Selector(sel)) = (self.rolled, &*range_expr.expr) {
            if let Some(metric) = sel
                .metric_name
                .as_deref()
                .filter(|m| rolled.contains_key(*m))
            {
                return self.eval_rolled_range_fn(name, metric, sel, range_expr, ctx, rolled);
            }
        }
        let windows = self.eval_range_windows(range_expr, ctx)?;

        // absent_over_time: emits 1 (with the selector's equality labels)
        // when NO series had samples in the window — Prometheus semantics.
        if name == "absent_over_time" {
            let has_hist = self
                .hist_range_windows(range_expr, ctx)?
                .is_some_and(|w| !w.is_empty());
            if windows.is_empty() && !has_hist {
                // Only a matrix selector lends its labels; a subquery result has none (engine.go
                // createLabelsForAbsentFunction is called with the MatrixSelector only).
                if let (crate::ast::Expr::Selector(sel), None) =
                    (&*range_expr.expr, &range_expr.step_ns)
                {
                    let labels = super::calls::absent_labels(&sel.matchers);
                    return Ok(InstantVector {
                        series: vec![(crate::ast::shared_labels(labels), 1.0)],
                    });
                }
                return Ok(InstantVector {
                    series: vec![(crate::ast::shared_labels(LabelSet::default()), 1.0)],
                });
            }
            return Ok(InstantVector::default());
        }

        // Scalar parameters are evaluated once per step, at the step time (not the @ pin).
        // quantile_over_time reads φ first; predict_linear reads the horizon second;
        // double_exponential_smoothing reads sf and tf after the range.
        let scalars: Vec<f64> = match name {
            "quantile_over_time" => call
                .args
                .first()
                .map(|a| self.eval_scalar(a, step_ctx))
                .transpose()?
                .into_iter()
                .collect(),
            "predict_linear" => call
                .args
                .get(1)
                .map(|a| self.eval_scalar(a, step_ctx))
                .transpose()?
                .into_iter()
                .collect(),
            "integral" => call
                .args
                .get(1)
                .map(|a| self.eval_scalar(a, step_ctx))
                .transpose()?
                .into_iter()
                .collect(),
            "double_exponential_smoothing" | "holt_winters" => call
                .args
                .iter()
                .filter(|a| !matches!(a, Expr::Range(_)))
                .map(|a| self.eval_scalar(a, step_ctx))
                .collect::<Result<Vec<f64>>>()?,
            _ => Vec::new(),
        };
        let mut out = Vec::with_capacity(windows.len());
        // The range's width is the same for every series of the step.
        let range_ns = range_expr.range_ns.ns()?;
        // One buffer for every window of this step, refilled per series, so the loop allocates once.
        let mut vals: Vec<(i64, f64)> = Vec::new();
        for (labels, samples) in windows {
            vals.clear();
            vals.extend(samples.iter().map(|s| (s.timestamp_ns, s.value)));
            // `changes` / `resets` anchored: keep the last sample at or before the plain
            // window start, then every sample after it (Prometheus pickFirstSampleIndices).
            if range_expr.modifier == Some(crate::ast::RangeModifier::Anchored)
                && matches!(name, "changes" | "resets")
            {
                let plain_start = ctx.ts_ns - ctx.offset_ns - range_expr.range_ns.ns()?;
                let boundary = vals.partition_point(|(t, _)| *t <= plain_start);
                // Nothing strictly after the plain start: Prometheus emits no series.
                if boundary == vals.len() {
                    continue;
                }
                vals.drain(..boundary.saturating_sub(1));
            }
            let val = apply_range_fn(
                name,
                &vals,
                range_expr,
                range_ns,
                ctx,
                self.lookback_ns,
                &scalars,
            )?;
            if let Some(v) = val {
                out.push((labels, v));
            }
        }
        Ok(InstantVector { series: out })
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::apply_bucket_fn;
    use crate::lang::generated::FUNCTIONS;
    use parqtel_core::storage::rollup::Bucket;

    /// Every registry row flagged `rollup` must be answerable from a bucket.
    #[test]
    fn rollup_flag_matches_bucket_implementation() {
        let bucket = Bucket::from_samples(0, &[(0, 1.0), (10, 2.0), (20, 4.0)]).unwrap();
        for f in FUNCTIONS.iter().filter(|f| f.rollup) {
            assert!(
                apply_bucket_fn(f.name, &bucket, 0, 20).is_some(),
                "{}",
                f.name
            );
        }
    }
}
