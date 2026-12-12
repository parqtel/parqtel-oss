//! Exponential native histogram math, ported from Prometheus `FloatHistogram`
//! (model/histogram/float_histogram.go, generic.go) and `HistogramQuantile` / `HistogramFraction`
//! (promql/quantile.go). Counter reset hints are not modelled: every reset is detected from the
//! bucket counts, as upstream does for `UnknownCounterReset`.

use std::collections::BTreeMap;

/// The bucket layout of an exponential histogram; count and sum live on [`crate::ast::HistSample`].
#[derive(Debug, Clone, PartialEq)]
pub struct ExpBuckets {
    pub schema: i32,
    pub zero_threshold: f64,
    pub zero_count: f64,
    /// Prometheus bucket index to count. Positive bucket `i` covers `(bound(i-1), bound(i)]`.
    pub positive: BTreeMap<i32, f64>,
    /// Negative bucket `i` covers `[-bound(i), -bound(i-1))`.
    pub negative: BTreeMap<i32, f64>,
}

/// One decoded bucket, as upstream `Bucket[float64]`.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Bucket {
    lower: f64,
    upper: f64,
    count: f64,
}

/// Custom-bucket (NHCB) buckets in ascending order: `(-Inf, b0]`, `(b0, b1]`, ..., `(bn, +Inf]`.
pub(crate) fn custom_buckets(bounds: &[f64], counts: &[f64]) -> Vec<Bucket> {
    counts
        .iter()
        .enumerate()
        .map(|(i, &count)| Bucket {
            lower: if i == 0 {
                f64::NEG_INFINITY
            } else {
                bounds[i - 1]
            },
            upper: bounds.get(i).copied().unwrap_or(f64::INFINITY),
            count,
        })
        .collect()
}

/// HistogramFraction (quantile.go:405) for custom buckets: linear interpolation, the first bucket
/// starts at 0 when its upper bound is positive, and the infinite buckets contribute nothing inside.
pub(crate) fn custom_fraction(
    bounds: &[f64],
    counts: &[f64],
    lower: f64,
    upper: f64,
    count: f64,
    sum: f64,
) -> f64 {
    fraction_over(
        &custom_buckets(bounds, counts),
        Layout::Custom,
        lower,
        upper,
        count,
        sum,
    )
}

#[derive(Clone, Copy)]
enum Layout {
    Custom,
    /// Exponential, with whether each side has buckets (zero-bucket bound rule).
    Exp {
        has_negative: bool,
        has_positive: bool,
    },
}

/// Upper bound of bucket `idx` (getBoundExponential, generic.go:618). The last finite bucket ends
/// at `f64::MAX` so that ±Inf observations land in the bucket above it.
pub fn bound(idx: i32, schema: i32) -> f64 {
    if schema < 0 {
        let exp = i64::from(idx) << -schema;
        if exp == 1024 {
            return f64::MAX;
        }
        return ldexp(1.0, exp);
    }
    let frac_idx = idx & ((1 << schema) - 1);
    // exponentialBounds[schema][k] = 2^(k / 2^schema - 1).
    let frac = (f64::from(frac_idx) / f64::from(1 << schema) - 1.0).exp2();
    let exp = i64::from(idx >> schema) + 1;
    if frac == 0.5 && exp == 1025 {
        return f64::MAX;
    }
    ldexp(frac, exp)
}

/// `frac * 2^exp` without overflowing the intermediate power.
fn ldexp(frac: f64, exp: i64) -> f64 {
    let exp = exp.clamp(-2200, 2200) as i32;
    // Split so neither factor under- or overflows before the product does.
    let half = exp / 2;
    frac * 2f64.powi(half) * 2f64.powi(exp - half)
}

/// Index of `idx` after reducing `origin` to `target` (targetIdx, float_histogram.go:1435).
fn target_idx(idx: i32, origin: i32, target: i32) -> i32 {
    ((idx - 1) >> (origin - target)) + 1
}

fn reduce(side: &BTreeMap<i32, f64>, origin: i32, target: i32) -> BTreeMap<i32, f64> {
    if origin == target {
        return side.clone();
    }
    let mut out = BTreeMap::new();
    for (&i, &c) in side {
        *out.entry(target_idx(i, origin, target)).or_insert(0.0) += c;
    }
    out
}

/// Fraction of a bucket below `v` (Bucket.FractionBelow, generic.go:177).
fn fraction_below(b: &Bucket, v: f64, linear: bool) -> f64 {
    if linear {
        return (v - b.lower) / (b.upper - b.lower);
    }
    let log_lower = b.lower.abs().log2();
    let log_upper = b.upper.abs().log2();
    let log_v = v.abs().log2();
    if v > 0.0 {
        (log_v - log_lower) / (log_upper - log_lower)
    } else {
        1.0 - ((log_v - log_upper) / (log_lower - log_upper))
    }
}

/// Kahan-compensated `sum + inc` (util/kahansum.Inc).
fn kahan_inc(inc: f64, sum: f64, c: f64) -> (f64, f64) {
    let t = sum + inc;
    let c = if t.is_infinite() {
        0.0
    } else if sum.abs() >= inc.abs() {
        c + ((sum - t) + inc)
    } else {
        c + ((inc - t) + sum)
    };
    (t, c)
}

impl ExpBuckets {
    pub fn from_value(v: &parqtel_core::NativeHistogramValue) -> Self {
        ExpBuckets {
            schema: v.schema,
            zero_threshold: v.zero_threshold,
            zero_count: v.zero_count,
            positive: v.positive.iter().copied().collect(),
            negative: v.negative.iter().copied().collect(),
        }
    }

    /// All buckets in ascending order (allFloatBucketIterator): negative, the zero bucket when
    /// populated, positive; a bucket overlapping the zero bucket is clipped to its threshold.
    fn all_buckets(&self) -> Vec<Bucket> {
        let (s, zt) = (self.schema, self.zero_threshold);
        let mut out = Vec::with_capacity(self.positive.len() + self.negative.len() + 1);
        for (&i, &count) in self.negative.iter().rev() {
            let mut b = Bucket {
                lower: -bound(i, s),
                upper: -bound(i - 1, s),
                count,
            };
            if b.upper < 0.0 && b.upper > -zt {
                b.upper = -zt;
            }
            out.push(b);
        }
        if self.zero_count > 0.0 {
            out.push(Bucket {
                lower: -zt,
                upper: zt,
                count: self.zero_count,
            });
        }
        for (&i, &count) in &self.positive {
            let mut b = Bucket {
                lower: bound(i - 1, s),
                upper: bound(i, s),
                count,
            };
            if b.lower > 0.0 && b.lower < zt {
                b.lower = zt;
            }
            out.push(b);
        }
        out
    }

    /// HistogramQuantile (quantile.go:230) for exponential buckets.
    pub fn quantile(&self, q: f64, count: f64, sum: f64) -> f64 {
        if q < 0.0 {
            return f64::NEG_INFINITY;
        }
        if q > 1.0 {
            return f64::INFINITY;
        }
        if count == 0.0 || q.is_nan() {
            return f64::NAN;
        }
        let all = self.all_buckets();
        let forward = sum.is_nan() || q < 0.5;
        let mut rank = if forward {
            q * count
        } else {
            (1.0 - q) * count
        };
        let mut acc = 0.0;
        let mut bucket = Bucket::default();
        let order: Box<dyn Iterator<Item = &Bucket>> = if forward {
            Box::new(all.iter())
        } else {
            Box::new(all.iter().rev())
        };
        for b in order {
            bucket = *b;
            if b.count == 0.0 {
                continue;
            }
            acc += b.count;
            if acc >= rank {
                break;
            }
        }
        if bucket.lower < 0.0 && bucket.upper > 0.0 {
            if self.negative.is_empty() && !self.positive.is_empty() {
                bucket.lower = 0.0;
            } else if self.positive.is_empty() && !self.negative.is_empty() {
                bucket.upper = 0.0;
            }
        }
        let acc = acc.min(count);
        if acc < rank {
            return if sum.is_nan() { f64::NAN } else { bucket.upper };
        }
        if forward {
            rank -= acc - bucket.count;
        } else {
            rank = acc - rank;
        }
        let fraction = rank / bucket.count;
        if bucket.lower <= 0.0 && bucket.upper >= 0.0 {
            return bucket.lower + (bucket.upper - bucket.lower) * fraction;
        }
        let log_lower = bucket.lower.abs().log2();
        let log_upper = bucket.upper.abs().log2();
        if bucket.lower > 0.0 {
            return (log_lower + (log_upper - log_lower) * fraction).exp2();
        }
        -(log_upper + (log_lower - log_upper) * (1.0 - fraction)).exp2()
    }

    /// HistogramFraction (quantile.go:405) for exponential buckets.
    pub fn fraction(&self, lower: f64, upper: f64, count: f64, sum: f64) -> f64 {
        if count == 0.0 || lower.is_nan() || upper.is_nan() {
            return f64::NAN;
        }
        if lower >= upper {
            return 0.0;
        }
        let layout = Layout::Exp {
            has_negative: !self.negative.is_empty(),
            has_positive: !self.positive.is_empty(),
        };
        fraction_over(&self.all_buckets(), layout, lower, upper, count, sum)
    }
}

fn fraction_over(
    all: &[Bucket],
    layout: Layout,
    lower: f64,
    upper: f64,
    count: f64,
    sum: f64,
) -> f64 {
    {
        if count == 0.0 || lower.is_nan() || upper.is_nan() {
            return f64::NAN;
        }
        if lower >= upper {
            return 0.0;
        }
        let (mut seen, mut rank, mut lower_rank, mut upper_rank) = (0.0, 0.0, 0.0, 0.0);
        let (mut lower_set, mut upper_set) = (false, false);
        let mut next = all.len();
        for (i, b) in all.iter().enumerate() {
            let mut b = *b;
            seen += b.count;
            let mut linear = false;
            match layout {
                Layout::Custom => {
                    linear = true;
                    if b.lower == f64::NEG_INFINITY && b.upper > 0.0 {
                        b.lower = 0.0;
                    }
                }
                Layout::Exp {
                    has_negative,
                    has_positive,
                } if b.lower <= 0.0 && b.upper >= 0.0 => {
                    linear = true;
                    if !has_negative && has_positive {
                        b.lower = 0.0;
                    } else if !has_positive && has_negative {
                        b.upper = 0.0;
                    }
                }
                Layout::Exp { .. } => {}
            }
            let interpolate = |v: f64| {
                if linear {
                    if b.lower == f64::NEG_INFINITY {
                        return b.count;
                    }
                    rank + b.count * fraction_below(&b, v, true)
                } else {
                    rank + b.count * fraction_below(&b, v, false)
                }
            };
            if !lower_set && b.lower >= lower {
                lower_rank = rank;
                lower_set = true;
            }
            if !upper_set && b.lower >= upper {
                upper_rank = rank;
                upper_set = true;
            }
            if lower_set && upper_set {
                next = i + 1;
                break;
            }
            if !lower_set && b.lower < lower && b.upper > lower {
                lower_rank = interpolate(lower);
                lower_set = true;
            }
            if !upper_set && b.lower < upper && b.upper > upper {
                upper_rank = interpolate(upper);
                upper_set = true;
            }
            if lower_set && upper_set {
                next = i + 1;
                break;
            }
            rank += b.count;
        }
        let total = if sum.is_nan() {
            seen + all[next.min(all.len())..]
                .iter()
                .map(|b| b.count)
                .sum::<f64>()
        } else {
            count
        };
        if !lower_set || lower_rank > total {
            lower_rank = total;
        }
        if !upper_set || upper_rank > total {
            upper_rank = total;
        }
        (upper_rank - lower_rank) / count
    }
}

impl ExpBuckets {
    /// Population variance over bucket representatives (histogramVariance, functions.go:2439):
    /// geometric bucket means, zero for the zero bucket.
    pub fn variance(&self, count: f64, sum: f64) -> f64 {
        let mean = sum / count;
        let (mut var, mut c) = (0.0, 0.0);
        for b in self.all_buckets() {
            if b.count == 0.0 {
                continue;
            }
            let val = if b.lower <= 0.0 && b.upper >= 0.0 {
                0.0
            } else {
                let g = (b.upper * b.lower).sqrt();
                if b.upper < 0.0 {
                    -g
                } else {
                    g
                }
            };
            let delta = val - mean;
            (var, c) = kahan_inc(b.count * delta * delta, var, c);
        }
        (var + c) / count
    }

    /// zeroCountForLargerThreshold (float_histogram.go:1018): the zero count this histogram would
    /// have with a threshold of at least `larger`, and the threshold actually needed so it does
    /// not fall inside a populated bucket.
    fn zero_count_for(&self, mut larger: f64) -> (f64, f64) {
        if larger == self.zero_threshold {
            return (self.zero_count, larger);
        }
        let s = self.schema;
        'outer: loop {
            let mut zc = self.zero_count;
            for (&i, &c) in &self.positive {
                let (lower, upper) = (bound(i - 1, s), bound(i, s));
                if lower >= larger {
                    break;
                }
                zc += c;
                if upper > larger {
                    if c != 0.0 {
                        larger = upper;
                    }
                    break;
                }
            }
            for (&i, &c) in &self.negative {
                let (lower, upper) = (-bound(i, s), -bound(i - 1, s));
                if upper <= -larger {
                    break;
                }
                zc += c;
                if lower < -larger {
                    if c != 0.0 {
                        larger = -lower;
                        continue 'outer;
                    }
                    break;
                }
            }
            return (zc, larger);
        }
    }

    /// Drops the buckets now inside the zero bucket (trimBucketsInZeroBucket).
    fn trim_zero_bucket(&mut self) {
        let (s, zt) = (self.schema, self.zero_threshold);
        self.positive.retain(|&i, _| bound(i - 1, s) >= zt);
        self.negative.retain(|&i, _| bound(i - 1, s) >= zt);
    }

    /// reconcileZeroBuckets (float_histogram.go:1135): widens `self`'s zero bucket to cover
    /// `other`'s and returns the zero count `other` would have with that threshold.
    fn reconcile(&mut self, other: &ExpBuckets) -> f64 {
        let mut other_count = other.zero_count;
        let mut other_threshold = other.zero_threshold;
        while other_threshold != self.zero_threshold {
            if self.zero_threshold > other_threshold {
                (other_count, other_threshold) = other.zero_count_for(self.zero_threshold);
            }
            if other_threshold > self.zero_threshold {
                (self.zero_count, self.zero_threshold) = self.zero_count_for(other_threshold);
                self.trim_zero_bucket();
            }
        }
        other_count
    }

    /// `self + other`, or `self - other` with `negate` (FloatHistogram.Add / Sub): zero buckets are
    /// reconciled, then the finer histogram is reduced to the coarser schema.
    pub fn combine(&self, other: &ExpBuckets, negate: bool) -> ExpBuckets {
        let sign = if negate { -1.0 } else { 1.0 };
        let mut h = self.clone();
        let other_zero = h.reconcile(other);
        h.zero_count += sign * other_zero;
        let target = h.schema.min(other.schema);
        if h.schema > target {
            h.positive = reduce(&h.positive, h.schema, target);
            h.negative = reduce(&h.negative, h.schema, target);
            h.schema = target;
        }
        let zt = h.zero_threshold;
        let add = |dst: &mut BTreeMap<i32, f64>, src: &BTreeMap<i32, f64>| {
            for (i, c) in reduce(src, other.schema, target) {
                // addBuckets: buckets of `other` within the zero bucket are already in its count.
                if bound(i, target) <= zt {
                    continue;
                }
                *dst.entry(i).or_insert(0.0) += sign * c;
            }
        };
        add(&mut h.positive, &other.positive);
        add(&mut h.negative, &other.negative);
        h
    }

    pub fn scale(&self, f: f64) -> ExpBuckets {
        let mut h = self.clone();
        h.zero_count *= f;
        h.positive.values_mut().for_each(|c| *c *= f);
        h.negative.values_mut().for_each(|c| *c *= f);
        h
    }

    /// DetectReset (float_histogram.go:774) after the total-count check, for two exponential
    /// histograms: a finer schema, a narrower zero bucket, a smaller zero count, or any bucket of
    /// `prev` that fell or vanished is a reset.
    pub fn is_reset_after(&self, prev: &ExpBuckets) -> bool {
        if self.schema > prev.schema || self.zero_threshold < prev.zero_threshold {
            return true;
        }
        let (prev_zero, threshold) = prev.zero_count_for(self.zero_threshold);
        if threshold != self.zero_threshold || self.zero_count < prev_zero {
            return true;
        }
        let (s, zt) = (self.schema, self.zero_threshold);
        let fell = |curr: &BTreeMap<i32, f64>, prev_side: &BTreeMap<i32, f64>| {
            reduce(prev_side, prev.schema, s)
                .into_iter()
                .filter(|&(i, _)| bound(i, s) > zt)
                .any(|(i, pc)| match curr.get(&i) {
                    Some(&cc) => cc < pc,
                    None => pc != 0.0,
                })
        };
        fell(&self.positive, &prev.positive) || fell(&self.negative, &prev.negative)
    }
}

/// Midpoint of the surviving interval (computeMidpoint, float_histogram.go:2392).
fn trim_midpoint(lo: f64, hi: f64, positive: bool, linear: bool) -> f64 {
    if lo.is_infinite() {
        if hi.is_infinite() {
            return 0.0;
        }
        return if hi > 0.0 { hi / 2.0 } else { hi };
    }
    if hi.is_infinite() {
        return lo;
    }
    if linear {
        return (lo + hi) / 2.0;
    }
    let g = (lo * hi).abs().sqrt();
    if positive {
        g
    } else {
        -g
    }
}

/// A bucket with an infinite bound (handleInfinityBuckets, float_histogram.go:2267).
fn trim_infinite(b: &Bucket, rhs: f64, upper: bool) -> (f64, f64) {
    let zero_if_inf = |x: f64| if x.is_infinite() { 0.0 } else { x };
    if b.lower == f64::NEG_INFINITY {
        if upper {
            if rhs >= b.upper {
                return (b.count, 0.0);
            }
            if rhs > 0.0 && b.upper > 0.0 && b.upper.is_finite() {
                return (b.count * rhs / b.upper, rhs / 2.0);
            }
            if b.upper <= 0.0 {
                return (b.count, rhs);
            }
            return (0.0, zero_if_inf(b.upper));
        }
        if rhs <= b.lower {
            return (b.count, 0.0);
        }
        if rhs >= 0.0 && b.upper > rhs && b.upper.is_finite() {
            return (b.count * (1.0 - rhs / b.upper), (rhs + b.upper) / 2.0);
        }
        return (0.0, zero_if_inf(b.upper));
    }
    if upper {
        return (0.0, zero_if_inf(b.lower));
    }
    if rhs >= b.lower {
        return (b.count, rhs);
    }
    (0.0, zero_if_inf(b.lower))
}

/// trimBucket (float_histogram.go:2241): the count kept against `rhs` and its midpoint.
fn trim_bucket(b: &Bucket, rhs: f64, upper: bool, positive: bool, linear: bool) -> (f64, f64) {
    let (keep_all, contains) = if upper {
        (b.upper <= rhs, b.lower < rhs)
    } else {
        (b.lower >= rhs, b.upper > rhs)
    };
    if keep_all {
        return (b.count, trim_midpoint(b.lower, b.upper, positive, linear));
    }
    if !contains {
        return (0.0, 0.0);
    }
    if b.lower.is_infinite() || b.upper.is_infinite() {
        return trim_infinite(b, rhs, upper);
    }
    let under = if rhs <= b.lower {
        0.0
    } else if rhs >= b.upper {
        b.count
    } else {
        b.count * fraction_below(b, rhs, linear)
    };
    if upper {
        (under, trim_midpoint(b.lower, rhs, positive, linear))
    } else {
        (
            b.count - under,
            trim_midpoint(rhs, b.upper, positive, linear),
        )
    }
}

/// computeZeroBucketTrim (float_histogram.go:2339).
fn trim_zero(
    zt: f64,
    count: f64,
    rhs: f64,
    has_neg: bool,
    has_pos: bool,
    upper: bool,
) -> (f64, f64) {
    let lower = if has_pos && !has_neg { 0.0 } else { -zt };
    let up = if has_neg && !has_pos { 0.0 } else { zt };
    let (fraction, mid) = if upper {
        if rhs <= lower {
            return (0.0, 0.0);
        }
        if rhs >= up {
            return (count, (lower + up) / 2.0);
        }
        ((rhs - lower) / (up - lower), (lower + rhs) / 2.0)
    } else {
        if rhs <= lower {
            return (count, (lower + up) / 2.0);
        }
        if rhs >= up {
            return (0.0, 0.0);
        }
        ((up - rhs) / (up - lower), (rhs + up) / 2.0)
    };
    (count * fraction, mid)
}

impl ExpBuckets {
    /// FloatHistogram.TrimBuckets for exponential buckets: the trimmed layout plus the new count
    /// and sum, or `None` when nothing was trimmed (count and sum then stay as they are).
    pub fn trim(&self, rhs: f64, upper: bool) -> (ExpBuckets, Option<(f64, f64)>) {
        let (s, zt) = (self.schema, self.zero_threshold);
        let mut out = self.clone();
        let (mut count, mut sum, mut trimmed) = (0.0, 0.0, false);
        let mut side = |dst: &mut BTreeMap<i32, f64>, positive: bool| {
            for (&i, c) in dst.iter_mut() {
                if *c == 0.0 {
                    continue;
                }
                let b = if positive {
                    Bucket {
                        lower: bound(i - 1, s),
                        upper: bound(i, s),
                        count: *c,
                    }
                } else {
                    Bucket {
                        lower: -bound(i, s),
                        upper: -bound(i - 1, s),
                        count: *c,
                    }
                };
                let (keep, mid) = trim_bucket(&b, rhs, upper, positive, false);
                count += keep;
                sum += mid * keep;
                if keep != *c {
                    *c = keep;
                    trimmed = true;
                }
            }
            dst.retain(|_, c| *c != 0.0);
        };
        let (has_pos, has_neg) = (
            self.positive.values().any(|c| *c != 0.0),
            self.negative.values().any(|c| *c != 0.0),
        );
        side(&mut out.positive, true);
        side(&mut out.negative, false);
        if self.zero_count > 0.0 {
            let (keep, mid) = trim_zero(zt, self.zero_count, rhs, has_neg, has_pos, upper);
            if keep != self.zero_count {
                out.zero_count = keep;
                trimmed = true;
            }
            sum += mid * keep;
            count += keep;
        }
        (out, trimmed.then_some((count, sum)))
    }
}

/// FloatHistogram.TrimBuckets for custom buckets: per-bucket kept counts, and the new count and
/// sum when something was trimmed.
pub(crate) fn custom_trim(
    bounds: &[f64],
    counts: &[f64],
    rhs: f64,
    upper: bool,
) -> (Vec<f64>, Option<(f64, f64)>) {
    let (mut count, mut sum, mut trimmed) = (0.0, 0.0, false);
    let kept = custom_buckets(bounds, counts)
        .iter()
        .map(|b| {
            if b.count == 0.0 {
                return 0.0;
            }
            let (keep, mid) = trim_bucket(b, rhs, upper, true, true);
            count += keep;
            sum += mid * keep;
            trimmed |= keep != b.count;
            keep
        })
        .collect();
    (kept, trimmed.then_some((count, sum)))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    fn hist(schema: i32, zt: f64, zc: f64, pos: &[(i32, f64)], neg: &[(i32, f64)]) -> ExpBuckets {
        ExpBuckets {
            schema,
            zero_threshold: zt,
            zero_count: zc,
            positive: pos.iter().copied().collect(),
            negative: neg.iter().copied().collect(),
        }
    }

    fn close(a: f64, b: f64) -> bool {
        (a - b).abs() <= 1e-12 * a.abs().max(b.abs()).max(1.0)
    }

    #[test]
    fn bounds_match_upstream_table_and_overflow_bucket() {
        // exponentialBounds schema 1: {0.5, 0.7071067811865475}; bucket 1 of schema 0 ends at 1.
        assert_eq!(bound(0, 0), 1.0);
        assert_eq!(bound(1, 0), 2.0);
        assert!(close(bound(-1, 1), 0.7071067811865475));
        assert!(close(bound(1, 1), 2f64.sqrt()));
        assert_eq!(bound(2, -1), 16.0);
        // The last finite bucket ends at f64::MAX, the next one at +Inf.
        assert_eq!(bound(1024, 0), f64::MAX);
        assert_eq!(bound(1025, 0), f64::INFINITY);
        assert_eq!(bound(512, -1), f64::MAX);
    }

    #[test]
    fn quantile_follows_upstream_log_interpolation_and_zero_bucket() {
        // native_histograms.test: {{schema:0 count:4 sum:6 z_bucket:1 buckets:[1 1 1]}}, positive
        // buckets 0..2 cover (0.5,1], (1,2], (2,4]; zero bucket [-0.001, 0.001].
        let h = hist(0, 0.001, 1.0, &[(0, 1.0), (1, 1.0), (2, 1.0)], &[]);
        // q=0.5 (reverse walk): rank 2 from the top fills buckets 2 and 1 exactly, so the result is
        // bucket 1's lower bound, 1 (the top of the second observation from below).
        assert!(close(h.quantile(0.5, 4.0, 6.0), 1.0));
        // q=0.75 (reverse walk): rank 1 from the top fills bucket 2 exactly; rank = acc - rank = 0,
        // so the result is that bucket's lower bound.
        assert!(close(h.quantile(0.75, 4.0, 6.0), 2.0));
        // q=0.1 (forward): rank 0.4 in the zero bucket, which has only positive neighbours, so it
        // interpolates linearly over [0, 0.001].
        assert!(close(h.quantile(0.1, 4.0, 6.0), 0.0004));
        // q=0.375: rank 1.5 is half way into bucket 0 on a log scale: 2^-0.5.
        assert!(close(h.quantile(0.375, 4.0, 6.0), 0.5f64.sqrt()));
        assert_eq!(h.quantile(-1.0, 4.0, 6.0), f64::NEG_INFINITY);
        assert!(h.quantile(0.5, 0.0, 0.0).is_nan());
    }

    #[test]
    fn negative_buckets_mirror_the_interpolation() {
        // One negative bucket [-2, -1): the median sits at -sqrt(2).
        let h = hist(0, 0.0, 0.0, &[], &[(1, 2.0)]);
        assert!(close(h.quantile(0.5, 2.0, -3.0), -(2f64.sqrt())));
        assert!(close(
            h.fraction(f64::NEG_INFINITY, -(2f64.sqrt()), 2.0, -3.0),
            0.5
        ));
    }

    #[test]
    fn fraction_interpolates_exponentially_and_linearly_in_the_zero_bucket() {
        let h = hist(0, 0.001, 1.0, &[(0, 1.0), (1, 1.0), (2, 1.0)], &[]);
        assert!(close(h.fraction(0.0, f64::INFINITY, 4.0, 6.0), 1.0));
        // Up to sqrt(2): zero bucket, bucket 0, half of bucket 1 on a log scale.
        assert!(close(
            h.fraction(f64::NEG_INFINITY, 2f64.sqrt(), 4.0, 6.0),
            2.5 / 4.0
        ));
        // Inside the zero bucket [0, 0.001]: linear.
        assert!(close(h.fraction(0.0, 0.0005, 4.0, 6.0), 0.5 / 4.0));
        assert_eq!(h.fraction(2.0, 1.0, 4.0, 6.0), 0.0);
    }

    #[test]
    fn variance_uses_geometric_means_and_zero_for_the_zero_bucket() {
        let h = hist(0, 0.001, 1.0, &[(1, 1.0)], &[]);
        // Values 0 and sqrt(2), mean from sum 1: ((0-0.5)^2 + (sqrt2-0.5)^2) / 2.
        let want = (0.25 + (2f64.sqrt() - 0.5).powi(2)) / 2.0;
        assert!(close(h.variance(2.0, 1.0), want));
    }

    #[test]
    fn combine_reduces_to_the_lower_schema_and_reconciles_zero_buckets() {
        // Schema-1 buckets 1 (1,1.41], 2 (1.41,2] and 3 (2,2.83] reduce by targetIdx ((i-1)>>1)+1 to
        // schema-0 buckets 1 (1,2], 1 and 2 (2,4].
        let fine = hist(1, 0.0, 0.0, &[(1, 1.0), (2, 2.0), (3, 4.0)], &[]);
        let coarse = hist(0, 0.0, 0.0, &[(1, 10.0)], &[]);
        let sum = fine.combine(&coarse, false);
        assert_eq!(sum.schema, 0);
        // targetIdx(1,1,0)=1, (2)->1, (3)->2.
        assert_eq!(sum.positive.get(&1), Some(&13.0));
        assert_eq!(sum.positive.get(&2), Some(&4.0));
        // A wider zero bucket on one side absorbs the other side's buckets below it.
        let wide = hist(0, 1.0, 1.0, &[(1, 1.0)], &[]);
        let narrow = hist(0, 0.001, 0.0, &[(0, 3.0), (1, 1.0)], &[]);
        let s = narrow.combine(&wide, false);
        assert_eq!((s.zero_threshold, s.zero_count), (1.0, 4.0));
        assert_eq!(s.positive.get(&1), Some(&2.0));
        assert!(!s.positive.contains_key(&0));
    }

    #[test]
    fn reset_detection_follows_detect_reset() {
        let prev = hist(0, 0.001, 1.0, &[(1, 2.0), (2, 1.0)], &[]);
        assert!(!hist(0, 0.001, 1.0, &[(1, 2.0), (2, 3.0)], &[]).is_reset_after(&prev));
        // A bucket fell.
        assert!(hist(0, 0.001, 1.0, &[(1, 1.0), (2, 9.0)], &[]).is_reset_after(&prev));
        // A populated bucket vanished.
        assert!(hist(0, 0.001, 1.0, &[(1, 5.0)], &[]).is_reset_after(&prev));
        // Only the schema got finer: always a reset.
        assert!(hist(1, 0.001, 1.0, &[(1, 2.0), (3, 1.0)], &[]).is_reset_after(&prev));
        // A coarser schema with the merged counts is not.
        let fine = hist(1, 0.001, 0.0, &[(1, 1.0), (2, 1.0)], &[]);
        assert!(!hist(0, 0.001, 0.0, &[(1, 2.0)], &[]).is_reset_after(&fine));
    }
}
