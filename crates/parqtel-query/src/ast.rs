//! PromQL-compatible AST for composed queries.
//!
//! A real grammar rather than single-function dispatch, so queries
//! compose — `sum by (job) (rate(x[5m]))`, `a / b`, `on()` vector matching,
//! subqueries, and function pipelines evaluate on a per-step matrix model.

use crate::models::Sample;
use parqtel_core::LabelSet;
use std::collections::HashMap;

/// A parsed PromQL expression.
#[derive(Debug, Clone)]
pub enum Expr {
    /// `metric_name{matchers}` or bare `metric_name`
    Selector(SelectorExpr),
    /// `<number>` scalar literal
    Number(f64),
    /// `"text"` string literal — valid only as function/aggregation
    /// parameters (label_replace, label_join, count_values,
    /// sort_by_label). PromQL has no string vectors.
    Str(String),
    /// `fn(args...)` — instant-vector transforms and scalar helpers.
    Call(CallExpr),
    /// `agg [by|without (labels)] (expr)`
    Aggregation(AggregationExpr),
    /// `expr[range][[offset]]` or subquery `expr[range:step]`
    Range(RangeExpr),
    /// `a op b` and `a op ignoring/on(...) b`
    Binary(BinaryExpr),
    /// `(expr)` — parenthesized grouping (dropped after parsing)
    Paren(Box<Expr>),
    /// `-expr` or `+expr`. Kept as written so the printer matches Prometheus `String()`.
    Unary(UnaryOp, Box<Expr>),
}

impl Expr {
    /// Every metric selector in the expression.
    pub fn selectors(&self) -> Vec<&SelectorExpr> {
        let mut out = Vec::new();
        let mut pending = vec![self];
        while let Some(e) = pending.pop() {
            match e {
                Expr::Selector(s) => out.push(s),
                Expr::Call(c) => pending.extend(&c.args),
                Expr::Aggregation(a) => {
                    pending.push(&a.expr);
                    pending.extend(a.param.as_deref());
                }
                Expr::Range(r) => pending.push(&r.expr),
                Expr::Binary(b) => pending.extend([b.lhs.as_ref(), b.rhs.as_ref()]),
                Expr::Paren(x) | Expr::Unary(_, x) => pending.push(x),
                Expr::Number(_) | Expr::Str(_) => {}
            }
        }
        out
    }
}

/// Prefix operator of [`Expr::Unary`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnaryOp {
    Neg,
    Pos,
}

/// Metric selector with optional label matchers.
#[derive(Debug, Clone)]
pub struct SelectorExpr {
    pub metric_name: Option<String>,
    pub matchers: Vec<crate::matcher::LabelMatcher>,
    /// `offset <d>` as written (`Some(0)` for `offset 0s`); negative looks forward.
    pub offset_ns: Option<Dur>,
    /// `@ <t>`: evaluate at this time instead of the step time.
    pub at_ns: Option<AtTime>,
    /// Experimental `anchored` / `smoothed` on a bare selector (PromQL only).
    pub modifier: Option<RangeModifier>,
}

/// Function call. Args can themselves be any expression.
#[derive(Debug, Clone)]
pub struct CallExpr {
    pub name: String,
    pub args: Vec<Expr>,
}

/// Aggregation over an instant vector.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregationOp {
    Sum,
    Avg,
    Min,
    Max,
    Count,
    Stddev,
    Stdvar,
    CountValues,
    TopK,
    BottomK,
    Quantile,
    Group,
    LimitK,
    LimitRatio,
}

/// `sum by (l1, l2) (...)` grouping modifier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Grouping {
    /// No modifier: aggregate across all series into one result.
    None,
    /// `by (labels)` — keep only these labels.
    By(Vec<String>),
    /// `without (labels)` — keep all except these labels (plus __name__).
    Without(Vec<String>),
}

#[derive(Debug, Clone)]
pub struct AggregationExpr {
    pub op: AggregationOp,
    pub grouping: Grouping,
    pub param: Option<Box<Expr>>, // topk/bottomk N, quantile φ, count_values label
    pub expr: Box<Expr>,
}

/// Experimental range modifier (`[d] anchored` / `[d] smoothed`), PromQL only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeModifier {
    Anchored,
    Smoothed,
}

/// The step after a range's colon. `Omitted` is `[5m:]`: still a subquery, with the default step.
#[derive(Debug, Clone)]
pub enum SubqueryStep {
    /// A plain range selector `[5m]`: no colon.
    None,
    /// A subquery with an explicit step, `[5m:1m]`.
    Explicit(Dur),
    /// A subquery whose step is omitted, `[5m:]`.
    Omitted,
}

/// Range selector / subquery.
#[derive(Debug, Clone)]
pub struct RangeExpr {
    pub expr: Box<Expr>,
    /// Window duration.
    pub range_ns: Dur,
    /// Subquery resolution step (None = plain range selector).
    pub step_ns: Option<Dur>,
    /// `[5m:]`: a subquery whose step was omitted. `step_ns` then holds the default step, and the
    /// printer writes the omission back out.
    pub subquery_omitted: bool,
    /// `offset <d>` after the range; negative looks forward.
    pub offset_ns: Dur,
    /// `@ <t>`: evaluate at this time instead of the step time.
    pub at_ns: Option<AtTime>,
    /// Experimental window modifier after the range; `None` is the default extrapolated window.
    pub modifier: Option<RangeModifier>,
}

/// Binary operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinaryOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    /// `atan2` as an infix operator: `y atan2 x` is `atan2(y, x)`.
    Atan2,
    Pow,
    Eq,
    Ne,
    Gt,
    Lt,
    Ge,
    Le,
    And,
    Or,
    Unless,
    /// `</`: trims a native histogram to observations below the scalar (TRIM_UPPER).
    TrimUpper,
    /// `>/`: trims a native histogram to observations above the scalar (TRIM_LOWER).
    TrimLower,
}

impl BinaryOp {
    pub fn is_comparison(&self) -> bool {
        matches!(
            self,
            BinaryOp::Eq | BinaryOp::Ne | BinaryOp::Gt | BinaryOp::Lt | BinaryOp::Ge | BinaryOp::Le
        )
    }
}

/// Vector-to-vector matching modifier.
#[derive(Debug, Clone)]
pub enum VectorMatch {
    /// No modifier: match on ALL labels (except __name__).
    All,
    /// `on (labels)` — match only on these labels.
    On(Vec<String>),
    /// `ignoring (labels)` — match on all except these.
    Ignoring(Vec<String>),
}

/// `group_left` / `group_right` with optional result labels.
#[derive(Debug, Clone)]
pub enum MatchCardinality {
    OneToOne,
    ManyToOne(Vec<String>),
    OneToMany(Vec<String>),
}

#[derive(Debug, Clone)]
pub struct BinaryExpr {
    pub op: BinaryOp,
    pub lhs: Box<Expr>,
    pub rhs: Box<Expr>,
    pub matching: Option<(VectorMatch, MatchCardinality)>,
    /// `bool` modifier: comparisons return 0/1 instead of filtering.
    pub return_bool: bool,
    /// `fill` / `fill_left` / `fill_right` (PromQL, experimental): value substituted
    /// for a missing left (`lhs`) or right (`rhs`) side of a vector match.
    pub fill: FillValues,
}

/// Fill values for the left and right side of a binary vector match.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct FillValues {
    pub lhs: Option<f64>,
    pub rhs: Option<f64>,
}

/// Shared, immutable label set for one series.
///
/// A `LabelSet` is a `BTreeMap<String, String>`, so cloning it costs one heap
/// allocation per label plus a fresh tree node. The evaluator used to clone a
/// series' labels **once per step**: a 1 000-series × 1 000-step panel is
/// ~20M string allocations whose results are all identical, because every step
/// sees the same series.
///
/// Labels are therefore shared behind an `Arc`. Cloning becomes a refcount
/// bump. Operators that genuinely change labels — aggregations, `label_replace`,
/// `label_join` — build a new `LabelSet` and wrap it in a fresh `Arc`;
/// everything that merely passes a series through clones the `Arc`.
pub type SharedLabels = std::sync::Arc<LabelSet>;

/// Wraps a freshly built label set for a new series.
pub fn shared_labels(labels: LabelSet) -> SharedLabels {
    std::sync::Arc::new(labels)
}

/// An evaluated instant vector at one timestamp: series → value.
/// Ordered map semantics come from sorting at the end of evaluation.
#[derive(Debug, Clone, Default)]
pub struct InstantVector {
    pub series: Vec<(SharedLabels, f64)>,
}

impl InstantVector {
    pub fn get(&self, labels: &LabelSet) -> Option<f64> {
        self.series
            .iter()
            .find(|(ls, _)| ls.as_ref() == labels)
            .map(|(_, v)| *v)
    }
    pub fn is_empty(&self) -> bool {
        self.series.is_empty()
    }
}

/// The time an `@` modifier pins evaluation to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AtTime {
    /// A fixed timestamp in ns.
    Fixed(i64),
    /// `@ start()`: the query window's start, resolved by the evaluator.
    Start,
    /// `@ end()`: the query window's end, resolved by the evaluator.
    End,
}

/// Evaluated range vector: per-series windows for a single step.
pub type RangeVector = Vec<(SharedLabels, Vec<Sample>)>;

/// Evaluation context for one step of a range query.
#[derive(Debug, Clone, Copy)]
pub struct EvalContext {
    /// Timestamp of this evaluation step.
    pub ts_ns: i64,
    /// Range-selector window duration.
    pub range_ns: i64,
    pub offset_ns: i64,
    /// Subquery resolution step (if inside a subquery).
    pub subquery_step_ns: Option<i64>,
}

impl EvalContext {
    /// The context an `@ <t>` modifier evaluates in: pinned to `t`, ignoring the step.
    pub fn at(self, at_ns: Option<i64>) -> Self {
        match at_ns {
            Some(ts_ns) => Self {
                ts_ns,
                offset_ns: 0,
                ..self
            },
            None => self,
        }
    }
}

/// Raw sample source for the evaluator: metric name → per-series points
/// (already filtered by matchers, sorted by timestamp).
///
/// Labels are shared, so the per-step evaluation clones `Arc`s rather than
/// whole label sets. See [`SharedLabels`].
pub type SeriesData = HashMap<String, Vec<(SharedLabels, Vec<(i64, f64)>)>>;

/// One rollup bucket of a series, with the width of the tier it came from.
#[derive(Debug, Clone, Copy)]
pub struct RolledBucket {
    pub width_ns: i64,
    pub bucket: parqtel_core::storage::rollup::Bucket,
}

/// Rollup history of one metric, **parallel to [`SeriesData`]**: `buckets[i]`
/// belongs to the series at index `i` of `SeriesData[metric]`, in time order.
#[derive(Debug, Clone, Default)]
pub struct Rolled {
    /// Exclusive end of the rollup region. Raw points in gaps may precede it.
    pub seam_ns: i64,
    pub buckets: Vec<Vec<RolledBucket>>,
}

/// Rollup history per metric that has any.
pub type RollupData = HashMap<String, Rolled>;

/// One native/OTLP histogram sample (explicit-bucket form).
#[derive(Debug, Clone)]
pub struct HistSample {
    pub timestamp_ns: i64,
    pub count: f64,
    pub sum: f64,
    /// Explicit upper bounds, ascending. `counts.len() == boundaries.len() + 1`
    /// — the final bucket is the +Inf catch-all.
    pub boundaries: Vec<f64>,
    pub counts: Vec<f64>,
    /// Exponential bucket layout. `None` for explicit (custom) buckets, which use `boundaries` and
    /// `counts`; `Some` leaves those two empty.
    pub exp: Option<Box<crate::native_hist::ExpBuckets>>,
}

impl HistSample {
    /// Interpolated quantile over the explicit buckets (Prometheus
    /// histogram_quantile semantics: linear interpolation inside the
    /// bucket that first reaches the target rank).
    pub fn quantile(&self, q: f64) -> f64 {
        if let Some(e) = &self.exp {
            return e.quantile(q, self.count, self.sum);
        }
        let total = self.count;
        if q.is_nan() || total <= 0.0 {
            return f64::NAN;
        }
        if q < 0.0 {
            return f64::NEG_INFINITY;
        }
        if q > 1.0 {
            return f64::INFINITY;
        }
        let target = q * total;
        let mut prev_count = 0.0f64;
        let mut prev_bound = 0.0f64; // lower bound of the first bucket
        for (i, bound) in self.boundaries.iter().enumerate() {
            let c = self.counts.get(i).copied().unwrap_or(0.0);
            if prev_count + c >= target {
                if c <= 0.0 {
                    return *bound;
                }
                let frac = (target - prev_count) / c;
                return prev_bound + (*bound - prev_bound) * frac;
            }
            prev_count += c;
            prev_bound = *bound;
        }
        // Target falls in the +Inf bucket — return the last finite bound.
        self.boundaries.last().copied().unwrap_or(f64::INFINITY)
    }

    /// Fraction of observations with value in [lower, upper) via bucket
    /// interpolation (histogram_fraction semantics).
    pub fn fraction(&self, lower: f64, upper: f64) -> f64 {
        if let Some(e) = &self.exp {
            return e.fraction(lower, upper, self.count, self.sum);
        }
        crate::native_hist::custom_fraction(
            &self.boundaries,
            &self.counts,
            lower,
            upper,
            self.count,
            self.sum,
        )
    }

    /// Population variance over bucket midpoints (finite buckets only),
    /// weighted by counts — histogram_stdvar semantics.
    pub fn variance(&self) -> f64 {
        if let Some(e) = &self.exp {
            return e.variance(self.count, self.sum);
        }
        let mut weight_sum = 0.0;
        let mut mean = 0.0;
        let mut prev_bound = 0.0f64;
        for (i, bound) in self.boundaries.iter().enumerate() {
            let c = self.counts.get(i).copied().unwrap_or(0.0);
            if c > 0.0 && bound.is_finite() {
                let mid = (prev_bound + bound) / 2.0;
                weight_sum += c;
                mean += c * mid;
            }
            prev_bound = *bound;
        }
        if weight_sum <= 0.0 {
            return f64::NAN;
        }
        let mu = mean / weight_sum;
        let mut var = 0.0;
        prev_bound = 0.0;
        for (i, bound) in self.boundaries.iter().enumerate() {
            let c = self.counts.get(i).copied().unwrap_or(0.0);
            if c > 0.0 && bound.is_finite() {
                let mid = (prev_bound + bound) / 2.0;
                var += c * (mid - mu).powi(2);
            }
            prev_bound = *bound;
        }
        var / weight_sum
    }
}

/// Raw histogram sample source: metric name → per-series histogram points.
pub type HistData = HashMap<String, Vec<(SharedLabels, Vec<HistSample>)>>;

pub mod keywords {
    pub const AGGREGATIONS: &[&str] = &[
        "sum",
        "avg",
        "min",
        "max",
        "count",
        "stddev",
        "stdvar",
        "count_values",
        "topk",
        "bottomk",
        "quantile",
        "group",
    ];
    pub const MATCH_KEYWORDS: &[&str] = &["on", "ignoring", "group_left", "group_right", "bool"];
}

/// A duration slot: resolved nanoseconds, or the source tree waiting for a query window.
#[derive(Debug, Clone, PartialEq)]
pub enum Dur {
    /// Nanoseconds ready to evaluate. `src` keeps the source tree when the parser had one, so
    /// the printer can reproduce `(5m)` or `min_of(10s, 20s)` rather than the resolved value.
    Resolved { ns: i64, src: Option<DurExpr> },
    /// Depends on the query window (`step()`/`range()`); resolved by `resolve_durations`.
    Pending(DurExpr),
}

impl Dur {
    /// A plain resolved duration with no source tree.
    pub fn resolved(ns: i64) -> Self {
        Dur::Resolved { ns, src: None }
    }

    /// The nanoseconds. An unresolved slot is an error: the entry point skipped `resolve_durations`.
    pub fn ns(&self) -> parqtel_core::Result<i64> {
        match self {
            Dur::Resolved { ns, .. } => Ok(*ns),
            Dur::Pending(_) => Err(parqtel_core::Error::Validation(
                "duration needs a query window before evaluation".into(),
            )),
        }
    }

    /// The nanoseconds for planner padding, where an unresolved slot contributes nothing. The
    /// planner runs after `resolve_durations`, so this path only sees a `Pending` if a caller
    /// skipped resolution; the scan then under-pads instead of panicking.
    pub fn ns_or(&self, default: i64) -> i64 {
        match self {
            Dur::Resolved { ns, .. } => *ns,
            Dur::Pending(_) => default,
        }
    }
}

/// A duration expression kept as written, so the printer can reproduce its source form.
/// Evaluation follows Prometheus `evaluateDurationExpr` (promql/durations.go): values are seconds.
#[derive(Debug, Clone, PartialEq)]
pub enum DurExpr {
    /// A literal. `is_duration` marks a duration literal (`90m`), which prints through
    /// `model.Duration`; a bare number prints with FormatFloat (Prometheus ast.go NumberLiteral).
    Num {
        secs: f64,
        is_duration: bool,
    },
    /// `step()`: the query step, zero for an instant query.
    Step,
    /// `range()`: the query range (end - start).
    Range,
    /// `min_of(a, b)` / `max_of(a, b)`.
    MinOf(Box<DurExpr>, Box<DurExpr>),
    MaxOf(Box<DurExpr>, Box<DurExpr>),
    /// `+x` / `-x`.
    Unary(DurUnary, Box<DurExpr>),
    /// `a op b` for the arithmetic operators, in source order.
    Binary(DurBinary, Box<DurExpr>, Box<DurExpr>),
    /// `( ... )`, kept so the printer reproduces the parentheses.
    Paren(Box<DurExpr>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurUnary {
    Pos,
    Neg,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurBinary {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Pow,
}

/// The query window a duration expression resolves against (nanoseconds).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DurWindow {
    pub start_ns: i64,
    pub end_ns: i64,
    pub step_ns: i64,
}

impl DurExpr {
    /// Evaluate to seconds, as Prometheus `evaluateDurationExpr` does. Division and modulo by
    /// zero are errors. A non-finite result is left to the caller, which range-checks it.
    pub fn eval(&self, w: DurWindow) -> Result<f64, String> {
        Ok(match self {
            DurExpr::Num { secs, .. } => *secs,
            // Prometheus: step is zero for an instant query (start == end).
            DurExpr::Step => {
                if w.start_ns == w.end_ns {
                    0.0
                } else {
                    w.step_ns as f64 / 1e9
                }
            }
            DurExpr::Range => (w.end_ns - w.start_ns) as f64 / 1e9,
            DurExpr::MinOf(a, b) => a.eval(w)?.min(b.eval(w)?),
            DurExpr::MaxOf(a, b) => a.eval(w)?.max(b.eval(w)?),
            DurExpr::Unary(DurUnary::Pos, e) => e.eval(w)?,
            DurExpr::Unary(DurUnary::Neg, e) => -e.eval(w)?,
            DurExpr::Binary(op, a, b) => {
                let (l, r) = (a.eval(w)?, b.eval(w)?);
                match op {
                    DurBinary::Add => l + r,
                    DurBinary::Sub => l - r,
                    DurBinary::Mul => l * r,
                    DurBinary::Div => {
                        if r == 0.0 {
                            return Err("division by zero".into());
                        }
                        l / r
                    }
                    DurBinary::Mod => {
                        if r == 0.0 {
                            return Err("modulo by zero".into());
                        }
                        l % r
                    }
                    DurBinary::Pow => l.powf(r),
                }
            }
            DurExpr::Paren(e) => e.eval(w)?,
        })
    }
}

impl Dur {
    /// Resolve a `Pending` slot against the query window. `kind` decides the sign rule, as
    /// Prometheus `calculateDuration` does: a range or subquery step must be positive, while an
    /// offset may be negative. A value outside the nanosecond range is an error.
    fn resolve(&self, w: DurWindow, kind: DurKind) -> parqtel_core::Result<Dur> {
        match self {
            Dur::Resolved { .. } => Ok(self.clone()),
            Dur::Pending(tree) => {
                let secs = tree.eval(w).map_err(parqtel_core::Error::Validation)?;
                if !secs.is_finite() {
                    return Err(parqtel_core::Error::Validation(
                        "duration is NaN or infinite".into(),
                    ));
                }
                if secs <= 0.0 && kind == DurKind::Positive {
                    return Err(parqtel_core::Error::Validation(
                        "duration must be greater than 0".into(),
                    ));
                }
                // Nanoseconds must fit in an i64: |secs| <= i64::MAX / 1e9. (`1i64 << 63` is
                // i64::MIN, so the bound is written with i64::MAX.)
                if secs.abs() > i64::MAX as f64 / 1e9 {
                    return Err(parqtel_core::Error::Validation(
                        "duration is out of range".into(),
                    ));
                }
                let ns = (secs * 1e9).round() as i64;
                Ok(Dur::Resolved {
                    ns,
                    src: Some(tree.clone()),
                })
            }
        }
    }
}

/// Which duration slot a value fills: a range or subquery step must be positive, an offset may
/// be negative (Prometheus `calculateDuration`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurKind {
    Positive,
    Signed,
}

impl Expr {
    /// A copy of this expression with every window-dependent duration resolved against `w`.
    /// Execution entry points call this before planning, so planner and evaluator reads see
    /// resolved values only. An expression with no `Pending` slot comes back unchanged.
    pub fn resolve_durations(&self, w: DurWindow) -> parqtel_core::Result<Expr> {
        let rec = |e: &Expr| e.resolve_durations(w);
        let opt = |d: &Option<Dur>, kind: DurKind| -> parqtel_core::Result<Option<Dur>> {
            d.as_ref().map(|x| x.resolve(w, kind)).transpose()
        };
        Ok(match self {
            Expr::Number(_) | Expr::Str(_) => self.clone(),
            Expr::Selector(s) => {
                let mut s = s.clone();
                s.offset_ns = opt(&s.offset_ns, DurKind::Signed)?;
                Expr::Selector(s)
            }
            Expr::Range(r) => {
                let mut r = r.clone();
                r.expr = Box::new(rec(&r.expr)?);
                r.range_ns = r.range_ns.resolve(w, DurKind::Positive)?;
                r.step_ns = opt(&r.step_ns, DurKind::Positive)?;
                r.offset_ns = r.offset_ns.resolve(w, DurKind::Signed)?;
                Expr::Range(r)
            }
            Expr::Call(c) => {
                let mut c = c.clone();
                c.args = c
                    .args
                    .iter()
                    .map(rec)
                    .collect::<parqtel_core::Result<_>>()?;
                Expr::Call(c)
            }
            Expr::Aggregation(a) => {
                let mut a = a.clone();
                a.param = a.param.as_ref().map(|p| rec(p).map(Box::new)).transpose()?;
                a.expr = Box::new(rec(&a.expr)?);
                Expr::Aggregation(a)
            }
            Expr::Binary(b) => {
                let mut b = b.clone();
                b.lhs = Box::new(rec(&b.lhs)?);
                b.rhs = Box::new(rec(&b.rhs)?);
                Expr::Binary(b)
            }
            Expr::Paren(e) => Expr::Paren(Box::new(rec(e)?)),
            Expr::Unary(op, e) => Expr::Unary(*op, Box::new(rec(e)?)),
        })
    }
}

/// The duration window for a query: start, end and step in nanoseconds. An instant query
/// (`end == start`, the executor's `end == start + 1` form) has step 0 and range 0, as in
/// Prometheus. `step` is `None` when the query has no step.
pub fn duration_window(start_ns: i64, end_ns: i64, step_ns: Option<i64>) -> DurWindow {
    let instant = end_ns <= start_ns + 1 && step_ns.is_none();
    if instant {
        DurWindow {
            start_ns,
            end_ns: start_ns,
            step_ns: 0,
        }
    } else {
        DurWindow {
            start_ns,
            end_ns,
            step_ns: step_ns.unwrap_or(0),
        }
    }
}
