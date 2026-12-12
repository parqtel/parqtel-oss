//! AST evaluator: per-step expression evaluation over series data.
//!
//! The executor loads all matching series once per query; the evaluator then
//! walks the AST for every step timestamp, producing an instant vector per
//! step. Range functions look back `range_ns` from each step (Prometheus
//! semantics, as in `downsample_windowed`).
//!
//! - `selectors` evaluates instant and range selectors.
//! - `calls` evaluates function calls, including the label and histogram families.
//! - `range_fn` evaluates the rate family and the `_over_time` functions.
//! - `aggregation` evaluates aggregation operators and grouping.
//! - `binary` evaluates binary operators and vector matching.
//! - `functions` holds the scalar math, quantile and date helpers.

use crate::ast::*;
use parqtel_core::{Error, LabelSet, Result};

mod aggregation;
mod binary;
pub(crate) use binary::{DROP_NAME_LABEL, FILL_ORIGIN_LABEL};
mod calls;
mod functions;
mod hist;
mod range_fn;
mod selectors;

/// Stamped label sets per metric name, then per stored set. The inner key is the stored `Arc`'s address;
/// the value keeps that `Arc` alive next to its stamped set, so the address cannot be reused by another
/// set while the entry exists. A lookup by `&str` allocates nothing; a miss allocates the name once.
pub(super) type NamedCache = std::collections::HashMap<
    String,
    std::collections::HashMap<usize, (crate::ast::SharedLabels, crate::ast::SharedLabels)>,
>;

/// Evaluates an expression tree against pre-loaded series data.
pub struct Evaluator<'a> {
    data: &'a SeriesData,
    /// Native-histogram samples per metric/series (explicit buckets),
    /// for the histogram_* function family.
    hist_data: Option<&'a crate::ast::HistData>,
    /// Instant-selector lookback (Prometheus lookback-delta; 5m default).
    lookback_ns: i64,
    /// Rollup buckets parallel to `data`, for metrics read from rollup tiers.
    rolled: Option<&'a crate::ast::RollupData>,
    /// Series each capped selector kept; see [`crate::matcher::SelectorMembers`].
    members: Option<&'a crate::matcher::SelectorMembers>,
    /// Group label sets for aggregations, keyed by the grouping fingerprint.
    ///
    /// The *values* of an aggregation group change every step but its *labels*
    /// never do, so building the output label set once per group and reusing it
    /// across steps removes one `LabelSet` construction per series per step.
    ///
    /// A `Mutex` rather than a `RefCell` to keep `Evaluator` `Sync`; the lock
    /// is uncontended and taken once per series per step, against the
    /// allocations it avoids.
    pub(super) group_cache:
        std::sync::Mutex<std::collections::HashMap<u64, crate::ast::SharedLabels>>,
    /// The `__name__`-stamped label set of each stored series, so a series is stamped once per query rather
    /// than once per evaluation step. See [`NamedCache`].
    pub(super) named_cache: std::sync::Mutex<NamedCache>,
    /// The drop-name-marked label set per distinct input set, keyed by the input set's fingerprint.
    pub(super) drop_cache:
        std::sync::Mutex<std::collections::HashMap<u64, crate::ast::SharedLabels>>,
    /// Query `(start, end, step)` in ns for `start()` / `end()` / `range()` / `step()`.
    /// `None` on the instant path, where start = end = the evaluation time.
    pub(super) window: Option<(i64, i64, i64)>,
}

impl<'a> Evaluator<'a> {
    pub fn new(data: &'a SeriesData) -> Self {
        Self {
            data,
            hist_data: None,
            rolled: None,
            members: None,
            group_cache: std::sync::Mutex::new(std::collections::HashMap::new()),
            named_cache: std::sync::Mutex::new(std::collections::HashMap::new()),
            drop_cache: std::sync::Mutex::new(std::collections::HashMap::new()),
            lookback_ns: 5 * 60 * 1_000_000_000,
            window: None,
        }
    }

    /// Evaluator with a custom instant-selector lookback window.
    pub fn with_lookback(data: &'a SeriesData, lookback_ns: i64) -> Self {
        Self {
            data,
            hist_data: None,
            rolled: None,
            members: None,
            group_cache: std::sync::Mutex::new(std::collections::HashMap::new()),
            named_cache: std::sync::Mutex::new(std::collections::HashMap::new()),
            drop_cache: std::sync::Mutex::new(std::collections::HashMap::new()),
            lookback_ns: lookback_ns.max(1),
            window: None,
        }
    }

    /// Resolve an `@` time to a timestamp. `start()` and `end()` read the query window;
    /// without one (a plain instant query) they are the evaluation time, as in Prometheus.
    pub(super) fn resolve_at(&self, at: Option<crate::ast::AtTime>, ts_ns: i64) -> Option<i64> {
        use crate::ast::AtTime;
        match at? {
            AtTime::Fixed(t) => Some(t),
            AtTime::Start => Some(self.window.map_or(ts_ns, |(start, _, _)| start)),
            AtTime::End => Some(self.window.map_or(ts_ns, |(_, end, _)| end)),
        }
    }

    /// Set the query window that `start()`, `end()`, `range()` and `step()` read.
    pub fn with_window(mut self, start_ns: i64, end_ns: i64, step_ns: i64) -> Self {
        self.window = Some((start_ns, end_ns, step_ns));
        self
    }

    /// Attach rollup buckets for metrics whose older history comes from rollup
    /// tiers. See [`crate::ast::RollupData`].
    pub fn with_rolled(mut self, rolled: &'a crate::ast::RollupData) -> Self {
        self.rolled = Some(rolled);
        self
    }

    /// Restrict capped selectors to the series they kept.
    pub fn with_members(mut self, members: &'a crate::matcher::SelectorMembers) -> Self {
        self.members = Some(members);
        self
    }

    /// The series a series-capped selector kept, or `None` when it kept all it
    /// matched. Looked up once per selector evaluation, not once per series.
    pub(super) fn kept_series(
        &self,
        sel: &crate::ast::SelectorExpr,
        metric: &str,
    ) -> Option<&'a std::collections::HashSet<u64>> {
        let members = self.members.filter(|m| !m.is_empty())?;
        members.get(&crate::matcher::selector_key(metric, &sel.matchers))
    }

    /// Whether `sel` reads the series `labels` of `metric`: its matchers accept
    /// it and, if the selector was series-capped, it is one of the kept ones.
    pub(super) fn selects(
        sel: &crate::ast::SelectorExpr,
        kept: Option<&std::collections::HashSet<u64>>,
        labels: &parqtel_core::LabelSet,
        metric: &str,
    ) -> bool {
        crate::matcher::evaluate_matchers(&sel.matchers, labels, metric)
            && kept.is_none_or(|k| k.contains(&labels.fingerprint()))
    }

    /// Attach native-histogram samples (explicit-bucket form) for the
    /// histogram_* function family.
    pub fn with_hist_data(mut self, hist: &'a crate::ast::HistData) -> Self {
        self.hist_data = Some(hist);
        self
    }

    /// Top-level: evaluate for each step, handing each step's instant vector to
    /// `sink` as soon as it is produced.
    ///
    /// The previous signature returned `Vec<(i64, InstantVector)>` — every step
    /// of the range held live until the last one finished. For a 4-hour panel at
    /// a 15 s step that is 960 vectors of (series, value) pairs, which for 1 000
    /// series is ~160 MB resident purely in per-step vectors, on top of the
    /// output. Peak memory is now one step's vector, so it is O(series) rather
    /// than O(steps x series).
    ///
    /// `sink` takes the vector by value so it is freed as soon as the consumer
    /// is done with it.
    pub fn eval_steps_into<F>(
        &self,
        expr: &Expr,
        start_ns: i64,
        end_ns: i64,
        step_ns: i64,
        mut sink: F,
    ) -> Result<()>
    where
        F: FnMut(i64, InstantVector) -> Result<()>,
    {
        let mut ts = start_ns;
        // Prometheus evaluates the end step too: the range is inclusive of end.
        while ts <= end_ns {
            let ctx = EvalContext {
                ts_ns: ts,
                range_ns: 0,
                offset_ns: 0,
                subquery_step_ns: None,
            };
            let v = self.eval(expr, ctx)?;
            sink(ts, v)?;
            ts += step_ns;
        }
        Ok(())
    }

    /// Top-level: evaluate for each step, collecting every step's instant
    /// vector.
    ///
    /// Retains every step, so prefer [`Self::eval_steps_into`] whenever the
    /// consumer can fold incrementally. Kept because it is what the operator
    /// tests assert against and because collecting is occasionally the
    /// convenient shape.
    pub fn eval_steps(
        &self,
        expr: &Expr,
        start_ns: i64,
        end_ns: i64,
        step_ns: i64,
    ) -> Result<Vec<(i64, InstantVector)>> {
        let mut out = Vec::new();
        self.eval_steps_into(expr, start_ns, end_ns, step_ns, |ts, v| {
            out.push((ts, v));
            Ok(())
        })?;
        Ok(out)
    }

    /// Entries held by the per-query label caches (stamped, drop-marked). Test hook for growth checks.
    #[cfg(test)]
    pub(crate) fn label_cache_sizes(&self) -> (usize, usize) {
        let named = self
            .named_cache
            .lock()
            .map_or(0, |c| c.values().map(|m| m.len()).sum());
        let dropped = self.drop_cache.lock().map_or(0, |c| c.len());
        (named, dropped)
    }

    /// Evaluate an expression at one timestamp.
    pub fn eval(&self, expr: &Expr, ctx: EvalContext) -> Result<InstantVector> {
        let mut out = self.eval_node(expr, ctx)?;
        // A node whose static rule drops the metric name marks its series, so `or` and
        // `sum by (__name__)` can decide the name per series.
        if matches!(
            crate::executor::series::name_rule(expr),
            crate::executor::series::NameRule::Drop
        ) {
            // The marked set depends only on the input set's content, so each distinct set is built once
            // per query. Keyed by fingerprint (a content hash), a set rebuilt at every step hits the same
            // entry; the cache holds one marked set per distinct series, not one per step.
            let mut cache = self.drop_cache.lock().unwrap_or_else(|e| e.into_inner());
            for (labels, _) in &mut out.series {
                let key = labels.fingerprint();
                let marked = match cache.get(&key) {
                    // A fingerprint collision would reuse another set's marker; the content check rules it out.
                    Some(m)
                        if m.iter()
                            .filter(|(k, _)| *k != DROP_NAME_LABEL)
                            .eq(labels.iter()) =>
                    {
                        m.clone()
                    }
                    _ => {
                        let m = crate::ast::shared_labels(labels.with(DROP_NAME_LABEL, "1"));
                        cache.insert(key, m.clone());
                        m
                    }
                };
                *labels = marked;
            }
        }
        Ok(out)
    }

    fn eval_node(&self, expr: &Expr, ctx: EvalContext) -> Result<InstantVector> {
        match expr {
            Expr::Number(n) => Ok(InstantVector {
                // Scalars are handled specially in binary ops; as a plain
                // instant vector a scalar has empty labels.
                series: vec![(crate::ast::shared_labels(LabelSet::default()), *n)],
            }),
            Expr::Paren(inner) => self.eval(inner, ctx),
            Expr::Unary(op, inner) => match op {
                crate::ast::UnaryOp::Pos => self.eval(inner, ctx),
                crate::ast::UnaryOp::Neg => self.eval(
                    &Expr::Binary(crate::ast::BinaryExpr {
                        op: crate::ast::BinaryOp::Sub,
                        lhs: Box::new(Expr::Number(0.0)),
                        rhs: inner.clone(),
                        matching: None,
                        return_bool: false,
                        fill: crate::ast::FillValues::default(),
                    }),
                    ctx,
                ),
            },
            Expr::Str(_) => Err(Error::Validation(
                "string literal is only valid as a function argument".into(),
            )),
            Expr::Selector(sel) => self.eval_selector(sel, ctx),
            Expr::Call(call) => self.eval_call(call, ctx),
            Expr::Aggregation(agg) => self.eval_aggregation(agg, ctx),
            Expr::Range(r) => self.eval_range_top(r, ctx),
            Expr::Binary(b) => self.eval_binary(b, ctx),
        }
    }
}

#[cfg(test)]
mod tests;
