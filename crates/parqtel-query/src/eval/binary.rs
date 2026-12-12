//! Binary operators, vector matching and scalar/string operands.

use super::Evaluator;
use crate::ast::*;
use ahash::{AHashMap as HashMap, AHashSet as HashSet};
use parqtel_core::{Error, LabelSet, Result};

/// Whether `e` has PromQL type scalar: a literal, a scalar-returning call, or
/// arithmetic over scalars. Such an operand broadcasts over the other side.
pub(super) fn is_scalar(e: &Expr) -> bool {
    match e {
        Expr::Number(_) => true,
        Expr::Paren(inner) | Expr::Unary(_, inner) => is_scalar(inner),
        Expr::Call(c) => matches!(c.name.as_str(), "pi" | "time" | "scalar"),
        Expr::Binary(b) => is_scalar(&b.lhs) && is_scalar(&b.rhs),
        Expr::Selector(_) | Expr::Str(_) | Expr::Range(_) | Expr::Aggregation(_) => false,
    }
}

fn scalar_of(v: &InstantVector) -> f64 {
    v.series.first().map_or(f64::NAN, |s| s.1)
}

/// Reserved label marking a fill-only series from a filtering comparison. Its name starts with a
/// NUL byte, so no user label can equal it. The executor strips it before any output.
pub(crate) const FILL_ORIGIN_LABEL: &str = "\u{0}fill_origin";
/// Reserved label marking a series whose metric name a Drop node removed; the executor strips it at output.
pub(crate) const DROP_NAME_LABEL: &str = "\u{0}drop_name";

/// A vector-vector element: a filtering comparison keeps the left value when the comparison holds
/// (including a value of 0); `bool` and arithmetic return the operator result.
fn binop_kept(b: &BinaryExpr, l: f64, r: f64) -> Result<Option<f64>> {
    scalar_vector_value(b, l, r, l)
}

/// Result labels for a binary op: the label projection.
///
/// PromQL semantics:
/// - default (no modifier): LHS labels minus `__name__`
/// - `on(x, ...)`: ONLY the on-labels
/// - `ignoring(x, ...)`: LHS labels minus `__name__` minus the ignored set
///
/// Prometheus drops `__name__` from binary-op results and applies the
/// `on`/`ignoring` projection when one is present. In the overwhelmingly common
/// case of `foo / bar` — no projection, and no metric name to drop — the result
/// labels are identical to the LHS labels, so the caller's `Arc` is reused
/// instead of rebuilding the set. Otherwise a fresh set is built in one pass
/// (`filtered`), not by merging one label at a time.
/// Go `changesMetricSchema` (engine.go:5128) or a bool comparison (engine.go:4109-4112): the result
/// no longer has the metric's type and unit, so the reserved `__type__` and `__unit__` labels go.
/// Raw selectors keep them; this only applies to operator results.
fn drops_metadata_labels(b: &BinaryExpr) -> bool {
    matches!(
        b.op,
        BinaryOp::Add
            | BinaryOp::Sub
            | BinaryOp::Mul
            | BinaryOp::Div
            | BinaryOp::Mod
            | BinaryOp::Atan2
            | BinaryOp::Pow
    ) || (b.return_bool
        && matches!(
            b.op,
            BinaryOp::Eq | BinaryOp::Ne | BinaryOp::Gt | BinaryOp::Lt | BinaryOp::Ge | BinaryOp::Le
        ))
}

/// The label-set identity two operands are matched on, under a matching clause (engine.go signature
/// setup). `on(...)` keeps exactly the listed labels, `__name__` included when listed. Default and
/// `ignoring(...)` drop all three metadata labels, so an arithmetic result matches its raw operand.
pub(super) fn match_key(vm: &VectorMatch, labels: &LabelSet) -> Vec<(String, String)> {
    let mut k: Vec<(String, String)> = labels
        .iter()
        .filter(|(lk, _)| {
            let lk: &str = lk;
            match vm {
                VectorMatch::On(list) => list.iter().any(|l| l == lk),
                VectorMatch::All => !is_metadata_label(lk),
                VectorMatch::Ignoring(list) => {
                    !is_metadata_label(lk) && !list.iter().any(|l| l == lk)
                }
            }
        })
        .map(|(lk, lv)| (lk.to_string(), lv.to_string()))
        .collect();
    k.sort();
    k
}

fn is_metadata_label(name: &str) -> bool {
    matches!(name, "__name__" | "__type__" | "__unit__" | DROP_NAME_LABEL)
}

/// Membership of each operand's match keys, built once per operand, so a set operator probes a hash set
/// instead of projecting labels for every pair.
fn key_set(vm: &VectorMatch, set: &InstantVector) -> HashSet<Vec<(String, String)>> {
    set.series.iter().map(|(ls, _)| match_key(vm, ls)).collect()
}

/// The vector side of a scalar-vector operator keeps its labels, except the reserved metadata labels
/// when the operator changes the metric schema (see `drops_metadata_labels`).
fn scalar_side_labels(
    b: &BinaryExpr,
    labels: crate::ast::SharedLabels,
) -> crate::ast::SharedLabels {
    if !drops_metadata_labels(b)
        || !(labels.get("__type__").is_some() || labels.get("__unit__").is_some())
    {
        return labels;
    }
    crate::ast::shared_labels(labels.filtered(|k, _| k != "__type__" && k != "__unit__"))
}

fn result_labels(
    b: &BinaryExpr,
    lhs: &crate::ast::SharedLabels,
    _rhs: &crate::ast::SharedLabels,
) -> crate::ast::SharedLabels {
    // Prometheus projects labels only for one-to-one matches (resultMetric); a
    // group_left/group_right result keeps every label of its "many" side.
    let one_to_one = matches!(
        b.matching.as_ref().map(|(_, c)| c),
        None | Some(MatchCardinality::OneToOne)
    );
    let matching = b.matching.as_ref().map(|(vm, _)| vm).filter(|_| one_to_one);
    let set = lhs.as_ref();

    let projects = match matching {
        Some(VectorMatch::On(list)) => set.keys().any(|k| !list.contains(k)),
        Some(VectorMatch::Ignoring(list)) => set.keys().any(|k| list.contains(k)),
        Some(VectorMatch::All) | None => false,
    };
    let drops_name = set.get("__name__").is_some();
    let drops_meta = drops_metadata_labels(b)
        && (set.get("__type__").is_some() || set.get("__unit__").is_some());

    if !projects && !drops_name && !drops_meta {
        return crate::ast::SharedLabels::clone(lhs);
    }
    crate::ast::shared_labels(set.filtered(|k, _| {
        if k == "__name__" || (drops_meta && (k == "__type__" || k == "__unit__")) {
            return false;
        }
        match matching {
            Some(VectorMatch::On(list)) => list.iter().any(|l| l == k),
            Some(VectorMatch::Ignoring(list)) => !list.iter().any(|l| l == k),
            Some(VectorMatch::All) | None => true,
        }
    }))
}

fn apply_binary_op(op: BinaryOp, a: f64, b: f64, return_bool: bool) -> Result<f64> {
    Ok(match op {
        BinaryOp::Add => a + b,
        BinaryOp::Sub => a - b,
        BinaryOp::Mul => a * b,
        BinaryOp::Div => a / b,
        BinaryOp::Mod => a % b,
        BinaryOp::Atan2 => a.atan2(b),
        BinaryOp::Pow => a.powf(b),
        BinaryOp::Eq => bool_f(a == b, return_bool, a),
        BinaryOp::Ne => bool_f(a != b, return_bool, a),
        BinaryOp::Gt => bool_f(a > b, return_bool, a),
        BinaryOp::Lt => bool_f(a < b, return_bool, a),
        BinaryOp::Ge => bool_f(a >= b, return_bool, a),
        BinaryOp::Le => bool_f(a <= b, return_bool, a),
        BinaryOp::And | BinaryOp::Or | BinaryOp::Unless => {
            return Err(Error::Validation("set op in scalar position".into()))
        }
        // Histogram-only operators; eval_binary answers them before any float arithmetic.
        BinaryOp::TrimUpper | BinaryOp::TrimLower => {
            return Err(Error::Validation("trim operator in scalar position".into()))
        }
    })
}

/// One scalar-vector element (engine.go VectorscalarBinop): a filtering comparison keeps the
/// vector's own value (`elem`) whichever side the scalar is on, including a value of 0; `bool`
/// returns 1/0; arithmetic returns the result.
fn scalar_vector_value(b: &BinaryExpr, l: f64, r: f64, elem: f64) -> Result<Option<f64>> {
    if b.op.is_comparison() && !b.return_bool {
        let keep = apply_binary_op(b.op, l, r, true)? == 1.0;
        return Ok(keep.then_some(elem));
    }
    Ok(Some(apply_binary_op(b.op, l, r, b.return_bool)?))
}

fn bool_f(cond: bool, return_bool: bool, value: f64) -> f64 {
    if return_bool {
        if cond {
            1.0
        } else {
            0.0
        }
    } else if cond {
        value
    } else {
        0.0
    }
}

impl<'a> Evaluator<'a> {
    pub(super) fn eval_binary(&self, b: &BinaryExpr, ctx: EvalContext) -> Result<InstantVector> {
        // `</` and `>/` act on native histograms only; a float operand is an incompatible-types
        // info upstream and yields no sample (engine.go vectorElemBinop TRIM_*).
        if matches!(b.op, BinaryOp::TrimUpper | BinaryOp::TrimLower) {
            return Ok(InstantVector::default());
        }
        let lhs = self.eval(&b.lhs, ctx)?;
        let rhs = self.eval(&b.rhs, ctx)?;

        match (is_scalar(&b.lhs), is_scalar(&b.rhs)) {
            (true, true) => {
                let v = apply_binary_op(b.op, scalar_of(&lhs), scalar_of(&rhs), b.return_bool)?;
                Ok(InstantVector {
                    series: vec![(crate::ast::shared_labels(LabelSet::default()), v)],
                })
            }
            (true, false) => {
                let a = scalar_of(&lhs);
                let mut out = Vec::new();
                for (labels, rv) in rhs.series {
                    if let Some(v) = scalar_vector_value(b, a, rv, rv)? {
                        out.push((scalar_side_labels(b, labels), v));
                    }
                }
                Ok(InstantVector { series: out })
            }
            (false, true) => {
                let bb = scalar_of(&rhs);
                let mut out = Vec::new();
                for (labels, lv) in lhs.series {
                    if let Some(v) = scalar_vector_value(b, lv, bb, lv)? {
                        out.push((scalar_side_labels(b, labels), v));
                    }
                }
                Ok(InstantVector { series: out })
            }
            _ => {
                // vector op vector with optional matching
                let (lhs_hist, rhs_hist) =
                    if matches!(b.op, BinaryOp::And | BinaryOp::Or | BinaryOp::Unless) {
                        (
                            self.hist_keys(b, &b.lhs, ctx)?,
                            self.hist_keys(b, &b.rhs, ctx)?,
                        )
                    } else {
                        Default::default()
                    };
                self.eval_vector_binary(b, lhs, rhs, lhs_hist, rhs_hist)
            }
        }
    }

    /// Match keys of the native-histogram series `expr` yields. The float vector does not carry them, but a
    /// set operator's membership test counts them (engine.go VectorAnd/Unless/Or match on every sample).
    fn hist_keys(
        &self,
        b: &BinaryExpr,
        expr: &Expr,
        ctx: EvalContext,
    ) -> Result<Vec<Vec<(String, String)>>> {
        let vm = b
            .matching
            .as_ref()
            .map_or(VectorMatch::All, |(vm, _)| vm.clone());
        Ok(self
            .eval_hist_expr(expr, ctx)?
            .unwrap_or_default()
            .iter()
            .map(|(l, _)| match_key(&vm, l))
            .collect())
    }

    fn eval_vector_binary(
        &self,
        b: &BinaryExpr,
        lhs: InstantVector,
        rhs: InstantVector,
        lhs_hist: Vec<Vec<(String, String)>>,
        rhs_hist: Vec<Vec<(String, String)>>,
    ) -> Result<InstantVector> {
        // Set operators operate on label-set membership under the matching clause (default: all labels).
        let vm = b
            .matching
            .as_ref()
            .map(|(vm, _)| vm.clone())
            .unwrap_or(VectorMatch::All);
        let (mut lhs_keys, mut rhs_keys) = (key_set(&vm, &lhs), key_set(&vm, &rhs));
        lhs_keys.extend(lhs_hist);
        rhs_keys.extend(rhs_hist);
        match b.op {
            BinaryOp::And => {
                let mut out = Vec::new();
                for (l, v) in lhs.series {
                    if rhs_keys.contains(&match_key(&vm, &l)) {
                        out.push((l, v));
                    }
                }
                return Ok(InstantVector { series: out });
            }
            BinaryOp::Or => {
                let mut out = lhs.series.clone();
                for (l, v) in rhs.series {
                    if !lhs_keys.contains(&match_key(&vm, &l)) {
                        out.push((l, v));
                    }
                }
                return Ok(InstantVector { series: out });
            }
            BinaryOp::Unless => {
                let mut out = Vec::new();
                for (l, v) in lhs.series {
                    if !rhs_keys.contains(&match_key(&vm, &l)) {
                        out.push((l, v));
                    }
                }
                return Ok(InstantVector { series: out });
            }
            _ => {}
        }

        let (vm, card) = b
            .matching
            .clone()
            .unwrap_or((VectorMatch::All, MatchCardinality::OneToOne));
        let vm = &vm;
        let card = &card;

        let match_key = |labels: &LabelSet| match_key(vm, labels);

        // Build rhs index by match key
        type MatchKey = Vec<(String, String)>;
        type Matches = Vec<(crate::ast::SharedLabels, f64)>;
        // Go engine.go:3876-3890: a match group with two "one"-side series is many-to-many. OneToMany swaps sides,
        // so its "one" side is the original left operand and the message names the left hand-side.
        let (one_side, one_name) = if matches!(card, MatchCardinality::OneToMany(_)) {
            (&lhs.series, "left")
        } else {
            (&rhs.series, "right")
        };
        // Each operand's match keys are built once. The right operand's keys serve both the duplicate
        // check (when it is the "one" side) and the index below.
        let rhs_keys_vec: Vec<MatchKey> = rhs.series.iter().map(|(l, _)| match_key(l)).collect();
        let lhs_keys_vec: Vec<MatchKey> = lhs.series.iter().map(|(l, _)| match_key(l)).collect();
        let one_keys = if matches!(card, MatchCardinality::OneToMany(_)) {
            &lhs_keys_vec
        } else {
            &rhs_keys_vec
        };
        let mut one_index: HashMap<&MatchKey, Vec<&crate::ast::SharedLabels>> = HashMap::new();
        for ((labels, _), key) in one_side.iter().zip(one_keys) {
            one_index.entry(key).or_default().push(labels);
        }
        // Report the smallest offending key so the error does not depend on hash order.
        if let Some((key, group)) = one_index
            .iter()
            .filter(|(_, g)| g.len() > 1)
            .min_by_key(|(k, _)| **k)
        {
            {
                let fmt = |ls: &LabelSet| {
                    format!(
                        "{{{}}}",
                        ls.iter()
                            .map(|(k, v)| format!("{k}=\"{v}\""))
                            .collect::<Vec<_>>()
                            .join(", ")
                    )
                };
                let mut dupl: Vec<String> = group.iter().map(|l| fmt(l)).collect();
                dupl.sort();
                let group_labels = key
                    .iter()
                    .map(|(k, v)| format!("{k}=\"{v}\""))
                    .collect::<Vec<_>>()
                    .join(", ");
                return Err(Error::Validation(format!(
                    "found duplicate series for the match group {{{group_labels}}} on the {one_name} hand-side of the operation: [{}, {}];many-to-many matching not allowed: matching labels must be unique on one side",
                    dupl[0], dupl[1]
                )));
            }
        }
        let mut rhs_index: HashMap<&MatchKey, Matches> = HashMap::new();
        for ((labels, v), key) in rhs.series.into_iter().zip(&rhs_keys_vec) {
            rhs_index.entry(key).or_default().push((labels, v));
        }

        let mut out = Vec::new();
        // Go engine.go:3940-3943: a second left series in a one-to-one group is "multiple matches", before the filter.
        let mut matched_left: HashSet<&MatchKey> = HashSet::new();
        for ((llabels, lv), key) in lhs.series.into_iter().zip(&lhs_keys_vec) {
            if matches!(card, MatchCardinality::OneToOne)
                && rhs_index.contains_key(key)
                && !matched_left.insert(key)
            {
                return Err(Error::Validation(
                    "multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)".into(),
                ));
            }
            let matches = rhs_index.get(key);
            match card {
                MatchCardinality::OneToOne => {
                    if let Some(matches) = matches {
                        if matches.len() == 1 {
                            let (rlabels, rv) = &matches[0];
                            if let Some(v) = binop_kept(b, lv, *rv)? {
                                out.push((result_labels(b, &llabels, rlabels), v));
                            }
                        } else {
                            // Go (engine.go duplicate-series check): a one-to-one group with several series on one side is an error.
                            return Err(Error::Validation(
                                "found duplicate series for the match group on the right hand-side of the operation: many-to-many matching not allowed: matching labels must be unique on one side".into(),
                            ));
                        }
                    } else if let Some(fill_r) = b.fill.rhs {
                        // `fill` / `fill_right`: a left series with no right match takes the
                        // right fill value.
                        if let Some(v) = binop_kept(b, lv, fill_r)? {
                            out.push((result_labels(b, &llabels, &llabels), v));
                        }
                    }
                }
                MatchCardinality::ManyToOne(extra) => {
                    if matches.is_none() {
                        // `fill` / `fill_right`: an unmatched many-side series takes the
                        // right fill value, keeping its own labels.
                        if let Some(fill_r) = b.fill.rhs {
                            if let Some(v) = binop_kept(b, lv, fill_r)? {
                                out.push((result_labels(b, &llabels, &llabels), v));
                            }
                        }
                    }
                    if let Some(matches) = matches {
                        for (rlabels, rv) in matches {
                            if let Some(v) = binop_kept(b, lv, *rv)? {
                                // group_left: LHS labels plus extras from RHS; Go resultMetric
                                // sets each include label from the one side, or deletes it when absent.
                                let mut labels = (*result_labels(b, &llabels, rlabels)).clone();
                                for e in extra.iter() {
                                    match rlabels.get(e).filter(|v| !v.is_empty()) {
                                        Some(ev) => labels = labels.with(e, ev),
                                        None => labels = labels.filtered(|k, _| k != e.as_str()),
                                    }
                                }
                                out.push((crate::ast::shared_labels(labels), v));
                            }
                        }
                    }
                }
                MatchCardinality::OneToMany(extra) => {
                    // group_right: RHS side may have many LHS matches; swap roles
                    if let Some(matches) = matches {
                        for (rlabels, rv) in matches {
                            if let Some(v) = binop_kept(b, lv, *rv)? {
                                // group_right: many side is rlabels; include labels come from the one side (llabels).
                                let mut labels = (*result_labels(b, rlabels, &llabels)).clone();
                                for e in extra.iter() {
                                    match llabels.get(e).filter(|v| !v.is_empty()) {
                                        Some(ev) => labels = labels.with(e, ev),
                                        None => labels = labels.filtered(|k, _| k != e.as_str()),
                                    }
                                }
                                out.push((crate::ast::shared_labels(labels), v));
                            }
                        }
                    } else if let Some(fill_r) = b.fill.rhs {
                        // `fill_right` on group_right: an unmatched "many" left series
                        // takes the right fill value, keeping its own labels.
                        if let Some(v) = binop_kept(b, lv, fill_r)? {
                            out.push((result_labels(b, &llabels, &llabels), v));
                        }
                    }
                }
            }
        }
        // `fill` / `fill_left`: a right series with no left match takes the left fill value.
        // Unmatched right ("one") series take the left fill. For group_left/group_right the
        // many side is absent, so the result keeps only the match-group labels.
        if let (
            Some(fill_l),
            MatchCardinality::OneToOne
            | MatchCardinality::ManyToOne(_)
            | MatchCardinality::OneToMany(_),
        ) = (b.fill.lhs, card)
        {
            let lhs_key_set: HashSet<&MatchKey> = lhs_keys_vec.iter().collect();
            // Sorted so the fill-only series come out in key order, as the ordered map gave.
            let mut unmatched: Vec<_> = rhs_index.iter().collect();
            unmatched.sort_by_key(|(k, _)| **k);
            for (key, matches) in unmatched {
                if lhs_key_set.contains(key) {
                    continue;
                }
                for (rlabels, rv) in matches {
                    if let Some(v) = binop_kept(b, fill_l, *rv)? {
                        let labels = match card {
                            // group_left: the unmatched "one" side has no many-side labels,
                            // so the result is the match group only (the key pairs).
                            MatchCardinality::ManyToOne(_) => crate::ast::shared_labels(
                                LabelSet::try_from_iter(key.iter().cloned()).unwrap_or_default(),
                            ),
                            _ => result_labels(b, rlabels, rlabels),
                        };
                        // A filtering comparison's fill-only series has no left metric name
                        // (Prometheus): mark it so the executor does not stamp one on it.
                        let labels = if b.op.is_comparison() && !b.return_bool {
                            crate::ast::shared_labels(labels.with(FILL_ORIGIN_LABEL, "1"))
                        } else {
                            labels
                        };
                        out.push((labels, v));
                    }
                }
            }
        }
        Ok(InstantVector { series: out })
    }

    pub(super) fn eval_scalar(&self, expr: &Expr, ctx: EvalContext) -> Result<f64> {
        match expr {
            Expr::Number(n) => Ok(*n),
            other => {
                let v = self.eval(other, ctx)?;
                if v.series.len() == 1 {
                    Ok(v.series[0].1)
                } else {
                    Ok(f64::NAN)
                }
            }
        }
    }

    pub(super) fn eval_string(&self, expr: &Expr, _ctx: EvalContext) -> Result<String> {
        // Grouping parens do not change a string argument: `("dst")` is `"dst"`.
        let mut expr = expr;
        while let Expr::Paren(inner) = expr {
            expr = inner;
        }
        match expr {
            Expr::Str(s) => Ok(s.clone()),
            other => Err(Error::Validation(format!(
                "expected string literal, got {other:?}"
            ))),
        }
    }
}
