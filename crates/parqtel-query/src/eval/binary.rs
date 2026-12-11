//! Binary operators, vector matching and scalar/string operands.

use super::Evaluator;
use crate::ast::*;
use parqtel_core::{Error, LabelSet, Result};
use std::collections::BTreeMap;

/// Whether `e` has PromQL type scalar: a literal, a scalar-returning call, or
/// arithmetic over scalars. Such an operand broadcasts over the other side.
fn is_scalar(e: &Expr) -> bool {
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

fn filter_cmp(b: &BinaryExpr, v: f64) -> Option<f64> {
    if b.return_bool {
        Some(v)
    } else if b.op.is_comparison() && v == 0.0 {
        None // filtered out
    } else {
        Some(v)
    }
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

    if !projects && !drops_name {
        return crate::ast::SharedLabels::clone(lhs);
    }
    crate::ast::shared_labels(set.filtered(|k, _| {
        if k == "__name__" {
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
    })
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
        0.0 // filtered by filter_cmp for comparisons
    }
}

impl<'a> Evaluator<'a> {
    pub(super) fn eval_binary(&self, b: &BinaryExpr, ctx: EvalContext) -> Result<InstantVector> {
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
                    let v = apply_binary_op(b.op, a, rv, b.return_bool)?;
                    if let Some(v) = filter_cmp(b, v) {
                        out.push((labels, v));
                    }
                }
                Ok(InstantVector { series: out })
            }
            (false, true) => {
                let bb = scalar_of(&rhs);
                let mut out = Vec::new();
                for (labels, lv) in lhs.series {
                    let v = apply_binary_op(b.op, lv, bb, b.return_bool)?;
                    if let Some(v) = filter_cmp(b, v) {
                        out.push((labels, v));
                    }
                }
                Ok(InstantVector { series: out })
            }
            _ => {
                // vector op vector with optional matching
                self.eval_vector_binary(b, lhs, rhs)
            }
        }
    }

    fn eval_vector_binary(
        &self,
        b: &BinaryExpr,
        lhs: InstantVector,
        rhs: InstantVector,
    ) -> Result<InstantVector> {
        // Set operators operate on label-set membership.
        match b.op {
            BinaryOp::And => {
                let mut out = Vec::new();
                for (l, v) in lhs.series {
                    if rhs.get(&l).is_some() {
                        out.push((l, v));
                    }
                }
                return Ok(InstantVector { series: out });
            }
            BinaryOp::Or => {
                let mut out = lhs.series.clone();
                for (l, v) in rhs.series {
                    if lhs.get(&l).is_none() {
                        out.push((l, v));
                    }
                }
                return Ok(InstantVector { series: out });
            }
            BinaryOp::Unless => {
                let mut out = Vec::new();
                for (l, v) in lhs.series {
                    if rhs.get(&l).is_none() {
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

        let match_key = |labels: &LabelSet| -> Vec<(String, String)> {
            let mut k = Vec::new();
            for (lk, lv) in labels.iter() {
                let lk = lk.to_string();
                if lk == "__name__" {
                    continue;
                }
                match &vm {
                    VectorMatch::All => k.push((lk, lv.to_string())),
                    VectorMatch::On(list) => {
                        if list.contains(&lk) {
                            k.push((lk, lv.to_string()));
                        }
                    }
                    VectorMatch::Ignoring(list) => {
                        if !list.contains(&lk) {
                            k.push((lk, lv.to_string()));
                        }
                    }
                }
            }
            k.sort();
            k
        };

        // Build rhs index by match key
        type MatchKey = Vec<(String, String)>;
        type Matches = Vec<(crate::ast::SharedLabels, f64)>;
        let mut rhs_index: BTreeMap<MatchKey, Matches> = BTreeMap::new();
        for (labels, v) in rhs.series {
            rhs_index
                .entry(match_key(&labels))
                .or_default()
                .push((labels, v));
        }

        let mut out = Vec::new();
        // Keys that the left side matched, so the right side can emit its unmatched series.
        let mut lhs_keys: std::collections::BTreeSet<MatchKey> = std::collections::BTreeSet::new();
        for (llabels, lv) in lhs.series {
            let key = match_key(&llabels);
            lhs_keys.insert(key.clone());
            let matches = rhs_index.get(&key);
            match card {
                MatchCardinality::OneToOne => {
                    if let Some(matches) = matches {
                        if matches.len() == 1 {
                            let (rlabels, rv) = &matches[0];
                            let v = apply_binary_op(b.op, lv, *rv, b.return_bool)?;
                            if let Some(v) = filter_cmp(b, v) {
                                out.push((result_labels(b, &llabels, rlabels), v));
                            }
                        }
                        // multiple matches with 1:1 -> drop (Prometheus: many-to-many not allowed)
                    } else if let Some(fill_r) = b.fill.rhs {
                        // `fill` / `fill_right`: a left series with no right match takes the
                        // right fill value.
                        let v = apply_binary_op(b.op, lv, fill_r, b.return_bool)?;
                        if let Some(v) = filter_cmp(b, v) {
                            out.push((result_labels(b, &llabels, &llabels), v));
                        }
                    }
                }
                MatchCardinality::ManyToOne(extra) => {
                    if matches.is_none() {
                        // `fill` / `fill_right`: an unmatched many-side series takes the
                        // right fill value, keeping its own labels.
                        if let Some(fill_r) = b.fill.rhs {
                            let v = apply_binary_op(b.op, lv, fill_r, b.return_bool)?;
                            if let Some(v) = filter_cmp(b, v) {
                                out.push((result_labels(b, &llabels, &llabels), v));
                            }
                        }
                    }
                    if let Some(matches) = matches {
                        for (rlabels, rv) in matches {
                            let v = apply_binary_op(b.op, lv, *rv, b.return_bool)?;
                            if let Some(v) = filter_cmp(b, v) {
                                // group_left: projected match labels + extras from RHS
                                // group_left: LHS labels plus extras from RHS.
                                let base = result_labels(b, &llabels, rlabels);
                                let mut labels = (*base).clone();
                                for e in extra.iter() {
                                    if let Some(ev) = rlabels.get(e) {
                                        // `with` is a single-pass insert;
                                        // `merge` with a one-entry set clones
                                        // the whole map.
                                        labels = labels.with(e, ev);
                                    }
                                }
                                out.push((crate::ast::shared_labels(labels), v));
                            }
                        }
                    }
                }
                MatchCardinality::OneToMany(_) => {
                    // group_right: RHS side may have many LHS matches; swap roles
                    if let Some(matches) = matches {
                        for (rlabels, rv) in matches {
                            let v = apply_binary_op(b.op, lv, *rv, b.return_bool)?;
                            if let Some(v) = filter_cmp(b, v) {
                                out.push((result_labels(b, rlabels, &llabels), v));
                            }
                        }
                    } else if let Some(fill_r) = b.fill.rhs {
                        // `fill_right` on group_right: an unmatched "many" left series
                        // takes the right fill value, keeping its own labels.
                        let v = apply_binary_op(b.op, lv, fill_r, b.return_bool)?;
                        if let Some(v) = filter_cmp(b, v) {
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
            for (key, matches) in &rhs_index {
                if lhs_keys.contains(key) {
                    continue;
                }
                for (rlabels, rv) in matches {
                    let v = apply_binary_op(b.op, fill_l, *rv, b.return_bool)?;
                    if let Some(v) = filter_cmp(b, v) {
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
