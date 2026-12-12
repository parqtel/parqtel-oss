//! `lint --lang promql <expr>`: report what makes an expression fail in PromQL (ADR-0003).
//!
//! Flow: a query PromQL accepts (with experimental functions off) has no findings. Otherwise the
//! query is parsed in ParQL, which is a superset. A query that fails in both modes is a syntax
//! error. A query that parses only as ParQL is walked, and each construct PromQL rejects is
//! reported. If the walk finds nothing, the PromQL error itself is the finding, so a rejected
//! query never looks clean. Names come from the registry and the AST, not a second list.

use crate::ast::{CallExpr, Expr, Grouping, RangeExpr, RangeModifier, SelectorExpr};
use crate::lang::{lookup, QueryLanguage};
use crate::parser::parse_expr_experimental;

/// One construct that PromQL rejects in the expression.
#[derive(Debug, PartialEq, Eq)]
pub struct Finding(pub String);

/// Lints `query` for PromQL. `Ok(findings)` is empty when PromQL accepts the query.
/// `Err` is a syntax error that both modes reject.
pub fn lint_promql(query: &str) -> Result<Vec<Finding>, String> {
    // Experimental functions and range modifiers are off, as in Prometheus by default.
    let promql_err = match parse_expr_experimental(query, QueryLanguage::PromQl, false) {
        Ok(_) => return Ok(Vec::new()),
        Err(e) => e.to_string(),
    };
    // A query PromQL accepts only with experimental features on is an experimental finding, not
    // a syntax error. The walk names each experimental construct it finds.
    if let Ok(expr) = parse_expr_experimental(query, QueryLanguage::PromQl, true) {
        let mut out = Vec::new();
        walk(&expr, &mut out);
        if out.is_empty() {
            // The walk named no experimental construct: keep the PromQL error, never a clean result.
            out.push(Finding(promql_err));
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out.dedup();
        return Ok(out);
    }
    let expr =
        parse_expr_experimental(query, QueryLanguage::ParQl, true).map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    walk(&expr, &mut out);
    if out.is_empty() {
        // The walk named nothing: keep the PromQL error so a rejected query is never a silent pass.
        out.push(Finding(promql_err));
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out.dedup();
    Ok(out)
}

fn walk(e: &Expr, out: &mut Vec<Finding>) {
    match e {
        Expr::Call(c) => check_call(c, out),
        Expr::Selector(s) => check_selector(s, out),
        Expr::Range(r) => check_range(r, out),
        Expr::Aggregation(a) => {
            check_grouping(&a.grouping, out);
            walk(&a.expr, out);
            if let Some(p) = &a.param {
                walk(p, out);
            }
        }
        Expr::Binary(b) => {
            walk(&b.lhs, out);
            walk(&b.rhs, out);
        }
        Expr::Paren(x) | Expr::Unary(_, x) => walk(x, out),
        Expr::Number(_) | Expr::Str(_) => {}
    }
}

fn check_call(c: &CallExpr, out: &mut Vec<Finding>) {
    // Experimental functions are gated in PromQL. Name them whether or not they are ParQL-only.
    if let Some(spec) = lookup(&c.name) {
        if spec.experimental {
            out.push(Finding(format!(
                "{}() is experimental in PromQL; needs --enable-feature=promql-experimental-functions",
                c.name
            )));
        }
    }
    if !QueryLanguage::PromQl.accepts_function(&c.name) {
        out.push(Finding(format!("{} is a ParQL extension", c.name)));
    }
    for a in &c.args {
        walk(a, out);
    }
}

fn modifier_finding(m: &RangeModifier) -> Finding {
    let name = match m {
        RangeModifier::Anchored => "anchored",
        RangeModifier::Smoothed => "smoothed",
    };
    Finding(format!(
        "range modifier {name} is experimental in PromQL; needs --enable-feature=promql-experimental-functions"
    ))
}

fn check_selector(s: &SelectorExpr, out: &mut Vec<Finding>) {
    if let Some(m) = &s.modifier {
        out.push(modifier_finding(m));
    }
    if let Some(name) = &s.metric_name {
        if name.contains('.') {
            out.push(Finding(format!(
                "unquoted metric name {name:?} is a ParQL extension; quote it"
            )));
        }
    }
    for m in &s.matchers {
        if m.name.contains('.') {
            out.push(Finding(format!(
                "unquoted label name {:?} is a ParQL extension; quote it",
                m.name
            )));
        }
    }
}

/// Grouping label names with a dot are unquoted ParQL names (PromQL rejects them).
fn check_grouping(g: &Grouping, out: &mut Vec<Finding>) {
    let labels = match g {
        Grouping::By(ls) | Grouping::Without(ls) => ls,
        Grouping::None => return,
    };
    for l in labels.iter().filter(|l| l.contains('.')) {
        out.push(Finding(format!(
            "unquoted label name {l:?} is a ParQL extension; quote it"
        )));
    }
}

fn check_range(r: &RangeExpr, out: &mut Vec<Finding>) {
    if let Some(m) = &r.modifier {
        out.push(modifier_finding(m));
    }
    walk(&r.expr, out);
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn promql_clean_query_has_no_findings() {
        assert!(lint_promql("rate(x[5m])").unwrap().is_empty());
        assert!(lint_promql("foo offset -step()").unwrap().is_empty());
    }

    #[test]
    fn mixed_query_reports_both_the_function_and_the_grouping_name() {
        let got = lint_promql("sum by (a.b) (label_del(x, \"l\"))").unwrap();
        let text: Vec<&str> = got.iter().map(|f| f.0.as_str()).collect();
        assert!(
            text.iter()
                .any(|t| t.starts_with("label_del is a ParQL extension")),
            "{text:?}"
        );
        assert!(text.iter().any(|t| t.contains("\"a.b\"")), "{text:?}");
    }

    #[test]
    fn range_modifier_is_an_experimental_finding_not_a_syntax_error() {
        let got = lint_promql("rate(x[5m] anchored)").unwrap();
        assert!(
            got.iter()
                .any(|f| f.0.contains("anchored") && f.0.contains("experimental")),
            "{got:?}"
        );
    }

    #[test]
    fn experimental_function_is_reported_with_the_flag_hint() {
        let got = lint_promql("double_exponential_smoothing(x[5m], 0.5, 0.5)").unwrap();
        assert!(
            got.iter().any(|f| f.0.contains("needs --enable-feature")),
            "{got:?}"
        );
    }

    #[test]
    fn guard_keeps_the_promql_error_when_the_walk_names_nothing() {
        // PromQL rejects the colon in a grouping label; ParQL accepts it, and the walk names no
        // construct for it, so the PromQL error must be the finding rather than an empty result.
        let got = lint_promql("sum by (a:b) (x)").unwrap();
        assert_eq!(got.len(), 1, "{got:?}");
        assert!(got[0].0.contains("cannot contain ':'"), "{got:?}");
    }

    #[test]
    fn experimental_function_is_one_experimental_finding() {
        let got = lint_promql("double_exponential_smoothing(x[5m], 0.5, 0.5)").unwrap();
        assert_eq!(got.len(), 1, "{got:?}");
        assert!(got[0].0.contains("experimental"), "{got:?}");
    }

    #[test]
    fn syntax_error_in_both_modes_is_an_error() {
        assert!(lint_promql("sum(x by (l))").is_err());
    }
}
