//! `format_query`: the multi-line PromQL pretty-printer, a port of Prometheus's
//! `promql/parser/prettier.go` (pinned in `/tmp/prom/promql/parser`).
//!
//! A node is written on one line unless its single-line form is longer than 100 characters
//! (`maxCharactersPerLine`). A node that does split indents its children one level deeper, and
//! a child that is itself too long splits in turn. The single-line form of each node comes from
//! [`Expr::to_promql`], so this layer only decides where lines break.

use crate::ast::{AggregationOp, BinaryExpr, CallExpr, Expr, Grouping, UnaryOp};

/// Prometheus `maxCharactersPerLine`. A node whose single-line text is longer is split.
pub const MAX_CHARACTERS_PER_LINE: usize = 100;

/// Prometheus `indentString`: two spaces per level.
const INDENT: &str = "  ";

/// Formats a PromQL expression across lines, as Prometheus `Prettify` does.
pub fn format_query(expr: &Expr) -> String {
    pretty(expr, 0, MAX_CHARACTERS_PER_LINE)
}

/// [`format_query`] with an explicit line limit. Prometheus's own tests lower the limit to 10 to
/// exercise the split on short inputs; the production entry point keeps 100.
pub fn format_query_with_limit(expr: &Expr, max: usize) -> String {
    pretty(expr, 0, max)
}

fn indent(level: usize) -> String {
    INDENT.repeat(level)
}

/// `needsSplit`: the normalised single-line text is longer than the line limit.
fn needs_split(e: &Expr, max: usize) -> bool {
    e.to_promql().len() > max
}

/// The `Pretty(level)` of a node. A node that fits prints its single-line form, prefixed by the
/// indent of its level. A node that does not fit is laid out by its kind.
fn pretty(e: &Expr, level: usize, max: usize) -> String {
    match e {
        Expr::Aggregation(a) if needs_split(e, max) => pretty_aggregation(a, level, max),
        Expr::Binary(b) if needs_split(e, max) => pretty_binary(b, level, max),
        Expr::Call(c) if needs_split(e, max) => pretty_call(c, level, max),
        Expr::Paren(x) if needs_split(e, max) => {
            format!(
                "{}(\n{}\n{})",
                indent(level),
                pretty(x, level + 1, max),
                indent(level)
            )
        }
        Expr::Range(r) if r.step_ns.is_some() => {
            // Go SubqueryExpr.Pretty: a subquery that fits prints unindented (no level prefix);
            // one that does not fit lays out its inner expression at this level, then the suffix.
            if needs_split(e, max) {
                format!(
                    "{}{}",
                    pretty(&r.expr, level, max),
                    crate::printer::subquery_suffix(r)
                )
            } else {
                e.to_promql()
            }
        }
        Expr::Unary(op, x) => {
            // The unary operator takes the indent; its child is laid out without its own indent.
            let sign = match op {
                UnaryOp::Neg => "-",
                UnaryOp::Pos => "+",
            };
            format!(
                "{}{}{}",
                indent(level),
                sign,
                pretty(x, level, max).trim_start()
            )
        }
        _ => format!("{}{}", indent(level), e.to_promql()),
    }
}

/// `AggregateExpr.Pretty`: `op by (...)(` then the parameter and the body on their own lines.
fn pretty_aggregation(a: &crate::ast::AggregationExpr, level: usize, max: usize) -> String {
    let mut s = indent(level);
    s.push_str(&aggregation_head(a));
    s.push_str("(\n");
    if let Some(param) = a.param.as_ref().filter(|_| takes_param(a.op)) {
        s.push_str(&format!("{},\n", pretty(param, level + 1, max)));
    }
    s.push_str(&format!(
        "{}\n{})",
        pretty(&a.expr, level + 1, max),
        indent(level)
    ));
    s
}

/// `ShortString` for an aggregate: the operator and its grouping, without the body.
fn aggregation_head(a: &crate::ast::AggregationExpr) -> String {
    let op = match a.op {
        AggregationOp::Sum => "sum",
        AggregationOp::Avg => "avg",
        AggregationOp::Min => "min",
        AggregationOp::Max => "max",
        AggregationOp::Count => "count",
        AggregationOp::Stddev => "stddev",
        AggregationOp::Stdvar => "stdvar",
        AggregationOp::TopK => "topk",
        AggregationOp::BottomK => "bottomk",
        AggregationOp::Quantile => "quantile",
        AggregationOp::CountValues => "count_values",
        AggregationOp::Group => "group",
        AggregationOp::LimitK => "limitk",
        AggregationOp::LimitRatio => "limit_ratio",
    };
    let labels = match &a.grouping {
        Grouping::None => return op.to_string(),
        Grouping::By(ls) if ls.is_empty() => return op.to_string(),
        Grouping::Without(ls) if ls.is_empty() => return op.to_string(),
        Grouping::By(ls) => format!("by ({})", ls.join(", ")),
        Grouping::Without(ls) => format!("without ({})", ls.join(", ")),
    };
    format!("{op} {labels} ")
}

/// Go `IsAggregatorWithParam`: the aggregators whose parameter prints on its own line with a comma.
fn takes_param(op: AggregationOp) -> bool {
    matches!(
        op,
        AggregationOp::TopK
            | AggregationOp::BottomK
            | AggregationOp::CountValues
            | AggregationOp::Quantile
            | AggregationOp::LimitK
            | AggregationOp::LimitRatio
    )
}

/// `BinaryExpr.Pretty`: LHS, then the operator line with its modifiers, then RHS. The operand
/// lines are laid out one level deeper.
fn pretty_binary(b: &BinaryExpr, level: usize, max: usize) -> String {
    format!(
        "{}\n{}{}\n{}",
        pretty(&b.lhs, level + 1, max),
        indent(level),
        binary_op_tail(b),
        pretty(&b.rhs, level + 1, max)
    )
}

/// The operator and its modifiers as they print between the operands.
fn binary_op_tail(b: &BinaryExpr) -> String {
    let sym = binary_op_symbol(b);
    let bool_mod = if b.return_bool { " bool" } else { "" };
    let matching = binary_matching_suffix(b);
    format!("{sym}{bool_mod}{matching}")
}

fn binary_op_symbol(b: &BinaryExpr) -> &'static str {
    crate::printer::binary_op_text(b.op)
}

fn binary_matching_suffix(b: &BinaryExpr) -> String {
    crate::printer::matching_text(b.matching.as_ref(), &b.fill)
}

/// `Call.Pretty`: the function name, then its arguments one per line at one level deeper.
fn pretty_call(c: &CallExpr, level: usize, max: usize) -> String {
    let args: Vec<String> = c.args.iter().map(|a| pretty(a, level + 1, max)).collect();
    format!(
        "{}{}(\n{}\n{})",
        indent(level),
        c.name,
        args.join(",\n"),
        indent(level)
    )
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::format_query_with_limit;
    use crate::lang::QueryLanguage;
    use crate::parser::parse_expr_in;

    /// Go's pinned cases run with `maxCharactersPerLine = 10`, so the split is exercised on
    /// short inputs. Each `(input, expected)` is copied from `prettier_test.go`.
    fn pretty(input: &str) -> String {
        let e = parse_expr_in(input, QueryLanguage::PromQl).unwrap();
        format_query_with_limit(&e, 10)
    }

    #[test]
    fn aggregates_match_prometheus_pretty_cases() {
        assert_eq!(pretty("sum(foo)"), "sum(foo)");
        assert_eq!(
            pretty("sum by() (task:errors:rate10s{job=\"s\"})"),
            "sum(\n  task:errors:rate10s{job=\"s\"}\n)"
        );
        assert_eq!(
            pretty("sum without(job,foo) (task:errors:rate10s{job=\"s\"})"),
            "sum without (job, foo) (\n  task:errors:rate10s{job=\"s\"}\n)"
        );
        assert_eq!(
            pretty("sum by(job,foo) (task:errors:rate10s{job=\"s\"})"),
            "sum by (job, foo) (\n  task:errors:rate10s{job=\"s\"}\n)"
        );
    }

    #[test]
    fn binary_operators_match_prometheus_pretty_cases() {
        assert_eq!(pretty("a+b"), "a + b");
        assert_eq!(pretty("a == bool 1"), "  a\n== bool\n  1");
        assert_eq!(pretty("a + ignoring(job) b"), "  a\n+ ignoring (job)\n  b");
        assert_eq!(pretty("foo_1 + foo_2"), "  foo_1\n+\n  foo_2");
        assert_eq!(
            pretty("foo_1 + foo_2 + foo_3"),
            "    foo_1\n  +\n    foo_2\n+\n  foo_3"
        );
        assert_eq!(
            pretty("foo_1 + foo_2 + foo_3 + foo_4"),
            "      foo_1\n    +\n      foo_2\n  +\n    foo_3\n+\n  foo_4"
        );
    }

    #[test]
    fn a_query_under_the_limit_prints_on_one_line() {
        let e = parse_expr_in("rate(http_requests_total[5m])", QueryLanguage::PromQl).unwrap();
        assert_eq!(super::format_query(&e), "rate(http_requests_total[5m])");
    }
}
