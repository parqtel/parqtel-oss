//! `translate --from parql --to promql`: rewrite a ParQL expression into PromQL text where a
//! lossless form exists, and refuse where none does (ADR-0003, `parql-spec-delta.md`).
//!
//! Refusal is all-or-nothing: any refused construct means no output, so a caller never receives a
//! PromQL text that silently dropped part of the query.

use crate::ast::{BinaryExpr, BinaryOp, CallExpr, Expr, RangeExpr};
use crate::lang::lookup;
use crate::lang::QueryLanguage;
use crate::parser::parse_expr_in;

/// The outcome of a translation: PromQL text, plus notes the caller prints to stderr.
#[derive(Debug, PartialEq)]
pub struct Translation {
    pub promql: String,
    /// Constructs rewritten to an experimental PromQL function. The output needs the
    /// experimental-functions feature flag to run.
    pub experimental: Vec<String>,
}

/// Translates ParQL text to PromQL. `Err` lists every refused construct, one per line.
pub fn translate_parql_to_promql(query: &str) -> Result<Translation, String> {
    let expr = parse_expr_in(query, QueryLanguage::ParQl).map_err(|e| e.to_string())?;
    let mut refused = Vec::new();
    let mut experimental = Vec::new();
    let out = rewrite(&expr, &mut refused, &mut experimental);
    if !refused.is_empty() {
        return Err(refused.join("\n"));
    }
    experimental.sort();
    experimental.dedup();
    Ok(Translation {
        promql: out.to_promql(),
        experimental,
    })
}

fn rewrite(e: &Expr, refused: &mut Vec<String>, experimental: &mut Vec<String>) -> Expr {
    match e {
        Expr::Call(c) => rewrite_call(c, refused, experimental),
        Expr::Binary(b) => Expr::Binary(BinaryExpr {
            lhs: Box::new(rewrite(&b.lhs, refused, experimental)),
            rhs: Box::new(rewrite(&b.rhs, refused, experimental)),
            ..b.clone()
        }),
        Expr::Aggregation(a) => {
            let mut a = a.clone();
            a.expr = Box::new(rewrite(&a.expr, refused, experimental));
            Expr::Aggregation(a)
        }
        Expr::Range(r) => Expr::Range(RangeExpr {
            expr: Box::new(rewrite(&r.expr, refused, experimental)),
            ..r.clone()
        }),
        Expr::Paren(x) => Expr::Paren(Box::new(rewrite(x, refused, experimental))),
        Expr::Unary(op, x) => Expr::Unary(*op, Box::new(rewrite(x, refused, experimental))),
        Expr::Selector(_) | Expr::Number(_) | Expr::Str(_) => e.clone(),
    }
}

fn rewrite_call(c: &CallExpr, refused: &mut Vec<String>, experimental: &mut Vec<String>) -> Expr {
    let args: Vec<Expr> = c
        .args
        .iter()
        .map(|a| rewrite(a, refused, experimental))
        .collect();
    match c.name.as_str() {
        // No lossless PromQL form: label deletion is not label_replace, and aggregation would
        // change samples and cardinality (parql-spec-delta.md, keeper).
        "label_del" => {
            refused.push("label_del has no lossless PromQL form; refused".into());
            Expr::Call(CallExpr {
                name: c.name.clone(),
                args,
            })
        }
        // Chosen by the user: refused, like label_del, because PromQL has no equivalent.
        "day_of_month_iso" => {
            refused.push("day_of_month_iso has no PromQL equivalent; refused".into());
            Expr::Call(CallExpr {
                name: c.name.clone(),
                args,
            })
        }
        // Rename to the PromQL name. The replacement is experimental in Prometheus.
        "holt_winters" => {
            experimental.push("double_exponential_smoothing".into());
            Expr::Call(CallExpr {
                name: "double_exponential_smoothing".into(),
                args,
            })
        }
        // `atan2(y, x)` becomes the infix form `y atan2 x` when the operands are a vector and a
        // scalar. The infix form is the only one PromQL accepts.
        "atan2" if args.len() == 2 => match <[Expr; 2]>::try_from(args) {
            Ok([y, x]) => Expr::Paren(Box::new(Expr::Binary(BinaryExpr {
                op: BinaryOp::Atan2,
                lhs: Box::new(paren_if_binary(y)),
                rhs: Box::new(paren_if_binary(x)),
                matching: None,
                return_bool: false,
                fill: Default::default(),
            }))),
            Err(args) => Expr::Call(CallExpr {
                name: c.name.clone(),
                args,
            }),
        },
        _ => {
            if let Some(spec) = lookup(&c.name) {
                if spec.experimental && !spec.prometheus {
                    refused.push(format!("{} has no PromQL form; refused", c.name));
                }
            }
            Expr::Call(CallExpr {
                name: c.name.clone(),
                args,
            })
        }
    }
}

/// Wraps a binary operand in parentheses. The printer never adds them, so without this an infix
/// `atan2` operand that is `a + b` would re-parse with `atan2` binding tighter than `+`.
fn paren_if_binary(e: Expr) -> Expr {
    match e {
        Expr::Binary(_) => Expr::Paren(Box::new(e)),
        other => other,
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn refuses_label_del_and_day_of_month_iso() {
        assert!(translate_parql_to_promql("label_del(x, \"a\")").is_err());
        assert!(translate_parql_to_promql("day_of_month_iso(x)").is_err());
    }

    #[test]
    fn refusal_is_all_or_nothing_even_when_another_construct_translates() {
        // holt_winters would translate on its own; the refused label_del blocks any output.
        assert!(
            translate_parql_to_promql("label_del(holt_winters(x[5m], 0.5, 0.5), \"a\")").is_err()
        );
    }

    #[test]
    fn holt_winters_renames_and_reports_experimental() {
        let t = translate_parql_to_promql("holt_winters(x[5m], 0.5, 0.5)").unwrap();
        assert_eq!(t.promql, "double_exponential_smoothing(x[5m], 0.5, 0.5)");
        assert_eq!(
            t.experimental,
            vec!["double_exponential_smoothing".to_string()]
        );
    }

    #[test]
    fn atan2_call_becomes_infix_operator() {
        let t = translate_parql_to_promql("atan2(x, 2)").unwrap();
        assert_eq!(t.promql, "(x atan2 2)");
        assert!(t.experimental.is_empty());
    }

    /// The printed output must re-parse to the grouping the ParQL input meant, not to a tighter
    /// `atan2` precedence. Each case checks the re-parsed PromQL text.
    #[test]
    fn atan2_output_reparses_with_its_grouping() {
        for (parql, want) in [
            ("atan2(a + b, 2)", "((a + b) atan2 2)"),
            ("atan2(x, 2) ^ 2", "(x atan2 2) ^ 2"),
        ] {
            let out = translate_parql_to_promql(parql).unwrap().promql;
            assert_eq!(out, want, "printed form for {parql}");
            let reparsed = parse_expr_in(&out, crate::lang::QueryLanguage::PromQl)
                .expect("translated output parses as PromQL")
                .to_promql();
            assert_eq!(reparsed, want, "re-parse of {parql}");
        }
    }

    #[test]
    fn plain_promql_passes_through_unchanged() {
        let t = translate_parql_to_promql("sum(rate(x[5m]))").unwrap();
        assert_eq!(t.promql, "sum(rate(x[5m]))");
    }
}
