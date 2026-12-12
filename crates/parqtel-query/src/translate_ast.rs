//! Port of Prometheus `web/api/v1/translate_ast.go`: a parsed expression as typed JSON nodes for the
//! UI tree view and the `parse_query` endpoint. Each branch below cites the Go line it mirrors.
//! Durations are milliseconds; an absent duration expression is `null`.

use serde_json::{json, Value};

use crate::ast::{
    AggregationExpr, AggregationOp, AtTime, BinaryExpr, BinaryOp, CallExpr, Dur, DurBinary,
    DurExpr, DurUnary, Expr, FillValues, Grouping, MatchCardinality, RangeExpr, RangeModifier,
    SelectorExpr, UnaryOp, VectorMatch,
};
use crate::matcher::{LabelMatcher, MatchOp};
use crate::parser::is_scalar;
use crate::printer::binary_op_text;

/// Go `translateAST(node)` (translate_ast.go:27). Returns `null` for an absent node.
pub fn translate_ast(e: &Expr) -> Value {
    match e {
        // translate_ast.go:35-42
        Expr::Aggregation(a) => aggregation(a),
        // translate_ast.go:43-70
        Expr::Binary(b) => binary(b),
        // translate_ast.go:71-86
        Expr::Call(c) => call(c),
        // translate_ast.go:87-99: a matrix selector is a Range whose inner is a plain selector
        Expr::Range(r) if r.step_ns.is_none() => match r.expr.as_ref() {
            Expr::Selector(vs) => matrix_selector(r, vs),
            _ => subquery(r),
        },
        // translate_ast.go:100-112: a range over a non-selector, or a subquery with a step.
        Expr::Range(r) => subquery(r),
        // translate_ast.go:113-118 (a number literal, `val` as FormatFloat 'f' -1)
        Expr::Number(n) => json!({"type": "numberLiteral", "val": go_float(*n)}),
        // translate_ast.go:119-124
        Expr::Paren(x) => json!({"type": "parenExpr", "expr": translate_ast(x)}),
        // translate_ast.go:125-127
        Expr::Str(s) => json!({"type": "stringLiteral", "val": s}),
        // translate_ast.go:128-133
        Expr::Unary(op, x) => json!({
            "type": "unaryExpr",
            "op": match op { UnaryOp::Neg => "-", UnaryOp::Pos => "+" },
            "expr": translate_ast(x),
        }),
        // translate_ast.go:134-148
        Expr::Selector(s) => vector_selector(s),
    }
}

/// translate_ast.go:27-35 (AggregateExpr). `grouping` is `sanitizeList` (never null).
fn aggregation(a: &AggregationExpr) -> Value {
    let (grouping, without) = match &a.grouping {
        Grouping::None => (vec![], false),
        Grouping::By(ls) => (ls.clone(), false),
        Grouping::Without(ls) => (ls.clone(), true),
    };
    json!({
        "type": "aggregation",
        "op": aggregation_op(a.op),
        "expr": translate_ast(&a.expr),
        "param": a.param.as_deref().map(translate_ast).unwrap_or(Value::Null),
        "grouping": grouping,
        "without": without,
    })
}

/// Go `AggregateExpr.Op.String()`: the lowercase keyword from `lex.go:107-127`.
fn aggregation_op(op: AggregationOp) -> &'static str {
    match op {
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
    }
}

/// translate_ast.go:43-70 (BinaryExpr). Go sets `VectorMatching` for two vector operands even with
/// no modifier: `one-to-one`, or `many-to-many` for a set operator (parse.go:800-835). A scalar
/// operand clears it to null.
fn binary(b: &BinaryExpr) -> Value {
    let matching = match &b.matching {
        _ if is_scalar(&b.lhs) || is_scalar(&b.rhs) => Value::Null,
        Some((m, card)) => {
            let (on, labels) = match m {
                VectorMatch::All => (false, vec![]),
                VectorMatch::On(ls) => (true, ls.clone()),
                VectorMatch::Ignoring(ls) => (false, ls.clone()),
            };
            let is_set = matches!(b.op, BinaryOp::And | BinaryOp::Or | BinaryOp::Unless);
            let (card_text, include) = match card {
                // parse.go:805-806: a set operator is many-to-many whatever modifier is written.
                _ if is_set => ("many-to-many", vec![]),
                MatchCardinality::OneToOne => ("one-to-one", vec![]),
                MatchCardinality::ManyToOne(inc) => ("many-to-one", inc.clone()),
                MatchCardinality::OneToMany(inc) => ("one-to-many", inc.clone()),
            };
            json!({
                "card": card_text,
                "labels": labels,
                "on": on,
                "include": include,
                "fillValues": fill_values(&b.fill),
            })
        }
        None => {
            let card = if matches!(b.op, BinaryOp::And | BinaryOp::Or | BinaryOp::Unless) {
                "many-to-many"
            } else {
                "one-to-one"
            };
            json!({
                "card": card,
                "labels": [],
                "on": false,
                "include": [],
                "fillValues": fill_values(&b.fill),
            })
        }
    };
    json!({
        "type": "binaryExpr",
        "op": binary_op_text(b.op),
        "lhs": translate_ast(&b.lhs),
        "rhs": translate_ast(&b.rhs),
        "matching": matching,
        "bool": b.return_bool,
    })
}

/// translate_ast.go:50-53: `lhs`/`rhs` are the fill values as numbers, or null when unset.
fn fill_values(f: &FillValues) -> Value {
    json!({"lhs": f.lhs, "rhs": f.rhs})
}

/// translate_ast.go:71-86 (Call). `argTypes`/`variadic` come from the registry; `returnType` is
/// derived from Go's `ReturnType` table (functions.go): scalar for `pi`, `scalar`, `time`, vector
/// otherwise.
fn call(c: &CallExpr) -> Value {
    let spec = crate::lang::lookup(&c.name);
    let arg_types: Vec<&str> = spec
        .map(|s| s.args.iter().map(|a| arg_type_text(*a)).collect())
        .unwrap_or_default();
    json!({
        "type": "call",
        "func": {
            "name": c.name,
            "argTypes": arg_types,
            "variadic": spec.map(|s| s.variadic).unwrap_or(0),
            "returnType": return_type(&c.name),
        },
        "args": c.args.iter().map(translate_ast).collect::<Vec<_>>(),
    })
}

/// Go `ValueType` strings (value.go:28-31): `"vector"`, `"scalar"`, `"matrix"`, `"string"`.
fn arg_type_text(a: crate::lang::Arg) -> &'static str {
    match a {
        crate::lang::Arg::Vector => "vector",
        crate::lang::Arg::Scalar => "scalar",
        crate::lang::Arg::Matrix => "matrix",
        crate::lang::Arg::String => "string",
    }
}

/// Go `Function.ReturnType` (functions.go): scalar for `pi`, `scalar`, `time`, vector otherwise.
/// Shares the parser's scalar rule so the two never disagree.
fn return_type(name: &str) -> &'static str {
    if crate::parser::returns_scalar(name) {
        "scalar"
    } else {
        "vector"
    }
}

/// translate_ast.go:87-99 (MatrixSelector). The range and offset are milliseconds; `rangeExpr` and
/// `offsetExpr` carry the duration trees (`null` when the value is resolved).
fn matrix_selector(r: &RangeExpr, vs: &SelectorExpr) -> Value {
    let (offset, offset_expr) = offset_fields(Some(&r.offset_ns));
    let (range, range_expr) = range_fields(&r.range_ns);
    json!({
        "type": "matrixSelector",
        "name": vs.metric_name.clone().unwrap_or_default(),
        "range": range,
        "rangeExpr": range_expr,
        "offset": offset,
        "offsetExpr": offset_expr,
        "matchers": selector_matchers(vs),
        "timestamp": timestamp(vs.at_ns.as_ref()),
        "startOrEnd": start_or_end(vs.at_ns.as_ref()),
        "anchored": matches!(r.modifier, Some(RangeModifier::Anchored)),
        "smoothed": matches!(r.modifier, Some(RangeModifier::Smoothed)),
    })
}

/// translate_ast.go:100-112 (SubqueryExpr). `step` is the resolution, in milliseconds.
fn subquery(r: &RangeExpr) -> Value {
    let (range, range_expr) = range_fields(&r.range_ns);
    let (offset, offset_expr) = offset_fields(Some(&r.offset_ns));
    let (step, step_expr) = match r.step_ns.as_ref() {
        Some(s) => range_fields(s),
        None => (json!(0), Value::Null),
    };
    json!({
        "type": "subquery",
        "expr": translate_ast(&r.expr),
        "range": range,
        "rangeExpr": range_expr,
        "offset": offset,
        "offsetExpr": offset_expr,
        "step": step,
        "stepExpr": step_expr,
        "timestamp": timestamp(r.at_ns.as_ref()),
        "startOrEnd": start_or_end(r.at_ns.as_ref()),
    })
}

/// translate_ast.go:134-148 (VectorSelector). Same duration split as the matrix selector.
fn vector_selector(sel: &SelectorExpr) -> Value {
    let (offset, offset_expr) = offset_fields(sel.offset_ns.as_ref());
    json!({
        "type": "vectorSelector",
        "name": sel.metric_name.clone().unwrap_or_default(),
        "offset": offset,
        "offsetExpr": offset_expr,
        "matchers": selector_matchers(sel),
        "timestamp": timestamp(sel.at_ns.as_ref()),
        "startOrEnd": start_or_end(sel.at_ns.as_ref()),
        "anchored": matches!(sel.modifier, Some(RangeModifier::Anchored)),
        "smoothed": matches!(sel.modifier, Some(RangeModifier::Smoothed)),
    })
}
/// Go `assembleVectorSelector` (parse.go:466-476): a name written outside the braces becomes an
/// equality matcher on `__name__`, appended after the user's matchers.
fn selector_matchers(sel: &SelectorExpr) -> Value {
    let mut out: Vec<Value> = sel
        .matchers
        .iter()
        .map(|m| json!({"name": m.name, "value": m.value, "type": match_op_text(m.op)}))
        .collect();
    if let Some(name) = &sel.metric_name {
        out.push(json!({"name": "__name__", "value": name, "type": "="}));
    }
    Value::Array(out)
}

/// translate_ast.go:203-215 (translateMatchers): one `{name, value, type}` object per matcher.
pub fn translate_matchers(matchers: &[LabelMatcher]) -> Value {
    Value::Array(
        matchers
            .iter()
            .map(|m| json!({"name": m.name, "value": m.value, "type": match_op_text(m.op)}))
            .collect(),
    )
}

/// Go `labels.MatchType.String()`: the operator as written.
fn match_op_text(op: MatchOp) -> &'static str {
    match op {
        MatchOp::Equal => "=",
        MatchOp::NotEqual => "!=",
        MatchOp::RegexMatch => "=~",
        MatchOp::RegexNotMatch => "!~",
    }
}

/// translate_ast.go `offset` and `offsetExpr`: a resolved offset is milliseconds with a `null`
/// expression; a window-dependent one is `0` with the tree.
fn offset_fields(offset: Option<&Dur>) -> (Value, Value) {
    match offset {
        None => (json!(0), Value::Null),
        Some(d) => match d {
            Dur::Resolved { ns, src: None } => (json!(ns / 1_000_000), Value::Null),
            Dur::Resolved { src: Some(t), .. } => (json!(0), duration_expr(t)),
            Dur::Pending(t) => (json!(0), duration_expr(t)),
        },
    }
}

/// `range` and `rangeExpr`, with the same split as `offset`.
fn range_fields(d: &Dur) -> (Value, Value) {
    offset_fields(Some(d))
}

/// translate_ast.go `timestamp`: the fixed `@` time in milliseconds, `null` otherwise.
fn timestamp(at: Option<&AtTime>) -> Value {
    match at {
        Some(AtTime::Fixed(ns)) => json!(ns / 1_000_000),
        _ => Value::Null,
    }
}

/// translate_ast.go `startOrEnd` (getStartOrEnd): the keyword item string, `null` when absent.
fn start_or_end(at: Option<&AtTime>) -> Value {
    match at {
        Some(AtTime::Start) => json!("start"),
        Some(AtTime::End) => json!("end"),
        _ => Value::Null,
    }
}

/// translate_ast.go:150-199 (translateDurationExpr). A `Paren` folds into its child's `wrapped`.
pub fn duration_expr(e: &DurExpr) -> Value {
    match e {
        DurExpr::Paren(inner) => {
            let mut v = duration_expr(inner);
            if let Some(obj) = v.as_object_mut() {
                obj.insert("wrapped".into(), json!(true));
            }
            v
        }
        DurExpr::Num { secs, is_duration } => json!({
            "type": "numberLiteral",
            "val": go_float(*secs),
            "duration": is_duration,
        }),
        DurExpr::Step => node("step", Value::Null, Value::Null),
        DurExpr::Range => node("range", Value::Null, Value::Null),
        DurExpr::MinOf(a, b) => node("min_of", duration_expr(a), duration_expr(b)),
        DurExpr::MaxOf(a, b) => node("max_of", duration_expr(a), duration_expr(b)),
        DurExpr::Unary(op, x) => node(
            match op {
                DurUnary::Pos => "+",
                DurUnary::Neg => "-",
            },
            Value::Null,
            duration_expr(x),
        ),
        DurExpr::Binary(op, a, b) => node(dur_binary_text(*op), duration_expr(a), duration_expr(b)),
    }
}

fn node(op: &str, lhs: Value, rhs: Value) -> Value {
    json!({"type": "durationExpr", "op": op, "lhs": lhs, "rhs": rhs, "wrapped": false})
}

fn dur_binary_text(op: DurBinary) -> &'static str {
    match op {
        DurBinary::Add => "+",
        DurBinary::Sub => "-",
        DurBinary::Mul => "*",
        DurBinary::Div => "/",
        DurBinary::Mod => "%",
        DurBinary::Pow => "^",
    }
}

/// Go `strconv.FormatFloat(v, 'f', -1, 64)`: the shortest decimal, no exponent.
fn go_float(v: f64) -> String {
    if v.fract() == 0.0 && v.abs() < 1e15 {
        format!("{}", v as i64)
    } else {
        format!("{v}")
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use super::translate_ast;
    use crate::lang::QueryLanguage;
    use crate::parser::parse_expr_in;
    use serde_json::Value;

    fn translate(q: &str) -> Value {
        translate_ast(&parse_expr_in(q, QueryLanguage::PromQl).unwrap())
    }

    // Golden values follow translate_ast_test.go and parse.go:800-835.
    #[test]
    fn return_type_is_scalar_only_for_go_scalar_functions() {
        // functions.go: the entries with `ReturnType: ValueTypeScalar` are end, max_of, min_of, pi,
        // range, scalar, start, step and time. Every other Go function returns vector.
        for name in [
            "end", "max_of", "min_of", "pi", "range", "scalar", "start", "step", "time",
        ] {
            assert_eq!(super::return_type(name), "scalar", "{name}");
        }
        assert_eq!(translate("time()")["func"]["returnType"], "scalar");
        assert_eq!(translate("abs(x)")["func"]["returnType"], "vector");
    }

    #[test]
    fn plain_vector_binary_defaults_to_one_to_one_matching() {
        let m = &translate("a + b")["matching"];
        assert_eq!(m["card"], "one-to-one");
        assert_eq!(m["on"], false);
    }

    #[test]
    fn set_operator_uses_many_to_many() {
        assert_eq!(translate("a and b")["matching"]["card"], "many-to-many");
    }

    #[test]
    fn scalar_operand_clears_matching_to_null() {
        assert!(translate("1 + 2")["matching"].is_null());
    }

    #[test]
    fn tree_backed_range_prints_zero_with_rangeexpr() {
        let v = translate("foo[5m+1m]");
        assert_eq!(v["range"], 0);
        assert_eq!(v["rangeExpr"]["op"], "+");
    }

    #[test]
    fn parenthesised_range_selector_is_rejected_as_go_does() {
        // Go's `$1.(*VectorSelector)` does not unwrap parens (generated_parser.y:666).
        let err = parse_expr_in("(x)[5m]", QueryLanguage::PromQl).unwrap_err();
        assert!(err
            .to_string()
            .contains("ranges only allowed for vector selectors"));
    }
}

#[cfg(test)]
mod parql_tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use super::translate_ast;
    use crate::lang::QueryLanguage;
    use crate::parser::parse_expr_in;

    /// ParQl accepts a range over any expression, and the translator must not panic on it.
    #[test]
    fn parql_range_over_non_selector_translates_without_panic() {
        for q in ["sum(x)[5m]", "rate(x[1m])[1h]"] {
            let e = parse_expr_in(q, QueryLanguage::ParQl).unwrap();
            let v = translate_ast(&e);
            assert_eq!(v["type"], "subquery", "{q}");
        }
    }
}

#[cfg(test)]
mod scalar_operand_tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use super::translate_ast;
    use crate::lang::QueryLanguage;
    use crate::parser::parse_expr_in;

    /// parse.go:828-835: matching labels on a scalar operand are a parse error in PromQL.
    #[test]
    fn scalar_operand_with_matching_labels_is_rejected_in_promql() {
        let err = parse_expr_in("x * on(job) 2", QueryLanguage::PromQl).unwrap_err();
        assert!(err
            .to_string()
            .contains("vector matching only allowed between instant vectors"));
    }

    /// parse.go:828-835: a fill modifier on a scalar operand is a parse error in PromQL.
    #[test]
    fn scalar_operand_with_fill_is_rejected_in_promql() {
        let err = parse_expr_in("x * fill(0) 2", QueryLanguage::PromQl).unwrap_err();
        assert!(err
            .to_string()
            .contains("filling in missing series only allowed"));
    }

    /// Empty labels pass Go's `len(MatchingLabels) > 0` test, so the matching prints as null.
    #[test]
    fn scalar_operand_with_empty_on_prints_null_matching() {
        let e = parse_expr_in("x * on() 2", QueryLanguage::PromQl).unwrap();
        assert!(translate_ast(&e)["matching"].is_null());
    }

    /// ParQl accepts matching on a scalar operand, and the translator must print null.
    #[test]
    fn parql_scalar_operand_with_matching_prints_null() {
        let e = parse_expr_in("x * on(job) 2", QueryLanguage::ParQl).unwrap();
        assert!(translate_ast(&e)["matching"].is_null());
    }
}

/// Port of web/api/v1/translate_ast_test.go `TestTranslateASTDurationExpressions`: each case
/// asserts every `wantFields` entry with exact equality, using the Go `durationExpr` and
/// `durationNumber` helper shapes.
#[cfg(test)]
mod golden_duration_tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use super::translate_ast;
    use crate::lang::QueryLanguage;
    use crate::parser::parse_expr_in;
    use serde_json::{json, Value};

    /// Go `durationExpr(op, lhs, rhs, wrapped)`.
    fn dur(op: &str, lhs: Value, rhs: Value, wrapped: bool) -> Value {
        json!({"type": "durationExpr", "op": op, "lhs": lhs, "rhs": rhs, "wrapped": wrapped})
    }

    /// Go `durationNumber(val, duration)`.
    fn num(val: &str, duration: bool) -> Value {
        json!({"type": "numberLiteral", "val": val, "duration": duration})
    }

    fn check(query: &str, want_type: &str, fields: &[(&str, Value)]) {
        let e =
            parse_expr_in(query, QueryLanguage::PromQl).unwrap_or_else(|e| panic!("{query}: {e}"));
        let got = translate_ast(&e);
        assert_eq!(got["type"], want_type, "{query}: type");
        for (field, want) in fields {
            assert_eq!(&got[*field], want, "{query}: field {field}");
        }
    }

    #[test]
    fn regular_matrix_selector() {
        check(
            "foo[5m]",
            "matrixSelector",
            &[
                ("range", json!(300000)),
                ("rangeExpr", Value::Null),
                ("offset", json!(0)),
                ("offsetExpr", Value::Null),
            ],
        );
    }

    #[test]
    fn regular_matrix_selector_with_offset() {
        check(
            "foo[5m] offset 1m",
            "matrixSelector",
            &[
                ("range", json!(300000)),
                ("rangeExpr", Value::Null),
                ("offset", json!(60000)),
                ("offsetExpr", Value::Null),
            ],
        );
    }

    #[test]
    fn matrix_selector_range_expression() {
        check(
            "foo[5m+1m]",
            "matrixSelector",
            &[
                ("range", json!(0)),
                (
                    "rangeExpr",
                    dur("+", num("300", true), num("60", true), false),
                ),
            ],
        );
    }

    #[test]
    fn matrix_selector_range_expression_with_offset_expression() {
        check(
            "foo[5m+1m] offset (10m/2)",
            "matrixSelector",
            &[
                (
                    "rangeExpr",
                    dur("+", num("300", true), num("60", true), false),
                ),
                ("offset", json!(0)),
                (
                    "offsetExpr",
                    dur("/", num("600", true), num("2", false), true),
                ),
            ],
        );
    }

    #[test]
    fn complex_matrix_selector_range_expression() {
        check(
            "foo[max_of(step(),5m+3m) ]",
            "matrixSelector",
            &[
                ("range", json!(0)),
                (
                    "rangeExpr",
                    dur(
                        "max_of",
                        dur("step", Value::Null, Value::Null, false),
                        dur("+", num("300", true), num("180", true), false),
                        false,
                    ),
                ),
            ],
        );
    }

    #[test]
    fn nested_min_of_and_max_of_matrix_selector_range_expression() {
        check(
            "foo[min_of(max_of(step(),5m+3m),10m-2m)]",
            "matrixSelector",
            &[
                ("range", json!(0)),
                (
                    "rangeExpr",
                    dur(
                        "min_of",
                        dur(
                            "max_of",
                            dur("step", Value::Null, Value::Null, false),
                            dur("+", num("300", true), num("180", true), false),
                            false,
                        ),
                        dur("-", num("600", true), num("120", true), false),
                        false,
                    ),
                ),
            ],
        );
    }

    #[test]
    fn range_preprocessor_expression() {
        check(
            "foo[range()]",
            "matrixSelector",
            &[
                ("range", json!(0)),
                ("rangeExpr", dur("range", Value::Null, Value::Null, false)),
            ],
        );
    }

    #[test]
    fn regular_subquery_selector() {
        check(
            "foo[5m:1m]",
            "subquery",
            &[
                ("range", json!(300000)),
                ("rangeExpr", Value::Null),
                ("step", json!(60000)),
                ("stepExpr", Value::Null),
                ("offset", json!(0)),
                ("offsetExpr", Value::Null),
            ],
        );
    }

    #[test]
    fn subquery_selector_duration_expressions() {
        check(
            "foo[4s+4s:1s*2] offset (5s-8)",
            "subquery",
            &[
                ("range", json!(0)),
                ("rangeExpr", dur("+", num("4", true), num("4", true), false)),
                ("step", json!(0)),
                ("stepExpr", dur("*", num("1", true), num("2", false), false)),
                ("offset", json!(0)),
                (
                    "offsetExpr",
                    dur("-", num("5", true), num("8", false), true),
                ),
            ],
        );
    }

    #[test]
    fn regular_vector_selector_offset() {
        check(
            "foo offset 5m",
            "vectorSelector",
            &[("offset", json!(300000)), ("offsetExpr", Value::Null)],
        );
    }

    #[test]
    fn vector_selector_offset_expression() {
        check(
            "foo offset -min_of(5s,step()+8s)",
            "vectorSelector",
            &[
                ("offset", json!(0)),
                (
                    "offsetExpr",
                    dur(
                        "-",
                        Value::Null,
                        dur(
                            "min_of",
                            num("5", true),
                            dur(
                                "+",
                                dur("step", Value::Null, Value::Null, false),
                                num("8", true),
                                false,
                            ),
                            false,
                        ),
                        false,
                    ),
                ),
            ],
        );
    }
}
