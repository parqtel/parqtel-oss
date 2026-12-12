//! Tests for the `parser` module.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::*;
use crate::lang::QueryLanguage;

fn assert_parses(q: &str) -> Expr {
    parse_expr(q).unwrap_or_else(|e| panic!("{q:?} failed: {e}"))
}

#[test]
fn lexer_duration_tokens() {
    let mut l = Lexer::new("cpu > bool 80 offset 5m");
    let toks: Vec<Tok> = vec![
        Tok::Ident("cpu".into()),
        Tok::Gt,
        Tok::Ident("bool".into()),
        Tok::Number(80.0),
        Tok::Ident("offset".into()),
        Tok::Ident("5m".into()),
        Tok::Eof,
    ];
    for want in toks {
        let got = l.next_token().unwrap();
        assert_eq!(got, want, "token mismatch");
    }
}

#[test]
fn bare_selector() {
    assert_parses("cpu_usage");
}

#[test]
fn avg_over_time_parses() {
    let e = assert_parses("avg_over_time(cpu_usage[5m])");
    match &e {
        Expr::Call(c) => {
            assert_eq!(c.name, "avg_over_time");
            assert_eq!(c.args.len(), 1);
            assert!(matches!(c.args[0], Expr::Range(_)));
        }
        other => panic!("expected call, got {other:?}"),
    }
}

#[test]
fn selector_with_matchers() {
    assert_parses(r#"http_requests_total{service.name="api",method=~"GET|POST"}"#);
}

#[test]
fn nested_call_aggregation() {
    let e = assert_parses("sum by (job) (rate(http_requests_total[5m]))");
    assert!(matches!(e, Expr::Aggregation(_)));
}

#[test]
fn trailing_grouping_by() {
    // `sum(x) by (job)` — grouping AFTER the aggregation body.
    let e = assert_parses("sum(http_requests_total) by (job)");
    match &e {
        Expr::Aggregation(a) => {
            assert!(matches!(&a.grouping, Grouping::By(ls) if ls == &vec!["job".to_string()]));
        }
        other => panic!("expected aggregation, got {other:?}"),
    }
}

#[test]
fn trailing_grouping_without_multi_label() {
    let e = assert_parses("count(http_requests_total{a=\"b\"}) without (job, instance)");
    match &e {
        Expr::Aggregation(a) => {
            assert!(matches!(
                &a.grouping,
                Grouping::Without(ls)
                    if ls == &vec!["job".to_string(), "instance".to_string()]
            ));
        }
        other => panic!("expected aggregation, got {other:?}"),
    }
}

#[test]
fn leading_grouping_still_wins_over_trailing() {
    // `sum by (job) (x)` must keep the LEADING grouping; a stray trailing
    // `by` after the body is a parse error in PromQL and must not silently
    // override. (We accept the leading one and reject ambiguity by only
    // parsing a trailing clause when no leading clause was present.)
    let e = assert_parses("sum by (job) (http_requests_total)");
    match &e {
        Expr::Aggregation(a) => {
            assert!(matches!(&a.grouping, Grouping::By(ls) if ls == &vec!["job".to_string()]));
        }
        other => panic!("expected aggregation, got {other:?}"),
    }
}

#[test]
fn trailing_grouping_with_nested_expr() {
    let e = assert_parses("sum(rate(http_requests_total[5m])) by (job)");
    match &e {
        Expr::Aggregation(a) => {
            assert!(matches!(&a.grouping, Grouping::By(ls) if ls == &vec!["job".to_string()]));
            assert!(matches!(&*a.expr, Expr::Call(_)));
        }
        other => panic!("expected aggregation, got {other:?}"),
    }
}

#[test]
fn binary_ratio() {
    let e = assert_parses(r#"a{f="x"} / b{f="y"}"#);
    match e {
        Expr::Binary(b) => {
            assert_eq!(b.op, BinaryOp::Div);
            assert!(b.matching.is_none());
        }
        other => panic!("expected binary, got {other:?}"),
    }
}

#[test]
fn vector_matching_on_group_left() {
    let e = assert_parses(r#"a * on(x, y) group_left(z) b"#);
    match e {
        Expr::Binary(b) => {
            let (vm, card) = b.matching.unwrap();
            assert!(matches!(vm, VectorMatch::On(ls) if ls == vec!["x", "y"]));
            assert!(matches!(card, MatchCardinality::ManyToOne(ls) if ls == vec!["z"]));
        }
        other => panic!("expected binary, got {other:?}"),
    }
}

#[test]
fn precedence_mul_over_add() {
    // 1 + 2 * 3 parses as 1 + (2*3)
    let e = assert_parses("1 + 2 * 3");
    match e {
        Expr::Binary(b) => {
            assert_eq!(b.op, BinaryOp::Add);
            assert!(matches!(*b.rhs, Expr::Binary(r) if r.op == BinaryOp::Mul));
        }
        other => panic!("expected binary, got {other:?}"),
    }
}

#[test]
fn paren_grouping_overrides() {
    // (1 + 2) * 3 parses as (1+2) * 3
    let e = assert_parses("(1 + 2) * 3");
    match e {
        Expr::Binary(b) => {
            assert_eq!(b.op, BinaryOp::Mul);
            assert!(matches!(*b.lhs, Expr::Paren(_)));
        }
        other => panic!("expected binary, got {other:?}"),
    }
}

#[test]
fn subquery_range_with_step() {
    let e = assert_parses("max_over_time(rate(x[5m])[1h:30s])");
    assert!(matches!(e, Expr::Call(_)));
}

#[test]
fn aggregation_without() {
    assert_parses("sum without (instance) (cpu)");
}

#[test]
fn unary_minus() {
    assert_parses("-cpu_usage");
}

#[test]
fn offset_on_selector() {
    assert_parses("cpu_usage offset 5m");
}

#[test]
fn bool_modifier() {
    let e = assert_parses("cpu > bool 80");
    match e {
        Expr::Binary(b) => assert!(b.return_bool),
        other => panic!("expected binary, got {other:?}"),
    }
}

#[test]
fn topk_two_args() {
    let e = assert_parses("topk(5, cpu_usage)");
    match e {
        Expr::Aggregation(a) => {
            assert_eq!(a.op, AggregationOp::TopK);
            assert!(a.param.is_some());
        }
        other => panic!("expected aggregation, got {other:?}"),
    }
}

#[test]
fn absent_range_parses() {
    let e = assert_parses(r#"absent_over_time(nonexistent{env="prod"}[5m])"#);
    match &e {
        Expr::Call(call) => {
            assert_eq!(call.name, "absent_over_time");
            assert!(
                matches!(call.args[0], Expr::Range(_)),
                "arg0 is {:?}",
                call.args[0]
            );
        }
        other => panic!("expected call, got {other:?}"),
    }
}

#[test]
fn chained_composition() {
    // The canonical RED pattern
    assert_parses(
        r#"histogram_quantile(0.9, sum by (le, job) (rate(http_request_duration_seconds_bucket[5m])))"#,
    );
}

#[test]
fn at_modifier_start_and_end_are_window_relative() {
    use crate::ast::AtTime;
    let at = |q: &str| match crate::parser::parse_expr_in(q, QueryLanguage::PromQl).unwrap() {
        Expr::Selector(s) => s.at_ns,
        other => panic!("not a selector: {other:?}"),
    };
    assert_eq!(at("x @ start()"), Some(AtTime::Start));
    assert_eq!(at("x @ end()"), Some(AtTime::End));
    assert_eq!(at("x @ START()"), Some(AtTime::Start));
    assert_eq!(at("x @ 100"), Some(AtTime::Fixed(100_000_000_000)));
}

#[test]
fn at_modifier_pins_selector_time() {
    let at = |q: &str| match parse_expr(q).unwrap() {
        Expr::Selector(s) => (s.at_ns, s.offset_ns),
        other => panic!("not a selector: {other:?}"),
    };
    assert_eq!(at("x @ 100"), (Some(AtTime::Fixed(100_000_000_000)), None));
    assert_eq!(
        at("x @ 1.5 offset 5m"),
        (
            Some(AtTime::Fixed(1_500_000_000)),
            Some(Dur::resolved(300_000_000_000))
        )
    );
    assert_eq!(
        at("x offset 5m @ -10"),
        (
            Some(AtTime::Fixed(-10_000_000_000)),
            Some(Dur::resolved(300_000_000_000))
        )
    );
    assert!(parse_expr("x @").is_err());
    assert!(parse_expr("x @ 1 @ 2").is_err());
    assert!(parse_expr("1 @ 2").is_err());
}

#[test]
fn rejects_trailing_garbage() {
    assert!(parse_expr("cpu_usage )").is_err());
}

#[test]
fn comparison_ops() {
    assert_parses("cpu_usage > 0.8");
    assert_parses("cpu_usage >= 0.8");
    assert_parses("cpu_usage < 0.8");
    assert_parses("cpu_usage <= 0.8");
    assert_parses("cpu_usage == 0.8");
    assert_parses("cpu_usage != 0.8");
}

#[test]
fn set_operators() {
    assert_parses(r#"a{f="1"} and b"#);
    assert_parses(r#"a{f="1"} unless b"#);
    assert_parses(r#"a or b"#);
}

#[test]
fn wrong_arity_is_a_parse_error() {
    for q in [
        "clamp(x, 1)",
        "clamp(x, 1, 2, 3)",
        r#"label_replace(x, "a")"#,
        "histogram_fraction(1)",
        "histogram_quantile()",
        "abs()",
        "abs(x, 1)",
        "pi(1)",
        "time(1)",
        "round(x, 1, 2)",
        "hour(x, 1)",
        "clamp_min(x)",
        "atan2(x)",
        "rate(x[5m], 1)",
        "quantile_over_time(x[5m])",
        r#"label_join(x, "a")"#,
        "label_del()",
        "holt_winters()",
        "holt_winters(x[5m], 0.1, 0.3, 0.5)",
    ] {
        let err = parse_expr(q).expect_err(q).to_string();
        assert!(err.contains("argument"), "{q}: {err}");
    }
}

#[test]
fn valid_arity_forms_still_parse() {
    for q in [
        "abs(x)",
        "pi()",
        "time()",
        "round(x)",
        "round(x, 5)",
        "hour()",
        "hour(x)",
        "clamp(x, 1, 2)",
        "clamp_max(x, 1)",
        "histogram_quantile(0.9, x)",
        "histogram_fraction(0, 1, x)",
        r#"label_replace(x, "a", "$1", "b", "(.*)")"#,
        r#"label_join(x, "a", "-")"#,
        r#"label_join(x, "a", "-", "b", "c")"#,
        r#"label_del(x, "a", "b")"#,
        r#"sort_by_label(x, "a", "b")"#,
        "holt_winters(x[5m])",
        "double_exponential_smoothing(x[5m], 0.1)",
        "double_exponential_smoothing(x[5m], 0.1, 0.3)",
        "predict_linear(x[5m], 60)",
        "unknown_fn(1, 2, 3)",
    ] {
        assert_parses(q);
    }
}

#[test]
fn promql_rejects_parql_only_functions() {
    for q in [
        "label_del(x, \"a\")",
        "atan2(y, x)",
        "holt_winters(x[5m], 0.5, 0.5)",
    ] {
        let err = parse_expr_in(q, QueryLanguage::PromQl)
            .expect_err(q)
            .to_string();
        assert!(err.contains("ParQL extension"), "{q}: {err}");
    }
}

#[test]
fn promql_gates_experimental_functions() {
    use super::parse_expr_experimental;
    // Off: PromQL rejects it. On: it parses. ParQL accepts it either way.
    let err = parse_expr_experimental("mad_over_time(x[5m])", QueryLanguage::PromQl, false)
        .expect_err("gated")
        .to_string();
    assert!(err.contains("experimental"), "{err}");
    assert!(parse_expr_experimental("mad_over_time(x[5m])", QueryLanguage::PromQl, true).is_ok());
    assert!(parse_expr_experimental("mad_over_time(x[5m])", QueryLanguage::ParQl, false).is_ok());
}

#[test]
fn promql_rejects_unknown_functions_at_parse_time() {
    let err = parse_expr_in("unknown_fn(1)", QueryLanguage::PromQl)
        .expect_err("unknown")
        .to_string();
    assert!(err.contains("unknown function"), "{err}");
    // ParQL keeps deferring unknown names to evaluation.
    assert!(parse_expr("unknown_fn(1)").is_ok());
}

#[test]
fn promql_accepts_valid_promql_with_the_parql_ast() {
    for q in [
        "rate(http_requests_total[5m])",
        "sum by (job) (rate(x[5m]))",
        "quantile_over_time(0.9, x[5m])",
        "double_exponential_smoothing(x[5m], 0.1, 0.3)",
        "x offset 5m",
        "count_values(\"v\", x)",
    ] {
        let strict = parse_expr_in(q, QueryLanguage::PromQl);
        assert!(strict.is_ok(), "{q}: {:?}", strict.err());
        assert!(parse_expr(q).is_ok(), "{q} rejected by parql");
    }
}

/// Deterministic PRNG (SplitMix64) so the property test needs no extra dependency.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn pick<'a>(&mut self, xs: &[&'a str]) -> &'a str {
        xs[(self.next() % xs.len() as u64) as usize]
    }
}

/// Builds a random PromQL expression from a grammar all parqtel and Prometheus accept.
/// Depth-limited, so every case parses in bounded time.
fn gen_promql(rng: &mut Rng, depth: u32) -> String {
    let metrics = ["up", "http_requests_total", "cpu_usage", "node_load1"];
    let labels = ["job=\"api\"", "code=~\"5..\"", "env!=\"dev\""];
    if depth == 0 || rng.next().is_multiple_of(3) {
        let m = rng.pick(&metrics);
        return match rng.next() % 3 {
            0 => m.to_string(),
            1 => format!("{m}{{{}}}", rng.pick(&labels)),
            _ => format!("{m}{{{}}} offset {}m", rng.pick(&labels), rng.next() % 9),
        };
    }
    match rng.next() % 6 {
        0 => {
            let f = rng.pick(&["rate", "increase", "delta", "irate", "idelta"]);
            format!("{f}({}[{}m])", metric_sel(rng), 1 + rng.next() % 9)
        }
        1 => {
            let a = gen_promql(rng, depth - 1);
            let b = gen_promql(rng, depth - 1);
            let op = rng.pick(&["+", "-", "*", "/", "and", "or", "unless"]);
            format!("({a}) {op} ({b})")
        }
        2 => {
            let agg = rng.pick(&["sum", "avg", "min", "max", "count"]);
            let inner = gen_promql(rng, depth - 1);
            match rng.next() % 2 {
                0 => format!("{agg} by (job) ({inner})"),
                _ => format!("{agg} without (instance) ({inner})"),
            }
        }
        3 => format!("abs({})", gen_promql(rng, depth - 1)),
        4 => format!("clamp({}, 0, 10)", gen_promql(rng, depth - 1)),
        _ => format!("quantile_over_time(0.9, {}[5m])", metric_sel(rng)),
    }
}

fn metric_sel(rng: &mut Rng) -> String {
    let metrics = ["http_requests_total", "cpu_usage", "node_load1"];
    let labels = ["job=\"api\"", "code=~\"5..\""];
    format!("{}{{{}}}", rng.pick(&metrics), rng.pick(&labels))
}

#[test]
fn every_generated_promql_query_is_accepted_by_both_modes() {
    // The brief's invariant (S3): parql accepts every PromQL query, with the same AST.
    let mut rng = Rng(0x5eed_1234_abcd_0001);
    let mut checked = 0usize;
    while checked < 10_000 {
        let q = gen_promql(&mut rng, 3);
        let strict = parse_expr_in(&q, QueryLanguage::PromQl);
        let parql = parse_expr_in(&q, QueryLanguage::ParQl);
        assert!(
            strict.is_ok(),
            "promql rejected valid query {q:?}: {:?}",
            strict.err()
        );
        assert!(
            parql.is_ok(),
            "parql rejected valid query {q:?}: {:?}",
            parql.err()
        );
        assert_eq!(
            format!("{:?}", strict.unwrap_or(Expr::Number(0.0))),
            format!("{:?}", parql.unwrap_or(Expr::Number(0.0))),
            "AST differs between modes for {q:?}"
        );
        checked += 1;
    }
}

#[test]
fn promql_rejects_unquoted_dotted_label_names() {
    let err = parse_expr_in(
        r#"http_requests_total{service.name="api"}"#,
        QueryLanguage::PromQl,
    )
    .expect_err("dotted name")
    .to_string();
    assert!(err.contains("ParQL extension"), "{err}");
    assert!(parse_expr_in(
        r#"http_requests_total{"service.name"="api"}"#,
        QueryLanguage::PromQl
    )
    .is_ok());
    // ParQL keeps accepting the unquoted form.
    assert!(parse_expr(r#"http_requests_total{service.name="api"}"#).is_ok());
}

/// Default ParQL verdicts captured from the parser before the language registry landed.
/// Any change to these means legacy ParQL behavior moved.
#[test]
fn parql_default_verdicts_match_pre_registry_baseline() {
    let cases: &[(&str, bool)] = &[
        ("up", true),
        ("http_requests_total{job=\"api\",code=~\"5..\"}", true),
        ("rate(http_requests_total[5m])", true),
        ("sum by (job) (rate(http_requests_total[5m]))", true),
        (
            "sum(rate(http_requests_total[5m])) without (instance)",
            true,
        ),
        ("topk(3, sum by (job) (rate(x[1m])))", true),
        (
            "histogram_quantile(0.9, sum by (le) (rate(http_request_duration_seconds_bucket[5m])))",
            true,
        ),
        ("rate(x[5m] offset 1h)", true),
        ("x offset 5m", true),
        ("rate(x[5m] offset -1h)", true),
        ("x @ 1700000000", true),
        ("x @ start()", true),
        ("rate(x[5m] @ end())", true),
        ("rate(x[5m:1m])", true),
        ("max_over_time(rate(x[5m])[30m:1m])", true),
        ("rate(x[5m])[30m:]", true),
        ("x[5m:1m] offset 10m", true),
        ("a / on(job) group_left b", true),
        ("a and on() b", true),
        ("a or ignoring(le) b", true),
        ("a > bool 2", true),
        ("2 ^ 3 ^ 2", true),
        ("-x", true),
        ("x * (2 + 3)", true),
        ("x * scalar(sum(x))", true),
        ("predict_linear(x[1h], 4*3600)", true),
        ("quantile_over_time(0.9, x[5m])", true),
        (
            "label_replace(up, \"dst\", \"$1\", \"src\", \"(.*)\")",
            true,
        ),
        ("count_values(\"v\", x)", true),
        ("time() - x", true),
        ("{__name__=~\"a|b\"}", false),
        ("{\"service.name\"=\"api\"}", false),
        ("{__name__=\"x\", \"dotted.label\"=\"y\"}", false),
        ("http_requests_total{service.name=\"api\"}", true),
        ("sum(x by (job))", false),
        ("label_del(x, \"instance\")", true),
        ("atan2(y, x)", true),
        ("y atan2 x", true),
        ("rate(x[300])", true),
        ("1e3 + 0x1F", false),
        ("up # trailing comment", true),
        ("holt_winters(x[1h], 0.5, 0.5)", true),
        ("double_exponential_smoothing(x[1h], 0.5, 0.5)", true),
        ("mad_over_time(x[5m])", true),
        ("info(up)", true),
        ("x[5m]", true),
        ("sum(", false),
        ("rate(x)", true),
        ("up{job=}", true),
        ("foo bar", false),
        ("sum by (job) (rate(x[5m]))", true),
        ("sum(x) by (job)", true),
        ("sum(x) without (job, instance)", true),
        ("topk(3, sum by (job) (rate(x[1m])))", true),
        ("quantile(0.9, x)", true),
        ("count_values(\"v\", x)", true),
        (
            "histogram_quantile(0.9, sum by (le) (rate(h_bucket[5m])))",
            true,
        ),
        (
            "label_replace(up, \"dst\", \"$1\", \"src\", \"(.*)\")",
            true,
        ),
        ("label_join(x, \"a\", \"-\", \"b\", \"c\")", true),
        ("label_del(x, \"a\", \"b\")", true),
        ("sort_by_label(x, \"a\", \"b\")", true),
        ("clamp(x, 1, 2)", true),
        ("round(x, 5)", true),
        ("round(x)", true),
        ("predict_linear(x[5m], 60)", true),
        ("holt_winters(x[5m])", true),
        ("double_exponential_smoothing(x[5m], 0.1, 0.3)", true),
        ("rate(x[1h30m])", true),
        ("rate(x[250ms])", true),
        ("x offset 5m", true),
        ("x offset -5m", true),
        ("rate(x[5m] offset 1h)", true),
        ("time() - x", true),
        ("-x", true),
        ("+x", true),
        ("a / on(job) group_left(z) b", true),
        ("a and on() b", true),
        ("a > bool 2", true),
        ("x[5m:1m]", true),
        ("max_over_time(rate(x[5m])[30m:1m])", true),
        ("atan2(y, x)", true),
        ("y atan2 x", true),
        ("absent_over_time(nonexistent{env=\"prod\"}[5m])", true),
        ("vector(1)", true),
        ("scalar(sum(x))", true),
        ("timestamp(x)", true),
        ("abs()", false),
        ("clamp(x)", false),
        ("pi(1)", false),
        ("foo()", true),
        ("foo bar", false),
        ("sum(", false),
    ];
    for (q, accepted) in cases {
        let got = parse_expr(q).is_ok();
        assert_eq!(got, *accepted, "verdict changed for {q:?}");
    }
}

#[test]
fn promql_bare_number_range_matches_unit_range() {
    let bare = parse_expr_in("rate(x[300])", QueryLanguage::PromQl).expect("bare");
    let unit = parse_expr_in("rate(x[5m])", QueryLanguage::PromQl).expect("unit");
    assert_eq!(format!("{bare:?}"), format!("{unit:?}"));
    let sub = parse_expr_in("x[1.5]", QueryLanguage::PromQl).expect("fractional");
    assert!(matches!(
        sub,
        Expr::Range(RangeExpr {
            range_ns: Dur::Resolved {
                ns: 1_500_000_000,
                ..
            },
            ..
        })
    ));
}

#[test]
fn promql_rejects_zero_and_negative_bare_range() {
    for q in ["x[0]", "x[-5]"] {
        assert!(parse_expr_in(q, QueryLanguage::PromQl).is_err(), "{q}");
    }
}

#[test]
fn parql_accepts_bare_number_range_like_promql() {
    let p = parse_expr_in("rate(x[300])", QueryLanguage::PromQl).unwrap();
    let l = parse_expr("rate(x[300])").unwrap();
    assert_eq!(format!("{p:?}"), format!("{l:?}"));
}

#[test]
fn offset_parses_onto_selector_and_range() {
    let Expr::Selector(s) = parse_expr_in("x offset 5m", QueryLanguage::PromQl).unwrap() else {
        panic!("selector expected");
    };
    assert_eq!(
        s.offset_ns.as_ref().map(|d| d.ns().unwrap()),
        Some(300_000_000_000)
    );
    let Expr::Selector(s) = parse_expr_in("x offset -5m", QueryLanguage::PromQl).unwrap() else {
        panic!("selector expected");
    };
    assert_eq!(
        s.offset_ns.as_ref().map(|d| d.ns().unwrap()),
        Some(-300_000_000_000)
    );
    let Expr::Selector(s) = parse_expr_in("x offset 0s", QueryLanguage::PromQl).unwrap() else {
        panic!("selector expected");
    };
    assert_eq!(s.offset_ns.as_ref().map(|d| d.ns().unwrap()), Some(0));
    let Expr::Range(r) = parse_expr_in("x[5m] offset -1h", QueryLanguage::PromQl).unwrap() else {
        panic!("range expected");
    };
    assert_eq!(r.offset_ns.ns().unwrap(), -3_600_000_000_000);
    // ParQL is a superset of PromQL: it accepts negative offsets too.
    assert!(parse_expr("x offset -5m").is_ok());
    // A missing duration is a parse error in both languages.
    for lang in [QueryLanguage::PromQl, QueryLanguage::ParQl] {
        let err = parse_expr_in("x offset", lang).unwrap_err().to_string();
        assert!(err.contains("expected duration after offset"), "{err}");
    }
}

#[test]
fn promql_rejects_range_arg_for_instant_vector_param() {
    for q in [
        "abs(x[5m])",
        "ceil(x[5m])",
        "floor((x[5m]))",
        "round(x[5m], 1)",
    ] {
        let err = parse_expr_in(q, QueryLanguage::PromQl)
            .expect_err(q)
            .to_string();
        assert!(err.contains("expected type instant vector"), "{q}: {err}");
        assert!(parse_expr_in(q, QueryLanguage::ParQl).is_ok(), "{q}");
    }
    // Matrix parameters still take ranges; instant vectors take selectors.
    for q in ["rate(x[5m])", "abs(x)", "abs(rate(x[5m]))"] {
        assert!(parse_expr_in(q, QueryLanguage::PromQl).is_ok(), "{q}");
    }
}

#[test]
fn promql_requires_scalar_aggregation_param() {
    for q in [
        "topk(x, 2)",
        "bottomk(x, 2)",
        "quantile(x, x)",
        "count_values(1, x)",
    ] {
        let err = parse_expr_in(q, QueryLanguage::PromQl)
            .expect_err(q)
            .to_string();
        assert!(err.contains("aggregation"), "{q}: {err}");
        assert!(parse_expr_in(q, QueryLanguage::ParQl).is_ok(), "{q}");
    }
    for q in [
        "topk(2, x)",
        "topk(1 + 1, x)",
        "topk(scalar(y), x)",
        "quantile(0.5, x)",
        "count_values(\"v\", x)",
    ] {
        assert!(parse_expr_in(q, QueryLanguage::PromQl).is_ok(), "{q}");
    }
}

/// S3: every query `promql` accepts, `parql` accepts too and builds the same AST.
#[test]
fn parql_superset_of_promql_same_ast() {
    let corpus = [
        "up",
        "rate(http_requests_total[5m])",
        "sum by (job) (rate(http_requests_total[5m]))",
        "topk(3, node_temperature_celsius)",
        "histogram_quantile(0.9, rate(rpc_bucket[5m]))",
        "node_temperature_celsius offset 5m",
        "node_temperature_celsius @ 1767226800",
        "abs(signed_gauge)",
        "scalar(node_temperature_celsius)",
        "time()",
        "node_temperature_celsius * 0 + pi()",
        "count_values(\"v\", x)",
        "node_temperature_celsius offset -5m",
        "node_temperature_celsius offset (5m)",
        "foo offset -step()",
        "foo offset range()",
    ];
    for q in corpus {
        let p = parse_expr_in(q, QueryLanguage::PromQl);
        let r = parse_expr_in(q, QueryLanguage::ParQl);
        assert!(p.is_ok(), "promql rejects {q}: {:?}", p.err());
        assert!(r.is_ok(), "parql rejects valid PromQL {q}: {:?}", r.err());
        assert_eq!(
            format!("{:?}", p.unwrap()),
            format!("{:?}", r.unwrap()),
            "{q}"
        );
    }
}

/// S3: `promql` rejects the ParQL-only extensions listed in the objective.
#[test]
fn promql_rejects_parql_only_extensions() {
    for q in [
        "sum(x by (l))",
        "holt_winters(x, 0.5, 0.5)",
        "label_del(x, \"a\")",
        "atan2(x, 1)",
    ] {
        assert!(
            parse_expr_in(q, QueryLanguage::PromQl).is_err(),
            "promql accepted ParQL-only {q}"
        );
    }
}

/// Prometheus aggregation keywords are case-insensitive.
#[test]
fn promql_aggregation_keywords_are_case_insensitive() {
    for q in [
        "SUM BY (group) (http_requests{job=\"api-server\"})",
        "SUM(http_requests)",
        "Sum by (job) (up)",
    ] {
        assert!(parse_expr_in(q, QueryLanguage::PromQl).is_ok(), "{q}");
    }
}

/// Experimental range modifiers parse under PromQL and are rejected by ParQL.
#[test]
fn range_modifiers_are_promql_only() {
    for (q, want) in [
        ("increase(metric[1m] anchored)", RangeModifier::Anchored),
        ("increase(metric[1m] smoothed)", RangeModifier::Smoothed),
    ] {
        let e = parse_expr_in(q, QueryLanguage::PromQl).unwrap();
        let Expr::Call(c) = e else {
            panic!("not a call: {q}")
        };
        let Expr::Range(r) = &c.args[0] else {
            panic!("not a range: {q}")
        };
        assert_eq!(r.modifier, Some(want), "{q}");
        assert!(
            parse_expr_in(q, QueryLanguage::ParQl).is_err(),
            "parql accepted {q}"
        );
    }
}

/// Prometheus duration expressions inside `[...]` evaluate to nanoseconds.
#[test]
fn promql_duration_expression_in_range() {
    let min = 60_000_000_000_i64;
    for (q, want) in [
        ("changes(http_requests[26m+4m])", 30 * min),
        ("changes(http_requests[60*30])", 1800 * 1_000_000_000),
        ("changes(http_requests[2m*15])", 30 * min),
        ("changes(http_requests[(2m+1m)*2])", 6 * min),
    ] {
        let e = parse_expr_in(q, QueryLanguage::PromQl).unwrap();
        let Expr::Call(c) = e else {
            panic!("not a call: {q}")
        };
        let Expr::Range(r) = &c.args[0] else {
            panic!("not a range: {q}")
        };
        assert_eq!(r.range_ns.ns().unwrap(), want, "{q}");
    }
}

/// A bare selector takes `anchored` / `smoothed` after its offset, under PromQL only.
#[test]
fn bare_selector_range_modifiers_are_promql_only() {
    for (q, want) in [
        ("metric smoothed", RangeModifier::Smoothed),
        ("metric anchored", RangeModifier::Anchored),
        ("metric offset -100 smoothed", RangeModifier::Smoothed),
    ] {
        let e = parse_expr_in(q, QueryLanguage::PromQl).unwrap();
        let Expr::Selector(s) = e else {
            panic!("not a selector: {q}")
        };
        assert_eq!(s.modifier, Some(want), "{q}");
        assert!(
            parse_expr_in(q, QueryLanguage::ParQl).is_err(),
            "parql accepted {q}"
        );
    }
}

/// Binary `fill` modifiers parse under PromQL into the fill pair; ParQL rejects them.
#[test]
fn binary_fill_modifiers_parse_under_promql_only() {
    let fill_of = |q: &str| {
        let e = parse_expr_in(q, QueryLanguage::PromQl).unwrap();
        let Expr::Binary(b) = e else {
            panic!("not binary: {q}")
        };
        b.fill
    };
    let f = fill_of("a + fill(0) b");
    assert_eq!((f.lhs, f.rhs), (Some(0.0), Some(0.0)));
    let f = fill_of("a + fill_left(5) b");
    assert_eq!((f.lhs, f.rhs), (Some(5.0), None));
    let f = fill_of("a + fill_right(7) b");
    assert_eq!((f.lhs, f.rhs), (None, Some(7.0)));
    let f = fill_of("a + fill_left(5) fill_right(7) b");
    assert_eq!((f.lhs, f.rhs), (Some(5.0), Some(7.0)));
    assert!(
        parse_expr_in("a + fill(0) b", QueryLanguage::ParQl).is_err(),
        "parql accepted fill"
    );
    // Without a following `(`, `fill` is a metric name, not a modifier.
    let e = parse_expr_in("other + fill", QueryLanguage::PromQl).unwrap();
    let Expr::Binary(b) = e else {
        panic!("not binary")
    };
    assert_eq!(b.fill, crate::ast::FillValues::default());
}

/// A nameless selector parses in PromQL when some matcher rejects the empty value; the
/// all-empty forms are rejected, as Prometheus does.
#[test]
fn nameless_selector_requires_a_non_empty_matcher_in_promql() {
    assert!(parse_expr_in(r#"{data=~".+"}"#, QueryLanguage::PromQl).is_ok());
    assert!(parse_expr_in(r#"info(metric, {data=~".+"})"#, QueryLanguage::PromQl).is_ok());
    assert!(parse_expr_in("{}", QueryLanguage::PromQl).is_err());
    assert!(parse_expr_in(r#"{a=~".*"}"#, QueryLanguage::PromQl).is_err());
}

/// `step()` and `range()` in a duration resolve against the query window, case-insensitively.
/// Without a window they are an error; `step()` is 0 for an instant query (start == end).
#[test]
fn query_context_duration_functions_resolve_against_the_window() {
    let win = (50_000_000_000_i64, 60_000_000_000_i64, 10_000_000_000_i64);
    let range_of = |q: &str, w: (i64, i64, i64)| -> i64 {
        match parse_expr_ctx(q, QueryLanguage::PromQl, w).unwrap() {
            Expr::Range(r) => r.range_ns.ns().unwrap(),
            other => panic!("not a range: {other:?}"),
        }
    };
    assert_eq!(range_of("x[step()]", win), 10_000_000_000);
    assert_eq!(range_of("x[STep()+1ms]", win), 10_001_000_000);
    assert_eq!(range_of("x[range()]", win), 10_000_000_000);
    assert_eq!(range_of("x[(step())+1]", win), 11_000_000_000);
    // Instant query: start == end, so step() is 0 and range() is 0.
    assert_eq!(range_of("x[range()+5s]", (7, 7, 0)), 5_000_000_000);
    // Without a window the tree is kept unresolved; `resolve_durations` must run before evaluation.
    match parse_expr_in("x[step()]", QueryLanguage::PromQl).expect("parses") {
        Expr::Range(r) => assert!(matches!(r.range_ns, Dur::Pending(_))),
        other => panic!("not a range: {other:?}"),
    }
}

/// `step()` reports the requested step, even when it is longer than the range (Prometheus has
/// no widening; the executor's span+1 sentinel is an evaluation detail, not the query step).
#[test]
fn step_reports_requested_step_longer_than_range() {
    // Range 10s, requested step 30s.
    let win = (0_i64, 10_000_000_000_i64, 30_000_000_000_i64);
    let v = match parse_expr_ctx("x[step()]", QueryLanguage::PromQl, win).unwrap() {
        Expr::Range(r) => r.range_ns.ns().unwrap(),
        other => panic!("not a range: {other:?}"),
    };
    assert_eq!(v, 30_000_000_000);
}

/// `offset step()` and `offset range()` resolve against the window (the offset gate routes them).
#[test]
fn offset_accepts_query_context_functions() {
    let win = (0_i64, 60_000_000_000_i64, 10_000_000_000_i64);
    let off = match parse_expr_ctx("x offset step()", QueryLanguage::PromQl, win).unwrap() {
        Expr::Selector(s) => s.offset_ns.map(|d| d.ns().unwrap()),
        other => panic!("not a selector: {other:?}"),
    };
    assert_eq!(off, Some(10_000_000_000));
    let off = match parse_expr_ctx("x offset range()", QueryLanguage::PromQl, win).unwrap() {
        Expr::Selector(s) => s.offset_ns.map(|d| d.ns().unwrap()),
        other => panic!("not a selector: {other:?}"),
    };
    assert_eq!(off, Some(60_000_000_000));
}

#[test]
fn promql_rejects_unquoted_dotted_metric_name() {
    let err = parse_expr_in("foo.bar", QueryLanguage::PromQl)
        .expect_err("dotted metric")
        .to_string();
    assert!(err.contains("ParQL extension"), "{err}");
    assert!(parse_expr_in("foo.bar", QueryLanguage::ParQl).is_ok());
    // The braces form takes another path; it must be rejected too.
    let err = parse_expr_in("foo.bar{a=\"b\"}", QueryLanguage::PromQl)
        .expect_err("dotted metric with braces")
        .to_string();
    assert!(err.contains("ParQL extension"), "{err}");
}

#[test]
fn string_escapes_decode_like_prometheus() {
    // "\\d" is the regex \d; "\d" is an unknown escape; "\"" is a quote.
    let sel = |q: &str| match parse_expr_in(q, QueryLanguage::PromQl) {
        Ok(Expr::Selector(s)) => Ok(s),
        Ok(other) => panic!("not a selector: {other:?}"),
        Err(e) => Err(e.to_string()),
    };
    let m = sel(r#"x{a=~"\\d+"}"#).expect("escaped backslash");
    assert_eq!(
        m.matchers.iter().find(|m| m.name == "a").unwrap().value,
        r"\d+"
    );
    assert!(sel(r#"x{a=~"\d+"}"#)
        .unwrap_err()
        .contains("unknown escape"));
    let q = sel(r#"x{a="say \"hi\""}"#).expect("escaped quote");
    assert_eq!(
        q.matchers.iter().find(|m| m.name == "a").unwrap().value,
        r#"say "hi""#
    );
    // \xff decodes to an invalid UTF-8 byte; the token cannot hold it.
    assert!(sel(r#"x{a="\xff"}"#).is_err());
    // A backtick raw string keeps its backslashes verbatim: the usual way to write a regex.
    let r = sel("x{a=~`\\d+`}").expect("raw string");
    assert_eq!(
        r.matchers.iter().find(|m| m.name == "a").unwrap().value,
        r"\d+"
    );
}

#[test]
fn atan2_infix_operator_parses_in_both_modes() {
    for lang in [QueryLanguage::PromQl, QueryLanguage::ParQl] {
        match parse_expr_in("x atan2 y", lang).unwrap() {
            Expr::Binary(b) => assert_eq!(b.op, BinaryOp::Atan2),
            other => panic!("not a binary atan2: {other:?}"),
        }
    }
}

#[test]
fn atan2_function_call_is_still_a_parql_function() {
    assert!(parse_expr_in("atan2(x, 1)", QueryLanguage::ParQl).is_ok());
    assert!(parse_expr_in("atan2(x, 1)", QueryLanguage::PromQl).is_err());
}

#[test]
fn malformed_queries_are_rejected_on_the_legacy_path() {
    // parse_query is the legacy shape parser the server falls back to; it must not accept
    // input that Prometheus rejects. Each of these is an incomplete expression.
    for q in [
        "sum(",
        "node_temperature_celsius offset",
        "node_temperature_celsius @",
    ] {
        assert!(
            crate::matcher::parse_query(q).is_err(),
            "legacy parser accepted malformed {q:?}"
        );
    }
}

/// With experimental functions off, PromQL gates every experimental function, not only the
/// ones whose registry modes exclude PromQL. ParQL is not affected.
#[test]
fn experimental_functions_are_gated_in_promql_when_disabled() {
    use super::parse_expr_experimental;
    for q in [
        "info(x)",
        "double_exponential_smoothing(x[5m], 0.5, 0.2)",
        "ts_of_max_over_time(x[5m])",
    ] {
        let err = parse_expr_experimental(q, QueryLanguage::PromQl, false)
            .expect_err("gated")
            .to_string();
        assert!(err.contains("experimental"), "{q}: {err}");
        assert!(
            parse_expr_experimental(q, QueryLanguage::PromQl, true).is_ok(),
            "{q} when enabled"
        );
        assert!(
            parse_expr_experimental(q, QueryLanguage::ParQl, false).is_ok(),
            "{q} in ParQL"
        );
    }
}

#[test]
fn bare_seconds_and_unit_duration_build_the_same_slot() {
    // A lone literal is a plain duration: `[300]` and `[5m]` must be the same AST.
    let bare = parse_expr_in("x[300]", QueryLanguage::PromQl).expect("bare");
    let unit = parse_expr_in("x[5m]", QueryLanguage::PromQl).expect("unit");
    assert_eq!(format!("{bare:?}"), format!("{unit:?}"));
}

#[test]
fn offset_bare_number_keeps_its_fraction() {
    let e = parse_expr_in("x offset 1.5", QueryLanguage::PromQl).expect("parses");
    match e {
        Expr::Selector(s) => assert_eq!(s.offset_ns.unwrap().ns().unwrap(), 1_500_000_000),
        other => panic!("not a selector: {other:?}"),
    }
}

#[test]
fn window_free_negative_offset_step_is_pending() {
    let e = parse_expr_in("cpu offset -step()", QueryLanguage::PromQl).expect("parses");
    match e {
        Expr::Selector(s) => assert!(matches!(s.offset_ns, Some(Dur::Pending(_)))),
        other => panic!("not a selector: {other:?}"),
    }
}

/// A `#` starts a line comment that the lexer discards like whitespace (pinned lexLineComment).
#[test]
fn line_comment_is_discarded_and_the_expression_parses_across_it() {
    let with_comment = parse_expr_in("x # c\n+ y", QueryLanguage::PromQl).unwrap();
    let plain = parse_expr_in("x + y", QueryLanguage::PromQl).unwrap();
    assert_eq!(format!("{with_comment:?}"), format!("{plain:?}"));
}

/// A `#` inside a quoted matcher value is part of the string, not the start of a comment.
#[test]
fn hash_inside_a_matcher_value_is_kept() {
    let e = parse_expr_in(r##"{a="#"}"##, QueryLanguage::PromQl).unwrap();
    let Expr::Selector(s) = e else {
        panic!("selector expected");
    };
    assert_eq!(s.matchers[0].value, "#");
}

/// PromQL argument types, pinned to Go's `expected type ... in call to function ... got ...`
/// (parse.go:893) for each slot kind: instant vector, range vector, scalar, string.
#[test]
fn promql_argument_types_are_checked_per_slot() {
    let cases = [
        (
            "abs(x[5m])",
            "Validation error: 1:5: parse error: expected type instant vector in call to function \"abs\", got range vector",
        ),
        (
            "rate(x)",
            "Validation error: 1:6: parse error: expected type range vector in call to function \"rate\", got instant vector",
        ),
        (
            "clamp(x, x, 2)",
            "Validation error: 1:10: parse error: expected type scalar in call to function \"clamp\", got instant vector",
        ),
        (
            "round(x, \"s\")",
            "Validation error: 1:10: parse error: expected type scalar in call to function \"round\", got string",
        ),
        (
            "label_replace(x, x, \"b\", \"c\", \"d\")",
            "Validation error: 1:18: parse error: expected type string in call to function \"label_replace\", got instant vector",
        ),
    ];
    for (query, want) in cases {
        let err = parse_expr_in(query, QueryLanguage::PromQl).unwrap_err();
        assert_eq!(err.to_string(), want, "{query}");
    }
}

/// Valid PromQL keeps parsing under the per-slot check: scalar first argument, string arguments,
/// range vector into a matrix slot, and a subquery into a matrix slot.
#[test]
fn promql_valid_argument_types_still_parse() {
    for query in [
        "topk(3, x)",
        "label_replace(x, \"a\", \"b\", \"c\", \"d\")",
        "histogram_quantile(0.9, rate(x[5m]))",
        "sum_over_time(x[5m:1m])",
        "clamp(x, 1, 2)",
    ] {
        parse_expr_in(query, QueryLanguage::PromQl).unwrap_or_else(|e| panic!("{query}: {e}"));
    }
}

/// An offset selector inside a call keeps an instant-vector type in PromQL. `rate` takes a range
/// vector, so `rate(x offset 1m)` is rejected by the per-slot check (parse.go:893).
#[test]
fn promql_offset_selector_inside_a_call_is_an_instant_vector() {
    for query in [
        "abs(x offset 5m)",
        "clamp_min(x offset 1h, 0)",
        "label_replace(up offset 5m, \"a\", \"b\", \"c\", \"d\")",
    ] {
        parse_expr_in(query, QueryLanguage::PromQl).unwrap_or_else(|e| panic!("{query}: {e}"));
    }
    let err = parse_expr_in("rate(x offset 1m)", QueryLanguage::PromQl).unwrap_err();
    assert_eq!(
        err.to_string(),
        "Validation error: 1:6: parse error: expected type range vector in call to function \"rate\", got instant vector"
    );
}

/// `@ t anchored|smoothed` on a selector parses in PromQL (parse.go:1099-1141), and a subquery
/// rejects the modifier. Upstream extended_vectors.test:446 and :449 use the smoothed form.
#[test]
fn promql_at_timestamp_takes_anchored_or_smoothed_on_a_selector_only() {
    for query in [
        "metric @ 100 smoothed",
        "metric @ 100 anchored",
        "metric @ 100 smoothed + 0",
    ] {
        parse_expr_in(query, QueryLanguage::PromQl).unwrap_or_else(|e| panic!("{query}: {e}"));
    }
    let err = parse_expr_in("rate(m[5m:1m] @ 100 smoothed)", QueryLanguage::PromQl).unwrap_err();
    assert_eq!(
        err.to_string(),
        "Validation error: 1:6: parse error: smoothed modifier is not supported for subqueries"
    );
}

/// `info(v, {…})`: the second argument may have no non-empty matcher (parse.go:877), and its
/// metric-name and type errors match Go (parse.go:866-880).
#[test]
fn promql_info_second_argument_bypasses_the_empty_matcher_check() {
    for query in [
        "info(metric_not_matching_target_info, {data=~\".*\"})",
        "info(metric, {non_existent=~\".*\"})",
        "info(metric, {__name__!=\"target_info\"})",
    ] {
        parse_expr_in(query, QueryLanguage::PromQl).unwrap_or_else(|e| panic!("{query}: {e}"));
    }
    let err = parse_expr_in(
        "info(metric, target_info{data=~\".*\"})",
        QueryLanguage::PromQl,
    )
    .unwrap_err();
    assert_eq!(
        err.to_string(),
        "Validation error: 1:14: parse error: expected label selectors only, got vector selector instead"
    );
    let err = parse_expr_in("info(metric, 1)", QueryLanguage::PromQl).unwrap_err();
    assert_eq!(
        err.to_string(),
        "Validation error: 1:1: parse error: expected type instant vector in call to function \"info\", got scalar"
    );
    // A nameless selector elsewhere still needs a non-empty matcher.
    assert!(parse_expr_in("rate({data=~\".*\"}[5m])", QueryLanguage::PromQl).is_err());
}

/// The info() bypass covers its whole second argument. The shape check runs first, as in Go's
/// checkAST (parse.go:867-880), so any non-bare second argument reports `expected label selectors
/// only`. A nameless selector outside info() keeps the empty-matcher check.
#[test]
fn promql_info_second_argument_shape_error_comes_first() {
    for query in [
        "info(x, ({a=~\".*\"}))",
        "info(x, abs({a=~\".*\"}))",
        "info(x, {a=~\".*\"} + {b=~\".*\"})",
    ] {
        let err = parse_expr_in(query, QueryLanguage::PromQl).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Validation error: 1:9: parse error: expected label selectors only",
            "{query}"
        );
    }
    assert!(parse_expr_in("rate({a=~\".*\"}[5m])", QueryLanguage::PromQl).is_err());
}

/// PromQL syntax errors carry Go's `line:col: parse error:` position at the failing token, and
/// ParQL errors keep their unpositioned text.
#[test]
fn promql_syntax_error_carries_go_position_and_parql_does_not() {
    let err = parse_expr_in("sum(", QueryLanguage::PromQl).unwrap_err();
    assert_eq!(
        err.to_string(),
        "Validation error: 1:5: parse error: incomplete expression: unexpected end of input in expression"
    );
    let err = parse_expr_in("x\n  +\n", QueryLanguage::PromQl).unwrap_err();
    assert!(
        err.to_string()
            .starts_with("Validation error: 3:1: parse error: "),
        "{err}"
    );
    let err = parse_expr_in("sum(", QueryLanguage::ParQl).unwrap_err();
    assert_eq!(
        err.to_string(),
        "Validation error: incomplete expression: unexpected end of input in expression"
    );
}

#[test]
fn nan_and_inf_literals_parse_as_numbers() {
    // Upstream lexes NaN, Inf and their signed forms as number literals (generated_parser.y), so
    // `10 atan2 NaN` is scalar-typed. Here NaN must be a Number, not a metric selector.
    for q in ["NaN", "Inf", "-Inf", "+Inf"] {
        let e = parse_expr(q).unwrap();
        assert!(
            crate::parser::is_scalar(&e),
            "{q} is not a scalar literal: {e:?}"
        );
    }
}

#[test]
fn nan_and_inf_label_names_keep_their_spelling() {
    // `nan` and `inf` are number literals in expressions, but a label name inside braces is a name:
    // the matcher must keep the source spelling, not NaN or inf from f64 formatting.
    for name in ["nan", "Inf", "NAN"] {
        let q = format!("foo{{{name}=\"x\"}}");
        let e = parse_expr(&q).unwrap();
        let crate::ast::Expr::Selector(s) = e else {
            panic!("{q} is not a selector")
        };
        assert_eq!(s.matchers.len(), 1, "{q}");
        assert_eq!(s.matchers[0].name, name, "{q} lost the label spelling");
    }
}

#[test]
fn plain_number_inside_braces_is_not_a_label_name() {
    // A numeric token is not a label name: `{1="x"}` must still fail to parse, as before.
    assert!(parse_expr("foo{1=\"x\"}").is_err());
}

#[test]
fn nan_and_inf_brace_label_names_match_source_spelling() {
    // foo{nan="x"} and foo{Inf="x"} must keep the matcher name as written.
    for (q, want) in [("foo{nan=\"x\"}", "nan"), ("foo{Inf=\"x\"}", "Inf")] {
        let crate::ast::Expr::Selector(s) = parse_expr(q).unwrap() else {
            panic!("{q}")
        };
        assert_eq!(s.matchers[0].name, want, "{q}");
    }
}

/// at_modifier.test:70: `@ 1.2344` is 1,234,400,000 ns in ParQL (nanosecond precision) but rounds to whole
/// milliseconds in PromQL (Go timestamp.FromFloatSeconds), 1,234,000,000 ns. Each language is parsed
/// explicitly, so either branch being wrong fails its assertion.
#[test]
fn at_rounds_to_milliseconds_only_in_promql() {
    use crate::ast::{AtTime, Expr};
    let pick = |lang| {
        let e = crate::parser::parse_expr_in("metric_ms @ 1.2344", lang).unwrap();
        let Expr::Selector(s) = e else {
            panic!("not a selector")
        };
        s.at_ns
    };
    assert_eq!(
        pick(QueryLanguage::PromQl),
        Some(AtTime::Fixed(1_234_000_000))
    );
    assert_eq!(
        pick(QueryLanguage::ParQl),
        Some(AtTime::Fixed(1_234_400_000))
    );
}

/// Duration literals resolve exactly. A unit literal is integer milliseconds (model.ParseDuration), and a
/// bare number in seconds rounds to the nearest nanosecond (generated_parser.y math.Round(n * time.Second)).
#[test]
fn duration_literals_resolve_exactly() {
    let range_ns = |q: &str| -> i64 {
        match crate::parser::parse_expr_in(q, crate::lang::QueryLanguage::PromQl).unwrap() {
            crate::ast::Expr::Range(r) => r.range_ns.ns().unwrap(),
            other => panic!("expected a range, got {other:?}"),
        }
    };
    assert_eq!(range_ns("x[1001ms]"), 1_001_000_000);
    assert_eq!(range_ns("x[2002ms]"), 2_002_000_000);
    assert_eq!(range_ns("x[1.0009]"), 1_000_900_000);
}

/// A duration expression converts like durations.go:107 (truncated to whole milliseconds), while a
/// bare literal rounds to the nearest nanosecond (generated_parser.y).
#[test]
fn duration_expression_truncates_but_literal_rounds() {
    let range_ns = |q: &str| -> i64 {
        match crate::parser::parse_expr_in(q, crate::lang::QueryLanguage::PromQl).unwrap() {
            crate::ast::Expr::Range(r) => r.range_ns.ns().unwrap(),
            other => panic!("expected a range, got {other:?}"),
        }
    };
    assert_eq!(range_ns("x[1.0009]"), 1_000_900_000);
    assert_eq!(range_ns("x[(1.0009 + 0)]"), 1_000_000_000);
}

#[test]
fn limitk_and_limit_ratio_need_experimental_functions_in_promql_mode() {
    for q in [
        "limitk(1, x)",
        "limit_ratio(0.5, x)",
        "limitk by (a) (1, x)",
    ] {
        let err = parse_expr_experimental(q, QueryLanguage::PromQl, false)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("is experimental and must be enabled"),
            "{q}: {err}"
        );
        assert!(
            parse_expr_experimental(q, QueryLanguage::PromQl, true).is_ok(),
            "{q}"
        );
        assert!(parse_expr_in(q, QueryLanguage::ParQl).is_ok(), "{q}");
    }
}
