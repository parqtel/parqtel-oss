//! Canonical single-line PromQL text for an [`Expr`], following Prometheus's `String()` methods
//! (promql/parser/printer.go). Printing then re-parsing gives the same text, which the tests check.

use crate::ast::{
    AggregationExpr, AggregationOp, AtTime, BinaryOp, CallExpr, Dur, Expr, FillValues, Grouping,
    MatchCardinality, RangeExpr, RangeModifier, SelectorExpr, VectorMatch,
};

impl Expr {
    /// The canonical one-line PromQL for this expression.
    pub fn to_promql(&self) -> String {
        match self {
            Expr::Number(n) => format_number(*n),
            Expr::Str(s) => quote(s),
            Expr::Selector(sel) => {
                let modifier = modifier_text(sel.modifier.as_ref());
                let at = at_text(sel.at_ns.as_ref());
                let offset = offset_text(sel.offset_ns.as_ref());
                format!("{}{modifier}{at}{offset}", selector_text(sel))
            }
            Expr::Paren(e) => format!("({})", e.to_promql()),
            Expr::Unary(op, e) => {
                let sign = match op {
                    crate::ast::UnaryOp::Neg => "-",
                    crate::ast::UnaryOp::Pos => "+",
                };
                format!("{sign}{}", e.to_promql())
            }
            Expr::Call(c) => call_text(c),
            Expr::Binary(b) => {
                let op = binary_op_text(b.op);
                let bool_mod = if b.return_bool { " bool" } else { "" };
                let matching = matching_text(b.matching.as_ref(), &b.fill);
                format!(
                    "{} {op}{bool_mod}{matching} {}",
                    b.lhs.to_promql(),
                    b.rhs.to_promql()
                )
            }
            Expr::Range(r) => range_text(r),
            Expr::Aggregation(a) => aggregation_text(a),
        }
    }
}

/// `expr[duration]` or subquery `expr[duration:step]`, with the modifiers the pinned printer
/// writes after the bracket: `anchored`/`smoothed`, then `@`, then `offset`.
/// The `[range:step] @ t offset d` suffix of a subquery, as Prometheus `getSubqueryTimeSuffix`
/// writes it. A subquery's inner expression is not part of the suffix.
pub(crate) fn subquery_suffix(r: &RangeExpr) -> String {
    let range = dur_text(&r.range_ns);
    let at = at_text(r.at_ns.as_ref());
    let offset = offset_text(Some(&r.offset_ns));
    let step = subquery_step_text(r);
    format!("[{range}:{step}]{at}{offset}")
}

/// The text after a subquery's colon: empty when the step was omitted (`[5m:]`), the step otherwise.
fn subquery_step_text(r: &RangeExpr) -> String {
    if r.subquery_omitted {
        return String::new();
    }
    r.step_ns.as_ref().map(dur_text).unwrap_or_default()
}

fn range_text(r: &RangeExpr) -> String {
    let range = dur_text(&r.range_ns);
    let at = at_text(r.at_ns.as_ref());
    let offset = offset_text(Some(&r.offset_ns));
    match &r.step_ns {
        // Subquery: the step sits inside the bracket and the modifiers follow it.
        Some(_) => format!(
            "{}[{range}:{}]{at}{offset}",
            r.expr.to_promql(),
            subquery_step_text(r)
        ),
        None => {
            let modifier = modifier_text(r.modifier.as_ref());
            format!("{}[{range}]{modifier}{at}{offset}", r.expr.to_promql())
        }
    }
}

/// A duration slot as PromQL text. A slot that kept its source tree prints the tree; otherwise
/// the resolved nanoseconds print through `model.Duration`. A `Pending` slot prints its tree,
/// so the printer never needs the query window.
fn dur_text(d: &Dur) -> String {
    match d {
        Dur::Resolved {
            src: Some(tree), ..
        }
        | Dur::Pending(tree) => dur_expr_text(tree),
        Dur::Resolved { ns, src: None } => duration_text(*ns),
    }
}

/// A duration expression as PromQL text. Duration literals print through `duration_text`
/// (`90m` is `1h30m`), bare numbers through `format_number`, and the operators keep their
/// source spacing and parentheses.
fn dur_expr_text(e: &crate::ast::DurExpr) -> String {
    use crate::ast::{DurBinary, DurExpr, DurUnary};
    match e {
        DurExpr::Num {
            secs,
            is_duration: true,
        } => duration_text((secs * 1e9).round() as i64),
        DurExpr::Num {
            secs,
            is_duration: false,
        } => format_number(*secs),
        DurExpr::Step => "step()".into(),
        DurExpr::Range => "range()".into(),
        DurExpr::MinOf(a, b) => format!("min_of({}, {})", dur_expr_text(a), dur_expr_text(b)),
        DurExpr::MaxOf(a, b) => format!("max_of({}, {})", dur_expr_text(a), dur_expr_text(b)),
        DurExpr::Unary(DurUnary::Pos, x) => dur_expr_text(x),
        DurExpr::Unary(DurUnary::Neg, x) => format!("-{}", dur_expr_text(x)),
        DurExpr::Binary(op, a, b) => {
            let sym = match op {
                DurBinary::Add => "+",
                DurBinary::Sub => "-",
                DurBinary::Mul => "*",
                DurBinary::Div => "/",
                DurBinary::Mod => "%",
                DurBinary::Pow => "^",
            };
            format!("{} {sym} {}", dur_expr_text(a), dur_expr_text(b))
        }
        DurExpr::Paren(x) => format!("({})", dur_expr_text(x)),
    }
}

/// ` anchored` or ` smoothed` (pinned: an experimental range modifier follows the bracket).
fn modifier_text(m: Option<&RangeModifier>) -> &'static str {
    match m {
        Some(RangeModifier::Anchored) => " anchored",
        Some(RangeModifier::Smoothed) => " smoothed",
        None => "",
    }
}

/// ` @ <seconds>`, ` @ start()` or ` @ end()`; a fixed time prints with 3 decimals (pinned).
fn at_text(at: Option<&AtTime>) -> String {
    match at {
        None => String::new(),
        Some(AtTime::Fixed(ns)) => format!(" @ {:.3}", *ns as f64 / 1e9),
        Some(AtTime::Start) => " @ start()".into(),
        Some(AtTime::End) => " @ end()".into(),
    }
}

/// ` offset <d>` through `dur_text`, so a source tree or a pending offset prints as written;
/// a resolved zero offset prints nothing (pinned).
fn offset_text(offset: Option<&Dur>) -> String {
    match offset {
        Some(Dur::Resolved { ns: 0, .. }) | None => String::new(),
        Some(d) => format!(" offset {}", dur_text(d)),
    }
}

/// Binary matching text, gated as pinned getMatchingStr: `on`/`ignoring` prints only when labels
/// are present, `on` is set, or the cardinality is a group; then `group_left`/`group_right`; then fill.
pub(crate) fn matching_text(
    matching: Option<&(VectorMatch, MatchCardinality)>,
    fill: &FillValues,
) -> String {
    let mut out = String::new();
    if let Some((vm, card)) = matching {
        let grouped = !matches!(card, MatchCardinality::OneToOne);
        let (tag, labels): (&str, &[String]) = match vm {
            VectorMatch::All => ("ignoring", &[]),
            VectorMatch::On(l) => ("on", l),
            VectorMatch::Ignoring(l) => ("ignoring", l),
        };
        let is_on = matches!(vm, VectorMatch::On(_));
        if !labels.is_empty() || is_on || grouped {
            out.push_str(&format!(" {tag} ({})", label_list_text(labels)));
        }
        match card {
            MatchCardinality::OneToOne => {}
            MatchCardinality::ManyToOne(l) => {
                out.push_str(&format!(" group_left ({})", label_list_text(l)))
            }
            MatchCardinality::OneToMany(l) => {
                out.push_str(&format!(" group_right ({})", label_list_text(l)))
            }
        }
    }
    match (fill.lhs, fill.rhs) {
        (Some(l), Some(r)) if l == r => out.push_str(&format!(" fill ({})", go_g(l))),
        (l, r) => {
            if let Some(l) = l {
                out.push_str(&format!(" fill_left ({})", go_g(l)));
            }
            if let Some(r) = r {
                out.push_str(&format!(" fill_right ({})", go_g(r)));
            }
        }
    }
    out
}

/// Prometheus `model.Duration.String` (prometheus/common model/time.go): compound units from
/// `y` down to `ms`, with years and weeks only when the remainder is exact. `90m` is `1h30m`.
fn duration_text(ns: i64) -> String {
    let (sign, mut ms) = if ns < 0 {
        ("-", -(ns / 1_000_000))
    } else {
        ("", ns / 1_000_000)
    };
    if ms == 0 {
        return "0s".into();
    }
    let mut out = String::from(sign);
    let take = |unit: &str, mult: i64, exact: bool, ms: &mut i64, out: &mut String| {
        if exact && *ms % mult != 0 {
            return;
        }
        let v = *ms / mult;
        if v > 0 {
            out.push_str(&format!("{v}{unit}"));
            *ms -= v * mult;
        }
    };
    const DAY: i64 = 1000 * 60 * 60 * 24;
    take("y", DAY * 365, true, &mut ms, &mut out);
    take("w", DAY * 7, true, &mut ms, &mut out);
    take("d", DAY, false, &mut ms, &mut out);
    take("h", 1000 * 60 * 60, false, &mut ms, &mut out);
    take("m", 1000 * 60, false, &mut ms, &mut out);
    take("s", 1000, false, &mut ms, &mut out);
    take("ms", 1, false, &mut ms, &mut out);
    out
}

/// `op [by|without (labels)] (param, expr)` (Prometheus AggregateExpr.String).
fn aggregation_text(a: &AggregationExpr) -> String {
    let op = match a.op {
        AggregationOp::Sum => "sum",
        AggregationOp::Avg => "avg",
        AggregationOp::Min => "min",
        AggregationOp::Max => "max",
        AggregationOp::Count => "count",
        AggregationOp::Stddev => "stddev",
        AggregationOp::Stdvar => "stdvar",
        AggregationOp::CountValues => "count_values",
        AggregationOp::TopK => "topk",
        AggregationOp::BottomK => "bottomk",
        AggregationOp::Quantile => "quantile",
        AggregationOp::Group => "group",
        AggregationOp::LimitK => "limitk",
        AggregationOp::LimitRatio => "limit_ratio",
    };
    let grouping = match &a.grouping {
        Grouping::None => String::new(),
        // Pinned writeAggOpStr prints the clause only when there are labels, so `by()` is bare.
        Grouping::By(labels) if labels.is_empty() => String::new(),
        Grouping::By(labels) => format!(" by ({}) ", label_list_text(labels)),
        Grouping::Without(labels) => format!(" without ({}) ", label_list_text(labels)),
    };
    let mut args = Vec::new();
    if let Some(p) = &a.param {
        args.push(p.to_promql());
    }
    args.push(a.expr.to_promql());
    format!("{op}{grouping}({})", args.join(", "))
}

/// Go `%v` for a float64 (`strconv.FormatFloat(v, 'g', -1, 64)`). With shortest digits Go uses
/// an exponent threshold of 6 unless the digit count is larger, so `1000000` prints as `1e+06`.
fn go_g(n: f64) -> String {
    if n.is_nan() {
        return "NaN".into();
    }
    if n.is_infinite() {
        return if n > 0.0 {
            "+Inf".into()
        } else {
            "-Inf".into()
        };
    }
    if n == 0.0 {
        return "0".into();
    }
    // `{:e}` gives the shortest round-trip digits and the decimal exponent.
    let sci = format!("{n:e}");
    let (mant, exp_str) = sci.split_once('e').unwrap_or((&sci, "0"));
    let exp: i32 = exp_str.parse().unwrap_or(0);
    let digits = mant.chars().filter(char::is_ascii_digit).count() as i32;
    let eprec = digits.max(6);
    if exp < -4 || exp >= eprec {
        format!("{mant}e{}{:02}", if exp < 0 { '-' } else { '+' }, exp.abs())
    } else {
        format!("{n}")
    }
}

/// Go `strconv.FormatFloat(v, 'f', -1, 64)` for the values a literal holds.
fn format_number(n: f64) -> String {
    if n.fract() == 0.0 && n.abs() < 1e15 {
        format!("{}", n as i64)
    } else {
        format!("{n}")
    }
}

/// Go `strconv.Quote` for the common case: double quotes around an escaped string.
fn quote(s: &str) -> String {
    let mut out = String::from("\"");
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

pub(crate) fn binary_op_text(op: BinaryOp) -> &'static str {
    match op {
        BinaryOp::Add => "+",
        BinaryOp::Sub => "-",
        BinaryOp::Mul => "*",
        BinaryOp::Div => "/",
        BinaryOp::Mod => "%",
        BinaryOp::Pow => "^",
        BinaryOp::Eq => "==",
        BinaryOp::Ne => "!=",
        BinaryOp::Gt => ">",
        BinaryOp::Lt => "<",
        BinaryOp::Ge => ">=",
        BinaryOp::Le => "<=",
        BinaryOp::And => "and",
        BinaryOp::Or => "or",
        BinaryOp::Unless => "unless",
        BinaryOp::Atan2 => "atan2",
        BinaryOp::TrimUpper => "</",
        BinaryOp::TrimLower => ">/",
    }
}

/// A comma-separated label list, each name quoted only when required.
fn label_list_text(labels: &[String]) -> String {
    labels
        .iter()
        .map(|l| label_name_text(l))
        .collect::<Vec<_>>()
        .join(", ")
}

/// A label name prints bare when it is a valid identifier, and quoted otherwise (pinned
/// labelNameRequiresQuoting: a name that is not `[a-zA-Z_][a-zA-Z0-9_]*` needs quotes).
fn label_name_text(name: &str) -> String {
    let mut chars = name.chars();
    let valid = matches!(chars.next(), Some(c) if c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_');
    if valid {
        name.to_string()
    } else {
        quote(name)
    }
}

fn selector_text(sel: &SelectorExpr) -> String {
    let mut parts: Vec<String> = Vec::new();
    for m in &sel.matchers {
        // Prometheus omits the __name__ equality matcher when it is the metric name.
        let is_redundant_name = m.name == "__name__"
            && m.op == crate::matcher::MatchOp::Equal
            && sel.metric_name.as_deref() == Some(m.value.as_str());
        if is_redundant_name {
            continue;
        }
        let op = match m.op {
            crate::matcher::MatchOp::Equal => "=",
            crate::matcher::MatchOp::NotEqual => "!=",
            crate::matcher::MatchOp::RegexMatch => "=~",
            crate::matcher::MatchOp::RegexNotMatch => "!~",
        };
        parts.push(format!(
            "{}{op}{}",
            label_name_text(&m.name),
            quote(&m.value)
        ));
    }
    let name = sel.metric_name.clone().unwrap_or_default();
    if parts.is_empty() {
        name
    } else {
        // Pinned printer.go sorts the rendered matchers (sort.Strings), then joins with "," and no space.
        parts.sort();
        format!("{name}{{{}}}", parts.join(","))
    }
}

fn call_text(c: &CallExpr) -> String {
    let args: Vec<String> = c.args.iter().map(|a| a.to_promql()).collect();
    format!("{}({})", c.name, args.join(", "))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use crate::lang::QueryLanguage;
    use crate::parser::parse_expr_in;

    fn canon(q: &str) -> String {
        parse_expr_in(q, QueryLanguage::PromQl).unwrap().to_promql()
    }

    /// Canonical text re-parses to the same canonical text (the round-trip check).
    fn round_trips(q: &str) {
        let once = canon(q);
        let twice = canon(&once);
        assert_eq!(once, twice, "{q} -> {once} -> {twice}");
    }

    #[test]
    fn selectors_and_matchers_print_canonically() {
        assert_eq!(
            canon(r#"http_requests{job="api"}"#),
            r#"http_requests{job="api"}"#
        );
        assert_eq!(canon(r#"up{job="a",env!="b"}"#), r#"up{env!="b",job="a"}"#);
        round_trips(r#"up{__name__=~"cpu|mem"}"#);
    }

    #[test]
    fn binary_operators_print_with_spaces() {
        assert_eq!(canon("a+b"), "a + b");
        assert_eq!(canon("a > bool 2"), "a > bool 2");
        round_trips("a*(b+c)");
    }

    #[test]
    fn aggregations_and_ranges_round_trip() {
        assert_eq!(
            canon("sum by (job) (rate(x[5m]))"),
            "sum by (job) (rate(x[5m]))"
        );
        assert_eq!(canon("topk(3, x)"), "topk(3, x)");
        round_trips("sum without (instance) (rate(x[1h]))");
        round_trips("quantile(0.9, x)");
    }

    #[test]
    fn offset_and_at_modifiers_round_trip() {
        assert_eq!(canon("x offset 5m"), "x offset 5m");
        assert_eq!(canon("x offset -5m"), "x offset -5m");
        assert_eq!(canon("x @ 100"), "x @ 100.000");
        assert_eq!(canon("x @ start()"), "x @ start()");
        assert_eq!(canon("rate(x[5m] offset 1h)"), "rate(x[5m] offset 1h)");
        round_trips("sum(x offset 5m @ end())");
    }

    #[test]
    fn subquery_prints_step_inside_bracket() {
        assert_eq!(canon("max_over_time(x[1h:1m])"), "max_over_time(x[1h:1m])");
        round_trips("avg_over_time(rate(x[5m])[30m:1m] offset 10m)");
        // `[5m:]` keeps its colon: the default step is a subquery, not a plain range.
        assert_eq!(canon("x[5m:]"), "x[5m:]");
        assert_eq!(
            canon("x[5m:] @ start() offset 1m"),
            "x[5m:] @ start() offset 1m"
        );
    }

    #[test]
    fn experimental_modifiers_round_trip() {
        round_trips("x anchored");
        round_trips("rate(x[5m] smoothed)");
    }

    #[test]
    fn binary_matching_and_fill_round_trip() {
        assert_eq!(canon("a / on(job) b"), "a / on (job) b");
        assert_eq!(canon("a / ignoring(job) b"), "a / ignoring (job) b");
        round_trips("a * on(job) group_left(instance) b");
        round_trips("a - fill(0) b");
        round_trips("a / fill_left(1) fill_right(2) b");
    }

    #[test]
    fn durations_use_compound_prometheus_units() {
        assert_eq!(canon("x[90m]"), "x[1h30m]");
        assert_eq!(canon("x[36h]"), "x[1d12h]");
        assert_eq!(canon("x[7d]"), "x[1w]");
        assert_eq!(canon("x[365d]"), "x[1y]");
        assert_eq!(canon("x[1500ms]"), "x[1s500ms]");
        assert_eq!(canon("x[5m]"), "x[5m]");
    }

    #[test]
    fn binary_matching_gate_matches_pinned_get_matching_str() {
        // No labels and no group: nothing printed.
        assert_eq!(canon("a + ignoring() b"), "a + b");
        // Empty `on()` prints, because `on` is set.
        assert_eq!(canon("a + on() b"), "a + on () b");
        // A group with no labels still prints the matching clause.
        assert_eq!(
            canon("a * ignoring() group_left b"),
            "a * ignoring () group_left () b"
        );
        assert!(parse_expr_in("a * group_left b", QueryLanguage::PromQl).is_err());
    }

    #[test]
    fn fill_values_format_like_go_percent_v() {
        assert_eq!(canon("a + fill(1000000) b"), "a + fill (1e+06) b");
        assert_eq!(canon("a + fill(2) b"), "a + fill (2) b");
        assert_eq!(canon("a + fill(0.5) b"), "a + fill (0.5) b");
    }

    #[test]
    fn leading_sign_on_a_literal_folds_into_the_number() {
        assert_eq!(canon("+1"), "1");
        assert_eq!(canon("-1"), "-1");
        assert_eq!(canon("-time()"), "-time()");
    }

    #[test]
    fn colon_is_rejected_in_label_names_but_allowed_in_metric_names() {
        assert!(parse_expr_in("sum by (a:b) (x)", QueryLanguage::PromQl).is_err());
        assert!(parse_expr_in("x + on(a:b) y", QueryLanguage::PromQl).is_err());
        assert!(parse_expr_in("job:requests:rate5m", QueryLanguage::PromQl).is_ok());
    }

    #[test]
    fn colon_is_a_name_character_but_still_separates_a_subquery_range() {
        assert_eq!(canon("job:requests:rate5m"), "job:requests:rate5m");
        assert_eq!(canon("max_over_time(x[1h:1m])"), "max_over_time(x[1h:1m])");
        round_trips("sum(job:requests:rate5m[30m:5m])");
    }

    #[test]
    fn unary_sign_over_power_round_trips_with_the_operand_grouped() {
        // `-2 ^ 2` is `-(2 ^ 2)`; the printed form must re-parse to the same tree.
        assert_eq!(canon("-2 ^ 2"), "-2 ^ 2");
        round_trips("-x ^ 2");
    }

    #[test]
    fn unary_minus_prints_as_written_and_is_distinct_from_zero_minus() {
        assert_eq!(canon("-x"), "-x");
        assert_eq!(canon("+x"), "+x");
        assert_eq!(canon("0 - x"), "0 - x");
        round_trips("-rate(x[5m])");
    }

    #[test]
    fn calls_and_numbers_round_trip() {
        assert_eq!(canon("rate(http_requests[5m])"), "rate(http_requests[5m])");
        round_trips("histogram_quantile(0.9, rate(x_bucket[5m]))");
    }

    #[test]
    fn bare_seconds_prints_as_the_unit_duration() {
        assert_eq!(canon("x[300]"), "x[5m]");
    }
}
