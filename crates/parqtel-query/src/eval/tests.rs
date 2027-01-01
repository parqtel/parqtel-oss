//! Tests for the `eval` module.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::aggregation::{grouping_fingerprint, normalize_grouping};
use super::*;

fn mk_data() -> SeriesData {
    let mut data = SeriesData::new();
    let mk_labels = |svc: &str| {
        LabelSet::try_from_iter(vec![("service".to_string(), svc.to_string())]).unwrap()
    };
    // counter rising 1/sec at 10s intervals for 100s
    let points: Vec<(i64, f64)> = (0..10).map(|i| (i * 10_000_000_000, i as f64)).collect();
    data.insert(
        "requests".into(),
        vec![
            (crate::ast::shared_labels(mk_labels("a")), points.clone()),
            (crate::ast::shared_labels(mk_labels("b")), points.clone()),
        ],
    );
    data
}

fn eval_query(q: &str, ts: i64) -> InstantVector {
    let expr = crate::parser::parse_expr(q).unwrap();
    let data = mk_data();
    let ev = Evaluator::new(&data);
    let ctx = EvalContext {
        ts_ns: ts,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    ev.eval(&expr, ctx).unwrap()
}

// ─────────────────────────────────────────────────────────────────────
// Per-function coverage: every PromQL function the engine implements,
// exercised end-to-end through parse → eval.
// ─────────────────────────────────────────────────────────────────────

fn scalar(q: &str, ts: i64) -> f64 {
    let v = eval_query(q, ts);
    v.series[0].1
}

#[test]
fn fn_math_unary_family() {
    // abs/ceil/floor/sqrt/exp/ln/log2/log10/sgn on a known value.
    // system series isn't in mk_data; use requests at t=90s → value 9.
    let t = 95_000_000_000;
    assert_eq!(scalar("abs(requests)", t), 9.0);
    assert_eq!(scalar("ceil(requests)", t), 9.0);
    assert_eq!(scalar("floor(requests)", t), 9.0);
    assert_eq!(scalar("sqrt(requests)", t), 3.0);
    assert_eq!(scalar("sgn(requests)", t), 1.0);
    assert!((scalar("exp(requests)", t) - 9.0f64.exp()).abs() < 1e-9);
    assert!((scalar("ln(requests)", t) - 9.0f64.ln()).abs() < 1e-9);
    assert!((scalar("log2(requests)", t) - 9.0f64.log2()).abs() < 1e-9);
    assert!((scalar("log10(requests)", t) - 9.0f64.log10()).abs() < 1e-9);
}

#[test]
fn fn_trig_family() {
    let t = 95_000_000_000;
    // sin/cos/tan at value 9 rad; compare against Rust std.
    assert!((scalar("sin(requests)", t) - 9.0f64.sin()).abs() < 1e-9);
    assert!((scalar("cos(requests)", t) - 9.0f64.cos()).abs() < 1e-9);
    assert!((scalar("tan(requests)", t) - 9.0f64.tan()).abs() < 1e-9);
    // asin(9)/acos(9) are NaN; Prometheus keeps the sample as NaN.
    let v = eval_query("asin(requests)", t);
    assert_eq!(v.series.len(), 2, "asin(9)=NaN keeps series");
    assert!(v.series.iter().all(|(_, x)| x.is_nan()));
    assert_eq!(
        v.series
            .iter()
            .map(|(l, _)| l.get("service"))
            .collect::<Vec<_>>(),
        [Some("a"), Some("b")]
    );
    let v = eval_query("acos(requests)", t);
    assert_eq!(v.series.len(), 2, "acos(9)=NaN keeps series");
    assert!(v.series.iter().all(|(_, x)| x.is_nan()));
    assert_eq!(
        v.series
            .iter()
            .map(|(l, _)| l.get("service"))
            .collect::<Vec<_>>(),
        [Some("a"), Some("b")]
    );
    assert!((scalar("atan(requests)", t) - 9.0f64.atan()).abs() < 1e-9);
    assert!((scalar("sinh(requests)", t) - 9.0f64.sinh()).abs() < 1e-9);
    assert!((scalar("cosh(requests)", t) - 9.0f64.cosh()).abs() < 1e-9);
    assert!((scalar("tanh(requests)", t) - 9.0f64.tanh()).abs() < 1e-9);
    assert!((scalar("asinh(requests)", t) - 9.0f64.asinh()).abs() < 1e-9);
    assert!((scalar("acosh(requests)", t) - 9.0f64.acosh()).abs() < 1e-9);
    // atanh(9) is NaN (|x|>1) and the series stays.
    let v = eval_query("atanh(requests)", t);
    assert_eq!(v.series.len(), 2, "atanh(9)=NaN keeps series");
    assert!(v.series.iter().all(|(_, x)| x.is_nan()));
    assert_eq!(
        v.series
            .iter()
            .map(|(l, _)| l.get("service"))
            .collect::<Vec<_>>(),
        [Some("a"), Some("b")]
    );
    // deg/rad round-trip: 9 rad → deg → rad == 9.
    assert!((scalar("rad(deg(requests))", t) - 9.0).abs() < 1e-9);
}

#[test]
fn fn_pi() {
    let v = eval_query("pi()", 0);
    assert_eq!(v.series.len(), 1);
    assert!((v.series[0].1 - std::f64::consts::PI).abs() < 1e-12);
}

#[test]
fn at_modifier_ignores_step_time() {
    // Evaluated at t=95s, `@ 30` still reads the sample at 30s (value 3).
    let v = eval_query("requests @ 30", 95_000_000_000);
    assert_eq!(v.series.len(), 2);
    assert!(v.series.iter().all(|(_, x)| *x == 3.0));
    // offset applies relative to the pinned time: 30s - 10s -> value 2.
    assert_eq!(scalar("requests @ 30 offset 10s", 95_000_000_000), 2.0);
    // Range function window is pinned too: increase over [20s,30s] at @ 30.
    assert!(scalar("sum(increase(requests[20s] @ 30))", 0) > 0.0);
    // Before any data: empty, not an error.
    assert!(eval_query("requests @ -100", 95_000_000_000)
        .series
        .is_empty());
}

#[test]
fn vector_scalar_arithmetic_with_scalar_call() {
    let t = 90_000_000_000;
    // pi() is a scalar, so it broadcasts over every series instead of matching labels.
    let v = eval_query("requests * 0 + pi()", t);
    assert_eq!(v.series.len(), 2);
    assert!(v
        .series
        .iter()
        .all(|(_, x)| (*x - std::f64::consts::PI).abs() < 1e-12));
    let v = eval_query("pi() * requests", t);
    assert_eq!(v.series.len(), 2);
    assert!((v.series[0].1 - 9.0 * std::f64::consts::PI).abs() < 1e-9);
}

#[test]
fn fn_atan2() {
    let t = 95_000_000_000;
    // atan2(y=9, x=1): y from the vector, x scalar.
    assert!((scalar("atan2(requests, 1)", t) - 9.0f64.atan2(1.0)).abs() < 1e-9);
    assert!((scalar("atan2(requests, -1)", t) - 9.0f64.atan2(-1.0)).abs() < 1e-9);
}

#[test]
fn range_inner_offset_shifts_window() {
    // The fixture rises 1 per 10s: value i at t = i*10s. At t = 95s the window (65, 95] holds
    // 7..9 -> max 9. An inner `offset 20s` moves it to (45, 75] -> max 7. rate is constant on this
    // fixture, so the test reads max_over_time, which depends on the window.
    let t = 95_000_000_000;
    assert_eq!(scalar("max_over_time(requests[30s] offset 20s)", t), 7.0);
    assert_eq!(scalar("max_over_time(requests[30s])", t), 9.0);
}

#[test]
fn atan2_infix_operator_orders_operands() {
    let t = 95_000_000_000;
    // `y atan2 x` is atan2(y, x): the left operand is y.
    assert!((scalar("requests atan2 1", t) - 9.0f64.atan2(1.0)).abs() < 1e-9);
    assert!((scalar("1 atan2 requests", t) - 1.0f64.atan2(9.0)).abs() < 1e-9);
    // Vector-vector: both series match themselves, so atan2(9, 9) for each.
    let v = eval_query("requests atan2 requests", t);
    assert_eq!(v.series.len(), 2);
    for (_, val) in &v.series {
        assert!((val - 9.0f64.atan2(9.0)).abs() < 1e-9);
    }
}

#[test]
fn clamp_reversed_bounds_is_empty() {
    let t = 95_000_000_000;
    assert!(eval_query("clamp(requests, 5, 2)", t).series.is_empty());
    // min == max pins the value.
    assert_eq!(scalar("clamp(requests, 5, 5)", t), 5.0);
}

#[test]
fn evaluator_rejects_hand_built_wrong_arity_calls() {
    let data = mk_data();
    let ev = Evaluator::new(&data);
    let ctx = EvalContext {
        ts_ns: 95_000_000_000,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    for name in [
        "abs",
        "clamp",
        "label_replace",
        "histogram_fraction",
        "histogram_quantile",
    ] {
        let call = Expr::Call(CallExpr {
            name: name.into(),
            args: vec![],
        });
        assert!(
            ev.eval(&call, ctx).is_err(),
            "{name}() must error, not panic"
        );
    }
}

#[test]
fn fn_round_clamp() {
    let t = 95_000_000_000;
    assert_eq!(scalar("round(requests, 4)", t), 8.0); // 9 → nearest 4
    assert_eq!(scalar("clamp(requests, 2, 5)", t), 5.0);
    assert_eq!(scalar("clamp_min(requests, 20)", t), 20.0);
    assert_eq!(scalar("clamp_max(requests, 4)", t), 4.0);
}

#[test]
fn fn_time_and_date_family() {
    // Fixed timestamp: 2026-06-15 12:34:56 UTC = 1782 guy... use
    // a known epoch: 2024-01-01T00:00:00Z = 1704067200.
    let ts = 1_704_067_200_000_000_000i64; // Mon Jan 1 2024 00:00:00 UTC
    assert_eq!(scalar("time()", ts), 1_704_067_200.0);
    assert_eq!(scalar("hour()", ts), 0.0);
    assert_eq!(scalar("minute()", ts), 0.0);
    assert_eq!(scalar("day_of_week()", ts), 1.0); // Monday
    assert_eq!(scalar("day_of_month()", ts), 1.0);
    assert_eq!(scalar("day_of_year()", ts), 1.0);
    assert_eq!(scalar("month()", ts), 1.0);
    assert_eq!(scalar("year()", ts), 2024.0);
    assert_eq!(scalar("days_in_month()", ts), 31.0);
    // Vector-arg form: pass epoch seconds as a scalar vector.
    // requests at t=95s has value 9 — meaningless as a date; instead
    // verify the per-series mapping shape only.
    let v = eval_query("hour(requests)", 95_000_000_000);
    assert_eq!(v.series.len(), 2, "date fn applies per series");
}

#[test]
fn fn_timestamp() {
    // timestamp() is the series' own sample time, not the evaluation time: at t=95s the
    // newest sample (every 10s) is the one at 90s.
    let v = eval_query("timestamp(requests)", 95_000_000_000);
    assert_eq!(v.series.len(), 2);
    for (_, val) in &v.series {
        assert!((val - 90.0).abs() < 1e-9, "timestamp = {val}");
    }
    // On a sample boundary the two coincide.
    let v = eval_query("timestamp(requests)", 90_000_000_000);
    for (_, val) in &v.series {
        assert!((val - 90.0).abs() < 1e-9, "timestamp = {val}");
    } // Parentheses around a selector are unwrapped, as in Prometheus.
    let v = eval_query("timestamp(((requests)))", 95_000_000_000);
    assert_eq!(v.series.len(), 2);
    for (_, val) in &v.series {
        assert!((val - 90.0).abs() < 1e-9, "timestamp = {val}");
    }
    // A non-selector argument reports the evaluation time.
    let v = eval_query("timestamp(requests + 0)", 95_000_000_000);
    for (_, val) in &v.series {
        assert!((val - 95.0).abs() < 1e-9, "timestamp = {val}");
    }
}

#[test]
fn fn_vector_scalar() {
    let v = eval_query("vector(42)", 0);
    assert_eq!(v.series.len(), 1);
    assert_eq!(v.series[0].1, 42.0);
    let s = eval_query("scalar(requests)", 95_000_000_000);
    // scalar() of a 2-series vector → NaN per Prometheus.
    assert!(s.series[0].1.is_nan(), "scalar() of multi-series = NaN");
}

#[test]
fn fn_absent_family() {
    // absent(existing) → empty; absent(missing) → 1.
    let v = eval_query("absent(requests)", 95_000_000_000);
    assert_eq!(v.series.len(), 0, "existing metric → no series");
    let v = eval_query("absent(nope)", 0);
    assert_eq!(v.series.len(), 1, "missing metric → 1");
    // absent over a missing metric with equality matchers keeps labels
    let v = eval_query(r#"absent(nope{service="a"})"#, 0);
    assert_eq!(v.series.len(), 1);
    assert_eq!(v.series[0].1, 1.0);
    assert_eq!(
        v.series[0].0.get("service").map(|s| s.to_string()),
        Some("a".to_string())
    );
    // absent_over_time: same semantics via range window.
    let v = eval_query("absent_over_time(nope[5m])", 0);
    assert_eq!(v.series.len(), 1);
    assert_eq!(v.series[0].1, 1.0);
    let v = eval_query("absent_over_time(requests[5m])", 95_000_000_000);
    assert_eq!(v.series.len(), 0);
}

#[test]
fn fn_label_replace_join_del() {
    // label_replace copies host label into dst with regex capture.
    let data = mk_data();
    let _ = data; // labels only have `service`
    let v = eval_query(
        r#"label_replace(requests, "svc", "$1-x", "service", "(.*)")"#,
        95_000_000_000,
    );
    assert_eq!(v.series.len(), 2);
    assert_eq!(
        v.series[0].0.get("svc").map(|s| s.to_string()),
        Some("a-x".to_string())
    );
    // label_join concatenates.
    let v = eval_query(
        r#"label_join(requests, "combo", "-", "service")"#,
        95_000_000_000,
    );
    assert_eq!(
        v.series[0].0.get("combo").map(|s| s.to_string()),
        Some("a".to_string())
    );
    // label_del removes.
    let v = eval_query(r#"label_del(requests, "service")"#, 95_000_000_000);
    assert!(v.series[0].0.get("service").is_none());
}

#[test]
fn fn_sort_family() {
    // Build a metric with 3 distinct values.
    let mut data = mk_data();
    let mk =
        |n: &str| LabelSet::try_from_iter(vec![("service".to_string(), n.to_string())]).unwrap();
    data.insert(
        "vals".into(),
        vec![
            (
                crate::ast::shared_labels(mk("a")),
                vec![(95_000_000_000, 30.0)],
            ),
            (
                crate::ast::shared_labels(mk("b")),
                vec![(95_000_000_000, 10.0)],
            ),
            (
                crate::ast::shared_labels(mk("c")),
                vec![(95_000_000_000, 20.0)],
            ),
        ],
    );
    let ev = Evaluator::new(&data);
    let expr = crate::parser::parse_expr("sort(vals)").unwrap();
    let ctx = EvalContext {
        ts_ns: 95_000_000_000,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let v = ev.eval(&expr, ctx).unwrap();
    let vals: Vec<f64> = v.series.iter().map(|(_, x)| *x).collect();
    assert_eq!(vals, vec![10.0, 20.0, 30.0]);
    let expr = crate::parser::parse_expr("sort_desc(vals)").unwrap();
    let v = ev.eval(&expr, ctx).unwrap();
    let vals: Vec<f64> = v.series.iter().map(|(_, x)| *x).collect();
    assert_eq!(vals, vec![30.0, 20.0, 10.0]);
    // sort_by_label: ascending service name a,b,c → values 30,10,20.
    let expr = crate::parser::parse_expr(r#"sort_by_label(vals, "service")"#).unwrap();
    let v = ev.eval(&expr, ctx).unwrap();
    let vals: Vec<f64> = v.series.iter().map(|(_, x)| *x).collect();
    assert_eq!(vals, vec![30.0, 10.0, 20.0]);
    let expr = crate::parser::parse_expr(r#"sort_by_label_desc(vals, "service")"#).unwrap();
    let v = ev.eval(&expr, ctx).unwrap();
    let vals: Vec<f64> = v.series.iter().map(|(_, x)| *x).collect();
    assert_eq!(vals, vec![20.0, 10.0, 30.0]);
}

#[test]
fn fn_range_over_time_family() {
    // t=95s over a 1m window: samples at 40..90s (6 points, values 4..9).
    let t = 95_000_000_000;
    assert_eq!(scalar("count_over_time(requests[1m])", t), 6.0);
    assert!((scalar("avg_over_time(requests[1m])", t) - 6.5).abs() < 1e-9);
    assert_eq!(scalar("min_over_time(requests[1m])", t), 4.0);
    assert_eq!(scalar("max_over_time(requests[1m])", t), 9.0);
    assert_eq!(scalar("sum_over_time(requests[1m])", t), 39.0);
    assert_eq!(scalar("last_over_time(requests[1m])", t), 9.0);
    assert_eq!(scalar("present_over_time(requests[1m])", t), 1.0);
    // stdvar/stddev: values 4..9, mean 6.5, squared-dev sum 17.5/6.
    assert!((scalar("stdvar_over_time(requests[1m])", t) - 17.5 / 6.0).abs() < 1e-6);
    assert!((scalar("stddev_over_time(requests[1m])", t) - (17.5f64 / 6.0).sqrt()).abs() < 1e-6);
}

#[test]
fn fn_range_counter_family() {
    let t = 95_000_000_000;
    // Samples 40..90s (values 4..9) lie in (35,95]. Prometheus extrapolates
    // 5s on each side: change 5 grows to 6 over the 60s window.
    assert!((scalar("rate(requests[1m])", t) - 0.1).abs() < 1e-12);
    assert!((scalar("increase(requests[1m])", t) - 6.0).abs() < 1e-12);
    assert_eq!(scalar("delta(requests[1m])", t), 6.0);
    // idelta: last pair 8→9 → 1.
    assert_eq!(scalar("idelta(requests[1m])", t), 1.0);
    // irate: last interval 10s × 1 unit → 0.1/s.
    assert!(
        (scalar("irate(requests[1m])", t) - 0.1).abs() < 1e-9,
        "irate = 0.1/s"
    );
}

/// The aggregation group key is now a hash, so a collision would silently
/// merge two groups. These cover the cases where the projection looks
/// similar but must stay distinct.
/// Streaming must not change what is produced, only how much is resident
/// at once. Asserts `eval_steps_into` and `eval_steps` agree exactly.
#[test]
fn eval_steps_into_matches_collecting_eval_steps() {
    let mk = |v: &str| {
        LabelSet::try_from_iter(vec![
            ("host".to_string(), "h1".to_string()),
            ("dc".to_string(), v.to_string()),
        ])
        .unwrap()
    };
    let mut data = SeriesData::new();
    data.insert(
        "m".into(),
        vec![
            (
                crate::ast::shared_labels(mk("a")),
                vec![(0, 1.0), (10_000_000_000, 2.0), (20_000_000_000, 4.0)],
            ),
            (
                crate::ast::shared_labels(mk("b")),
                vec![(0, 10.0), (10_000_000_000, 20.0), (20_000_000_000, 40.0)],
            ),
        ],
    );
    let eval = Evaluator::new(&data);
    let expr = crate::parser::parse_expr("sum by (dc) (m)").unwrap();

    let collected = eval
        .eval_steps(&expr, 0, 30_000_000_000, 10_000_000_000)
        .unwrap();

    let mut streamed = Vec::new();
    eval.eval_steps_into(&expr, 0, 30_000_000_000, 10_000_000_000, |ts, v| {
        streamed.push((ts, v));
        Ok(())
    })
    .unwrap();

    assert_eq!(streamed.len(), collected.len(), "same step count");
    for ((ts_a, a), (ts_b, b)) in streamed.iter().zip(collected.iter()) {
        assert_eq!(ts_a, ts_b);
        assert_eq!(a.series.len(), b.series.len());
        for ((la, va), (lb, vb)) in a.series.iter().zip(b.series.iter()) {
            assert_eq!(la.as_ref(), lb.as_ref(), "labels must match");
            assert_eq!(va, vb, "values must match");
        }
    }
    assert_eq!(streamed.len(), 4, "steps at 0/10/20/30s, end step included");
}

/// `eval_steps_into` must surface a sink error rather than swallowing it,
/// otherwise a consumer that rejects a step would silently get a truncated
/// result.
#[test]
fn eval_steps_into_propagates_sink_errors() {
    let mut data = SeriesData::new();
    data.insert(
        "m".into(),
        vec![(
            crate::ast::shared_labels(
                LabelSet::try_from_iter(vec![("a".to_string(), "1".to_string())]).unwrap(),
            ),
            vec![(0, 1.0), (10_000_000_000, 2.0)],
        )],
    );
    let eval = Evaluator::new(&data);
    let expr = crate::parser::parse_expr("m").unwrap();

    let mut seen = 0usize;
    let result: Result<()> =
        eval.eval_steps_into(&expr, 0, 30_000_000_000, 10_000_000_000, |_ts, _v| {
            seen += 1;
            if seen == 2 {
                return Err(Error::Validation("sink said no".into()));
            }
            Ok(())
        });
    assert!(result.is_err(), "a sink error must abort the evaluation");
    assert_eq!(seen, 2, "the sink must stop being called after it errors");
}

#[test]
fn grouping_fingerprint_separates_distinct_projections() {
    let ls = |pairs: &[(&str, &str)]| {
        LabelSet::try_from_iter(pairs.iter().map(|(k, v)| (k.to_string(), v.to_string()))).unwrap()
    };
    let by = |l: &[&str]| Grouping::By(l.iter().map(|s| s.to_string()).collect());

    let a = ls(&[("a", "1"), ("b", "2")]);
    let b = ls(&[("a", "1"), ("b", "3")]);
    assert_ne!(
        grouping_fingerprint(&a, &by(&["a", "b"])),
        grouping_fingerprint(&b, &by(&["a", "b"])),
        "different values must not collide"
    );

    // A missing label is part of the key: `by(a)` with a="1" and with a
    // absent must not collapse into one group.
    let missing = ls(&[("b", "2")]);
    assert_ne!(
        grouping_fingerprint(&a, &by(&["a"])),
        grouping_fingerprint(&missing, &by(&["a"])),
        "absent label must be distinguished from a present one"
    );

    // The same projection from differently-ordered input sets must agree.
    let reordered = ls(&[("b", "2"), ("a", "1")]);
    assert_eq!(
        grouping_fingerprint(&a, &by(&["a", "b"])),
        grouping_fingerprint(&reordered, &by(&["a", "b"])),
        "label order in the source set must not matter"
    );

    // `by(a,b)` and `by(b,a)` select the same pairs and must agree. The
    // hot loop cannot sort per series, so `eval_aggregation` normalises the
    // list once per call; this asserts that contract.
    assert_eq!(
        grouping_fingerprint(&a, &normalize_grouping(&by(&["a", "b"]))),
        grouping_fingerprint(&a, &normalize_grouping(&by(&["b", "a"]))),
        "selecting the same pairs in a different declared order must agree"
    );

    // `without` excludes labels; two sets differing only in an excluded
    // label belong to the same group.
    let without_a = |l: &[&str]| Grouping::Without(l.iter().map(|s| s.to_string()).collect());
    let with_extra = ls(&[("a", "1"), ("b", "2"), ("z", "9")]);
    assert_eq!(
        grouping_fingerprint(&a, &without_a(&["a", "z"])),
        grouping_fingerprint(&with_extra, &without_a(&["a", "z"])),
        "an excluded label must not split a group"
    );

    // Grouping::None puts everything in one group.
    assert_eq!(
        grouping_fingerprint(&a, &Grouping::None),
        grouping_fingerprint(&b, &Grouping::None)
    );
}

/// A group's labels are built once and reused across steps; the values must
/// still be recomputed per step. This pins the two halves of that split.
#[test]
fn group_labels_are_cached_across_steps_but_values_are_not() {
    let mk = |v: &str| {
        LabelSet::try_from_iter(vec![
            ("host".to_string(), "h1".to_string()),
            ("dc".to_string(), v.to_string()),
        ])
        .unwrap()
    };
    let mut data = SeriesData::new();
    data.insert(
        "m".into(),
        vec![
            (
                crate::ast::shared_labels(mk("a")),
                vec![(0, 1.0), (10_000_000_000, 2.0)],
            ),
            (
                crate::ast::shared_labels(mk("b")),
                vec![(0, 10.0), (10_000_000_000, 20.0)],
            ),
        ],
    );
    let eval = Evaluator::new(&data);
    let expr = crate::parser::parse_expr("sum by (dc) (m)").unwrap();

    let steps = eval
        .eval_steps(&expr, 0, 20_000_000_000, 10_000_000_000)
        .unwrap();
    assert_eq!(steps.len(), 3, "steps at 0/10/20s, end step included");
    for (_, iv) in &steps {
        assert_eq!(iv.series.len(), 2, "one group per dc value");
    }
    // Values differ per step; labels do not.
    let v0: Vec<f64> = steps[0].1.series.iter().map(|(_, v)| *v).collect();
    let v1: Vec<f64> = steps[1].1.series.iter().map(|(_, v)| *v).collect();
    assert_ne!(v0, v1, "each step must recompute the aggregate");
    assert_eq!(
        steps[0].1.series[0].0.as_ref(),
        steps[1].1.series[0].0.as_ref(),
        "group labels must be identical across steps"
    );
    // The cache holds one entry per distinct group.
    assert_eq!(eval.group_cache.lock().unwrap().len(), 2);
}

#[test]
fn fn_range_changes_resets_deriv() {
    // Series with a reset and a change:
    let mut data = SeriesData::new();
    let ls = LabelSet::try_from_iter(vec![("service".to_string(), "a".to_string())]).unwrap();
    // values: 1,2,3 (rising), 1 (reset), 2 (rising)
    data.insert(
        "cnt".into(),
        vec![(
            crate::ast::shared_labels(ls.clone()),
            vec![
                (0, 1.0),
                (10_000_000_000, 2.0),
                (20_000_000_000, 3.0),
                (30_000_000_000, 1.0),
                (40_000_000_000, 2.0),
            ],
        )],
    );
    let ev = Evaluator::new(&data);
    let ctx = EvalContext {
        ts_ns: 45_000_000_000,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let e = crate::parser::parse_expr("changes(cnt[1m])").unwrap();
    let v = ev.eval(&e, ctx).unwrap();
    assert_eq!(v.series[0].1, 4.0, "4 value changes");
    let e = crate::parser::parse_expr("resets(cnt[1m])").unwrap();
    let v = ev.eval(&e, ctx).unwrap();
    assert_eq!(v.series[0].1, 1.0, "1 counter reset");
    let e = crate::parser::parse_expr("deriv(cnt[1m])").unwrap();
    let v = ev.eval(&e, ctx).unwrap();
    // Least-squares slope over (0,1) (10,2) (20,3) (30,1) (40,2): 0.01/s. Prometheus regresses over
    // every sample; it does not take the first-to-last slope (0.025).
    assert!((v.series[0].1 - 0.01).abs() < 1e-9, "deriv");
}

#[test]
fn deriv_and_over_time_functions_return_nan_samples_like_prometheus() {
    // functions.go: a constant +Inf series has an undefined slope (NaN, kept as a sample), a NaN
    // window gives NaN from avg/max, and idelta is a plain difference with no reset correction.
    const S: i64 = 1_000_000_000;
    let ls = |v: &str| {
        crate::ast::shared_labels(
            LabelSet::try_from_iter(vec![("k".to_string(), v.to_string())]).unwrap(),
        )
    };
    let mut data = SeriesData::new();
    data.insert(
        "pinf".into(),
        vec![(ls("a"), vec![(0, f64::INFINITY), (10 * S, f64::INFINITY)])],
    );
    data.insert(
        "nn".into(),
        vec![(ls("a"), vec![(0, f64::NAN), (10 * S, f64::NAN)])],
    );
    data.insert(
        "c".into(),
        vec![(ls("a"), vec![(0, 5.0), (10 * S, 9.0), (20 * S, 3.0)])],
    );
    let ev = Evaluator::new(&data);
    let ctx = EvalContext {
        ts_ns: 20 * S,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let at = |q: &str| {
        let e = crate::parser::parse_expr(q).unwrap();
        ev.eval(&e, ctx).unwrap().series.first().map(|(_, v)| *v)
    };
    assert!(at("deriv(pinf[60s])").unwrap().is_nan());
    assert!(at("max_over_time(nn[60s])").unwrap().is_nan());
    assert!(at("avg_over_time(nn[60s])").unwrap().is_nan());
    assert_eq!(at("idelta(c[60s])"), Some(-6.0));
}

/// Go quantile(): φ below 0 is -Inf, above 1 is +Inf, and a NaN φ is NaN. The series is kept.
#[test]
fn quantile_over_time_out_of_range_phi_matches_go() {
    let t = 95_000_000_000;
    assert_eq!(
        scalar("quantile_over_time(-1, requests[1m])", t),
        f64::NEG_INFINITY
    );
    assert_eq!(
        scalar("quantile_over_time(2, requests[1m])", t),
        f64::INFINITY
    );
    assert!(scalar("quantile_over_time((0 / 0), requests[1m])", t).is_nan());
}

#[test]
fn fn_range_quantile_mad() {
    let t = 95_000_000_000;
    // Window values 4..9 → median 6.5, q0.5 interp, q1 = 9.
    assert!((scalar("quantile_over_time(0.5, requests[1m])", t) - 6.5).abs() < 1e-9);
    assert!((scalar("quantile_over_time(1, requests[1m])", t) - 9.0).abs() < 1e-9);
    // mad: deviations |4..9 - 6.5| = 2.5,1.5,.5,.5,1.5,2.5 → median 1.5? sort: .5,.5,1.5,1.5,2.5,2.5 → 1.5
    assert!(
        (scalar("mad_over_time(requests[1m])", t) - 1.5).abs() < 1e-9,
        "mad"
    );
}

#[test]
fn fn_range_predict_holt() {
    let t = 95_000_000_000;
    // Slope 0.1/s from t0=40s (value 4). Predict at 95+60=155s:
    // x = 155-40 = 115 → 4 + 0.1×115 = 15.5.
    let p = scalar("predict_linear(requests[1m], 60)", t);
    assert!((p - 15.5).abs() < 1.0, "predict_linear ≈ 15.5, got {p}");
    // holt_winters over a linear ramp with sf=0.9 tf=0.1 → near last.
    let hw = scalar("holt_winters(requests[1m], 0.9, 0.1)", t);
    assert!(hw.is_finite());
    assert!(hw > 5.0 && hw < 15.0, "holt_winters sanity, got {hw}");
    // double_exponential_smoothing is the documented alias.
    let ds = scalar("double_exponential_smoothing(requests[1m], 0.9, 0.1)", t);
    assert!((ds - hw).abs() < 1e-12, "alias identical");
}

#[test]
fn fn_histogram_classic_quantile() {
    // Classic le-bucket series.
    let mut data = SeriesData::new();
    let mk = |le: &str| {
        LabelSet::try_from_iter(vec![
            ("le".to_string(), le.to_string()),
            ("service".to_string(), "a".to_string()),
        ])
        .unwrap()
    };
    data.insert(
        "lat_bucket".into(),
        vec![
            (
                crate::ast::shared_labels(mk("1")),
                vec![(95_000_000_000, 10.0)],
            ),
            (
                crate::ast::shared_labels(mk("5")),
                vec![(95_000_000_000, 40.0)],
            ),
            (
                crate::ast::shared_labels(mk("+Inf")),
                vec![(95_000_000_000, 50.0)],
            ),
        ],
    );
    let ev = Evaluator::new(&data);
    let ctx = EvalContext {
        ts_ns: 95_000_000_000,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    // q0.5 of 50 obs: target 25 falls in le=5 bucket (10..40): 1 + (25-10)/(30)*4 = 3.0
    let e = crate::parser::parse_expr("histogram_quantile(0.5, lat_bucket)").unwrap();
    let v = ev.eval(&e, ctx).unwrap();
    assert_eq!(v.series.len(), 1);
    assert!((v.series[0].1 - 3.0).abs() < 1e-9, "classic quantile");
}

#[test]
fn fn_histogram_native_family() {
    // Native OTLP explicit-bucket histograms.
    let mk_hist = |ts: i64| crate::ast::HistSample {
        timestamp_ns: ts,
        count: 50.0,
        sum: 150.0,
        boundaries: vec![1.0, 5.0, 10.0],
        counts: vec![10.0, 30.0, 10.0], // +10 in +Inf bucket
        exp: None,
    };
    let mut hist = crate::ast::HistData::new();
    let ls = LabelSet::try_from_iter(vec![("service".to_string(), "a".to_string())]).unwrap();
    hist.insert(
        "lat".into(),
        vec![(crate::ast::shared_labels(ls), vec![mk_hist(95_000_000_000)])],
    );
    // SeriesData must still exist for the same selector to be scanned
    // as numeric — histogram series live in hist only; give it an
    // empty numeric series so refs resolve.
    let mut data = SeriesData::new();
    data.insert("lat".into(), vec![]);
    let ev = Evaluator::new(&data).with_hist_data(&hist);
    let ctx = EvalContext {
        ts_ns: 95_000_000_000,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };

    let e = crate::parser::parse_expr("histogram_count(lat)").unwrap();
    let v = ev.eval(&e, ctx).unwrap();
    assert_eq!(v.series.len(), 1);
    assert_eq!(v.series[0].1, 50.0, "histogram_count");

    let e = crate::parser::parse_expr("histogram_sum(lat)").unwrap();
    let v = ev.eval(&e, ctx).unwrap();
    assert_eq!(v.series[0].1, 150.0, "histogram_sum");

    let e = crate::parser::parse_expr("histogram_avg(lat)").unwrap();
    let v = ev.eval(&e, ctx).unwrap();
    assert!((v.series[0].1 - 3.0).abs() < 1e-9, "histogram_avg");

    // q0.5 of 50: target 25 in bucket [1,5) (10..40): 1 + (25-10)/30*4 = 3.0
    let e = crate::parser::parse_expr("histogram_quantile(0.5, lat)").unwrap();
    let v = ev.eval(&e, ctx).unwrap();
    assert_eq!(v.series.len(), 1, "native histogram_quantile");
    assert!((v.series[0].1 - 3.0).abs() < 1e-9, "native quantile = 3.0");

    // fraction in [1, 5): 30/50 = 0.6
    let e = crate::parser::parse_expr("histogram_fraction(1, 5, lat)").unwrap();
    let v = ev.eval(&e, ctx).unwrap();
    assert!((v.series[0].1 - 0.6).abs() < 1e-9, "fraction [1,5)");

    // stdvar over midpoints 0.5(10),3(30),7.5(10): mean=3.3, var.
    let e = crate::parser::parse_expr("histogram_stdvar(lat)").unwrap();
    let v = ev.eval(&e, ctx).unwrap();
    let mu: f64 = (0.5 * 10.0 + 3.0 * 30.0 + 7.5 * 10.0) / 50.0;
    let var: f64 =
        (10.0 * (0.5 - mu).powi(2) + 30.0 * (3.0 - mu).powi(2) + 10.0 * (7.5 - mu).powi(2)) / 50.0;
    assert!((v.series[0].1 - var).abs() < 1e-9, "histogram_stdvar");
    let e = crate::parser::parse_expr("histogram_stddev(lat)").unwrap();
    let v = ev.eval(&e, ctx).unwrap();
    assert!(
        (v.series[0].1 - var.sqrt()).abs() < 1e-9,
        "histogram_stddev"
    );
}

#[test]
fn fn_string_literal_errors_in_value_position() {
    // String in value position → validation error, not silent NaN.
    let r = crate::parser::parse_expr(r#""hello""#);
    assert!(r.is_ok());
    let data = mk_data();
    let ev = Evaluator::new(&data);
    let ctx = EvalContext {
        ts_ns: 0,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let e = r.unwrap();
    let out = ev.eval(&e, ctx);
    assert!(out.is_err(), "string literal in value position errors");
}

#[test]
fn fn_count_values_string_param() {
    // count_values("mode", expr) — the label name must come through as
    // the string literal, not "NaN".
    let mut data = SeriesData::new();
    let mk =
        |n: &str| LabelSet::try_from_iter(vec![("service".to_string(), n.to_string())]).unwrap();
    data.insert(
        "vals".into(),
        vec![
            (
                crate::ast::shared_labels(mk("a")),
                vec![(95_000_000_000, 1.0)],
            ),
            (
                crate::ast::shared_labels(mk("b")),
                vec![(95_000_000_000, 1.0)],
            ),
            (
                crate::ast::shared_labels(mk("c")),
                vec![(95_000_000_000, 2.0)],
            ),
        ],
    );
    let ev = Evaluator::new(&data);
    let expr = crate::parser::parse_expr(r#"count_values("mode", vals)"#).unwrap();
    let ctx = EvalContext {
        ts_ns: 95_000_000_000,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let v = ev.eval(&expr, ctx).unwrap();
    assert_eq!(v.series.len(), 2, "two distinct values");
    // The param label must be named "mode" and carry the value.
    for (labels, _) in &v.series {
        let mode = labels.get("mode").map(|s| s.to_string());
        assert!(
            mode == Some("1".to_string()) || mode == Some("2".to_string()),
            "label mode = {mode:?}"
        );
    }
}

#[test]
fn nested_sum_rate() {
    // sum(rate(requests[1m])) at t=100s: rate=1/sec per series, summed=2
    let v = eval_query("sum(rate(requests[1m]))", 100_000_000_000);
    assert_eq!(v.series.len(), 1);
    let val = v.series[0].1;
    // window [40s,100s): 6 samples, counter 4->9, rate=0.1/s per series,
    // sum across 2 series ≈ 0.2 (plus extrapolation slack).
    assert!((val - 0.2).abs() < 0.06, "sum(rate) = {val}");
}

#[test]
fn sum_by_service() {
    let v = eval_query("sum by (service) (requests)", 95_000_000_000);
    assert_eq!(v.series.len(), 2);
}

#[test]
fn binary_ratio() {
    // requests / requests = 1.0 per series
    let v = eval_query("requests / requests", 95_000_000_000);
    assert_eq!(v.series.len(), 2);
    for (_, val) in &v.series {
        assert!((val - 1.0).abs() < 1e-9);
    }
}

#[test]
fn scalar_arith() {
    let v = eval_query("requests * 2", 95_000_000_000);
    assert!(!v.is_empty());
    let (_, val) = &v.series[0];
    assert!((val - 18.0).abs() < 1e-9, "9*2=18, got {val}");
}

#[test]
fn avg_over_time_window() {
    // avg over (40s, 100s] = samples 50..90 = 5..9, avg 7.0 (Prometheus left-open range)
    let v = eval_query("avg_over_time(requests[1m])", 100_000_000_000);
    assert_eq!(v.series.len(), 2);
    let (_, val) = &v.series[0];
    assert!((val - 7.0).abs() < 1e-9, "avg_over_time = {val}");
}

#[test]
fn max_over_time_family() {
    let v = eval_query("max_over_time(requests[1m])", 100_000_000_000);
    let (_, val) = &v.series[0];
    assert!((val - 9.0).abs() < 1e-9);
}

#[test]
fn count_over_time() {
    let v = eval_query("count_over_time(requests[1m])", 100_000_000_000);
    let (_, val) = &v.series[0];
    assert!(
        (val - 5.0).abs() < 1e-9,
        "5 samples in (40s,100s], got {val}"
    );
}

#[test]
fn comparison_filters() {
    // only series with value > 8 at t=95: value is 9 (last sample ≤95s is at 90s=9)
    let v = eval_query("requests > 8", 95_000_000_000);
    assert_eq!(v.series.len(), 2);
    let v = eval_query("requests > 8.5", 95_000_000_000);
    assert_eq!(v.series.len(), 2);
    let v = eval_query("requests > 9.5", 95_000_000_000);
    assert_eq!(v.series.len(), 0);
}

#[test]
fn bool_comparison() {
    let v = eval_query("requests > bool 5", 95_000_000_000);
    assert_eq!(v.series.len(), 2);
    for (_, val) in v.series {
        assert_eq!(val, 1.0);
    }
}

#[test]
fn on_projection_drops_non_on_labels() {
    // a * on(service) b keeps ONLY service (+ group_left extras),
    // dropping pod/instance from the result — PromQL semantics.
    let mut data = SeriesData::new();
    let l1 = LabelSet::try_from_iter(vec![
        ("service".to_string(), "a".to_string()),
        ("pod".to_string(), "p1".to_string()),
    ])
    .unwrap();
    let l2 = LabelSet::try_from_iter(vec![
        ("service".to_string(), "a".to_string()),
        ("pod".to_string(), "p2".to_string()),
    ])
    .unwrap();
    data.insert(
        "m1".into(),
        vec![(
            (crate::ast::shared_labels(l1.clone())),
            vec![(0, 2.0), (100_000_000_000, 2.0)],
        )],
    );
    data.insert(
        "m2".into(),
        vec![(
            (crate::ast::shared_labels(l2.clone())),
            vec![(0, 3.0), (100_000_000_000, 3.0)],
        )],
    );
    let expr = crate::parser::parse_expr("m1 * on(service) m2").unwrap();
    let ev = Evaluator::new(&data);
    let ctx = EvalContext {
        ts_ns: 100_000_000_000,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let v = ev.eval(&expr, ctx).unwrap();
    assert_eq!(v.series.len(), 1);
    let (labels, val) = &v.series[0];
    assert!((*val - 6.0).abs() < 1e-9);
    // ONLY the on-label survives.
    assert_eq!(
        labels.get("service").map(|s| s.to_string()).as_deref(),
        Some("a")
    );
    assert!(
        labels.get("pod").is_none(),
        "pod must be dropped by on() projection"
    );
}

#[test]
fn vector_matching_on() {
    // Two metrics sharing service label; join via on(service)
    let mut data = SeriesData::new();
    let la = LabelSet::try_from_iter(vec![
        ("service".to_string(), "a".to_string()),
        ("instance".to_string(), "1".to_string()),
    ])
    .unwrap();
    let lb = LabelSet::try_from_iter(vec![
        ("service".to_string(), "a".to_string()),
        ("instance".to_string(), "2".to_string()),
    ])
    .unwrap();
    data.insert(
        "m1".into(),
        vec![(
            (crate::ast::shared_labels(la.clone())),
            vec![(0, 10.0), (100_000_000_000, 10.0)],
        )],
    );
    data.insert(
        "m2".into(),
        vec![(
            (crate::ast::shared_labels(lb.clone())),
            vec![(0, 5.0), (100_000_000_000, 5.0)],
        )],
    );
    let expr = crate::parser::parse_expr("m1 * on(service) m2").unwrap();
    let ev = Evaluator::new(&data);
    let ctx = EvalContext {
        ts_ns: 100_000_000_000,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let v = ev.eval(&expr, ctx).unwrap();
    assert_eq!(v.series.len(), 1);
    let (_, val) = &v.series[0];
    assert!((val - 50.0).abs() < 1e-9, "10*5=50, got {val}");
}

#[test]
fn group_left_many_to_one() {
    let mut data = SeriesData::new();
    let s1 = LabelSet::try_from_iter(vec![
        ("service".to_string(), "a".to_string()),
        ("pod".to_string(), "p1".to_string()),
    ])
    .unwrap();
    let s2 = LabelSet::try_from_iter(vec![
        ("service".to_string(), "a".to_string()),
        ("pod".to_string(), "p2".to_string()),
    ])
    .unwrap();
    let info = LabelSet::try_from_iter(vec![
        ("service".to_string(), "a".to_string()),
        ("team".to_string(), "core".to_string()),
    ])
    .unwrap();
    data.insert(
        "metric".into(),
        vec![
            (
                crate::ast::shared_labels(s1.clone()),
                vec![(0, 1.0), (100_000_000_000, 1.0)],
            ),
            (
                crate::ast::shared_labels(s2.clone()),
                vec![(0, 2.0), (100_000_000_000, 2.0)],
            ),
        ],
    );
    data.insert(
        "info".into(),
        vec![(
            crate::ast::shared_labels(info),
            vec![(0, 100.0), (100_000_000_000, 100.0)],
        )],
    );
    let expr = crate::parser::parse_expr("metric * on(service) group_left(team) info").unwrap();
    let ev = Evaluator::new(&data);
    let ctx = EvalContext {
        ts_ns: 100_000_000_000,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let v = ev.eval(&expr, ctx).unwrap();
    assert_eq!(v.series.len(), 2, "both pods match");
    for (labels, val) in &v.series {
        assert_eq!(
            labels.get("team").map(|s| s.to_string()).as_deref(),
            Some("core")
        );
        assert!(*val == 100.0 || *val == 200.0);
    }
}

#[test]
fn absent_emits_one() {
    let v = eval_query("absent(nonexistent{job=\"x\"})", 50_000_000_000);
    assert_eq!(v.series.len(), 1);
    let (labels, val) = &v.series[0];
    assert_eq!(*val, 1.0);
    assert_eq!(
        labels.get("job").map(|s| s.to_string()).as_deref(),
        Some("x")
    );
}

#[test]
fn topk_returns_top_series() {
    let mut data = SeriesData::new();
    for i in 0..5 {
        let l = LabelSet::try_from_iter(vec![("i".to_string(), i.to_string())]).unwrap();
        data.entry("m".into()).or_default().push((
            crate::ast::shared_labels(l),
            vec![(0, i as f64), (100_000_000_000, i as f64)],
        ));
    }
    let expr = crate::parser::parse_expr("topk(2, m)").unwrap();
    let ev = Evaluator::new(&data);
    let ctx = EvalContext {
        ts_ns: 100_000_000_000,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let v = ev.eval(&expr, ctx).unwrap();
    assert_eq!(v.series.len(), 2);
    let vals: Vec<f64> = v.series.iter().map(|(_, v)| *v).collect();
    assert!(vals.contains(&4.0) && vals.contains(&3.0));
}

#[test]
fn histogram_quantile_from_buckets() {
    let mut data = SeriesData::new();
    // classic histogram buckets for one series
    for (le, count) in [
        (0.1, 10.0),
        (1.0, 50.0),
        (10.0, 90.0),
        (f64::INFINITY, 100.0),
    ] {
        let l = LabelSet::try_from_iter(vec![
            ("le".to_string(), le.to_string()),
            ("route".to_string(), "r".to_string()),
        ])
        .unwrap();
        data.entry("latency_bucket".into()).or_default().push((
            crate::ast::shared_labels(l),
            vec![(0, count), (100_000_000_000, count)],
        ));
    }
    let expr =
        crate::parser::parse_expr("histogram_quantile(0.9, sum by (le, route) (latency_bucket))")
            .unwrap();
    let ev = Evaluator::new(&data);
    let ctx = EvalContext {
        ts_ns: 100_000_000_000,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let v = ev.eval(&expr, ctx).unwrap();
    assert_eq!(v.series.len(), 1);
    let (_, qv) = &v.series[0];
    // 90th of 100 obs falls in the (1.0, 10.0] bucket: 1 + (90-50)/(90-50)*9 = 10...
    // count>=90 first at le=10.0: 1.0 + (90-50)/(90-50)*(10-1)=10.0 → cap semantics: ~10
    assert!(
        (qv - 10.0).abs() < 1e-6 || (qv - 9.0).abs() < 2.0,
        "q90 = {qv}"
    );
}

#[test]
fn histogram_quantile_phi_zero_is_the_lowest_bound() {
    use super::functions::quantile_from_buckets;
    let buckets = [(0.1, 10.0), (1.0, 50.0), (f64::INFINITY, 100.0)];
    assert_eq!(quantile_from_buckets(0.0, &buckets), Some(0.0));
    // A non-positive first bound has no lower edge to interpolate from.
    let buckets = [(-1.0, 10.0), (1.0, 50.0), (f64::INFINITY, 100.0)];
    assert_eq!(quantile_from_buckets(0.0, &buckets), Some(-1.0));
}

#[test]
fn set_ops_and_or() {
    let v = eval_query(
        r#"requests{service="a"} and requests{service="b"}"#,
        95_000_000_000,
    );
    assert!(v.is_empty(), "no common label sets");
    let v = eval_query(
        r#"requests{service="a"} or requests{service="b"}"#,
        95_000_000_000,
    );
    assert_eq!(v.series.len(), 2);
    let v = eval_query(
        r#"requests{service="a"} unless requests{service="b"}"#,
        95_000_000_000,
    );
    assert_eq!(v.series.len(), 1);
}

/// `requests` is `i` at `i * 10s`; evaluating `q` at `t_s` seconds.
fn offset_value(q: &str, lang: crate::lang::QueryLanguage, t_s: i64) -> Option<f64> {
    let expr = crate::parser::parse_expr_in(q, lang).unwrap();
    let data = mk_data();
    let ctx = EvalContext {
        ts_ns: t_s * 1_000_000_000,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    Evaluator::new(&data)
        .eval(&expr, ctx)
        .unwrap()
        .series
        .first()
        .map(|(_, v)| *v)
}

#[test]
fn offset_shifts_instant_and_range_selectors() {
    use crate::lang::QueryLanguage::{ParQl, PromQl};
    let sel = r#"requests{service="a"}"#;
    assert_eq!(
        offset_value(&format!("{sel} offset 0s"), PromQl, 95),
        Some(9.0)
    );
    assert_eq!(
        offset_value(&format!("{sel} offset 30s"), PromQl, 95),
        Some(6.0)
    );
    // Negative offsets look forward: t=45s + 30s reads the sample at 70s.
    assert_eq!(
        offset_value(&format!("{sel} offset -30s"), PromQl, 45),
        Some(7.0)
    );
    // Before the first sample the series is absent, not an error.
    assert_eq!(offset_value(&format!("{sel} offset 10m"), ParQl, 95), None);
    // Window [45s, 65s] holds the samples at 50s and 60s.
    let q = format!("sum_over_time({sel}[20s] offset 30s)");
    assert_eq!(offset_value(&q, PromQl, 95), Some(11.0));
    // Offsets add to enclosing subquery shifts only once.
    let q = format!("sum_over_time(({sel} offset 10s)[20s:10s])");
    assert_eq!(offset_value(&q, PromQl, 95), Some(8.0 + 7.0));
}

#[test]
fn topk_by_keeps_top_k_per_group() {
    // mk_data has two series (service a, b), each its own group under `by (service)`.
    let v = eval_query("topk by (service) (1, requests)", 95_000_000_000);
    assert_eq!(v.series.len(), 2);
}

#[test]
fn quantile_by_reduces_each_group_separately() {
    let v = eval_query("quantile by (service) (0.5, requests)", 95_000_000_000);
    assert_eq!(v.series.len(), 2);
    assert!(v.series.iter().all(|(_, val)| (*val - 9.0).abs() < 1e-9));
}

#[test]
fn quantile_phi_above_one_is_positive_infinity() {
    assert_eq!(
        scalar("quantile(1.5, requests)", 95_000_000_000),
        f64::INFINITY
    );
}

/// Upstream extended_vectors.test (`load 15s`, `metric 1+1x4 9+1x4`): anchored and smoothed increase.
#[test]
fn anchored_and_smoothed_increase_match_upstream() {
    let labels =
        LabelSet::try_from_iter(vec![("__name__".to_string(), "metric".to_string())]).unwrap();
    let values = [1.0, 2.0, 3.0, 4.0, 5.0, 9.0, 10.0, 11.0, 12.0, 13.0];
    let points: Vec<(i64, f64)> = values
        .iter()
        .enumerate()
        .map(|(i, v)| (i as i64 * 15_000_000_000, *v))
        .collect();
    let mut data = SeriesData::new();
    data.insert(
        "metric".into(),
        vec![(crate::ast::shared_labels(labels), points)],
    );
    let check = |modifier: &str, secs: i64, want: f64| {
        let q = format!("increase(metric[1m] {modifier})");
        let expr = crate::parser::parse_expr_in(&q, crate::lang::QueryLanguage::PromQl).unwrap();
        let ctx = EvalContext {
            ts_ns: secs * 1_000_000_000,
            range_ns: 0,
            offset_ns: 0,
            subquery_step_ns: None,
        };
        let v = Evaluator::new(&data).eval(&expr, ctx).unwrap();
        let got = v.series.first().map(|(_, x)| *x).unwrap_or(f64::NAN);
        assert!(
            (got - want).abs() < 1e-6,
            "{modifier} increase at {secs}s = {got}, want {want}"
        );
    };
    for (secs, want) in [
        (5, 0.0),
        (20, 1.0),
        (35, 2.0),
        (50, 3.0),
        (65, 4.0),
        (80, 7.0),
    ] {
        check("anchored", secs, want);
    }
    for (secs, want) in [
        (5, 1.0 / 3.0),
        (20, 4.0 / 3.0),
        (35, 7.0 / 3.0),
        (50, 10.0 / 3.0),
        (65, 5.0),
        (80, 7.0),
        (95, 7.0),
        (110, 7.0),
        (125, 6.0),
    ] {
        check("smoothed", secs, want);
    }
}

/// Upstream functions.test: absent() keeps equality matchers as labels; a name matched
/// with two different values is dropped.
#[test]
fn absent_drops_contradictory_equality_labels() {
    let expr = crate::parser::parse_expr_in(
        r#"absent(nonexistent{job="testjob",job="testjob2",foo="bar"})"#,
        crate::lang::QueryLanguage::PromQl,
    )
    .unwrap();
    let data = SeriesData::new();
    let ctx = EvalContext {
        ts_ns: 3_000_000_000_000,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let v = Evaluator::new(&data).eval(&expr, ctx).unwrap();
    let (labels, val) = &v.series[0];
    assert_eq!(*val, 1.0);
    assert_eq!(labels.get("job"), None);
    assert_eq!(labels.get("foo"), Some("bar"));
}

/// Upstream extended_vectors.test: bare `metric smoothed` interpolates between samples.
#[test]
fn bare_smoothed_selector_matches_upstream() {
    let labels =
        LabelSet::try_from_iter(vec![("__name__".to_string(), "metric".to_string())]).unwrap();
    let points: Vec<(i64, f64)> = (0..11)
        .map(|i| (i as i64 * 10_000_000_000, 1.0 + i as f64))
        .collect();
    let mut data = SeriesData::new();
    data.insert(
        "metric".into(),
        vec![(crate::ast::shared_labels(labels), points)],
    );
    let at = |secs: i64| {
        let expr =
            crate::parser::parse_expr_in("metric smoothed", crate::lang::QueryLanguage::PromQl)
                .unwrap();
        let ctx = EvalContext {
            ts_ns: secs * 1_000_000_000,
            range_ns: 0,
            offset_ns: 0,
            subquery_step_ns: None,
        };
        let v = Evaluator::new(&data).eval(&expr, ctx).unwrap();
        v.series.first().map(|(_, x)| *x).unwrap_or(f64::NAN)
    };
    assert!((at(5) - 1.5).abs() < 1e-9, "at 5s = {}", at(5));
    assert!((at(10) - 2.0).abs() < 1e-9, "at 10s = {}", at(10));
}

/// Upstream subquery.test (`load 10s`, `metric_total 1 2`): stepped subqueries sample each step.
#[test]
fn stepped_subquery_over_selector_matches_upstream() {
    let labels =
        LabelSet::try_from_iter(vec![("__name__".to_string(), "metric_total".to_string())])
            .unwrap();
    let points: Vec<(i64, f64)> = vec![(0, 1.0), (10_000_000_000, 2.0)];
    let mut data = SeriesData::new();
    data.insert(
        "metric_total".into(),
        vec![(crate::ast::shared_labels(labels), points)],
    );
    let sum = |q: &str| {
        let expr = crate::parser::parse_expr_in(q, crate::lang::QueryLanguage::PromQl).unwrap();
        let ctx = EvalContext {
            ts_ns: 10_000_000_000,
            range_ns: 0,
            offset_ns: 0,
            subquery_step_ns: None,
        };
        let v = Evaluator::new(&data).eval(&expr, ctx).unwrap();
        v.series.first().map(|(_, x)| *x).unwrap_or(f64::NAN)
    };
    assert!((sum("sum_over_time(metric_total[50s:10s])") - 3.0).abs() < 1e-9);
    assert!(
        (sum("sum_over_time(metric_total[50s:5s])") - 4.0).abs() < 1e-9,
        "5s step = {}",
        sum("sum_over_time(metric_total[50s:5s])")
    );
}

/// first_over_time returns the earliest sample in the window; last_over_time the latest.
#[test]
fn first_over_time_returns_earliest_sample() {
    let labels =
        LabelSet::try_from_iter(vec![("__name__".to_string(), "metric_total".to_string())])
            .unwrap();
    let points: Vec<(i64, f64)> = vec![(0, 1.0), (10_000_000_000, 2.0), (20_000_000_000, 5.0)];
    let mut data = SeriesData::new();
    data.insert(
        "metric_total".into(),
        vec![(crate::ast::shared_labels(labels), points)],
    );
    let at = |q: &str| {
        let expr = crate::parser::parse_expr_in(q, crate::lang::QueryLanguage::PromQl).unwrap();
        let ctx = EvalContext {
            ts_ns: 20_000_000_000,
            range_ns: 0,
            offset_ns: 0,
            subquery_step_ns: None,
        };
        let v = Evaluator::new(&data).eval(&expr, ctx).unwrap();
        v.series.first().map(|(_, x)| *x).unwrap_or(f64::NAN)
    };
    assert_eq!(at("first_over_time(metric_total[30s])"), 1.0);
    assert_eq!(at("last_over_time(metric_total[30s])"), 5.0);
}

/// Prometheus round: ties round up (toward +Inf), so -0.5 rounds to 0 and 0.5 to 1.
#[test]
fn round_ties_round_up_like_prometheus() {
    let labels = LabelSet::try_from_iter(vec![("__name__".to_string(), "m".to_string())]).unwrap();
    let mut data = SeriesData::new();
    data.insert(
        "m".into(),
        vec![(crate::ast::shared_labels(labels), vec![(0, -0.5)])],
    );
    let r = |q: &str| {
        let expr = crate::parser::parse_expr_in(q, crate::lang::QueryLanguage::PromQl).unwrap();
        let ctx = EvalContext {
            ts_ns: 0,
            range_ns: 0,
            offset_ns: 0,
            subquery_step_ns: None,
        };
        let v = Evaluator::new(&data).eval(&expr, ctx).unwrap();
        v.series.first().map(|(_, x)| *x).unwrap_or(f64::NAN)
    };
    assert_eq!(r("round(m)"), 0.0);
    assert_eq!(r("round(-1 * m)"), 1.0);
}

/// Upstream fill-modifier.test: `fill(0)` fills both sides of a vector match.
#[test]
fn binary_fill_matches_upstream() {
    let mk = |label: &str, v: f64| {
        let labels =
            LabelSet::try_from_iter(vec![("label".to_string(), label.to_string())]).unwrap();
        (crate::ast::shared_labels(labels), vec![(0i64, v)])
    };
    let mut data = SeriesData::new();
    data.insert(
        "left_vector".into(),
        vec![mk("a", 10.0), mk("b", 20.0), mk("c", 30.0)],
    );
    data.insert(
        "right_vector".into(),
        vec![mk("a", 100.0), mk("b", 200.0), mk("d", 400.0)],
    );
    let eval = |q: &str| {
        let expr = crate::parser::parse_expr_in(q, crate::lang::QueryLanguage::PromQl).unwrap();
        let ctx = EvalContext {
            ts_ns: 0,
            range_ns: 0,
            offset_ns: 0,
            subquery_step_ns: None,
        };
        let v = Evaluator::new(&data).eval(&expr, ctx).unwrap();
        let mut out: Vec<(String, f64)> = v
            .series
            .iter()
            .map(|(l, x)| (l.get("label").unwrap_or("").to_string(), *x))
            .collect();
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    };
    assert_eq!(
        eval("left_vector + fill(0) right_vector"),
        vec![
            ("a".into(), 110.0),
            ("b".into(), 220.0),
            ("c".into(), 30.0),
            ("d".into(), 400.0)
        ]
    );
    assert_eq!(
        eval("left_vector + fill_left(0) right_vector"),
        vec![
            ("a".into(), 110.0),
            ("b".into(), 220.0),
            ("d".into(), 400.0)
        ]
    );
}

/// group_left fill: an unmatched "one" series keeps only the match-group labels.
#[test]
fn binary_group_fill_drops_non_matching_one_side_labels() {
    let ls = |pairs: &[(&str, &str)]| {
        let v: Vec<(String, String)> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        crate::ast::shared_labels(LabelSet::try_from_iter(v).unwrap())
    };
    let mut data = SeriesData::new();
    data.insert(
        "requests".into(),
        vec![(
            ls(&[("method", "GET"), ("status", "200")]),
            vec![(0i64, 100.0)],
        )],
    );
    data.insert(
        "limits".into(),
        vec![
            (
                ls(&[("status", "200"), ("team", "a")]),
                vec![(0i64, 1000.0)],
            ),
            (ls(&[("status", "404"), ("team", "b")]), vec![(0i64, 500.0)]),
        ],
    );
    let expr = crate::parser::parse_expr_in(
        "requests + on(status) group_left fill_left(0) limits",
        crate::lang::QueryLanguage::PromQl,
    )
    .unwrap();
    let ctx = EvalContext {
        ts_ns: 0,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let v = Evaluator::new(&data).eval(&expr, ctx).unwrap();
    let mut got: Vec<Vec<(String, String)>> = v
        .series
        .iter()
        .map(|(l, _)| {
            let mut kv: Vec<(String, String)> = l
                .iter()
                .filter(|(k, _)| !k.starts_with('\0'))
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
            kv.sort();
            kv
        })
        .collect();
    got.sort();
    // The 404 series has no requests match: only `status` (the match group) survives.
    assert!(
        got.contains(&vec![("status".to_string(), "404".to_string())]),
        "unmatched one-side series kept non-group labels: {got:?}"
    );
}

/// Instant lookback is left-open for floats and native histograms alike: a sample
/// exactly one lookback (5m) before the evaluation time is stale, one nanosecond newer is not.
#[test]
fn instant_lookback_is_left_open_for_float_and_histogram() {
    const M: i64 = 60_000_000_000;
    let ls = LabelSet::try_from_iter(vec![("service".to_string(), "a".to_string())]).unwrap();
    let hist_at = |ts: i64| crate::ast::HistSample {
        timestamp_ns: ts,
        count: 50.0,
        sum: 150.0,
        boundaries: vec![1.0, 5.0, 10.0],
        counts: vec![10.0, 30.0, 10.0],
        exp: None,
    };
    let ctx = EvalContext {
        ts_ns: 10 * M,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };

    // Float: sample at exactly ts - 5m is stale; one nanosecond newer is selected.
    for (sample_ts, expect_present) in [(5 * M, false), (5 * M + 1, true)] {
        let mut data = SeriesData::new();
        data.insert(
            "fl".into(),
            vec![(
                crate::ast::shared_labels(ls.clone()),
                vec![(sample_ts, 1.0)],
            )],
        );
        let e = crate::parser::parse_expr("fl").unwrap();
        let v = Evaluator::new(&data).eval(&e, ctx).unwrap();
        assert_eq!(
            !v.series.is_empty(),
            expect_present,
            "float sample at {sample_ts}ns"
        );
    }

    // Histogram: the same boundary through the native-histogram instant path.
    for (sample_ts, expect_present) in [(5 * M, false), (5 * M + 1, true)] {
        let mut hist = crate::ast::HistData::new();
        hist.insert(
            "lat".into(),
            vec![(
                crate::ast::shared_labels(ls.clone()),
                vec![hist_at(sample_ts)],
            )],
        );
        let mut data = SeriesData::new();
        data.insert("lat".into(), vec![]);
        let e = crate::parser::parse_expr("histogram_count(lat)").unwrap();
        let v = Evaluator::new(&data)
            .with_hist_data(&hist)
            .eval(&e, ctx)
            .unwrap();
        assert_eq!(
            !v.series.is_empty(),
            expect_present,
            "histogram sample at {sample_ts}ns"
        );
    }
}

/// Upstream at_modifier.test:224: φ = scalar(arg) is evaluated at the step time, while the range
/// is pinned to `@ 2m`. arg is 0 at t=0 (quantile 1), so the step-time φ gives 1, not the pinned 4.
#[test]
fn scalar_phi_is_evaluated_at_the_step_not_the_pinned_at() {
    let mut data = SeriesData::new();
    let lbl =
        |n: &str| LabelSet::try_from_iter(vec![("__name__".to_string(), n.to_string())]).unwrap();
    let arg: Vec<(i64, f64)> = [0.0, 0.5, 1.0, 0.75]
        .iter()
        .enumerate()
        .map(|(i, v)| (i as i64 * 30_000_000_000, *v))
        .collect();
    let metric: Vec<(i64, f64)> = [1.0, 2.0, 3.0, 4.0, 5.0]
        .iter()
        .enumerate()
        .map(|(i, v)| (i as i64 * 30_000_000_000, *v))
        .collect();
    data.insert(
        "arg".into(),
        vec![(crate::ast::shared_labels(lbl("arg")), arg)],
    );
    data.insert(
        "metric".into(),
        vec![(crate::ast::shared_labels(lbl("metric")), metric)],
    );
    let expr = crate::parser::parse_expr_in(
        "quantile_over_time(scalar(arg), metric[2m1s] @ 2m)",
        crate::lang::QueryLanguage::PromQl,
    )
    .unwrap();
    let ctx = EvalContext {
        ts_ns: 0,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let v = Evaluator::new(&data).eval(&expr, ctx).unwrap();
    assert_eq!(v.series.len(), 1);
    assert!(
        (v.series[0].1 - 1.0).abs() < 1e-9,
        "phi must use the step time: got {}",
        v.series[0].1
    );
}

/// A computed scalar parameter must be evaluated, not read as a literal with a silent default:
/// `predict_linear(x[1m], 2*30)` is the same prediction as the literal horizon 60.
#[test]
fn computed_scalar_params_match_their_literal_values() {
    let t = 95_000_000_000;
    // predict_linear: a computed horizon equals its literal form.
    let literal = scalar("predict_linear(requests[1m], 60)", t);
    let computed = scalar("predict_linear(requests[1m], 2*30)", t);
    assert!(
        (computed - literal).abs() < 1e-9,
        "computed {computed} != literal {literal}"
    );
    // double_exponential_smoothing: a computed factor equals its literal, and the factors matter.
    // `requests` is linear, so smoothing is insensitive to its factors there; use a series that
    // bends so the output depends on sf and tf.
    let mut data = SeriesData::new();
    let lbl = LabelSet::try_from_iter(vec![("__name__".to_string(), "bent".to_string())]).unwrap();
    let vals = [1.0, 2.0, 4.0, 8.0, 3.0, 9.0, 2.0, 7.0];
    let pts: Vec<(i64, f64)> = vals
        .iter()
        .enumerate()
        .map(|(i, v)| (i as i64 * 10_000_000_000, *v))
        .collect();
    data.insert("bent".into(), vec![(crate::ast::shared_labels(lbl), pts)]);
    let des = |q: &str| {
        // holt_winters is a ParQL extension; the DES name is valid in both modes.
        let lang = if q.starts_with("holt_winters") {
            crate::lang::QueryLanguage::ParQl
        } else {
            crate::lang::QueryLanguage::PromQl
        };
        let expr = crate::parser::parse_expr_in(q, lang).unwrap();
        let ctx = EvalContext {
            ts_ns: 70_000_000_000,
            range_ns: 0,
            offset_ns: 0,
            subquery_step_ns: None,
        };
        Evaluator::new(&data).eval(&expr, ctx).unwrap().series[0].1
    };
    let des_literal = des("double_exponential_smoothing(bent[1m], 0.5, 0.2)");
    let des_default_like = des("double_exponential_smoothing(bent[1m], 0.1, 0.3)");
    assert_ne!(
        des_literal, des_default_like,
        "factors must change the output on this series"
    );
    let des_computed = des("double_exponential_smoothing(bent[1m], 1/2, 0.1*2)");
    assert!(
        (des_computed - des_literal).abs() < 1e-9,
        "des computed {des_computed} != literal {des_literal}"
    );
    // holt_winters is the ParQL alias of the same function and must read its factors too.
    let hw = des("holt_winters(bent[1m], 0.5, 0.2)");
    assert!(
        (hw - des_literal).abs() < 1e-9,
        "holt_winters {hw} != DES {des_literal}"
    );
}

/// A stale marker (Prometheus `StaleNaN`) as the latest sample ends the series: no point at or
/// after it, while a real sample at the same step is selected.
#[test]
fn stale_marker_ends_instant_series() {
    const M: i64 = 60_000_000_000;
    let ls = LabelSet::try_from_iter(vec![("service".to_string(), "a".to_string())]).unwrap();
    let stale = f64::from_bits(0x7ff0_0000_0000_0002);
    let ctx = EvalContext {
        ts_ns: 10 * M,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let eval_with = |points: Vec<(i64, f64)>| {
        let mut data = SeriesData::new();
        data.insert(
            "g".into(),
            vec![(crate::ast::shared_labels(ls.clone()), points)],
        );
        let e = crate::parser::parse_expr("g").unwrap();
        Evaluator::new(&data).eval(&e, ctx).unwrap()
    };
    // Real sample at 8m, stale marker at 9m: the stale marker is the latest, so no point.
    let v = eval_with(vec![(8 * M, 1.0), (9 * M, stale)]);
    assert!(
        v.series.is_empty(),
        "stale marker must end the series, got {:?}",
        v.series
    );
    // Real sample at 9m (no marker): selected.
    let v = eval_with(vec![(8 * M, 1.0), (9 * M, 2.0)]);
    assert_eq!(v.series.len(), 1);
    assert_eq!(v.series[0].1, 2.0);
    // An ordinary NaN (not the marker bits) is a real value: selected. Pins the bit-exact compare.
    let v = eval_with(vec![(8 * M, 1.0), (9 * M, f64::NAN)]);
    assert_eq!(v.series.len(), 1, "ordinary NaN must not end the series");
    assert!(v.series[0].1.is_nan());
}

/// A stale marker inside a range window is not a sample: `count_over_time` over a window holding
/// one real sample and one marker counts 1, and a window of only a marker yields no series.
#[test]
fn stale_marker_is_excluded_from_range_windows() {
    const M: i64 = 60_000_000_000;
    let ls = LabelSet::try_from_iter(vec![("service".to_string(), "a".to_string())]).unwrap();
    let stale = f64::from_bits(0x7ff0_0000_0000_0002);
    let ctx = EvalContext {
        ts_ns: 10 * M,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let count = |points: Vec<(i64, f64)>| {
        let mut data = SeriesData::new();
        data.insert(
            "g".into(),
            vec![(crate::ast::shared_labels(ls.clone()), points)],
        );
        let e = crate::parser::parse_expr("count_over_time(g[5m])").unwrap();
        Evaluator::new(&data).eval(&e, ctx).unwrap()
    };
    let v = count(vec![(7 * M, 1.0), (9 * M, stale)]);
    assert_eq!(v.series.len(), 1);
    assert_eq!(v.series[0].1, 1.0, "marker must not count as a sample");
    let v = count(vec![(9 * M, stale)]);
    assert!(
        v.series.is_empty(),
        "a window of only a marker has no series"
    );
}

/// staleness.test: samples 0=0, 10=1, 20=stale, 30=2. At 329s the newest sample in the 5m
/// lookback is the live one at 30s (299s earlier, inside the window), so the series is present.
#[test]
fn instant_selector_sees_live_sample_before_stale_marker() {
    const S: i64 = 1_000_000_000;
    let ls = LabelSet::try_from_iter(vec![("__name__".to_string(), "metric".to_string())]).unwrap();
    let stale = f64::from_bits(0x7ff0_0000_0000_0002);
    let mut data = SeriesData::new();
    data.insert(
        "metric".into(),
        vec![(
            crate::ast::shared_labels(ls),
            vec![(0, 0.0), (10 * S, 1.0), (20 * S, stale), (30 * S, 2.0)],
        )],
    );
    let e = crate::parser::parse_expr("metric").unwrap();
    let ctx = EvalContext {
        ts_ns: 329 * S,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let v = Evaluator::new(&data).eval(&e, ctx).unwrap();
    assert_eq!(v.series.len(), 1, "live sample at 30s must keep the series");
    assert_eq!(v.series[0].1, 2.0);
}

/// Registry entries that have no evaluator arm yet, each with its Prometheus function-table citation
/// in functions.go. The dispatch test fails if a listed name gains an arm, so the list shrinks as
/// arms land and never needs a count here.
const KNOWN_MISSING: &[&str] = &[];

/// Builds a valid call for one registry entry from its own argument spec, so no name is hand-written.
fn call_from_spec(f: &crate::lang::spec::FunctionSpec) -> String {
    use crate::lang::spec::Arg;
    let args: Vec<&str> = f
        .args
        .iter()
        .map(|a| match a {
            Arg::Matrix => "requests[1m]",
            Arg::Vector => "requests",
            Arg::Scalar => "1",
            Arg::String => "\"a\"",
        })
        .collect();
    format!("{}({})", f.name, args.join(", "))
}

/// Every registry entry must dispatch to an evaluator arm: each call built from its argument spec
/// either evaluates or fails with a missing-arm error, and only the names in `KNOWN_MISSING` may
/// fail that way. The test also asserts `owner == RangeFn` exactly when the args include `Matrix`,
/// the rule `range_fn_args` dispatches by, so a flipped `owner` fails here. The evaluator itself
/// still never reads `owner`; dispatch uses argument shape and the name `match`.
#[test]
fn every_registry_owner_dispatches_to_its_evaluator() {
    use crate::lang::{generated::FUNCTIONS, spec::Owner};
    let data = mk_data();
    let ev = Evaluator::new(&data);
    let ctx = EvalContext {
        ts_ns: 90_000_000_000,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let mut unexpected = Vec::new();
    let mut now_implemented = Vec::new();
    let mut checked = 0usize;
    for f in FUNCTIONS {
        // Routing is decided by argument shape (`range_fn_args`): a Matrix argument reaches the
        // range path. So `owner` must agree with the shape for every entry, or the field lies.
        let takes_matrix = f.args.contains(&crate::lang::spec::Arg::Matrix);
        if (f.owner == crate::lang::spec::Owner::RangeFn) != takes_matrix {
            unexpected.push(format!(
                "{} owner {:?} disagrees with its argument shape (Matrix: {takes_matrix})",
                f.name, f.owner
            ));
        }
        let q = call_from_spec(f);
        let Ok(expr) = crate::parser::parse_expr_in(&q, crate::lang::QueryLanguage::ParQl) else {
            unexpected.push(format!("{q}: parse failed"));
            continue;
        };
        let forbidden = match f.owner {
            Owner::RangeFn => "unknown function",
            Owner::Calls => "unsupported range function",
        };
        let msg = match ev.eval(&expr, ctx) {
            Ok(_) => String::new(),
            Err(e) => e.to_string(),
        };
        let missing =
            msg.contains("unknown function") || msg.contains("unsupported range function");
        let listed = KNOWN_MISSING.contains(&f.name);
        if msg.contains(forbidden) {
            unexpected.push(format!(
                "{} ({:?}) hit the wrong dispatch: {msg}",
                f.name, f.owner
            ));
        } else if missing && !listed {
            unexpected.push(format!(
                "{} ({:?}) has no arm and is not in KNOWN_MISSING: {msg}",
                f.name, f.owner
            ));
        } else if !missing && listed {
            now_implemented.push(f.name);
        }
        checked += 1;
    }
    assert!(checked > 0, "no registry entry was dispatch-checked");
    assert!(
        unexpected.is_empty(),
        "owner dispatch failures: {unexpected:#?}"
    );
    assert!(
        now_implemented.is_empty(),
        "KNOWN_MISSING entries now dispatch; remove them from the list: {now_implemented:?}"
    );
}

/// `start_timestamp` returns the empty result Prometheus gives with start timestamps off. A string
/// argument is still evaluated, so it is an error rather than an empty result.
#[test]
fn start_timestamp_is_empty_and_rejects_bad_arguments() {
    let v = eval_query("start_timestamp(requests)", 90_000_000_000);
    assert!(
        v.series.is_empty(),
        "start_timestamp must be empty, got {:?}",
        v.series
    );
    let data = mk_data();
    let ctx = EvalContext {
        ts_ns: 90_000_000_000,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let expr =
        crate::parser::parse_expr_in("start_timestamp(\"a\")", crate::lang::QueryLanguage::ParQl);
    let errored = match expr {
        Ok(e) => Evaluator::new(&data).eval(&e, ctx).is_err(),
        Err(_) => true,
    };
    assert!(
        errored,
        "start_timestamp(\"a\") must be an error, not an empty result"
    );
}

/// `ts_of_*_over_time` return the timestamp (seconds) of the chosen sample. max/min keep the last
/// tied sample (`>=` / `<=` replace), matching compareOverTime (functions.go:1730-1760).
#[test]
fn ts_of_over_time_returns_the_chosen_sample_timestamp() {
    const S: i64 = 1_000_000_000;
    let ls = LabelSet::try_from_iter(vec![("service".to_string(), "a".to_string())]).unwrap();
    // Values at t=1s,2s,3s,4s: 5, 9, 9, 2. Max ties at 2s and 3s; the last tie (3s) wins.
    let mut data = SeriesData::new();
    data.insert(
        "g".into(),
        vec![(
            crate::ast::shared_labels(ls),
            vec![(S, 5.0), (2 * S, 9.0), (3 * S, 9.0), (4 * S, 2.0)],
        )],
    );
    let ctx = EvalContext {
        ts_ns: 5 * S,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let at = |q: &str| {
        let e = crate::parser::parse_expr(q).unwrap();
        Evaluator::new(&data).eval(&e, ctx).unwrap().series[0].1
    };
    assert_eq!(at("ts_of_first_over_time(g[10s])"), 1.0);
    assert_eq!(at("ts_of_last_over_time(g[10s])"), 4.0);
    assert_eq!(at("ts_of_max_over_time(g[10s])"), 3.0, "last tied max wins");
    assert_eq!(at("ts_of_min_over_time(g[10s])"), 4.0);
}

/// A NaN running max/min is replaced by the next sample (compareOverTime, functions.go:1749-1757),
/// so a window starting with NaN reports the timestamp of the first non-NaN extreme.
#[test]
fn ts_of_max_min_replace_a_nan_seed() {
    const S: i64 = 1_000_000_000;
    let ls = LabelSet::try_from_iter(vec![("service".to_string(), "a".to_string())]).unwrap();
    let mut data = SeriesData::new();
    data.insert(
        "g".into(),
        vec![(
            crate::ast::shared_labels(ls),
            vec![(S, f64::NAN), (2 * S, 4.0), (3 * S, 7.0)],
        )],
    );
    let ctx = EvalContext {
        ts_ns: 5 * S,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let at = |q: &str| {
        let e = crate::parser::parse_expr(q).unwrap();
        Evaluator::new(&data).eval(&e, ctx).unwrap().series[0].1
    };
    assert_eq!(
        at("ts_of_max_over_time(g[10s])"),
        3.0,
        "7 replaces the NaN seed and is the max"
    );
    assert_eq!(
        at("ts_of_min_over_time(g[10s])"),
        2.0,
        "4 replaces the NaN seed and is the min"
    );
}

/// `integral` over [(0s,1),(1s,3),(3s,NaN),(4s,5)]: left 1·1+3·2+0·1 = 7, right 3·1+0·2+5·1 = 8,
/// trapezoid (1+3)/2·1+(3+0)/2·2+(0+5)/2·1 = 7.5. NaN is zero. An invalid strategy falls back to
/// trapezoidal (7.5), as Prometheus does (functions.go:1885-1886; the warning has no channel here).
#[test]
fn integral_applies_each_quadrature_rule() {
    const S: i64 = 1_000_000_000;
    let ls = LabelSet::try_from_iter(vec![("service".to_string(), "a".to_string())]).unwrap();
    let mut data = SeriesData::new();
    data.insert(
        "g".into(),
        vec![(
            crate::ast::shared_labels(ls),
            vec![(0, 1.0), (S, 3.0), (3 * S, f64::NAN), (4 * S, 5.0)],
        )],
    );
    let ctx = EvalContext {
        ts_ns: 4 * S,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let at = |q: &str| {
        let e = crate::parser::parse_expr(q).unwrap();
        Evaluator::new(&data).eval(&e, ctx).unwrap().series[0].1
    };
    let close = |got: f64, want: f64| (got - want).abs() < 1e-9;
    assert!(close(at("integral(g[10s], 0)"), 7.0), "left point");
    assert!(close(at("integral(g[10s], 1)"), 8.0), "right point");
    assert!(close(at("integral(g[10s], 2)"), 7.5), "trapezoidal");
    assert!(close(at("integral(g[10s])"), 7.5), "default is trapezoidal");
    assert!(
        close(at("integral(g[10s], 7)"), 7.5),
        "out-of-range strategy falls back"
    );
    assert!(
        close(at("integral(g[10s], 0.5)"), 7.5),
        "non-integer strategy falls back"
    );
}

/// `max_of`/`min_of` take two scalars and return their max or min (functions.go:2144-2151). Go's
/// math.Max/Min propagate NaN, so a NaN operand gives NaN; Rust's f64::max would ignore it.
#[test]
fn max_of_min_of_return_the_extreme_and_propagate_nan() {
    let data = SeriesData::new();
    let ctx = EvalContext {
        ts_ns: 0,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let at = |q: &str| {
        let e = crate::parser::parse_expr_in(q, crate::lang::QueryLanguage::ParQl).unwrap();
        Evaluator::new(&data).eval(&e, ctx).unwrap().series[0].1
    };
    assert_eq!(at("max_of(2, 7)"), 7.0);
    assert_eq!(at("min_of(2, 7)"), 2.0);
    assert!(
        at("max_of(2, 0/0)").is_nan(),
        "NaN operand gives NaN, as Go's math.Max"
    );
    assert!(
        at("min_of(0/0, 2)").is_nan(),
        "NaN operand gives NaN, as Go's math.Min"
    );
}

/// `histogram_quantiles(v, label, φ…)` yields one series per (group, φ). Each carries the formatted
/// φ under `label` (labels.FormatOpenMetricsFloat: "0.9", "1.0", "0.0"), and `__name__` is dropped.
#[test]
fn histogram_quantiles_adds_one_series_per_phi_with_formatted_label() {
    let mut data = SeriesData::new();
    for (le, count) in [
        (0.1, 10.0),
        (1.0, 50.0),
        (10.0, 90.0),
        (f64::INFINITY, 100.0),
    ] {
        let l = LabelSet::try_from_iter(vec![
            ("le".to_string(), le.to_string()),
            ("route".to_string(), "r".to_string()),
        ])
        .unwrap();
        data.entry("latency_bucket".into()).or_default().push((
            crate::ast::shared_labels(l),
            vec![(0, count), (100_000_000_000, count)],
        ));
    }
    let ctx = EvalContext {
        ts_ns: 100_000_000_000,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let ev = Evaluator::new(&data);
    let run = |q: &str| {
        let e = crate::parser::parse_expr_in(q, crate::lang::QueryLanguage::ParQl).unwrap();
        ev.eval(&e, ctx).unwrap()
    };
    // φ = 1 is where the `.0` rule matters: FormatOpenMetricsFloat gives "1.0", not "1".
    let at_one = run(r#"histogram_quantiles(sum by (le, route) (latency_bucket), "quantile", 1)"#);
    assert_eq!(at_one.series[0].0.get("quantile"), Some("1.0"));
    let one = run(r#"histogram_quantiles(sum by (le, route) (latency_bucket), "quantile", 0.9)"#);
    assert_eq!(one.series.len(), 1);
    let labels = &one.series[0].0;
    assert_eq!(labels.get("quantile"), Some("0.9"));
    assert_eq!(labels.get("route"), Some("r"));
    assert!(
        labels.get("__name__").is_none(),
        "histogram_quantiles drops __name__"
    );

    let two =
        run(r#"histogram_quantiles(sum by (le, route) (latency_bucket), "quantile", 0.5, 0.9)"#);
    assert_eq!(two.series.len(), 2, "two phi values, two series");
    let phis: Vec<&str> = two
        .series
        .iter()
        .map(|(l, _)| l.get("quantile").unwrap())
        .collect();
    assert!(phis.contains(&"0.5") && phis.contains(&"0.9"), "{phis:?}");
}

/// FormatOpenMetricsFloat (model/labels/float.go:35): `.0` is appended when there is no `.` or `e`,
/// and the specials use their names.
#[test]
fn format_openmetrics_float_matches_prometheus() {
    assert_eq!(super::calls::format_openmetrics_float(0.5), "0.5");
    assert_eq!(super::calls::format_openmetrics_float(2.0), "2.0");
    assert_eq!(
        super::calls::format_openmetrics_float(0.00001),
        "1e-05",
        "exp < -4 uses exponent form"
    );
    // Go's shortest 'g' switches at exp >= 6 (eprec = 6), checked with strconv.FormatFloat:
    assert_eq!(super::calls::format_openmetrics_float(1_000_000.0), "1e+06");
    assert_eq!(
        super::calls::format_openmetrics_float(123_456.0),
        "123456.0"
    );
    // 8 digits, exp 7: a fixed threshold of 6 gives exponent form; max(digits, 6) would not.
    assert_eq!(
        super::calls::format_openmetrics_float(12_345_678.0),
        "1.2345678e+07"
    );
    assert_eq!(super::calls::format_openmetrics_float(1.0), "1.0");
    assert_eq!(super::calls::format_openmetrics_float(0.0), "0.0");
    assert_eq!(super::calls::format_openmetrics_float(0.9), "0.9");
    assert_eq!(super::calls::format_openmetrics_float(-1.0), "-1.0");
    assert_eq!(
        super::calls::format_openmetrics_float(f64::INFINITY),
        "+Inf"
    );
    assert_eq!(super::calls::format_openmetrics_float(f64::NAN), "NaN");
}

/// `histogram_quantiles` reads native OTLP histograms the way `histogram_quantile` does (the same
/// native-first helper), so on the same native histogram both give the same value, and the
/// histogram_quantiles result also carries the formatted phi label.
#[test]
fn histogram_quantiles_reads_native_histograms_like_histogram_quantile() {
    let mk_hist = |ts: i64| crate::ast::HistSample {
        timestamp_ns: ts,
        count: 50.0,
        sum: 150.0,
        boundaries: vec![1.0, 5.0, 10.0],
        counts: vec![10.0, 30.0, 10.0],
        exp: None,
    };
    let mut hist = crate::ast::HistData::new();
    let ls = LabelSet::try_from_iter(vec![("service".to_string(), "a".to_string())]).unwrap();
    hist.insert(
        "lat".into(),
        vec![(crate::ast::shared_labels(ls), vec![mk_hist(95_000_000_000)])],
    );
    let mut data = SeriesData::new();
    data.insert("lat".into(), vec![]);
    let ev = Evaluator::new(&data).with_hist_data(&hist);
    let ctx = EvalContext {
        ts_ns: 95_000_000_000,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let quantile = {
        let e = crate::parser::parse_expr("histogram_quantile(0.5, lat)").unwrap();
        ev.eval(&e, ctx).unwrap().series[0].1
    };
    let e = crate::parser::parse_expr_in(
        r#"histogram_quantiles(lat, "q", 0.5)"#,
        crate::lang::QueryLanguage::ParQl,
    )
    .unwrap();
    let v = ev.eval(&e, ctx).unwrap();
    assert_eq!(v.series.len(), 1, "one native series for one phi");
    assert!(
        (v.series[0].1 - quantile).abs() < 1e-9,
        "same value as histogram_quantile"
    );
    assert_eq!(v.series[0].0.get("q"), Some("0.5"));
    // phi = 1 on the native path: the formatter gives "1.0", not "1".
    let e = crate::parser::parse_expr_in(
        r#"histogram_quantiles(lat, "q", 1)"#,
        crate::lang::QueryLanguage::ParQl,
    )
    .unwrap();
    let at_one = ev.eval(&e, ctx).unwrap();
    assert_eq!(
        at_one.series[0].0.get("q"),
        Some("1.0"),
        "native label uses the formatter"
    );
}

/// Edge for the `series` endpoint: a series whose only sample in the window is a stale marker. Prometheus
/// `series` lists a series with any sample in the window; the range-window path drops a window that
/// holds only markers. This pins the current behaviour so the gap is visible, not assumed.
#[test]
fn stale_only_series_has_no_range_window() {
    const M: i64 = 60_000_000_000;
    let ls = LabelSet::try_from_iter(vec![("service".to_string(), "a".to_string())]).unwrap();
    let stale = f64::from_bits(0x7ff0_0000_0000_0002);
    let mut data = SeriesData::new();
    data.insert(
        "g".into(),
        vec![(crate::ast::shared_labels(ls), vec![(9 * M, stale)])],
    );
    let ctx = EvalContext {
        ts_ns: 10 * M,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let e = crate::parser::parse_expr("count_over_time(g[5m])").unwrap();
    let v = Evaluator::new(&data).eval(&e, ctx).unwrap();
    assert!(
        v.series.is_empty(),
        "a window holding only a stale marker yields no series (documented gap vs Prometheus series)"
    );
}

/// A nameless selector (`{__name__=~"cpu|mem"}`) yields one series per matching metric, each carrying
/// its stored `__name__`. The series endpoint relies on this instead of rebuilding the name.
#[test]
fn nameless_regex_selector_keeps_each_metrics_name() {
    const S: i64 = 1_000_000_000;
    let ls = LabelSet::try_from_iter(vec![("host".to_string(), "a".to_string())]).unwrap();
    let mut data = SeriesData::new();
    for name in ["cpu", "mem"] {
        data.insert(
            name.into(),
            vec![(crate::ast::shared_labels(ls.clone()), vec![(S, 1.0)])],
        );
    }
    let ctx = EvalContext {
        ts_ns: 2 * S,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let e = crate::parser::parse_expr_in(
        r#"last_over_time({__name__=~"cpu|mem"}[10s])"#,
        crate::lang::QueryLanguage::PromQl,
    )
    .unwrap();
    let v = Evaluator::new(&data).eval(&e, ctx).unwrap();
    let mut names: Vec<&str> = v
        .series
        .iter()
        .map(|(l, _)| l.get("__name__").unwrap())
        .collect();
    names.sort();
    assert_eq!(names, ["cpu", "mem"], "each metric keeps its own name");
}

#[test]
fn unary_minus_negates_and_plus_is_identity() {
    // Samples at ts=20s are the counter values 2 for both series.
    let neg = eval_query("-requests", 20_000_000_000);
    let pos = eval_query("+requests", 20_000_000_000);
    let plain = eval_query("requests", 20_000_000_000);
    assert_eq!(neg.series.len(), 2);
    for ((_, n), ((_, p), (_, q))) in neg
        .series
        .iter()
        .zip(pos.series.iter().zip(plain.series.iter()))
    {
        assert_eq!(*n, -q);
        assert_eq!(*p, *q);
    }
}

#[test]
fn negative_literal_is_a_scalar_operand() {
    // requests{service=a} = 2 at ts=20s, requests{service=b} = 2; `* -1` must scale both.
    let neg = eval_query("requests * -1", 20_000_000_000);
    assert_eq!(neg.series.len(), 2, "scalar rhs must keep every series");
    for (_, v) in &neg.series {
        assert_eq!(*v, -2.0);
    }
    // `> -1` keeps every series whose value exceeds -1.
    let gt = eval_query("requests > -1", 20_000_000_000);
    assert_eq!(
        gt.series.len(),
        2,
        "scalar rhs in a comparison must not empty the result"
    );
}

#[test]
fn negative_literal_is_a_valid_agg_param() {
    let ev = eval_query("quantile(-0.5, requests)", 20_000_000_000);
    assert_eq!(ev.series.len(), 1);
}

#[test]
fn unary_minus_binds_looser_than_power() {
    // Pinned grammar: `-2 ^ 2` is `-(2 ^ 2)`, not `(-2) ^ 2`.
    assert_eq!(scalar("-2 ^ 2", 0), -4.0);
    assert_eq!(scalar("(-2) ^ 2", 0), 4.0);
}

#[test]
fn unary_minus_on_a_vector_applies_after_power() {
    let neg = eval_query("-requests ^ 2", 20_000_000_000);
    let pow = eval_query("-(requests ^ 2)", 20_000_000_000);
    assert_eq!(neg.series.len(), pow.series.len());
    for ((_, a), (_, b)) in neg.series.iter().zip(pow.series.iter()) {
        assert_eq!(*a, *b);
    }
}

/// `x[1m:]` is a subquery with the default 1m step, not a plain `x[1m]` range: over a series
/// sampled every 15s it must match the explicit `x[1m:1m]` form and differ from the raw range.
#[test]
fn subquery_with_omitted_step_uses_the_default_step() {
    let labels = LabelSet::try_from_iter(vec![("__name__".to_string(), "x".to_string())]).unwrap();
    let points: Vec<(i64, f64)> = (0..=8).map(|i| (i * 15_000_000_000, i as f64)).collect();
    let mut data = SeriesData::new();
    data.insert(
        "x".into(),
        vec![(crate::ast::shared_labels(labels), points)],
    );
    let eval_at = |q: &str| {
        let expr = crate::parser::parse_expr_in(q, crate::lang::QueryLanguage::PromQl).unwrap();
        let ctx = EvalContext {
            ts_ns: 120_000_000_000,
            range_ns: 0,
            offset_ns: 0,
            subquery_step_ns: None,
        };
        let v = Evaluator::new(&data).eval(&expr, ctx).unwrap();
        v.series.first().map(|(_, x)| *x).unwrap_or(f64::NAN)
    };
    let omitted = eval_at("count_over_time(x[1m:])");
    let explicit = eval_at("count_over_time(x[1m:1m])");
    let raw = eval_at("count_over_time(x[1m])");
    assert_eq!(
        omitted, 1.0,
        "x[1m:] aligns to 1m: only t=120s is inside the 1m window"
    );
    assert_eq!(
        eval_at("count_over_time(x[2m:])"),
        2.0,
        "x[2m:] aligns to 1m: t=60s and t=120s"
    );
    assert_eq!(omitted, explicit, "x[1m:] must equal x[1m:1m]");
    assert_ne!(omitted, raw, "x[1m:] must not be a plain range");
}

// ─────────────────────────────────────────────────────────────────────
// info(): pinned to info.test:75, :79, :116 and :244.
// ─────────────────────────────────────────────────────────────────────

fn info_labels(pairs: &[(&str, &str)]) -> std::sync::Arc<LabelSet> {
    crate::ast::shared_labels(
        LabelSet::try_from_iter(pairs.iter().map(|(k, v)| (k.to_string(), v.to_string()))).unwrap(),
    )
}

/// One info series: metric name, its labels, and the sample value.
type InfoSeries<'a> = (&'a str, Vec<(&'a str, &'a str)>, f64);

fn info_data(series: Vec<InfoSeries<'_>>) -> SeriesData {
    // One series per (name, labels) with a sample at t=0, so the lookback finds it.
    let mut data = SeriesData::new();
    for (name, pairs, value) in series {
        // Stored labels carry no __name__ (the store keys by metric name); selectors stamp it on read.
        data.entry(name.to_string())
            .or_default()
            .push((info_labels(&pairs), vec![(0, value)]));
    }
    data
}

fn eval_info_at(data: &SeriesData, q: &str, ts: i64) -> Vec<(String, String)> {
    let expr = crate::parser::parse_expr_in(q, crate::lang::QueryLanguage::PromQl).unwrap();
    let ev = Evaluator::new(data);
    let ctx = EvalContext {
        ts_ns: ts,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let v = ev.eval(&expr, ctx).unwrap();
    let mut labels: Vec<(String, String)> = v
        .series
        .first()
        .map(|(l, _)| {
            l.iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        })
        .unwrap_or_default();
    labels.sort();
    labels
}

fn pairs(v: &[(&str, &str)]) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = v
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    out.sort();
    out
}

#[test]
fn info_regex_name_merges_every_matching_info_metric() {
    // info.test:75: __name__=~".+_info" enriches from build_info AND target_info.
    let data = info_data(vec![
        (
            "metric",
            vec![("instance", "a"), ("job", "1"), ("label", "value")],
            0.0,
        ),
        (
            "build_info",
            vec![("instance", "a"), ("job", "1"), ("build_data", "build")],
            1.0,
        ),
        (
            "target_info",
            vec![
                ("instance", "a"),
                ("job", "1"),
                ("data", "info"),
                ("another_data", "another info"),
            ],
            1.0,
        ),
    ]);
    let got = eval_info_at(&data, r#"info(metric, {__name__=~".+_info"})"#, 0);
    assert_eq!(
        got,
        pairs(&[
            ("__name__", "metric"),
            ("another_data", "another info"),
            ("build_data", "build"),
            ("data", "info"),
            ("instance", "a"),
            ("job", "1"),
            ("label", "value"),
        ])
    );
}

#[test]
fn info_metrics_are_not_enriched_as_base_series() {
    // info.test:79: a base series whose name matches the info matchers is returned unchanged.
    let data = info_data(vec![
        (
            "build_info",
            vec![("instance", "a"), ("job", "1"), ("build_data", "build")],
            1.0,
        ),
        (
            "target_info",
            vec![
                ("instance", "a"),
                ("job", "1"),
                ("another_data", "another info"),
            ],
            1.0,
        ),
    ]);
    let got = eval_info_at(
        &data,
        r#"info(build_info, {__name__=~".+_info", another_data=~".+"})"#,
        0,
    );
    assert_eq!(
        got,
        pairs(&[
            ("__name__", "build_info"),
            ("build_data", "build"),
            ("instance", "a"),
            ("job", "1")
        ])
    );
}

#[test]
fn info_keeps_the_base_metric_name() {
    // info.test:116: the base series keeps its own __name__ while it gains info data labels.
    let data = info_data(vec![
        (
            "websvc_stuff_info",
            vec![("instance", "a"), ("job", "1"), ("build_data", "build")],
            2.0,
        ),
        (
            "target_info",
            vec![("instance", "a"), ("job", "1"), ("data", "info")],
            1.0,
        ),
    ]);
    let got = eval_info_at(
        &data,
        r#"info({__name__=~"websvc_.+"}, {__name__=~".+_info"})"#,
        0,
    );
    assert!(
        got.contains(&("__name__".to_string(), "websvc_stuff_info".to_string())),
        "{got:?}"
    );
}

#[test]
fn info_at_modifier_pins_the_info_lookup_time() {
    // info.test:244: info(metric @ 0) enriches as of t=0 at every evaluation time.
    let mut data = info_data(vec![("metric", vec![("instance", "a"), ("job", "1")], 1.0)]);
    // The info series changes version after t=0; a lookup at t=600s must still see the t=0 value.
    data.insert(
        "target_info".into(),
        vec![(
            info_labels(&[
                ("__name__", "target_info"),
                ("instance", "a"),
                ("job", "1"),
                ("version", "v1"),
            ]),
            vec![(0, 1.0)],
        )],
    );
    let got = eval_info_at(&data, "info(metric @ 0)", 600_000_000_000);
    assert!(
        got.contains(&("version".to_string(), "v1".to_string())),
        "{got:?}"
    );
}

#[test]
fn info_regex_base_keeps_stamped_name() {
    // info.test:116: a regex-selected base must carry its own __name__ out of info().
    let data = info_data(vec![
        (
            "websvc_stuff_info",
            vec![("instance", "a"), ("job", "1"), ("build_data", "build")],
            2.0,
        ),
        (
            "target_info",
            vec![("instance", "a"), ("job", "1"), ("data", "info")],
            1.0,
        ),
    ]);
    let got = eval_info_at(
        &data,
        r#"info({__name__=~"websvc_.+"}, {__name__=~".+_info", __name__!~"websvc_.+"})"#,
        0,
    );
    assert!(
        got.contains(&("__name__".to_string(), "websvc_stuff_info".to_string())),
        "{got:?}"
    );
}

/// aggregators.test: summing 2, 8, 1e100 and -1e100 gives 10. A plain running sum loses the 2 and
/// 8 to the 1e100 magnitude; compensated summation keeps them.
#[test]
fn sum_keeps_small_values_next_to_huge_ones() {
    const S: i64 = 1_000_000_000;
    let mut data = SeriesData::new();
    let values = [2.0, 8.0, 1e100, -1e100];
    let series = values
        .iter()
        .enumerate()
        .map(|(i, v)| {
            let ls = LabelSet::try_from_iter(vec![
                ("__name__".to_string(), "data".to_string()),
                ("point".to_string(), i.to_string()),
            ])
            .unwrap();
            (crate::ast::shared_labels(ls), vec![(0, *v)])
        })
        .collect();
    data.insert("data".into(), series);
    let e = crate::parser::parse_expr("sum(data)").unwrap();
    let ctx = EvalContext {
        ts_ns: S,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let v = Evaluator::new(&data).eval(&e, ctx).unwrap();
    assert_eq!(v.series.len(), 1);
    assert_eq!(v.series[0].1, 10.0);
}

/// Prometheus min/max start from the first sample and replace a NaN running value, so a group of
/// only NaN returns NaN, not an infinity from a NaN-skipping fold.
#[test]
fn min_and_max_of_all_nan_group_is_nan() {
    const S: i64 = 1_000_000_000;
    let mut data = SeriesData::new();
    let series = (0..2)
        .map(|i| {
            let ls = LabelSet::try_from_iter(vec![
                ("__name__".to_string(), "data".to_string()),
                ("point".to_string(), i.to_string()),
            ])
            .unwrap();
            (crate::ast::shared_labels(ls), vec![(0, f64::NAN)])
        })
        .collect();
    data.insert("data".into(), series);
    let ctx = EvalContext {
        ts_ns: S,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    for q in ["min(data)", "max(data)"] {
        let e = crate::parser::parse_expr(q).unwrap();
        let v = Evaluator::new(&data).eval(&e, ctx).unwrap();
        assert_eq!(v.series.len(), 1, "{q}");
        assert!(v.series[0].1.is_nan(), "{q} returned {}", v.series[0].1);
    }
}

/// functions.test:108: a NaN-to-NaN step is not a change (Prometheus funcChanges), but a value
/// moving from 0 to NaN and back is two changes.
#[test]
fn changes_ignores_nan_to_nan_steps() {
    const M: i64 = 60_000_000_000;
    let mut data = SeriesData::new();
    let mk = |a: &str, points: Vec<(i64, f64)>| {
        let ls = LabelSet::try_from_iter(vec![
            ("__name__".to_string(), "x".to_string()),
            ("a".to_string(), a.to_string()),
        ])
        .unwrap();
        (crate::ast::shared_labels(ls), points)
    };
    let nan = f64::NAN;
    data.insert(
        "x".into(),
        vec![
            mk("b", vec![(0, nan), (5 * M, nan), (10 * M, nan)]),
            mk("c", vec![(0, 0.0), (5 * M, nan), (10 * M, 0.0)]),
        ],
    );
    let e = crate::parser::parse_expr("changes(x[20m])").unwrap();
    let ctx = EvalContext {
        ts_ns: 15 * M,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let v = Evaluator::new(&data).eval(&e, ctx).unwrap();
    let by_a = |a: &str| {
        v.series
            .iter()
            .find(|(l, _)| l.get("a") == Some(a))
            .map(|(_, val)| *val)
            .unwrap()
    };
    assert_eq!(by_a("b"), 0.0);
    assert_eq!(by_a("c"), 2.0);
}

/// functions.test:2604/2610: clamp_min and clamp_max keep a NaN sample NaN, as Go clamp does
/// (math.Max/Min propagate NaN), instead of returning the bound.
#[test]
fn clamp_min_and_max_keep_nan_samples() {
    const S: i64 = 1_000_000_000;
    let mut data = SeriesData::new();
    let mk = |src: &str, v: f64| {
        let ls = LabelSet::try_from_iter(vec![
            ("__name__".to_string(), "test_clamp".to_string()),
            ("src".to_string(), src.to_string()),
        ])
        .unwrap();
        (crate::ast::shared_labels(ls), vec![(0, v)])
    };
    data.insert(
        "test_clamp".into(),
        vec![mk("nan", f64::NAN), mk("high", 100.0)],
    );
    let ctx = EvalContext {
        ts_ns: S,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let by_src = |v: &InstantVector, src: &str| {
        v.series
            .iter()
            .find(|(l, _)| l.get("src") == Some(src))
            .map(|(_, x)| *x)
            .unwrap()
    };
    let max = Evaluator::new(&data)
        .eval(
            &crate::parser::parse_expr("clamp_max(test_clamp, 75)").unwrap(),
            ctx,
        )
        .unwrap();
    assert!(by_src(&max, "nan").is_nan());
    assert_eq!(by_src(&max, "high"), 75.0);
    let min = Evaluator::new(&data)
        .eval(
            &crate::parser::parse_expr("clamp_min(test_clamp, -25)").unwrap(),
            ctx,
        )
        .unwrap();
    assert!(by_src(&min, "nan").is_nan());
    assert_eq!(by_src(&min, "high"), 100.0);
}

/// aggregators.test: `count_values without (instance)("job", data)` overwrites `job` with the value
/// before grouping, so the destination label takes part in the grouping and values combine across the
/// original jobs.
#[test]
fn count_values_destination_overwrite_regroups() {
    const S: i64 = 1_000_000_000;
    let mut data = SeriesData::new();
    let mk = |job: &str, inst: &str, v: f64| {
        let ls = LabelSet::try_from_iter(vec![
            ("__name__".to_string(), "data".to_string()),
            ("job".to_string(), job.to_string()),
            ("instance".to_string(), inst.to_string()),
            ("group".to_string(), "production".to_string()),
        ])
        .unwrap();
        (crate::ast::shared_labels(ls), vec![(0, v)])
    };
    data.insert(
        "data".into(),
        vec![mk("a", "0", 6.0), mk("b", "0", 6.0), mk("c", "0", 7.0)],
    );
    let e = crate::parser::parse_expr(r#"count_values without (instance) ("job", data)"#).unwrap();
    let ctx = EvalContext {
        ts_ns: S,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let v = Evaluator::new(&data).eval(&e, ctx).unwrap();
    let mut got: Vec<(String, String, f64)> = v
        .series
        .iter()
        .map(|(l, x)| {
            (
                l.get("job").unwrap().to_string(),
                l.get("group").unwrap().to_string(),
                *x,
            )
        })
        .collect();
    got.sort_by(|a, b| a.0.cmp(&b.0));
    // Go: job is overwritten by the value (6, 6, 7), grouped by (job, group): 6 -> 2, 7 -> 1.
    assert_eq!(
        got,
        vec![
            ("6".to_string(), "production".to_string(), 2.0),
            ("7".to_string(), "production".to_string(), 1.0),
        ]
    );
}

/// aggregators.test: avg of values near f64::MAX must not overflow to inf (Go switches to an
/// incremental mean), while avg of finite values keeps the Kahan sum divided by the count.
#[test]
fn avg_avoids_overflow_and_keeps_finite_mean() {
    let big = [1.7e308, 1.7e308, 1.7e308];
    let m = super::aggregation::avg_of(&big);
    assert!(m.is_finite(), "{m}");
    assert!((m - 1.7e308).abs() / 1.7e308 < 1e-12, "{m}");
    assert_eq!(super::aggregation::avg_of(&[1.0, 2.0, 6.0]), 3.0);
    // Each tiny add rounds the running sum back to MAX; the accumulated correction makes sum + c
    // overflow, but Go's sum/count + c/count stays finite.
    let tricky = [f64::MAX, 2_f64.powi(969), 2_f64.powi(969), 2_f64.powi(969)];
    let m = super::aggregation::avg_of(&tricky);
    assert!(m.is_finite(), "{m}");
}

/// type_and_unit.test:70-72: a raw selector keeps `__type__` and `__unit__`, while an arithmetic
/// operator drops them (engine.go changesMetricSchema), so the paired cases differ only by operator.
#[test]
fn reserved_metadata_labels_survive_selectors_and_drop_in_operators() {
    const S: i64 = 1_000_000_000;
    let mut data = SeriesData::new();
    let ls = LabelSet::try_from_iter(vec![
        ("__name__".to_string(), "http_requests_total".to_string()),
        ("__type__".to_string(), "counter".to_string()),
        ("__unit__".to_string(), "request".to_string()),
        ("group".to_string(), "canary".to_string()),
    ])
    .unwrap();
    data.insert(
        "http_requests_total".into(),
        vec![(crate::ast::shared_labels(ls), vec![(0, 300.0)])],
    );
    let ctx = EvalContext {
        ts_ns: S,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let raw = Evaluator::new(&data)
        .eval(
            &crate::parser::parse_expr("http_requests_total").unwrap(),
            ctx,
        )
        .unwrap();
    assert_eq!(raw.series[0].0.get("__type__"), Some("counter"));
    assert_eq!(raw.series[0].0.get("__unit__"), Some("request"));
    let op = Evaluator::new(&data)
        .eval(
            &crate::parser::parse_expr("http_requests_total + 1").unwrap(),
            ctx,
        )
        .unwrap();
    assert_eq!(op.series[0].0.get("__type__"), None);
    assert_eq!(op.series[0].0.get("__unit__"), None);
    assert_eq!(op.series[0].0.get("group"), Some("canary"));
}

/// type_and_unit.test:88: `(m{group="canary"} + 1) and m{instance="0"}` matches, because the default
/// set-operator signature ignores __name__, __type__ and __unit__ (engine.go signature setup), even
/// though the arithmetic side has dropped the metadata labels and the raw side keeps them.
#[test]
fn set_and_matches_across_metadata_labels() {
    const S: i64 = 1_000_000_000;
    let mut data = SeriesData::new();
    let mk = |inst: &str| {
        let ls = LabelSet::try_from_iter(vec![
            ("__name__".to_string(), "http_requests_total".to_string()),
            ("__type__".to_string(), "counter".to_string()),
            ("__unit__".to_string(), "request".to_string()),
            ("group".to_string(), "canary".to_string()),
            ("instance".to_string(), inst.to_string()),
        ])
        .unwrap();
        (crate::ast::shared_labels(ls), vec![(0, 300.0)])
    };
    data.insert("http_requests_total".into(), vec![mk("0"), mk("1")]);
    let ctx = EvalContext {
        ts_ns: S,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let e = crate::parser::parse_expr(
        r#"(http_requests_total{group="canary"} + 1) and http_requests_total{instance="0"}"#,
    )
    .unwrap();
    let v = Evaluator::new(&data).eval(&e, ctx).unwrap();
    assert_eq!(v.series.len(), 1, "{:?}", v.series.len());
    assert_eq!(v.series[0].0.get("instance"), Some("0"));
}

/// functions.test:789: `sort_by_label(http_requests, "instance")` returns series ordered by the
/// instance label value (string order), as `expect ordered` requires.
#[test]
fn sort_by_label_orders_by_the_named_label() {
    const S: i64 = 1_000_000_000;
    let mut data = SeriesData::new();
    let mk = |inst: &str, group: &str| {
        let ls = LabelSet::try_from_iter(vec![
            ("__name__".to_string(), "http_requests".to_string()),
            ("group".to_string(), group.to_string()),
            ("instance".to_string(), inst.to_string()),
        ])
        .unwrap();
        (crate::ast::shared_labels(ls), vec![(0, 1.0)])
    };
    data.insert(
        "http_requests".into(),
        vec![
            mk("1", "production"),
            mk("0", "canary"),
            mk("0", "production"),
        ],
    );
    let e = crate::parser::parse_expr(r#"sort_by_label(http_requests, "instance")"#).unwrap();
    let ctx = EvalContext {
        ts_ns: S,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let v = Evaluator::new(&data).eval(&e, ctx).unwrap();
    let insts: Vec<&str> = v
        .series
        .iter()
        .map(|(l, _)| l.get("instance").unwrap())
        .collect();
    assert_eq!(insts, vec!["0", "0", "1"]);
}

/// functions.test:893: `sort_by_label(cpu_time_total, "cpu")` orders cpu="2" before cpu="10" (natural
/// order, Go natsort.Compare), and equal label values fall back to the full label set (labels.Compare).
#[test]
fn sort_by_label_uses_natural_order() {
    const S: i64 = 1_000_000_000;
    let mut data = SeriesData::new();
    let mk = |cpu: &str| {
        let ls = LabelSet::try_from_iter(vec![
            ("__name__".to_string(), "cpu_time_total".to_string()),
            ("job".to_string(), "cpu".to_string()),
            ("cpu".to_string(), cpu.to_string()),
        ])
        .unwrap();
        (crate::ast::shared_labels(ls), vec![(0, 1.0)])
    };
    data.insert(
        "cpu_time_total".into(),
        vec![mk("10"), mk("2"), mk("1"), mk("0")],
    );
    let ctx = EvalContext {
        ts_ns: S,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let asc = Evaluator::new(&data)
        .eval(
            &crate::parser::parse_expr(r#"sort_by_label(cpu_time_total, "cpu")"#).unwrap(),
            ctx,
        )
        .unwrap();
    let cpus: Vec<&str> = asc
        .series
        .iter()
        .map(|(l, _)| l.get("cpu").unwrap())
        .collect();
    assert_eq!(cpus, vec!["0", "1", "2", "10"]);
    let desc = Evaluator::new(&data)
        .eval(
            &crate::parser::parse_expr(r#"sort_by_label_desc(cpu_time_total, "cpu")"#).unwrap(),
            ctx,
        )
        .unwrap();
    let cpus: Vec<&str> = desc
        .series
        .iter()
        .map(|(l, _)| l.get("cpu").unwrap())
        .collect();
    assert_eq!(cpus, vec!["10", "2", "1", "0"]);
}

/// functions.test:841: `sort_by_label(m, "job", "instance", "group")` compares each named label in turn.
#[test]
fn sort_by_label_compares_every_named_label_in_turn() {
    const S: i64 = 1_000_000_000;
    let mut data = SeriesData::new();
    let mk = |job: &str, inst: &str, group: &str| {
        let ls = LabelSet::try_from_iter(vec![
            ("__name__".to_string(), "http_requests".to_string()),
            ("job".to_string(), job.to_string()),
            ("instance".to_string(), inst.to_string()),
            ("group".to_string(), group.to_string()),
        ])
        .unwrap();
        (crate::ast::shared_labels(ls), vec![(0, 1.0)])
    };
    data.insert(
        "http_requests".into(),
        vec![
            mk("api-server", "1", "canary"),
            mk("api-server", "0", "production"),
            mk("api-server", "1", "production"),
            mk("api-server", "0", "canary"),
        ],
    );
    let ctx = EvalContext {
        ts_ns: S,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let v = Evaluator::new(&data)
        .eval(
            &crate::parser::parse_expr(
                r#"sort_by_label(http_requests, "job", "instance", "group")"#,
            )
            .unwrap(),
            ctx,
        )
        .unwrap();
    let got: Vec<(String, String)> = v
        .series
        .iter()
        .map(|(l, _)| {
            (
                l.get("instance").unwrap().to_string(),
                l.get("group").unwrap().to_string(),
            )
        })
        .collect();
    assert_eq!(
        got,
        vec![
            ("0".into(), "canary".into()),
            ("0".into(), "production".into()),
            ("1".into(), "canary".into()),
            ("1".into(), "production".into()),
        ]
    );
}

/// operators.test group_left include: the many side has its own `role`, the one side lacks it. Go's
/// resultMetric deletes the include label, so the result has no `role`.
#[test]
fn group_left_include_label_absent_on_one_side_is_removed() {
    const S: i64 = 1_000_000_000;
    let mut data = SeriesData::new();
    let mk = |name: &str, labels: &[(&str, &str)], v: f64| {
        let mut all = vec![("__name__".to_string(), name.to_string())];
        all.extend(labels.iter().map(|(k, x)| (k.to_string(), x.to_string())));
        (
            crate::ast::shared_labels(LabelSet::try_from_iter(all).unwrap()),
            vec![(0, v)],
        )
    };
    data.insert(
        "node_var".into(),
        vec![mk(
            "node_var",
            &[("instance", "abc"), ("job", "node"), ("role", "worker")],
            2.0,
        )],
    );
    data.insert(
        "node_role".into(),
        vec![mk("node_role", &[("instance", "abc")], 3.0)],
    );
    let ctx = EvalContext {
        ts_ns: S,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let e = crate::parser::parse_expr_in(
        "node_var * on (instance) group_left (role) node_role",
        crate::lang::QueryLanguage::PromQl,
    )
    .unwrap();
    let v = Evaluator::new(&data).eval(&e, ctx).unwrap();
    assert_eq!(v.series.len(), 1);
    assert_eq!(
        v.series[0].0.get("role"),
        None,
        "{:?}",
        v.series[0].0.get("role")
    );
    assert_eq!(v.series[0].0.get("instance"), Some("abc"));
}

/// functions.test:1256-1271: an odd-millisecond range keeps its full length. `1.001s` must not truncate
/// to 1000ms, or the window drops one 1ms sample.
#[test]
fn sum_over_time_odd_millisecond_range_keeps_full_length() {
    const T0S: i64 = 1_767_225_600;
    let mut data = SeriesData::new();
    let ls = LabelSet::try_from_iter(vec![("__name__".to_string(), "metric".to_string())]).unwrap();
    let pts: Vec<(i64, f64)> = (0..=4000i64)
        .map(|i| (T0S * 1_000_000_000 + i * 1_000_000, 1.0))
        .collect();
    data.insert("metric".into(), vec![(crate::ast::shared_labels(ls), pts)]);
    let ctx = EvalContext {
        ts_ns: (T0S + 4) * 1_000_000_000,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    for (w, want) in [
        ("1000ms", 1000.0),
        ("1001ms", 1001.0),
        ("1002ms", 1002.0),
        ("1003ms", 1003.0),
    ] {
        let expr = crate::parser::parse_expr_in(
            &format!("sum_over_time(metric[{w}])"),
            crate::lang::QueryLanguage::PromQl,
        )
        .unwrap();
        let v = Evaluator::new(&data).eval(&expr, ctx).unwrap();
        assert_eq!(v.series[0].1, want, "{w}");
    }
}

/// functions.test:1140-1143: sum and avg over a window of very different magnitudes keep the small values
/// (Neumaier summation), and avg does not overflow to Inf on values near f64::MAX.
#[test]
fn sum_and_avg_over_time_use_compensated_arithmetic() {
    let t = 60_000_000_000;
    let mk = |vals: &[f64]| {
        let mut data = SeriesData::new();
        let ls =
            LabelSet::try_from_iter(vec![("__name__".to_string(), "metric".to_string())]).unwrap();
        let pts: Vec<(i64, f64)> = vals
            .iter()
            .enumerate()
            .map(|(i, v)| (i as i64 * 10_000_000_000 + 10_000_000_000, *v))
            .collect();
        data.insert("metric".into(), vec![(crate::ast::shared_labels(ls), pts)]);
        data
    };
    let run = |data: &SeriesData, q: &str| {
        let expr = crate::parser::parse_expr_in(q, crate::lang::QueryLanguage::PromQl).unwrap();
        let ctx = EvalContext {
            ts_ns: t,
            range_ns: 0,
            offset_ns: 0,
            subquery_step_ns: None,
        };
        Evaluator::new(data).eval(&expr, ctx).unwrap().series[0].1
    };
    let data = mk(&[1.0, 1e100, 1.0, -1e100]);
    assert_eq!(run(&data, "sum_over_time(metric[2m])"), 2.0);
    assert_eq!(run(&data, "avg_over_time(metric[2m])"), 0.5);
    let big = mk(&[f64::MAX, f64::MAX, f64::MAX]);
    assert!(run(&big, "avg_over_time(metric[2m])").is_finite());
}

#[test]
fn histogram_quantiles_rejects_results_that_share_a_labelset() {
    // Two histograms that differ only in `start`; `histogram_quantiles(.., "start", ..)` writes
    // the phi into `start`, so both results carry the same labelset and must be rejected.
    let bucket = |start: &str, le: &str| {
        crate::ast::shared_labels(
            LabelSet::try_from_iter(vec![
                ("start".to_string(), start.to_string()),
                ("le".to_string(), le.to_string()),
            ])
            .unwrap(),
        )
    };
    let counts = |v: f64| vec![(0_i64, v)];
    let mut data = SeriesData::new();
    data.insert(
        "x_bucket".to_string(),
        vec![
            (bucket("positive", "1"), counts(1.0)),
            (bucket("positive", "+Inf"), counts(2.0)),
            (bucket("negative", "1"), counts(1.0)),
            (bucket("negative", "+Inf"), counts(2.0)),
        ],
    );
    let expr = crate::parser::parse_expr("histogram_quantiles(x_bucket, \"start\", 0.5)").unwrap();
    let ctx = EvalContext {
        ts_ns: 0,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let err = Evaluator::new(&data).eval(&expr, ctx);
    assert!(
        err.is_err(),
        "histogram_quantiles should reject colliding labelsets, got {err:?}"
    );
}

#[test]
fn resets_walks_float_and_histogram_samples_of_one_metric_in_time_order() {
    // Upstream funcResets: per series, float and histogram samples are walked by timestamp; a falling
    // float, a histogram reset, and every switch between float and histogram each count as a reset.
    const S: i64 = 1_000_000_000;
    let labels = |series: &str| {
        crate::ast::shared_labels(
            LabelSet::try_from_iter(vec![("series".to_string(), series.to_string())]).unwrap(),
        )
    };
    let hist_at = |ts: i64, count: f64| crate::ast::HistSample {
        timestamp_ns: ts,
        count,
        sum: count,
        boundaries: vec![1.0],
        counts: vec![count, 0.0],
        exp: None,
    };
    let mut hist = crate::ast::HistData::new();
    hist.insert(
        "m".into(),
        vec![
            // Native only: 5 -> 1 is one reset.
            (
                labels("native"),
                vec![
                    hist_at(10 * S, 5.0),
                    hist_at(20 * S, 1.0),
                    hist_at(30 * S, 2.0),
                ],
            ),
            // One labelset with both kinds: float 1, histogram, float 2 is two switches.
            (labels("mixed"), vec![hist_at(20 * S, 3.0)]),
        ],
    );
    let mut data = SeriesData::new();
    data.insert(
        "m".into(),
        vec![
            // Float only, beside native series of the same metric: 5 -> 1 and 1 -> 0.5.
            (
                labels("float"),
                vec![(10 * S, 5.0), (20 * S, 1.0), (30 * S, 0.5)],
            ),
            (labels("mixed"), vec![(10 * S, 1.0), (30 * S, 2.0)]),
        ],
    );
    let ev = Evaluator::new(&data).with_hist_data(&hist);
    let ctx = EvalContext {
        ts_ns: 30 * S,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let expr =
        crate::parser::parse_expr_in("resets(m[1m])", crate::lang::QueryLanguage::PromQl).unwrap();
    let mut got: Vec<(String, f64)> = ev
        .eval(&expr, ctx)
        .unwrap()
        .series
        .iter()
        .map(|(l, v)| (l.get("series").unwrap_or_default().to_string(), *v))
        .collect();
    got.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        got,
        vec![
            ("float".to_string(), 2.0),
            ("mixed".to_string(), 2.0),
            ("native".to_string(), 1.0)
        ]
    );
}

#[test]
fn anchored_increase_and_rate_take_the_left_edge_from_the_sample_at_or_before_the_range_start() {
    // Upstream extendedRate: the left edge is the newest sample at or before the range start, read
    // back up to one lookback delta; samples older than the lookback do not count, and with no
    // sample there the first in-range sample is the edge. rate divides by the range, not by the span
    // the samples cover.
    const S: i64 = 1_000_000_000;
    let at = |data: &SeriesData, q: &str, ts: i64| -> Option<f64> {
        let expr = crate::parser::parse_expr_in(q, crate::lang::QueryLanguage::PromQl).unwrap();
        let ctx = EvalContext {
            ts_ns: ts,
            range_ns: 0,
            offset_ns: 0,
            subquery_step_ns: None,
        };
        Evaluator::new(data)
            .eval(&expr, ctx)
            .unwrap()
            .series
            .first()
            .map(|(_, v)| *v)
    };
    let series = |points: Vec<(i64, f64)>| {
        let mut d = SeriesData::new();
        let ls = LabelSet::try_from_iter(vec![("job".to_string(), "a".to_string())]).unwrap();
        d.insert("m".into(), vec![(crate::ast::shared_labels(ls), points)]);
        d
    };
    // Window (40s, 100s]. The 30s sample is before the start and inside the 5m lookback: it is the edge.
    let d = series(vec![(30 * S, 10.0), (50 * S, 20.0), (90 * S, 40.0)]);
    assert_eq!(at(&d, "increase(m[1m] anchored)", 100 * S), Some(30.0));
    assert_eq!(at(&d, "rate(m[1m] anchored)", 100 * S), Some(0.5));
    // A sample exactly at the range start is the edge.
    let d = series(vec![(40 * S, 10.0), (90 * S, 40.0)]);
    assert_eq!(at(&d, "increase(m[1m] anchored)", 100 * S), Some(30.0));
    // No sample at or before the start: the first in-range sample is the edge.
    let d = series(vec![(50 * S, 20.0), (90 * S, 40.0)]);
    assert_eq!(at(&d, "increase(m[1m] anchored)", 100 * S), Some(20.0));
    // A sample older than one lookback before the start is not the edge.
    let d = series(vec![(0, 10.0), (500 * S, 20.0), (590 * S, 40.0)]);
    assert_eq!(at(&d, "increase(m[1m] anchored)", 600 * S), Some(20.0));
}

#[test]
fn histogram_range_functions_apply_the_range_offset_once() {
    // `resets(h[15s] offset 10s)` at 40s reads (15s, 30s]; counting the offset twice would read
    // (5s, 20s] and see the 5 -> 1 reset at 20s.
    const S: i64 = 1_000_000_000;
    let ls = crate::ast::shared_labels(
        LabelSet::try_from_iter(vec![("j".to_string(), "a".to_string())]).unwrap(),
    );
    let h = |ts: i64, count: f64| crate::ast::HistSample {
        timestamp_ns: ts,
        count,
        sum: count,
        boundaries: vec![1.0],
        counts: vec![count, 0.0],
        exp: None,
    };
    let mut hist = crate::ast::HistData::new();
    hist.insert(
        "h".into(),
        vec![(
            ls,
            vec![
                h(10 * S, 5.0),
                h(20 * S, 1.0),
                h(25 * S, 2.0),
                h(30 * S, 3.0),
            ],
        )],
    );
    let data = SeriesData::new();
    let ev = Evaluator::new(&data).with_hist_data(&hist);
    let ctx = EvalContext {
        ts_ns: 40 * S,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let at = |q: &str| {
        let expr = crate::parser::parse_expr_in(q, crate::lang::QueryLanguage::PromQl).unwrap();
        ev.eval(&expr, ctx).unwrap().series.first().map(|(_, v)| *v)
    };
    assert_eq!(at("resets(h[15s] offset 10s)"), Some(0.0));
    assert_eq!(at("resets(h[25s] offset 10s)"), Some(1.0));
}

#[test]
fn limitk_and_limit_ratio_select_series_per_group() {
    const S: i64 = 1_000_000_000;
    let mut data = SeriesData::new();
    let series = (0..8)
        .map(|i| {
            let g = if i < 3 { "a" } else { "b" };
            let ls = crate::ast::shared_labels(
                LabelSet::try_from_iter(vec![
                    ("g".to_string(), g.to_string()),
                    ("i".to_string(), i.to_string()),
                ])
                .unwrap(),
            );
            (ls, vec![(0, i as f64), (10 * S, i as f64)])
        })
        .collect();
    data.insert("m".into(), series);
    let ev = Evaluator::new(&data);
    let ctx = EvalContext {
        ts_ns: 10 * S,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let n = |q: &str| {
        ev.eval(&crate::parser::parse_expr(q).unwrap(), ctx)
            .map(|v| v.series.len())
    };
    assert_eq!(n("limitk(0, m)").unwrap(), 0);
    assert_eq!(n("limitk(-1, m)").unwrap(), 0);
    assert_eq!(n("limitk(2, m)").unwrap(), 2);
    assert_eq!(n("limitk by (g) (2, m)").unwrap(), 4);
    assert_eq!(n("limitk(100, m)").unwrap(), 8);
    assert_eq!(n("limit_ratio(0, m)").unwrap(), 0);
    assert_eq!(n("limit_ratio(1, m)").unwrap(), 8);
    assert_eq!(n("limit_ratio(-1, m)").unwrap(), 8);
    assert_eq!(n("limit_ratio(1.5, m)").unwrap(), 8);
    // r and -(1-r) partition the series.
    assert_eq!(
        n("limit_ratio(0.3, m)").unwrap() + n("limit_ratio(-0.7, m)").unwrap(),
        8
    );
    assert!(n("limitk(scalar(vector(nan)), m)").is_err());
}

#[test]
fn histogram_quantile_skips_series_with_a_missing_or_malformed_le() {
    const S: i64 = 1_000_000_000;
    let mut data = SeriesData::new();
    let mk = |le: Option<&str>| {
        let mut kv = vec![("job".to_string(), "a".to_string())];
        if let Some(le) = le {
            kv.push(("le".to_string(), le.to_string()));
        }
        crate::ast::shared_labels(LabelSet::try_from_iter(kv).unwrap())
    };
    let s = |v: f64| vec![(0, v), (10 * S, v)];
    // No `le` at all: engine.go skips the series, so there is no bucket and no result.
    data.insert("nobucket".into(), vec![(mk(None), s(5.0))]);
    data.insert(
        "badle".into(),
        vec![(mk(Some("abc")), s(5.0)), (mk(Some("NaN")), s(5.0))],
    );
    // A malformed series next to valid buckets is ignored; the valid ones still answer.
    data.insert(
        "mixed".into(),
        vec![
            (mk(Some("1")), s(2.0)),
            (mk(Some("+Inf")), s(4.0)),
            (mk(Some("zzz")), s(100.0)),
        ],
    );
    let ev = Evaluator::new(&data);
    let ctx = EvalContext {
        ts_ns: 10 * S,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let n = |q: &str| {
        ev.eval(&crate::parser::parse_expr(q).unwrap(), ctx)
            .unwrap()
            .series
    };
    assert!(n("histogram_quantile(0.5, nobucket)").is_empty());
    assert!(n("histogram_quantile(0.5, badle)").is_empty());
    let r = n("histogram_quantile(0.5, mixed)");
    assert_eq!(r.len(), 1);
    // rank 0.5 * 4 = 2 falls on the le=1 bucket bound; the le=zzz series (100) is ignored.
    assert_eq!(r[0].1, 1.0);
}

#[test]
fn mad_over_time_is_nan_when_the_window_holds_a_nan() {
    const S: i64 = 1_000_000_000;
    let ls = |v: &str| {
        crate::ast::shared_labels(
            LabelSet::try_from_iter(vec![("k".to_string(), v.to_string())]).unwrap(),
        )
    };
    let mut data = SeriesData::new();
    let pts = |v: [f64; 5]| {
        v.iter()
            .enumerate()
            .map(|(i, x)| (i as i64 * 10 * S, *x))
            .collect::<Vec<_>>()
    };
    data.insert(
        "clean".into(),
        vec![(ls("a"), pts([1.0, 2.0, 3.0, 4.0, 100.0]))],
    );
    data.insert(
        "dirty".into(),
        vec![(ls("a"), pts([1.0, f64::NAN, 3.0, 4.0, 100.0]))],
    );
    let ev = Evaluator::new(&data);
    let ctx = EvalContext {
        ts_ns: 40 * S,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let at = |q: &str| {
        ev.eval(&crate::parser::parse_expr(q).unwrap(), ctx)
            .unwrap()
            .series
            .first()
            .map(|(_, v)| *v)
    };
    assert_eq!(at("mad_over_time(clean[60s])"), Some(1.0));
    assert!(at("mad_over_time(dirty[60s])").unwrap().is_nan());
}

/// The per-query label caches key on label sets, so they must hold one entry per series however many
/// steps run. A cache keyed on sets rebuilt at every step would grow with the step count.
#[test]
fn label_caches_do_not_grow_with_the_number_of_steps() {
    const S: i64 = 1_000_000_000;
    const SERIES: usize = 20;
    let mut data = SeriesData::new();
    let series = (0..SERIES)
        .map(|i| {
            let ls = crate::ast::shared_labels(
                LabelSet::try_from_iter(vec![("i".to_string(), i.to_string())]).unwrap(),
            );
            (
                ls,
                (0..=1000)
                    .map(|t| (t * S, (t * (i as i64 + 1)) as f64))
                    .collect(),
            )
        })
        .collect();
    data.insert("c".into(), series);
    for q in [
        "c + on(i) c",
        "rate(c[1m])",
        "sum by (i) (rate(c[1m]))",
        "-c",
        "label_replace(c, \"d\", \"x\", \"i\", \".*\")",
    ] {
        let ev = Evaluator::new(&data);
        let e = crate::parser::parse_expr(q).unwrap();
        // A query can mark sets at several nodes (`sum by (i) (rate(..))` marks at rate and at sum), each
        // a distinct set per series, so the bound is a few sets per series. Growth with the step count
        // would be 941 times that.
        let bound = 3 * SERIES;
        ev.eval_steps_into(&e, 60 * S, 70 * S, S, |_, _| Ok(()))
            .unwrap();
        let short = ev.label_cache_sizes();
        ev.eval_steps_into(&e, 60 * S, 1000 * S, S, |_, _| Ok(()))
            .unwrap();
        let long = ev.label_cache_sizes();
        assert_eq!(
            short, long,
            "{q}: caches grew from {short:?} to {long:?} as steps went from 11 to 952"
        );
        assert!(
            long.0 <= bound && long.1 <= bound,
            "{q}: caches hold {long:?} entries, over {bound}"
        );
    }
}

/// A set operator matches on every sample, native histograms included (engine.go VectorAnd,
/// VectorUnless, VectorOr). The float vector does not carry them, so membership must add them.
#[test]
fn set_operators_count_native_histogram_series() {
    const S: i64 = 1_000_000_000;
    let labels = |s: &str| {
        crate::ast::shared_labels(
            parqtel_core::LabelSet::try_from_iter([("series".to_string(), s.to_string())]).unwrap(),
        )
    };
    let hist = |ts: i64| crate::ast::HistSample {
        timestamp_ns: ts,
        count: 1.0,
        sum: 1.0,
        boundaries: vec![1.0],
        counts: vec![1.0, 0.0],
        exp: None,
    };
    let mut hist_data = crate::ast::HistData::new();
    hist_data.insert("m".into(), vec![(labels("h"), vec![hist(10 * S)])]);
    let mut data = SeriesData::new();
    data.insert("m".into(), vec![(labels("f"), vec![(10 * S, 1.0)])]);
    data.insert("only_h".into(), Vec::new());
    let ev = Evaluator::new(&data).with_hist_data(&hist_data);
    let ctx = EvalContext {
        ts_ns: 10 * S,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let count = |q: &str| {
        let e = crate::parser::parse_expr_in(q, crate::lang::QueryLanguage::PromQl).unwrap();
        ev.eval(&e, ctx).unwrap().series.first().map(|(_, v)| *v)
    };
    // Both m series (float f and histogram h) are on each side, so `and` keeps both.
    assert_eq!(count("count(limitk(10, m) and m)"), Some(2.0));
    // `unless` against a side holding both leaves nothing.
    assert_eq!(count("count(limitk(10, m) unless m)"), None);
    // `count` over a set operator counts the histogram series it keeps (Prometheus: 2, none, 2).
    assert_eq!(count("count(m and m)"), Some(2.0));
    assert_eq!(count("count(m unless m)"), None);
    assert_eq!(count("count(m or m)"), Some(2.0));
    // Known deviation (compat/KNOWN_DEVIATIONS.md): limitk adds each histogram series as a presence-only 1.0, so
    // `sum` reads it (Prometheus: 1).
    assert_eq!(count("sum(limitk(10, m))"), Some(2.0));
    // limitk over a set operator keeps the histogram series the operator keeps.
    assert_eq!(count("count(limitk(10, m and m))"), Some(2.0));
    // A `sum` or `avg` group that mixes a float and a histogram is skipped, as Prometheus does (#128).
    assert_eq!(count("sum(m and m)"), None);
    assert_eq!(count("sum(m or m)"), None);
    assert_eq!(count("sum(m)"), None);
    assert_eq!(count("avg(m)"), None);
    // Grouped apart, the float series is alone in its group and still sums.
    let groups = |q: &str| {
        let e = crate::parser::parse_expr_in(q, crate::lang::QueryLanguage::PromQl).unwrap();
        ev.eval(&e, ctx)
            .unwrap()
            .series
            .iter()
            .map(|(l, v)| (l.get("series").map(|s| s.to_string()), *v))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        groups("sum by (series) (m and m)"),
        vec![(Some("f".into()), 1.0)]
    );
    assert_eq!(groups("sum by (series) (m)"), vec![(Some("f".into()), 1.0)]);
    // The histogram side skips the mixed group too, so histogram_count(sum(m)) is empty; grouped
    // apart, the histogram series still sums.
    let hists = |q: &str| {
        let e = crate::parser::parse_expr_in(q, crate::lang::QueryLanguage::PromQl).unwrap();
        ev.eval_hist_expr(&e, ctx).unwrap().map_or(0, |h| h.len())
    };
    assert_eq!(hists("sum(m)"), 0);
    assert_eq!(hists("sum(m and m)"), 0);
    assert_eq!(hists("sum by (series) (m)"), 1);
}

/// Each channel of a nested `sum`/`avg` is evaluated once per step. Evaluating the float and
/// histogram channels apart made every level re-run both channels of its input: 2^depth reads.
#[test]
fn nested_sums_over_histogram_data_read_the_selector_once() {
    const S: i64 = 1_000_000_000;
    let labels = |s: &str| {
        crate::ast::shared_labels(
            parqtel_core::LabelSet::try_from_iter([("series".to_string(), s.to_string())]).unwrap(),
        )
    };
    let hist = crate::ast::HistSample {
        timestamp_ns: 10 * S,
        count: 1.0,
        sum: 1.0,
        boundaries: vec![1.0],
        counts: vec![1.0, 0.0],
        exp: None,
    };
    let mut hist_data = crate::ast::HistData::new();
    hist_data.insert("m".into(), vec![(labels("h"), vec![hist])]);
    let mut data = SeriesData::new();
    data.insert("m".into(), vec![(labels("f"), vec![(10 * S, 1.0)])]);
    let ev = Evaluator::new(&data).with_hist_data(&hist_data);
    let ctx = EvalContext {
        ts_ns: 10 * S,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let depth = 16;
    let q = format!(
        "{}m{}",
        "sum by (series) (".repeat(depth),
        ")".repeat(depth)
    );
    let e = crate::parser::parse_expr_in(&q, crate::lang::QueryLanguage::PromQl).unwrap();
    let before = Evaluator::selector_reads();
    let out = ev.eval(&e, ctx).unwrap();
    let reads = Evaluator::selector_reads() - before;
    assert_eq!(reads, 1, "float selector reads for {depth} nested sums");
    // Grouped by series, the float series is alone in its group and survives every level.
    assert_eq!(out.series.len(), 1);
    assert_eq!(out.series[0].1, 1.0);
    assert_eq!(
        ev.eval_hist_expr(&e, ctx).unwrap().map_or(0, |h| h.len()),
        1
    );
}

/// `limit_ratio` keeps the series Prometheus keeps: the offset is `xxh64` of the default (`stringlabels`)
/// `Labels.Hash` bytes over `u64::MAX`. The expected values come from Prometheus v3.16.0's own
/// `labels.FromStrings(..).Hash()` built with its default tags; the last set has a 300-byte value, which
/// exercises the `0xFF` + 3-byte length prefix.
#[test]
fn limit_ratio_offset_matches_prometheus_label_hash() {
    let set = |kv: &[(&str, &str)]| {
        LabelSet::try_from_iter(kv.iter().map(|(k, v)| (k.to_string(), v.to_string()))).unwrap()
    };
    let long = "x".repeat(300);
    let cases: [(LabelSet, f64); 4] = [
        (
            set(&[
                ("__name__", "http_requests"),
                ("instance", "0"),
                ("job", "api-server"),
            ]),
            0.26503953837711564,
        ),
        (
            set(&[
                ("__name__", "http_requests"),
                ("group", "canary"),
                ("instance", "histogram_1"),
            ]),
            0.897171193763726,
        ),
        (set(&[("a", "b")]), 0.882_198_581_303_642),
        (
            set(&[("__name__", "m"), ("long", &long)]),
            0.7405734428837555,
        ),
    ];
    for (labels, want) in cases {
        let got = super::aggregation::ratio_offset(&labels);
        assert_eq!(
            got.to_bits(),
            want.to_bits(),
            "{labels:?}: got {got:.17}, want {want:.17}"
        );
    }
}

/// `limit_ratio` hashes the metric name, so a native-histogram series added to its input carries it too, whether
/// the selector names the metric, uses a regex `__name__`, or sits under a set operator.
#[test]
fn limit_ratio_input_histograms_carry_their_metric_name() {
    const S: i64 = 1_000_000_000;
    let labels = |s: &str| {
        crate::ast::shared_labels(
            parqtel_core::LabelSet::try_from_iter([("series".to_string(), s.to_string())]).unwrap(),
        )
    };
    let hist = crate::ast::HistSample {
        timestamp_ns: 10 * S,
        count: 1.0,
        sum: 1.0,
        boundaries: vec![1.0],
        counts: vec![1.0, 0.0],
        exp: None,
    };
    let mut hist_data = crate::ast::HistData::new();
    hist_data.insert("http_m".into(), vec![(labels("h"), vec![hist])]);
    let mut data = SeriesData::new();
    data.insert("http_m".into(), vec![(labels("f"), vec![(10 * S, 1.0)])]);
    let ev = Evaluator::new(&data).with_hist_data(&hist_data);
    let ctx = EvalContext {
        ts_ns: 10 * S,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    // Every series limit_ratio(1, ..) returns, by its `series` label, with its `__name__`.
    let names = |q: &str| {
        let e = crate::parser::parse_expr_in(q, crate::lang::QueryLanguage::PromQl).unwrap();
        let mut v: Vec<(String, Option<String>)> = ev
            .eval(&e, ctx)
            .unwrap()
            .series
            .iter()
            .map(|(l, _)| {
                (
                    l.get("series").unwrap_or_default().to_string(),
                    l.get("__name__").map(str::to_string),
                )
            })
            .collect();
        v.sort();
        v
    };
    let want = vec![
        ("f".to_string(), Some("http_m".to_string())),
        ("h".to_string(), Some("http_m".to_string())),
    ];
    assert_eq!(names("limit_ratio(1, http_m)"), want);
    assert_eq!(names(r#"limit_ratio(1, {__name__=~"http_.*"})"#), want);
    assert_eq!(names("limit_ratio(1, http_m and http_m)"), want);
}
