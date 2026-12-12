//! Series construction.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::*;
use crate::executor::series::evaluate_steps_to_series;

/// Grouping must merge a series arriving through different label handles,
/// order series deterministically, sort samples within a series, count what
/// matched before applying the series cap, and keep every sample.
#[test]
fn test_build_series_data_merges_orders_and_limits() {
    let d = MetricValue::Double;
    let raw = vec![
        point(30, "a", d(3.0)),
        point(10, "b", d(1.0)),
        point(20, "a", d(2.0)),
        point(5, "a", d(0.5)),
        point(15, "b", MetricValue::Int(2)),
    ];
    let built = build_series_data(raw.clone(), 0, 10, 100);
    assert_eq!(built.total_series, 2, "a and b, merged across handles");
    assert_eq!(built.volume.iter().sum::<u64>(), 5);
    assert_eq!(built.numeric.len(), 2);
    // Fingerprint order, whatever it is, is the same on every run.
    let again = build_series_data(raw.clone(), 0, 10, 100);
    let hosts = |b: &BuiltSeries| {
        b.numeric
            .iter()
            .map(|(l, _)| l.get("host").unwrap().to_string())
            .collect::<Vec<_>>()
    };
    assert_eq!(hosts(&built), hosts(&again));
    for (labels, pts) in &built.numeric {
        assert!(pts.windows(2).all(|w| w[0].0 <= w[1].0), "sorted by time");
        let want = if labels.get("host") == Some("a") {
            3
        } else {
            2
        };
        assert_eq!(pts.len(), want);
    }

    // The cap keeps one series but still counts both and both in volume.
    let capped = build_series_data(raw, 0, 10, 1);
    assert_eq!(capped.total_series, 2);
    assert_eq!(capped.numeric.len(), 1);
    assert_eq!(capped.volume.iter().sum::<u64>(), 5);
}

#[test]
fn test_build_series_data_separates_histograms() {
    let h = MetricValue::histogram(3, 6.0, None, None, vec![1.0], vec![1, 2]);
    let built = build_series_data(
        vec![point(1, "h", h), point(2, "n", MetricValue::Double(1.0))],
        0,
        0,
        100,
    );
    assert_eq!(built.total_series, 2);
    assert_eq!(built.histograms.len(), 1);
    assert_eq!(built.numeric.len(), 1);
    assert_eq!(built.histograms[0].1[0].count, 3.0);
    // No window: nothing is bucketed.
    assert_eq!(built.volume.iter().sum::<u64>(), 0);
}

#[test]
fn test_v_to_f64() {
    assert_eq!(v_to_f64(&parqtel_core::MetricValue::Double(3.15)), 3.15);
    assert_eq!(v_to_f64(&parqtel_core::MetricValue::Int(42)), 42.0);
    assert_eq!(
        v_to_f64(&parqtel_core::MetricValue::histogram(
            1,
            99.0,
            None,
            None,
            vec![],
            vec![]
        )),
        99.0
    );
    assert_eq!(
        v_to_f64(&parqtel_core::MetricValue::summary(1, 55.0, vec![])),
        55.0
    );
}

/// Prometheus keeps `__name__` through `topk`/`bottomk`, `label_replace`,
/// `label_join` and `sort*`, and drops it for every other function. `sort`
/// must also keep its value order, which the fingerprint-keyed fold lost.
#[test]
fn test_ast_result_keeps_metric_name_only_where_prometheus_does() {
    let mk = |host: &str| {
        crate::ast::shared_labels(LabelSet::try_from_iter(vec![("host", host)]).unwrap())
    };
    let mut data = crate::ast::SeriesData::default();
    data.insert(
        "temp".into(),
        vec![
            (mk("a"), vec![(0, 30.0)]),
            (mk("b"), vec![(0, 10.0)]),
            (mk("c"), vec![(0, 20.0)]),
        ],
    );
    let run = |q: &str| {
        evaluate_steps_to_series(
            &crate::parser::parse_expr(q).unwrap(),
            &data,
            &Default::default(),
            &Default::default(),
            &Default::default(),
            300_000_000_000,
            (0, 1, 1, 1),
        )
        .unwrap()
    };
    let hosts = |q: &str| -> Vec<String> {
        run(q)
            .iter()
            .map(|s| s.labels.get("host").unwrap().to_string())
            .collect()
    };

    for q in [
        "temp",
        "topk(2, temp)",
        "bottomk(2, temp)",
        r#"label_replace(temp, "h", "$1", "host", "(.*)")"#,
        r#"label_join(temp, "h", "-", "host")"#,
        "sort(temp)",
        "sort_desc(temp)",
    ] {
        let out = run(q);
        assert!(!out.is_empty(), "{q}");
        for s in out {
            assert_eq!(s.labels.get("__name__"), Some("temp"), "{q}");
        }
    }
    // Controls: functions that drop the name.
    for q in ["abs(temp)", "topk(2, abs(temp))"] {
        let out = run(q);
        assert!(!out.is_empty(), "{q}");
        for s in out {
            assert!(s.labels.get("__name__").is_none(), "{q}");
        }
    }
    assert_eq!(hosts("sort(temp)"), ["b", "c", "a"]);
    assert_eq!(hosts("sort_desc(temp)"), ["a", "c", "b"]);
}

/// A fill-only series of a filtering comparison carries an internal NUL-prefixed marker. Nested
/// operators and grouping must not see it: every output key is clean, and the counts match what
/// the visible labels give.
#[test]
fn fill_origin_marker_never_reaches_output_or_grouping() {
    let mk = |label: &str| {
        crate::ast::shared_labels(LabelSet::try_from_iter(vec![("label", label)]).unwrap())
    };
    let mut data = crate::ast::SeriesData::default();
    data.insert(
        "left_vector".into(),
        vec![
            (mk("a"), vec![(0, 10.0)]),
            (mk("b"), vec![(0, 20.0)]),
            (mk("c"), vec![(0, 30.0)]),
        ],
    );
    data.insert(
        "right_vector".into(),
        vec![
            (mk("a"), vec![(0, 100.0)]),
            (mk("b"), vec![(0, 200.0)]),
            (mk("d"), vec![(0, 400.0)]),
        ],
    );
    let run = |q: &str| {
        evaluate_steps_to_series(
            &crate::parser::parse_expr_in(q, crate::lang::QueryLanguage::PromQl).unwrap(),
            &data,
            &Default::default(),
            &Default::default(),
            &Default::default(),
            300_000_000_000,
            (0, 1, 1, 1),
        )
        .unwrap()
    };
    let clean = |series: &[crate::models::TimeSeries]| {
        for ts in series {
            for (k, _) in ts.labels.iter() {
                assert!(!k.starts_with('\0'), "internal marker leaked: {k:?}");
            }
        }
    };
    let cmp = "left_vector != fill(30) right_vector";

    let res = run(&format!("count({cmp})"));
    clean(&res);
    assert_eq!(res.len(), 1, "count() is one series");

    let res = run(&format!("sum without (label) ({cmp})"));
    clean(&res);
    assert_eq!(res.len(), 1, "sum without (label) is one series");

    let res = run(&format!("count without (label) ({cmp})"));
    clean(&res);
    assert_eq!(res.len(), 1, "count without (label) is one series");

    let res = run(&format!("sum by (label) ({cmp})"));
    clean(&res);
    assert_eq!(res.len(), 3, "sum by (label) keeps a series per label");

    let res = run(&format!("({cmp}) + 1"));
    clean(&res);
    assert_eq!(res.len(), 3, "arithmetic keeps all three series");

    let res = run(&format!(
        "label_replace({cmp}, \"x\", \"$1\", \"label\", \"(.*)\")"
    ));
    clean(&res);
    assert_eq!(res.len(), 3, "label_replace keeps all three series");
    // Ranked aggregations group with the same projection as sum/count.
    let res = run(&format!("topk(10, {cmp})"));
    clean(&res);
    assert_eq!(res.len(), 3, "topk keeps all three members");

    let res = run(&format!("topk without (label) (10, {cmp})"));
    clean(&res);
    assert_eq!(res.len(), 3, "topk without (label) keeps all three members");

    let res = run(&format!("quantile without (label) (0.5, {cmp})"));
    clean(&res);
    assert_eq!(res.len(), 1, "quantile without (label) is one group");
}

/// Runtime `step()` reports the requested step even when that step is longer than the range,
/// where evaluation uses the widened sentinel. Here the evaluation step is span + 1 (10s + 1ns),
/// but `step()` must read the requested 30s.
#[test]
fn runtime_step_reports_requested_step_when_longer_than_range() {
    let mk = crate::ast::shared_labels(LabelSet::try_from_iter(vec![("x", "1")]).unwrap());
    let mut data = crate::ast::SeriesData::default();
    data.insert("m".into(), vec![(mk, vec![(0, 1.0)])]);
    let expr =
        crate::parser::parse_expr_in("vector(step())", crate::lang::QueryLanguage::PromQl).unwrap();
    let span = 10_000_000_000_i64;
    let res = evaluate_steps_to_series(
        &expr,
        &data,
        &Default::default(),
        &Default::default(),
        &Default::default(),
        300_000_000_000,
        (0, span, span + 1, 30_000_000_000),
    )
    .unwrap();
    let v = res[0].samples[0].value;
    assert!((v - 30.0).abs() < 1e-9, "step() reported {v}, want 30");
}

/// `ts_of_first/last_over_time` keep `__name__` (functions.go:1693, :1716); `ts_of_max/min_over_time`
/// go through aggrOverTime and drop it. Pins the name rule at the executor, where it is applied.
#[test]
fn test_ts_of_over_time_keeps_name_only_for_first_and_last() {
    let mut data = crate::ast::SeriesData::default();
    data.insert(
        "temp".into(),
        vec![(
            crate::ast::shared_labels(LabelSet::try_from_iter(vec![("host", "a")]).unwrap()),
            vec![
                (1_000_000_000, 5.0),
                (2_000_000_000, 9.0),
                (3_000_000_000, 9.0),
            ],
        )],
    );
    let run = |q: &str| {
        evaluate_steps_to_series(
            &crate::parser::parse_expr(q).unwrap(),
            &data,
            &Default::default(),
            &Default::default(),
            &Default::default(),
            300_000_000_000,
            (3_000_000_000, 3_000_000_000, 1, 1),
        )
        .unwrap()
    };
    for q in [
        "ts_of_first_over_time(temp[10s])",
        "ts_of_last_over_time(temp[10s])",
    ] {
        let out = run(q);
        assert!(!out.is_empty(), "{q}");
        for s in out {
            assert_eq!(s.labels.get("__name__"), Some("temp"), "{q} keeps the name");
        }
    }
    for q in [
        "ts_of_max_over_time(temp[10s])",
        "ts_of_min_over_time(temp[10s])",
    ] {
        let out = run(q);
        assert!(!out.is_empty(), "{q}");
        for s in out {
            assert!(s.labels.get("__name__").is_none(), "{q} drops the name");
        }
    }
}
