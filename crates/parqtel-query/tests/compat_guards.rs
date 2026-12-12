#![allow(clippy::unwrap_used, clippy::expect_used)]

//! Compat guards over the pinned Prometheus surface (`compat/`):
//! S4 registry coverage, S3 ParQL/PromQL mode contract, W10 no-panic mutation sweep, W9 eval-cost guard.

use parqtel_core::LabelSet;
use parqtel_query::ast::{shared_labels, EvalContext, SeriesData};
use parqtel_query::eval::Evaluator;
use parqtel_query::format::format_query_with_limit;
use parqtel_query::lang::{lookup, Arg, Mode, QueryLanguage};
use parqtel_query::parser::{parse_expr_experimental, parse_expr_in};

const INVENTORY: &str = include_str!("../../../compat/research/prom-inventory.json");
const DEVIATIONS: &str = include_str!("../../../compat/KNOWN_DEVIATIONS.md");
const PRETTIER: &str = include_str!("golden/prettier_test_go.json");
const PRINTER: &str = include_str!("golden/printer_test_go.json");

fn corpus() -> Vec<String> {
    [PRETTIER, PRINTER]
        .iter()
        .flat_map(|raw| {
            serde_json::from_str::<Vec<serde_json::Value>>(raw)
                .unwrap()
                .into_iter()
                .filter_map(|c| c["input"].as_str().map(str::to_owned))
        })
        .collect()
}

fn names(key: &str) -> Vec<String> {
    let inv: serde_json::Value = serde_json::from_str(INVENTORY).unwrap();
    inv[key]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| {
            f[if key == "functions" { "name" } else { "token" }]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect()
}

/// Names a `## ` heading of KNOWN_DEVIATIONS.md puts in backticks. Body text mentions `rate`, `sum`
/// and the like in passing, so only headings count as documenting a gap.
fn documented_gaps() -> Vec<String> {
    DEVIATIONS
        .lines()
        .filter(|l| l.starts_with("## "))
        .flat_map(|l| {
            l.split('`')
                .skip(1)
                .step_by(2)
                .map(str::to_owned)
                .collect::<Vec<_>>()
        })
        .collect()
}

/// Pinned functions and aggregators the registry and parser do not accept in PromQL mode.
fn unimplemented_names(functions: &[String], aggregators: &[String]) -> Vec<String> {
    let mut out: Vec<String> = functions
        .iter()
        .filter(|f| !lookup(f).is_some_and(|s| s.modes.contains(&Mode::PromQl)))
        .cloned()
        .collect();
    for a in aggregators {
        let q = match a.as_str() {
            "topk" | "bottomk" | "limitk" | "limit_ratio" | "quantile" => format!("{a}(1, x)"),
            "count_values" => "count_values(\"v\", x)".to_owned(),
            _ => format!("{a}(x)"),
        };
        if parse_expr_in(&q, QueryLanguage::PromQl).is_err() {
            out.push(a.clone());
        }
    }
    out
}

/// S4: every function and aggregator Prometheus pins is implemented or named in a KNOWN_DEVIATIONS.md heading.
#[test]
fn every_pinned_prometheus_name_is_implemented_or_documented() {
    let documented = documented_gaps();
    let gaps: Vec<_> = unimplemented_names(&names("functions"), &names("aggregators"))
        .into_iter()
        .filter(|n| !documented.contains(n))
        .collect();
    assert!(
        gaps.is_empty(),
        "neither implemented nor in a KNOWN_DEVIATIONS.md heading: {gaps:?}"
    );
}

/// A PromQL query that exercises one pinned binary operator or keyword, or `None` when the token is
/// covered elsewhere (`by`, `without` and `offset` are exercised by the golden corpus).
fn probe_for(token: &str) -> Option<String> {
    Some(match token {
        "atan2" | "and" | "or" | "unless" | "+" | "-" | "*" | "/" | "%" | "^" | "==" | "!="
        | ">" | "<" | ">=" | "<=" | ">/" | "</" => format!("x {token} y"),
        "bool" => "x > bool y".to_owned(),
        "on" => "x + on(a) y".to_owned(),
        "ignoring" => "x + ignoring(a) y".to_owned(),
        "group_left" => "x + on(a) group_left y".to_owned(),
        "group_right" => "x + on(a) group_right y".to_owned(),
        "fill" => "x + fill(0) y".to_owned(),
        "fill_left" => "x + fill_left(0) y".to_owned(),
        "fill_right" => "x + fill_right(0) y".to_owned(),
        "smoothed" => "rate(x[5m] smoothed)".to_owned(),
        "anchored" => "rate(x[5m] anchored)".to_owned(),
        _ => return None,
    })
}

/// S4: every pinned binary operator and keyword parses in PromQL mode (experimental on), or is documented.
#[test]
fn every_pinned_operator_and_keyword_parses_or_is_documented() {
    let documented = documented_gaps();
    let mut gaps = Vec::new();
    for key in ["binary_operators", "keywords"] {
        for token in names(key) {
            let Some(q) = probe_for(&token) else { continue };
            if parse_expr_experimental(&q, QueryLanguage::PromQl, true).is_err()
                && !documented.contains(&token)
            {
                gaps.push(format!("{token} ({q})"));
            }
        }
    }
    assert!(
        gaps.is_empty(),
        "pinned operators/keywords that do not parse and are undocumented: {gaps:?}"
    );
}

#[test]
fn s4_check_flags_a_name_that_is_neither_implemented_nor_documented() {
    let missing = unimplemented_names(
        &["no_such_function".to_owned()],
        &["no_such_agg".to_owned()],
    );
    assert_eq!(missing, ["no_such_function", "no_such_agg"]);
    assert!(!documented_gaps().contains(&"no_such_function".to_owned()));
    // `rate` appears in body text; that must not count as documenting a gap.
    assert!(!documented_gaps().contains(&"rate".to_owned()));
}

/// S3: a query PromQL accepts parses identically under ParQL.
#[test]
fn parql_accepts_every_valid_promql_query_with_same_tree() {
    let mut accepted = 0;
    let mut bad = Vec::new();
    for q in corpus() {
        let Ok(p) = parse_expr_in(&q, QueryLanguage::PromQl) else {
            continue;
        };
        accepted += 1;
        match parse_expr_in(&q, QueryLanguage::ParQl) {
            Err(e) => bad.push(format!("{q}: {e}")),
            Ok(l) if format_query_with_limit(&p, 10) != format_query_with_limit(&l, 10) => {
                bad.push(format!("{q}: tree differs"))
            }
            Ok(_) => {}
        }
    }
    assert!(
        bad.is_empty(),
        "ParQL diverges from PromQL on:\n{}",
        bad.join("\n")
    );
    assert!(accepted > 50, "corpus too small: {accepted}");
}

/// S3: the PromQL tree and the ParQL tree of one query evaluate to the same series, or both error.
#[test]
fn parql_and_promql_trees_evaluate_to_the_same_result() {
    const S: i64 = 1_000_000_000;
    let ctx = EvalContext {
        ts_ns: 100 * S,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let mut compared = 0;
    for q in corpus() {
        let (Ok(p), Ok(l)) = (
            parse_expr_in(&q, QueryLanguage::PromQl),
            parse_expr_in(&q, QueryLanguage::ParQl),
        ) else {
            continue;
        };
        // One fixture per query: two series under every identifier-like word of the query.
        let mut data = SeriesData::new();
        for w in q.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == ':')) {
            if w.is_empty() || w.starts_with(|c: char| c.is_ascii_digit()) {
                continue;
            }
            let series = (0..2)
                .map(|i| {
                    let ls = shared_labels(
                        LabelSet::try_from_iter(vec![("job".to_string(), format!("j{i}"))])
                            .unwrap(),
                    );
                    (
                        ls,
                        (0..=10)
                            .map(|t| (t * 10 * S, (t * (i + 1)) as f64))
                            .collect::<Vec<_>>(),
                    )
                })
                .collect();
            data.insert(w.to_owned(), series);
        }
        let ev = Evaluator::new(&data);
        let norm = |r: parqtel_core::Result<parqtel_query::ast::InstantVector>| {
            r.map(|v| {
                let mut s: Vec<String> =
                    v.series.iter().map(|(l, x)| format!("{l:?}={x}")).collect();
                s.sort();
                s
            })
            .map_err(|_| ())
        };
        assert_eq!(norm(ev.eval(&p, ctx)), norm(ev.eval(&l, ctx)), "{q}");
        compared += 1;
    }
    assert!(compared > 50, "corpus too small: {compared}");
}

/// S3: every ParQL-only function parses under ParQL and is rejected under PromQL.
#[test]
fn promql_rejects_parql_only_functions() {
    let only: Vec<_> = lookup_all()
        .into_iter()
        .filter(|f| f.modes == [Mode::ParQl])
        .collect();
    assert!(!only.is_empty());
    for f in only {
        let args: Vec<&str> = f
            .args
            .iter()
            .map(|a| match a {
                Arg::Vector => "x",
                Arg::Scalar => "1",
                Arg::Matrix => "x[5m]",
                Arg::String => "\"a\"",
            })
            .collect();
        let q = format!("{}({})", f.name, args.join(", "));
        assert!(
            parse_expr_in(&q, QueryLanguage::ParQl).is_ok(),
            "ParQL rejects {q}"
        );
        assert!(
            parse_expr_in(&q, QueryLanguage::PromQl).is_err(),
            "PromQL accepts {q}"
        );
    }
}

fn lookup_all() -> Vec<&'static parqtel_query::lang::FunctionSpec> {
    parqtel_query::lang::generated::FUNCTIONS.iter().collect()
}

/// W10: mutated queries never panic the parser or the evaluator, in either mode.
#[test]
fn mutated_queries_do_not_panic() {
    let mut data = SeriesData::new();
    let ls =
        shared_labels(LabelSet::try_from_iter(vec![("job".to_string(), "a".to_string())]).unwrap());
    let samples: Vec<(i64, f64)> = (0..10).map(|i| (i * 10_000_000_000, i as f64)).collect();
    for n in ["x", "foo", "metric", "up"] {
        data.insert(n.into(), vec![(ls.clone(), samples.clone())]);
    }
    let ev = Evaluator::new(&data);
    let ctx = EvalContext {
        ts_ns: 90_000_000_000,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    let mut state = 0x9e3779b97f4a7c15u64;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let junk: Vec<char> = "()[]{}\"'`,.:@+-*/%^=!~<>0123456789e_ \\".chars().collect();
    for q in corpus() {
        let base: Vec<char> = q.chars().collect();
        for _ in 0..8 {
            let mut m = base.clone();
            for _ in 0..1 + next() % 3 {
                if m.is_empty() {
                    break;
                }
                let i = (next() as usize) % m.len();
                match next() % 3 {
                    0 => {
                        m.remove(i);
                    }
                    1 => m.insert(i, junk[(next() as usize) % junk.len()]),
                    _ => m[i] = junk[(next() as usize) % junk.len()],
                }
            }
            let s: String = m.into_iter().collect();
            for lang in [QueryLanguage::PromQl, QueryLanguage::ParQl] {
                if let Ok(e) = parse_expr_in(&s, lang) {
                    let _ = format_query_with_limit(&e, 10);
                    let _ = ev.eval(&e, ctx);
                }
            }
        }
    }
}

/// W9: the hot evaluator paths stay inside a generous wall-clock bound on 200 series x 100 samples.
/// This catches order-of-magnitude regressions (an accidental O(n^2)), not small drifts.
#[test]
fn hot_paths_stay_within_bound() {
    let mut data = SeriesData::new();
    let mut counters = Vec::new();
    let mut buckets = Vec::new();
    for s in 0..200 {
        let ls = shared_labels(
            LabelSet::try_from_iter(vec![
                ("i".to_string(), s.to_string()),
                ("job".to_string(), format!("j{}", s % 5)),
            ])
            .unwrap(),
        );
        counters.push((
            ls,
            (0..100)
                .map(|t| (t * 10_000_000_000, (t * s) as f64))
                .collect::<Vec<_>>(),
        ));
    }
    for (le, k) in [("0.1", 1.0), ("1", 2.0), ("+Inf", 3.0)] {
        let ls = shared_labels(
            LabelSet::try_from_iter(vec![("le".to_string(), le.to_string())]).unwrap(),
        );
        buckets.push((
            ls,
            (0..100)
                .map(|t| (t * 10_000_000_000, (t as f64) * k))
                .collect::<Vec<_>>(),
        ));
    }
    data.insert("c".into(), counters);
    data.insert("h_bucket".into(), buckets);
    let ev = Evaluator::new(&data);
    let ctx = EvalContext {
        ts_ns: 990_000_000_000,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    for q in [
        "rate(c[5m])",
        "increase(c[5m])",
        "histogram_quantile(0.9, rate(h_bucket[5m]))",
        "topk(10, rate(c[5m]))",
        "c + on(i) c",
        "sum by (job) (rate(c[5m])) / ignoring(job) group_left sum(rate(c[5m]))",
    ] {
        let e = parse_expr_in(q, QueryLanguage::PromQl).unwrap();
        let t = std::time::Instant::now();
        for _ in 0..20 {
            ev.eval(&e, ctx).unwrap();
        }
        assert!(
            t.elapsed().as_secs() < 10,
            "{q} took {:?} for 20 evals",
            t.elapsed()
        );
    }
}
