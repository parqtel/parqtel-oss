//! In-process evaluator timings for the hot PromQL paths, to compare commits (compat spec S5).
//!
//! `cargo run --release -p parqtel-query --example bench_eval_paths -- [series] [samples] [iters]`
//!
//! Prints `name p50_us p99_us` per query: 200 series by default, 100 samples each, 50 iterations after a
//! warm-up. Build it at two commits and compare the same machine, same arguments.
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use parqtel_core::LabelSet;
use parqtel_query::ast::{shared_labels, EvalContext, SeriesData};
use parqtel_query::eval::Evaluator;
use parqtel_query::parser::parse_expr;
use std::time::Instant;

const S: i64 = 1_000_000_000;

fn main() {
    let arg = |i: usize, d: usize| {
        std::env::args()
            .nth(i)
            .and_then(|v| v.parse().ok())
            .unwrap_or(d)
    };
    let (series, samples, iters) = (arg(1, 200), arg(2, 100), arg(3, 50));
    let mut data = SeriesData::new();
    let mk = |kv: Vec<(String, String)>| shared_labels(LabelSet::try_from_iter(kv).unwrap());
    data.insert(
        "c".into(),
        (0..series)
            .map(|s| {
                let ls = mk(vec![
                    ("i".into(), s.to_string()),
                    ("job".into(), format!("j{}", s % 5)),
                ]);
                (
                    ls,
                    (0..samples)
                        .map(|t| (t as i64 * 10 * S, (t * (s + 1)) as f64))
                        .collect(),
                )
            })
            .collect(),
    );
    data.insert(
        "h_bucket".into(),
        [("0.1", 1.0), ("1", 2.0), ("+Inf", 3.0)]
            .iter()
            .map(|(le, k)| {
                (
                    mk(vec![("le".into(), (*le).into())]),
                    (0..samples)
                        .map(|t| (t as i64 * 10 * S, t as f64 * k))
                        .collect(),
                )
            })
            .collect(),
    );
    let ev = Evaluator::new(&data);
    let ctx = EvalContext {
        ts_ns: (samples as i64 - 1) * 10 * S,
        range_ns: 0,
        offset_ns: 0,
        subquery_step_ns: None,
    };
    for (name, q) in [
        ("selector", "c"),
        ("selector_named", "c{job=\"j1\"}"),
        ("rate", "rate(c[5m])"),
        ("increase", "increase(c[5m])"),
        ("sum_rate", "sum by (job) (rate(c[5m]))"),
        (
            "hist_quantile",
            "histogram_quantile(0.9, rate(h_bucket[5m]))",
        ),
        ("topk", "topk(10, rate(c[5m]))"),
        ("binary_on", "c + on(i) c"),
        ("avg_over_time", "avg_over_time(c[5m])"),
        ("range_only", "count_over_time(c[5m])"),
        ("selector_only_count", "count(c)"),
    ] {
        let e = parse_expr(q).unwrap();
        let n_out = ev.eval(&e, ctx).unwrap().series.len();
        for _ in 0..5 {
            ev.eval(&e, ctx).unwrap();
        }
        let mut t: Vec<u128> = (0..iters)
            .map(|_| {
                let s = Instant::now();
                ev.eval(&e, ctx).unwrap();
                s.elapsed().as_micros()
            })
            .collect();
        t.sort_unstable();
        println!(
            "{name:<16} p50_us {:>8} p99_us {:>8} series {n_out}",
            t[t.len() / 2],
            t[t.len() * 99 / 100]
        );
    }
}
