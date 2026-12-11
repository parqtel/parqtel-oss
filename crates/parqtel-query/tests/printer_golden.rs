//! Golden cases from Prometheus promql/parser/printer_test.go (TestExprString), run through the
//! PromQL parser and the canonical printer.
//!
//! Every case not in `KNOWN_DIVERGENT` must print exactly its expected output. Every listed case
//! must still diverge, so the list shrinks as cases are fixed. Reasons name the open todo:
//! `AST-DURATION` needs duration expressions kept as a tree (one AST change covering 24 cases).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use parqtel_query::lang::QueryLanguage;
use parqtel_query::parser::parse_expr_in;
use std::collections::HashMap;

#[derive(serde::Deserialize)]
struct Case {
    #[serde(rename = "in")]
    input: String,
    out: String,
}

/// Inputs that still diverge from Prometheus, with the reason each is open.
const KNOWN_DIVERGENT: &[(&str, &str)] = &[
    ("foo[step()]", "AST-DURATION"),
    ("foo[-step()]", "AST-DURATION"),
    ("foo[(step())]", "AST-DURATION"),
    ("foo[-(step())]", "AST-DURATION"),
    ("foo offset step()", "AST-DURATION"),
    ("foo offset -step()", "AST-DURATION"),
    ("foo offset (step())", "AST-DURATION"),
    ("foo offset -(step())", "AST-DURATION"),
    ("foo offset +(5)", "AST-DURATION"),
    ("foo offset -(5)", "AST-DURATION"),
    ("foo offset (5)", "AST-DURATION"),
    ("foo offset (5m)", "AST-DURATION"),
    ("foo[(5s)]", "AST-DURATION"),
    ("foo[(5m):(1m)]", "AST-DURATION"),
    ("foo offset +min_of(10s, 20s)", "AST-DURATION"),
    ("foo offset -min_of(10s, 20s)", "AST-DURATION"),
    (
        "foo offset -min_of(10s, +max_of(step() ^ 2, 2))",
        "AST-DURATION",
    ),
    ("foo[200-min_of(-step()^+step(),1)]", "AST-DURATION"),
    (
        "foo[200 - min_of(step() + 10s, -max_of(step() ^ 2, 3))]",
        "AST-DURATION",
    ),
    ("foo[range()]", "AST-DURATION"),
    ("foo[-range()]", "AST-DURATION"),
    ("foo offset range()", "AST-DURATION"),
    ("foo offset -range()", "AST-DURATION"),
    ("foo[max_of(range(), 5s)]", "AST-DURATION"),
];

/// Canonical output for an input, or the parse error text.
fn printed(input: &str) -> Result<String, String> {
    parse_expr_in(input, QueryLanguage::PromQl)
        .map(|e| e.to_promql())
        .map_err(|e| e.to_string())
}

#[test]
fn printer_matches_prometheus_test_expr_string_except_known_divergent() {
    let cases: Vec<Case> =
        serde_json::from_str(include_str!("golden/printer_test_go.json")).unwrap();
    let known: HashMap<&str, &str> = KNOWN_DIVERGENT.iter().copied().collect();
    // A listed input that is not in the golden set would never be checked, so it must exist.
    let inputs: std::collections::HashSet<&str> = cases.iter().map(|c| c.input.as_str()).collect();
    let missing: Vec<&str> = known
        .keys()
        .copied()
        .filter(|k| !inputs.contains(k))
        .collect();
    assert!(
        missing.is_empty(),
        "KNOWN_DIVERGENT entries not in the golden set: {missing:?}"
    );

    let mut regressions = Vec::new();
    let mut now_passing = Vec::new();
    for c in &cases {
        let matches = printed(&c.input).as_deref() == Ok(c.out.as_str());
        match (matches, known.contains_key(c.input.as_str())) {
            (true, false) => {}
            (false, false) => regressions.push(format!(
                "{:?}\n    want {:?}\n    got  {:?}",
                c.input,
                c.out,
                printed(&c.input)
            )),
            (true, true) => now_passing.push(c.input.clone()),
            (false, true) => {}
        }
    }
    assert!(
        regressions.is_empty(),
        "{} golden cases regressed:\n{}",
        regressions.len(),
        regressions.join("\n")
    );
    assert!(
        now_passing.is_empty(),
        "{} KNOWN_DIVERGENT cases now match; remove them from the list:\n{}",
        now_passing.len(),
        now_passing.join("\n")
    );
}
