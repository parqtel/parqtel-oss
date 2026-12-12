#![allow(clippy::unwrap_used, clippy::expect_used)]

//! Every in/out pair from Prometheus's `promql/parser/prettier_test.go`, run through
//! `format_query_with_limit` at Go's limit of 10. The pairs live in `golden/prettier_test_go.json`
//! and are extracted from the pinned source, so a mismatch names the Go test it came from.
//!
//! A case that does not match fails the test. `KNOWN_DIVERGENT` lists cases the port is known to
//! miss; the test also fails if a listed case starts matching, so the list must shrink as fixes land.

use parqtel_query::format::format_query_with_limit;
use parqtel_query::lang::QueryLanguage;
use parqtel_query::parser::parse_expr_in;
use std::collections::HashMap;

#[derive(serde::Deserialize)]
struct Case {
    test: String,
    input: String,
    expected: String,
}

/// Cases the port does not match yet, keyed by input, with the reason. Empty means full parity.
const KNOWN_DIVERGENT: &[(&str, &str)] = &[];

fn formatted(input: &str) -> Result<String, String> {
    parse_expr_in(input, QueryLanguage::PromQl)
        .map(|e| format_query_with_limit(&e, 10))
        .map_err(|e| e.to_string())
}

#[test]
fn every_prettier_test_go_case_matches_at_limit_10() {
    let cases: Vec<Case> =
        serde_json::from_str(include_str!("golden/prettier_test_go.json")).unwrap();
    let known: HashMap<&str, &str> = KNOWN_DIVERGENT.iter().copied().collect();

    let mut failures = Vec::new();
    let mut regressions = Vec::new();
    for c in &cases {
        let got = formatted(&c.input);
        let matches = got.as_deref() == Ok(c.expected.as_str());
        match (known.get(c.input.as_str()), matches) {
            (None, false) => failures.push(format!(
                "[{}] {:?}\n  got:  {:?}\n  want: {:?}",
                c.test, c.input, got, c.expected
            )),
            (Some(_), true) => regressions.push(format!("[{}] {:?} now matches", c.test, c.input)),
            _ => {}
        }
    }
    assert!(
        failures.is_empty(),
        "{} prettier_test.go cases differ:\n{}",
        failures.len(),
        failures.join("\n")
    );
    assert!(
        regressions.is_empty(),
        "remove these from KNOWN_DIVERGENT:\n{}",
        regressions.join("\n")
    );
}
