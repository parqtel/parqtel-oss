//! Query parser: tokens to [`SearchQuery`] and [`Predicate`] trees.

use super::ast::{Atom, Clause, CmpOp, Predicate, SearchQuery, SearchTerm};
use super::logs::parse_legacy_selector;
use super::tokenize::{tokenize, FieldOp, Tok};
use parqtel_core::text::fold_case;
use parqtel_core::{Error, Result};

/// Parses a ParqtelQL search string. NEVER fails on content — only on
/// structurally impossible input (unbalanced quotes), where a best-effort
/// fallback returns the raw string as body terms.
pub fn parse_search(query: &str) -> SearchQuery {
    // `{}` / `{ ... }` / empty = no constraint (legacy empty-selector shape).
    let trimmed = query.trim();
    if trimmed.is_empty() || trimmed == "{}" {
        return SearchQuery::default();
    }
    if trimmed.starts_with('{') && trimmed.ends_with('}') {
        if let Ok(q) = parse_legacy_selector(trimmed) {
            return q;
        }
    }
    // ANDed atoms flatten into the lists; other shapes are kept as trees.
    match parse_predicate(trimmed) {
        Ok(pred) => {
            let mut q = SearchQuery::default();
            collect_and(&pred, &mut q);
            q
        }
        Err(_) => {
            // Lenient fallback: treat the whole input as body terms.
            let mut q = SearchQuery::default();
            for tok in trimmed.split_whitespace() {
                if !tok.is_empty() {
                    q.terms.push(SearchTerm {
                        text: fold_case(tok.trim_matches('"')),
                        negate: false,
                        phrase: false,
                        wildcard: false,
                        slop: None,
                    });
                }
            }
            q
        }
    }
}

impl SearchQuery {
    /// Refuses a pattern that does not compile, which would otherwise match
    /// nothing without saying why.
    pub fn check_patterns(&self) -> Result<()> {
        self.clauses.iter().try_for_each(check_clause)?;
        self.trees.iter().try_for_each(Predicate::check_patterns)
    }
}

impl Predicate {
    /// [`SearchQuery::check_patterns`] for a predicate tree.
    pub fn check_patterns(&self) -> Result<()> {
        match self {
            Predicate::And(all) | Predicate::Or(all) => {
                all.iter().try_for_each(Predicate::check_patterns)
            }
            Predicate::Not(inner) => inner.check_patterns(),
            Predicate::Atom(Atom::Clause(clause)) => check_clause(clause),
            Predicate::Atom(Atom::Term(_)) => Ok(()),
        }
    }
}

fn check_clause(clause: &Clause) -> Result<()> {
    match clause {
        Clause::Not(inner) => check_clause(inner)?,
        Clause::Re { regex, .. } => {
            regex::Regex::new(regex)
                .map_err(|e| Error::Validation(format!("invalid regex '{regex}': {e}")))?;
        }
        _ => {}
    }
    Ok(())
}

/// Parses a full boolean predicate tree with precedence
/// OR < implicit-AND < NOT. Returns Err only on tokenization failure.
pub fn parse_predicate(input: &str) -> Result<Predicate> {
    let toks = tokenize(input)?;
    let mut p = TreeParser { toks, pos: 0 };
    let pred = p.parse_or()?;
    if p.pos < p.toks.len() {
        return Err(Error::Validation("trailing tokens".into()));
    }
    Ok(pred)
}

struct TreeParser {
    toks: Vec<Tok>,
    pos: usize,
}

impl TreeParser {
    fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.pos)
    }

    fn parse_or(&mut self) -> Result<Predicate> {
        let mut branches = vec![self.parse_and()?];
        while matches!(self.peek(), Some(Tok::Or)) {
            self.pos += 1;
            branches.push(self.parse_and()?);
        }
        if branches.len() == 1 {
            Ok(branches
                .pop()
                .ok_or_else(|| Error::Validation("empty or".into()))?)
        } else {
            Ok(Predicate::Or(branches))
        }
    }

    fn parse_and(&mut self) -> Result<Predicate> {
        let mut parts = vec![self.parse_not()?];
        loop {
            match self.peek() {
                Some(Tok::And) => {
                    self.pos += 1;
                    parts.push(self.parse_not()?);
                }
                // implicit AND: a term/clause directly follows
                Some(Tok::Term(_)) | Some(Tok::Str(_)) | Some(Tok::Not) | Some(Tok::LParen) => {
                    parts.push(self.parse_not()?);
                }
                _ => break,
            }
        }
        if parts.len() == 1 {
            Ok(parts
                .pop()
                .ok_or_else(|| Error::Validation("empty and".into()))?)
        } else {
            Ok(Predicate::And(parts))
        }
    }

    fn parse_not(&mut self) -> Result<Predicate> {
        if matches!(self.peek(), Some(Tok::Not)) {
            self.pos += 1;
            return Ok(Predicate::Not(Box::new(self.parse_not()?)));
        }
        self.parse_atom()
    }

    fn parse_atom(&mut self) -> Result<Predicate> {
        match self.peek().cloned() {
            Some(Tok::LParen) => {
                self.pos += 1;
                let inner = self.parse_or()?;
                if !matches!(self.peek(), Some(Tok::RParen)) {
                    return Err(Error::Validation("missing )".into()));
                }
                self.pos += 1;
                Ok(inner)
            }
            Some(Tok::Str(s)) => {
                self.pos += 1;
                let slop = match self.peek() {
                    Some(&Tok::Slop(slop)) => {
                        self.pos += 1;
                        Some(slop)
                    }
                    _ => None,
                };
                Ok(Predicate::Atom(Atom::Term(SearchTerm {
                    text: fold_case(&s),
                    negate: false,
                    phrase: true,
                    wildcard: false,
                    slop,
                })))
            }
            Some(Tok::Term(t)) => {
                // Peek the NEXT token (without consuming the Term) so
                // build_field_clause sees the same [Term, Op, Value] shape
                // the flat parser did (it advances past all three).
                if let Some(Tok::Op(op)) = self.toks.get(self.pos + 1).cloned() {
                    if let Some((field, _)) = split_field(&t) {
                        let mut consumed = self.pos; // AT the Term, like the old parser
                        if let Some(clause) = build_field_clause(
                            &field,
                            op,
                            self.toks.get(self.pos + 2),
                            &mut consumed,
                        )? {
                            self.pos = consumed;
                            return Ok(Predicate::Atom(Atom::Clause(clause)));
                        }
                    }
                }
                self.pos += 1;
                Ok(Predicate::Atom(Atom::Term(build_term(&t, false)?)))
            }
            other => Err(Error::Validation(format!(
                "unexpected token {other:?} in predicate"
            ))),
        }
    }
}

/// Flattens an AND-only tree into a SearchQuery. Returns None when the
/// tree contains OR/Not (the caller must use the tree path).
fn collect_and(pred: &Predicate, q: &mut SearchQuery) {
    match pred {
        Predicate::And(parts) => parts.iter().for_each(|p| collect_and(p, q)),
        Predicate::Atom(Atom::Clause(c)) => q.clauses.push(c.clone()),
        Predicate::Atom(Atom::Term(t)) => q.terms.push(t.clone()),
        Predicate::Or(_) => q.trees.push(pred.clone()),
        Predicate::Not(inner) => match &**inner {
            // NOT of a single atom flattens to its inverse.
            Predicate::Atom(Atom::Clause(cl)) => {
                q.clauses.push(Clause::Not(Box::new(cl.clone())));
            }
            Predicate::Atom(Atom::Term(t)) => {
                let mut t = t.clone();
                t.negate = !t.negate;
                q.terms.push(t);
            }
            _ => q.trees.push(pred.clone()),
        },
    }
}

fn build_term(t: &str, negate_hint: bool) -> Result<SearchTerm> {
    let (text, negate) = if let Some(rest) = t.strip_prefix('-') {
        (rest, true)
    } else {
        (t, negate_hint)
    };
    let wildcard = text.contains('*');
    Ok(SearchTerm {
        text: fold_case(text.trim_matches('*')),
        negate,
        phrase: false,
        wildcard,
        slop: None,
    })
}

fn split_field(t: &str) -> Option<(String, &str)> {
    // field ops need the NEXT token to be an operator; this fn checks if
    // the current token looks like a field name (dotted idents).
    if t.is_empty() {
        return None;
    }
    let first = t.chars().next()?;
    if !(first.is_ascii_alphabetic() || first == '_') {
        return None;
    }
    if !t
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.')
    {
        return None;
    }
    Some((t.to_string(), ""))
}

/// Builds a clause for `field <op> <value>`; advances `i` past consumed
/// tokens. Returns None when the shape isn't a field op (value missing).
fn build_field_clause(
    field: &str,
    op: FieldOp,
    value_tok: Option<&Tok>,
    i: &mut usize,
) -> Result<Option<Clause>> {
    let Some(value_tok) = value_tok else {
        *i += 2;
        return Ok(Some(Clause::Exists {
            field: field.to_string(),
        }));
    };
    let value = match value_tok {
        Tok::Term(t) => t.clone(),
        Tok::Str(s) => s.clone(),
        _ => {
            *i += 2;
            return Ok(Some(Clause::Exists {
                field: field.to_string(),
            }));
        }
    };
    *i += 3;

    match op {
        FieldOp::Eq => {
            if value.contains('*') {
                let re = wildcard_to_regex(&value)?;
                Ok(Some(Clause::Re {
                    field: field.to_string(),
                    regex: re,
                }))
            } else {
                Ok(Some(Clause::Eq {
                    field: field.to_string(),
                    value,
                }))
            }
        }
        FieldOp::Ne => Ok(Some(Clause::Ne {
            field: field.to_string(),
            value,
        })),
        FieldOp::Re => Ok(Some(Clause::Re {
            field: field.to_string(),
            regex: value,
        })),
        FieldOp::Gt | FieldOp::Ge | FieldOp::Lt | FieldOp::Le => {
            // `severity >= WARN` style: threshold on the severity word.
            let level = (field == "severity" || field == "severity_text")
                // Compared, FATAL is its own level above ERROR.
                .then(|| match value.eq_ignore_ascii_case("FATAL") {
                    true => Some(21),
                    false => severity_rank(&value),
                })
                .flatten();
            if let Some(level) = level {
                // A level covers four severity numbers, `WARN` being 13 to 16.
                let (op, bound) = match op {
                    FieldOp::Ge => (CmpOp::Ge, level),
                    FieldOp::Gt => (CmpOp::Ge, level + 4),
                    FieldOp::Lt => (CmpOp::Lt, level),
                    _ => (CmpOp::Lt, level + 4),
                };
                return Ok(Some(Clause::Cmp {
                    field: "severity_number".into(),
                    op,
                    value: f64::from(bound),
                }));
            }
            let n: f64 = value.parse().map_err(|_| {
                Error::Validation(format!("field {field} needs a number after {op:?}"))
            })?;
            let cop = match op {
                FieldOp::Gt => CmpOp::Gt,
                FieldOp::Ge => CmpOp::Ge,
                FieldOp::Lt => CmpOp::Lt,
                _ => CmpOp::Le,
            };
            Ok(Some(Clause::Cmp {
                field: field.to_string(),
                op: cop,
                value: n,
            }))
        }
        FieldOp::Colon => {
            // range `a-b` / `[a..b]` or plain eq
            if let Some((min, max)) = parse_range(&value) {
                return Ok(Some(Clause::Range {
                    field: field.to_string(),
                    min,
                    max,
                }));
            }
            if value == "*" {
                return Ok(Some(Clause::Exists {
                    field: field.to_string(),
                }));
            }
            if value.contains('*') {
                let re = wildcard_to_regex(&value)?;
                return Ok(Some(Clause::Re {
                    field: field.to_string(),
                    regex: re,
                }));
            }
            if (field == "severity" || field == "severity_text") && severity_rank(&value).is_some()
            {
                return Ok(Some(Clause::SeverityMin(value)));
            }
            Ok(Some(Clause::Eq {
                field: field.to_string(),
                value,
            }))
        }
    }
}

pub fn severity_rank(sev: &str) -> Option<i32> {
    Some(match sev.to_ascii_uppercase().as_str() {
        "TRACE" | "VERBOSE" => 1,
        "DEBUG" => 5,
        "INFO" => 9,
        "WARN" | "WARNING" => 13,
        "ERROR" | "SEVERE" | "FATAL" => 17,
        _ => return None,
    })
}

fn parse_range(v: &str) -> Option<(f64, f64)> {
    let v = v.trim_matches(|c| c == '[' || c == ']').replace("..", "-");
    let (a, b) = v.split_once('-')?;
    let min: f64 = a.trim().parse().ok()?;
    let max: f64 = b.trim().parse().ok()?;
    Some((min, max))
}

fn wildcard_to_regex(pattern: &str) -> Result<String> {
    let mut re = String::from("^");
    for c in pattern.chars() {
        match c {
            '*' => re.push_str(".*"),
            '?' => re.push('.'),
            c => {
                if !c.is_ascii_alphanumeric() && c != '_' && c != '.' && c != '-' && c != '/' {
                    re.push('\\');
                }
                re.push(c);
            }
        }
    }
    re.push('$');
    // Compile check for sanity.
    regex::Regex::new(&re).map_err(|e| Error::Validation(format!("bad pattern: {e}")))?;
    Ok(re)
}

#[cfg(test)]
mod pattern_tests {
    use super::*;

    /// A pattern that does not compile is an error wherever it sits in the query.
    #[test]
    fn selector_operators_are_read_as_operators() {
        let clauses = |q: &str| format!("{:?}", parse_search(q).clauses);
        let eq = |q: &str, want: &str| assert_eq!(clauses(q), want, "{q}");
        let re = r#"Re { field: "a", regex: "^(?:x|y)$" }"#;
        eq(r#"{a=~"x|y"}"#, &format!("[{re}]"));
        eq(r#"{a~="x|y"}"#, &format!("[{re}]"));
        eq(r#"{a~ ="x|y"}"#, &format!("[{re}]"));
        eq(r#"{a!~"x|y"}"#, &format!("[Not({re})]"));
        let ne = r#"[Ne { field: "a", value: "x" }]"#;
        eq(r#"{a!="x"}"#, ne);
        eq(r#"{!a="x"}"#, ne);
        eq(r#"{a="x=~y"}"#, r#"[Eq { field: "a", value: "x=~y" }]"#);
        eq(
            r#"{a=~"x{1,3}", b="y"}"#,
            r#"[Re { field: "a", regex: "^(?:x{1,3})$" }, Eq { field: "b", value: "y" }]"#,
        );
    }

    #[test]
    fn a_broken_pattern_is_refused_not_matched_against_nothing() {
        for query in [
            "a=~\"(\"",
            "x a=~\"(\"",
            "b:1 OR a=~\"(\"",
            "NOT a=~\"[\"",
            "{a=~\"(\"}",
        ] {
            assert!(parse_search(query).check_patterns().is_err(), "{query}");
        }
        for query in ["a=~\"(x|y)\"", "a:pay* error", "OR ("] {
            assert!(parse_search(query).check_patterns().is_ok(), "{query}");
        }
    }
}
