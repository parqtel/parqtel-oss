//! The one description of what a scan may skip.
//!
//! Each query language lowers its filter into a [`Pushdown`] tree, and the
//! scan conditions for every signal are derived from the tree here. The tree
//! only skips data: it must be *necessary* for the language's own row
//! predicate, which still decides each row. A lowering that cannot express a
//! condition says [`Pushdown::Opaque`]; that covers every negation.

use super::scanner::LogColumnPrefilter;
use super::series_index::{SeriesSelector, ValueTest};

/// A condition every row the query keeps satisfies.
pub enum Pushdown {
    /// Every part holds. Empty means no condition at all.
    And(Vec<Pushdown>),
    /// At least one part holds.
    Or(Vec<Pushdown>),
    /// `severity_number >= n`.
    MinSeverity(i32),
    /// The body contains this case-folded needle.
    BodyContains(String),
    /// The `service.name` column equals `value`.
    Service {
        value: String,
        /// The row also carries the attribute pair, so skip indexes may use it.
        /// Only sound where an empty value means present and empty.
        indexed: bool,
    },
    /// A label, attribute or resource attribute `name` equals `value`.
    Pair(String, String),
    /// A record's field of this bare name, its attribute or else its resource
    /// attribute, equals `value`.
    Field(String, String),
    /// A label passes a test that an absent label never does.
    LabelTest(String, ValueTest),
    /// The metric has this name, compared as the language compares it.
    MetricName(String),
    /// The row belongs to this trace.
    TraceId([u8; 16]),
    /// Something no scan can use.
    Opaque,
}

impl Pushdown {
    /// The conditions every matching row meets: this tree's conjuncts.
    fn conjuncts<'a>(&'a self, out: &mut Vec<&'a Pushdown>) {
        match self {
            Pushdown::And(parts) => parts.iter().for_each(|p| p.conjuncts(out)),
            leaf => out.push(leaf),
        }
    }

    fn leaves(&self) -> Vec<&Pushdown> {
        let mut out = Vec::new();
        self.conjuncts(&mut out);
        out
    }

    /// Log column conditions. `exact` is set when they say all the tree says.
    pub fn log_columns(&self) -> LogColumnPrefilter {
        let mut pre = LogColumnPrefilter {
            exact: true,
            ..Default::default()
        };
        // Whether columns and row lists together say all the tree says.
        let (mut listed, mut fields) = (true, false);
        for leaf in self.leaves() {
            match leaf {
                Pushdown::MinSeverity(min) => {
                    pre.min_severity = Some(pre.min_severity.map_or(*min, |m| m.max(*min)));
                }
                Pushdown::BodyContains(needle) => pre.body_contains_lower.push(needle.clone()),
                Pushdown::Service { value, indexed } => {
                    pre.service_equals.push(value.clone());
                    if *indexed {
                        pre.attr_equals
                            .push(("service.name".to_string(), value.clone()));
                    }
                }
                Pushdown::Pair(name, value) => {
                    // The all-zero id means "none", which indexes do not record.
                    let no_id = matches!(name.as_str(), "trace_id" | "span_id")
                        && value.bytes().all(|b| b == b'0');
                    if !no_id {
                        pre.attr_equals.push((name.clone(), value.clone()));
                    }
                    pre.exact = false;
                    listed = false;
                }
                Pushdown::Field(name, value) => {
                    pre.attr_equals.push((name.clone(), value.clone()));
                    pre.exact = false;
                    fields = true;
                }
                _ => {
                    pre.exact = false;
                    listed = false;
                }
            }
        }
        // A service pair only narrows here; its column decides it.
        pre.exact_with_lists = listed && fields;
        pre
    }

    /// Series narrowing for a metric scan. The caller adds its full matcher.
    pub fn series(&self) -> SeriesSelector {
        let mut selector = SeriesSelector::all();
        for leaf in self.leaves() {
            match leaf {
                Pushdown::Service { value, .. } => {
                    // An empty service also matches series without one, so it
                    // cannot be a posting lookup; it still prunes row groups.
                    if !value.is_empty() {
                        selector
                            .equals
                            .push(("service.name".to_string(), value.clone()));
                    }
                    selector.service.get_or_insert_with(|| value.clone());
                }
                Pushdown::Pair(name, value) | Pushdown::Field(name, value) => {
                    selector.equals.push((name.clone(), value.clone()));
                }
                Pushdown::LabelTest(name, test) => {
                    selector.value_tests.push((name.clone(), test.clone()));
                }
                _ => {}
            }
        }
        selector
    }

    /// The one metric every matching row belongs to, if the tree names it.
    pub fn metric_name(&self) -> Option<&str> {
        self.leaves().into_iter().find_map(|leaf| match leaf {
            Pushdown::MetricName(name) => Some(name.as_str()),
            _ => None,
        })
    }

    /// The traces that hold every matching row, if the tree bounds them.
    pub fn trace_ids(&self) -> Option<Vec<[u8; 16]>> {
        match self {
            Pushdown::TraceId(id) => Some(vec![*id]),
            Pushdown::And(parts) => parts.iter().find_map(Pushdown::trace_ids),
            // Bounded only when every branch is.
            Pushdown::Or(parts) => parts
                .iter()
                .map(Pushdown::trace_ids)
                .collect::<Option<Vec<_>>>()
                .map(|ids| ids.concat()),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Pushdown::{self, *};

    fn service(value: &str) -> Pushdown {
        Service {
            value: value.to_string(),
            indexed: false,
        }
    }

    #[test]
    fn only_conjuncts_narrow_and_anything_else_ends_exactness() {
        let tree = And(vec![MinSeverity(9), And(vec![service("a")])]);
        let pre = tree.log_columns();
        assert_eq!(pre.min_severity, Some(9));
        assert_eq!(pre.service_equals, ["a"]);
        assert!(pre.exact);

        for extra in [Opaque, Or(vec![MinSeverity(17), service("b")])] {
            let pre = And(vec![MinSeverity(9), extra]).log_columns();
            assert_eq!(pre.min_severity, Some(9));
            assert!(pre.service_equals.is_empty());
            assert!(!pre.exact);
        }
    }

    #[test]
    fn an_or_bounds_traces_only_when_every_branch_does() {
        let both = Or(vec![TraceId([1; 16]), And(vec![Opaque, TraceId([2; 16])])]);
        assert_eq!(both.trace_ids(), Some(vec![[1; 16], [2; 16]]));
        assert_eq!(Or(vec![TraceId([1; 16]), Opaque]).trace_ids(), None);
    }

    #[test]
    fn an_empty_service_is_not_a_posting_lookup() {
        let selector = service("").series();
        assert_eq!(selector.service.as_deref(), Some(""));
        assert!(selector.equals.is_empty());
    }
}
