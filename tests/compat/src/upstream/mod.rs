//! Runs selected statements from the pinned upstream Prometheus `promqltest` corpus against an
//! isolated Parqtel server. Upstream expectations are the oracle, so no Prometheus container runs.
//!
//! Supported: `load <step>` with plain series items (`v`, `_`, `vxN`, `v+dxN`, `v-dxN`),
//! `eval[_fail] instant [at <dur>] <query>` and `eval range from ... to ... step ... <query>`,
//! with finite float vector/matrix expectations. Unsupported fixture encodings (native
//! histograms, stale markers, quoted UTF-8 names, NaN/Inf load samples) and unsupported
//! assertions (annotations, strings, scalars) are SKIP with a reason.
//! For `eval_fail` only the presence of an error is compared; `expected_fail_*` text is ignored.
//!
//! Time: upstream starts at Unix 0, which Parqtel rejects, so upstream time `t` maps to `T0 + t`.

use crate::{fixture::T0, loader, normalise, oracle};
use anyhow::{anyhow, bail, Context, Result};
use serde_json::{json, Map, Value};
use std::{collections::BTreeSet, path::Path, process::Command, time::Duration};

pub const PINNED_COMMIT: &str = "e2e28adeee2c5883d000fc82aca6008cfbf7e96d";
pub const SOURCE: &str = "prometheus v3.16.0 promql/promqltest/testdata";

/// Selected statements: (test file, 1-based line of the eval command).
pub const SELECTED: &[(&str, usize)] = &[
    ("selectors.test", 7),
    ("selectors.test", 45),
    ("selectors.test", 51),
    ("operators.test", 997),
    ("operators.test", 1006),
];

/// Known deviations keyed `file:line`, each with its rationale. An entry that starts passing fails the run.
const KNOWN: &[(&str, &str)] = &[
    ("limit.test:34", "set operators (`and`) drop native-histogram series, so count(limitk(..) and http_requests) sees 6 of 8 series (compat/KNOWN_DEVIATIONS.md, Set operators and native histograms)"),
    ("limit.test:44", "set operators (`and`) drop native-histogram series, so count(limitk(..) and http_requests) sees 6 of 8 series (compat/KNOWN_DEVIATIONS.md, Set operators and native histograms)"),
    ("limit.test:110", "set operators (`and`) drop native-histogram series, so count(limitk(..) and http_requests) sees 6 of 8 series (compat/KNOWN_DEVIATIONS.md, Set operators and native histograms)"),
    ("limit.test:114", "set operators (`and`) drop native-histogram series, so count(limitk(..) and http_requests) sees 6 of 8 series (compat/KNOWN_DEVIATIONS.md, Set operators and native histograms)"),
    ("functions.test:1749", "year() with no argument reads the T0-shifted clock: upstream time 0 is 1970, the runner evaluates at T0 (2026)"),
    ("at_modifier.test:199", "time() in an @-modified subquery reads the shifted clock: upstream's unshifted time sums to about 2.9e3 and the engine's T0-shifted time multiplies that offset across the count, so the absolute-time sum cannot match"),
    ("at_modifier.test:203", "time() in an @-modified subquery reads the shifted clock: upstream's unshifted time sums to about 2.9e3 and the engine's T0-shifted time multiplies that offset across the count, so the absolute-time sum cannot match"),
    ("at_modifier.test:207", "timestamp() of an @-modified selector inside an @-modified subquery returns the shifted sample time, which is off by T0 from upstream's absolute time"),
    ("at_modifier.test:213", "timestamp() of an @-modified selector inside an @-modified subquery returns the shifted sample time, which is off by T0 from upstream's absolute time"),
    ("subquery.test:170", "quantile_over_time(time() / 1000, ...) reads the T0-shifted clock: upstream's unshifted time gives phi of about 0.25, the engine's T0 shift gives phi of about 1.77e6, so the engine returns +Inf where upstream returns the quantile"),
    ("subquery.test:173", "quantile_over_time(time() / 1000, ...) reads the T0-shifted clock: upstream's unshifted time gives phi of about 0.25, the engine's T0 shift gives phi of about 1.77e6, so the engine returns +Inf where upstream returns the quantile"),
    ("subquery.test:176", "quantile_over_time(time() / 1000, ...) reads the T0-shifted clock: upstream's unshifted time gives phi of about 0.25, the engine's T0 shift gives phi of about 1.77e6, so the engine returns +Inf where upstream returns the quantile"),
    ("subquery.test:179", "quantile_over_time(time() / 1000, ...) reads the T0-shifted clock: upstream's unshifted time gives phi of about 0.25, the engine's T0 shift gives phi of about 1.77e6, so the engine returns +Inf where upstream returns the quantile"),
    ("subquery.test:182", "quantile_over_time(time() / 1000, ...) reads the T0-shifted clock: upstream's unshifted time gives phi of about 0.25, the engine's T0 shift gives phi of about 1.77e6, so the engine returns +Inf where upstream returns the quantile"),
    ("subquery.test:185", "quantile_over_time(time() / 1000, ...) reads the T0-shifted clock: upstream's unshifted time gives phi of about 0.25, the engine's T0 shift gives phi of about 1.77e6, so the engine returns +Inf where upstream returns the quantile"),
    ("subquery.test:189", "quantile_over_time(time() / 1000, ...) reads the T0-shifted clock: upstream's unshifted time gives phi of about 0.25, the engine's T0 shift gives phi of about 1.77e6, so the engine returns +Inf where upstream returns the quantile"),
    ("functions.test:1591", "ts_of_min/max_over_time return the sample's absolute timestamp on the T0-shifted clock (got T0 + 30.159, want 30.159), the same absolute-time shift as timestamp() in at_modifier:207"),
    ("functions.test:1594", "ts_of_min/max_over_time return the sample's absolute timestamp on the T0-shifted clock (got T0 + 30.159, want 30.159), the same absolute-time shift as timestamp() in at_modifier:207"),
    ("functions.test:1458", "T0 is 1.77e9, so 3*time()^2 reaches about 9.4e18 where upstream's unshifted time stays near 3; the round() tolerance cannot absorb it"),
    ("functions.test:1463", "sin/cos of time()/60*2*pi() takes arguments near 1.85e8 rad under the T0 shift, where float resolution is about 3e-8, beyond round(..., 1e-14)"),
    ("functions.test:1467", "sin/cos of time()/60*2*pi() takes arguments near 1.85e8 rad under the T0 shift, where float resolution is about 3e-8, beyond round(..., 1e-14)"),
    ("functions.test:1471", "sin/cos of time()/60*2*pi() takes arguments near 1.85e8 rad under the T0 shift, where float resolution is about 3e-8, beyond round(..., 1e-14)"),
    ("functions.test:1476", "sin/cos of time()/60*2*pi() takes arguments near 1.85e8 rad under the T0 shift, where float resolution is about 3e-8, beyond round(..., 1e-14)"),
    ("functions.test:1480", "sin/cos of time()/60*2*pi() takes arguments near 1.85e8 rad under the T0 shift, where float resolution is about 3e-8, beyond round(..., 1e-14)"),
    ("functions.test:1484", "sin/cos of time()/60*2*pi() takes arguments near 1.85e8 rad under the T0 shift, where float resolution is about 3e-8, beyond round(..., 1e-14)"),
    ("functions.test:1489", "sin/cos of time()/60*2*pi() takes arguments near 1.85e8 rad under the T0 shift, where float resolution is about 3e-8, beyond round(..., 1e-14)"),
    ("functions.test:1493", "sin/cos of time()/60*2*pi() takes arguments near 1.85e8 rad under the T0 shift, where float resolution is about 3e-8, beyond round(..., 1e-14)"),
    ("functions.test:1497", "sin/cos of time()/60*2*pi() takes arguments near 1.85e8 rad under the T0 shift, where float resolution is about 3e-8, beyond round(..., 1e-14)"),
];

type Labels = Vec<(String, String)>;
type Samples = Vec<Option<f64>>;

#[derive(Default)]
struct Block {
    taint: Option<String>,
    loads: Vec<Load>,
    evals: Vec<(usize, Result<Eval, String>)>,
}

#[derive(Clone)]
struct Load {
    step_ms: i64,
    series: Vec<Series>,
    /// Histogram series, sent over OTLP (custom buckets) or remote write (exponential).
    hist_series: Vec<HistSeries>,
}

/// One histogram series: per step, `None` where omitted.
#[derive(Clone)]
struct HistSeries {
    name: String,
    labels: Labels,
    samples: Vec<Option<HistSample>>,
}

#[derive(Clone)]
enum HistSample {
    Custom(NhcbSample),
    Exponential(ExpSample),
}

/// Custom-bucket sample: `buckets` includes the +Inf bucket after all `bounds`.
#[derive(Clone)]
struct NhcbSample {
    count: f64,
    sum: f64,
    bounds: Vec<f64>,
    buckets: Vec<f64>,
}

#[derive(Clone)]
struct ExpSample {
    schema: i32,
    count: f64,
    sum: f64,
    zero_count: f64,
    zero_threshold: f64,
    positive: Vec<(i32, f64)>,
    negative: Vec<(i32, f64)>,
}

#[derive(Clone)]
struct Series {
    name: String,
    labels: Labels,
    samples: Samples,
}

struct Eval {
    query: String,
    at_s: i64,
    range: Option<(i64, i64, i64)>,
    expect: Expect,
    /// `expect ordered`: the vector result must list its series in the expected order (test.go:1362).
    ordered: bool,
}

enum Expect {
    Error,
    Vector(Vec<(Labels, Samples)>),
    Scalar(f64),
}

enum Outcome {
    Pass,
    Fail(String),
    KnownFail(String),
    Skip(String),
}

fn selected(file: &str, line: usize) -> bool {
    SELECTED.iter().any(|(f, l)| *f == file && *l == line)
}

/// Command keywords match as whole first tokens, so a metric named `loadavg` is still a series line.
fn is_command(line: &str) -> bool {
    line == "clear"
        || matches!(
            line.split_whitespace().next(),
            Some(
                "load"
                    | "load_with_nhcb"
                    | "eval"
                    | "eval_fail"
                    | "eval_warn"
                    | "eval_info"
                    | "eval_ordered"
            )
        )
}

fn parse(text: &str) -> Vec<Block> {
    let lines: Vec<&str> = text.lines().collect();
    let mut blocks = Vec::new();
    let mut cur = Block::default();
    let mut i = 0;
    while i < lines.len() {
        let line = lines[i].trim();
        i += 1;
        let lineno = i;
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut body = Vec::new();
        while i < lines.len() {
            let b = lines[i].trim();
            if b.is_empty() || b.starts_with('#') || is_command(b) {
                break;
            }
            body.push(b);
            i += 1;
        }
        let word = line.split_whitespace().next().unwrap_or_default();
        if line == "clear" {
            blocks.push(std::mem::take(&mut cur));
        } else if word.starts_with("load") {
            // A load after an eval applies from its position in the file, so the evals before it must
            // not see it. Close the block and carry the loads gathered so far into a new one.
            if !cur.evals.is_empty() {
                // The closed block keeps its loads and taint; the new one starts with copies of both.
                let (loads, taint) = (cur.loads.clone(), cur.taint.clone());
                blocks.push(std::mem::take(&mut cur));
                cur.loads = loads;
                cur.taint = taint;
            }
            match parse_load(line, &body) {
                Ok(load) => cur.loads.push(load),
                Err(e) => taint(&mut cur, format!("line {lineno}: {e:#}")),
            }
        } else if word.starts_with("eval") {
            cur.evals.push((
                lineno,
                parse_eval(line, &body).map_err(|e| format!("line {lineno}: {e:#}")),
            ));
        } else {
            taint(&mut cur, format!("line {lineno}: unsupported command"));
        }
    }
    blocks.push(cur);
    blocks
}

fn taint(block: &mut Block, reason: String) {
    if block.taint.is_none() {
        block.taint = Some(reason);
    }
}

/// Builds native histogram series from classic `<name>_bucket{le=...}` series (upstream
/// `load_with_nhcb`): series that differ only by `le` form one histogram per step. Cumulative
/// `le` counts become per-bucket counts, and `+Inf` is the last bucket. Series that are not
/// `_bucket` series, or whose `le` does not parse, are left out.
fn nhcb_from_buckets(series: &[Series]) -> Result<Vec<HistSeries>> {
    use std::collections::BTreeMap;
    // group key: base name + the non-`le` labels; value: (le, samples) pairs
    let mut groups: BTreeMap<(String, Labels), Vec<(f64, Samples)>> = BTreeMap::new();
    for s in series {
        let Some(base) = s.name.strip_suffix("_bucket") else {
            continue;
        };
        let Some(le) = s
            .labels
            .iter()
            .find(|(k, _)| k == "le")
            .map(|(_, v)| v.as_str())
        else {
            continue;
        };
        let le: f64 = match le.parse() {
            Ok(v) if !f64::is_nan(v) => v,
            _ => continue,
        };
        let others: Labels = s
            .labels
            .iter()
            .filter(|(k, _)| k != "le")
            .cloned()
            .collect();
        groups
            .entry((base.to_string(), others))
            .or_default()
            .push((le, s.samples.clone()));
    }
    // `_count` and `_sum` series with the same base name and labels supply the histogram's count and sum.
    let mut totals: BTreeMap<(String, Labels, &str), Samples> = BTreeMap::new();
    for s in series {
        for suffix in ["_count", "_sum"] {
            if let Some(base) = s.name.strip_suffix(suffix) {
                totals.insert(
                    (base.to_string(), s.labels.clone(), suffix),
                    s.samples.clone(),
                );
            }
        }
    }
    let mut out = Vec::new();
    for ((base, labels), mut buckets) in groups {
        buckets.sort_by(|a, b| a.0.total_cmp(&b.0));
        // Equal `le` values are one bucket: upstream convertnhcb SetBucketCount ignores a duplicate
        // bound, so the first series with it wins (`0.2`, `2e-1`, `2.0e-1`; `+Inf` and `+inf`).
        buckets.dedup_by(|later, kept| later.0 == kept.0);
        // Without a `+Inf` series the +Inf bucket is empty.
        let has_inf = buckets.last().is_some_and(|(le, _)| le.is_infinite());
        let bounds: Vec<f64> = buckets
            .iter()
            .filter(|(le, _)| le.is_finite())
            .map(|(le, _)| *le)
            .collect();
        let steps = buckets.iter().map(|(_, s)| s.len()).min().unwrap_or(0);
        let mut samples = Vec::with_capacity(steps);
        for i in 0..steps {
            // cumulative counts per `le`; a missing step on any bucket omits the whole histogram step
            let cumulative: Option<Vec<f64>> = buckets.iter().map(|(_, s)| s[i]).collect();
            match cumulative {
                Some(c) if c.iter().all(|v| v.is_finite()) => {
                    let mut per_bucket = Vec::with_capacity(c.len());
                    let mut prev = 0.0;
                    for v in &c {
                        per_bucket.push(v - prev);
                        prev = *v;
                    }
                    if !has_inf {
                        per_bucket.push(0.0);
                    }
                    let total = prev;
                    // Upstream TempHistogram defaults: count is the +Inf (total) bucket, sum is 0, when the
                    // `_count` or `_sum` series is absent (histograms.test:8, :1100).
                    let count = totals
                        .get(&(base.clone(), labels.clone(), "_count"))
                        .and_then(|c| c.get(i).copied().flatten())
                        .unwrap_or(total);
                    let sum = totals
                        .get(&(base.clone(), labels.clone(), "_sum"))
                        .and_then(|c| c.get(i).copied().flatten())
                        .unwrap_or(0.0);
                    samples.push(Some(HistSample::Custom(NhcbSample {
                        count,
                        sum,
                        bounds: bounds.clone(),
                        buckets: per_bucket,
                    })));
                }
                _ => samples.push(None),
            }
        }
        out.push(HistSeries {
            name: base,
            labels,
            samples,
        });
    }
    Ok(out)
}

fn parse_load(head: &str, body: &[&str]) -> Result<Load> {
    let (kw, step) = head.split_once(char::is_whitespace).unwrap_or((head, ""));
    let nhcb = match kw {
        "load" => false,
        "load_with_nhcb" => true,
        _ => bail!("{kw} is not supported"),
    };
    let step_ms = duration_ms(step.trim())?;
    if step_ms <= 0 {
        bail!("load step must be positive");
    }
    let mut series = Vec::new();
    let mut hist_series = Vec::new();
    for line in body {
        if line.contains("{{") {
            hist_series
                .push(parse_hist_series(line).with_context(|| format!("load series {line:?}"))?);
            continue;
        }
        let s = parse_series(line).with_context(|| format!("load series {line:?}"))?;
        if s.name.is_empty() {
            bail!("load series without a metric name: {line:?}");
        }
        series.push(s);
    }
    if nhcb {
        // The classic series stay as they are; each `_bucket` group also becomes one native histogram series.
        hist_series.extend(nhcb_from_buckets(&series)?);
    }
    Ok(Load {
        step_ms,
        series,
        hist_series,
    })
}

fn parse_eval(head: &str, body: &[&str]) -> Result<Eval> {
    let (kw, rest) = head.split_once(char::is_whitespace).unwrap_or((head, ""));
    let mut fail = match kw {
        "eval" => false,
        "eval_fail" => true,
        other => bail!("eval modifier {other:?} is not supported"),
    };
    let rest = rest.trim_start();
    let (at_s, range, query) = if let Some(rest) = rest.strip_prefix("instant") {
        let rest = rest.trim_start();
        match rest.strip_prefix("at ") {
            Some(after) => {
                let (at, q) = after
                    .trim_start()
                    .split_once(char::is_whitespace)
                    .ok_or_else(|| anyhow!("eval has no query"))?;
                (duration_s(at)?, None, q.trim())
            }
            None => (0, None, rest),
        }
    } else if let Some(rest) = rest.strip_prefix("range from ") {
        let (from, rest) = rest
            .split_once(" to ")
            .ok_or_else(|| anyhow!("range has no to"))?;
        let (to, rest) = rest
            .split_once(" step ")
            .ok_or_else(|| anyhow!("range has no step"))?;
        let (step, query) = rest
            .split_once(char::is_whitespace)
            .ok_or_else(|| anyhow!("range has no query"))?;
        let (from, to, step) = (duration_s(from)?, duration_s(to)?, duration_s(step)?);
        if step <= 0 || to < from {
            bail!("invalid range bounds or step");
        }
        (to, Some((from, to, step)), query.trim())
    } else {
        bail!("only instant and range evals are supported");
    };
    if query.is_empty() {
        bail!("eval has no query");
    }
    fail |= body.contains(&"expect fail");
    if fail {
        return Ok(Eval {
            query: query.into(),
            at_s,
            range,
            expect: Expect::Error,
            ordered: false,
        });
    }
    let ordered = body.contains(&"expect ordered");
    let mut vector = Vec::new();
    for l in body {
        if l.starts_with("expect") {
            if *l == "expect ordered" {
                continue;
            }
            bail!("{l:?} is not compared");
        }
        if let (Ok(v), 1, None) = (l.parse::<f64>(), body.len(), range) {
            return Ok(Eval {
                query: query.into(),
                at_s,
                range,
                expect: Expect::Scalar(v),
                ordered: false,
            });
        }
        if range.is_some() && l.parse::<f64>().is_ok() {
            bail!("scalar expectation in a range eval is not run");
        }
        if l.parse::<f64>().is_ok() {
            bail!("scalar expectation mixed with series is not supported");
        }
        let s = parse_series(l).with_context(|| format!("expectation {l:?}"))?;
        if (range.is_none() && !matches!(s.samples.as_slice(), [Some(_)]))
            || range.is_some_and(|(from, to, step)| {
                s.samples.len() != ((to - from) / step + 1) as usize
            })
        {
            bail!("expectation {l:?} has the wrong number of values");
        }
        let mut labels = s.labels;
        if !s.name.is_empty() {
            labels.push(("__name__".into(), s.name));
        }
        vector.push((labels, s.samples));
    }
    Ok(Eval {
        query: query.into(),
        at_s,
        range,
        expect: Expect::Vector(vector),
        ordered,
    })
}

fn is_name(s: &str) -> bool {
    let mut c = s.chars();
    matches!(c.next(), Some(f) if f.is_ascii_alphabetic() || f == '_')
        && c.all(|f| f.is_ascii_alphanumeric() || f == '_')
}

fn duration_s(s: &str) -> Result<i64> {
    let ms = duration_ms(s)?;
    if ms % 1000 != 0 {
        bail!("duration {s:?} is not whole seconds");
    }
    Ok(ms / 1000)
}

fn duration_ms(s: &str) -> Result<i64> {
    if s == "0" {
        return Ok(0);
    }
    let mut rest = s;
    let mut total = 0;
    if rest.is_empty() {
        bail!("empty duration");
    }
    while !rest.is_empty() {
        let digits = rest
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(rest.len());
        if digits == 0 {
            bail!("bad duration {s:?}");
        }
        let n: i64 = rest[..digits].parse()?;
        let after = &rest[digits..];
        let unit_len = after
            .find(|c: char| c.is_ascii_digit())
            .unwrap_or(after.len());
        let (unit, tail) = after.split_at(unit_len);
        total += n * match unit {
            "ms" => 1,
            "s" => 1_000,
            "m" => 60_000,
            "h" => 3_600_000,
            "d" => 86_400_000,
            "w" => 604_800_000,
            other => bail!("unknown duration unit {other:?} in {s:?}"),
        };
        rest = tail;
    }
    Ok(total)
}

/// `name{labels} items...` → name, labels (no `__name__`), and the expanded samples.
fn parse_series(line: &str) -> Result<Series> {
    let name_end = line
        .find(|c: char| c == '{' || c.is_whitespace())
        .unwrap_or(line.len());
    let (name, mut rest) = line.split_at(name_end);
    if !name.is_empty() && !is_name(name) {
        bail!("metric name {name:?} needs quoted UTF-8 syntax, which is not supported");
    }
    let mut labels = Labels::new();
    if let Some(body) = rest.strip_prefix('{') {
        let (pairs, after) = parse_labels(body)?;
        labels = pairs;
        rest = after;
    }
    let mut samples = Vec::new();
    for item in rest.split_whitespace() {
        samples.extend(expand_item(item)?);
    }
    Ok(Series {
        name: name.to_string(),
        labels,
        samples,
    })
}

/// Parses `k="v", ...}` after the opening brace. Returns the pairs and the text after `}`.
fn parse_labels(body: &str) -> Result<(Labels, &str)> {
    let mut out = Labels::new();
    let mut s = body;
    loop {
        s = s.trim_start();
        if let Some(after) = s.strip_prefix('}') {
            return Ok((out, after));
        }
        let (key, after_key) = s
            .split_once('=')
            .ok_or_else(|| anyhow!("label matcher without '='"))?;
        let key = key.trim();
        if !is_name(key) {
            bail!("label name {key:?} needs quoted UTF-8 syntax, which is not supported");
        }
        let value = after_key.trim_start();
        if !value.starts_with('"') {
            bail!("label {key} value is not quoted");
        }
        let end = quoted_end(value)?;
        let v: String = serde_json::from_str(&value[..end])?;
        out.push((key.to_string(), v));
        s = value[end..].trim_start().trim_start_matches(',');
    }
}

/// Byte index just past the closing quote of the string that starts at `s[0]`.
fn quoted_end(s: &str) -> Result<usize> {
    let mut escaped = false;
    for (i, c) in s.char_indices().skip(1) {
        match (escaped, c) {
            (true, _) => escaped = false,
            (false, '\\') => escaped = true,
            (false, '"') => return Ok(i + 1),
            _ => {}
        }
    }
    bail!("unterminated label value")
}

/// Parses one native histogram series line: `name{labels} {{...}} {{...}}xN ...`.
fn parse_hist_series(line: &str) -> Result<HistSeries> {
    let name_end = line
        .find(|c: char| c == '{' || c.is_whitespace())
        .unwrap_or(line.len());
    let (name, mut rest) = line.split_at(name_end);
    if !is_name(name) {
        bail!("metric name {name:?} needs quoted UTF-8 syntax, which is not supported");
    }
    let mut labels = Labels::new();
    if let Some(body) = rest.strip_prefix('{') {
        // A `{` directly after the name is a label set only when it is not a histogram item.
        if !body.starts_with('{') {
            let (pairs, after) = parse_labels(body)?;
            labels = pairs;
            rest = after;
        }
    }
    let mut samples = Vec::new();
    for item in split_items(rest) {
        samples.extend(expand_hist_item(&item)?);
    }
    Ok(HistSeries {
        name: name.to_string(),
        labels,
        samples,
    })
}

/// Splits a series body on whitespace, keeping each `{{...}}` item whole.
fn split_items(rest: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut depth = 0usize;
    for c in rest.chars() {
        match c {
            '{' => {
                depth += 1;
                cur.push(c);
            }
            '}' => {
                depth = depth.saturating_sub(1);
                cur.push(c);
            }
            c if c.is_whitespace() && depth == 0 => {
                if !cur.is_empty() {
                    out.push(std::mem::take(&mut cur));
                }
            }
            c => cur.push(c),
        }
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

/// Expands a histogram item, including `{{base}}+{{increment}}xN` runs.
fn expand_hist_item(item: &str) -> Result<Vec<Option<HistSample>>> {
    if item == "_" {
        return Ok(vec![None]);
    }
    if let Some(n) = item.strip_prefix("_x") {
        return Ok(vec![None; count(n)?]);
    }
    if let Some((first, rest)) = item.split_once("}}+{{") {
        let (step, n) = rest
            .rsplit_once("}}x")
            .ok_or_else(|| anyhow!("histogram run {item:?} needs an xN repeat"))?;
        let base = parse_hist_item(&[first, "}}"].concat())?;
        let inc = parse_hist_item(&["{{", step, "}}"].concat())?;
        let mut out = vec![Some(base.clone())];
        let mut cur = base;
        for _ in 0..count(n)? {
            cur = add_hist(&cur, &inc)?;
            out.push(Some(cur.clone()));
        }
        return Ok(out);
    }
    let (body, reps) = match item.rsplit_once('x') {
        Some((body, n)) if body.ends_with("}}") => (body, count(n)? + 1),
        _ => (item, 1),
    };
    Ok(vec![Some(parse_hist_item(body)?); reps])
}

fn parse_hist_item(item: &str) -> Result<HistSample> {
    let inner = item
        .strip_prefix("{{")
        .and_then(|b| b.strip_suffix("}}"))
        .ok_or_else(|| anyhow!("histogram item {item:?} is not {{...}}"))?;
    let (mut sum, mut count_v, mut bounds, mut buckets, mut negative) =
        (0.0, 0.0, Vec::new(), Vec::new(), Vec::new());
    let (mut schema, mut offset, mut n_offset) = (0, 0, 0);
    let (mut zero_count, mut zero_threshold) = (0.0, 0.0);
    for field in split_fields(inner) {
        let (k, v) = field
            .split_once(':')
            .ok_or_else(|| anyhow!("histogram field {field:?} has no ':'"))?;
        match k {
            "schema" => schema = v.parse::<i32>().with_context(|| format!("schema {v:?}"))?,
            "sum" => sum = num(v)?,
            "count" => count_v = num(v)?,
            "z_bucket" => zero_count = num(v)?,
            "z_bucket_w" => zero_threshold = num(v)?,
            "custom_values" => bounds = parse_list(v)?,
            "buckets" => buckets = parse_list(v)?,
            "offset" => offset = v.parse::<i32>().with_context(|| format!("offset {v:?}"))?,
            "n_buckets" => negative = parse_list(v)?,
            "n_offset" => {
                n_offset = v
                    .parse::<i32>()
                    .with_context(|| format!("n_offset {v:?}"))?
            }
            "counter_reset_hint" => bail!("counter_reset_hint is not supported (#122)"),
            other => bail!("histogram field {other:?} is not supported"),
        }
    }
    if schema == -53 {
        let offset =
            usize::try_from(offset).context("custom-bucket offset must be non-negative")?;
        let total = bounds.len() + 1;
        if offset + buckets.len() > total {
            bail!(
                "histogram span {offset}+{} overruns {total} buckets",
                buckets.len()
            );
        }
        let mut full = vec![0.0; total];
        full[offset..offset + buckets.len()].copy_from_slice(&buckets);
        Ok(HistSample::Custom(NhcbSample {
            count: count_v,
            sum,
            bounds,
            buckets: full,
        }))
    } else {
        if !(-4..=8).contains(&schema) || !bounds.is_empty() {
            bail!("unsupported exponential histogram schema {schema} or custom bounds");
        }
        let indexed = |offset: i32, values: Vec<f64>| -> Result<Vec<(i32, f64)>> {
            values
                .into_iter()
                .enumerate()
                .map(|(i, value)| {
                    let index = i32::try_from(i)
                        .ok()
                        .and_then(|i| offset.checked_add(i))
                        .context("histogram bucket index out of range")?;
                    Ok((index, value))
                })
                .collect()
        };
        Ok(HistSample::Exponential(ExpSample {
            schema,
            count: count_v,
            sum,
            zero_count,
            zero_threshold,
            positive: indexed(offset, buckets)?,
            negative: indexed(n_offset, negative)?,
        }))
    }
}

/// Splits histogram fields on whitespace, but not inside `[...]`, so `custom_values:[5 10]` stays whole.
fn split_fields(inner: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut depth = 0usize;
    for c in inner.chars() {
        match c {
            '[' => {
                depth += 1;
                cur.push(c);
            }
            ']' => {
                depth = depth.saturating_sub(1);
                cur.push(c);
            }
            c if c.is_whitespace() && depth == 0 => {
                if !cur.is_empty() {
                    out.push(std::mem::take(&mut cur));
                }
            }
            c => cur.push(c),
        }
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

/// Adds a histogram increment, reconciling exponential buckets by index at the coarser schema.
fn add_hist(a: &HistSample, b: &HistSample) -> Result<HistSample> {
    match (a, b) {
        (HistSample::Custom(a), HistSample::Custom(b)) => {
            if a.bounds != b.bounds || a.buckets.len() != b.buckets.len() {
                bail!("histogram step has different custom bounds");
            }
            Ok(HistSample::Custom(NhcbSample {
                count: a.count + b.count,
                sum: a.sum + b.sum,
                bounds: a.bounds.clone(),
                buckets: a
                    .buckets
                    .iter()
                    .zip(&b.buckets)
                    .map(|(x, y)| x + y)
                    .collect(),
            }))
        }
        (HistSample::Exponential(a), HistSample::Exponential(b)) => {
            if a.schema > b.schema {
                bail!("cannot merge from schema {} to {}", b.schema, a.schema);
            }
            if a.zero_threshold != b.zero_threshold {
                bail!("histogram step has different zero-bucket widths");
            }
            let merge = |left: &[(i32, f64)], right: &[(i32, f64)]| {
                let mut buckets = std::collections::BTreeMap::new();
                for &(idx, count) in left {
                    *buckets.entry(idx).or_insert(0.0) += count;
                }
                for &(idx, count) in right {
                    let shift = (b.schema - a.schema) as u32;
                    // Prometheus's exponential bucket reduction rounds the upper index upward.
                    let idx = if shift == 0 {
                        idx
                    } else {
                        (idx - 1).div_euclid(1 << shift) + 1
                    };
                    *buckets.entry(idx).or_insert(0.0) += count;
                }
                buckets.into_iter().collect()
            };
            Ok(HistSample::Exponential(ExpSample {
                schema: a.schema,
                count: a.count + b.count,
                sum: a.sum + b.sum,
                zero_count: a.zero_count + b.zero_count,
                zero_threshold: a.zero_threshold,
                positive: merge(&a.positive, &b.positive),
                negative: merge(&a.negative, &b.negative),
            }))
        }
        _ => bail!("histogram step mixes custom and exponential schemas"),
    }
}

/// Parses `[a b c]` into floats.
fn parse_list(v: &str) -> Result<Vec<f64>> {
    let inner = v
        .strip_prefix('[')
        .and_then(|x| x.strip_suffix(']'))
        .ok_or_else(|| anyhow!("list {v:?} needs [ ]"))?;
    inner.split_whitespace().map(num).collect()
}

/// One series item, expanded to one sample per step. Mirrors upstream `series_item`:
/// `_` omitted, `_xN` N omitted, `v` one sample, `vxN` N+1 copies, `v+dxN` / `v-dxN` a run.
fn expand_item(item: &str) -> Result<Samples> {
    if item == "_" {
        return Ok(vec![None]);
    }
    if let Some(n) = item.strip_prefix("_x") {
        return Ok(vec![None; count(n)?]);
    }
    // A stale run repeats the exact NaN constant; the arithmetic below would drop its payload.
    if let Some(rest) = item.strip_prefix("stale") {
        let extra = match rest {
            "" => 0,
            r => count(
                r.strip_prefix('x')
                    .ok_or_else(|| anyhow!("invalid stale item {item:?}"))?,
            )?,
        };
        return Ok(vec![Some(f64::from_bits(0x7ff0_0000_0000_0002)); extra + 1]);
    }
    let (body, reps) = match item.rsplit_once('x') {
        Some((body, n)) => (body, Some(count(n)?)),
        None => (item, None),
    };
    // A sign right after an exponent letter belongs to the number, not to a step.
    let bytes = body.as_bytes();
    let split = (1..bytes.len())
        .find(|&i| matches!(bytes[i], b'+' | b'-') && !matches!(bytes[i - 1], b'e' | b'E'));
    let (base, step) = match split {
        Some(i) => (num(&body[..i])?, Some(num(&body[i..])?)),
        None => (num(body)?, None),
    };
    match (reps, step) {
        (None, None) => Ok(vec![Some(base)]),
        (Some(n), step) => {
            // Go (generated_parser.y `series_value signed_number TIMES`): append, then `$1 += $2`.
            let mut value = base;
            let step = step.unwrap_or(0.0);
            Ok((0..=n)
                .map(|_| {
                    let out = Some(value);
                    value += step;
                    out
                })
                .collect())
        }
        (None, Some(_)) => bail!("step item {item:?} needs a repeat count"),
    }
}

fn count(s: &str) -> Result<usize> {
    s.parse::<usize>()
        .map_err(|_| anyhow!("invalid repeat count {s:?}"))
}

fn num(s: &str) -> Result<f64> {
    // Prometheus's stale marker is a specific NaN bit pattern, not the parsed token.
    if s == "stale" {
        return Ok(f64::from_bits(0x7ff0_0000_0000_0002));
    }
    s.parse::<f64>()
        .map_err(|_| anyhow!("invalid number {s:?}"))
}

/// Protobuf varint (LEB128) for a length or a 64-bit value.
fn varint(mut v: u64, out: &mut Vec<u8>) {
    loop {
        let b = (v & 0x7f) as u8;
        v >>= 7;
        if v == 0 {
            out.push(b);
            return;
        }
        out.push(b | 0x80);
    }
}

/// One length-delimited protobuf field: tag byte, length, payload.
fn field_len(tag: u8, payload: &[u8], out: &mut Vec<u8>) {
    out.push(tag);
    varint(payload.len() as u64, out);
    out.extend_from_slice(payload);
}

/// Prometheus `Label`: field 1 name, field 2 value (both strings).
fn label_bytes(name: &str, value: &str) -> Vec<u8> {
    let mut label = Vec::new();
    field_len(0x0a, name.as_bytes(), &mut label);
    field_len(0x12, value.as_bytes(), &mut label);
    label
}

fn field_double(tag: u8, value: f64, out: &mut Vec<u8>) {
    out.push(tag);
    out.extend_from_slice(&value.to_bits().to_le_bytes());
}

fn field_sint(tag: u8, value: i32, out: &mut Vec<u8>) {
    out.push(tag);
    varint((((value as i64) << 1) ^ ((value as i64) >> 31)) as u64, out);
}

/// Encodes a Prometheus float histogram, retaining the fixture's exact f64 count bits.
fn exp_histogram_bytes(h: &ExpSample, timestamp: i64) -> Vec<u8> {
    let mut out = Vec::new();
    field_double(0x11, h.count, &mut out);
    field_double(0x19, h.sum, &mut out);
    field_sint(0x20, h.schema, &mut out);
    field_double(0x29, h.zero_threshold, &mut out);
    field_double(0x39, h.zero_count, &mut out);
    for (buckets, span_tag, count_tag) in [(&h.negative, 0x42, 0x52), (&h.positive, 0x5a, 0x6a)] {
        let mut cursor = 0i32;
        for &(index, value) in buckets {
            let mut span = Vec::new();
            field_sint(0x08, index - cursor, &mut span);
            span.push(0x10);
            varint(1, &mut span);
            field_len(span_tag, &span, &mut out);
            field_len(count_tag, &value.to_bits().to_le_bytes(), &mut out);
            cursor = index + 1;
        }
    }
    out.push(0x78);
    varint(timestamp as u64, &mut out);
    out
}

/// Encodes the native histogram series as an OTLP/JSON `ExportMetricsServiceRequest`: one
/// cumulative explicit-bucket histogram point per sample, on the same `T0` clock as remote-write.
fn otlp_histogram_body(loads: &[Load]) -> Value {
    let mut metrics = Vec::new();
    for load in loads {
        for hs in &load.hist_series {
            for (i, sample) in hs.samples.iter().enumerate() {
                let Some(HistSample::Custom(h)) = sample else {
                    continue;
                };
                let ts_ms = T0 * 1000 + i as i64 * load.step_ms;
                let attributes: Vec<Value> = std::iter::once(("__name__", hs.name.as_str()))
                    .chain(hs.labels.iter().map(|(k, v)| (k.as_str(), v.as_str())))
                    .map(|(k, v)| json!({"key": k, "value": {"stringValue": v}}))
                    .collect();
                metrics.push(json!({
                    "name": hs.name,
                    "histogram": {
                        "aggregationTemporality": 2,
                        "dataPoints": [{
                            "timeUnixNano": (ts_ms as i128 * 1_000_000).to_string(),
                            "count": h.count.to_string(),
                            "sum": h.sum,
                            "explicitBounds": h.bounds,
                            "bucketCounts": h.buckets.iter().map(|b| b.to_string()).collect::<Vec<_>>(),
                            "attributes": attributes,
                        }]
                    }
                }));
            }
        }
    }
    json!({"resourceMetrics": [{"scopeMetrics": [{"metrics": metrics}]}]})
}

#[cfg(test)]
/// Encodes the upstream loads as a snappy-compressed remote-write `WriteRequest`. Every
/// omitted sample is skipped; NaN, +Inf and the stale marker are sent as their exact f64 bits,
/// so non-finite values reach the server unchanged.
fn remote_write_body(loads: &[Load]) -> Result<Vec<u8>> {
    let mut request = Vec::new();
    for load in loads {
        for s in &load.series {
            let mut series = Vec::new();
            // Labels: __name__ first, then the upstream labels.
            field_len(0x0a, &label_bytes("__name__", &s.name), &mut series);
            for (k, v) in &s.labels {
                field_len(0x0a, &label_bytes(k, v), &mut series);
            }
            for (i, v) in s.samples.iter().enumerate() {
                let Some(v) = v else { continue };
                let ts_ms = T0 * 1000 + i as i64 * load.step_ms;
                // Sample: field 1 double (wire type 1), field 2 int64 varint (wire type 0).
                let mut sample = Vec::new();
                sample.push(0x09);
                sample.extend_from_slice(&v.to_bits().to_le_bytes());
                sample.push(0x10);
                varint(ts_ms as u64, &mut sample);
                field_len(0x12, &sample, &mut series);
            }
            field_len(0x0a, &series, &mut request);
        }
    }
    Ok(snap::raw::Encoder::new().compress_vec(&request)?)
}

/// Encodes the loads as snappy remote-write bodies of at most 400 points each, returning each
/// body with the number of points it carries, so the server's `ingested` count can be checked.
fn remote_write_chunks(loads: &[Load]) -> Result<Vec<(Vec<u8>, usize)>> {
    let mut chunks = Vec::new();
    let mut request = Vec::new();
    let mut points = 0usize;
    for load in loads {
        for s in &load.series {
            let mut series = Vec::new();
            field_len(0x0a, &label_bytes("__name__", &s.name), &mut series);
            for (k, v) in &s.labels {
                field_len(0x0a, &label_bytes(k, v), &mut series);
            }
            let mut written = 0usize;
            for (i, v) in s.samples.iter().enumerate() {
                let Some(v) = v else { continue };
                let ts_ms = T0 * 1000 + i as i64 * load.step_ms;
                let mut sample = Vec::new();
                sample.push(0x09);
                sample.extend_from_slice(&v.to_bits().to_le_bytes());
                sample.push(0x10);
                varint(ts_ms as u64, &mut sample);
                field_len(0x12, &sample, &mut series);
                written += 1;
            }
            if written == 0 {
                continue;
            }
            if points + written > 400 && points > 0 {
                chunks.push((snap::raw::Encoder::new().compress_vec(&request)?, points));
                request.clear();
                points = 0;
            }
            field_len(0x0a, &series, &mut request);
            points += written;
        }
        for hs in &load.hist_series {
            let mut series = Vec::new();
            field_len(0x0a, &label_bytes("__name__", &hs.name), &mut series);
            for (k, v) in &hs.labels {
                field_len(0x0a, &label_bytes(k, v), &mut series);
            }
            let mut written = 0usize;
            for (i, sample) in hs.samples.iter().enumerate() {
                let Some(HistSample::Exponential(h)) = sample else {
                    continue;
                };
                let ts_ms = T0 * 1000 + i as i64 * load.step_ms;
                field_len(0x22, &exp_histogram_bytes(h, ts_ms), &mut series);
                written += 1;
            }
            if written == 0 {
                continue;
            }
            if points + written > 400 && points > 0 {
                chunks.push((snap::raw::Encoder::new().compress_vec(&request)?, points));
                request.clear();
                points = 0;
            }
            field_len(0x0a, &series, &mut request);
            points += written;
        }
    }
    if points > 0 {
        chunks.push((snap::raw::Encoder::new().compress_vec(&request)?, points));
    }
    Ok(chunks)
}

fn start_loaded(
    bin: &Path,
    http: &reqwest::blocking::Client,
    loads: &[Load],
) -> Result<loader::Server> {
    let server = loader::Server::start(bin, true, false)?;
    // Guard the same empty-instance invariant loader::load enforces before writing.
    let empty: Value = http
        .get(format!("{}/api/v1/labels", server.base))
        .send()?
        .error_for_status()?
        .json()?;
    if empty["status"] != "success" || empty["data"].as_array().is_none_or(|a| !a.is_empty()) {
        bail!(
            "Parqtel target must be an empty, isolated instance: {}",
            server.base
        );
    }
    for (body, points) in remote_write_chunks(loads)? {
        let response = http
            .post(format!("{}/api/v1/write", server.base))
            .body(body)
            .send()?;
        let status = response.status();
        let text = response.text()?;
        if !status.is_success() {
            bail!("remote write {status}: {text}");
        }
        let ingested: Value = serde_json::from_str(&text)?;
        let ingested = ingested["ingested"]
            .as_u64()
            .context("missing ingested count")?;
        if ingested != points as u64 {
            bail!("Parqtel ingested {ingested} of {points} remote-write points");
        }
    }
    // Native histogram series go over OTLP/JSON; float-only loads send nothing here.
    let histograms = otlp_histogram_body(loads);
    if histograms["resourceMetrics"][0]["scopeMetrics"][0]["metrics"]
        .as_array()
        .is_some_and(|m| !m.is_empty())
    {
        let response = http
            .post(format!("{}/v1/metrics/json", server.base))
            .json(&histograms)
            .send()?;
        let status = response.status();
        if !status.is_success() {
            bail!("otlp histogram export {status}: {}", response.text()?);
        }
    }
    Ok(server)
}

/// Upstream runs at Unix 0 and Parqtel at `T0`, so a query whose *value* is an absolute time
/// (`time()`, `timestamp()`, `start()`, `end()`) returns `T0` more than upstream expects.
/// Returns `got` with `T0` taken off each value, but only when the query names one of those
/// functions, every series matches by labels, every point matches by timestamp, and every value
/// differs from `want` by exactly `T0` (with the same fractional part). Any other difference
/// returns `got` unchanged, so the normal comparison still fails.
fn unshift_absolute_time(
    query: &str,
    want: &normalise::Norm,
    got: normalise::Norm,
) -> normalise::Norm {
    const ABSOLUTE_TIME_FNS: [&str; 4] = ["time(", "timestamp(", "start(", "end("];
    if !ABSOLUTE_TIME_FNS.iter().any(|f| query.contains(f)) || want.series.len() != got.series.len()
    {
        return got;
    }
    let mut shifted = got.series.clone();
    for gs in &mut shifted {
        let Some(ws) = want.series.iter().find(|w| w.labels == gs.labels) else {
            return got;
        };
        if ws.points.len() != gs.points.len() {
            return got;
        }
        for (gp, wp) in gs.points.iter_mut().zip(&ws.points) {
            if gp.0 != wp.0 {
                return got;
            }
            let exact_t0 = gp.1 - wp.1 == T0 as f64 && gp.1.fract() == wp.1.fract();
            if !exact_t0 {
                return got;
            }
            gp.1 -= T0 as f64;
        }
    }
    normalise::Norm {
        series: shifted,
        ..got
    }
}

/// Shifts each literal `@ <time>` in a query by `T0`. Upstream reads `@ <n>` as an absolute Unix
/// time, and Parqtel runs at `T0`, so a literal time must move with it. `@ start()`, `@ end()`
/// and every other token are left alone.
/// Formats milliseconds as fractional seconds (`1767225600.250`) for the query text.
fn fractional_secs(ms: i64) -> String {
    format!("{}.{:03}", ms / 1000, ms % 1000)
}

fn shift_at_literals(query: &str) -> String {
    let mut out = String::with_capacity(query.len());
    let mut in_quote: Option<char> = None;
    let mut chars = query.char_indices().peekable();
    while let Some((i, c)) = chars.next() {
        match in_quote {
            Some(q) => {
                // Copy the escaped character too: `\xff` must reach the parser intact.
                if c == '\\' {
                    if let Some((_, esc)) = chars.next() {
                        out.push(c);
                        out.push(esc);
                        continue;
                    }
                } else if c == q {
                    in_quote = None;
                }
                out.push(c);
                continue;
            }
            None if c == '"' || c == '\'' || c == '`' => {
                in_quote = Some(c);
                out.push(c);
                continue;
            }
            None if c != '@' => {
                out.push(c);
                continue;
            }
            None => {}
        }
        out.push('@');
        let after = &query[i + 1..];
        let trimmed = after.trim_start();
        let ws = &after[..after.len() - trimmed.len()];
        let lit_len = trimmed
            .find(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '.' || ch == '-'))
            .unwrap_or(trimmed.len());
        let lit = &trimmed[..lit_len];
        let secs_ms = if lit.starts_with(|ch: char| ch.is_ascii_digit() || ch == '-') {
            lit.parse::<f64>()
                .ok()
                .map(|v| (v * 1000.0).round() as i64)
                .or_else(|| duration_ms(lit).ok())
        } else {
            None
        };
        if let Some(ms) = secs_ms {
            out.push_str(ws);
            out.push_str(&fractional_secs(T0 * 1000 + ms));
            // Skip the consumed literal (and the whitespace before it) in the char stream.
            let consumed = ws.len() + lit_len;
            while chars.peek().is_some_and(|(j, _)| *j < i + 1 + consumed) {
                chars.next();
            }
        }
    }
    out
}

/// `Ok(None)` when the result matches the upstream expectation, else a description of the mismatch.
fn judge(http: &reqwest::blocking::Client, base: &str, e: &Eval) -> Result<Option<String>> {
    let query = shift_at_literals(&e.query);
    let at = T0 + e.at_s;
    let (endpoint, params) = match e.range {
        Some((from, to, step)) => (
            "query_range",
            vec![
                ("query", query.clone()),
                ("start", (T0 + from).to_string()),
                ("end", (T0 + to).to_string()),
                ("step", step.to_string()),
            ],
        ),
        None => (
            "query",
            vec![("query", query.clone()), ("time", at.to_string())],
        ),
    };
    // The upstream suite is a PromQL oracle: score Parqtel in strict mode when asked.
    let mut params = params;
    if std::env::var_os("PARQTEL_COMPAT_LANG").is_some_and(|v| v == "promql") {
        params.push(("lang", "promql".to_string()));
    }
    let got = oracle::api(http, base, endpoint, &params)?;
    match &e.expect {
        Expect::Error => Ok((got["status"] != "error")
            .then(|| format!("expected a query error, got status {}", got["status"]))),
        Expect::Vector(series) => {
            let result: Vec<Value> = series.iter().map(|(labels, samples)| {
                let metric: Map<String, Value> = labels.iter().map(|(k, v)| (k.clone(), json!(v))).collect();
                if let Some((from, _, step)) = e.range {
                    let values: Vec<Value> = samples.iter().enumerate().filter_map(|(i, v)| {
                        v.map(|v| json!([T0 + from + i as i64 * step, v.to_string()]))
                    }).collect();
                    json!({"metric": metric, "values": values})
                } else {
                    json!({"metric": metric, "value": [at, samples[0].map(|v| v.to_string()).unwrap_or_default()]})
                }
            }).collect();
            let rt = if e.range.is_some() {
                "matrix"
            } else {
                "vector"
            };
            if e.ordered && e.range.is_some() {
                return Ok(Some(
                    "expected ordered result, but query returned a matrix".into(),
                ));
            }
            let want = normalise::normalise(
                &json!({"status": "success", "data": {"resultType": rt, "result": result}}),
                e.ordered,
            )?;
            let got =
                unshift_absolute_time(&e.query, &want, normalise::normalise(&got, e.ordered)?);
            Ok(normalise::compare_with(&want, &got, normalise::almost_eq).err())
        }
        Expect::Scalar(v) => {
            let want = normalise::normalise(
                &json!({"status": "success", "data": {"resultType": "scalar", "result": [at, v.to_string()]}}),
                false,
            )?;
            let got = unshift_absolute_time(&e.query, &want, normalise::normalise(&got, false)?);
            Ok(normalise::compare_with(&want, &got, normalise::almost_eq).err())
        }
    }
}

fn apply_known(id: &str, outcome: Outcome) -> Outcome {
    let Some((_, why)) = KNOWN.iter().find(|(k, _)| *k == id) else {
        return outcome;
    };
    match outcome {
        Outcome::Fail(d) => Outcome::KnownFail(format!("{why}: {d}")),
        Outcome::Pass => Outcome::Fail(format!(
            "allowlisted case now passes; remove its KNOWN entry ({why})"
        )),
        skip @ (Outcome::Skip(_) | Outcome::KnownFail(_)) => skip,
    }
}

/// Runs the selected statements against fresh isolated servers. `checkout` must be the pinned Prometheus tree.
pub fn run(bin: &Path, checkout: &Path, all: bool) -> Result<()> {
    let bin = bin
        .canonicalize()
        .with_context(|| format!("Parqtel binary {}", bin.display()))?;
    let head = Command::new("git")
        .arg("-C")
        .arg(checkout)
        .args(["rev-parse", "HEAD"])
        .output()
        .context("reading the upstream checkout")?;
    let head = String::from_utf8_lossy(&head.stdout).trim().to_string();
    if head != PINNED_COMMIT {
        bail!(
            "{} is at {head}; expected pinned {PINNED_COMMIT}",
            checkout.display()
        );
    }
    let testdata = checkout.join("promql/promqltest/testdata");
    let http = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()?;
    let files: BTreeSet<&str> = if all {
        std::fs::read_dir(&testdata)?
            .filter_map(|e| e.ok().and_then(|e| e.file_name().into_string().ok()))
            .filter(|n| n.ends_with(".test"))
            .map(|n| Box::leak(n.into_boxed_str()) as &str)
            .collect()
    } else {
        SELECTED.iter().map(|(f, _)| *f).collect()
    };
    let mut rows: Vec<(String, Outcome)> = Vec::new();
    // Query text of every case that ran, for the machine-readable results file.
    let mut queries: std::collections::HashMap<String, (String, bool)> =
        std::collections::HashMap::new();
    for file in files {
        let text = std::fs::read_to_string(testdata.join(file))
            .with_context(|| format!("reading {file}"))?;
        for block in parse(&text) {
            let wanted: Vec<&(usize, Result<Eval, String>)> = block
                .evals
                .iter()
                .filter(|(line, _)| all || selected(file, *line))
                .collect();
            let mut server: Option<loader::Server> = None;
            for (line, case) in wanted {
                let id = format!("{file}:{line}");
                let outcome = match (&block.taint, case) {
                    (Some(t), _) => Outcome::Skip(t.clone()),
                    (None, Err(reason)) => Outcome::Skip(reason.clone()),
                    (None, Ok(e)) => {
                        if server.is_none() {
                            server = Some(start_loaded(&bin, &http, &block.loads)?);
                        }
                        let base = server
                            .as_ref()
                            .map(|s| s.base.clone())
                            .context("isolated server")?;
                        queries.insert(
                            id.clone(),
                            (e.query.clone(), matches!(e.expect, Expect::Error)),
                        );
                        match judge(&http, &base, e)? {
                            None => Outcome::Pass,
                            Some(d) => Outcome::Fail(d),
                        }
                    }
                };
                rows.push((id.clone(), apply_known(&id, outcome)));
            }
        }
    }
    if !all && rows.len() != SELECTED.len() {
        bail!(
            "selected upstream case missing: found {} of {}",
            rows.len(),
            SELECTED.len()
        );
    }
    let (mut pass, mut fail, mut skip, mut unexpected) = (0, 0, 0, 0);
    for (id, outcome) in &rows {
        match outcome {
            Outcome::Pass => {
                pass += 1;
                println!("{id:<22} PASS");
            }
            Outcome::Fail(d) => {
                fail += 1;
                unexpected += 1;
                println!("{id:<22} FAIL {d}");
            }
            Outcome::KnownFail(d) => {
                fail += 1;
                println!("{id:<22} FAIL KNOWN {d}");
            }
            Outcome::Skip(r) => {
                skip += 1;
                println!("{id:<22} SKIP {r}");
            }
        }
    }
    println!("PASS {pass} FAIL {fail} SKIP {skip} (of {}, {unexpected} unexpected) source: {SOURCE} {PINNED_COMMIT}", rows.len());
    // `PARQTEL_COMPAT_UPSTREAM_JSON=path` writes one record per case that ran, for the parity matrix.
    if let Some(path) = std::env::var_os("PARQTEL_COMPAT_UPSTREAM_JSON") {
        let results: Vec<Value> = rows
            .iter()
            .filter_map(|(id, outcome)| {
                let (query, expect_error) = queries.get(id)?;
                let (status, known, reason) = match outcome {
                    Outcome::Pass => ("PASS", false, ""),
                    Outcome::Fail(d) => ("FAIL", false, d.as_str()),
                    Outcome::KnownFail(d) => ("FAIL", true, d.as_str()),
                    Outcome::Skip(_) => return None,
                };
                Some(json!({"id": id, "query": query, "status": status, "known": known, "reason": reason, "expect_error": expect_error}))
            })
            .collect();
        std::fs::write(
            &path,
            serde_json::to_string_pretty(
                &json!({"source": SOURCE, "commit": PINNED_COMMIT, "results": results}),
            )? + "\n",
        )
        .with_context(|| format!("writing {}", Path::new(&path).display()))?;
    }
    if unexpected > 0 {
        bail!("{unexpected} unexpected upstream cases FAILED");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    fn norm_one(value: f64) -> normalise::Norm {
        normalise::Norm {
            status: "success".into(),
            error_type: None,
            result_type: Some("vector".into()),
            series: vec![normalise::Series {
                labels: vec![],
                points: vec![(1767225600.0, value)],
            }],
        }
    }

    #[test]
    fn absolute_time_shift_applies_only_on_exact_t0_offset() {
        let want = norm_one(30.0);
        let q = "timestamp(metric)";
        // Exact T0 offset: shifted back, so it now equals the oracle value.
        let ok = unshift_absolute_time(q, &want, norm_one(30.0 + T0 as f64));
        assert_eq!(ok.series[0].points[0].1, 30.0);
        // T0 + 1: the mapping must not apply, so the value stays off and compare fails.
        let bad = unshift_absolute_time(q, &want, norm_one(31.0 + T0 as f64));
        assert_eq!(bad.series[0].points[0].1, 31.0 + T0 as f64);
        // No absolute-time function in the query: never shifted, even on an exact offset.
        let plain = unshift_absolute_time("metric", &want, norm_one(30.0 + T0 as f64));
        assert_eq!(plain.series[0].points[0].1, 30.0 + T0 as f64);
    }

    use super::*;

    #[test]
    fn expands_series_items_like_upstream() -> Result<()> {
        assert_eq!(
            expand_item("0+10x2")?,
            vec![Some(0.0), Some(10.0), Some(20.0)]
        );
        assert_eq!(expand_item("1x2")?, vec![Some(1.0); 3]);
        assert_eq!(expand_item("_x2")?, vec![None, None]);
        assert_eq!(expand_item("_")?, vec![None]);
        assert_eq!(expand_item("2e3")?, vec![Some(2000.0)]);
        assert_eq!(expand_item("1e+3+1x1")?, vec![Some(1000.0), Some(1001.0)]);
        assert!(expand_item("1+1").is_err());
        // functions.test:1314 ramp: repeated addition, so the value at index 100 is Go's accumulated sum.
        let ramp = expand_item("0+99.01x100")?;
        let mut acc = 0.0f64;
        for (i, v) in ramp.iter().enumerate() {
            assert_eq!(*v, Some(acc), "index {i}");
            acc += 99.01;
        }
        assert_eq!(ramp.len(), 101);
        Ok(())
    }

    #[test]
    fn at_literals_shift_by_t0_and_keep_start_end() {
        let t0 = T0;
        assert_eq!(
            shift_at_literals("metric @ 11"),
            format!("metric @ {}.000", t0 + 11)
        );
        assert_eq!(
            shift_at_literals("metric @ 2m"),
            format!("metric @ {}.000", t0 + 120)
        );
        assert_eq!(
            shift_at_literals("metric @ 100s"),
            format!("metric @ {}.000", t0 + 100)
        );
        assert_eq!(
            shift_at_literals("metric @ 1m40s"),
            format!("metric @ {}.000", t0 + 100)
        );
        assert_eq!(
            shift_at_literals("metric @ 1.234"),
            format!("metric @ {}.234", t0 + 1)
        );
        assert_eq!(
            shift_at_literals("metric @ -10"),
            format!("metric @ {}.000", t0 - 10)
        );
        assert_eq!(shift_at_literals("metric @ start()"), "metric @ start()");
        assert_eq!(shift_at_literals("metric @ end()"), "metric @ end()");
        // A literal inside quotes is text, not a time.
        assert_eq!(
            shift_at_literals(r#"label_replace(x, "d", "@ 5", "s", "")"#),
            r#"label_replace(x, "d", "@ 5", "s", "")"#
        );
        // Escapes inside a quoted string are copied verbatim (functions.test:523 `"\\xff"`).
        assert_eq!(
            shift_at_literals(r#"label_replace(t, "\xff", "", "s", "(.*)")"#),
            r#"label_replace(t, "\xff", "", "s", "(.*)")"#
        );
        assert_eq!(shift_at_literals("rate(x[5m])"), "rate(x[5m])");
    }

    #[test]
    fn durations_follow_upstream_units() -> Result<()> {
        assert_eq!(duration_s("8000s")?, 8000);
        assert_eq!(duration_s("1m")?, 60);
        assert_eq!(duration_s("0")?, 0);
        assert!(duration_s("1500ms").is_err());
        Ok(())
    }

    #[test]
    fn parses_quoted_labels_and_omitted_samples() -> Result<()> {
        let s = parse_series("m{a=\"x, y\", b=\"z\"}\t1 _ 3")?;
        assert_eq!(s.name, "m");
        assert_eq!(
            s.labels,
            vec![
                ("a".to_string(), "x, y".to_string()),
                ("b".to_string(), "z".to_string())
            ]
        );
        assert_eq!(s.samples, vec![Some(1.0), None, Some(3.0)]);
        assert!(parse_series("\"http.server\"{a=\"b\"} 1").is_err());
        Ok(())
    }

    #[test]
    fn splits_blocks_and_taints_unsupported_loads() -> Result<()> {
        let text = [
            "load 10s",
            "\tm{job=\"a\", instance=\"0\"}\t0+10x2 100+30x1",
            "",
            "eval instant at 8000s rate(m[1m])",
            "\t{job=\"a\", instance=\"0\"} 1",
            "",
            "clear",
            "",
            "load_with_nhcb 1m",
            "\th{a=\"b\"} 1",
            "",
            "eval instant at 0 h",
            "clear",
            "",
            "eval_fail instant at 0 -{job=\"api\"}",
        ]
        .join("\n");
        let blocks = parse(&text);
        assert_eq!(blocks.len(), 3);
        assert_eq!(blocks[0].loads[0].series[0].samples.len(), 5);
        assert!(
            matches!(&blocks[0].evals[0].1, Ok(Eval { at_s: 8000, expect: Expect::Vector(v), .. }) if v.len() == 1)
        );
        // load_with_nhcb converts only _bucket series; `h` is not one, so the block loads with no
        // histogram series and is not tainted.
        assert!(blocks[1].taint.is_none());
        assert!(blocks[1].loads[0].hist_series.is_empty());
        assert!(matches!(
            &blocks[2].evals[0].1,
            Ok(Eval {
                expect: Expect::Error,
                ..
            })
        ));
        Ok(())
    }

    #[test]
    fn parses_range_with_expected_step_values() -> Result<()> {
        let e = parse_eval(
            "eval range from 0 to 20m step 20m -{job=\"api\"}",
            &["{job=\"api\"} -2 -4"],
        )?;
        assert_eq!(e.range, Some((0, 1200, 1200)));
        assert!(
            matches!(e.expect, Expect::Vector(v) if v.len() == 1 && v[0].1 == vec![Some(-2.0), Some(-4.0)])
        );
        assert!(parse_eval("eval range from 0 to 20m step 20m m", &["m 1"]).is_err());
        Ok(())
    }

    #[test]
    fn stale_runs_keep_exact_marker_bits() -> Result<()> {
        let marker = 0x7ff0_0000_0000_0002_u64;
        for item in ["stale", "stalex3"] {
            for sample in expand_item(item)?.into_iter().flatten() {
                assert_eq!(sample.to_bits(), marker, "{item} lost its stale bits");
            }
        }
        Ok(())
    }

    #[test]
    fn nhcb_from_buckets_merges_equal_le_and_defaults_missing_sum_and_count() -> Result<()> {
        // mixed_bucket ins1: `0.2`, `2e-1`, `2.0e-1` are one bound; no _sum or _count series at all.
        let mk = |le: &str, v: f64| Series {
            name: "mixed_bucket".into(),
            labels: vec![("instance".into(), "ins1".into()), ("le".into(), le.into())],
            samples: vec![Some(v)],
        };
        let series = vec![
            mk("0.1", 1.0),
            mk("0.2", 1.0),
            mk("2e-1", 1.0),
            mk("2.0e-1", 1.0),
            mk("+Inf", 4.0),
        ];
        let out = nhcb_from_buckets(&series)?;
        assert_eq!(out.len(), 1);
        let HistSample::Custom(s) = out[0].samples[0].as_ref().context("ins1 step")? else {
            bail!("expected custom buckets")
        };
        assert_eq!(
            s.bounds,
            vec![0.1, 0.2],
            "equal le values collapse to one bound"
        );
        assert_eq!(
            s.buckets,
            vec![1.0, 0.0, 3.0],
            "cumulative counts difference per bucket"
        );
        assert_eq!(s.count, 4.0, "missing _count defaults to the +Inf total");
        assert_eq!(s.sum, 0.0, "missing _sum defaults to 0");
        Ok(())
    }

    #[test]
    fn nhcb_parses_custom_only_run_and_keeps_bucket_bounds() -> Result<()> {
        // native_histograms.test `custom_only`: a base histogram then `x7` steps of the same
        // histogram, so eight samples with counts 1..=8 and the custom bounds kept whole.
        let samples = expand_hist_item("{{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1 0 0]}}+{{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1 0 0]}}x7")?;
        assert_eq!(samples.len(), 8);
        for (i, s) in samples.iter().enumerate() {
            let HistSample::Custom(s) = s.as_ref().context("custom_only sample is omitted")? else {
                bail!("expected custom buckets")
            };
            assert_eq!(s.count, (i + 1) as f64, "sample {i} count");
            assert_eq!(s.bounds, vec![5.0, 10.0]);
        }
        // A short bucket list is one span at offset 0; the rest of bounds+1 is zero (parse.go).
        let short =
            expand_hist_item("{{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1]}}")?;
        let HistSample::Custom(s) = short[0].as_ref().context("short span")? else {
            bail!("expected custom buckets")
        };
        assert_eq!(s.buckets, vec![1.0, 0.0, 0.0]);
        // The real corpus literal from extended_vectors.test:605 must parse.
        let real = expand_hist_item("{{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1]}}+{{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1]}}x7")?;
        assert_eq!(real.len(), 8);
        Ok(())
    }

    #[test]
    fn exponential_item_maps_offsets_negative_buckets_and_zero_bucket() -> Result<()> {
        let hist = parse_hist_series(
            "requests{job=\"api\"} {{schema:2 sum:7.5 count:5 z_bucket:1 z_bucket_w:0.01 buckets:[1.5 0 2.5] offset:-2 n_buckets:[1] n_offset:3}}",
        )?;
        let HistSample::Exponential(s) = hist.samples[0].as_ref().context("missing sample")? else {
            bail!("expected exponential buckets")
        };
        assert_eq!(hist.labels, vec![("job".into(), "api".into())]);
        assert_eq!(
            (s.schema, s.count, s.sum, s.zero_count, s.zero_threshold),
            (2, 5.0, 7.5, 1.0, 0.01)
        );
        assert_eq!(s.positive, vec![(-2, 1.5), (-1, 0.0), (0, 2.5)]);
        assert_eq!(s.negative, vec![(3, 1.0)]);
        Ok(())
    }

    #[test]
    fn exponential_run_adds_fractional_counts_by_index() -> Result<()> {
        let samples = expand_hist_item("{{schema:0 sum:1 count:1.5 z_bucket:0.5 buckets:[1] offset:-1}}+{{sum:2 count:0.5 z_bucket:0.25 buckets:[0.25 0.25] offset:-1 n_buckets:[0.5] n_offset:2}}x2")?;
        assert_eq!(samples.len(), 3);
        let HistSample::Exponential(s) = samples[2].as_ref().context("missing sample")? else {
            bail!("expected exponential buckets")
        };
        assert_eq!((s.count, s.sum, s.zero_count), (2.5, 5.0, 1.0));
        assert_eq!(s.positive, vec![(-1, 1.5), (0, 0.5)]);
        assert_eq!(s.negative, vec![(2, 1.0)]);
        Ok(())
    }

    #[test]
    fn remote_write_skips_omitted_and_keeps_nonfinite_bits() -> Result<()> {
        let stale = f64::from_bits(0x7ff0_0000_0000_0002);
        let loads = vec![Load {
            step_ms: 10_000,
            series: vec![Series {
                name: "m".into(),
                labels: vec![("a".into(), "x".into())],
                samples: vec![Some(1.0), None, Some(f64::NAN), Some(stale)],
            }],
            hist_series: Vec::new(),
        }];
        let body = remote_write_body(&loads)?;
        let request = snap::raw::Decoder::new().decompress_vec(&body)?;
        // Samples at T0, T0+20, T0+30 survive; T0+10 is omitted. Bits, not values, are compared.
        let ts: Vec<i64> = [0, 2, 3].iter().map(|i| (T0 + i * 10) * 1000).collect();
        let bits: Vec<u64> = vec![1.0f64.to_bits(), f64::NAN.to_bits(), stale.to_bits()];
        for (t, b) in ts.iter().zip(bits) {
            let mut needle = vec![0x09];
            needle.extend_from_slice(&b.to_le_bytes());
            needle.push(0x10);
            varint(*t as u64, &mut needle);
            assert!(
                request
                    .windows(needle.len())
                    .any(|w| w == needle.as_slice()),
                "missing sample at {t}"
            );
        }
        Ok(())
    }
}
