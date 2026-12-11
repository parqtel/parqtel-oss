//! Deterministic OpenMetrics fixture. Same bytes on every run: no clock, no RNG.
//!
//! Timeline: `N` samples per series, `STEP` seconds apart, starting at `T0`.

use std::fmt::Write;

pub const T0: i64 = 1_767_225_600; // 2026-01-01T00:00:00Z
pub const STEP: i64 = 30;
pub const N: i64 = 120;
/// Samples `GAP.0..GAP.1` are absent from `stale_gap_gauge` (20 min > 5 min lookback).
pub const GAP: (i64, i64) = (40, 80);

fn num(v: f64) -> String {
    if v.is_nan() {
        "NaN".into()
    } else if v == f64::INFINITY {
        "+Inf".into()
    } else if v == f64::NEG_INFINITY {
        "-Inf".into()
    } else {
        v.to_string()
    }
}

fn classic(s: &str, colon: bool) -> bool {
    let mut c = s.chars();
    matches!(c.next(), Some(f) if f.is_ascii_alphabetic() || f == '_' || (colon && f == ':'))
        && c.all(|f| f.is_ascii_alphanumeric() || f == '_' || (colon && f == ':'))
}

fn quote(s: &str) -> String {
    let mut o = String::from('"');
    for ch in s.chars() {
        match ch {
            '\\' => o.push_str("\\\\"),
            '"' => o.push_str("\\\""),
            '\n' => o.push_str("\\n"),
            _ => o.push(ch),
        }
    }
    o.push('"');
    o
}

/// One sample line in OpenMetrics text; quoted syntax for non-classic names.
fn line(o: &mut String, name: &str, labels: &[(&str, &str)], v: f64, i: i64) {
    let mut parts: Vec<String> = Vec::new();
    let braces_name = !classic(name, true);
    if braces_name {
        parts.push(quote(name));
    }
    for (k, val) in labels {
        let k = if classic(k, false) { (*k).to_string() } else { quote(k) };
        parts.push(format!("{k}={}", quote(val)));
    }
    if braces_name {
        let _ = write!(o, "{{{}}}", parts.join(","));
    } else if parts.is_empty() {
        o.push_str(name);
    } else {
        let _ = write!(o, "{name}{{{}}}", parts.join(","));
    }
    let _ = writeln!(o, " {} {}.000", num(v), T0 + i * STEP);
}

fn family(o: &mut String, name: &str, kind: &str, help: &str) {
    let n = if classic(name, true) { name.to_string() } else { quote(name) };
    let _ = writeln!(o, "# TYPE {n} {kind}\n# HELP {n} {help}");
}

fn counters(o: &mut String) {
    family(o, "http_requests", "counter", "Requests, with resets.");
    let mut s = 0usize;
    for job in ["api", "worker"] {
        for inst in 0..3 {
            for code in ["200", "500"] {
                let instance = format!("i-{inst}");
                let labels = [
                    ("job", job),
                    ("instance", instance.as_str()),
                    ("code", code),
                    ("method", ["GET", "POST"][s % 2]),
                    ("region", ["us", "eu"][(s / 2) % 2]),
                    ("path", ["/a", "/b", "/c"][s % 3]),
                ];
                let inc = ((s % 4 + 1) * if code == "200" { 10 } else { 1 }) as f64;
                let resets: &[i64] = match s {
                    1 => &[30, 90],
                    _ if s % 3 == 0 => &[50],
                    _ => &[],
                };
                for i in 0..N {
                    let r = resets.iter().copied().filter(|&r| r <= i).max().unwrap_or(0);
                    line(o, "http_requests_total", &labels, inc * (i - r) as f64, i);
                }
                s += 1;
            }
        }
    }
}

fn gauges(o: &mut String) {
    family(o, "node_temperature_celsius", "gauge", "Distinct per host at every step.");
    for h in 0..5i64 {
        let host = format!("h{h}");
        let rack = format!("r{}", h % 2);
        for i in 0..N {
            let labels = [("host", host.as_str()), ("rack", rack.as_str())];
            line(o, "node_temperature_celsius", &labels, (20 + 3 * h + i % 3) as f64, i);
        }
    }

    family(o, "special_values", "gauge", "NaN and infinities.");
    for kind in ["nan", "pos_inf", "neg_inf", "mixed", "finite"] {
        for i in 0..N {
            let v = match kind {
                "nan" => f64::NAN,
                "pos_inf" => f64::INFINITY,
                "neg_inf" => f64::NEG_INFINITY,
                "mixed" => [1.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY][(i % 4) as usize],
                _ => i as f64 * 0.5,
            };
            line(o, "special_values", &[("kind", kind)], v, i);
        }
    }

    // OpenMetrics text cannot carry staleness markers, so "stale" is a gap
    // longer than the 5m lookback delta.
    family(o, "stale_gap_gauge", "gauge", "Missing for 20 minutes.");
    for i in (0..N).filter(|i| !(GAP.0..GAP.1).contains(i)) {
        line(o, "stale_gap_gauge", &[("job", "gap")], i as f64, i);
    }

    family(o, "signed_gauge", "gauge", "Constant finite negative, zero and fractional values.");
    for (sign, v) in [("neg_frac", -1.5), ("neg_big", -1000.0), ("zero", 0.0)] {
        for i in 0..N {
            line(o, "signed_gauge", &[("sign", sign)], v, i);
        }
    }
}

const LE: [&str; 11] = ["0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10"];
const UPPER: [f64; 12] = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 20.0];

fn histograms(o: &mut String) {
    family(o, "rpc_duration_seconds", "histogram", "Classic histogram; instance i-2 resets at step 70.");
    // Constant per-step increment per bucket, so every value is closed-form.
    for k in 0..3i64 {
        let inst = format!("i-{k}");
        let inc: Vec<i64> = (0..12i64).map(|b| (b * 7 + k * 3) % 5 + 1).collect();
        let eff = |i: i64| if k == 2 && i >= 70 { i - 70 } else { i };
        let mut cum = 0;
        for b in 0..12 {
            cum += inc[b];
            let le = if b < 11 { LE[b] } else { "+Inf" };
            for i in 0..N {
                let labels = [("job", "api"), ("instance", inst.as_str()), ("le", le)];
                line(o, "rpc_duration_seconds_bucket", &labels, (eff(i) * cum) as f64, i);
            }
        }
        let labels = [("job", "api"), ("instance", inst.as_str())];
        let sum_inc: f64 = (0..12).map(|b| inc[b] as f64 * UPPER[b]).sum();
        for i in 0..N {
            line(o, "rpc_duration_seconds_sum", &labels, eff(i) as f64 * sum_inc, i);
        }
        for i in 0..N {
            line(o, "rpc_duration_seconds_count", &labels, (eff(i) * cum) as f64, i);
        }
    }
}

fn utf8(o: &mut String) {
    family(o, "http.server.duration", "gauge", "Dotted metric name, dotted and UTF-8 label names.");
    let notes = ["plain", "quote\"d", "back\\slash", "line\nbreak", "emoji 🚀"];
    let mut s = 0usize;
    for svc in ["checkout", "cart"] {
        for method in ["GET", "POST"] {
            let labels = [
                ("service.name", svc),
                ("http.method", method),
                ("région", "île-de-France"),
                ("note", notes[s]),
            ];
            for i in 0..N {
                line(o, "http.server.duration", &labels, (100 * s as i64 + i % 5) as f64, i);
            }
            s += 1;
        }
    }
    family(o, "plain_metric", "gauge", "Classic name with a dotted label.");
    for i in 0..N {
        line(o, "plain_metric", &[("service.name", "cart"), ("env", "prod")], i as f64, i);
    }
}

pub fn generate() -> String {
    let mut o = String::new();
    counters(&mut o);
    gauges(&mut o);
    histograms(&mut o);
    utf8(&mut o);
    o.push_str("# EOF\n");
    o
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deterministic_and_terminated() {
        let a = generate();
        assert_eq!(a, generate());
        assert!(a.ends_with("# EOF\n"));
    }

    #[test]
    fn quoting_and_special_values() {
        let g = generate();
        assert!(g.contains("{\"http.server.duration\",\"service.name\"=\"checkout\""));
        assert!(g.contains("\"région\"=\"île-de-France\""));
        assert!(g.contains("note=\"line\\nbreak\""));
        for v in ["NaN", "+Inf", "-Inf"] {
            assert!(g.contains(&format!("special_values{{kind=\"mixed\"}} {v} ")));
        }
    }

    #[test]
    fn gap_has_no_samples() {
        let g = generate();
        let n = g.lines().filter(|l| l.starts_with("stale_gap_gauge{")).count() as i64;
        assert_eq!(n, N - (GAP.1 - GAP.0));
    }

    #[test]
    fn counter_resets_to_zero() {
        let g = generate();
        let s0: Vec<&str> = g.lines().filter(|l| l.contains("http_requests_total{") && l.contains("job=\"api\",instance=\"i-0\",code=\"200\"")).collect();
        assert_eq!(s0.len() as i64, N);
        assert!(s0[50].contains("} 0 "));
    }
}
