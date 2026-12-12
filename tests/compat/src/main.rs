//! PromQL conformance harness. Usage:
//!   parqtel-compat gen                      write compat/fixtures/metrics.om
//!   parqtel-compat run [--parqtel BASE_URL | --parqtel-bin PATH]
//!     regenerate fixture, load an empty Parqtel instance if requested, and compare to oracle
//!   parqtel-compat upstream BIN CHECKOUT     run selected pinned upstream .test assertions
mod fixture;
mod loader;
mod normalise;
mod oracle;
mod remote_write_probe;
mod upstream;

use anyhow::{bail, Context, Result};
use serde_json::{json, Value};
use std::path::Path;
use std::path::PathBuf;

use fixture::{N, STEP, T0};

struct Q {
    id: &'static str,
    q: &'static str,
    /// Instant evaluation time, as an offset in seconds from T0.
    at: i64,
    range: bool,
    ordered: bool,
    expect_error: bool,
}

const fn q(id: &'static str, q: &'static str) -> Q {
    Q {
        id,
        q,
        at: 1800,
        range: false,
        ordered: false,
        expect_error: false,
    }
}

/// `PARQTEL_COMPAT_EXPERIMENTAL=1` runs only the experimental-function cases, against an oracle started
/// with `--enable-feature=promql-experimental-functions` and a server with `experimental_functions` on.
fn experimental() -> bool {
    std::env::var_os("PARQTEL_COMPAT_EXPERIMENTAL").is_some_and(|v| v == "1")
}

fn experimental_corpus() -> Vec<Q> {
    vec![
        q("exp_mad_over_time", "mad_over_time(node_temperature_celsius[10m])"),
        q("exp_ts_of_max_over_time", "ts_of_max_over_time(node_temperature_celsius[10m])"),
        q("exp_ts_of_min_over_time", "ts_of_min_over_time(node_temperature_celsius[10m])"),
        q("exp_ts_of_first_over_time", "ts_of_first_over_time(node_temperature_celsius[10m])"),
        q("exp_ts_of_last_over_time", "ts_of_last_over_time(node_temperature_celsius[10m])"),
        q("exp_double_exponential_smoothing", "double_exponential_smoothing(node_temperature_celsius[10m], 0.5, 0.5)"),
        q("exp_histogram_quantiles", r#"histogram_quantiles(rate(rpc_duration_seconds_bucket{job="api",instance="i-0"}[5m]), "q", 0.5, 0.9)"#),
        // Which k series survive depends on storage order, so compare how many do.
        q("exp_limitk", "count(limitk(2, node_temperature_celsius))"),
        q("exp_limit_ratio_all", "count(limit_ratio(1, node_temperature_celsius) and node_temperature_celsius)"),
        // Which series a ratio keeps is decided by xxh64 of the labels, so the series themselves must match.
        q("exp_limit_ratio_half", "limit_ratio(0.5, node_temperature_celsius)"),
        q("exp_limit_ratio_neg_half", "limit_ratio(-0.5, node_temperature_celsius)"),
        q("exp_limit_ratio_third", "limit_ratio(0.3, node_temperature_celsius)"),
        // A name-dropping input is hashed without `__name__` in Prometheus, and without Parqtel's drop marker.
        q("exp_limit_ratio_rate", "limit_ratio(0.5, rate(node_temperature_celsius[5m]))"),
        q("exp_limit_ratio_neg_rate", "limit_ratio(-0.5, rate(node_temperature_celsius[5m]))"),
        q("exp_limit_ratio_sum_by", "limit_ratio(0.5, sum by (host) (node_temperature_celsius))"),
        q("exp_limit_ratio_ops", "limit_ratio(0.5, node_temperature_celsius and node_temperature_celsius)"),
    ]
}

fn corpus() -> Vec<Q> {
    if experimental() {
        return experimental_corpus();
    }
    let inst = vec![
        q("rate", "rate(http_requests_total[5m])"),
        q("rate_reset", r#"rate(http_requests_total{job="api",instance="i-0",code="200"}[10m])"#),
        q("increase_reset", r#"increase(http_requests_total{instance="i-0"}[10m])"#),
        q("irate", "irate(http_requests_total[2m])"),
        q("idelta", "idelta(http_requests_total[2m])"),
        q("resets", "resets(http_requests_total[30m])"),
        q("bare_seconds_range", "rate(http_requests_total[300])"),
        q("p0_log10", "log10(node_temperature_celsius)"),
        q("p0_sqrt", "sqrt(node_temperature_celsius)"),
        q("p0_sgn", "sgn(node_temperature_celsius - 25)"),
        q("p0_round", "round(node_temperature_celsius / 7, 0.5)"),
        q("p0_predict_linear", "predict_linear(node_temperature_celsius[10m], 300)"),
        q("p0_quantile_over_time", "quantile_over_time(0.9, node_temperature_celsius[10m])"),
        q("p0_at_modifier", "rate(http_requests_total[5m] @ 1767226200)"),
        q("p0_histogram_sum", r#"histogram_sum(rpc_duration_seconds_bucket{job="api",instance="i-0"})"#),
        q("p0_histogram_count", r#"histogram_count(rpc_duration_seconds_bucket{job="api",instance="i-0"})"#),
        q("verify_asinh", "asinh(node_temperature_celsius)"),
        q("verify_atan", "atan(node_temperature_celsius)"),
        q("verify_cos", "cos(node_temperature_celsius)"),
        q("verify_cosh", "cosh(node_temperature_celsius)"),
        q("verify_deg", "deg(node_temperature_celsius)"),
        q("verify_exp", "exp(node_temperature_celsius)"),
        q("verify_floor", "floor(node_temperature_celsius)"),
        q("verify_rad", "rad(node_temperature_celsius)"),
        q("verify_sin", "sin(node_temperature_celsius)"),
        q("verify_sinh", "sinh(node_temperature_celsius)"),
        q("verify_tan", "tan(node_temperature_celsius)"),
        q("verify_tanh", "tanh(node_temperature_celsius)"),
        q("verify_days_in_month", "days_in_month(node_temperature_celsius * 100000000)"),
        q("verify_day_of_month", "day_of_month(node_temperature_celsius * 100000000)"),
        q("verify_day_of_week", "day_of_week(node_temperature_celsius * 100000000)"),
        q("verify_day_of_year", "day_of_year(node_temperature_celsius * 100000000)"),
        q("verify_hour", "hour(node_temperature_celsius * 100000000)"),
        q("verify_minute", "minute(node_temperature_celsius * 100000000)"),
        q("verify_month", "month(node_temperature_celsius * 100000000)"),
        q("verify_year", "year(node_temperature_celsius * 100000000)"),
        q("verify_pi", "node_temperature_celsius * 0 + pi()"),
        Q { expect_error: true, ..q("verify_mad_over_time", "mad_over_time(node_temperature_celsius[10m])") },
        q("verify_min_over_time", "min_over_time(node_temperature_celsius[10m])"),
        q("verify_present_over_time", "present_over_time(node_temperature_celsius[10m])"),
        q("verify_stddev_over_time", "stddev_over_time(node_temperature_celsius[10m])"),
        q("verify_stdvar_over_time", "stdvar_over_time(node_temperature_celsius[10m])"),
        q("sum_by_job", "sum by (job) (rate(http_requests_total[5m]))"),
        q("sum_by_job_code", "sum by (job, code) (rate(http_requests_total[5m]))"),
        q("sum_without", "sum without (instance, method, region, path) (http_requests_total)"),
        q("count_by_rack", "count by (rack) (node_temperature_celsius)"),
        q("avg_by_rack", "avg by (rack) (node_temperature_celsius)"),
        q("topk", "topk(2, node_temperature_celsius)"),
        q("quantile_agg", "quantile(0.5, node_temperature_celsius)"),
        q("histogram_quantile_p90", "histogram_quantile(0.9, sum by (le) (rate(rpc_duration_seconds_bucket[5m])))"),
        q("histogram_quantile_p50_inst", "histogram_quantile(0.5, sum by (le, instance) (rate(rpc_duration_seconds_bucket[5m])))"),
        q("histogram_quantile_p99", "histogram_quantile(0.99, rate(rpc_duration_seconds_bucket[5m]))"),
        q("histogram_quantile_gt1", "histogram_quantile(1.5, sum by (le) (rate(rpc_duration_seconds_bucket[5m])))"),
        q("label_replace", r#"label_replace(http_requests_total{job="api"}, "host", "$1-x", "instance", "i-(.*)")"#),
        q("label_replace_nomatch", r#"label_replace(node_temperature_celsius, "h", "$1", "host", "nomatch(.*)")"#),
        q("label_join", r#"label_join(node_temperature_celsius, "hr", "-", "host", "rack")"#),
        Q { at: 1800, ..q("absent_gap", "absent(stale_gap_gauge)") },
        Q { at: 600, ..q("absent_present", "absent(stale_gap_gauge)") },
        q("absent_missing", r#"absent(no_such_metric{job="x"})"#),
        q("special_raw", "special_values"),
        q("special_sum", "sum(special_values)"),
        q("special_max_over_time", "max_over_time(special_values[5m])"),
        q("special_avg_over_time", "avg_over_time(special_values[5m])"),
        q("special_cmp", "special_values > 1"),
        q("utf8_selector", r#"{"http.server.duration"}"#),
        q("utf8_sum_by", r#"sum by ("service.name") ({"http.server.duration"})"#),
        q("utf8_matcher", r#"{"http.server.duration","région"="île-de-France"}"#),
        q("dotted_label_classic_name", r#"sum by ("service.name") (plain_metric)"#),
        q("utf8_label_replace", r#"label_replace({"http.server.duration"}, "svc.id", "$1", "service.name", "(.*)")"#),
        Q { ordered: true, ..q("sort", "sort(node_temperature_celsius)") },
        Q { ordered: true, ..q("sort_desc", "sort_desc(node_temperature_celsius)") },
        q("scalar_time", "time()"),
        q("vector_one", "vector(1)"),
        Q { expect_error: true, ..q("syntax_error", "sum(") },
        // W7 P0 rows: three executed queries each (happy, edge, wrong-type or malformed error).
        q("delta_happy", "delta(node_temperature_celsius[10m])"),
        Q { at: 2400, ..q("delta_edge_single_sample", "delta(stale_gap_gauge[10m])") },
        Q { expect_error: true, ..q("delta_error_instant_arg", "delta(node_temperature_celsius)") },
        q("increase_happy", r#"increase(http_requests_total{job="api",instance="i-1",code="500"}[5m])"#),
        Q { at: 2400, ..q("increase_edge_single_sample", "increase(stale_gap_gauge[10m])") },
        Q { expect_error: true, ..q("increase_error_instant_arg", "increase(http_requests_total)") },
        q("rate_happy_worker", r#"rate(http_requests_total{job="worker",instance="i-2",code="500"}[5m])"#),
        q("rate_edge_gap_empty", "rate(stale_gap_gauge[5m])"),
        Q { expect_error: true, ..q("rate_error_instant_arg", "rate(http_requests_total)") },
        q("offset_happy", "node_temperature_celsius offset 5m"),
        q("offset_edge_zero", "node_temperature_celsius offset 0s"),
        Q { expect_error: true, ..q("offset_error_missing_duration", "node_temperature_celsius offset") },
        q("at_happy", "node_temperature_celsius @ 1767226800"),
        q("at_edge_before_data", "node_temperature_celsius @ 0"),
        Q { expect_error: true, ..q("at_error_missing_time", "node_temperature_celsius @") },
        q("topk_happy_grouped", "topk by (rack) (1, node_temperature_celsius)"),
        q("topk_edge_k_zero", "topk(0, node_temperature_celsius)"),
        Q { expect_error: true, ..q("topk_error_param_order", "topk(node_temperature_celsius, 2)") },
        q("quantile_happy_grouped", "quantile by (rack) (0.5, node_temperature_celsius)"),
        q("quantile_edge_phi_above_one", "quantile(1.5, node_temperature_celsius)"),
        Q { expect_error: true, ..q("quantile_error_vector_phi", "quantile(node_temperature_celsius, node_temperature_celsius)") },
        q("scalar_happy_single_series", r#"scalar(node_temperature_celsius{host="h0"})"#),
        q("scalar_edge_multi_series_nan", "scalar(node_temperature_celsius)"),
        Q { expect_error: true, ..q("scalar_error_range_arg", "scalar(node_temperature_celsius[5m])") },
        q("timestamp_happy", r#"timestamp(node_temperature_celsius{host="h0"})"#),
        q("timestamp_edge_no_samples", "timestamp(stale_gap_gauge)"),
        Q { expect_error: true, ..q("timestamp_error_range_arg", "timestamp(node_temperature_celsius[5m])") },
        q("histogram_quantile_happy_instance", r#"histogram_quantile(0.5, rate(rpc_duration_seconds_bucket{job="api",instance="i-0"}[5m]))"#),
        q("histogram_quantile_edge_phi_zero", "histogram_quantile(0, sum by (le) (rate(rpc_duration_seconds_bucket[5m])))"),
        Q { expect_error: true, ..q("histogram_quantile_error_range_arg", "histogram_quantile(0.5, rpc_duration_seconds_bucket[5m])") },
        // W7 second batch: happy, edge, and malformed or wrong-type error per row.
        q("bottomk_happy_two", "bottomk(2, node_temperature_celsius)"),
        q("bottomk_edge_k_zero", "bottomk(0, node_temperature_celsius)"),
        Q { expect_error: true, ..q("bottomk_error_param_order", "bottomk(node_temperature_celsius, 2)") },
        q("abs_happy_offset", "abs(node_temperature_celsius - 25)"),
        q("abs_edge_negative_scale", "abs(signed_gauge)"),
        Q { expect_error: true, ..q("abs_error_range_arg", "abs(node_temperature_celsius[5m])") },
        q("ceil_happy_fraction", "ceil(node_temperature_celsius / 3)"),
        q("ceil_edge_negative", "ceil(signed_gauge)"),
        Q { expect_error: true, ..q("ceil_error_range_arg", "ceil(node_temperature_celsius[5m])") },
        q("clamp_happy_window", "clamp(node_temperature_celsius, 21, 30)"),
        q("clamp_edge_min_above_max", "clamp(node_temperature_celsius, 30, 21)"),
        Q { expect_error: true, ..q("clamp_error_arity", "clamp(node_temperature_celsius, 0)") },
        q("clamp_max_happy_ceiling", "clamp_max(node_temperature_celsius, 25)"),
        q("clamp_max_edge_below_all", "clamp_max(node_temperature_celsius, -1000)"),
        Q { expect_error: true, ..q("clamp_max_error_arity", "clamp_max(node_temperature_celsius)") },
        q("clamp_min_happy_floor", "clamp_min(node_temperature_celsius, 25)"),
        q("clamp_min_edge_above_all", "clamp_min(node_temperature_celsius, 1000)"),
        Q { expect_error: true, ..q("clamp_min_error_range_arg", "clamp_min(node_temperature_celsius[5m], 25)") },
        q("exp_happy_scaled", "exp(node_temperature_celsius / 10)"),
        q("exp_edge_underflow", "exp(signed_gauge)"),
        Q { expect_error: true, ..q("exp_error_range_arg", "exp(node_temperature_celsius[5m])") },
        q("floor_happy_fraction", "floor(node_temperature_celsius / 3)"),
        q("floor_edge_negative", "floor(signed_gauge)"),
        Q { expect_error: true, ..q("floor_error_range_arg", "floor(http_requests_total[5m])") },
        // histogram_count and histogram_sum are uncovered: the fixture has classic histograms only, and both sides return an empty vector, so no case proves value parity. Needs a native-histogram fixture.
        q("ln_happy_temperature", "ln(node_temperature_celsius)"),
        q("ln_edge_signed", "ln(signed_gauge)"),
        Q { expect_error: true, ..q("ln_error_range_arg", "ln(node_temperature_celsius[5m])") },
        q("log2_happy_temperature", "log2(node_temperature_celsius)"),
        q("log2_edge_signed", "log2(signed_gauge)"),
        Q { expect_error: true, ..q("log2_error_range_arg", "log2(node_temperature_celsius[5m])") },
    ];
    let range = vec![
        "rate(http_requests_total[5m])",
        "sum by (job) (rate(http_requests_total[5m]))",
        "histogram_quantile(0.9, sum by (le) (rate(rpc_duration_seconds_bucket[5m])))",
        r#"label_replace(node_temperature_celsius, "h", "$1", "host", "(.*)")"#,
        "absent(stale_gap_gauge)",
        "stale_gap_gauge",
        "special_values",
    ];
    let ids = [
        "range_rate",
        "range_sum_by",
        "range_histogram_quantile",
        "range_label_replace",
        "range_absent",
        "range_stale_gap",
        "range_special",
    ];
    inst.into_iter()
        .chain(range.into_iter().zip(ids).map(|(query, id)| Q {
            range: true,
            ..q(id, query)
        }))
        .collect()
}

/// The default-mode (ParQL) failure set pinned in `compat/KNOWN_DEVIATIONS.md`, read from its
/// `<!-- default-mode-fail-set: ... -->` marker. Failing to find the marker is an error, not an empty set.
fn pinned_default_fails() -> Result<std::collections::BTreeSet<String>> {
    let text = std::fs::read_to_string(root().join("compat/KNOWN_DEVIATIONS.md"))?;
    let line = text
        .lines()
        .find_map(|l| l.trim().strip_prefix("<!-- default-mode-fail-set:"))
        .and_then(|rest| rest.strip_suffix("-->"))
        .context("KNOWN_DEVIATIONS.md has no default-mode-fail-set marker")?;
    Ok(line.split_whitespace().map(str::to_string).collect())
}

fn root() -> PathBuf {
    std::env::var_os("PARQTEL_COMPAT_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../.."))
}

fn params(c: &Q) -> (&'static str, Vec<(&'static str, String)>) {
    let mut p = vec![("query", c.q.to_string())];
    if c.range {
        // 5 minutes in, to the last sample; spans the 20 minute gap.
        p.push(("start", (T0 + 300).to_string()));
        p.push(("end", (T0 + (N - 1) * STEP).to_string()));
        p.push(("step", "60".into()));
        ("query_range", p)
    } else {
        p.push(("time", (T0 + c.at).to_string()));
        ("query", p)
    }
}

fn gen() -> Result<PathBuf> {
    let dir = root().join("compat/fixtures");
    std::fs::create_dir_all(dir.join("out"))?;
    std::fs::write(dir.join("metrics.om"), fixture::generate()).context("writing metrics.om")?;
    println!("wrote {}", dir.join("metrics.om").canonicalize()?.display());
    Ok(dir)
}

fn run(parqtel: Option<String>, bin: Option<PathBuf>) -> Result<()> {
    let dir = gen()?;
    let version = std::fs::read_to_string(root().join("compat/PROMETHEUS_VERSION"))?
        .trim()
        .to_string();
    let http = reqwest::blocking::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()?;
    let server = bin
        .as_deref()
        .map(|b| loader::Server::start(b, experimental(), true))
        .transpose()?;
    let parqtel = server.as_ref().map(|s| s.base.clone()).or(parqtel);
    if let Some(server) = &server {
        loader::load(&http, &server.base, &fixture::generate())?;
    }
    let mut oracle_out = Vec::new();
    let mut results = Vec::new();
    let mut bad_oracle = 0;
    {
        let o = oracle::Oracle::start(&version, &dir, experimental())?;
        if let Some(base) = &parqtel {
            // Read-only integrity checks also guard externally supplied URLs; never ingest there.
            for at in [0, 600, 1800, (N - 1) * STEP] {
                for name in [
                    "http_requests_total",
                    "node_temperature_celsius",
                    "rpc_duration_seconds_bucket",
                    "rpc_duration_seconds_sum",
                    "rpc_duration_seconds_count",
                    "stale_gap_gauge",
                ] {
                    let check = Q {
                        at,
                        ..q("fixture_integrity", name)
                    };
                    let (ep, p) = params(&check);
                    let want = oracle::api(&http, &o.base, ep, &p)?;
                    let got = oracle::api(&http, base, ep, &p)?;
                    normalise::compare(
                        &normalise::normalise(&want, false)?,
                        &normalise::normalise(&got, false)?,
                    )
                    .map_err(|e| {
                        anyhow::anyhow!(
                            "fixture integrity {name} at {}: {e}; no comparison made",
                            T0 + at
                        )
                    })?;
                }
            }
        }
        for c in corpus() {
            let (ep, p) = params(&c);
            let want = oracle::api(&http, &o.base, ep, &p)?;
            let failed = want["status"] != "success";
            let oracle_ok = failed == c.expect_error;
            if !oracle_ok {
                bad_oracle += 1;
                eprintln!("oracle surprise for {}: {}", c.id, want);
            }
            let (oracle_verdict, parqtel_verdict, detail) = if !oracle_ok {
                ("FAIL", "SKIP", Some("unexpected oracle status".to_string()))
            } else if let Some(reason) = loader::unsupported(c.q).filter(|_| parqtel.is_some()) {
                ("PASS", "SKIP", Some(reason.to_string()))
            } else if let Some(base) = &parqtel {
                let mut pq = p.clone();
                if std::env::var_os("PARQTEL_COMPAT_LANG").is_some_and(|v| v == "promql") {
                    pq.push(("lang", "promql".to_string()));
                }
                match oracle::api(&http, base, ep, &pq).and_then(|got| {
                    Ok(normalise::compare(
                        &normalise::normalise(&want, c.ordered)?,
                        &normalise::normalise(&got, c.ordered)?,
                    ))
                }) {
                    Ok(Ok(())) => ("PASS", "PASS", None),
                    Ok(Err(d)) => ("PASS", "FAIL", Some(d)),
                    Err(e) => ("PASS", "FAIL", Some(e.to_string())),
                }
            } else {
                ("PASS", "SKIP", None)
            };
            let verdict = if oracle_verdict == "FAIL" || parqtel_verdict == "FAIL" {
                "FAIL"
            } else if parqtel_verdict == "SKIP" {
                "SKIP"
            } else {
                "PASS"
            };
            println!(
                "{:<32} oracle {:<4} parqtel {:<4} {verdict}{}",
                c.id,
                oracle_verdict,
                parqtel_verdict,
                detail
                    .as_ref()
                    .map(|d| format!(": {d}"))
                    .unwrap_or_default()
            );
            let mut r = json!({"id": c.id, "endpoint": ep, "query": c.q, "ordered": c.ordered,
                               "oracle_status": want["status"], "oracle": oracle_verdict,
                               "parqtel": parqtel_verdict, "verdict": verdict});
            if let Some(d) = detail {
                r["detail"] = json!(d);
            }
            results.push(r);
            oracle_out.push(json!({"id": c.id, "endpoint": ep, "params": p.iter().cloned().collect::<std::collections::BTreeMap<_, _>>(), "response": want}));
        }
    } // oracle dropped here: container removed before we report
    let out = dir.join("out");
    let save = |name: &str, v: Value| -> Result<()> {
        std::fs::write(out.join(name), serde_json::to_string_pretty(&v)? + "\n")?;
        println!("wrote {}", out.join(name).canonicalize()?.display());
        Ok(())
    };
    save(
        "oracle.json",
        json!({"prometheus": version, "queries": oracle_out}),
    )?;
    let count = |v: &str| results.iter().filter(|r| r["verdict"] == v).count();
    println!(
        "PASS {} FAIL {} SKIP {} (of {})",
        count("PASS"),
        count("FAIL"),
        count("SKIP"),
        results.len()
    );
    let fails = count("FAIL");
    save(
        "results.json",
        json!({"prometheus": version, "parqtel": parqtel, "results": results}),
    )?;
    // Default (ParQL) mode: the FAIL set must equal the pinned list. Promql mode is not pinned.
    // Oracle-only runs have no Parqtel FAILs to compare, so the pin applies only with an endpoint.
    if parqtel.is_some() && std::env::var_os("PARQTEL_COMPAT_LANG").is_none_or(|v| v != "promql") {
        let pinned = pinned_default_fails()?;
        let observed: std::collections::BTreeSet<String> = results
            .iter()
            .filter(|r| r["verdict"] == "FAIL")
            .filter_map(|r| r["id"].as_str().map(str::to_string))
            .collect();
        if observed != pinned {
            let new: Vec<_> = observed.difference(&pinned).cloned().collect();
            let gone: Vec<_> = pinned.difference(&observed).cloned().collect();
            bail!("default-mode FAIL set differs from KNOWN_DEVIATIONS.md: new {new:?}, no longer failing {gone:?}");
        }
    }
    if bad_oracle > 0 {
        bail!("{bad_oracle} oracle responses did not match the corpus expectation");
    }
    // Promql mode: any FAIL fails the run. Default mode: the pinned set above decides.
    let promql = std::env::var_os("PARQTEL_COMPAT_LANG").is_some_and(|v| v == "promql");
    if promql && fails > 0 {
        bail!("{fails} queries FAILED");
    }
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("upstream") => match args.as_slice() {
            [_, bin, checkout] => upstream::run(Path::new(bin), Path::new(checkout), false),
            [_, bin, checkout, flag] if flag == "--all" => upstream::run(Path::new(bin), Path::new(checkout), true),
            _ => bail!("usage: parqtel-compat upstream BIN CHECKOUT [--all]"),
        },
        Some("run") => {
            let (parqtel, bin) = match (args.get(1).map(String::as_str), args.get(2), args.get(3)) {
                (Some("--parqtel"), Some(url), None) => (Some(url.trim_end_matches('/').to_string()), None),
                (Some("--parqtel-bin"), Some(path), None) => (None, Some(PathBuf::from(path))),
                (None, None, None) => (None, None),
                _ => bail!("usage: parqtel-compat gen | run [--parqtel BASE_URL | --parqtel-bin PATH]"),
            };
            run(parqtel, bin)
        }
        _ => bail!("usage: parqtel-compat gen | run [--parqtel BASE_URL | --parqtel-bin PATH] | upstream BIN CHECKOUT"),
    }
}
