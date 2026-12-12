//! Import the same OpenMetrics samples used by promtool through Parqtel's OTLP JSON API.
//! Histogram buckets are sent as individual gauge series with their exact `le` labels;
//! native histogram conversion would not preserve this classic-histogram fixture.
use anyhow::{anyhow, bail, Context, Result};
use serde_json::{json, Value};
use std::{
    io::Write,
    net::TcpListener,
    path::Path,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

pub const UNSUPPORTED: &[(&str, &str)] = &[
    (
        "special_values",
        "OTLP JSON numeric values cannot represent NaN or infinity",
    ),
    (
        "http.server.duration",
        "quoted UTF-8 metric/label names require verified round-trip support",
    ),
    (
        "plain_metric",
        "quoted dotted label names require verified round-trip support",
    ),
];

#[derive(Debug, PartialEq)]
struct Point {
    name: String,
    labels: Vec<(String, String)>,
    value: f64,
    timestamp: i64,
}

fn parse_line(line: &str) -> Result<Point> {
    let (metric, rest) = line
        .split_once('}')
        .ok_or_else(|| anyhow!("missing label terminator"))?;
    let (name, labels) = metric
        .split_once('{')
        .ok_or_else(|| anyhow!("missing labels"))?;
    let mut parsed = Vec::new();
    let mut cursor = labels;
    while !cursor.is_empty() {
        let (key, after_key) = cursor
            .split_once('=')
            .ok_or_else(|| anyhow!("missing label value"))?;
        let value_end = after_key
            .char_indices()
            .skip(1)
            .find_map(|(i, c)| {
                if c == '"' && !after_key[..i].ends_with('\\') {
                    Some(i + 1)
                } else {
                    None
                }
            })
            .ok_or_else(|| anyhow!("unterminated label"))?;
        let value: String = serde_json::from_str(&after_key[..value_end])?;
        parsed.push((key.to_string(), value));
        cursor = after_key[value_end..]
            .strip_prefix(',')
            .unwrap_or(&after_key[value_end..]);
    }
    if name == "rpc_duration_seconds_bucket" {
        // promtool canonicalises OpenMetrics integer `le` to Prometheus's `1.0` form.
        for (key, value) in &mut parsed {
            if key == "le" && value.parse::<i64>().is_ok() {
                value.push_str(".0");
            }
        }
    }
    let mut fields = rest.split_whitespace();
    let value = fields.next().context("missing value")?.parse::<f64>()?;
    if !value.is_finite() {
        bail!("non-finite fixture value requires an explicit SKIP");
    }
    let timestamp = fields
        .next()
        .context("missing timestamp")?
        .strip_suffix(".000")
        .context("non-integral fixture timestamp")?
        .parse()?;
    if fields.next().is_some() {
        bail!("extra sample fields");
    }
    Ok(Point {
        name: name.to_string(),
        labels: parsed,
        value,
        timestamp,
    })
}

fn points(fixture: &str) -> Result<Vec<Point>> {
    let mut out = Vec::new();
    for (n, line) in fixture.lines().enumerate() {
        if line.starts_with('#') {
            continue;
        }
        // Unsupported families are skipped *as a whole*, including every sample.
        if line.starts_with("special_values{")
            || line.starts_with("{\"http.server.duration\"")
            || line.starts_with("plain_metric{")
        {
            continue;
        }
        out.push(parse_line(line).with_context(|| format!("OpenMetrics line {}", n + 1))?);
    }
    Ok(out)
}

/// Only the runner-owned temporary server may receive fixture writes.
/// Refuse nonempty instances even on that path.
pub fn load(http: &reqwest::blocking::Client, base: &str, fixture: &str) -> Result<()> {
    let empty: Value = http
        .get(format!("{base}/api/v1/labels"))
        .send()?
        .error_for_status()?
        .json()?;
    if empty["status"] != "success" || empty["data"].as_array().is_none_or(|a| !a.is_empty()) {
        bail!("Parqtel target must be an empty, isolated instance: {base}");
    }
    let points = points(fixture)?;
    let mut total = 0usize;
    // Chunk to stay below HTTP body limits and avoid an unbounded request.
    for chunk in points.chunks(400) {
        let metrics: Vec<Value> = chunk.iter().map(|p| json!({
            "name": p.name,
            "gauge": {"dataPoints": [{
                "timeUnixNano": (p.timestamp * 1_000_000_000).to_string(),
                "asDouble": p.value,
                "attributes": p.labels.iter().map(|(k, v)| json!({"key": k, "value": {"stringValue": v}})).collect::<Vec<_>>()
            }]}
        })).collect();
        let response: Value = http
            .post(format!("{base}/v1/metrics/json"))
            .json(&json!({"resourceMetrics": [{"scopeMetrics": [{"metrics": metrics}]}]}))
            .send()?
            .error_for_status()?
            .json()?;
        let ingested = response["ingested"]
            .as_u64()
            .context("missing ingested count")?;
        if ingested != chunk.len() as u64 {
            bail!(
                "Parqtel ingested {ingested} of {} fixture points",
                chunk.len()
            );
        }
        total += chunk.len();
    }
    println!("loaded {total} exact finite OpenMetrics samples into Parqtel");
    Ok(())
}

pub fn unsupported(query: &str) -> Option<&'static str> {
    UNSUPPORTED
        .iter()
        .find(|(name, _)| query.contains(name))
        .map(|(_, reason)| *reason)
}

struct TempDir(std::path::PathBuf);
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub struct Server {
    child: Child,
    dir: TempDir,
    pub base: String,
}

impl Server {
    /// Starts a server. `experimental` sets `query.experimental_functions`: upstream runs with it
    /// on (its test engine enables experimental functions), the differential with it off (the
    /// production default that the oracle uses). `classic_histograms` sets `ingest.classic_histogram_series`:
    /// upstream runs with it off (promqltest loads custom-bucket histograms without classic series), the
    /// differential with the production default on.
    pub fn start(binary: &Path, experimental: bool, classic_histograms: bool) -> Result<Self> {
        let tag = format!(
            "{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        );
        let dir = TempDir(std::env::temp_dir().join(format!("parqtel-compat-server-{tag}")));
        std::fs::create_dir(&dir.0)?;
        let port = TcpListener::bind("127.0.0.1:0")?.local_addr()?.port();
        let config = dir.0.join("config.toml");
        let query = format!("[query]\nexperimental_functions = {experimental}\n");
        std::fs::File::create(&config)?.write_all(format!("[server]\ngrpc_bind_address = \"\"\n[storage]\nretention_days = 3650\n[auth]\nenabled = false\n[ingest]\nclassic_histogram_series = {classic_histograms}\n{query}").as_bytes())?;
        let child = Command::new(binary)
            .arg("--config")
            .arg(&config)
            .arg("--data-dir")
            .arg(dir.0.join("data"))
            .arg("--bind")
            .arg(format!("127.0.0.1:{port}"))
            .arg("serve")
            .current_dir(&dir.0)
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(dir.0.join("server.log"))?)
            .spawn()
            .with_context(|| format!("starting Parqtel binary {}", binary.display()))?;
        let mut server = Self {
            child,
            dir,
            base: format!("http://127.0.0.1:{port}"),
        };
        let http = reqwest::blocking::Client::new();
        let t = Instant::now();
        loop {
            if http
                .get(format!("{}/ready", server.base))
                .send()
                .is_ok_and(|r| r.status().is_success())
            {
                break;
            }
            if let Some(status) = server.child.try_wait()? {
                bail!(
                    "Parqtel exited {status}: {}",
                    std::fs::read_to_string(server.dir.0.join("server.log"))?
                );
            }
            if t.elapsed() > Duration::from_secs(30) {
                bail!(
                    "Parqtel did not become ready: {}",
                    std::fs::read_to_string(server.dir.0.join("server.log"))?
                );
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        println!("isolated Parqtel ready at {}", server.base);
        Ok(server)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        // TempDir removes the data after the child exits.
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn parses_finite_samples_without_changing_labels_or_timestamp() {
        let p = parse_line("rpc_duration_seconds_bucket{job=\"api\",instance=\"i-2\",le=\"+Inf\"} 42 1767225600.000").unwrap();
        assert_eq!(
            p,
            Point {
                name: "rpc_duration_seconds_bucket".into(),
                labels: vec![
                    ("job".into(), "api".into()),
                    ("instance".into(), "i-2".into()),
                    ("le".into(), "+Inf".into())
                ],
                value: 42.0,
                timestamp: 1767225600
            }
        );
        let le = parse_line("rpc_duration_seconds_bucket{job=\"api\",le=\"1\"} 3 1767225600.000")
            .unwrap();
        assert_eq!(
            le.labels,
            vec![("job".into(), "api".into()), ("le".into(), "1.0".into())]
        );
        let p = points(&crate::fixture::generate()).unwrap();
        assert_eq!(p.len(), 7520); // 12 counter + 5 gauge + 3 signed gauge + 42 classic histogram series, 80 gap points
        assert!(p.iter().all(|p| p.value.is_finite()));
    }
}
