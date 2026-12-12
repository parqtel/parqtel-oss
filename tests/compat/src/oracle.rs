//! Throwaway Prometheus oracle: promtool imports the OpenMetrics fixture into a
//! temp dir, then one container serves it. `Drop` always removes both.

use anyhow::{anyhow, bail, Context, Result};
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

fn docker(args: &[&str]) -> Result<String> {
    let out = Command::new("docker").args(args).output().context("running docker")?;
    if !out.status.success() {
        bail!("docker {}: {}", args.join(" "), String::from_utf8_lossy(&out.stderr).trim());
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

pub struct Oracle {
    name: String,
    dir: PathBuf,
    pub base: String,
}

impl Oracle {
    /// `fixture_dir` holds `metrics.om`; mounted read-only.
    pub fn start(version: &str, fixture_dir: &Path, experimental: bool) -> Result<Self> {
        let image = format!("prom/prometheus:{version}");
        let stamp = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_nanos();
        let tag = format!("{}-{stamp}", std::process::id());
        let dir = std::env::temp_dir().join(format!("parqtel-compat-{tag}"));
        std::fs::create_dir_all(&dir)?;
        let dir = dir.canonicalize()?;
        // The image runs as `nobody`.
        std::fs::set_permissions(&dir, std::os::unix::fs::PermissionsExt::from_mode(0o777))?;
        let mut o = Oracle { name: format!("parqtel-compat-oracle-{tag}"), dir, base: String::new() };

        let fx = fixture_dir.canonicalize()?;
        let blocks = docker(&[
            "run", "--rm", "--entrypoint", "/bin/promtool",
            "-v", &format!("{}:/in:ro", fx.display()),
            "-v", &format!("{}:/data", o.dir.display()),
            &image, "tsdb", "create-blocks-from", "openmetrics", "/in/metrics.om", "/data",
        ])?;
        println!("promtool create-blocks-from openmetrics:\n{blocks}");

        let id = docker(&[
            "run", "-d", "--name", &o.name, "-p", "127.0.0.1::9090",
            "-v", &format!("{}:/prometheus", o.dir.display()),
            &image,
            "--config.file=/etc/prometheus/prometheus.yml",
            "--storage.tsdb.path=/prometheus",
            // The fixture is dated 2026-01-01; the 15d default would drop it.
            "--storage.tsdb.retention.time=10y",
            "--web.listen-address=:9090",
        ].into_iter().chain(experimental.then_some("--enable-feature=promql-experimental-functions")).collect::<Vec<_>>())?;
        println!("docker run -d {image}: container {}", &id[..12.min(id.len())]);

        let port = docker(&["port", &o.name, "9090/tcp"])?;
        let addr = port.lines().next().ok_or_else(|| anyhow!("no port mapping"))?;
        o.base = format!("http://{addr}");

        let http = reqwest::blocking::Client::new();
        let t = Instant::now();
        loop {
            if http.get(format!("{}/-/ready", o.base)).send().map(|r| r.status().is_success()).unwrap_or(false) {
                break;
            }
            if t.elapsed() > Duration::from_secs(60) {
                let logs = docker(&["logs", "--tail", "20", &o.name]).unwrap_or_default();
                bail!("prometheus not ready after 60s at {}\n{logs}", o.base);
            }
            std::thread::sleep(Duration::from_millis(300));
        }
        println!("oracle ready at {} after {:.1}s", o.base, t.elapsed().as_secs_f64());
        Ok(o)
    }
}

impl Drop for Oracle {
    fn drop(&mut self) {
        match docker(&["rm", "-f", &self.name]) {
            Ok(_) => println!("removed container {}", self.name),
            Err(e) => eprintln!("cleanup failed: {e}"),
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// GET `{base}/api/v1/{endpoint}`; the body is returned even on HTTP 4xx/5xx
/// because Prometheus reports query errors as JSON with those statuses.
pub fn api(http: &reqwest::blocking::Client, base: &str, endpoint: &str, params: &[(&str, String)]) -> Result<Value> {
    let r = http.get(format!("{base}/api/v1/{endpoint}")).query(params).send()?;
    Ok(r.json()?)
}
