//! One-shot subcommands: `compact`, `inspect` and `export`.

use parqtel_core::{BlockIndex, BlockIndexStore, Config};
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;

/// The one-shot command merges with an unscoped registry and never updates the
/// shared catalog. Against a bucket it would delete merged sources the catalog
/// still lists, or retire a block its writer still needs for recovery. Remote
/// compaction belongs to the compactor role, which scopes ownership and
/// publishes retirements atomically.
fn refuse_remote_compaction(config: &Config) -> anyhow::Result<()> {
    if config.object_store.enabled {
        anyhow::bail!(
            "`parqtel compact` works on local blocks only; with object_store.enabled \
             run a node with server.role = \"compactor\" instead"
        );
    }
    Ok(())
}

pub(crate) async fn run_compact(
    config: Config,
    idx: Arc<tokio::sync::RwLock<BlockIndex>>,
    _lidx: Arc<tokio::sync::RwLock<BlockIndex>>,
) -> anyhow::Result<()> {
    refuse_remote_compaction(&config)?;
    tracing::info!("Running one-off metrics compaction; stop serving before running this command");
    let index_path = idx.read().await.sidecar_path().to_path_buf();
    let store = Arc::new(BlockIndexStore::at_path(index_path));
    let mut compacted = 0usize;
    loop {
        let count = parqtel_core::storage::Compactor::compact_metrics_levels_once(
            &idx,
            &store,
            &config.storage,
        )
        .await?;
        if count == 0 {
            break;
        }
        compacted += count;
    }
    parqtel_core::storage::persist_once(&idx, &store).await?;
    println!("Compacted {compacted} metrics blocks");
    Ok(())
}

pub(crate) async fn run_inspect(
    index: Arc<tokio::sync::RwLock<BlockIndex>>,
    log_index: Arc<tokio::sync::RwLock<BlockIndex>>,
) -> anyhow::Result<()> {
    let idx = index.read().await;
    let lidx = log_index.read().await;
    let summary = serde_json::json!({
        "metrics": {
            "block_count": idx.total_blocks(),
            "total_rows": idx.total_rows(),
            "total_bytes": idx.total_bytes(),
            "metric_names": idx.all_metrics().into_iter().collect::<Vec<_>>(),
        },
        "logs": {
            "block_count": lidx.total_blocks(),
            "total_rows": lidx.total_rows(),
            "total_bytes": lidx.total_bytes(),
        }
    });
    println!("{}", serde_json::to_string_pretty(&summary)?);
    Ok(())
}

pub(crate) async fn run_export(
    config: Config,
    index: Arc<tokio::sync::RwLock<BlockIndex>>,
    metric: String,
    start: String,
    end: String,
    output: PathBuf,
) -> anyhow::Result<()> {
    // Prevent path traversal: ensure output is within data directory
    let data_dir = config
        .storage
        .data_dir
        .canonicalize()
        .unwrap_or_else(|_| config.storage.data_dir.clone());

    // For output path, canonicalize the parent directory since file may not exist yet
    let output_parent = output.parent().unwrap_or(&output);
    let output_path = output_parent
        .canonicalize()
        .unwrap_or_else(|_| output_parent.to_path_buf());

    if !output_path.starts_with(&data_dir) {
        return Err(anyhow::anyhow!(
            "Output path must be within data directory: {}",
            data_dir.display()
        ));
    }

    let start_dt = chrono::DateTime::parse_from_rfc3339(&start)?;
    let end_dt = chrono::DateTime::parse_from_rfc3339(&end)?;
    let start_ns = start_dt.timestamp_nanos_opt().unwrap_or(0);
    let end_ns = end_dt.timestamp_nanos_opt().unwrap_or(0);

    let blocks = {
        let idx = index.read().await;
        idx.query(start_ns, end_ns, Some(&metric))
    };

    let points =
        parqtel_core::storage::Scanner::scan(blocks, metric, start_ns, end_ns, None).await?;

    let mut file = std::fs::File::create(output)?;
    writeln!(file, "timestamp_ns,value,labels")?;
    for p in &points {
        writeln!(
            file,
            "{},{},{:?}",
            p.timestamp_ns,
            v_to_f64(&p.value),
            p.labels
        )?;
    }

    println!("Exported {} points", points.len());
    Ok(())
}

pub(crate) fn v_to_f64(v: &parqtel_core::MetricValue) -> f64 {
    match v {
        parqtel_core::MetricValue::Double(f) => *f,
        parqtel_core::MetricValue::Int(i) => *i as f64,
        parqtel_core::MetricValue::Histogram(h) => h.sum,
        parqtel_core::MetricValue::Summary(s) => s.sum,
        parqtel_core::MetricValue::NativeHistogram(h) => h.sum,
    }
}

/// `translate --from parql --to promql`: PromQL on stdout; refusals and experimental notes on
/// stderr. A refusal is an error, so nothing reaches stdout and the exit code is non-zero.
pub(crate) fn run_translate(from: &str, to: &str, expr: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        from == "parql" && to == "promql",
        "translate supports only --from parql --to promql"
    );
    let t = parqtel_query::translate::translate_parql_to_promql(expr)
        .map_err(|refused| anyhow::anyhow!("{refused}"))?;
    for name in &t.experimental {
        eprintln!("note: {name} is experimental in PromQL; the output needs --enable-feature=promql-experimental-functions");
    }
    println!("{}", t.promql);
    Ok(())
}

/// `lint --lang promql <expr>`: findings on stdout, one per line. Any finding or a syntax error is
/// an error, so the exit code is non-zero; an expression PromQL accepts prints nothing and exits zero.
pub(crate) fn run_lint(lang: &str, expr: &str) -> anyhow::Result<()> {
    anyhow::ensure!(lang == "promql", "lint supports only --lang promql");
    let findings = parqtel_query::lint::lint_promql(expr).map_err(|e| anyhow::anyhow!("{e}"))?;
    if findings.is_empty() {
        return Ok(());
    }
    for f in &findings {
        println!("{}", f.0);
    }
    anyhow::bail!("{} finding(s) for PromQL", findings.len())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::*;

    #[test]
    fn one_shot_compaction_is_refused_against_a_bucket() {
        let mut config = Config::default();
        assert!(refuse_remote_compaction(&config).is_ok());
        config.object_store.enabled = true;
        let error = refuse_remote_compaction(&config).unwrap_err().to_string();
        assert!(error.contains("compactor"), "{error}");
    }
}
