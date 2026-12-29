//! Raw vs rollup range-query latency over a 90-day window, at one commit.
//!
//! `fixture` writes raw blocks for `BENCH_HISTORY_DAYS` days (default 91; 20 series,
//! 30s samples, 2h blocks), then runs the rollup builder to completion. The fixture
//! raises `retention_1h_days` to the history length plus two days, so the 1h tier keeps
//! every day the fixture writes. With the default 90-day retention, the 1h tier holds one
//! day less, and the builder still settles.
//! `measure raw` queries the whole raw index. `measure rollup` keeps only the last
//! 7 days of raw blocks (`BlockConfig` default retention) and serves older history from
//! the 5m and 1h tiers (default `RollupConfig` retention). Both variants query the same
//! window, [end - W, end], at a 1h step, where W is `BENCH_WINDOW_HOURS` hours when set, else
//! `BENCH_WINDOW_DAYS` days (default 90). Each run is its own process, so caches start cold.
//!
//! `BENCH_MAX_SCAN_BLOCKS` (default 4096) and `BENCH_MAX_RAW_SAMPLES` (default
//! 100000000) override the scan and raw-sample limits for `measure`. The product
//! defaults are 1024 and 5000000.
//!
//!   BENCH_HISTORY_DAYS=91 target/release/examples/bench_rollup_range fixture <dir>
//!   BENCH_WINDOW_DAYS=90 target/release/examples/bench_rollup_range measure raw <dir>
//!   BENCH_WINDOW_DAYS=90 target/release/examples/bench_rollup_range measure rollup <dir>
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use parqtel_core::config::QueryConfig;
use parqtel_core::models::storage::{BlockMetadata, MetricRun, SignalType, StorageModel};
use parqtel_core::storage::{persist_blocking, write_block_file, FooterIndex};
use parqtel_core::{
    BlockConfig, BlockIndex, BlockIndexStore, DataPoint, LabelSet, MetricKind, MetricValue,
    RetentionHold, RollupConfig, RollupService, Scanner,
};
use parqtel_query::executor::QueryExecutor;
use std::collections::{BTreeMap, HashSet};
use std::error::Error;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::RwLock;

const NS: i64 = 1_000_000_000;
const HOUR_NS: i64 = 3600 * NS;
const DAY_NS: i64 = 24 * HOUR_NS;
/// BlockConfig default `block_duration_secs` (7200).
const BLOCK_NS: i64 = 2 * HOUR_NS;
const SAMPLE_NS: i64 = 30 * NS;
const SAMPLES_PER_BLOCK: i64 = BLOCK_NS / SAMPLE_NS;
const SERIES: usize = 20;
/// Raw history written before the window end, unless `BENCH_HISTORY_DAYS` overrides it.
const DEFAULT_HISTORY_DAYS: i64 = 91;
/// Query window length: the default `retention_1h_days`.
const WINDOW_DAYS: i64 = 90;
/// BlockConfig default `retention_days`.
const RAW_RETENTION_DAYS: i64 = 7;
const METRIC: &str = "bench_requests_total";
/// Counter resets every three days (8640 samples at 30s).
const RESET_SAMPLES: i64 = 3 * 2880;
/// Warm runs after one cold run, per query.
const WARM_RUNS: usize = 5;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_writer(std::io::stderr)
        .init();
    let max_scan_blocks = env_usize("BENCH_MAX_SCAN_BLOCKS", 4096)?;
    let max_raw_samples = env_usize("BENCH_MAX_RAW_SAMPLES", 100_000_000)?;
    // Installed once, before any scan.
    let q = QueryConfig::default();
    Scanner::configure_limits(
        max_scan_blocks,
        q.max_concurrent_scans,
        q.compaction_scan_slots,
    )?;
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [mode, dir] if mode == "fixture" => fixture(Path::new(dir)).await,
        [mode, dir] if mode == "bounds" => bounds(Path::new(dir)).await,
        [mode, variant, dir] if mode == "measure" => {
            measure(variant, Path::new(dir), max_scan_blocks, max_raw_samples).await
        }
        _ => Err("usage: bench_rollup_range fixture <dir> | measure raw|rollup <dir>".into()),
    }
}

fn env_usize(name: &str, default: usize) -> Result<usize, Box<dyn Error>> {
    match std::env::var(name) {
        Ok(value) => Ok(value.parse()?),
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(error.into()),
    }
}

async fn fixture(dir: &Path) -> Result<(), Box<dyn Error>> {
    let history_days = match std::env::var("BENCH_HISTORY_DAYS") {
        Ok(value) => value.parse::<i64>()?,
        Err(_) => DEFAULT_HISTORY_DAYS,
    };
    if history_days <= WINDOW_DAYS {
        return Err(format!("BENCH_HISTORY_DAYS must exceed {WINDOW_DAYS}").into());
    }
    let now = chrono::Utc::now()
        .timestamp_nanos_opt()
        .ok_or("clock out of range")?;
    // Raw data runs up to the last block boundary at or before now, as in production.
    // The builder settles windows about two hours behind now, so every built window
    // has raw data behind it.
    let end = now.div_euclid(BLOCK_NS) * BLOCK_NS;
    let start = end.div_euclid(DAY_NS) * DAY_NS - history_days * DAY_NS;

    let raw_dir = dir.join("raw");
    fs::create_dir_all(&raw_dir)?;
    let resource = LabelSet::default();
    let series_labels = (0..SERIES)
        .map(|series| LabelSet::try_from_iter(vec![("host", format!("host-{series:02}"))]))
        .collect::<parqtel_core::Result<Vec<_>>>()?;
    let mut index = BlockIndex::new(&raw_dir);
    let mut block_start = start;
    while block_start < end {
        let mut points = Vec::with_capacity(SERIES * SAMPLES_PER_BLOCK as usize);
        for (series, labels) in series_labels.iter().enumerate() {
            for row in 0..SAMPLES_PER_BLOCK {
                let ts = block_start + row * SAMPLE_NS;
                let sample = (ts - start) / SAMPLE_NS;
                let value = (sample % RESET_SAMPLES) as f64 * (1.0 + (series % 5) as f64);
                points.push(DataPoint::new(
                    ts,
                    MetricValue::Double(value),
                    labels.clone(),
                )?);
            }
        }
        points.sort_by_cached_key(|p| (p.labels.fingerprint(), p.timestamp_ns));
        let run = MetricRun {
            name: METRIC,
            kind: MetricKind::Gauge,
            resource: &resource,
            points: points.iter().collect(),
        };
        let (batch, table) = StorageModel::metric_runs_to_block(&[run])?;
        let path = raw_dir.join(format!("metrics-{block_start}.parquet"));
        write_block_file(
            &path,
            batch,
            "zstd",
            None,
            100_000,
            None,
            Some(FooterIndex::Series(&table)),
        )?;
        index.add(BlockMetadata {
            path: path.clone(),
            start_timestamp_ns: block_start,
            end_timestamp_ns: block_start + (SAMPLES_PER_BLOCK - 1) * SAMPLE_NS,
            row_count: points.len(),
            size_bytes: fs::metadata(&path)?.len(),
            metric_names: HashSet::from([METRIC.to_string()]),
            label_names: HashSet::from(["host".to_string()]),
            label_values: BTreeMap::new(),
            signal_type: SignalType::Metrics,
            wal_range: None,
            services: None,
            log_counts: None,
            source_crc: None,
        });
        block_start += BLOCK_NS;
    }
    persist_blocking(&index, &BlockIndexStore::new(&index))?;
    let raw_blocks = index.blocks.len();

    // Keep the whole fixture history in the 1h tier (see the module docs). `measure`
    // only queries the last WINDOW_DAYS, so this does not change what it reads.
    let config = RollupConfig {
        retention_1h_days: history_days as u64 + 2,
        ..RollupConfig::default()
    };
    let service = RollupService::open(
        dir,
        Arc::new(RwLock::new(index)),
        RetentionHold::new(),
        BlockConfig {
            data_dir: dir.to_path_buf(),
            ..Default::default()
        },
        config,
    )?;
    let started = Instant::now();
    let mut passes = 0usize;
    loop {
        let pass_started = Instant::now();
        let stats = service.pass(now).await;
        passes += 1;
        eprintln!(
            "pass={passes} pass_ms={:.0} built_5m={} built_1h={} deferred={} elapsed_s={:.1}",
            pass_started.elapsed().as_secs_f64() * 1000.0,
            stats.built_5m,
            stats.built_1h,
            stats.deferred,
            started.elapsed().as_secs_f64()
        );
        if stats.built_5m == 0 && stats.built_1h == 0 && stats.deferred == 0 {
            break;
        }
        if passes == 10_000 {
            return Err("rollup build did not settle after 10000 passes".into());
        }
    }

    let (five, hour) = service.tiers();
    // The builder writes tier sidecars only from its persist loop or on shutdown, which
    // this fixture never starts. Persist them so `measure` loads this state.
    for tier in [&five, &hour] {
        let index = tier.read().await;
        persist_blocking(&index, &BlockIndexStore::new(&index))?;
    }
    let window_start = end - WINDOW_DAYS * DAY_NS;
    let first_1h = hour
        .read()
        .await
        .blocks
        .first()
        .map(|b| b.start_timestamp_ns)
        .ok_or("1h tier is empty after the build")?;
    if first_1h > window_start {
        return Err(format!(
            "1h tier starts at {first_1h}, after the {WINDOW_DAYS}-day window start {window_start}"
        )
        .into());
    }
    let five_blocks = five.read().await.blocks.len();
    let hour_blocks = hour.read().await.blocks.len();
    fs::write(dir.join("meta.txt"), format!("end_ns={end}\n"))?;
    println!(
        "fixture raw_blocks={raw_blocks} tier_5m_blocks={five_blocks} tier_1h_blocks={hour_blocks} \
         history_days={:.2} passes={passes} build_secs={:.1}",
        (end - first_1h) as f64 / DAY_NS as f64,
        started.elapsed().as_secs_f64()
    );
    Ok(())
}

async fn measure(
    variant: &str,
    dir: &Path,
    max_scan_blocks: usize,
    max_raw_samples: usize,
) -> Result<(), Box<dyn Error>> {
    if variant != "raw" && variant != "rollup" {
        return Err(format!("unknown variant: {variant}").into());
    }
    let meta = fs::read_to_string(dir.join("meta.txt"))?;
    let end = meta_value(&meta, "end_ns=")?;
    // Window length in hours: BENCH_WINDOW_HOURS wins, else BENCH_WINDOW_DAYS (default 90).
    let window_hours = match std::env::var("BENCH_WINDOW_HOURS") {
        Ok(_) => env_usize("BENCH_WINDOW_HOURS", 0)? as i64,
        Err(_) => env_usize("BENCH_WINDOW_DAYS", WINDOW_DAYS as usize)? as i64 * 24,
    };
    if window_hours <= 0 {
        return Err("BENCH_WINDOW_HOURS / BENCH_WINDOW_DAYS must be positive".into());
    }
    let window_start = end - window_hours * HOUR_NS;

    let mut raw_index = BlockIndex::new(&dir.join("raw"));
    raw_index.load()?;
    if variant == "rollup" {
        let kept_from = end - RAW_RETENTION_DAYS * DAY_NS;
        raw_index.retain(|b| b.end_timestamp_ns >= kept_from);
    }
    let raw_blocks = raw_index.blocks.len();
    println!(
        "variant={variant} raw_blocks_visible={raw_blocks} max_scan_blocks={max_scan_blocks} \
         max_raw_samples={max_raw_samples}"
    );
    let raw = Arc::new(RwLock::new(raw_index));
    let logs = Arc::new(RwLock::new(BlockIndex::new(&dir.join("logs"))));
    let base = QueryExecutor::new(raw.clone(), logs, dir.join("traces"))
        .with_result_limits(1_000, 10_000)
        .with_max_raw_samples(max_raw_samples);
    let exec = if variant == "rollup" {
        let service = RollupService::open(
            dir,
            raw,
            RetentionHold::new(),
            BlockConfig {
                data_dir: dir.to_path_buf(),
                ..Default::default()
            },
            RollupConfig::default(),
        )?;
        let (five, hour) = service.tiers();
        let five_blocks = five.read().await.blocks.len();
        let hour_blocks = hour.read().await.blocks.len();
        println!("variant=rollup tier_5m_blocks={five_blocks} tier_1h_blocks={hour_blocks}");
        base.with_rollups(five, hour)
    } else {
        base
    };

    let queries = [
        (
            "rate_by_host",
            format!("sum by (host) (rate({METRIC}[1h]))"),
        ),
        ("instant_selector", METRIC.to_string()),
    ];
    for (label, text) in queries {
        let expr = parqtel_query::parser::parse_expr(&text)?;
        let mut times = Vec::with_capacity(WARM_RUNS + 1);
        let mut last = None;
        for _ in 0..=WARM_RUNS {
            let started = Instant::now();
            let result = exec
                .execute_ast(&expr, window_start, end, Some(HOUR_NS))
                .await?;
            times.push(started.elapsed().as_secs_f64() * 1000.0);
            last = Some(result);
        }
        let result = last.ok_or("no runs")?;
        let cold_ms = times[0];
        let mut warm = times[1..].to_vec();
        warm.sort_by(f64::total_cmp);
        let samples: usize = result.series.iter().map(|s| s.samples.len()).sum();
        let value_sum: f64 = result
            .series
            .iter()
            .flat_map(|s| &s.samples)
            .map(|s| s.value)
            .sum();
        let digest = result_digest(&result);
        println!(
            "variant={variant} query={label} window_hours={window_hours} step=1h cold_ms={cold_ms:.1} \
             warm_min_ms={:.1} warm_median_ms={:.1} warm_max_ms={:.1} series={} samples={samples} \
             value_sum={value_sum:.6} points_scanned={} scanned_blocks={} truncated_blocks={} \
             warnings={} digest={digest:016x}",
            warm[0],
            warm[warm.len() / 2],
            warm[warm.len() - 1],
            result.series.len(),
            result.points_scanned,
            result.scanned_blocks,
            result.truncated_blocks,
            result.warnings.len(),
        );
        for warning in &result.warnings {
            println!("  warning: {warning}");
        }
        if let Ok(path) = std::env::var("BENCH_DUMP") {
            dump(&result, &format!("{path}.{variant}.{label}"))?;
        }
    }
    Ok(())
}

fn meta_value(meta: &str, key: &str) -> Result<i64, Box<dyn Error>> {
    let value = meta
        .lines()
        .find_map(|line| line.strip_prefix(key))
        .ok_or_else(|| format!("meta.txt lacks {key}"))?;
    Ok(value.parse()?)
}

/// Order-stable FNV-1a over every series (labels, then each sample's timestamp and
/// value bits). Equal digests mean the two variants returned identical results.
fn result_digest(result: &parqtel_query::models::QueryResult) -> u64 {
    let mut series: Vec<_> = result.series.iter().collect();
    series.sort_by(|a, b| a.labels.cmp(&b.labels));
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    let mut feed = |bytes: &[u8]| {
        for byte in bytes {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
    };
    for ts in series {
        for (key, value) in ts.labels.iter() {
            feed(key.as_bytes());
            feed(value.as_bytes());
        }
        for sample in &ts.samples {
            feed(&sample.timestamp_ns.to_le_bytes());
            feed(&sample.value.to_bits().to_le_bytes());
        }
    }
    hash
}

/// Writes every series as `labels<TAB>timestamp_ns<TAB>value`, sorted by labels, for diffing.
fn dump(result: &parqtel_query::models::QueryResult, path: &str) -> Result<(), Box<dyn Error>> {
    let mut series: Vec<_> = result.series.iter().collect();
    series.sort_by(|a, b| a.labels.cmp(&b.labels));
    let mut out = String::new();
    for ts in series {
        let labels: Vec<String> = ts.labels.iter().map(|(k, v)| format!("{k}={v}")).collect();
        for sample in &ts.samples {
            out.push_str(&format!(
                "{}\t{}\t{:?}\n",
                labels.join(","),
                sample.timestamp_ns,
                sample.value
            ));
        }
    }
    fs::write(path, out)?;
    Ok(())
}

/// Prints each tier's first and last block start, for probing window edges.
async fn bounds(dir: &Path) -> Result<(), Box<dyn Error>> {
    for (name, sub) in [("raw", "raw"), ("5m", "rollups/5m"), ("1h", "rollups/1h")] {
        let mut index = BlockIndex::new(&dir.join(sub));
        index.load()?;
        let starts: Vec<i64> = index.blocks.iter().map(|b| b.start_timestamp_ns).collect();
        match (starts.iter().min(), starts.iter().max()) {
            (Some(first), Some(last)) => println!(
                "tier={name} blocks={} first_start_ns={first} last_start_ns={last}",
                starts.len()
            ),
            _ => println!("tier={name} blocks=0"),
        }
    }
    Ok(())
}
