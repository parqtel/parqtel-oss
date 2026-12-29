//! Scale fixture for the scalability baseline (plan Phase 0 exit gate).
//!
//! Writes N metric blocks through the real writer (`metric_runs_to_block` +
//! `write_block_file` with a series index), builds the block index, and times
//! the queries the plan's gate names. Each measurement runs in a fresh process.
//!
//! `fixture <dir> <blocks>`                 write blocks and the index sidecar
//! `measure index <dir>`                    C6: index query time over all blocks
//! `measure single <dir>`                   single-series query over the fixture
//! `measure sum-by <dir>`                   24 h `sum by` over the fixture
//!
//! `publish <dir>`                          upload blocks and catalog to MinIO
//! `measure-s3 single|sum-by <dir>`         cold reader: C5 catalog read, C2 GETs
//!
//! Series are a fixed total (`BENCH_SERIES`) at every size, so only the
//! block count changes between runs. The C1 compaction pass is in the
//! `compaction` mode.
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use parqtel_core::config::QueryConfig;
use parqtel_core::models::storage::{BlockMetadata, MetricRun, SignalType, StorageModel};
use parqtel_core::storage::{write_block_file, FooterIndex, Scanner};
use parqtel_core::{BlockIndex, DataPoint, LabelSet, MetricKind, MetricValue};
use parqtel_query::executor::QueryExecutor;
use parqtel_query::parser::parse_expr;
use std::collections::{BTreeMap, HashSet};
use std::error::Error;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::RwLock;

const METRIC: &str = "scale_requests_total";
/// Series per block. Fixed so block size, not series count, is what scales.
/// Series per block: `BENCH_SERIES` (default 4). C1 uses a large value so an L0
/// block carries a realistic row count.
fn series_per_block() -> usize {
    std::env::var("BENCH_SERIES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(4)
}
/// Rows per series: `BENCH_ROWS` (default 4). The range-read measurement raises
/// it so one block holds tens of megabytes of data pages.
fn rows_per_series() -> usize {
    std::env::var("BENCH_ROWS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(4)
}
const ROW_STEP_NS: i64 = 15_000_000_000;
/// Each block covers one five-minute window, adjacent blocks back to back.
const BLOCK_SPAN_NS: i64 = 300_000_000_000;
const BASE_NS: i64 = 1_700_000_000_000_000_000;
const DAY_NS: i64 = 86_400_000_000_000;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::builder()
                .with_default_directive(tracing::Level::WARN.into())
                .from_env_lossy(),
        )
        .with_writer(std::io::stderr)
        .try_init()
        .map_err(|error| std::io::Error::other(error.to_string()))?;
    // Limits are installed once, before any scan. The default is far above any
    // fixture size, so a query is never truncated unless BENCH_MAX_SCAN_BLOCKS says so.
    let max_scan_blocks = std::env::var("BENCH_MAX_SCAN_BLOCKS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1_000_000);
    let q = QueryConfig::default();
    Scanner::configure_limits(
        max_scan_blocks,
        q.max_concurrent_scans,
        q.compaction_scan_slots,
    )?;
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [mode, dir, blocks] if mode == "fixture" => write_fixture(Path::new(dir), blocks.parse()?),
        [mode, dir] if mode == "publish" => publish_fixture(Path::new(dir)).await,
        [mode, dir] if mode == "compaction" => measure_compaction(Path::new(dir)).await,
        [mode, which, dir] if mode == "measure" => measure(which, Path::new(dir)).await,
        [mode] if mode == "catalog-probe" => catalog_probe().await,
        [mode] if mode == "catalog-sweep" => catalog_sweep().await,
        [mode, which, dir] if mode == "measure-s3" => measure_s3(which, Path::new(dir)).await,
        _ => Err("usage: scale_fixture fixture <dir> <blocks> | publish <dir> | measure index|single|sum-by <dir> | measure-s3 single|sum-by <dir>".into()),
    }
}

fn write_fixture(dir: &Path, blocks: usize) -> Result<(), Box<dyn Error>> {
    fs::create_dir_all(dir)?;
    let resource = LabelSet::default();
    let mut index = BlockIndex::new(dir);
    let mut points_per_block = Vec::with_capacity(series_per_block() * rows_per_series());

    for block in 0..blocks {
        // Eight blocks share one five-minute window, so every window holds
        // enough L0 blocks for a compaction group to form (C1).
        // Each block takes a 30-second slot in its window, so blocks in one window
        // do not share timestamps but still group by window.
        let base_ns =
            BASE_NS + (block / 8) as i64 * BLOCK_SPAN_NS + (block % 8) as i64 * 30_000_000_000;
        points_per_block.clear();
        // The merge requires each block's series in ascending fingerprint order,
        // which the ingest path also produces. Sort before emitting points.
        let mut series_labels: Vec<LabelSet> = (0..series_per_block())
            .map(|series| {
                LabelSet::try_from_iter(vec![
                    ("instance", format!("i-{series}")),
                    ("pod", format!("pod-{}", series % 2)),
                ])
            })
            .collect::<std::result::Result<_, _>>()?;
        series_labels.sort_by_key(|labels| labels.fingerprint());
        for labels in series_labels {
            for row in 0..rows_per_series() {
                points_per_block.push(DataPoint::new(
                    base_ns + row as i64 * ROW_STEP_NS,
                    MetricValue::Double((block * 10 + row) as f64),
                    labels.clone(),
                )?);
            }
        }
        let run = MetricRun {
            name: METRIC,
            kind: MetricKind::Gauge,
            resource: &resource,
            points: points_per_block.iter().collect(),
        };
        let (batch, table) = StorageModel::metric_runs_to_block(&[run])?;
        let path = dir.join(format!("m_l0_{block:08}.parquet"));
        write_block_file(
            &path,
            batch,
            "zstd",
            std::env::var("BENCH_ZSTD_LEVEL")
                .ok()
                .and_then(|v| v.parse().ok()),
            std::env::var("BENCH_ROW_GROUP")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(100_000),
            None,
            Some(FooterIndex::Series(&table)),
        )?;
        index.add(BlockMetadata {
            path: path.clone(),
            start_timestamp_ns: base_ns,
            end_timestamp_ns: base_ns + (rows_per_series() as i64 - 1) * ROW_STEP_NS,
            row_count: series_per_block() * rows_per_series(),
            size_bytes: fs::metadata(&path)?.len(),
            metric_names: HashSet::from([METRIC.to_string()]),
            label_names: HashSet::from(["instance".to_string(), "pod".to_string()]),
            label_values: BTreeMap::new(),
            signal_type: SignalType::Metrics,
            wal_range: None,
            services: None,
            log_counts: None,
            source_crc: None,
        });
    }
    fs::write(index.sidecar_path(), index.serialize()?)?;
    println!("wrote {blocks} blocks to {}", dir.display());
    Ok(())
}

async fn measure(which: &str, dir: &Path) -> Result<(), Box<dyn Error>> {
    let mut index = BlockIndex::new(dir);
    let started = Instant::now();
    index.load()?;
    let load_ms = started.elapsed().as_millis();
    let blocks = index.total_blocks();

    // The end of the data, not a block count times a window: a block can span far
    // more than one window, and a window shorter than the data prunes pages.
    let end_ns = index
        .blocks
        .iter()
        .map(|b| b.end_timestamp_ns)
        .max()
        .unwrap_or(BASE_NS)
        + 1;
    let (query, start_ns, end_ns) = match which {
        // C6: a full-retention index query, the path that scans every block.
        "index" => {
            let started = Instant::now();
            let hits = index.query(BASE_NS, end_ns, Some(METRIC)).len();
            let full_us = started.elapsed().as_micros();
            // A dashboard reads the newest hour. Repeat so the timing is stable.
            let narrow_start = end_ns - 3_600_000_000_000;
            let started = Instant::now();
            let mut narrow_hits = 0;
            for _ in 0..200 {
                narrow_hits = index.query(narrow_start, end_ns, Some(METRIC)).len();
            }
            let narrow_us = started.elapsed().as_micros() / 200;
            println!(
                "c6_index_load_ms={load_ms} blocks={blocks} hits={hits} query_ms={} full_us={full_us} narrow_hits={narrow_hits} narrow_us={narrow_us}",
                full_us / 1000
            );
            return Ok(());
        }
        "single" => (format!("{METRIC}{{instance=\"i-0\"}}"), BASE_NS, end_ns),
        "sum-by" => (
            format!("sum by (pod) ({METRIC})"),
            end_ns.saturating_sub(DAY_NS),
            end_ns,
        ),
        other => return Err(format!("unknown measurement: {other}").into()),
    };

    let executor = QueryExecutor::new(
        Arc::new(RwLock::new(index)),
        Arc::new(RwLock::new(BlockIndex::new(dir))),
        dir.to_path_buf(),
    );
    let expr = parse_expr(&query)?;
    let started = Instant::now();
    let result = executor
        .execute_ast(&expr, start_ns, end_ns, Some(60_000_000_000))
        .await?;
    let points: usize = result.series.iter().map(|s| s.samples.len()).sum();
    let checksum: f64 = result
        .series
        .iter()
        .flat_map(|s| s.samples.iter())
        .map(|sample| sample.value)
        .sum();
    println!(
        "{which} points={points} sum={checksum} query={query:?} blocks={blocks} series={} scanned_blocks={} truncated_blocks={} query_ms={}",
        result.series.len(),
        result.scanned_blocks,
        result.truncated_blocks,
        started.elapsed().as_millis()
    );
    Ok(())
}

const BUCKET: &str = "parqtel-bench";
/// Object key prefix: `BENCH_PREFIX` (default `scale`), so each size gets its own namespace.
fn prefix() -> String {
    std::env::var("BENCH_PREFIX").unwrap_or_else(|_| "scale".into())
}
const ENDPOINT: &str = "http://127.0.0.1:9000";

/// Every ranged GET the fixture's store made: object name, start, end. Filled by
/// [`RecordingStore`], read by `report_coverage`.
static RANGES: std::sync::Mutex<Vec<(String, u64, u64)>> = std::sync::Mutex::new(Vec::new());

/// An object store that forwards to another and records each ranged read, so the
/// fixture can say how much of each object a query covered without any hook in the
/// production read path.
#[derive(Debug)]
struct RecordingStore {
    inner: Arc<dyn object_store::ObjectStore>,
}

impl std::fmt::Display for RecordingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RecordingStore({})", self.inner)
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for RecordingStore {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if let Some(object_store::GetRange::Bounded(range)) = &options.range {
            if let Ok(mut ranges) = RANGES.lock() {
                ranges.push((location.to_string(), range.start, range.end));
            }
        }
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// Prints how much of each object the recorded ranged GETs covered, merged so
/// overlapping reads count once: objects with ranged reads, objects without (read
/// whole or untouched), and the maximum and median coverage.
fn report_coverage(
    ranges: Vec<(String, u64, u64)>,
    sizes: &std::collections::HashMap<String, u64>,
) {
    let mut per_object: std::collections::HashMap<String, Vec<(u64, u64)>> = Default::default();
    for (name, start, end) in ranges {
        let key = name.rsplit('/').next().unwrap_or(&name).to_string();
        per_object.entry(key).or_default().push((start, end));
    }
    let mut coverage: Vec<f64> = Vec::new();
    for (name, mut spans) in per_object.clone() {
        spans.sort();
        let mut merged: Vec<(u64, u64)> = Vec::new();
        for (a, b) in spans {
            match merged.last_mut() {
                Some(last) if a <= last.1 => last.1 = last.1.max(b),
                _ => merged.push((a, b)),
            }
        }
        let covered: u64 = merged.iter().map(|(a, b)| b - a).sum();
        if let Some(size) = sizes.get(&name).filter(|size| **size > 0) {
            coverage.push(covered as f64 / *size as f64);
        }
    }
    coverage.sort_by(|a, b| b.total_cmp(a));
    let ranged = coverage.len();
    println!(
        "coverage objects={} ranged={ranged} unranged={} max={:.1}% median={:.1}% at_90_or_more={}",
        sizes.len(),
        sizes.len().saturating_sub(ranged),
        coverage.first().copied().unwrap_or(0.0) * 100.0,
        coverage.get(ranged / 2).copied().unwrap_or(0.0) * 100.0,
        coverage.iter().filter(|c| **c >= 0.9).count()
    );
}

/// Builds the MinIO-backed store that the server uses, rooted at `cache_dir`.
fn s3_store(
    cache_dir: std::path::PathBuf,
) -> Result<parqtel_core::storage::block_store::ObjectBlockStore, Box<dyn Error>> {
    // Built here, not through `ObjectBlockStore::s3`, so the client can be wrapped
    // in a `RecordingStore`; the settings match what `s3` would build.
    let client = object_store::aws::AmazonS3Builder::from_env()
        .with_bucket_name(BUCKET)
        .with_region("us-east-1")
        .with_endpoint(ENDPOINT)
        .with_allow_http(true)
        .with_access_key_id("parqtel")
        .with_secret_access_key("parqtel-bench-secret")
        .build()?;
    let store = parqtel_core::storage::block_store::ObjectBlockStore::new(
        Arc::new(RecordingStore {
            inner: Arc::new(client),
        }),
        &prefix(),
        cache_dir,
        1 << 34,
        tokio::runtime::Handle::current(),
    )?;
    // `BENCH_RANGE_MIN_BYTES` and `BENCH_CHUNK_BYTES` compare range-read settings;
    // unset, the store keeps its defaults.
    let var = |name: &str| std::env::var(name).ok().and_then(|v| v.parse::<u64>().ok());
    Ok(
        match (var("BENCH_RANGE_MIN_BYTES"), var("BENCH_CHUNK_BYTES")) {
            (None, None) => store,
            (min, chunk) => store.with_range_read(
                min.unwrap_or(parqtel_core::storage::block_source::RANGE_READ_MIN_BYTES),
                chunk.unwrap_or(parqtel_core::storage::block_source::CHUNK_BYTES),
            ),
        },
    )
}

/// Reads the catalog, refreshes it five times with nothing changed, then has a
/// writer append one block and refreshes again. An idle refresh holds the
/// snapshot's version and every delta body, so it should move no bytes, and a
/// refresh after one flush should fetch just that one small delta.
async fn catalog_probe() -> Result<(), Box<dyn Error>> {
    let cache = std::env::temp_dir().join("scale-fixture-probe-cache");
    let store = Arc::new(s3_store(cache)?);
    let reader = store.catalog(&prefix());
    let writer = store.catalog(&prefix());
    let started = Instant::now();
    let Some(view) = reader.refresh().await? else {
        return Err("no catalog found in MinIO; run publish first".into());
    };
    let full_ms = started.elapsed().as_millis();
    let snapshot_bytes = parqtel_core::storage::object_io::snapshot().catalog_manifest_bytes;
    let before = parqtel_core::storage::object_io::snapshot();
    let mut idle_ms = Vec::new();
    for _ in 0..5 {
        let started = Instant::now();
        reader.refresh().await?;
        idle_ms.push(started.elapsed().as_millis());
    }
    let idle = parqtel_core::storage::object_io::snapshot();
    let template = view
        .manifest
        .blocks
        .first()
        .cloned()
        .ok_or("the catalog is empty")?;
    let mut extra = template;
    extra.key = "m_l0_probe_one_more.parquet".into();
    writer.add_blocks(vec![extra]).await?;
    let started = Instant::now();
    let after_flush = reader.refresh().await?.ok_or("catalog vanished")?;
    let flush_ms = started.elapsed().as_millis();
    let end = parqtel_core::storage::object_io::snapshot();
    println!(
        "blocks={} snapshot_bytes={snapshot_bytes} full_read_ms={full_ms} idle_refresh_ms={idle_ms:?} idle_bodies_read={} idle_not_modified={} after_one_flush_ms={flush_ms} after_one_flush_bodies_read={} last_body_bytes={} blocks_after={}",
        view.manifest.blocks.len(),
        idle.catalog_reads - before.catalog_reads,
        idle.catalog_not_modified - before.catalog_not_modified,
        end.catalog_reads - idle.catalog_reads,
        end.catalog_manifest_bytes,
        after_flush.manifest.blocks.len(),
    );
    // Leave the bucket as it was.
    let probe = parqtel_core::storage::CatalogDelta {
        retire: vec!["m_l0_probe_one_more.parquet".into()],
        ..Default::default()
    };
    writer.append_delta(&probe).await?;
    Ok(())
}

/// 2, 4, 8 and 16 concurrent writers each append blocks to the published
/// catalog while a compactor folds every 100 ms and each writer folds past the
/// threshold on its own sync tick. Every writer has its own catalog handle, as
/// separate nodes would. Records PUTs, refused creates and lost folds per size,
/// checks that no block was lost, then retires what it added.
async fn catalog_sweep() -> Result<(), Box<dyn Error>> {
    use parqtel_core::storage::{object_io, CatalogDelta};
    const PER_WRITER: usize = 50;
    // BENCH_NO_FOLD=1 turns every fold off, to separate append latency from the
    // snapshot transfers a fold makes.
    let fold_off = std::env::var("BENCH_NO_FOLD").is_ok();
    let cache = std::env::temp_dir().join("scale-fixture-sweep-cache");
    let store = Arc::new(s3_store(cache)?);
    let base = store.catalog(&prefix());
    let view = base.refresh().await?.ok_or("run publish first")?;
    let template = view
        .manifest
        .blocks
        .first()
        .cloned()
        .ok_or("empty catalog")?;
    let start_blocks = view.manifest.blocks.len();
    // Retired keys are retired for good, so a rerun must not reuse a key an
    // earlier run's cleanup retired.
    let run = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_millis();
    println!("start_blocks={start_blocks} per_writer={PER_WRITER}");
    let mut added = Vec::new();
    for writers in [2usize, 4, 8, 16] {
        let before = object_io::snapshot();
        let started = Instant::now();
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let compactor = {
            let catalog = store.catalog(&prefix());
            let done = done.clone();
            tokio::spawn(async move {
                let mut folds = 0usize;
                while !done.load(std::sync::atomic::Ordering::SeqCst) {
                    if !fold_off && catalog.fold_as_compactor().await.is_ok_and(|n| n > 0) {
                        folds += 1;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
                folds
            })
        };
        let mut step_keys: Vec<String> = Vec::new();
        let mut tasks = Vec::new();
        for w in 0..writers {
            let catalog = store.catalog(&prefix());
            let template = template.clone();
            let keys: Vec<String> = (0..PER_WRITER)
                .map(|i| format!("m_l0_sweep_{run}_{writers}_{w}_{i}.parquet"))
                .collect();
            added.extend(keys.iter().cloned());
            step_keys.extend(keys.iter().cloned());
            tasks.push(tokio::spawn(async move {
                let mut worst = 0u128;
                for (i, key) in keys.into_iter().enumerate() {
                    let mut block = template.clone();
                    block.key = key;
                    let t = Instant::now();
                    catalog.add_blocks(vec![block]).await?;
                    worst = worst.max(t.elapsed().as_micros());
                    // This writer's sync tick: fold past the threshold.
                    if !fold_off && i % 10 == 9 {
                        catalog.fold_if_needed().await?;
                    }
                }
                Ok::<u128, parqtel_core::Error>(worst)
            }));
        }
        let mut worst_us = 0u128;
        for task in tasks {
            worst_us = worst_us.max(task.await??);
        }
        done.store(true, std::sync::atomic::Ordering::SeqCst);
        let compactor_folds = compactor.await?;
        let wall_ms = started.elapsed().as_millis();
        let after = object_io::snapshot();
        // A brand-new handle has no cached view, so this is what a cold reader sees.
        let fresh = store.catalog(&prefix());
        let seen = fresh.read_view(None).await?.ok_or("catalog vanished")?;
        let present: std::collections::HashSet<&str> = seen
            .manifest
            .blocks
            .iter()
            .map(|b| b.key.as_str())
            .collect();
        let missing: Vec<&String> = step_keys
            .iter()
            .filter(|key| !present.contains(key.as_str()))
            .collect();
        println!(
            "writers={writers} appends={} wall_ms={wall_ms} worst_append_us={worst_us} puts={} refused_creates={} lost_folds={} compactor_folds={compactor_folds} step_keys_missing={} blocks_seen={} blocks_expected={}",
            writers * PER_WRITER,
            after.put_requests - before.put_requests,
            after.catalog_publish_retries - before.catalog_publish_retries,
            after.catalog_fold_retries - before.catalog_fold_retries,
            missing.len(),
            seen.manifest.blocks.len(),
            start_blocks + added.len(),
        );
        if let Some(first) = missing.first() {
            println!("  first missing key: {first}");
        }
    }
    // Leave the bucket as it was.
    let cleanup = store.catalog(&prefix());
    cleanup
        .append_delta(&CatalogDelta {
            retire: added,
            ..Default::default()
        })
        .await?;
    cleanup.fold_deltas().await?;
    let end = cleanup.refresh().await?.ok_or("catalog vanished")?;
    println!("end_blocks={}", end.manifest.blocks.len());
    Ok(())
}

/// Uploads every block through the server's publish path and writes the catalog.
async fn publish_fixture(dir: &Path) -> Result<(), Box<dyn Error>> {
    let store = Arc::new(s3_store(dir.join("cache-publish"))?);
    let mut index = BlockIndex::new(dir);
    index.load()?;
    // `BENCH_RECONCILE=1` adopts blocks from their footers, for a directory that
    // holds block files but no sidecar. The index stays in memory: publishing needs
    // only the blocks, and `measure-s3` reads the catalog, not the sidecar.
    if std::env::var("BENCH_RECONCILE").is_ok() {
        let stats = parqtel_core::storage::reconcile(&mut index, SignalType::Metrics)?;
        println!("reconciled adopted={}", stats.adopted);
    }
    let mut blocks = Vec::new();
    for meta in index.blocks.iter() {
        let path = meta.path.clone();
        // `publish` is blocking and uses the handle, so run it off the async worker.
        let owned = store.clone();
        tokio::task::spawn_blocking(move || {
            parqtel_core::storage::block_store::BlockStore::publish(owned.as_ref(), &path)
        })
        .await??;
        blocks.push(parqtel_core::storage::object_catalog::CatalogBlock::from_metadata(meta)?);
    }
    let catalog = store.catalog(&prefix());
    catalog.add_blocks(blocks).await?;
    catalog.fold_deltas().await?;
    Ok(())
}

/// Cold reader: a fresh process, an empty cache, and the catalog read from MinIO.
/// Times the catalog sync (C5) and one query whose blocks all come through `fill` (C2).
async fn measure_s3(which: &str, dir: &Path) -> Result<(), Box<dyn Error>> {
    let cache = dir.join("cache-cold");
    let _ = fs::remove_dir_all(&cache);
    let store = Arc::new(s3_store(cache)?);
    let _ = parqtel_core::storage::block_store::install(store.clone());
    let sync_started = Instant::now();
    let manifest = store
        .catalog(&prefix())
        .manifest()
        .await?
        .ok_or("no catalog found in MinIO; run publish first")?;
    let sync_ms = sync_started.elapsed().as_millis();
    let io_before = parqtel_core::storage::object_io::snapshot();

    let mut index = BlockIndex::new(dir);
    for entry in manifest.blocks.iter() {
        let meta = entry.to_metadata(dir);
        index.add(meta);
    }
    let blocks = index.total_blocks();
    // The end of the data, not a block count times a window: a block can span far
    // more than one window, and a window shorter than the data prunes pages.
    let end_ns = index
        .blocks
        .iter()
        .map(|b| b.end_timestamp_ns)
        .max()
        .unwrap_or(BASE_NS)
        + 1;
    let (query, start_ns, end_ns) = match which {
        "single" => (format!("{METRIC}{{instance=\"i-0\"}}"), BASE_NS, end_ns),
        // `BENCH_QUERY` points the dashboard query at data this fixture did not
        // write, such as blocks from a real ingest run.
        "sum-by" => (
            std::env::var("BENCH_QUERY").unwrap_or_else(|_| format!("sum by (pod) ({METRIC})")),
            end_ns.saturating_sub(DAY_NS),
            end_ns,
        ),
        other => return Err(format!("unknown s3 measurement: {other}").into()),
    };
    let executor = QueryExecutor::new(
        Arc::new(RwLock::new(index)),
        Arc::new(RwLock::new(BlockIndex::new(dir))),
        dir.to_path_buf(),
    );
    let expr = parse_expr(&query)?;
    let started = Instant::now();
    let result = executor
        .execute_ast(&expr, start_ns, end_ns, Some(60_000_000_000))
        .await?;
    // Taken straight after the first run, so the cold time and the cold request
    // and byte counts do not include the warm repeat below.
    let cold_ms = started.elapsed().as_millis();
    let heads_cold = store.length_heads();
    let io_cold = parqtel_core::storage::object_io::snapshot();
    // The recorded ranges at the same point, so a warm repeat that evicts and
    // refetches chunks cannot inflate the cold coverage.
    let cold_ranges = RANGES.lock().map(|r| r.clone()).unwrap_or_default();
    // The same query again in this process: footers, indexes and chunks are
    // warm, and the block lengths are known, so it should send no HEAD and no GET.
    let warm_started = Instant::now();
    let _ = executor
        .execute_ast(&expr, start_ns, end_ns, Some(60_000_000_000))
        .await?;
    let warm_ms = warm_started.elapsed().as_millis();
    let warm_gets =
        parqtel_core::storage::object_io::snapshot().get_requests - io_cold.get_requests;
    let warm_heads = store.length_heads() - heads_cold;
    println!("warm_repeat query_ms={warm_ms} gets={warm_gets} heads={warm_heads} cold_heads={heads_cold}");
    // A fingerprint of the answer, so a ranged read can be compared with a local
    // read of the same block without printing every point.
    let points: usize = result.series.iter().map(|s| s.samples.len()).sum();
    let checksum: f64 = result
        .series
        .iter()
        .flat_map(|s| s.samples.iter())
        .map(|sample| sample.value)
        .sum();
    println!(
        "{which} points={points} sum={checksum} blocks={blocks} series={} scanned_blocks={} truncated_blocks={} query_ms={cold_ms} catalog_sync_ms={sync_ms} manifest_bytes={} get_requests={} get_bytes={}",
        result.series.len(),
        result.scanned_blocks,
        result.truncated_blocks,
        io_cold.catalog_manifest_bytes,
        io_cold.get_requests - io_before.get_requests,
        io_cold.get_bytes - io_before.get_bytes,
    );
    if std::env::var("BENCH_COVERAGE").is_ok() {
        let sizes = manifest
            .blocks
            .iter()
            .map(|b| (b.key.clone(), b.size_bytes))
            .collect();
        report_coverage(cold_ranges, &sizes);
    }
    Ok(())
}

/// C1: time one metric compaction pass over a copy of the fixture, and report
/// L0 rows consumed per second against the derived ceiling (53K rows/s).
/// Runs in its own process, so no other compaction shares the slot budget.
async fn measure_compaction(dir: &Path) -> Result<(), Box<dyn Error>> {
    let work = dir.join("compaction-copy");
    let _ = fs::remove_dir_all(&work);
    fs::create_dir_all(&work)?;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_type()?.is_file() {
            fs::copy(entry.path(), work.join(entry.file_name()))?;
        }
    }
    let mut index = BlockIndex::new(&work);
    index.load()?;
    let before: std::collections::HashMap<String, usize> = index
        .blocks
        .iter()
        .map(|b| (b.path.to_string_lossy().into_owned(), b.row_count))
        .collect();
    let blocks_before = index.total_blocks();
    let index = Arc::new(RwLock::new(index));
    let store = Arc::new(parqtel_core::storage::BlockIndexStore::at_path(
        work.join("index.json"),
    ));
    let config = parqtel_core::BlockConfig {
        data_dir: work.clone(),
        compression: "zstd".into(),
        ..Default::default()
    };
    // Loop passes until one merges nothing or the budget runs out, so the result
    // is throughput, not the per-pass cap.
    let budget = std::time::Duration::from_secs(
        std::env::var("BENCH_C1_SECS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(60),
    );
    let started = Instant::now();
    let (mut passes, mut merges) = (0usize, 0usize);
    while started.elapsed() < budget {
        let n =
            parqtel_core::storage::Compactor::compact_metrics_levels_once(&index, &store, &config)
                .await?;
        if n == 0 {
            break;
        }
        passes += 1;
        merges += n;
        // `BENCH_STOP_AT_FIRST_L2` keeps the first, smallest L2 instead of letting
        // later passes fold it into ever larger rewrites of the same window.
        if std::env::var("BENCH_STOP_AT_FIRST_L2").is_ok()
            && index.read().await.blocks.iter().any(|b| {
                b.path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.starts_with("m_l2_"))
            })
        {
            break;
        }
    }
    let secs = started.elapsed().as_secs_f64();
    let after: std::collections::HashSet<String> = index
        .read()
        .await
        .blocks
        .iter()
        .map(|b| b.path.to_string_lossy().into_owned())
        .collect();
    // A merge preserves total rows, so count the sources it retired.
    let (retired_blocks, rows_consumed) = before
        .iter()
        .filter(|(path, _)| !after.contains(*path))
        .fold((0usize, 0usize), |(b, r), (_, rows)| (b + 1, r + *rows));
    println!(
        "c1 blocks_before={blocks_before} rows_per_block={} passes={passes} merges={merges} retired_blocks={retired_blocks} rows_consumed={rows_consumed} total_s={secs:.3} blocks_per_s={:.1} rows_per_s={:.0} s_per_merge={:.3} drained={} ceiling_rows_per_s=53000",
        series_per_block() * rows_per_series(),
        retired_blocks as f64 / secs.max(1e-9),
        rows_consumed as f64 / secs.max(1e-9),
        secs / merges.max(1) as f64,
        started.elapsed() < budget,
    );
    Ok(())
}
