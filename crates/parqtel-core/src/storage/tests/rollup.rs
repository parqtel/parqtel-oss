//! Rollup tiers: built from real Parquet blocks, compared with a naive
//! per-bucket computation over the raw samples.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::*;
use crate::config::RollupConfig;
use crate::models::storage::MetricRun;
use crate::storage::rollup::{
    merge_buckets, read_rollup_info, read_rollup_metric, Bucket, RollupService,
};
use crate::storage::scanner::RowBudget;
use crate::storage::{RetentionHold, RetentionPolicy};
use std::collections::HashMap;

const NS: i64 = 1_000_000_000;
const HOUR: i64 = 3600 * NS;
const DAY: i64 = 24 * HOUR;
/// Midnight UTC five days ago: recent enough that tier retention (which reads
/// the wall clock) keeps everything the tests build.
fn base() -> i64 {
    chrono::Utc::now()
        .timestamp_nanos_opt()
        .unwrap()
        .div_euclid(DAY)
        * DAY
        - 5 * DAY
}

fn labels(host: &str) -> LabelSet {
    LabelSet::try_from_iter(vec![("host", host)]).unwrap()
}

fn point(ts: i64, v: f64, host: &str) -> DataPoint {
    DataPoint::new(ts, MetricValue::Double(v), labels(host)).unwrap()
}

/// Writes an indexed raw block holding `points` of `name` and adds it to `index`.
fn raw_block(
    dir: &std::path::Path,
    index: &mut BlockIndex,
    file: &str,
    name: &str,
    kind: MetricKind,
    mut points: Vec<DataPoint>,
) {
    points.sort_by(|a, b| {
        a.labels
            .fingerprint()
            .cmp(&b.labels.fingerprint())
            .then(a.timestamp_ns.cmp(&b.timestamp_ns))
    });
    let (start, end) = (
        points.iter().map(|p| p.timestamp_ns).min().unwrap(),
        points.iter().map(|p| p.timestamp_ns).max().unwrap(),
    );
    let resource = LabelSet::default();
    let run = MetricRun {
        name,
        kind,
        resource: &resource,
        points: points.iter().collect(),
    };
    let (batch, table) = StorageModel::metric_runs_to_block(&[run]).unwrap();
    let path = dir.join(file);
    crate::storage::write_block_file(
        &path,
        batch,
        "uncompressed",
        None,
        1000,
        None,
        Some(crate::storage::FooterIndex::Series(&table)),
    )
    .unwrap();
    index.add(BlockMetadata {
        path: path.clone(),
        start_timestamp_ns: start,
        end_timestamp_ns: end,
        row_count: points.len(),
        size_bytes: fs::metadata(&path).unwrap().len(),
        metric_names: HashSet::from([name.to_string()]),
        label_names: HashSet::new(),
        label_values: Default::default(),
        signal_type: SignalType::Metrics,
        wal_range: None,
        services: None,
        log_counts: None,
        source_crc: None,
    });
}

/// Per-bucket aggregates computed the obvious way.
fn naive(samples: &[(i64, f64)], bucket_ns: i64) -> Vec<Bucket> {
    let mut by: BTreeMap<i64, Vec<(i64, f64)>> = BTreeMap::new();
    for s in samples {
        by.entry(s.0.div_euclid(bucket_ns) * bucket_ns)
            .or_default()
            .push(*s);
    }
    by.into_iter()
        .map(|(ts, mut v)| {
            v.sort_by_key(|s| s.0);
            let mut increase = 0.0;
            for w in v.windows(2) {
                increase += if w[1].1 >= w[0].1 {
                    w[1].1 - w[0].1
                } else {
                    w[1].1
                };
            }
            Bucket {
                ts,
                count: v.len() as i64,
                sum: v.iter().map(|s| s.1).sum(),
                min: v.iter().map(|s| s.1).fold(f64::INFINITY, f64::min),
                max: v.iter().map(|s| s.1).fold(f64::NEG_INFINITY, f64::max),
                first_ts: v[0].0,
                first: v[0].1,
                last_ts: v[v.len() - 1].0,
                last: v[v.len() - 1].1,
                increase,
            }
        })
        .collect()
}

fn close(a: f64, b: f64) -> bool {
    (a - b).abs() <= 1e-9 * a.abs().max(b.abs()).max(1.0)
}

fn assert_buckets(got: &[Bucket], want: &[Bucket]) {
    assert_eq!(got.len(), want.len(), "bucket count");
    for (g, w) in got.iter().zip(want) {
        assert_eq!(
            (g.ts, g.count, g.first_ts, g.last_ts),
            (w.ts, w.count, w.first_ts, w.last_ts)
        );
        assert!(close(g.sum, w.sum), "sum {} vs {}", g.sum, w.sum);
        assert!(close(g.min, w.min) && close(g.max, w.max));
        assert!(close(g.first, w.first) && close(g.last, w.last));
        assert!(
            close(g.increase, w.increase),
            "increase {} vs {} at {}",
            g.increase,
            w.increase,
            g.ts
        );
    }
}

/// Every block of one tier's index, in time order.
async fn tier_blocks(index: &Arc<RwLock<BlockIndex>>) -> Vec<BlockMetadata> {
    index.read().await.blocks.to_vec()
}

fn read_all(blocks: &[BlockMetadata], metric: &str, host: &str) -> Vec<(String, Vec<Bucket>)> {
    let budget = RowBudget::new(u64::MAX);
    let mut out = Vec::new();
    let mut buckets = Vec::new();
    let mut kind = String::new();
    for b in blocks {
        for s in read_rollup_metric(&b.path, metric, None, &budget).unwrap() {
            if s.labels.get("host") == Some(host) {
                kind = s.kind.clone();
                buckets.extend(s.buckets);
            }
        }
    }
    out.push((kind, buckets));
    out
}

async fn drain(svc: &RollupService, now: i64) {
    let _guard = crate::storage::COMPACTION_BUDGET_TEST.lock().await;
    for _ in 0..400 {
        let stats = svc.pass(now).await;
        if stats.built_5m == 0 && stats.built_1h == 0 && stats.deferred == 0 {
            return;
        }
        // A deferred build means the process-wide compaction budget was busy
        // (tests share it); give the holder time to finish.
        if stats.deferred > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }
    panic!("rollup passes did not converge");
}

fn open(
    dir: &std::path::Path,
    raw: &Arc<RwLock<BlockIndex>>,
    cfg: RollupConfig,
) -> (Arc<RollupService>, RetentionHold) {
    let hold = RetentionHold::new();
    let storage = BlockConfig {
        data_dir: dir.to_path_buf(),
        compression: "uncompressed".into(),
        ..Default::default()
    };
    let svc = RollupService::open(dir, raw.clone(), hold.clone(), storage, cfg).unwrap();
    (svc, hold)
}

/// A counter with resets, sampled every 20s for `hours`, as `(ts, value)`.
fn counter(host_seed: u64, from: i64, hours: i64) -> Vec<(i64, f64)> {
    let mut state = host_seed;
    let mut v = 0.0;
    let mut out = Vec::new();
    let mut t = from;
    while t < from + hours * HOUR {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let r = (state >> 33) % 100;
        v = if r < 2 {
            (r as f64) * 0.5
        } else {
            v + (r % 7) as f64
        };
        out.push((t, v));
        t += 20 * NS;
    }
    out
}

#[test]
fn bucket_merge_is_associative_and_handles_resets_across_buckets() {
    // 10,20 | 5,8: the drop from 20 to 5 is a reset, so 5 counts as new increase.
    let a = Bucket::from_samples(0, &[(1, 10.0), (2, 20.0)]).unwrap();
    let b = Bucket::from_samples(10, &[(11, 5.0), (12, 8.0)]).unwrap();
    assert_eq!((a.increase, b.increase), (10.0, 3.0));
    let m = a.then(&b, 0);
    assert_eq!(m.increase, 18.0);
    assert_eq!((m.count, m.sum, m.min, m.max), (4, 43.0, 5.0, 20.0));
    assert_eq!((m.first_ts, m.last_ts, m.first, m.last), (1, 12, 10.0, 8.0));

    let samples: Vec<(i64, f64)> = counter(7, 0, 1);
    let whole = Bucket::from_samples(0, &samples).unwrap();
    for split in [1, 17, 100, 179] {
        let (l, r) = samples.split_at(split);
        let merged = Bucket::from_samples(0, l)
            .unwrap()
            .then(&Bucket::from_samples(0, r).unwrap(), 0);
        assert_buckets(&[merged], &[whole]);
    }
    // Three-way grouping gives the same answer as two-way.
    let parts: Vec<Bucket> = samples
        .chunks(50)
        .map(|c| Bucket::from_samples(0, c).unwrap())
        .collect();
    assert_buckets(&[merge_buckets(0, &parts).unwrap()], &[whole]);
}

/// 5m and 1h aggregates equal the naive computation, for out-of-order and
/// overlapping blocks, duplicate timestamps across blocks, resets inside and
/// across buckets, gaps and a window ending on the UTC day boundary.
#[tokio::test]
async fn rollups_match_the_raw_reference() {
    let dir = tempdir().unwrap();
    let mut idx = BlockIndex::new(dir.path());
    let mut truth: HashMap<&str, Vec<(i64, f64)>> = HashMap::new();
    for (seed, host) in [(1u64, "a"), (2, "b")] {
        // 26 hours from midnight, with a one-hour gap at 10:00..11:00.
        let all: Vec<(i64, f64)> = counter(seed, base(), 26)
            .into_iter()
            .filter(|(t, _)| !(base() + 10 * HOUR..base() + 11 * HOUR).contains(t))
            .collect();
        truth.insert(host, all.clone());
        // Three blocks that overlap in time; the overlap repeats exact samples
        // (a retried export), and each block is written in reverse order.
        let third = all.len() / 3;
        let cuts = [0, third + 50, 2 * third + 50, all.len()];
        let overlaps = [
            (0, third + 50),
            (third - 50, 2 * third + 50),
            (2 * third - 50, all.len()),
        ];
        let _ = cuts;
        for (n, (lo, hi)) in overlaps.into_iter().enumerate() {
            let pts: Vec<DataPoint> = all[lo..hi]
                .iter()
                .rev()
                .map(|(t, v)| point(*t, *v, host))
                .collect();
            raw_block(
                dir.path(),
                &mut idx,
                &format!("m_l0_{host}{n}.parquet"),
                "ctr",
                MetricKind::Sum,
                pts,
            );
        }
    }
    let raw = Arc::new(RwLock::new(idx));
    let (svc, hold) = open(dir.path(), &raw, RollupConfig::default());
    let now = base() + 3 * DAY;
    drain(&svc, now).await;

    let (five, hour) = svc.tiers();
    let (five, hour) = (tier_blocks(&five).await, tier_blocks(&hour).await);
    for host in ["a", "b"] {
        let (kind, got5) = read_all(&five, "ctr", host).remove(0);
        assert_eq!(kind, "Sum");
        assert_buckets(&got5, &naive(&truth[host], 300 * NS));

        // Days 0 and 1 are complete tiers; day 1 holds only the last 2h of data.
        let (_, got1h) = read_all(&hour, "ctr", host).remove(0);
        assert_buckets(&got1h, &naive(&truth[host], HOUR));
    }
    // The gap hour has no buckets at all, not zero-count ones.
    let (_, a5) = read_all(&five, "ctr", "a").remove(0);
    assert!(a5
        .iter()
        .all(|b| !(base() + 10 * HOUR..base() + 11 * HOUR).contains(&b.ts)));

    // Raw retention may now go up to the end of the last built hour window.
    assert!(hold.floor() > base() + 26 * HOUR);
    // The footer is the coverage record of the window.
    let info = read_rollup_info(&five[0].path).unwrap();
    assert_eq!((info.start_ns, info.end_ns), (base(), base() + HOUR));
    assert_eq!(info.metrics, vec!["ctr".to_string()]);
}

#[tokio::test]
async fn windows_are_built_once_and_only_after_they_settle() {
    let dir = tempdir().unwrap();
    let mut idx = BlockIndex::new(dir.path());
    raw_block(
        dir.path(),
        &mut idx,
        "m_l0_0.parquet",
        "g",
        MetricKind::Gauge,
        vec![
            point(base() + 10 * NS, 1.0, "a"),
            point(base() + 20 * NS, 3.0, "a"),
        ],
    );
    let raw = Arc::new(RwLock::new(idx));
    let (svc, hold) = open(dir.path(), &raw, RollupConfig::default());

    // Inside the settle interval (block_duration 2h + 5m): nothing is built and
    // raw data is not releasable.
    let stats = {
        let _guard = crate::storage::COMPACTION_BUDGET_TEST.lock().await;
        svc.pass(base() + HOUR).await
    };
    assert_eq!((stats.built_5m, stats.built_1h), (0, 0));
    assert!(
        hold.floor() <= base(),
        "raw data of an unbuilt window must be kept"
    );

    let now = base() + 4 * HOUR;
    drain(&svc, now).await;
    let before = tier_blocks(&svc.tiers().0).await;
    assert_eq!(before.len(), 1, "only the settled hour window is built");

    // A sample that arrives for a built window is not folded in later.
    let mut idx = raw.write().await;
    raw_block(
        dir.path(),
        &mut idx,
        "m_l0_late.parquet",
        "g",
        MetricKind::Gauge,
        vec![point(base() + 30 * NS, 100.0, "a")],
    );
    drop(idx);
    drain(&svc, now).await;
    let after = tier_blocks(&svc.tiers().0).await;
    assert_eq!(after, before);
    let (_, got) = read_all(&after, "g", "a").remove(0);
    assert_eq!((got[0].count, got[0].sum), (2, 4.0));
}

#[tokio::test]
async fn restart_adopts_published_blocks_and_discards_temp_files() {
    let dir = tempdir().unwrap();
    let mut idx = BlockIndex::new(dir.path());
    raw_block(
        dir.path(),
        &mut idx,
        "m_l0_0.parquet",
        "g",
        MetricKind::Gauge,
        vec![point(base() + 10 * NS, 1.0, "a")],
    );
    let raw = Arc::new(RwLock::new(idx));
    let now = base() + 4 * HOUR;
    let (svc, _) = open(dir.path(), &raw, RollupConfig::default());
    drain(&svc, now).await;
    let built = tier_blocks(&svc.tiers().0).await;
    assert_eq!(built.len(), 1);
    drop(svc);

    // Crash after the rename but before the sidecar was written, with a
    // half-written build next to it.
    let five_dir = dir.path().join("rollups/5m");
    let _ = fs::remove_file(five_dir.join("index.json"));
    fs::write(five_dir.join(".tmp_r5m_1.parquet"), b"partial").unwrap();

    let (svc, _) = open(dir.path(), &raw, RollupConfig::default());
    assert!(!five_dir.join(".tmp_r5m_1.parquet").exists());
    let adopted = tier_blocks(&svc.tiers().0).await;
    assert_eq!(adopted.len(), 1);
    assert_eq!(adopted[0].path, built[0].path);
    assert_eq!(adopted[0].start_timestamp_ns, built[0].start_timestamp_ns);
    let rebuilt = {
        let _guard = crate::storage::COMPACTION_BUDGET_TEST.lock().await;
        svc.pass(now).await
    };
    assert_eq!(rebuilt.built_5m, 0, "an adopted window is not built twice");
    let (_, got) = read_all(&adopted, "g", "a").remove(0);
    assert_eq!(got.len(), 1);
}

#[tokio::test]
async fn complex_and_oversized_metrics_are_marked_skipped_not_summarised() {
    let dir = tempdir().unwrap();
    let mut idx = BlockIndex::new(dir.path());
    let hist = DataPoint::new(
        base() + NS,
        MetricValue::histogram(3, 6.0, None, None, vec![1.0], vec![1, 2]),
        labels("a"),
    )
    .unwrap();
    raw_block(
        dir.path(),
        &mut idx,
        "m_l0_h.parquet",
        "lat",
        MetricKind::Histogram,
        vec![hist],
    );
    let big: Vec<DataPoint> = (0..50)
        .map(|i| point(base() + i * NS, i as f64, "a"))
        .collect();
    raw_block(
        dir.path(),
        &mut idx,
        "m_l0_g.parquet",
        "big",
        MetricKind::Gauge,
        big,
    );
    raw_block(
        dir.path(),
        &mut idx,
        "m_l0_ok.parquet",
        "ok",
        MetricKind::Gauge,
        vec![point(base() + NS, 1.0, "a")],
    );
    let raw = Arc::new(RwLock::new(idx));
    let cfg = RollupConfig {
        max_points_per_build: 10,
        ..Default::default()
    };
    let (svc, _) = open(dir.path(), &raw, cfg);
    drain(&svc, base() + 3 * DAY).await;

    let five = tier_blocks(&svc.tiers().0).await;
    let info = read_rollup_info(&five[0].path).unwrap();
    assert_eq!(info.metrics, vec!["ok".to_string()]);
    assert_eq!(info.skipped, vec!["big".to_string(), "lat".to_string()]);
    // The day block inherits what the hours could not cover.
    let hour = tier_blocks(&svc.tiers().1).await;
    let day = read_rollup_info(&hour[0].path).unwrap();
    assert_eq!(day.skipped, info.skipped);
    assert_eq!(day.metrics, vec!["ok".to_string()]);
}

/// Source tiers are only retired once the next tier holds their data.
#[tokio::test]
async fn retention_waits_for_the_successor_tier() {
    let dir = tempdir().unwrap();
    let now = chrono::Utc::now().timestamp_nanos_opt().unwrap();
    let day0 = now.div_euclid(DAY) * DAY - 20 * DAY;
    let mut idx = BlockIndex::new(dir.path());
    let samples: Vec<(i64, f64)> = counter(3, day0, 30);
    raw_block(
        dir.path(),
        &mut idx,
        "m_l0_old.parquet",
        "ctr",
        MetricKind::Sum,
        samples.iter().map(|(t, v)| point(*t, *v, "a")).collect(),
    );
    let raw = Arc::new(RwLock::new(idx));
    let (svc, hold) = open(dir.path(), &raw, RollupConfig::default());

    // Nothing is built yet: the 20-day-old raw block is past 7-day retention
    // but must survive, because no rollup covers it.
    let store = BlockIndexStore::at_path(dir.path().join("index.json"));
    let everything = crate::storage::OwnershipRegistry::everything();
    RetentionPolicy::enforce_scoped(&raw, &store, 7, &everything, Some(&hold))
        .await
        .unwrap();
    assert_eq!(raw.read().await.blocks.len(), 1);

    drain(&svc, now).await;
    // The raw block ends 18.75 days ago; the 5m tier covers it, so it may go.
    RetentionPolicy::enforce_scoped(&raw, &store, 7, &everything, Some(&hold))
        .await
        .unwrap();
    assert!(raw.read().await.blocks.is_empty());

    // 5m windows older than 14 days were retired after their day was rolled up
    // to 1h; the 1h tier still answers for them.
    let (five, hour) = svc.tiers();
    let (five, hour) = (tier_blocks(&five).await, tier_blocks(&hour).await);
    let cutoff = now - 14 * DAY;
    assert!(
        five.iter().all(|b| b.end_timestamp_ns >= cutoff),
        "old 5m windows remain"
    );
    assert!(hour.iter().any(|b| b.start_timestamp_ns == day0));
    let (_, got) = read_all(&hour, "ctr", "a").remove(0);
    let want = naive(&samples, HOUR);
    // Only compare the days that are fully inside the data.
    let end = day0 + 30 * HOUR;
    let got: Vec<Bucket> = got.into_iter().filter(|b| b.ts + HOUR <= end).collect();
    let want: Vec<Bucket> = want.into_iter().filter(|b| b.ts + HOUR <= end).collect();
    assert_buckets(&got, &want);
}

/// 1h retention shorter than the raw history must settle: days wholly before the
/// cutoff are not built (they would be deleted on the pass that built them), the
/// day holding the cutoff survives, and no pass rebuilds a deleted day.
#[tokio::test]
async fn one_hour_retention_below_history_settles_and_keeps_the_cutoff_day() {
    let dir = tempdir().unwrap();
    // Retention deletes a 1h block once its end is before `now - retention_1h_days`,
    // so that instant is the cutoff (retention.rs).
    // Midday UTC, so the cutoff falls inside its day and the day's early hours are at risk.
    let now = 20_000 * DAY + 12 * HOUR;
    let cutoff = now - 2 * DAY;
    let day0 = cutoff.div_euclid(DAY) * DAY - 2 * DAY;
    let mut idx = BlockIndex::new(dir.path());
    for d in 0..5 {
        let from = day0 + d * DAY;
        let samples: Vec<(i64, f64)> = counter(3, from, 24);
        raw_block(
            dir.path(),
            &mut idx,
            &format!("m_l{d}.parquet"),
            "ctr",
            MetricKind::Sum,
            samples.iter().map(|(t, v)| point(*t, *v, "a")).collect(),
        );
    }
    let raw = Arc::new(RwLock::new(idx));
    let cfg = RollupConfig {
        retention_5m_days: 2,
        retention_1h_days: 2,
        ..RollupConfig::default()
    };
    let (svc, _hold) = open(dir.path(), &raw, cfg);
    drain(&svc, now).await;

    let (_five, hour) = svc.tiers();
    let kept: Vec<i64> = hour
        .read()
        .await
        .blocks
        .iter()
        .map(|b| b.start_timestamp_ns)
        .collect();
    let cutoff_day = cutoff.div_euclid(DAY) * DAY;
    assert!(
        kept.contains(&cutoff_day),
        "the day holding the cutoff must be built and kept: kept={kept:?} cutoff_day={cutoff_day}"
    );
    assert!(
        kept.iter().all(|s| *s >= cutoff_day - DAY),
        "days wholly before the cutoff must not survive: {kept:?}"
    );
    assert!(kept.iter().all(|s| *s >= cutoff_day || *s + DAY > cutoff));
    let day: Vec<BlockMetadata> = hour
        .read()
        .await
        .blocks
        .iter()
        .filter(|b| b.start_timestamp_ns == cutoff_day)
        .cloned()
        .collect();
    let (_, buckets) = read_all(&day, "ctr", "a").remove(0);
    assert_eq!(
        buckets.len(),
        24,
        "cutoff day is missing the hours before the cutoff"
    );
}

/// When 1h retention starts after the oldest 5m block, the 5m hold must still advance
/// past the days the 1h tier never builds, so 5m retention can retire them. A hold stuck
/// at the origin keeps every 5m block forever.
#[tokio::test]
async fn five_minute_hold_advances_past_days_the_one_hour_tier_never_builds() {
    let dir = tempdir().unwrap();
    // Fixed midday clock: the day boundaries below must not move with the time of day.
    let now = 20_000 * DAY + 12 * HOUR;
    let day0 = now.div_euclid(DAY) * DAY - 6 * DAY;
    let mut idx = BlockIndex::new(dir.path());
    for d in 0..6 {
        let from = day0 + d * DAY;
        let samples: Vec<(i64, f64)> = counter(3, from, 24);
        raw_block(
            dir.path(),
            &mut idx,
            &format!("m_h{d}.parquet"),
            "ctr",
            MetricKind::Sum,
            samples.iter().map(|(t, v)| point(*t, *v, "a")).collect(),
        );
    }
    let raw = Arc::new(RwLock::new(idx));
    // 5m keeps 1 day; 1h keeps 2 days, so the oldest 1h day the builder keeps is
    // later than the oldest 5m block, and the 5m hold must walk past the gap.
    let cfg = RollupConfig {
        retention_5m_days: 1,
        retention_1h_days: 2,
        ..RollupConfig::default()
    };
    let (svc, _hold) = open(dir.path(), &raw, cfg);
    drain(&svc, now).await;

    let (five, hour) = svc.tiers();
    let kept_from = now - 2 * DAY;
    let first_kept_day = kept_from.div_euclid(DAY) * DAY;
    let five_starts: Vec<i64> = tier_blocks(&five)
        .await
        .iter()
        .map(|b| b.start_timestamp_ns)
        .collect();
    let hour_starts: Vec<i64> = tier_blocks(&hour)
        .await
        .iter()
        .map(|b| b.start_timestamp_ns)
        .collect();
    assert!(
        five_starts.iter().all(|s| *s >= first_kept_day),
        "5m builds no hour before the first day the 1h tier keeps: {five_starts:?}"
    );
    assert!(
        hour_starts.iter().all(|s| *s >= first_kept_day),
        "1h builds no day before its retention cutoff: {hour_starts:?}"
    );
    assert_eq!(
        hour_starts.len(),
        2,
        "two retained days were built: {hour_starts:?}"
    );
}

/// Raw older than the 1h tier's retention is never built and is not held: the raw hold
/// starts at the first day the 1h tier keeps, so raw retention removes that old history.
/// A raw day the 1h tier still keeps, but has not built, stays held until built.
#[tokio::test]
async fn raw_below_the_one_hour_retention_is_abandoned_not_held() {
    let dir = tempdir().unwrap();
    let now = 20_000 * DAY + 12 * HOUR;
    let old = now - 5 * DAY;
    let mut idx = BlockIndex::new(dir.path());
    let samples: Vec<(i64, f64)> = counter(3, old, 24);
    raw_block(
        dir.path(),
        &mut idx,
        "m_old.parquet",
        "ctr",
        MetricKind::Sum,
        samples.iter().map(|(t, v)| point(*t, *v, "a")).collect(),
    );
    let raw = Arc::new(RwLock::new(idx));
    let cfg = RollupConfig {
        retention_5m_days: 2,
        retention_1h_days: 2,
        ..RollupConfig::default()
    };
    let (svc, hold) = open(dir.path(), &raw, cfg);
    drain(&svc, now).await;
    let (_five, hour) = svc.tiers();
    let raw_day = old.div_euclid(DAY) * DAY;
    assert!(
        !hour
            .read()
            .await
            .blocks
            .iter()
            .any(|b| b.start_timestamp_ns == raw_day),
        "the 1h tier builds no day below its retention"
    );
    let store = BlockIndexStore::at_path(dir.path().join("index.json"));
    let everything = crate::storage::OwnershipRegistry::everything();
    RetentionPolicy::enforce_scoped_at(&raw, &store, 7, &everything, Some(&hold), now)
        .await
        .unwrap();
    assert_eq!(
        raw.read().await.blocks.len(),
        1,
        "raw inside its own retention survives"
    );
    // Past raw retention the abandoned day is deleted, and a converged pass builds nothing.
    let later = now + 3 * DAY;
    drain(&svc, later).await;
    RetentionPolicy::enforce_scoped_at(&raw, &store, 7, &everything, Some(&hold), later)
        .await
        .unwrap();
    assert!(
        raw.read().await.blocks.is_empty(),
        "expired raw below the 1h retention is removed"
    );
    assert!(
        !hour
            .read()
            .await
            .blocks
            .iter()
            .any(|b| b.start_timestamp_ns == raw_day),
        "a converged pass builds nothing from the removed raw"
    );
}

/// A long raw block starts before the hour it feeds and ends after later,
/// shorter blocks. The old end-based lookup could skip it, so the sealed hour
/// silently lost its samples and the raw hold then released them.
#[tokio::test]
async fn a_long_block_starting_before_the_hour_still_feeds_it() {
    let dir = tempdir().unwrap();
    let mut idx = BlockIndex::new(dir.path());
    raw_block(
        dir.path(),
        &mut idx,
        "m_l0_long.parquet",
        "g",
        MetricKind::Gauge,
        vec![
            point(base() + 10 * NS, 1.0, "a"),
            point(base() + HOUR + 10 * NS, 2.0, "a"),
            point(base() + 2 * HOUR + 10 * NS, 4.0, "a"),
        ],
    );
    // Several short blocks inside hour 0 that start after the long one and end
    // before the hours it still covers.
    for i in 0..6i64 {
        raw_block(
            dir.path(),
            &mut idx,
            &format!("m_l0_short{i}.parquet"),
            "g",
            MetricKind::Gauge,
            vec![point(base() + (20 + i) * NS, 8.0, "b")],
        );
    }
    let raw = Arc::new(RwLock::new(idx));
    let (svc, _hold) = open(dir.path(), &raw, RollupConfig::default());
    // Far enough for day 0 to settle, so the 1h tier is built from the 5m one.
    drain(&svc, base() + DAY + 6 * HOUR).await;

    let blocks = tier_blocks(&svc.tiers().0).await;
    let (_, got) = read_all(&blocks, "g", "a").remove(0);
    let sums: Vec<f64> = got.iter().filter(|b| b.count > 0).map(|b| b.sum).collect();
    assert_eq!(sums, vec![1.0, 2.0, 4.0], "every 5m hour holds its sample");

    let days = tier_blocks(&svc.tiers().1).await;
    let (_, got) = read_all(&days, "g", "a").remove(0);
    let total: f64 = got.iter().map(|b| b.sum).sum();
    let count: i64 = got.iter().map(|b| b.count).sum();
    assert_eq!(
        (count, total),
        (3, 7.0),
        "the daily tier sums all three hours"
    );
}

/// A source that cannot be scanned must not seal its window or release the raw
/// data that window summarises.
#[tokio::test]
async fn a_failed_source_scan_neither_seals_nor_releases_raw() {
    let dir = tempdir().unwrap();
    let mut idx = BlockIndex::new(dir.path());
    raw_block(
        dir.path(),
        &mut idx,
        "m_l0_gone.parquet",
        "g",
        MetricKind::Gauge,
        vec![point(base() + 10 * NS, 1.0, "a")],
    );
    let raw = Arc::new(RwLock::new(idx));
    let (svc, hold) = open(dir.path(), &raw, RollupConfig::default());
    std::fs::remove_file(dir.path().join("m_l0_gone.parquet")).unwrap();

    let now = base() + 6 * HOUR;
    let mut deferred = 0;
    for _ in 0..3 {
        let _guard = crate::storage::COMPACTION_BUDGET_TEST.lock().await;
        deferred += svc.pass(now).await.deferred;
    }
    assert!(deferred > 0, "the failed build is reported, not swallowed");
    let built = tier_blocks(&svc.tiers().0).await;
    // Later hours have no sources and may seal empty; the failed hour must not.
    assert!(
        built.iter().all(|b| b.start_timestamp_ns != base()),
        "the window whose source failed to scan must stay unsealed"
    );
    assert!(
        hold.floor() <= base(),
        "raw data of a window that failed to build must be kept"
    );
}
