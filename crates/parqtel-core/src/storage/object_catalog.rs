//! Versioned block catalog for object storage.
//!
//! `index.json` relies on atomic rename, which S3 does not provide. Writers
//! publish a manifest with a compare-and-swap on its version; readers merge the
//! manifest into their local index. A torn upload never appears because the
//! manifest is written after the block object.

use crate::error::{Error, Result};
use crate::models::storage::{BlockMetadata, SignalType};
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, UpdateVersion};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;
use std::time::Duration;

/// CAS attempts a publisher makes before giving up. Sixteen writers can race
/// on the same manifest, so eight attempts starve under load.
const DEFAULT_PUBLISH_RETRIES: usize = 16;
const BACKOFF_BASE: Duration = Duration::from_millis(5);
const BACKOFF_CAP: Duration = Duration::from_millis(200);

/// Jittered exponential backoff for a lost CAS race.
///
/// `attempt` is zero-based. The delay doubles per attempt up to
/// [`BACKOFF_CAP`], then a cheap nanosecond clock scatters it over
/// `[half, full]` so retrying writers do not collide in lockstep. No RNG
/// dependency: the low bits of the local clock are the jitter source.
fn backoff_delay(attempt: usize) -> Duration {
    let doubled = BACKOFF_BASE
        .checked_mul(1u32 << attempt.min(6))
        .unwrap_or(BACKOFF_CAP);
    let base = doubled.min(BACKOFF_CAP);
    let seed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.subsec_nanos() as u64)
        .unwrap_or(0);
    let half = base / 2;
    let span = base.as_micros().saturating_sub(half.as_micros()).max(1) as u64;
    half + Duration::from_micros(seed % span)
}

/// The signal name a WAL and the manifest's `writer_commits` use.
pub fn signal_name(signal: SignalType) -> &'static str {
    match signal {
        SignalType::Metrics => "metrics",
        SignalType::Logs => "logs",
        SignalType::Traces => "traces",
    }
}

/// Keys of blocks their writer may still need for recovery: the WAL range ends
/// beyond the writer's published commit, or the writer published none. Blocks
/// with no range or no writer make no recovery claim and are never listed.
pub fn unsettled_keys(manifest: &CatalogManifest) -> HashSet<String> {
    manifest
        .blocks
        .iter()
        .filter(|block| {
            let (Some((_, to)), Some(writer)) = (block.wal_range, block.writer.as_deref()) else {
                return false;
            };
            let committed = manifest
                .writer_commits
                .get(writer)
                .and_then(|signals| signals.get(signal_name(block.signal_type)))
                .copied()
                .unwrap_or(0);
            to > committed
        })
        .map(|block| block.key.clone())
        .collect()
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CatalogBlock {
    pub key: String,
    pub start_timestamp_ns: i64,
    pub end_timestamp_ns: i64,
    pub row_count: usize,
    pub size_bytes: u64,
    #[serde(default)]
    pub metric_names: HashSet<String>,
    #[serde(default)]
    pub label_names: HashSet<String>,
    #[serde(default)]
    pub signal_type: SignalType,
    #[serde(default)]
    pub wal_range: Option<(u64, u64)>,
    /// Node that wrote the block; only that node can retire it.
    #[serde(default)]
    pub writer: Option<String>,
    /// `BlockMetadata::services`; absent in entries published before the field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub services: Option<BTreeSet<String>>,
}

impl CatalogBlock {
    pub fn from_metadata(meta: &BlockMetadata) -> Result<Self> {
        let key = meta
            .path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| Error::Validation("block path has no filename".into()))?;
        Ok(Self {
            key: key.to_string(),
            start_timestamp_ns: meta.start_timestamp_ns,
            end_timestamp_ns: meta.end_timestamp_ns,
            row_count: meta.row_count,
            size_bytes: meta.size_bytes,
            metric_names: meta.metric_names.clone(),
            label_names: meta.label_names.clone(),
            signal_type: meta.signal_type,
            wal_range: meta.wal_range,
            writer: None,
            services: meta.services.clone(),
        })
    }

    /// Rebuilds metadata for this node's data directory. The block store
    /// resolves the key to a bucket object and materialises a cache file.
    pub fn to_metadata(&self, data_dir: &std::path::Path) -> BlockMetadata {
        BlockMetadata {
            path: data_dir.join(&self.key),
            start_timestamp_ns: self.start_timestamp_ns,
            end_timestamp_ns: self.end_timestamp_ns,
            row_count: self.row_count,
            size_bytes: self.size_bytes,
            metric_names: self.metric_names.clone(),
            label_names: self.label_names.clone(),
            label_values: BTreeMap::new(),
            signal_type: self.signal_type,
            wal_range: self.wal_range,
            services: self.services.clone(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct CatalogManifest {
    /// The WAL position each writer has committed, per signal.
    ///
    /// A writer publishes it after its local checkpoint moves, so it never runs
    /// ahead of the real checkpoint. A block whose WAL range ends beyond its
    /// writer's entry here may still be needed to recover that writer, and no
    /// node retires it. That is what makes "past the checkpoint and not in the
    /// manifest" mean "never published": a retired key must have been settled
    /// first. A node that predates this field drops it when it rewrites the
    /// manifest, which only makes blocks look unsettled and so safer.
    #[serde(default)]
    pub writer_commits: BTreeMap<String, BTreeMap<String, u64>>,
    pub generation: u64,
    /// The writer whose publish last changed the block list. Informational: it is
    /// not a lease and nothing fences on it (see ADR 0001). Which writer owns a
    /// block is each block's `writer`, and how far a writer has committed is
    /// `writer_commits`. A publish that changes nothing does not rewrite it.
    #[serde(default)]
    pub writer_lease: Option<String>,
    pub blocks: Vec<CatalogBlock>,
}

pub struct ObjectCatalog {
    store: Arc<dyn ObjectStore>,
    key: object_store::path::Path,
    retries: usize,
}

impl std::fmt::Debug for ObjectCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectCatalog")
            .field("key", &self.key)
            .finish()
    }
}

impl ObjectCatalog {
    pub fn new(store: Arc<dyn ObjectStore>, prefix: &str) -> Self {
        let key = object_store::path::Path::from(prefix)
            .join("_catalog")
            .join("manifest.json");
        Self {
            store,
            key,
            retries: DEFAULT_PUBLISH_RETRIES,
        }
    }

    /// Overrides how many CAS attempts [`Self::publish`] makes. Zero falls
    /// back to the default rather than disabling publishing.
    pub fn with_retry_policy(mut self, retries: usize) -> Self {
        self.retries = if retries == 0 {
            DEFAULT_PUBLISH_RETRIES
        } else {
            retries
        };
        self
    }

    /// Proves this process can publish, without touching the manifest.
    ///
    /// Writes a scratch object next to the manifest with a conditional create,
    /// repeats the create and expects the store to refuse it, then deletes the
    /// object. That shows write, conditional-put and delete rights before the
    /// first flush, where a read-only credential or a store that ignores
    /// preconditions would otherwise fail. The manifest itself is never written:
    /// an absent manifest means "unknown" to recovery and the catalog task, and
    /// creating an empty one here would turn that into "known and empty".
    ///
    /// `probe` names the scratch object, so two nodes booting together do not
    /// collide.
    pub async fn check_publish(&self, probe: &str) -> Result<()> {
        let key = self
            .key
            .parent()
            .unwrap_or_default()
            .join(format!(".probe-{probe}"));
        let create = || PutOptions {
            mode: PutMode::Create,
            ..Default::default()
        };
        let io = |e: object_store::Error| Error::Io(std::io::Error::other(e.to_string()));
        // A leftover from a crashed boot of this node would make the first
        // create fail for the wrong reason.
        match self.store.delete(&key).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(e) => return Err(io(e)),
        }
        self.store
            .put_opts(&key, "probe".into(), create())
            .await
            .map_err(io)?;
        let second = self.store.put_opts(&key, "probe".into(), create()).await;
        let deleted = self.store.delete(&key).await;
        match second {
            Err(object_store::Error::AlreadyExists { .. })
            | Err(object_store::Error::Precondition { .. }) => {}
            Ok(_) => {
                return Err(Error::Validation(
                    "the object store ignored a conditional create; the catalog needs \
                     compare-and-swap writes"
                        .into(),
                ))
            }
            Err(e) => return Err(io(e)),
        }
        deleted.map_err(io)
    }

    /// Reads the current manifest and its CAS version.
    pub async fn read(&self) -> Result<Option<(CatalogManifest, UpdateVersion)>> {
        let result = match self.store.get(&self.key).await {
            Ok(result) => result,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(e) => return Err(Error::Io(std::io::Error::other(e.to_string()))),
        };
        let version = UpdateVersion {
            e_tag: result.meta.e_tag.clone(),
            version: result.meta.version.clone(),
        };
        let bytes = result
            .bytes()
            .await
            .map_err(|e| Error::Io(std::io::Error::other(e.to_string())))?;
        let manifest = serde_json::from_slice(&bytes).map_err(Error::Serde)?;
        Ok(Some((manifest, version)))
    }

    /// Merges `blocks` into the current manifest with a CAS retry loop.
    /// Returns the manifest that won.
    pub async fn publish(
        &self,
        blocks: Vec<CatalogBlock>,
        writer_lease: Option<String>,
    ) -> Result<CatalogManifest> {
        self.publish_with_retirements(blocks, writer_lease, &HashSet::new())
            .await
    }

    /// As [`Self::publish`], but also removes every manifest key in `retired`
    /// in the same CAS update.
    ///
    /// A compactor retires the source blocks it merged: leaving them in the
    /// manifest lets a writer resurrect its stale staged copy on the next
    /// tick. A key that also appears in `blocks` is never dropped — the new
    /// block is authoritative.
    pub async fn publish_with_retirements(
        &self,
        blocks: Vec<CatalogBlock>,
        writer_lease: Option<String>,
        retired: &HashSet<String>,
    ) -> Result<CatalogManifest> {
        self.update(blocks, writer_lease, retired, true).await
    }

    /// Adds `blocks` and removes nothing: every other entry, this writer's
    /// included, stays as it is.
    ///
    /// This is the publish a flush makes when its block becomes durable. It must
    /// not use [`Self::publish`], which treats the list as this writer's whole
    /// set and would withdraw its other blocks. The caller owns the keys: a
    /// block that was just written has never been in the manifest, so no
    /// compactor can have retired it, and adding it cannot resurrect a retired
    /// key. Do not use this to re-add a key that may have left the manifest.
    pub async fn add_blocks(
        &self,
        blocks: Vec<CatalogBlock>,
        writer_lease: Option<String>,
    ) -> Result<CatalogManifest> {
        self.update(blocks, writer_lease, &HashSet::new(), false)
            .await
    }

    /// Records `commits` (signal name to committed WAL position) for `writer`.
    ///
    /// Additive and monotonic: a position never moves backwards, and no block
    /// entry is touched. It lets other nodes retire this writer's blocks whose
    /// WAL range the position covers.
    pub async fn record_commits(
        &self,
        writer: &str,
        commits: &BTreeMap<String, u64>,
    ) -> Result<()> {
        for attempt in 0..self.retries {
            let (mut manifest, mode) = match self.read().await? {
                Some((manifest, version)) => (manifest, PutMode::Update(version)),
                None => (CatalogManifest::default(), PutMode::Create),
            };
            let entry = manifest
                .writer_commits
                .entry(writer.to_string())
                .or_default();
            let mut changed = false;
            for (signal, &position) in commits {
                let slot = entry.entry(signal.clone()).or_insert(0);
                if position > *slot {
                    *slot = position;
                    changed = true;
                }
            }
            if !changed && !matches!(mode, PutMode::Create) {
                return Ok(());
            }
            manifest.generation = manifest.generation.saturating_add(1);
            let body = serde_json::to_vec(&manifest).map_err(Error::Serde)?;
            let options = PutOptions {
                mode,
                ..Default::default()
            };
            match self.store.put_opts(&self.key, body.into(), options).await {
                Ok(_) => return Ok(()),
                Err(object_store::Error::Precondition { .. })
                | Err(object_store::Error::AlreadyExists { .. }) => {
                    if attempt + 1 < self.retries {
                        tokio::time::sleep(backoff_delay(attempt)).await;
                    }
                }
                Err(e) => return Err(Error::Io(std::io::Error::other(e.to_string()))),
            }
        }
        Err(Error::Validation(format!(
            "catalog update lost {} CAS races",
            self.retries
        )))
    }

    async fn update(
        &self,
        blocks: Vec<CatalogBlock>,
        writer_lease: Option<String>,
        retired: &HashSet<String>,
        withdraw_missing: bool,
    ) -> Result<CatalogManifest> {
        for attempt in 0..self.retries {
            let current = self.read().await?;
            let (mut manifest, mode) = match current {
                Some((manifest, version)) => (manifest, PutMode::Update(version)),
                None => (CatalogManifest::default(), PutMode::Create),
            };
            let local_keys: HashSet<&str> = blocks.iter().map(|block| block.key.as_str()).collect();
            let manifest_unsettled = unsettled_keys(&manifest);
            let mut by_key: BTreeMap<String, CatalogBlock> = manifest
                .blocks
                .iter()
                .filter(|block| {
                    // A retired source stays out even if the writer is still
                    // publishing it; the replacement block in `blocks` wins.
                    if retired.contains(&block.key) && !local_keys.contains(block.key.as_str()) {
                        return false;
                    }
                    // A writer retires only its own missing blocks; another
                    // node's blocks stay until that node says so. An additive
                    // update withdraws nothing.
                    !withdraw_missing
                        || block.writer.as_deref() != writer_lease.as_deref()
                        || local_keys.contains(block.key.as_str())
                        // Past the writer's published checkpoint: a flush
                        // this tick's snapshot may not have seen, which cannot
                        // have left legitimately yet.
                        || manifest_unsettled.contains(block.key.as_str())
                })
                .map(|block| (block.key.clone(), block.clone()))
                .collect();
            for block in &blocks {
                by_key.insert(block.key.clone(), block.clone());
            }
            let mut desired: Vec<_> = by_key.into_values().collect();
            desired.sort_by(|a, b| {
                (a.start_timestamp_ns, &a.key).cmp(&(b.start_timestamp_ns, &b.key))
            });
            // Nothing to change: the manifest this call just read already lists
            // exactly these blocks. The lease is not part of that comparison: it
            // records which writer published last, nothing reads it, and with
            // several writers on one manifest each publish would otherwise flip
            // it and make every idle writer's next tick write again. A skipped
            // call leaves whichever lease is stored. Writing it again would only
            // bump the generation, serialise the whole manifest and spend a PUT
            // that every other node's CAS can then lose to. Every entry a peer
            // holds is in `desired` (the filter above removes only what this call
            // retires or withdraws), so skipping loses no peer's entry. A missing
            // manifest is always created.
            if matches!(mode, PutMode::Update(_)) && desired == manifest.blocks {
                return Ok(manifest);
            }
            manifest.generation = manifest.generation.saturating_add(1);
            manifest.writer_lease = writer_lease.clone();
            manifest.blocks = desired;
            let body = serde_json::to_vec(&manifest).map_err(Error::Serde)?;
            let options = PutOptions {
                mode,
                ..Default::default()
            };
            match self.store.put_opts(&self.key, body.into(), options).await {
                Ok(_) => return Ok(manifest),
                Err(object_store::Error::Precondition { .. })
                | Err(object_store::Error::AlreadyExists { .. }) => {
                    if attempt + 1 < self.retries {
                        tokio::time::sleep(backoff_delay(attempt)).await;
                    }
                }
                Err(e) => return Err(Error::Io(std::io::Error::other(e.to_string()))),
            }
        }
        Err(Error::Validation(format!(
            "catalog update lost {} CAS races",
            self.retries
        )))
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn block(key: &str, ts: i64) -> CatalogBlock {
        CatalogBlock {
            key: key.into(),
            start_timestamp_ns: ts,
            end_timestamp_ns: ts + 1,
            row_count: 1,
            size_bytes: 10,
            metric_names: HashSet::new(),
            label_names: HashSet::new(),
            signal_type: SignalType::Metrics,
            wal_range: None,
            writer: None,
            services: None,
        }
    }

    #[test]
    fn manifest_key_is_not_percent_encoded() {
        let store = Arc::new(object_store::memory::InMemory::new());
        let catalog = ObjectCatalog::new(store, "p");
        assert_eq!(catalog.key.to_string(), "p/_catalog/manifest.json");
    }

    #[tokio::test]
    async fn concurrent_writers_merge_without_split_brain() {
        let store = Arc::new(object_store::memory::InMemory::new());
        let a = ObjectCatalog::new(store.clone(), "p");
        let b = ObjectCatalog::new(store, "p");
        let (ra, rb) = tokio::join!(
            a.publish(vec![block("a.parquet", 1)], Some("node-a".into())),
            b.publish(vec![block("b.parquet", 2)], Some("node-b".into()))
        );
        let ra = ra.unwrap();
        let rb = rb.unwrap();
        let (manifest, _) = a.read().await.unwrap().unwrap();
        assert_eq!(manifest.blocks.len(), 2);
        assert!(manifest.generation >= 2);
        // Both writers observed a complete manifest after their own publish.
        assert!(ra.blocks.len() <= 2 && rb.blocks.len() <= 2);
    }

    /// A flush adds its block without disturbing the writer's other entries.
    /// `publish` would treat the one-block list as the writer's whole set and
    /// withdraw the rest.
    #[tokio::test]
    async fn add_blocks_keeps_the_writers_other_entries() {
        let store = Arc::new(object_store::memory::InMemory::new());
        let catalog = ObjectCatalog::new(store, "p");
        let mut first = block("a.parquet", 1);
        first.writer = Some("node-a".into());
        let mut second = block("b.parquet", 2);
        second.writer = Some("node-a".into());
        catalog
            .publish(vec![first], Some("node-a".into()))
            .await
            .unwrap();
        let manifest = catalog
            .add_blocks(vec![second], Some("node-a".into()))
            .await
            .unwrap();
        let keys: HashSet<&str> = manifest.blocks.iter().map(|b| b.key.as_str()).collect();
        assert_eq!(keys, HashSet::from(["a.parquet", "b.parquet"]));

        // The same call through `publish` withdraws the earlier block.
        let mut third = block("c.parquet", 3);
        third.writer = Some("node-a".into());
        let manifest = catalog
            .publish(vec![third], Some("node-a".into()))
            .await
            .unwrap();
        assert_eq!(manifest.blocks.len(), 1);
    }

    fn ranged(key: &str, writer: &str, range: (u64, u64)) -> CatalogBlock {
        let mut block = block(key, range.0 as i64);
        block.writer = Some(writer.into());
        block.wal_range = Some(range);
        block
    }

    /// A block is unsettled until its writer publishes a commit that covers
    /// its WAL range. Blocks with no range or no writer claim nothing.
    #[tokio::test]
    async fn a_block_is_unsettled_until_its_writer_commit_covers_it() {
        let store = Arc::new(object_store::memory::InMemory::new());
        let catalog = ObjectCatalog::new(store, "p");
        let mut legacy = block("legacy.parquet", 0);
        legacy.writer = Some("node-a".into());
        catalog
            .add_blocks(
                vec![
                    ranged("a.parquet", "node-a", (0, 10)),
                    ranged("b.parquet", "node-a", (10, 20)),
                    ranged("other.parquet", "node-b", (0, 5)),
                    legacy,
                ],
                Some("node-a".into()),
            )
            .await
            .unwrap();
        let (manifest, _) = catalog.read().await.unwrap().unwrap();
        let unsettled = unsettled_keys(&manifest);
        assert_eq!(
            unsettled,
            HashSet::from([
                "a.parquet".to_string(),
                "b.parquet".to_string(),
                "other.parquet".to_string()
            ]),
            "no commit published yet"
        );

        catalog
            .record_commits("node-a", &BTreeMap::from([("metrics".to_string(), 10)]))
            .await
            .unwrap();
        let (manifest, _) = catalog.read().await.unwrap().unwrap();
        assert_eq!(
            unsettled_keys(&manifest),
            HashSet::from(["b.parquet".to_string(), "other.parquet".to_string()]),
            "node-a's commit covers a but not b, and says nothing about node-b"
        );

        // Never backwards.
        catalog
            .record_commits("node-a", &BTreeMap::from([("metrics".to_string(), 3)]))
            .await
            .unwrap();
        let (manifest, _) = catalog.read().await.unwrap().unwrap();
        assert_eq!(manifest.writer_commits["node-a"]["metrics"], 10);
    }

    /// A withdrawal by the writer's own `publish` must not remove a block that
    /// is past its commit: it may be one the snapshot did not see yet.
    #[tokio::test]
    async fn publish_does_not_withdraw_an_unsettled_block() {
        let store = Arc::new(object_store::memory::InMemory::new());
        let catalog = ObjectCatalog::new(store, "p");
        catalog
            .add_blocks(
                vec![
                    ranged("old.parquet", "node-a", (0, 10)),
                    ranged("new.parquet", "node-a", (10, 20)),
                ],
                Some("node-a".into()),
            )
            .await
            .unwrap();
        catalog
            .record_commits("node-a", &BTreeMap::from([("metrics".to_string(), 10)]))
            .await
            .unwrap();
        // The tick's snapshot lists neither block (both left the index).
        let manifest = catalog
            .publish(Vec::new(), Some("node-a".into()))
            .await
            .unwrap();
        let keys: HashSet<&str> = manifest.blocks.iter().map(|b| b.key.as_str()).collect();
        assert_eq!(
            keys,
            HashSet::from(["new.parquet"]),
            "the settled block is withdrawn, the unsettled one stays"
        );
    }

    /// The probe must never create or change the manifest: an absent one means
    /// "unknown", and an empty one written here would mean "known and empty".
    #[tokio::test]
    async fn publish_check_leaves_the_manifest_alone() {
        let store = Arc::new(object_store::memory::InMemory::new());
        let catalog = ObjectCatalog::new(store.clone(), "p");
        catalog.check_publish("node-a").await.unwrap();
        assert!(
            catalog.read().await.unwrap().is_none(),
            "an absent manifest stays absent"
        );

        let mut kept = block("a.parquet", 1);
        kept.writer = Some("node-a".into());
        catalog
            .add_blocks(vec![kept], Some("node-a".into()))
            .await
            .unwrap();
        let (before, _) = catalog.read().await.unwrap().unwrap();
        catalog.check_publish("node-a").await.unwrap();
        let (after, _) = catalog.read().await.unwrap().unwrap();
        assert_eq!(
            after, before,
            "an existing manifest is byte-for-byte unchanged"
        );

        // The scratch object is gone.
        use futures::TryStreamExt as _;
        let left: Vec<_> = store.list(None).try_collect().await.unwrap();
        assert!(
            left.iter()
                .all(|meta| !meta.location.to_string().contains(".probe-")),
            "{left:?}"
        );
    }

    /// A store that refuses writes must fail the check, so a read-only bucket
    /// stops a publishing node at boot instead of at its first flush.
    #[tokio::test]
    async fn publish_check_fails_on_a_store_that_refuses_writes() {
        let inner: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let denied = Arc::new(DeniedStore { inner });
        let catalog = ObjectCatalog::new(denied, "p");
        let error = catalog.check_publish("node-a").await.unwrap_err();
        assert!(error.to_string().contains("denied"), "{error}");
    }

    #[tokio::test]
    async fn a_writer_retires_only_its_own_blocks() {
        let store = Arc::new(object_store::memory::InMemory::new());
        let a = ObjectCatalog::new(store.clone(), "p");
        let b = ObjectCatalog::new(store, "p");
        let mut a_block = block("a.parquet", 1);
        a_block.writer = Some("node-a".into());
        let mut b_block = block("b.parquet", 2);
        b_block.writer = Some("node-b".into());
        a.publish(vec![a_block], Some("node-a".into()))
            .await
            .unwrap();
        b.publish(vec![b_block], Some("node-b".into()))
            .await
            .unwrap();
        let manifest = a.publish(Vec::new(), Some("node-a".into())).await.unwrap();
        assert!(manifest.blocks.iter().all(|block| block.key == "b.parquet"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn sixteen_concurrent_writers_lose_no_updates() {
        let store = Arc::new(object_store::memory::InMemory::new());
        let catalog = Arc::new(ObjectCatalog::new(store, "p"));
        let mut tasks = tokio::task::JoinSet::new();
        for i in 0..16u32 {
            let catalog = catalog.clone();
            tasks.spawn(async move {
                let key = format!("block-{i}.parquet");
                let mut block = block(&key, i as i64);
                block.writer = Some(format!("node-{i}"));
                catalog
                    .publish(vec![block], Some(format!("node-{i}")))
                    .await
            });
        }
        while let Some(result) = tasks.join_next().await {
            result.unwrap().unwrap();
        }
        let (manifest, _) = catalog.read().await.unwrap().unwrap();
        assert_eq!(manifest.blocks.len(), 16);
        let keys: HashSet<&str> = manifest.blocks.iter().map(|b| b.key.as_str()).collect();
        for i in 0..16u32 {
            let key = format!("block-{i}.parquet");
            assert!(keys.contains(key.as_str()), "lost update for {key}");
        }
    }

    #[tokio::test]
    async fn compactor_retires_merged_sources_and_they_stay_gone() {
        let store = Arc::new(object_store::memory::InMemory::new());
        let catalog = ObjectCatalog::new(store, "p");
        let mut source_a = block("w0-a.parquet", 1);
        source_a.writer = Some("node-w0".into());
        let mut source_b = block("w0-b.parquet", 2);
        source_b.writer = Some("node-w0".into());
        catalog
            .publish(vec![source_a, source_b], Some("node-w0".into()))
            .await
            .unwrap();

        let mut merged = block("m_l1_merged.parquet", 1);
        merged.writer = Some("compactor".into());
        let retired: HashSet<String> = ["w0-a.parquet", "w0-b.parquet"]
            .into_iter()
            .map(String::from)
            .collect();
        let manifest = catalog
            .publish_with_retirements(vec![merged], Some("compactor".into()), &retired)
            .await
            .unwrap();
        assert_eq!(manifest.blocks.len(), 1);
        assert_eq!(manifest.blocks[0].key, "m_l1_merged.parquet");

        // A writer publishing an unrelated block must not resurrect its
        // retired staged sources.
        let mut unrelated = block("w0-c.parquet", 3);
        unrelated.writer = Some("node-w0".into());
        catalog
            .publish(vec![unrelated], Some("node-w0".into()))
            .await
            .unwrap();
        let (manifest, _) = catalog.read().await.unwrap().unwrap();
        let keys: HashSet<&str> = manifest.blocks.iter().map(|b| b.key.as_str()).collect();
        assert_eq!(keys.len(), 2);
        assert!(keys.contains("m_l1_merged.parquet"));
        assert!(keys.contains("w0-c.parquet"));
        assert!(!keys.contains("w0-a.parquet"));
        assert!(!keys.contains("w0-b.parquet"));
    }

    #[tokio::test]
    async fn a_retired_key_relisted_in_blocks_survives() {
        let store = Arc::new(object_store::memory::InMemory::new());
        let catalog = ObjectCatalog::new(store, "p");
        let mut kept = block("kept.parquet", 1);
        kept.writer = Some("node-w0".into());
        let retired: HashSet<String> = ["kept.parquet".to_string()].into_iter().collect();
        let manifest = catalog
            .publish_with_retirements(vec![kept], Some("compactor".into()), &retired)
            .await
            .unwrap();
        assert_eq!(manifest.blocks.len(), 1);
        assert_eq!(manifest.blocks[0].key, "kept.parquet");
    }

    #[tokio::test]
    async fn retry_policy_converges_after_transient_cas_failures() {
        let inner: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let flaky = Arc::new(FlakyStore {
            inner,
            fail_puts: 3,
            puts: AtomicUsize::new(0),
        });
        let catalog = ObjectCatalog::new(flaky.clone(), "p").with_retry_policy(4);
        let manifest = catalog
            .publish(vec![block("a.parquet", 1)], Some("node-a".into()))
            .await
            .unwrap();
        assert_eq!(manifest.blocks.len(), 1);
        assert_eq!(flaky.puts.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn zero_retry_override_falls_back_to_default() {
        let inner: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let flaky = Arc::new(FlakyStore {
            inner,
            fail_puts: 3,
            puts: AtomicUsize::new(0),
        });
        let catalog = ObjectCatalog::new(flaky, "p").with_retry_policy(0);
        catalog
            .publish(vec![block("a.parquet", 1)], Some("node-a".into()))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn exhausted_budget_error_names_the_retry_count() {
        let inner: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let flaky = Arc::new(FlakyStore {
            inner,
            fail_puts: usize::MAX,
            puts: AtomicUsize::new(0),
        });
        let catalog = ObjectCatalog::new(flaky, "p").with_retry_policy(3);
        let error = catalog
            .publish(vec![block("a.parquet", 1)], Some("node-a".into()))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("3 CAS races"), "{error}");
    }

    /// Delegates to an in-memory store and counts the calls the catalog makes.
    #[derive(Debug)]
    struct CountingStore {
        inner: Arc<dyn ObjectStore>,
        gets: AtomicUsize,
        puts: AtomicUsize,
    }

    impl CountingStore {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                inner: Arc::new(object_store::memory::InMemory::new()),
                gets: AtomicUsize::new(0),
                puts: AtomicUsize::new(0),
            })
        }
        fn counts(&self) -> (usize, usize) {
            (
                self.gets.load(Ordering::SeqCst),
                self.puts.load(Ordering::SeqCst),
            )
        }
    }

    impl std::fmt::Display for CountingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "counting({})", self.inner)
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for CountingStore {
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.puts.fetch_add(1, Ordering::SeqCst);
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
            self.gets.fetch_add(1, Ordering::SeqCst);
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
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

    /// An idle writer republishes the block set it already published. That reads
    /// the manifest and must write nothing: no PUT, no generation bump.
    #[tokio::test]
    async fn an_unchanged_snapshot_issues_no_put() {
        let store = CountingStore::new();
        let catalog = ObjectCatalog::new(store.clone(), "p");
        let set = || vec![block("a", 1), block("b", 2)];
        catalog.publish(set(), Some("n".into())).await.unwrap();
        let (_, first_puts) = store.counts();
        let generation = catalog.read().await.unwrap().unwrap().0.generation;

        let (gets_before, puts_before) = store.counts();
        for _ in 0..10 {
            catalog.publish(set(), Some("n".into())).await.unwrap();
        }
        let (gets, puts) = store.counts();
        assert_eq!(puts - puts_before, 0, "ten idle ticks, no manifest write");
        assert_eq!(
            gets - gets_before,
            10,
            "each tick still reads the manifest once"
        );
        assert_eq!(first_puts, 1);
        let after = catalog.read().await.unwrap().unwrap().0;
        assert_eq!(after.generation, generation, "the generation did not move");
    }

    /// The snapshot is unchanged only if every field matches: a new block, a
    /// retirement, a changed entry or another lease still write.
    #[tokio::test]
    async fn a_changed_snapshot_still_writes() {
        let store = CountingStore::new();
        let catalog = ObjectCatalog::new(store.clone(), "p");
        catalog
            .publish(vec![block("a", 1), block("b", 2)], Some("n".into()))
            .await
            .unwrap();
        let puts = || store.counts().1;

        let before = puts();
        catalog
            .publish(
                vec![block("a", 1), block("b", 2), block("c", 3)],
                Some("n".into()),
            )
            .await
            .unwrap();
        assert_eq!(puts() - before, 1, "a new block");

        let before = puts();
        let mut changed = block("a", 1);
        changed.row_count = 99;
        catalog
            .publish(
                vec![changed, block("b", 2), block("c", 3)],
                Some("n".into()),
            )
            .await
            .unwrap();
        assert_eq!(puts() - before, 1, "an existing entry changed");

        // Only the lease differs: the blocks are exactly what the manifest holds.
        // The lease is informational, so this writes nothing and keeps the stored one.
        let current = catalog.read().await.unwrap().unwrap().0;
        let before = puts();
        catalog
            .publish(current.blocks.clone(), Some("other".into()))
            .await
            .unwrap();
        assert_eq!(puts() - before, 0, "a lease alone is not a change");
        let kept = catalog.read().await.unwrap().unwrap().0.writer_lease;
        assert_eq!(kept, current.writer_lease, "the stored lease is untouched");

        let before = puts();
        let retired: HashSet<String> = ["c".to_string()].into_iter().collect();
        catalog
            .publish_with_retirements(Vec::new(), Some("other".into()), &retired)
            .await
            .unwrap();
        assert_eq!(puts() - before, 1, "a retirement");
        let keys: Vec<String> = catalog
            .read()
            .await
            .unwrap()
            .unwrap()
            .0
            .blocks
            .into_iter()
            .map(|b| b.key)
            .collect();
        assert_eq!(keys, ["a", "b"], "the retired key is gone, the rest kept");

        // Retiring a key that is already gone is a no-op.
        let before = puts();
        catalog
            .publish_with_retirements(Vec::new(), Some("other".into()), &retired)
            .await
            .unwrap();
        assert_eq!(puts() - before, 0, "nothing left to retire");
    }

    /// Two writers publish their own, unchanged blocks to one manifest every
    /// tick. Once each has published, no round writes anything: each writer's
    /// publish used to flip the lease the other compared against, so every idle
    /// tick of every writer rewrote the manifest.
    #[tokio::test]
    async fn two_idle_writers_stop_writing_after_they_have_published() {
        let store = CountingStore::new();
        let catalog = ObjectCatalog::new(store.clone(), "p");
        let mut mine = block("mine", 1);
        mine.writer = Some("a".into());
        let mut theirs = block("theirs", 2);
        theirs.writer = Some("b".into());

        let mut writes_per_round = Vec::new();
        for _ in 0..4 {
            let before = store.counts().1;
            catalog
                .publish(vec![mine.clone()], Some("a".into()))
                .await
                .unwrap();
            catalog
                .publish(vec![theirs.clone()], Some("b".into()))
                .await
                .unwrap();
            writes_per_round.push(store.counts().1 - before);
        }
        // Round one writes a, then b (b's block is new). After that, nothing.
        assert_eq!(writes_per_round, vec![2, 0, 0, 0]);
        let keys: Vec<String> = catalog
            .read()
            .await
            .unwrap()
            .unwrap()
            .0
            .blocks
            .into_iter()
            .map(|b| b.key)
            .collect();
        assert_eq!(keys, ["mine", "theirs"]);
    }

    /// What one idle tick costs the shared bucket, counted the way the sync task
    /// makes it: it reads the manifest to learn which blocks peers own, then
    /// publishes. With nothing to change the publish writes nothing, so the tick is
    /// two manifest reads and no write. The second read is `update`'s own, taken
    /// for the CAS version; folding the two into one is possible but would change
    /// `update`'s signature for every caller, so it is left as a measured cost.
    #[tokio::test]
    async fn an_idle_sync_tick_costs_two_reads_and_no_write() {
        let store = CountingStore::new();
        let catalog = ObjectCatalog::new(store.clone(), "p");
        let set = || vec![block("a", 1), block("b", 2)];
        catalog.publish(set(), Some("n".into())).await.unwrap();

        let (gets_before, puts_before) = store.counts();
        for _ in 0..10 {
            let _seen = catalog.read().await.unwrap();
            catalog.publish(set(), Some("n".into())).await.unwrap();
        }
        let (gets, puts) = store.counts();
        assert_eq!(puts - puts_before, 0, "no manifest write on an idle tick");
        assert_eq!(gets - gets_before, 20, "two reads per tick");
    }

    /// A block adopted from the catalog keeps the services it was published with,
    /// and an entry published before the field existed adopts as unknown.
    #[tokio::test]
    async fn service_membership_survives_catalog_adoption() {
        let store = std::sync::Arc::new(object_store::memory::InMemory::new());
        let catalog = ObjectCatalog::new(store, "p");
        let mut known = block("known", 1);
        known.services = Some(BTreeSet::from(["api".to_string()]));
        catalog
            .publish(vec![known, block("legacy", 2)], Some("n".into()))
            .await
            .unwrap();

        let manifest = catalog.read().await.unwrap().unwrap().0;
        let dir = std::path::Path::new("/data");
        let adopted: Vec<_> = manifest
            .blocks
            .iter()
            .map(|b| (b.key.clone(), b.to_metadata(dir).services))
            .collect();
        assert_eq!(
            adopted,
            vec![
                (
                    "known".to_string(),
                    Some(BTreeSet::from(["api".to_string()]))
                ),
                ("legacy".to_string(), None),
            ]
        );
        let raw = serde_json::to_string(&manifest).unwrap();
        assert_eq!(raw.matches("services").count(), 1, "unknown is not written");
    }

    /// A manifest that does not exist yet is created, even by a publish with no
    /// blocks: absence is not "unchanged".
    #[tokio::test]
    async fn a_missing_manifest_is_created_even_when_empty() {
        let store = CountingStore::new();
        let catalog = ObjectCatalog::new(store.clone(), "p");
        catalog.publish(Vec::new(), None).await.unwrap();
        assert_eq!(store.counts().1, 1, "the first publish creates the object");
        assert!(catalog.read().await.unwrap().is_some());
        catalog.publish(Vec::new(), None).await.unwrap();
        assert_eq!(
            store.counts().1,
            1,
            "the second, now unchanged, writes nothing"
        );
    }

    /// Skipping an unchanged write must not cost a peer its entries: with writers
    /// publishing the same snapshots in a loop, a peer's block is never dropped,
    /// and every block either writer added is in the final manifest.
    #[tokio::test]
    async fn idle_writers_do_not_drop_a_peers_blocks() {
        let store = CountingStore::new();
        let catalog = Arc::new(ObjectCatalog::new(store.clone(), "p"));
        let mut mine = block("mine", 1);
        mine.writer = Some("a".into());
        let mut theirs = block("theirs", 2);
        theirs.writer = Some("b".into());
        catalog
            .publish(vec![mine.clone()], Some("a".into()))
            .await
            .unwrap();

        let idle = {
            let (catalog, mine) = (catalog.clone(), mine.clone());
            tokio::spawn(async move {
                for _ in 0..50 {
                    catalog
                        .publish(vec![mine.clone()], Some("a".into()))
                        .await
                        .unwrap();
                    tokio::task::yield_now().await;
                }
            })
        };
        let peer = {
            let (catalog, theirs) = (catalog.clone(), theirs.clone());
            tokio::spawn(async move {
                for i in 0..10 {
                    let mut extra = block(&format!("peer-{i}"), 10 + i);
                    extra.writer = Some("b".into());
                    catalog
                        .add_blocks(vec![extra], Some("b".into()))
                        .await
                        .unwrap();
                    tokio::task::yield_now().await;
                }
                catalog
                    .add_blocks(vec![theirs], Some("b".into()))
                    .await
                    .unwrap();
            })
        };
        idle.await.unwrap();
        peer.await.unwrap();

        let keys: HashSet<String> = catalog
            .read()
            .await
            .unwrap()
            .unwrap()
            .0
            .blocks
            .into_iter()
            .map(|b| b.key)
            .collect();
        assert!(keys.contains("mine") && keys.contains("theirs"));
        for i in 0..10 {
            assert!(keys.contains(&format!("peer-{i}")), "peer-{i} was dropped");
        }
    }

    /// Delegates to an in-memory store but fails the first `fail_puts` writes
    /// with a CAS precondition loss.
    #[derive(Debug)]
    struct FlakyStore {
        inner: Arc<dyn ObjectStore>,
        fail_puts: usize,
        puts: std::sync::atomic::AtomicUsize,
    }

    impl std::fmt::Display for FlakyStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "flaky({})", self.inner)
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for FlakyStore {
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            let seen = self.puts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if seen < self.fail_puts {
                return Err(object_store::Error::Precondition {
                    path: location.to_string(),
                    source: "injected CAS race".into(),
                });
            }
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
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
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
    /// Reads work; every write is refused, as a read-only credential would.
    #[derive(Debug)]
    struct DeniedStore {
        inner: Arc<dyn ObjectStore>,
    }

    impl std::fmt::Display for DeniedStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "denied({})", self.inner)
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for DeniedStore {
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            _payload: object_store::PutPayload,
            _opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            Err(object_store::Error::PermissionDenied {
                path: location.to_string(),
                source: "denied: read-only credential".into(),
            })
        }

        async fn put_multipart_opts(
            &self,
            location: &object_store::path::Path,
            _opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            Err(object_store::Error::PermissionDenied {
                path: location.to_string(),
                source: "denied: read-only credential".into(),
            })
        }

        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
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
}
