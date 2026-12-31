//! Append-only catalog deltas.
//!
//! Every publish used to read, rewrite and CAS the one manifest, so its cost
//! tracked catalog size and writers contended on a single object. A delta is a
//! small immutable object under `_catalog/deltas/`, written with
//! `PutMode::Create` under a unique name, so writers never contend. A reader
//! sees the snapshot (`manifest.json`) plus every delta listed beside it. A
//! fold applies the listed deltas to the snapshot with one CAS and then deletes
//! exactly those deltas.
//!
//! Every delta is idempotent, so no ordering or cursor is needed:
//!
//! - `add` is a set union keyed by block key;
//! - `retire` is permanent (block keys are never reused) and beats an `add`;
//! - `commits` take the maximum per writer and signal.
//!
//! Applying a delta twice, or in any order, gives the same view.
//!
//! Readers LIST deltas before they read the snapshot. A fold deletes deltas only
//! after its CAS lands, so a listing that no longer shows a delta implies the
//! snapshot has already changed, and the conditional read that follows returns
//! it. A delta that vanishes between the listing and its body fetch is the same
//! race, and the read starts over.
//!
//! Retires folded into the snapshot stay as `tombstones` for one fold, so a
//! stale writer's `add` that lands after the fold's listing is still filtered.

use super::{CatalogBlock, CatalogManifest, CatalogRead, ObjectCatalog};
use crate::error::{Error, Result};
use futures::TryStreamExt;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, UpdateVersion};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// A non-compactor publisher that finds more deltas than this folds them, so a
/// deployment with no compactor still bounds what a cold reader lists.
pub const FOLD_THRESHOLD: usize = 64;

/// A fold rewrites the snapshot, which changes its ETag, so every reader's next
/// conditional read downloads all of it. Folding on every tick would bring back
/// the per-tick cost deltas remove. The compactor folds once this many deltas
/// are waiting, or once the oldest has waited [`FOLD_MAX_AGE`].
pub const COMPACTOR_FOLD_THRESHOLD: usize = 16;

/// The longest a delta waits for a fold when only a few are waiting. It also
/// bounds how long a retired key's tombstone protection starts to lag.
pub const FOLD_MAX_AGE: std::time::Duration = std::time::Duration::from_secs(60);

/// How long a fold lock holds before another folder may take it over, so a
/// folder that crashed mid-fold does not block folding for good.
pub const FOLD_LOCK_TTL: std::time::Duration = std::time::Duration::from_secs(30);

/// One writer's change to the catalog.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct CatalogDelta {
    /// The writer a `commits` entry belongs to.
    #[serde(default)]
    pub writer: Option<String>,
    #[serde(default)]
    pub add: Vec<CatalogBlock>,
    #[serde(default)]
    pub retire: Vec<String>,
    /// Signal name to committed WAL position, for `writer`.
    #[serde(default)]
    pub commits: BTreeMap<String, u64>,
    /// The lease this delta is committed under; it counts only once that
    /// lease's head lists it. `None` for a publisher without a lease.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher: Option<String>,
}

/// The snapshot plus the deltas applied on top of it, and the state a refresh
/// needs to avoid re-downloading either.
#[derive(Debug, Clone)]
pub struct CatalogView {
    /// What a reader should treat as the catalog.
    pub manifest: Arc<CatalogManifest>,
    snapshot: Arc<CatalogManifest>,
    version: Option<UpdateVersion>,
    /// Bodies by object name. Names are unique and bodies immutable, so a
    /// cached body is never stale.
    deltas: BTreeMap<String, Arc<CatalogDelta>>,
}

impl CatalogView {
    /// Keys retired lately: by recent folds and by the deltas not yet folded.
    #[must_use]
    pub fn retired(&self) -> Vec<String> {
        let folded = self.snapshot.recent_retired.iter().flat_map(|r| &r.keys);
        let pending = self.deltas.values().flat_map(|d| merged_away(d));
        folded.chain(pending).cloned().collect()
    }
}

/// How long a snapshot remembers merged-away keys: far longer than the three
/// catalog intervals a writer holds their rows.
// shortcut: wrong past a catalog interval of 200 s.
const RETIRED_FOR_SECS: u64 = 600;

/// Keys a delta retired because it lists their merge. Retention and withdrawals
/// add nothing, and no writer holds rows that old.
fn merged_away(delta: &CatalogDelta) -> &[String] {
    if delta.add.is_empty() {
        &[]
    } else {
        &delta.retire
    }
}

fn unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Applies `deltas` to `base`. With `fold`, the retires become the new
/// tombstones; otherwise the base's tombstones stand.
pub(super) fn apply<'a>(
    base: &CatalogManifest,
    deltas: impl IntoIterator<Item = &'a CatalogDelta>,
    fold: bool,
) -> CatalogManifest {
    let mut manifest = base.clone();
    let mut retired: BTreeSet<String> = base.tombstones.clone();
    let mut by_key: BTreeMap<String, CatalogBlock> = manifest
        .blocks
        .drain(..)
        .map(|block| (block.key.clone(), block))
        .collect();
    let mut folded_retires = BTreeSet::new();
    let mut merged = BTreeSet::new();
    for delta in deltas {
        for block in &delta.add {
            by_key.insert(block.key.clone(), block.clone());
        }
        merged.extend(merged_away(delta).iter().cloned());
        for key in &delta.retire {
            retired.insert(key.clone());
            folded_retires.insert(key.clone());
        }
        if let Some(writer) = &delta.writer {
            let entry = manifest.writer_commits.entry(writer.clone()).or_default();
            for (signal, &position) in &delta.commits {
                let slot = entry.entry(signal.clone()).or_insert(0);
                *slot = (*slot).max(position);
            }
        }
    }
    by_key.retain(|key, _| !retired.contains(key));
    let mut blocks: Vec<_> = by_key.into_values().collect();
    blocks.sort_by(|a, b| (a.start_timestamp_ns, &a.key).cmp(&(b.start_timestamp_ns, &b.key)));
    manifest.blocks = blocks;
    if fold {
        let now = unix_secs();
        manifest
            .recent_retired
            .retain(|r| now.saturating_sub(r.at_secs) < RETIRED_FOR_SECS);
        if !merged.is_empty() {
            manifest.recent_retired.push(super::RetiredAt {
                at_secs: now,
                keys: merged,
            });
        }
        manifest.tombstones = folded_retires;
    }
    manifest
}

fn io(e: object_store::Error) -> Error {
    Error::Io(std::io::Error::other(e.to_string()))
}

impl ObjectCatalog {
    fn deltas_dir(&self) -> object_store::path::Path {
        self.key.parent().unwrap_or_default().join("deltas")
    }

    /// Names of the deltas currently in the bucket.
    pub(super) async fn list_deltas(&self) -> Result<BTreeSet<String>> {
        Ok(self
            .list_delta_metas()
            .await?
            .into_iter()
            .map(|(name, _)| name)
            .collect())
    }

    /// Names and last-modified times of the deltas in the bucket.
    async fn list_delta_metas(&self) -> Result<Vec<(String, chrono::DateTime<chrono::Utc>)>> {
        let dir = self.deltas_dir();
        let metas: Vec<_> = self
            .store
            .list(Some(&dir))
            .try_collect()
            .await
            .map_err(io)?;
        Ok(metas
            .into_iter()
            .filter_map(|meta| {
                meta.location
                    .filename()
                    .map(|name| (name.to_string(), meta.last_modified))
            })
            .collect())
    }

    /// `Ok(None)` when the delta is gone: a fold deleted it.
    async fn get_delta(&self, name: &str) -> Result<Option<CatalogDelta>> {
        let path = self.deltas_dir().join(name);
        let result = match self.store.get(&path).await {
            Ok(result) => result,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(e) => return Err(io(e)),
        };
        let bytes = result.bytes().await.map_err(io)?;
        super::super::object_io::record_catalog_read(bytes.len() as u64);
        Ok(Some(serde_json::from_slice(&bytes).map_err(Error::Serde)?))
    }

    /// Publishes `delta`: writes it, then commits it under this handle's lease.
    pub async fn append_delta(&self, delta: &CatalogDelta) -> Result<()> {
        self.check_fenced()?;
        let name = self.stage_delta(delta).await?;
        self.commit_delta(&name).await
    }

    /// Writes `delta` under a fresh name and returns it. Writers never contend:
    /// nothing is read and no existing object is replaced. A refused create (a
    /// name clash, or a store that reports a lost race as a failed
    /// precondition) retries under a new name.
    pub(super) async fn stage_delta(&self, delta: &CatalogDelta) -> Result<String> {
        let body = match self.publisher() {
            Some(publisher) => serde_json::to_vec(&CatalogDelta {
                publisher: Some(publisher),
                ..delta.clone()
            }),
            None => serde_json::to_vec(delta),
        }
        .map_err(Error::Serde)?;
        for attempt in 0..self.retries {
            let name = format!("{}.json", uuid::Uuid::new_v4().simple());
            let path = self.deltas_dir().join(name.as_str());
            let options = PutOptions {
                mode: PutMode::Create,
                ..Default::default()
            };
            match self
                .store
                .put_opts(&path, body.clone().into(), options)
                .await
            {
                Ok(_) => {
                    super::super::object_io::record_put(body.len() as u64);
                    return Ok(name);
                }
                Err(object_store::Error::AlreadyExists { .. })
                | Err(object_store::Error::Precondition { .. }) => {
                    super::super::object_io::record_catalog_publish_retry();
                    if attempt + 1 < self.retries {
                        tokio::time::sleep(super::backoff_delay(attempt)).await;
                    }
                }
                Err(e) => return Err(io(e)),
            }
        }
        Err(Error::Validation(format!(
            "catalog delta append lost {} CAS races",
            self.retries
        )))
    }

    /// Whether `delta` counts, or `None` when it has since been deleted.
    /// `heads` caches one read per publisher.
    async fn is_committed(
        &self,
        name: &str,
        delta: &CatalogDelta,
        heads: &mut BTreeMap<String, BTreeSet<String>>,
    ) -> Result<Option<bool>> {
        let Some(publisher) = &delta.publisher else {
            return Ok(Some(true));
        };
        if !heads.contains_key(publisher) {
            let committed = self.committed_deltas(publisher).await?;
            heads.insert(publisher.clone(), committed);
        }
        if heads.get(publisher).is_some_and(|c| c.contains(name)) {
            return Ok(Some(true));
        }
        // A folded delta is deleted before its name leaves the head, so one
        // that is still there was never committed.
        match self.store.head(&self.deltas_dir().join(name)).await {
            Ok(_) => Ok(Some(false)),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(io(e)),
        }
    }

    /// As [`Self::read_view`], reusing the view this catalog handle last
    /// returned, so a caller that refreshes every tick pays only for what
    /// changed. Concurrent callers each read in full at worst.
    pub async fn refresh(&self) -> Result<Option<CatalogView>> {
        let last = self.view.lock().ok().and_then(|mut cached| cached.take());
        let view = self.read_view(last).await?;
        if let Ok(mut cached) = self.view.lock() {
            *cached = view.clone();
        }
        Ok(view)
    }

    /// The snapshot with every delta applied. `last` is the previous view: an
    /// unchanged snapshot and delta set return it as is, and delta bodies it
    /// already holds are not fetched again. `None` means no catalog exists.
    pub async fn read_view(&self, last: Option<CatalogView>) -> Result<Option<CatalogView>> {
        if !self.verify_claim().await? {
            return Ok(None);
        }
        let (mut snapshot, mut version, known, mut previous) = match last {
            Some(view) => (
                Some(view.snapshot.clone()),
                view.version.clone(),
                view.deltas.clone(),
                Some(view),
            ),
            None => (None, None, BTreeMap::new(), None),
        };
        for _ in 0..4 {
            // Listed first: see the module docs for why the order matters.
            let names = self.list_deltas().await?;
            match self.read_snapshot_if_changed(version.as_ref()).await? {
                CatalogRead::Unchanged => {}
                CatalogRead::Changed(manifest, new_version) => {
                    snapshot = Some(Arc::new(manifest));
                    version = Some(new_version);
                    previous = None;
                }
                CatalogRead::Absent => {
                    snapshot = None;
                    version = None;
                    previous = None;
                }
            }
            // Only committed deltas are kept, so a cached one needs no check.
            let mut deltas = BTreeMap::new();
            let mut heads = BTreeMap::new();
            let mut vanished = false;
            for name in &names {
                if let Some(body) = known.get(name) {
                    deltas.insert(name.clone(), body.clone());
                    continue;
                }
                let found = match self.get_delta(name).await? {
                    Some(body) => self
                        .is_committed(name, &body, &mut heads)
                        .await?
                        .map(|committed| (body, committed)),
                    None => None,
                };
                match found {
                    Some((body, true)) => {
                        deltas.insert(name.clone(), Arc::new(body));
                    }
                    Some((_, false)) => {}
                    None => {
                        vanished = true;
                        break;
                    }
                }
            }
            if vanished {
                // A fold deleted it, so the snapshot has changed: read it again.
                version = None;
                continue;
            }
            if snapshot.is_none() && deltas.is_empty() {
                return Ok(None);
            }
            if let Some(view) = previous {
                if view.deltas.keys().eq(deltas.keys()) {
                    return Ok(Some(view));
                }
            }
            let snapshot = snapshot.unwrap_or_default();
            let manifest = Arc::new(apply(&snapshot, deltas.values().map(|d| d.as_ref()), false));
            return Ok(Some(CatalogView {
                manifest,
                snapshot,
                version,
                deltas,
            }));
        }
        Err(Error::Validation(
            "catalog deltas kept disappearing while being read".into(),
        ))
    }

    /// Folds when more than `threshold` deltas are waiting, or when `max_age` is
    /// set and the oldest has waited that long. The sync tick calls this, never a
    /// flush, so a deployment with no compactor still bounds the listing a cold
    /// reader makes. Losing the race to another folder is fine: the deltas are
    /// folded either way. Returns how many it folded.
    pub async fn fold_when(
        &self,
        threshold: usize,
        max_age: Option<std::time::Duration>,
    ) -> Result<usize> {
        let metas = self.list_delta_metas().await?;
        let oldest_waited = metas
            .iter()
            .map(|(_, modified)| chrono::Utc::now().signed_duration_since(*modified))
            .max()
            .and_then(|age| age.to_std().ok());
        let aged = matches!((max_age, oldest_waited), (Some(limit), Some(age)) if age >= limit);
        if metas.len() <= threshold && !aged {
            return Ok(0);
        }
        if !self.try_fold_lock(FOLD_LOCK_TTL).await? {
            return Ok(0);
        }
        let folded = self.fold_deltas().await;
        // Released whether or not the fold worked, so the next folder is not
        // held up for the TTL by a failure.
        let _ = self.store.delete(&self.fold_lock_path()).await;
        folded
    }

    fn fold_lock_path(&self) -> object_store::path::Path {
        self.key.parent().unwrap_or_default().join("fold.lock")
    }

    /// Takes the fold lock with a conditional create, so that of several
    /// publishers that cross the threshold together only one downloads and
    /// rewrites the snapshot. A lock older than `ttl` is stale and is taken over.
    ///
    /// The lock saves work and nothing more. Correctness stays with the
    /// snapshot's compare-and-swap: a folder that ignores the lock, or two that
    /// both take over a stale one, still cannot lose a block.
    async fn try_fold_lock(&self, ttl: std::time::Duration) -> Result<bool> {
        let path = self.fold_lock_path();
        let create = || PutOptions {
            mode: PutMode::Create,
            ..Default::default()
        };
        match self.store.put_opts(&path, "fold".into(), create()).await {
            Ok(_) => return Ok(true),
            Err(object_store::Error::AlreadyExists { .. })
            | Err(object_store::Error::Precondition { .. }) => {}
            Err(e) => return Err(io(e)),
        }
        let age = match self.store.head(&path).await {
            Ok(meta) => chrono::Utc::now()
                .signed_duration_since(meta.last_modified)
                .to_std()
                .unwrap_or_default(),
            // Released between the create and the head: not ours this round.
            Err(object_store::Error::NotFound { .. }) => return Ok(false),
            Err(e) => return Err(io(e)),
        };
        if age < ttl {
            return Ok(false);
        }
        let _ = self.store.delete(&path).await;
        match self.store.put_opts(&path, "fold".into(), create()).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::AlreadyExists { .. })
            | Err(object_store::Error::Precondition { .. }) => Ok(false),
            Err(e) => Err(io(e)),
        }
    }

    /// The fold a non-compactor publisher makes on its sync tick.
    pub async fn fold_if_needed(&self) -> Result<usize> {
        self.fold_when(FOLD_THRESHOLD, None).await
    }

    /// The fold the compactor makes on its sync tick.
    pub async fn fold_as_compactor(&self) -> Result<usize> {
        self.fold_when(COMPACTOR_FOLD_THRESHOLD, Some(FOLD_MAX_AGE))
            .await
    }

    /// Applies the listed deltas to the snapshot with one CAS, then deletes
    /// exactly those deltas. Returns how many it folded, or 0 when another folder
    /// won the swap.
    ///
    /// Losing the swap is not retried. The snapshot changed because someone else
    /// folded, and the deltas this call listed were either in that fold or will be
    /// in the next one. Retrying would download and rewrite a snapshot that may
    /// be tens of megabytes only to lose to the next folder, and with many
    /// publishers folding at once it never converges.
    pub async fn fold_deltas(&self) -> Result<usize> {
        self.check_fenced()?;
        let names = self.list_deltas().await?;
        if names.is_empty() {
            return Ok(0);
        }
        let (snapshot, mode) = match self.read_snapshot().await? {
            Some((manifest, version)) => (manifest, PutMode::Update(version)),
            None => (CatalogManifest::default(), PutMode::Create),
        };
        // shortcut: a delta staged and never committed stays in the bucket. Only
        // a crash or a takeover in that instant leaves one.
        let mut deltas = Vec::with_capacity(names.len());
        let mut heads = BTreeMap::new();
        let mut folding = Vec::with_capacity(names.len());
        for name in names {
            // Gone either way: another folder already applied and deleted it.
            let Some(delta) = self.get_delta(&name).await? else {
                return Ok(0);
            };
            match self.is_committed(&name, &delta, &mut heads).await? {
                Some(true) => {
                    deltas.push(delta);
                    folding.push(name);
                }
                Some(false) => {}
                None => return Ok(0),
            }
        }
        if folding.is_empty() {
            return Ok(0);
        }
        let names = folding;
        let mut merged = apply(&snapshot, deltas.iter(), true);
        merged.generation = merged.generation.saturating_add(1);
        let body = serde_json::to_vec(&merged).map_err(Error::Serde)?;
        let options = PutOptions {
            mode,
            ..Default::default()
        };
        match self.store.put_opts(&self.key, body.into(), options).await {
            Ok(_) => {
                // Deleted only now: a reader that listed before this point
                // fetches the snapshot after it.
                for name in &names {
                    match self
                        .store
                        .delete(&self.deltas_dir().join(name.as_str()))
                        .await
                    {
                        Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                        Err(e) => return Err(io(e)),
                    }
                }
                Ok(names.len())
            }
            Err(object_store::Error::Precondition { .. })
            | Err(object_store::Error::AlreadyExists { .. }) => {
                super::super::object_io::record_catalog_fold_retry();
                Ok(0)
            }
            Err(e) => Err(io(e)),
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]
    use super::*;
    use crate::models::storage::SignalType;
    use std::collections::HashSet;
    use std::sync::Arc;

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
            log_counts: None,
            source_crc: None,
        }
    }

    fn add(key: &str, ts: i64) -> CatalogDelta {
        CatalogDelta {
            add: vec![block(key, ts)],
            ..Default::default()
        }
    }

    fn keys(view: &CatalogView) -> Vec<String> {
        view.manifest.blocks.iter().map(|b| b.key.clone()).collect()
    }

    fn catalog() -> ObjectCatalog {
        ObjectCatalog::new(Arc::new(object_store::memory::InMemory::new()), "p")
    }

    #[tokio::test]
    async fn a_view_is_the_snapshot_plus_every_delta() {
        let catalog = catalog();
        catalog.publish(vec![block("snap", 1)], None).await.unwrap();
        catalog.append_delta(&add("d1", 2)).await.unwrap();
        catalog.append_delta(&add("d2", 3)).await.unwrap();
        catalog
            .append_delta(&CatalogDelta {
                retire: vec!["snap".into()],
                ..Default::default()
            })
            .await
            .unwrap();
        let view = catalog.read_view(None).await.unwrap().unwrap();
        assert_eq!(
            keys(&view),
            ["d1", "d2"],
            "the retired snapshot block is gone"
        );
    }

    #[tokio::test]
    async fn a_catalog_with_only_deltas_exists_and_none_does_not() {
        let catalog = catalog();
        assert!(catalog.read_view(None).await.unwrap().is_none());
        catalog.append_delta(&add("d1", 1)).await.unwrap();
        let view = catalog.read_view(None).await.unwrap().unwrap();
        assert_eq!(keys(&view), ["d1"]);
    }

    /// Folding gives the same blocks a reader saw before it, with no deltas left.
    #[tokio::test]
    async fn folding_keeps_the_view_and_removes_the_deltas() {
        let catalog = catalog();
        catalog.publish(vec![block("snap", 1)], None).await.unwrap();
        catalog.append_delta(&add("d1", 2)).await.unwrap();
        catalog
            .append_delta(&CatalogDelta {
                retire: vec!["snap".into()],
                ..Default::default()
            })
            .await
            .unwrap();
        let before = catalog.read_view(None).await.unwrap().unwrap();
        assert_eq!(
            catalog.fold_deltas().await.unwrap(),
            3,
            "the publish is a delta too"
        );
        assert_eq!(catalog.fold_deltas().await.unwrap(), 0, "nothing left");
        assert!(catalog.list_deltas().await.unwrap().is_empty());
        let after = catalog.read_view(None).await.unwrap().unwrap();
        assert_eq!(keys(&after), keys(&before));
        assert!(after.manifest.tombstones.contains("snap"));
    }

    /// The race the ordering exists for: a reader holds the old snapshot, a
    /// fold and its cleanup run, and the reader refreshes. Every block stays.
    #[tokio::test]
    async fn a_reader_holding_the_old_root_survives_a_fold_and_cleanup() {
        let catalog = catalog();
        catalog.publish(vec![block("snap", 1)], None).await.unwrap();
        catalog.fold_deltas().await.unwrap();
        catalog.append_delta(&add("d1", 2)).await.unwrap();
        let held = catalog.read_view(None).await.unwrap().unwrap();
        assert_eq!(keys(&held), ["snap", "d1"]);
        assert!(held.version.is_some(), "the reader holds a real snapshot");

        catalog.append_delta(&add("d2", 3)).await.unwrap();
        catalog.fold_deltas().await.unwrap();
        assert!(catalog.list_deltas().await.unwrap().is_empty());
        let refreshed = catalog.read_view(Some(held)).await.unwrap().unwrap();
        assert_eq!(keys(&refreshed), ["snap", "d1", "d2"]);
    }

    #[test]
    fn merged_away_keys_are_remembered_by_time_not_by_fold() {
        let mut manifest = CatalogManifest::default();
        for i in 0..20 {
            let merge = CatalogDelta {
                add: vec![block(&format!("merged{i}"), i)],
                retire: vec![format!("k{i}")],
                ..Default::default()
            };
            manifest = apply(&manifest, [&merge], true);
        }
        let expired = CatalogDelta {
            retire: vec!["by-retention".into()],
            ..Default::default()
        };
        manifest = apply(&manifest, [&expired], true);
        let keys = |m: &CatalogManifest| -> Vec<String> {
            let all = m.recent_retired.iter().flat_map(|r| &r.keys);
            all.cloned().collect()
        };
        assert_eq!(keys(&manifest).len(), 20, "{:?}", keys(&manifest));
        assert!(!keys(&manifest).contains(&"by-retention".to_string()));
        manifest.recent_retired[0].at_secs -= RETIRED_FOR_SECS;
        manifest = apply(&manifest, std::iter::empty(), true);
        assert_eq!(keys(&manifest).len(), 19);
    }

    /// A stale writer's add of a key a fold already retired stays filtered.
    #[tokio::test]
    async fn a_late_add_of_a_retired_key_stays_gone_until_the_next_fold() {
        let catalog = catalog();
        catalog.append_delta(&add("old", 1)).await.unwrap();
        catalog
            .append_delta(&CatalogDelta {
                retire: vec!["old".into()],
                ..Default::default()
            })
            .await
            .unwrap();
        catalog.fold_deltas().await.unwrap();
        catalog.append_delta(&add("old", 1)).await.unwrap();
        let view = catalog.read_view(None).await.unwrap().unwrap();
        assert!(keys(&view).is_empty(), "{:?}", keys(&view));
    }

    /// Applying a delta twice, or in the other order, gives the same blocks.
    #[tokio::test]
    async fn deltas_apply_idempotently_and_in_any_order() {
        let a = add("a", 1);
        let r = CatalogDelta {
            retire: vec!["a".into()],
            ..Default::default()
        };
        let base = CatalogManifest::default();
        let forward = apply(&base, [&a, &r], false);
        let backward = apply(&base, [&r, &a], false);
        let twice = apply(&base, [&a, &r, &a, &r], false);
        assert_eq!(forward.blocks, backward.blocks);
        assert_eq!(forward.blocks, twice.blocks);
        assert!(forward.blocks.is_empty());
    }

    #[tokio::test]
    async fn commits_take_the_maximum_and_never_go_back() {
        let catalog = catalog();
        for position in [10u64, 3, 7] {
            catalog
                .append_delta(&CatalogDelta {
                    writer: Some("w".into()),
                    commits: BTreeMap::from([("metrics".to_string(), position)]),
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        let view = catalog.read_view(None).await.unwrap().unwrap();
        assert_eq!(view.manifest.writer_commits["w"]["metrics"], 10);
    }

    /// Concurrent writers never contend: each append is one create under its
    /// own name, so nothing is read, retried or lost.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn sixteen_writers_append_without_losses() {
        let catalog = Arc::new(catalog());
        let mut tasks = tokio::task::JoinSet::new();
        for i in 0..16i64 {
            let catalog = catalog.clone();
            tasks.spawn(async move {
                catalog
                    .append_delta(&add(&format!("b{i}"), i))
                    .await
                    .unwrap();
            });
        }
        while let Some(done) = tasks.join_next().await {
            done.unwrap();
        }
        assert_eq!(catalog.list_deltas().await.unwrap().len(), 16);
        let view = catalog.read_view(None).await.unwrap().unwrap();
        assert_eq!(view.manifest.blocks.len(), 16);
    }

    /// An idle refresh fetches no body: the snapshot answers 304 and every
    /// delta is already held. The delta object is overwritten with garbage after
    /// the first read, so a refresh that fetched it again would fail to parse.
    #[tokio::test]
    async fn an_idle_refresh_downloads_nothing() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let catalog = ObjectCatalog::new(store.clone(), "p");
        catalog.publish(vec![block("snap", 1)], None).await.unwrap();
        catalog.append_delta(&add("d1", 2)).await.unwrap();
        let view = catalog.read_view(None).await.unwrap().unwrap();

        let name = catalog
            .list_deltas()
            .await
            .unwrap()
            .into_iter()
            .next()
            .unwrap();
        store
            .put(&catalog.deltas_dir().join(name.as_str()), "not json".into())
            .await
            .unwrap();
        let again = catalog.read_view(Some(view)).await.unwrap().unwrap();
        assert_eq!(keys(&again), ["snap", "d1"]);
    }

    /// Appends never read the catalog, so adding writers cannot add contention:
    /// every block from 2, 4, 8 and 16 concurrent writers lands.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn no_block_is_lost_from_two_to_sixteen_concurrent_writers() {
        for writers in [2usize, 4, 8, 16] {
            let catalog = Arc::new(catalog());
            let mut tasks = tokio::task::JoinSet::new();
            for w in 0..writers {
                let catalog = catalog.clone();
                tasks.spawn(async move {
                    for i in 0..10 {
                        let mut b = block(&format!("w{w}-{i}"), (w * 100 + i) as i64);
                        b.writer = Some(format!("n{w}"));
                        catalog.add_blocks(vec![b]).await.unwrap();
                    }
                });
            }
            while let Some(done) = tasks.join_next().await {
                done.unwrap();
            }
            assert_eq!(
                catalog.list_deltas().await.unwrap().len(),
                writers * 10,
                "one delta per append, none rewritten"
            );
            let view = catalog.read_view(None).await.unwrap().unwrap();
            assert_eq!(
                view.manifest.blocks.len(),
                writers * 10,
                "{writers} writers lost a block"
            );
        }
    }

    /// Only the sync tick folds. A burst of flushes past the threshold leaves
    /// every delta in place until `fold_if_needed` runs.
    #[tokio::test]
    async fn the_compactor_folds_past_its_threshold_or_age_and_not_before() {
        let catalog = catalog();
        for i in 0..COMPACTOR_FOLD_THRESHOLD {
            catalog
                .add_blocks(vec![block(&format!("b{i}"), i as i64)])
                .await
                .unwrap();
        }
        assert_eq!(
            catalog.fold_as_compactor().await.unwrap(),
            0,
            "few and fresh"
        );
        // A zero age limit makes any waiting delta old enough.
        assert_eq!(
            catalog
                .fold_when(COMPACTOR_FOLD_THRESHOLD, Some(std::time::Duration::ZERO))
                .await
                .unwrap(),
            COMPACTOR_FOLD_THRESHOLD,
            "an old enough delta folds however few are waiting"
        );
        for i in 0..=COMPACTOR_FOLD_THRESHOLD {
            catalog
                .add_blocks(vec![block(&format!("c{i}"), i as i64)])
                .await
                .unwrap();
        }
        assert_eq!(
            catalog.fold_as_compactor().await.unwrap(),
            COMPACTOR_FOLD_THRESHOLD + 1,
            "past the count"
        );
        assert_eq!(
            catalog.fold_as_compactor().await.unwrap(),
            0,
            "nothing left"
        );
    }

    #[tokio::test]
    async fn appends_never_fold_and_fold_if_needed_waits_for_the_threshold() {
        let catalog = catalog();
        for i in 0..FOLD_THRESHOLD {
            catalog
                .add_blocks(vec![block(&format!("b{i}"), i as i64)])
                .await
                .unwrap();
        }
        assert_eq!(
            catalog.fold_if_needed().await.unwrap(),
            0,
            "at the threshold"
        );
        catalog.add_blocks(vec![block("extra", 999)]).await.unwrap();
        assert_eq!(
            catalog.list_deltas().await.unwrap().len(),
            FOLD_THRESHOLD + 1,
            "no append folded"
        );
        assert_eq!(catalog.fold_if_needed().await.unwrap(), FOLD_THRESHOLD + 1);
        assert!(catalog.list_deltas().await.unwrap().is_empty());
    }

    /// Several folders and several appenders at once lose nothing: every folder
    /// that wins the swap deletes only what it applied, and one that loses
    /// changes nothing. A final fold plus a cold read must list every block.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_folders_and_appenders_lose_no_block() {
        let catalog = Arc::new(catalog());
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut folders = tokio::task::JoinSet::new();
        for _ in 0..4 {
            let (catalog, done) = (catalog.clone(), done.clone());
            folders.spawn(async move {
                while !done.load(std::sync::atomic::Ordering::SeqCst) {
                    catalog.fold_deltas().await.unwrap();
                    tokio::task::yield_now().await;
                }
            });
        }
        let mut appenders = tokio::task::JoinSet::new();
        for w in 0..8 {
            let catalog = catalog.clone();
            appenders.spawn(async move {
                for i in 0..25 {
                    catalog
                        .add_blocks(vec![block(&format!("w{w}-{i}"), (w * 100 + i) as i64)])
                        .await
                        .unwrap();
                    tokio::task::yield_now().await;
                }
            });
        }
        while let Some(done) = appenders.join_next().await {
            done.unwrap();
        }
        done.store(true, std::sync::atomic::Ordering::SeqCst);
        while let Some(done) = folders.join_next().await {
            done.unwrap();
        }
        catalog.fold_deltas().await.unwrap();
        let cold = ObjectCatalog::new(catalog.store.clone(), "p");
        let view = cold.read_view(None).await.unwrap().unwrap();
        assert_eq!(view.manifest.blocks.len(), 200, "a block was lost");
    }

    /// A retired key stays retired: adding it back before the next fold is
    /// ignored. This is the rule, not a loss. Block keys are never reused.
    #[tokio::test]
    async fn a_reused_retired_key_is_ignored_until_tombstones_clear() {
        let catalog = catalog();
        catalog.add_blocks(vec![block("k", 1)]).await.unwrap();
        catalog
            .append_delta(&CatalogDelta {
                retire: vec!["k".into()],
                ..Default::default()
            })
            .await
            .unwrap();
        catalog.fold_deltas().await.unwrap();
        catalog.add_blocks(vec![block("k", 1)]).await.unwrap();
        catalog.fold_deltas().await.unwrap();
        let view = catalog.read_view(None).await.unwrap().unwrap();
        assert!(
            keys(&view).is_empty(),
            "the re-add was folded away while the tombstone stood"
        );
    }

    /// Of several folders that cross the threshold together, one folds and the
    /// others skip without downloading the snapshot. A stale lock is taken over.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn one_folder_holds_the_lock_and_a_stale_lock_is_taken_over() {
        let catalog = Arc::new(catalog());
        assert!(catalog.try_fold_lock(FOLD_LOCK_TTL).await.unwrap());
        assert!(
            !catalog.try_fold_lock(FOLD_LOCK_TTL).await.unwrap(),
            "a second folder skips while the lock is fresh"
        );
        assert!(
            catalog
                .try_fold_lock(std::time::Duration::ZERO)
                .await
                .unwrap(),
            "a lock older than the ttl is taken over"
        );
        let _ = catalog.store.delete(&catalog.fold_lock_path()).await;

        for i in 0..=FOLD_THRESHOLD {
            catalog
                .add_blocks(vec![block(&format!("b{i}"), i as i64)])
                .await
                .unwrap();
        }
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..8 {
            let catalog = catalog.clone();
            tasks.spawn(async move { catalog.fold_if_needed().await.unwrap() });
        }
        let mut folded = 0;
        while let Some(done) = tasks.join_next().await {
            folded += done.unwrap();
        }
        assert!(folded > FOLD_THRESHOLD, "someone folded");
        let view = catalog.read_view(None).await.unwrap().unwrap();
        assert_eq!(view.manifest.blocks.len(), FOLD_THRESHOLD + 1);
        assert!(
            catalog.store.head(&catalog.fold_lock_path()).await.is_err(),
            "the lock is released"
        );
    }
}
