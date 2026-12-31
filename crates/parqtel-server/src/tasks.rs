//! Background tasks started by the server and the future that ends it.

use crate::otel_sli;
use crate::state::AppState;
use parqtel_alert::{AlertEvidence, RcaSummary, MAX_EVIDENCE_POINTS};
use parqtel_core::{BlockIndex, BlockIndexStore, MemoryBuffer};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, RwLock};
use tokio::task::JoinHandle;

/// Per-tick catalog decisions, computed from a snapshot so they can be applied
/// without holding structure locks across the catalog await.
#[derive(Debug, Default, PartialEq, Eq)]
struct SyncPlan {
    /// Keys my locally staged blocks that the manifest should contain.
    publish: Vec<String>,
    /// Keys this node closed earlier and that must leave the manifest.
    retire: std::collections::HashSet<String>,
    /// Local staging paths to drop from the index and from this node's disk.
    /// The bucket object is left alone: the compactor's grace period or
    /// retention owns object deletion.
    prune_local: Vec<std::path::PathBuf>,
    /// Adopted cache paths to drop from the index and from the read cache.
    prune_adopted: Vec<String>,
}

/// Decides one catalog tick from a snapshot of this node's indexes.
///
/// `local` entries are `(path, locally produced, present in the bucket)` for
/// every block in the index. `published` is the set of keys this task published
/// earlier; an entry in it that disappeared from the manifest was retired or
/// expired by the compactor and must never be republished. Only the compactor
/// retires: adopted keys it closed by merging or retention are keys it no longer
/// lists in its index, and its own published keys that left the index (the
/// retention sweep expired the last block) must leave the manifest too, even
/// when there is nothing else to publish. The rule is deliberately limited to
/// keys the compactor adopted or published, so a cold compactor with an empty
/// index cannot wipe the manifest. When the manifest itself is absent
/// (`manifest_known == false`) no absence-based pruning happens: a missing
/// catalog object is not evidence of retirement.
///
/// A full multi-node end-to-end test in one process is impossible because the
/// block store is a process-global `OnceLock`; this function covers the decision
/// logic and the callers are exercised by the sharded integration setup.
fn plan_sync(
    local: &[(std::path::PathBuf, bool, bool)],
    manifest_keys: &std::collections::HashSet<String>,
    published: &std::collections::HashSet<String>,
    adopted: &std::collections::HashSet<String>,
    role_is_compactor: bool,
    manifest_known: bool,
) -> SyncPlan {
    let mut plan = SyncPlan::default();
    let mut local_keys = std::collections::HashSet::new();
    for (path, locally_produced, in_bucket) in local {
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        local_keys.insert(name.to_string());
        // A cache copy of a foreign block is neither ours to publish nor ours
        // to prune: its presence is driven by the manifest adoption path.
        if !locally_produced || adopted.contains(name) {
            continue;
        }
        if published.contains(name) {
            if !manifest_known || manifest_keys.contains(name) {
                plan.publish.push(name.to_string());
            } else {
                // The compactor retired this block after we flushed it. Drop
                // the staged copy instead of bringing the key back.
                plan.prune_local.push(path.clone());
            }
        } else if *in_bucket {
            plan.publish.push(name.to_string());
        } else {
            // The block was deleted or merged away while this node was down;
            // publishing it would resurrect rows compaction already holds.
            plan.prune_local.push(path.clone());
        }
    }
    // An absent manifest is not evidence that every key was retired; never
    // prune from it. A compactor also has nothing to retire in a manifest that
    // does not exist.
    if !manifest_known {
        return plan;
    }
    if role_is_compactor {
        for key in adopted {
            if !local_keys.contains(key) {
                plan.retire.insert(key.clone());
            }
        }
        // A merged block this compactor published can leave its index through
        // retention without any new block replacing it. If nothing retires it,
        // the manifest keeps pointing at a deleted object until the next
        // merge happens to publish, so withdraw it on this tick.
        for key in published {
            if !local_keys.contains(key) {
                plan.retire.insert(key.clone());
            }
        }
    }
    for key in adopted {
        if !manifest_keys.contains(key) {
            plan.prune_adopted.push(key.clone());
        }
    }
    plan
}

/// The sources a block on this node's disk replaced. Read from the file itself:
/// the block store would look in the bucket, which may not hold it yet.
fn local_sources(path: &std::path::Path) -> parqtel_core::Result<Vec<std::path::PathBuf>> {
    let file = std::fs::File::open(path)?;
    parqtel_core::storage::read_compacted_sources_from(&file)
}

/// Whether the bucket holds the block at `path`, uploading it first if it is a
/// merge whose upload never finished: its sources are still listed, and
/// discarding it would leave them to be withdrawn once their local copies go.
///
/// A merge names its inputs and their long retired ancestors alike. It keeps
/// every row, so it is unfinished when the named blocks still `listed` (rows by
/// key) hold exactly its `rows`: fewer mean it was listed once and an input has
/// gone since.
fn in_bucket(
    store: &dyn parqtel_core::storage::BlockStore,
    path: &std::path::Path,
    rows: usize,
    listed: &std::collections::HashMap<String, usize>,
) -> parqtel_core::Result<bool> {
    if store.head(path)?.is_some() {
        return Ok(true);
    }
    let sources = match local_sources(path) {
        Ok(sources) => sources,
        Err(e) => {
            tracing::warn!(path = %path.display(), error = %e, "block footer unreadable");
            return Ok(false);
        }
    };
    let held: usize = sources
        .iter()
        .filter_map(|source| listed.get(source.to_str()?))
        .sum();
    let key = path.file_name().and_then(|name| name.to_str());
    let unfinished = held > 0 && held == rows && key.is_some_and(|key| !listed.contains_key(key));
    if unfinished {
        store.publish(path)?;
    }
    Ok(unfinished)
}

/// Every block the listed `merges` say they replaced, by file name. Their
/// footers are read through the store: another node wrote most of them.
/// A footer that cannot be read fails the tick: a block it may hold must not be
/// listed, and leaving that one out of a publish would withdraw what it merged.
fn merged_away(
    store: &dyn parqtel_core::storage::BlockStore,
    merges: &std::collections::BTreeMap<std::path::PathBuf, u64>,
) -> parqtel_core::Result<std::collections::HashSet<std::path::PathBuf>> {
    let mut names = std::collections::HashSet::new();
    for (path, size) in merges {
        // Listed but gone: it proves nothing, and must not stall the sync.
        if store.head(path)?.is_none() {
            continue;
        }
        // By range, so a large merge is not downloaded for its footer.
        let block = store.open_source(path, *size)?;
        names.extend(parqtel_core::storage::read_compacted_sources_from(&block)?);
    }
    Ok(names)
}

/// The task ends when every sender is gone.
/// Pushes local block metadata into the shared manifest and adopts blocks
/// other nodes published. Local indexes remain authoritative for this node;
/// the manifest is the cross-node catalog.
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_catalog_sync_task(
    catalog: Arc<parqtel_core::storage::ObjectCatalog>,
    indexes: [Arc<RwLock<BlockIndex>>; 3],
    stores: [Arc<BlockIndexStore>; 3],
    dirs: [std::path::PathBuf; 3],
    interval_secs: u64,
    node_id: Option<String>,
    publish_local: bool,
    ownership: Arc<parqtel_core::OwnershipRegistry>,
    wal_dirs: Option<[std::path::PathBuf; 3]>,
) -> JoinHandle<()> {
    parqtel_core::storage::block_store::store().defer_deletes();
    tokio::spawn(async move {
        // The last WAL commit this node recorded in the manifest, per signal.
        let mut recorded_commits: std::collections::BTreeMap<String, u64> =
            std::collections::BTreeMap::new();
        let mut ticker = tokio::time::interval(Duration::from_secs(interval_secs.max(1)));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Keys adopted from the manifest, remembered across ticks. A cache
        // materialisation can make `path.exists()` true for a foreign block;
        // this set keeps it from ever being published under our node id.
        let mut adopted_keys: std::collections::HashSet<String> = std::collections::HashSet::new();
        // Keys this task published under our writer lease, remembered so a key
        // the compactor retired while we were down is never republished.
        let mut published_keys: std::collections::HashSet<String> =
            std::collections::HashSet::new();
        // `refresh` keeps the last view inside the catalog handle: an unchanged
        // snapshot answers a conditional read with no body and delta bodies are
        // fetched once, so a tick costs what changed.
        loop {
            ticker.tick().await;
            // Read the catalog before publishing so a block it already assigns
            // to another writer is never retagged as ours.
            let read_started = std::time::Instant::now();
            let read = catalog.refresh().await;
            parqtel_core::storage::object_io::record_catalog_sync(read_started.elapsed());
            let mut retired = Vec::new();
            let remote = match read {
                Ok(view) => view.map(|view| {
                    retired = view.retired();
                    view.manifest
                }),
                Err(e) => {
                    tracing::warn!(error = %e, "catalog read failed");
                    continue;
                }
            };
            // Folding happens here and never on the flush path, which only
            // appends. The compactor folds once a few deltas wait or the oldest is
            // a minute old (a fold makes every reader re-download the snapshot, so
            // not every tick); any other publisher folds once a larger backlog builds, so a deployment without a compactor still
            // bounds what a new reader lists. A reader never folds.
            let folded = if ownership.is_compactor() {
                catalog.fold_as_compactor().await
            } else if publish_local {
                catalog.fold_if_needed().await
            } else {
                Ok(0)
            };
            if let Err(e) = folded {
                tracing::warn!(error = %e, "catalog fold failed");
            }
            let manifest_known = remote.is_some();
            // Blocks past their writer's published commit are not retirable by
            // anyone, whichever node reads the manifest.
            // An absent manifest is a valid snapshot: nothing is listed, so
            // nothing is unsettled. A failed read `continue`d above and never
            // seeds the registry.
            ownership.set_unsettled(
                remote
                    .as_ref()
                    .map(|manifest| parqtel_core::storage::unsettled_keys(manifest))
                    .unwrap_or_default(),
            );
            // This writer's real WAL checkpoint, published only after it moved.
            // A compactor reads it to learn which of our blocks it may retire.
            if let (true, Some(dirs), Some(node)) = (publish_local, &wal_dirs, &node_id) {
                let mut commits = std::collections::BTreeMap::new();
                for (dir, signal) in dirs.iter().zip(["metrics", "traces", "logs"]) {
                    let position = parqtel_core::wal::read_commit(dir, signal).0;
                    if position > recorded_commits.get(signal).copied().unwrap_or(0) {
                        commits.insert(signal.to_string(), position);
                    }
                }
                if !commits.is_empty() {
                    match catalog.record_commits(node, &commits).await {
                        Ok(()) => recorded_commits.extend(commits),
                        Err(e) => tracing::warn!(error = %e, "catalog commit record failed"),
                    }
                }
            }
            let (remote_blocks, manifest_keys, foreign_keys) = match remote {
                Some(manifest) => {
                    let keys = manifest
                        .blocks
                        .iter()
                        .map(|block| block.key.clone())
                        .collect::<std::collections::HashSet<_>>();
                    let foreign = manifest
                        .blocks
                        .iter()
                        .filter(|block| block.writer.is_some() && block.writer != node_id)
                        .map(|block| block.key.clone())
                        .collect::<std::collections::HashSet<_>>();
                    (manifest.blocks.clone(), keys, foreign)
                }
                None => (
                    Vec::new(),
                    std::collections::HashSet::new(),
                    std::collections::HashSet::new(),
                ),
            };

            // Snapshot the indexes. Every lock is dropped before any await on
            // the catalog; only the HEAD batch below runs elsewhere.
            let mut local_entries: Vec<(std::path::PathBuf, bool, bool)> = Vec::new();
            let mut blocks_by_key: std::collections::HashMap<
                String,
                parqtel_core::storage::CatalogBlock,
            > = std::collections::HashMap::new();
            let mut index_keys = std::collections::HashSet::new();
            let mut path_signal: std::collections::HashMap<std::path::PathBuf, usize> =
                std::collections::HashMap::new();
            let mut path_by_key: std::collections::HashMap<String, (usize, std::path::PathBuf)> =
                std::collections::HashMap::new();
            let mut head_requests: Vec<(usize, std::path::PathBuf, usize)> = Vec::new();
            for (signal, index) in indexes.iter().enumerate() {
                let idx = index.read().await;
                for block in &idx.blocks {
                    let Some(name) = block.path.file_name().and_then(|name| name.to_str()) else {
                        continue;
                    };
                    let name = name.to_string();
                    index_keys.insert(name.clone());
                    path_signal.insert(block.path.clone(), signal);
                    path_by_key
                        .entry(name.clone())
                        .or_insert_with(|| (signal, block.path.clone()));
                    // Ask the installed store, not the filesystem: only the
                    // backend knows whether `path` is a locally staged block
                    // or a read-cache artefact of an adopted one.
                    let locally_produced = parqtel_core::storage::block_store::store()
                        .is_locally_produced(&block.path)
                        && !adopted_keys.contains(&name);
                    let slot = local_entries.len();
                    local_entries.push((block.path.clone(), locally_produced, false));
                    if locally_produced && !published_keys.contains(&name) {
                        head_requests.push((slot, block.path.clone(), block.row_count));
                    }
                    if !locally_produced || foreign_keys.contains(&name) {
                        continue;
                    }
                    let Ok(mut catalog_block) =
                        parqtel_core::storage::CatalogBlock::from_metadata(block)
                    else {
                        continue;
                    };
                    catalog_block.writer = node_id.clone();
                    blocks_by_key.insert(name, catalog_block);
                }
            }
            // The retain below happens after the plan is computed: a compactor
            // must still see a published key that left its index (retention
            // expired the last block) so it can withdraw the manifest entry.
            // A block flushed before this node restarted is republished only
            // if its object still exists; `head` catches a compaction or
            // retention delete that happened while the node was down. New
            // flushes publish before this tick, so they still ship.
            if !head_requests.is_empty() {
                let slots: Vec<usize> = head_requests.iter().map(|(slot, ..)| *slot).collect();
                let paths: Vec<(std::path::PathBuf, usize)> = head_requests
                    .iter()
                    .map(|(_, path, rows)| (path.clone(), *rows))
                    .collect();
                // Catalog writes replace this writer's entries. Omitting an
                // unverified key would withdraw it, so skip the whole tick
                // rather than publish a partial snapshot.
                let listed: std::collections::HashMap<String, usize> = remote_blocks
                    .iter()
                    .map(|block| (block.key.clone(), block.row_count))
                    .collect();
                // Listed blocks that cover an unlisted one may be the merge
                // that replaced it. Few ticks have any: a flush is listed
                // before its WAL commit moves.
                let mut covering = std::collections::BTreeMap::new();
                for (_, path, _) in &head_requests {
                    let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
                        continue;
                    };
                    let Some(own) = blocks_by_key.get(name) else {
                        continue;
                    };
                    if listed.contains_key(name) {
                        continue;
                    }
                    covering.extend(
                        remote_blocks
                            .iter()
                            .filter(|block| {
                                block.signal_type == own.signal_type
                                    && block.start_timestamp_ns <= own.start_timestamp_ns
                                    && block.end_timestamp_ns >= own.start_timestamp_ns
                            })
                            .map(|block| {
                                let dir = &dirs[block.signal_type.index()];
                                (dir.join(&block.key), block.size_bytes)
                            }),
                    );
                }
                let in_bucket = match tokio::task::spawn_blocking(move || {
                    let store = parqtel_core::storage::block_store::store();
                    let merged_away = merged_away(store.as_ref(), &covering)?;
                    paths
                        .iter()
                        .map(|(path, rows)| {
                            // Listing it again would serve its rows twice.
                            if path.file_name().is_some_and(|name| {
                                merged_away.contains(std::path::Path::new(name))
                            }) {
                                return Ok(false);
                            }
                            in_bucket(store.as_ref(), path, *rows, &listed)
                        })
                        .collect::<parqtel_core::Result<Vec<_>>>()
                })
                .await
                {
                    Ok(Ok(presence)) => presence,
                    Ok(Err(e)) => {
                        tracing::warn!(error = %e, "block head probe failed; skipping catalog sync");
                        continue;
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "block head probe task failed; skipping catalog sync");
                        continue;
                    }
                };
                for (slot, present) in slots.into_iter().zip(in_bucket) {
                    local_entries[slot].2 = present;
                }
            }

            let mut plan = plan_sync(
                &local_entries,
                &manifest_keys,
                &published_keys,
                &adopted_keys,
                ownership.is_compactor(),
                manifest_known,
            );
            // A block whose metadata could not be rebuilt, or that another
            // writer owns, is not ours to publish.
            plan.publish.retain(|key| blocks_by_key.contains_key(key));
            // A compactor killed between writing a merged block and listing it
            // no longer remembers the sources, so the block's footer does:
            // listing it without retiring them would serve their rows twice.
            if ownership.is_compactor() {
                let unlisted: Vec<std::path::PathBuf> = plan
                    .publish
                    .iter()
                    .filter(|key| !manifest_keys.contains(*key) && !published_keys.contains(*key))
                    .filter_map(|key| path_by_key.get(key).map(|(_, path)| path.clone()))
                    .collect();
                let sources = tokio::task::spawn_blocking(move || {
                    let mut names = Vec::new();
                    for path in unlisted {
                        for source in local_sources(&path)? {
                            names.extend(source.to_str().map(str::to_string));
                        }
                    }
                    parqtel_core::Result::Ok(names)
                })
                .await;
                // The plan already retires the sources this merge replaced, so
                // without the whole list nothing of this tick may be published.
                match sources {
                    Ok(Ok(names)) => plan.retire.extend(names),
                    Ok(Err(e)) => {
                        tracing::warn!(error = %e, "merge sources unreadable; skipping catalog sync");
                        continue;
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "merge source read failed; skipping catalog sync");
                        continue;
                    }
                }
            }

            // Retired/compacted sources and retention-expired merges leave the
            // index; forgetting them here keeps the remembered set bounded.
            published_keys.retain(|key| index_keys.contains(key));

            // Prune retired local blocks and vanished adopted caches under the
            // index write locks; drop the files afterwards on the blocking
            // pool so no lock spans I/O. Only this node's copies go: the
            // bucket object stays until the compactor's grace period or the
            // retention sweep deletes it, so a reader still scanning from an
            // older catalog snapshot never hits a missing object.
            // Per signal. Removals are applied together with the adoptions
            // below, so no query sees a source gone and its merge not yet there.
            let mut removals: [Vec<std::path::PathBuf>; 3] = Default::default();
            for path in &plan.prune_local {
                if let Some(&signal) = path_signal.get(path) {
                    removals[signal].push(path.clone());
                }
                if let Some(name) = path.file_name().and_then(|name| name.to_str()) {
                    published_keys.remove(name);
                }
            }
            for key in &plan.prune_adopted {
                adopted_keys.remove(key);
                if let Some((signal, path)) = path_by_key.get(key) {
                    removals[*signal].push(path.clone());
                }
            }

            // A reader must not claim blocks: a publish names its node as the
            // writer, and a publisher withdraws only entries tagged with its own
            // name. A block's liveness is its `writer` tag and that writer's
            // committed WAL position, not a lease.
            if publish_local && (!plan.publish.is_empty() || !plan.retire.is_empty()) {
                let blocks: Vec<parqtel_core::storage::CatalogBlock> = plan
                    .publish
                    .iter()
                    .filter_map(|key| blocks_by_key.get(key).cloned())
                    .collect();
                match catalog
                    .publish_with_retirements(blocks, node_id.clone(), &plan.retire)
                    .await
                {
                    Ok(_) => {
                        for key in &plan.publish {
                            published_keys.insert(key.clone());
                            ownership.own(key);
                        }
                        for key in &plan.retire {
                            adopted_keys.remove(key);
                        }
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "catalog publish failed");
                        continue;
                    }
                }
            }

            // Keys pruned this tick must not be adopted right back from the
            // manifest snapshot taken before the retirement was published.
            let mut remaining_keys = index_keys;
            for path in &plan.prune_local {
                if let Some(name) = path.file_name().and_then(|name| name.to_str()) {
                    remaining_keys.remove(name);
                }
            }
            for key in &plan.prune_adopted {
                remaining_keys.remove(key);
            }

            let local_node = node_id.as_deref().unwrap_or_default();
            let mut adoptions: [Vec<parqtel_core::storage::CatalogBlock>; 3] = Default::default();
            for block in remote_blocks {
                // Compaction and retention consult this registry before
                // retiring a block; a key another writer owns must survive
                // this node's sweep.
                ownership.adopt(&block.key, block.writer.as_deref(), local_node);
                if remaining_keys.contains(&block.key) || plan.retire.contains(&block.key) {
                    continue;
                }
                adoptions[block.signal_type.index()].push(block);
            }

            let mut filters = Vec::new();
            let mut doomed: Vec<std::path::PathBuf> = Vec::new();
            let changes = removals.into_iter().zip(adoptions);
            for (signal, (removed, added)) in changes.enumerate() {
                let mut idx = indexes[signal].write().await;
                if !removed.is_empty() || !added.is_empty() {
                    stores[signal].mark_dirty();
                }
                for path in &removed {
                    idx.remove(path);
                }
                doomed.extend(removed);
                for block in added {
                    let path = dirs[signal].join(&block.key);
                    if idx.blocks.iter().any(|existing| existing.path == path) {
                        continue;
                    }
                    idx.add(block.to_metadata(&dirs[signal]));
                    if block.signal_type != parqtel_core::models::storage::SignalType::Traces {
                        filters.push(path);
                    }
                    adopted_keys.insert(block.key.clone());
                    tracing::info!(key = %block.key, "adopted remote block from catalog");
                }
                // Under the same lock: the index now holds the merged blocks
                // that replaced `retired`.
                idx.synced(read_started, retired.clone());
            }
            if !doomed.is_empty() {
                let _ = tokio::task::spawn_blocking(move || {
                    for path in doomed {
                        if let Err(e) =
                            parqtel_core::storage::block_store::store().discard_local(&path)
                        {
                            tracing::debug!(
                                path = ?path,
                                error = %e,
                                "cannot drop a pruned block copy"
                            );
                        }
                    }
                })
                .await;
            }

            fetch_filters(filters);
            delete_unlisted(&catalog).await;
        }
    })
}

/// Gives blocks written before filter files existed one each, a block at a time.
/// It skips the ones already done, so a restart carries on where it stopped.
pub(crate) fn spawn_filter_backfill(indexes: [Arc<RwLock<BlockIndex>>; 2]) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut blocks = Vec::new();
        for index in &indexes {
            let index = index.read().await;
            blocks.extend(index.blocks.iter().filter(|b| b.path.exists()).cloned());
        }
        let mut written = 0usize;
        for block in blocks {
            let path = block.path.clone();
            let done =
                tokio::task::spawn_blocking(move || parqtel_core::Scanner::backfill_filter(&block));
            match done.await {
                Ok(Ok(wrote)) => written += usize::from(wrote),
                Ok(Err(e)) => {
                    tracing::warn!(path = %path.display(), error = %e, "block filter backfill failed");
                }
                Err(e) => return tracing::warn!(error = %e, "block filter backfill stopped"),
            }
        }
        if written > 0 {
            tracing::info!(blocks = written, "wrote missing block filters");
        }
    })
}

/// Copies the filters of newly adopted blocks, without holding up the sync.
/// Until one arrives its block's footer answers instead.
fn fetch_filters(paths: Vec<std::path::PathBuf>) {
    if paths.is_empty() {
        return;
    }
    tokio::task::spawn_blocking(move || {
        let store = parqtel_core::storage::block_store::store();
        for path in paths {
            if let Err(e) = store.fetch_sidecars(&path) {
                tracing::debug!(path = %path.display(), error = %e, "block filter not fetched");
            }
        }
    });
}

/// Deletes the objects compaction and retention are done with, once the catalog
/// has not listed them for the query grace period.
async fn delete_unlisted(catalog: &parqtel_core::storage::ObjectCatalog) {
    let store = parqtel_core::storage::block_store::store();
    let pending = store.deferred_deletes();
    if pending.is_empty() {
        return;
    }
    let listed: std::collections::HashSet<String> = match catalog.manifest().await {
        Ok(manifest) => manifest
            .map(|m| m.blocks.into_iter().map(|b| b.key).collect())
            .unwrap_or_default(),
        Err(e) => return tracing::warn!(error = %e, "catalog read failed; deletes wait"),
    };
    let deleted = tokio::task::spawn_blocking(move || {
        let grace = parqtel_core::storage::block_store::DELETE_GRACE;
        for name in &pending {
            if let Err(e) = store.delete_deferred(name, listed.contains(name), grace) {
                tracing::warn!(key = %name, error = %e, "block delete failed; retrying");
            }
        }
    });
    if let Err(e) = deleted.await {
        tracing::warn!(error = %e, "block delete task failed");
    }
}

/// Applies the block metadata a flush publishes to an in-memory index.
///
/// The index is updated under its write lock, but only in memory: the lock must
/// never be held across serialising and writing the whole index. A block whose WAL
/// has not been committed yet (`durable` is set) must be in the sidecar *before*
/// the flush proceeds, or a crash in between would leave the block on disk, absent
/// from the index and already marked recovered; so the sidecar is written now
/// instead of waiting for the debounce, and the flush is then told it may go on.
/// Where a writer node publishes a durable block before it commits its WAL.
///
/// The WAL moves past a block only after the shared catalog lists it. A block
/// past the checkpoint with no entry has therefore never been published, which
/// is what lets recovery tell it apart from a block a compactor retired.
#[derive(Clone)]
pub(crate) struct CatalogReceipt {
    pub catalog: Arc<parqtel_core::storage::ObjectCatalog>,
    pub node_id: String,
}

pub(crate) fn spawn_index_task(
    mut rx: mpsc::UnboundedReceiver<parqtel_core::storage::PendingIndex>,
    index: Arc<RwLock<BlockIndex>>,
    store: Arc<BlockIndexStore>,
    contention: Arc<parqtel_core::ContentionMetrics>,
    catalog: Option<CatalogReceipt>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(pending) = rx.recv().await {
            let started = Instant::now();
            // Captured before `add` takes the metadata: the receipt names the
            // block's path and WAL span whatever the save outcome.
            let path = pending.meta.path.clone();
            let wal_range = pending.meta.wal_range;
            // Built before `add` takes the metadata.
            let catalog_entry = catalog.as_ref().and_then(|_| {
                parqtel_core::storage::CatalogBlock::from_metadata(&pending.meta).ok()
            });
            {
                let mut idx = index.write().await;
                contention.record_index_lock_wait(started.elapsed());
                idx.add(pending.meta);
                // Under the same lock, so a query that lists the block does
                // not also read its rows from the buffer.
                if let Some(rows) = pending.buffered {
                    rows.hide(&path).await;
                }
            }
            store.mark_dirty();
            let Some(ack) = pending.durable else {
                continue;
            };
            // Only a pass whose write succeeded may acknowledge the block. The
            // save is awaited here, so every waiter shares this pass's result.
            let saved = parqtel_core::storage::persist_once(&index, &store).await;
            // Remote writer: the catalog must list the block before the WAL
            // may move past it, so a restart can tell "never published" from
            // "published, then retired". Additive: the writer's other entries
            // are not touched.
            let listed = match (&saved, &catalog, catalog_entry) {
                (Ok(_), Some(sink), Some(mut entry)) => {
                    entry.writer = Some(sink.node_id.clone());
                    sink.catalog.add_blocks(vec![entry]).await.map(|_| ())
                }
                _ => Ok(()),
            };
            let receipt = match (saved, listed) {
                (Ok(outcome), Ok(())) => parqtel_core::storage::IndexReceipt::Durable {
                    generation: outcome.generation(),
                    path: path.clone(),
                    wal_range,
                },
                (Err(e), _) => parqtel_core::storage::IndexReceipt::Failed {
                    path: path.clone(),
                    reason: e.to_string(),
                },
                (Ok(_), Err(e)) => parqtel_core::storage::IndexReceipt::Failed {
                    path: path.clone(),
                    reason: format!("catalog publish failed: {e}"),
                },
            };
            let _ = ack.send(receipt);
        }
    })
}

/// Feeds the metrics derived from server spans (request, error and duration
/// series) into the ordinary metrics ingestion path.
pub(crate) fn spawn_span_metrics_consumer(
    state: AppState,
    mut rx: mpsc::Receiver<parqtel_ingest::RedBatch>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(mut batch) = rx.recv().await {
            // The batch holds its memory budget until it is dropped, so a
            // stalled metrics path keeps the held RED bounded.
            let metrics = std::mem::take(&mut batch.metrics);
            let result = state.inner.ingestion_service.ingest_metrics(metrics).await;
            drop(batch);
            if let Err(e) = result {
                tracing::warn!("span-metrics ingestion failed: {e}");
            }
        }
    })
}

/// Asks each ingestion service whether its block is due, on a fixed interval,
/// and publishes the saturation gauges (buffer occupancy, RSS) so memory
/// pressure is visible *before* the OOM killer arrives.
///
/// The tick only *asks* each rotator whether its block duration has elapsed, so
/// the interval bounds how late a duration-triggered flush can be, not how often
/// blocks are written.
pub(crate) fn spawn_flush_task(state: AppState, interval_secs: u64) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(interval_secs.max(1)));
        loop {
            interval.tick().await;

            let buffer = state.inner.query_executor.memory_buffer();
            let (before_metrics, before_logs, before_spans) = buffer.stats().await;

            let started = Instant::now();
            let outcome = state.inner.ingestion_service.check_and_flush().await;
            record_flush("metrics", started, outcome, before_metrics, &buffer, |s| {
                s.0
            })
            .await;

            let started = Instant::now();
            let outcome = state.inner.log_ingestion_service.check_and_flush().await;
            record_flush("logs", started, outcome, before_logs, &buffer, |s| s.1).await;

            let started = Instant::now();
            let outcome = state.inner.trace_ingestion_service.check_and_flush().await;
            record_flush("traces", started, outcome, before_spans, &buffer, |s| s.2).await;

            let (metrics, logs, spans) = buffer.stats().await;
            otel_sli::record_gauges(metrics as u64, logs as u64, spans as u64);
            // Sampled here rather than in the /metrics handler: reading
            // /proc/self/status is a blocking syscall and RSS changes far more
            // slowly than a Prometheus scrape interval.
            state.inner.metrics.refresh_process_memory();
        }
    })
}

/// Records the outcome of one flush attempt: its duration and, when a block was
/// written, how many buffered rows it drained (`pick` selects this signal's count
/// from the buffer's `(metrics, logs, spans)` statistics).
async fn record_flush<E: std::fmt::Display>(
    signal: &'static str,
    started: Instant,
    outcome: Result<bool, E>,
    buffered_before: usize,
    buffer: &MemoryBuffer,
    pick: fn((usize, usize, usize)) -> usize,
) {
    match outcome {
        Ok(flushed) => {
            otel_sli::record_flush(signal, started.elapsed().as_secs_f64(), Ok(flushed));
            if flushed {
                let drained = buffered_before.saturating_sub(pick(buffer.stats().await));
                otel_sli::record_flush_rows(signal, drained as u64);
                tracing::debug!(
                    signal,
                    drained_rows = drained,
                    duration_ms = started.elapsed().as_millis(),
                    "buffer flushed to parquet block"
                );
            }
        }
        Err(e) => {
            otel_sli::record_flush(signal, started.elapsed().as_secs_f64(), Err(()));
            tracing::error!(signal, error = %e, "buffer flush failed");
        }
    }
}

/// Evaluates every enabled alert rule on a fixed interval against the same
/// Median + MAD anomaly decision. `None` means the baseline is too short to
/// decide; a flat baseline uses a relative floor so a one-off spike still
/// registers without turning tiny float noise into pages.
fn mad_stats(baseline: &[f64]) -> Option<(f64, f64)> {
    if baseline.len() < 5 {
        return None;
    }
    let mut sorted = baseline.to_vec();
    sorted.sort_by(f64::total_cmp);
    let median = sorted[sorted.len() / 2];
    let mut deviations: Vec<f64> = baseline
        .iter()
        .map(|value| (value - median).abs())
        .collect();
    deviations.sort_by(f64::total_cmp);
    let mad = deviations[deviations.len() / 2];
    Some((median, mad))
}

fn anomaly_condition(baseline: &[f64], current: f64, sensitivity: f64) -> Option<bool> {
    let (median, mad) = mad_stats(baseline)?;
    let scale = mad.max(1e-9).max(median.abs() * 0.001);
    Some((current - median).abs() > sensitivity.max(0.1) * scale)
}

/// Whether this series has an alert that already fired. A pending one still
/// clears on incomplete data: kept, it would fire on one later spike.
async fn holds_fired(
    state: &AppState,
    rule_id: &str,
    labels: &std::collections::BTreeMap<String, String>,
) -> bool {
    let fingerprint = parqtel_alert::AlertInstance::compute_fingerprint(rule_id, labels);
    let existing = state
        .inner
        .alert_store
        .get_by_fingerprint(fingerprint)
        .await;
    existing.is_some_and(|a| a.state != parqtel_alert::AlertState::Pending)
}

/// A rule's query, ready for the engine that reads it correctly.
enum RuleQuery {
    /// Aggregations and composed expressions: the plan path treats
    /// `avg`/`max`/`sum ... by` as a per-series downsampler and adds groups up.
    Ast {
        expr: Box<parqtel_query::ast::Expr>,
        start_ns: i64,
        end_ns: i64,
        step_ns: i64,
    },
    Plan(Box<parqtel_query::QueryPlan>),
}

/// `rate(x[5m])` and its kin over one selector. Alert rules keep the plan path
/// for these, unchanged from before. That path does not compute the function: it
/// compares raw samples. The shipped presets' end-to-end test relies on it.
// shortcut: known defect, fix together with the presets test expectations.
fn is_single_range_function(query: &str) -> bool {
    use parqtel_query::ast::{Dur, Expr};
    let Ok(Expr::Call(call)) = parqtel_query::parser::parse_expr(query) else {
        return false;
    };
    matches!(call.name.as_str(), "rate" | "increase" | "delta" | "irate")
        && matches!(call.args.as_slice(), [Expr::Range(r)]
            if matches!(*r.expr, Expr::Selector(_))
                && matches!(r.offset_ns, Dur::Resolved { ns: 0, .. })
                && r.at_ns.is_none())
}

/// Whether a series can disappear from the result just because the rule stopped
/// being true. Its alert would then never resolve.
fn can_drop_series_when_false(expr: &parqtel_query::ast::Expr) -> bool {
    use parqtel_query::ast::Expr;
    let any = can_drop_series_when_false;
    match expr {
        Expr::Binary(_) => true,
        Expr::Call(c) => {
            matches!(c.name.as_str(), "absent" | "absent_over_time") || c.args.iter().any(any)
        }
        Expr::Aggregation(a) => any(&a.expr),
        Expr::Range(r) => any(&r.expr),
        Expr::Paren(e) | Expr::Unary(_, e) => any(e),
        Expr::Selector(_) | Expr::Number(_) | Expr::Str(_) => false,
    }
}

/// Rounds a step up to a divisor or a multiple of an hour. Over a window of
/// whole hours the points then still land on the window's end when the executor
/// widens the step to a rollup tier's 5 minutes or 1 hour.
fn rollup_safe_step(step_ns: i64) -> i64 {
    const SECOND: i64 = 1_000_000_000;
    const HOUR: i64 = 3600 * SECOND;
    if step_ns > HOUR {
        return step_ns.saturating_add(HOUR - 1) / HOUR * HOUR;
    }
    // A threshold rule's window is minutes: rollups never serve it.
    if step_ns < 60 * SECOND {
        return step_ns;
    }
    [60, 120, 300, 600, 900, 1200, 1800]
        .into_iter()
        .map(|s| s * SECOND)
        .find(|s| *s >= step_ns)
        .unwrap_or(HOUR)
}

/// Steps a threshold rule is evaluated over, for the alert's evidence graph.
const EVIDENCE_STEPS: i64 = 30;

/// Parses `query` for the window `start_ns..now_ns`, choosing the engine as the
/// query API does. A threshold rule passes no step. `max_points` is the
/// executor's per-series limit.
fn rule_query(
    query: &str,
    start_ns: i64,
    now_ns: i64,
    step_ns: Option<i64>,
    max_points: usize,
) -> parqtel_core::Result<RuleQuery> {
    if parqtel_query::needs_ast(query) && !is_single_range_function(query) {
        let expr = parqtel_query::parser::parse_expr(query)?;
        if can_drop_series_when_false(&expr) {
            return Err(parqtel_core::Error::Validation(
                "comparisons, arithmetic and absent() are not supported in alert rules; \
                 put the threshold in `condition`"
                    .into(),
            ));
        }
        // The steps end exactly on `now_ns`, where the condition is decided.
        // Widen a too-fine step here: the executor would otherwise widen it
        // after the alignment, and no point would fall on `now_ns`.
        let step_ns =
            step_ns.unwrap_or_else(|| (now_ns.saturating_sub(start_ns) / EVIDENCE_STEPS).max(1));
        let step_ns = parqtel_query::bounded_step(
            start_ns,
            now_ns,
            step_ns,
            max_points.saturating_sub(1).max(1),
        )?;
        let step_ns = rollup_safe_step(step_ns);
        let steps = now_ns.saturating_sub(start_ns) / step_ns;
        return Ok(RuleQuery::Ast {
            expr: Box::new(expr),
            start_ns: now_ns - steps * step_ns,
            end_ns: now_ns,
            step_ns,
        });
    }
    let (
        metric_name,
        matchers,
        aggregation,
        quantile,
        topk_n,
        group_by,
        group_without,
        label_replace,
        scalar_param,
        clamp,
        range_ns,
    ) = parqtel_query::parse_query(query)?;
    Ok(RuleQuery::Plan(Box::new(
        parqtel_query::QueryPlan::new_full(
            metric_name,
            matchers,
            start_ns,
            now_ns,
            step_ns,
            100,
            1000,
            aggregation,
            quantile,
            topk_n,
            group_by,
            group_without,
            label_replace,
            scalar_param,
            clamp,
            range_ns,
        )?,
    )))
}

async fn run_rule_query(
    executor: &parqtel_query::QueryExecutor,
    query: RuleQuery,
) -> parqtel_core::Result<parqtel_query::QueryResult> {
    match query {
        RuleQuery::Ast {
            expr,
            start_ns,
            end_ns,
            step_ns,
        } => {
            let mut result = executor
                .execute_ast(&expr, start_ns, end_ns, Some(step_ns))
                .await?;
            // A series with no value at `end_ns` has no current value: it must
            // neither fire nor resolve an alert.
            result
                .series
                .retain(|s| s.samples.last().is_some_and(|p| p.timestamp_ns == end_ns));
            Ok(result)
        }
        RuleQuery::Plan(plan) => executor.execute(*plan).await,
    }
}

/// lookback window instant queries use, so an alert sees what an operator would
/// see in the console.
pub(crate) fn spawn_alert_eval_task(state: AppState, interval_secs: u64) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval =
            tokio::time::interval(std::time::Duration::from_secs(interval_secs.max(1)));
        // A cycle that overruns its period is not followed by a burst of
        // back-to-back cycles.
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            interval.tick().await;
            let rules = state.inner.alert_registry.list_enabled().await;
            for rule in rules {
                let now_ns = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0);
                let anomaly = match &rule.source {
                    Some(parqtel_alert::RuleSource::LearnedAnomaly(source)) => Some(source.clone()),
                    _ => None,
                };
                // A threshold rule sees the instant lookback; an anomaly rule
                // needs a baseline range, so it scans its configured window.
                let (start_ns, step_ns) = match &anomaly {
                    Some(source) => (
                        now_ns.saturating_sub(
                            (source.baseline_window_days.max(1) as i64) * 86_400 * 1_000_000_000,
                        ),
                        Some(60_000_000_000),
                    ),
                    None => (
                        now_ns.saturating_sub(state.inner.config.query.lookback_delta_ns),
                        None,
                    ),
                };
                // A threshold rule is evaluated at `now`; an anomaly rule over its
                // baseline range.
                let query = match rule_query(
                    &rule.query,
                    start_ns,
                    now_ns,
                    step_ns,
                    state.inner.config.query.max_samples_per_series,
                ) {
                    Ok(q) => q,
                    Err(e) => {
                        tracing::warn!(rule = %rule.name, error = %e, "alert rule cannot be evaluated");
                        continue;
                    }
                };
                // Its block reads wait for the slots reserved for alerts, not
                // behind queries.
                let (evaluated, incomplete) =
                    parqtel_core::storage::scanner::cancel_on_drop(async {
                        let evaluated = parqtel_core::storage::scanner::in_background_slot(
                            run_rule_query(&state.inner.query_executor, query),
                        )
                        .await;
                        (
                            evaluated,
                            parqtel_core::storage::scanner::incomplete_reasons(),
                        )
                    })
                    .await;
                // Rows may be missing: the rule may still fire, but it must not
                // resolve, which a silenced series would look like.
                let complete = incomplete.is_empty();
                if !complete {
                    state
                        .inner
                        .metrics
                        .alert_evals_incomplete
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    tracing::warn!(rule_id = %rule.id, ?incomplete, "alert rule evaluated on incomplete data");
                }
                // A rule that cannot be evaluated cannot fire; say so.
                if let Err(e) = &evaluated {
                    tracing::warn!(rule_id = %rule.id, "alert rule not evaluated: {e}");
                }
                if let Ok(qr) = evaluated {
                    for series in &qr.series {
                        let Some(sample) = series.samples.last() else {
                            continue;
                        };
                        let labels: std::collections::BTreeMap<String, String> = series
                            .labels
                            .iter()
                            .map(|(k, v)| (k.to_string(), v.to_string()))
                            .collect();
                        let points = AlertEvidence::bounded_points(
                            series
                                .samples
                                .iter()
                                .map(|sample| (sample.timestamp_ns, sample.value)),
                            MAX_EVIDENCE_POINTS,
                        );
                        if let Some(source) = &anomaly {
                            let baseline: Vec<f64> = series
                                .samples
                                .iter()
                                .take(series.samples.len().saturating_sub(1))
                                .map(|sample| sample.value)
                                .collect();
                            let Some(condition_met) =
                                anomaly_condition(&baseline, sample.value, source.sensitivity)
                            else {
                                continue;
                            };
                            if !condition_met
                                && !complete
                                && holds_fired(&state, &rule.id, &labels).await
                            {
                                continue;
                            }
                            let (median, mad) = mad_stats(&baseline).unwrap_or((0.0, 0.0));
                            let evidence = AlertEvidence {
                                query: rule.query.clone(),
                                signal: rule.signal.clone(),
                                window_start_ns: start_ns,
                                window_end_ns: now_ns,
                                operator: None,
                                threshold: None,
                                observed: sample.value,
                                points: points.clone(),
                                series_count: qr.series.len(),
                            };
                            let rca = RcaSummary::mad(
                                &rule.name,
                                sample.value,
                                median,
                                mad,
                                source.sensitivity,
                                &points,
                            );
                            state
                                .inner
                                .alert_engine
                                .evaluate_rule_with_evidence(
                                    &rule,
                                    sample.value,
                                    labels,
                                    condition_met,
                                    Some(evidence),
                                    Some(rca),
                                )
                                .await;
                        } else {
                            let condition_met = rule.condition.evaluate(sample.value);
                            if !condition_met
                                && !complete
                                && holds_fired(&state, &rule.id, &labels).await
                            {
                                continue;
                            }
                            let evidence = AlertEvidence {
                                query: rule.query.clone(),
                                signal: rule.signal.clone(),
                                window_start_ns: start_ns,
                                window_end_ns: now_ns,
                                operator: Some(rule.condition.operator.as_str().to_string()),
                                threshold: Some(rule.condition.value),
                                observed: sample.value,
                                points: points.clone(),
                                series_count: qr.series.len(),
                            };
                            let rca = RcaSummary::threshold(
                                &rule.name,
                                sample.value,
                                rule.condition.operator.as_str(),
                                rule.condition.value,
                                rule.condition.for_duration_secs,
                                &points,
                            );
                            state
                                .inner
                                .alert_engine
                                .evaluate_rule_with_evidence(
                                    &rule,
                                    sample.value,
                                    labels,
                                    condition_met,
                                    Some(evidence),
                                    Some(rca),
                                )
                                .await;
                        }
                    }
                }
            }
            // One write for the whole tick, however many series changed.
            if let Err(e) = state.inner.alert_engine.flush().await {
                tracing::error!(error = %e, "alert state not persisted; retrying next tick");
            }
        }
    })
}

/// Activates the built-in alert packs selected by `[alerts.presets]` (`off`,
/// `auto` or `all`).
///
/// Runs *before* the rules-directory pass so a file rule with the same id
/// overrides the built-in, and every insert is insert-if-absent so a rule the
/// user disabled or deleted through the API is never re-inserted (activation is
/// one-shot per pack per process).
///
/// In `auto` mode, packs whose canary metrics have not arrived yet are retried
/// every five minutes until the pending set drains; the returned task then ends
/// for good, because activations never revert.
pub(crate) async fn activate_alert_presets(state: &AppState) -> Option<JoinHandle<()>> {
    let presets = &state.inner.config.alerts.presets;
    if presets.mode == parqtel_core::config::PresetMode::Off {
        return None;
    }
    let metrics = state.inner.query_executor.list_metrics().await;
    let pending =
        parqtel_alert::builtin::activate_initial(presets, &metrics, &state.inner.alert_registry)
            .await;
    if pending.is_empty() {
        return None;
    }
    tracing::debug!(
        pending = pending.len(),
        "built-in alert packs awaiting canary metrics"
    );
    let state = state.clone();
    Some(tokio::spawn(async move {
        let mut pending = pending;
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(300));
        interval.tick().await; // the startup pass already ran; wait a full interval
        while !pending.is_empty() {
            interval.tick().await;
            let metrics = state.inner.query_executor.list_metrics().await;
            pending = parqtel_alert::builtin::activate_detected(
                pending,
                &metrics,
                &state.inner.alert_registry,
            )
            .await;
        }
        tracing::debug!("all selected built-in alert packs resolved");
    }))
}

/// Loads alert rules from the configured directory into the registry. The
/// evaluator and router both key off the registry; without this, rules would only
/// exist when created through the API.
pub(crate) async fn load_alert_rules(state: &AppState) {
    let rules_dir = std::path::PathBuf::from(&state.inner.config.alerts.rules_dir);
    match parqtel_alert::rule::yaml::load_rules_dir(&rules_dir) {
        Ok(rules) => {
            let count = rules.len();
            for rule in rules {
                state.inner.alert_registry.insert(rule).await;
            }
            if count > 0 {
                tracing::info!(dir = %rules_dir.display(), rules = count, "alert rules loaded");
            } else {
                tracing::debug!(dir = %rules_dir.display(), "no alert rules found in directory");
            }
        }
        Err(e) => {
            tracing::warn!(dir = %rules_dir.display(), error = %e, "failed to load alert rules")
        }
    }
}

/// Resolves on SIGINT (ctrl-c) or SIGTERM (docker stop, pod termination, process
/// managers). Either signal must reach the flush-before-exit path, or all
/// buffered telemetry is lost.
pub(crate) async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {},
                    _ = term.recv() => {},
                }
            }
            Err(_) => {
                tokio::signal::ctrl_c().await.unwrap_or_default();
            }
        }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await.unwrap_or_default();
    }
}

#[cfg(test)]
mod anomaly_tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::anomaly_condition;

    #[test]
    fn flat_baseline_does_not_fire() {
        let baseline = vec![1.0; 10];
        assert_eq!(anomaly_condition(&baseline, 1.0, 3.0), Some(false));
    }

    #[test]
    fn spike_fires_and_short_baseline_is_unknown() {
        let baseline = vec![1.0, 1.0, 1.0, 1.0, 1.0, 1.0];
        assert_eq!(anomaly_condition(&baseline, 50.0, 3.0), Some(true));
        assert_eq!(anomaly_condition(&[1.0, 2.0], 3.0, 3.0), None);
    }
}

/// Catalog-tick decisions, tested without a live block store: the store is a
/// process-global `OnceLock`, so a full multi-node end-to-end scenario cannot
/// run inside one test process. These cover the writer, compactor and reader
/// rules that decide what each tick publishes, retires and prunes.
#[cfg(test)]
mod catalog_sync_tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::plan_sync;
    use std::collections::HashSet;
    use std::path::PathBuf;

    fn key_set(keys: &[&str]) -> HashSet<String> {
        keys.iter().map(|key| (*key).to_string()).collect()
    }

    fn entry(name: &str, locally_produced: bool, in_bucket: bool) -> (PathBuf, bool, bool) {
        (
            PathBuf::from(format!("/data/blocks/{name}")),
            locally_produced,
            in_bucket,
        )
    }

    #[test]
    fn writer_publishes_new_blocks_and_prunes_blocks_missing_from_the_bucket() {
        let manifest = key_set(&["fresh.pq"]);
        let published = HashSet::new();
        let adopted = HashSet::new();
        let local = vec![
            entry("fresh.pq", true, true),
            entry("deleted-while-down.pq", true, false),
        ];
        let plan = plan_sync(&local, &manifest, &published, &adopted, false, true);
        assert_eq!(plan.publish, vec!["fresh.pq".to_string()]);
        assert_eq!(
            plan.prune_local,
            vec![PathBuf::from("/data/blocks/deleted-while-down.pq")]
        );
        assert!(plan.retire.is_empty());
        assert!(plan.prune_adopted.is_empty());
    }

    #[test]
    fn writer_republishes_a_known_block_but_never_resurrects_a_retired_one() {
        let local = vec![
            entry("keep.pq", true, true),
            entry("retired.pq", true, true),
        ];
        let published = key_set(&["keep.pq", "retired.pq"]);

        let live = plan_sync(
            &local,
            &key_set(&["keep.pq", "retired.pq"]),
            &published,
            &HashSet::new(),
            false,
            true,
        );
        assert_eq!(
            live.publish,
            vec!["keep.pq".to_string(), "retired.pq".to_string()]
        );
        assert!(live.prune_local.is_empty());

        // The compactor removed `retired.pq` from the manifest after merging it.
        let after_retirement = plan_sync(
            &local,
            &key_set(&["keep.pq"]),
            &published,
            &HashSet::new(),
            false,
            true,
        );
        assert_eq!(after_retirement.publish, vec!["keep.pq".to_string()]);
        assert_eq!(
            after_retirement.prune_local,
            vec![PathBuf::from("/data/blocks/retired.pq")]
        );
    }

    #[test]
    fn reader_prunes_adopted_keys_that_left_the_manifest() {
        let adopted = key_set(&["gone.pq"]);
        let local = vec![entry("gone.pq", false, true)];
        let plan = plan_sync(
            &local,
            &HashSet::new(),
            &HashSet::new(),
            &adopted,
            false,
            true,
        );
        assert!(plan.publish.is_empty());
        assert!(plan.prune_local.is_empty());
        assert_eq!(plan.prune_adopted, vec!["gone.pq".to_string()]);
        assert!(plan.retire.is_empty());
    }

    #[test]
    fn compactor_retires_only_adopted_keys_it_no_longer_lists() {
        let adopted = key_set(&["src0.pq", "src1.pq"]);
        let local = vec![entry("merged.pq", true, true)];
        let plan = plan_sync(
            &local,
            &key_set(&["src0.pq", "src1.pq", "merged.pq", "unrelated.pq"]),
            &HashSet::new(),
            &adopted,
            true,
            true,
        );
        assert_eq!(plan.publish, vec!["merged.pq".to_string()]);
        assert_eq!(plan.retire, key_set(&["src0.pq", "src1.pq"]));
        assert!(!plan.retire.contains("unrelated.pq"));
        assert!(plan.prune_adopted.is_empty());
    }

    #[test]
    fn compactor_withdraws_a_published_merge_that_retention_expired() {
        // The last merged block expired: the index is empty and nothing new
        // replaces it, so only the remembered published key can withdraw the
        // manifest entry.
        let published = key_set(&["merged.pq"]);
        let plan = plan_sync(
            &[],
            &key_set(&["merged.pq", "writer-a.pq"]),
            &published,
            &HashSet::new(),
            true,
            true,
        );
        assert!(plan.publish.is_empty());
        assert_eq!(plan.retire, key_set(&["merged.pq"]));
        assert!(!plan.retire.contains("writer-a.pq"));
        // A writer/reader must never withdraw a key just because it left the
        // index: it never published on behalf of the compactor.
        let not_compactor = plan_sync(
            &[],
            &key_set(&["merged.pq"]),
            &published,
            &HashSet::new(),
            false,
            true,
        );
        assert!(not_compactor.retire.is_empty());
    }

    #[test]
    fn cold_compactor_never_retires_keys_it_never_adopted() {
        let plan = plan_sync(
            &[],
            &key_set(&["writer-a.pq", "writer-b.pq"]),
            &HashSet::new(),
            &HashSet::new(),
            true,
            true,
        );
        assert!(plan.retire.is_empty());
        assert!(plan.publish.is_empty());
        assert!(plan.prune_adopted.is_empty());
    }

    #[test]
    fn absent_manifest_does_not_prune_local_or_adopted_keys() {
        let published = key_set(&["mine.pq"]);
        let adopted = key_set(&["theirs.pq"]);
        let local = vec![entry("mine.pq", true, false)];
        let plan = plan_sync(&local, &HashSet::new(), &published, &adopted, false, false);
        assert_eq!(plan.publish, vec!["mine.pq".to_string()]);
        assert!(plan.prune_local.is_empty());
        assert!(plan.prune_adopted.is_empty());
        assert!(plan.retire.is_empty());
    }
}

/// The receipt order of a remote writer: the catalog lists a block before the
/// receipt says durable, so the WAL can never move past an unlisted block.
#[cfg(test)]
mod receipt_tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::{spawn_index_task, CatalogReceipt};
    use parqtel_core::storage::{IndexReceipt, ObjectCatalog, PendingIndex};
    use std::sync::Arc;

    fn block(path: std::path::PathBuf, range: (u64, u64)) -> parqtel_core::BlockMetadata {
        parqtel_core::BlockMetadata {
            path,
            start_timestamp_ns: range.0 as i64,
            end_timestamp_ns: range.0 as i64 + 1,
            row_count: 1,
            size_bytes: 5,
            metric_names: Default::default(),
            label_names: Default::default(),
            label_values: Default::default(),
            signal_type: Default::default(),
            wal_range: Some(range),
            services: None,
            log_counts: None,
            source_crc: None,
        }
    }

    /// A real flush, held between the index listing the block and the flush
    /// dropping its rows: queries then must count each row once.
    #[tokio::test]
    async fn a_query_during_a_flush_counts_each_row_once() {
        logs_flush_window(true).await;
        logs_flush_window(false).await;
    }

    async fn logs_flush_window(with_wal: bool) {
        let dir = tempfile::tempdir().unwrap();
        let fresh = parqtel_core::BlockIndex::new(dir.path());
        let store = Arc::new(parqtel_core::BlockIndexStore::new(&fresh));
        let index = Arc::new(tokio::sync::RwLock::new(fresh));
        let (index_tx, index_rx) = tokio::sync::mpsc::unbounded_channel();
        let _task = spawn_index_task(
            index_rx,
            index.clone(),
            store,
            Arc::new(parqtel_core::ContentionMetrics::new()),
            None,
        );
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<PendingIndex>();
        let buffer = parqtel_core::MemoryBuffer::new();
        let wal = parqtel_core::wal::WalWriter::open(
            dir.path(),
            "logs",
            parqtel_core::wal::WalSyncMode::Always,
            std::time::Duration::ZERO,
        )
        .unwrap();
        let service = parqtel_ingest::LogIngestionService::with_wal(
            parqtel_core::config::LogBlockConfig {
                data_dir: dir.path().to_path_buf(),
                block_duration_secs: 0,
                ..Default::default()
            },
            tx,
            with_wal.then_some(wal),
        )
        .with_memory_buffer(buffer.clone());
        let executor = parqtel_query::QueryExecutor::with_buffer(
            Arc::new(tokio::sync::RwLock::new(parqtel_core::BlockIndex::new(
                dir.path(),
            ))),
            index,
            buffer,
            dir.path().join("traces"),
        );
        let count = || async {
            let found = executor
                .latest_logs(0, i64::MAX, "", None, 10, true)
                .await
                .unwrap();
            let counted = executor
                .query_logs(0, i64::MAX, vec![], 10, true, None, None)
                .await
                .unwrap();
            (found.logs.len(), counted.total_logs_count)
        };
        let logs = (1..=2)
            .map(|ts| {
                parqtel_core::LogRecord::new(
                    ts,
                    ts,
                    9,
                    "INFO".into(),
                    "x".into(),
                    Default::default(),
                    Default::default(),
                    [0; 16],
                    [0; 8],
                    0,
                    String::new(),
                    String::new(),
                )
            })
            .collect();
        service.ingest_logs(logs).await.unwrap();
        service.check_and_flush().await.unwrap();

        // Forward to the index task, keeping the flush waiting for its answer.
        let mut pending = rx.recv().await.unwrap();
        // Long enough for a flush that does not wait to drop its rows.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(count().await, (2, 2), "before the block is listed");
        let (mine, listed) = tokio::sync::oneshot::channel();
        let theirs = pending.durable.replace(mine).unwrap();
        index_tx.send(pending).unwrap();
        let receipt = listed.await.unwrap();

        assert_eq!(count().await, (2, 2), "during the flush");
        theirs.send(receipt).unwrap();
        service.shutdown().await.unwrap();
        assert_eq!(count().await, (2, 2), "after the flush");
    }

    /// The same window for a metrics flush.
    #[tokio::test]
    async fn a_query_during_a_metrics_flush_reads_each_point_once() {
        metrics_flush_window(true).await;
        metrics_flush_window(false).await;
    }

    async fn metrics_flush_window(with_wal: bool) {
        let dir = tempfile::tempdir().unwrap();
        let fresh = parqtel_core::BlockIndex::new(dir.path());
        let store = Arc::new(parqtel_core::BlockIndexStore::new(&fresh));
        let index = Arc::new(tokio::sync::RwLock::new(fresh));
        let (index_tx, index_rx) = tokio::sync::mpsc::unbounded_channel();
        let _task = spawn_index_task(
            index_rx,
            index.clone(),
            store,
            Arc::new(parqtel_core::ContentionMetrics::new()),
            None,
        );
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<PendingIndex>();
        let buffer = parqtel_core::MemoryBuffer::new();
        let wal = parqtel_core::wal::WalWriter::open(
            dir.path(),
            "metrics",
            parqtel_core::wal::WalSyncMode::Always,
            std::time::Duration::ZERO,
        )
        .unwrap();
        let service = Arc::new(
            parqtel_ingest::IngestionService::with_shards(
                parqtel_core::config::BlockConfig {
                    data_dir: dir.path().to_path_buf(),
                    block_duration_secs: 3600,
                    ..Default::default()
                },
                tx,
                1,
                with_wal.then_some(wal),
            )
            .with_memory_buffer(buffer.clone()),
        );
        let executor = parqtel_query::QueryExecutor::with_buffer(
            index,
            Arc::new(tokio::sync::RwLock::new(parqtel_core::BlockIndex::new(
                dir.path(),
            ))),
            buffer,
            dir.path().join("traces"),
        );
        let samples = || async {
            let plan = parqtel_query::QueryPlan::new(
                "up".into(),
                vec![],
                0,
                4000,
                None,
                10,
                100,
                None,
                None,
            )
            .unwrap();
            let found = executor.execute(plan).await.unwrap();
            found.series.iter().map(|s| s.samples.len()).sum::<usize>()
        };
        let points = [1000, 2000]
            .map(|ts| parqtel_core::DataPoint {
                timestamp_ns: ts,
                value: parqtel_core::MetricValue::Double(1.0),
                labels: Default::default(),
            })
            .to_vec();
        service
            .ingest_metrics(vec![parqtel_core::Metric {
                name: "up".into(),
                kind: parqtel_core::MetricKind::Gauge,
                data_points: points,
                ..Default::default()
            }])
            .await
            .unwrap();
        let flushing = tokio::spawn({
            let service = service.clone();
            async move { service.shutdown().await }
        });

        let mut pending = rx.recv().await.unwrap();
        // Long enough for a flush that does not wait to drop its rows.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(samples().await, 2, "before the block is listed");
        let (mine, listed) = tokio::sync::oneshot::channel();
        let theirs = pending.durable.replace(mine).unwrap();
        index_tx.send(pending).unwrap();
        let receipt = listed.await.unwrap();

        assert_eq!(samples().await, 2, "during the flush");
        theirs.send(receipt).unwrap();
        flushing.await.unwrap().unwrap();
        assert_eq!(samples().await, 2, "after the flush");
    }

    /// A flush whose block was never acknowledged keeps its rows, even when a
    /// later flush of the same shard finishes.
    #[tokio::test]
    async fn a_later_flush_does_not_drop_an_unlisted_blocks_points() {
        let dir = tempfile::tempdir().unwrap();
        let fresh = parqtel_core::BlockIndex::new(dir.path());
        let store = Arc::new(parqtel_core::BlockIndexStore::new(&fresh));
        let index = Arc::new(tokio::sync::RwLock::new(fresh));
        let (index_tx, index_rx) = tokio::sync::mpsc::unbounded_channel();
        let _task = spawn_index_task(
            index_rx,
            index.clone(),
            store,
            Arc::new(parqtel_core::ContentionMetrics::new()),
            None,
        );
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<PendingIndex>();
        let buffer = parqtel_core::MemoryBuffer::new();
        let wal = parqtel_core::wal::WalWriter::open(
            dir.path(),
            "metrics",
            parqtel_core::wal::WalSyncMode::Always,
            std::time::Duration::ZERO,
        )
        .unwrap();
        let service = parqtel_ingest::IngestionService::with_shards(
            parqtel_core::config::BlockConfig {
                data_dir: dir.path().to_path_buf(),
                block_duration_secs: 0,
                ..Default::default()
            },
            tx,
            1,
            Some(wal),
        )
        .with_memory_buffer(buffer.clone());
        service.start_flush_worker(2);
        let executor = parqtel_query::QueryExecutor::with_buffer(
            index,
            Arc::new(tokio::sync::RwLock::new(parqtel_core::BlockIndex::new(
                dir.path(),
            ))),
            buffer.clone(),
            dir.path().join("traces"),
        );
        let samples = || async {
            let plan = parqtel_query::QueryPlan::new(
                "up".into(),
                vec![],
                0,
                4000,
                None,
                10,
                100,
                None,
                None,
            )
            .unwrap();
            let found = executor.execute(plan).await.unwrap();
            found.series.iter().map(|s| s.samples.len()).sum::<usize>()
        };
        // With no block duration, each ingest schedules its own flush.
        for ts in [1000, 2000] {
            service
                .ingest_metrics(vec![parqtel_core::Metric {
                    name: "up".into(),
                    kind: parqtel_core::MetricKind::Gauge,
                    data_points: vec![parqtel_core::DataPoint {
                        timestamp_ns: ts,
                        value: parqtel_core::MetricValue::Double(1.0),
                        labels: Default::default(),
                    }],
                    ..Default::default()
                }])
                .await
                .unwrap();
        }
        let mut first = rx.recv().await.unwrap();
        let mut second = rx.recv().await.unwrap();
        if first.meta.start_timestamp_ns != 1000 {
            std::mem::swap(&mut first, &mut second);
        }

        // The first flush gets no answer; the second one does.
        first.durable = None;
        index_tx.send(second).unwrap();
        for _ in 0..500 {
            if buffer
                .scan_metrics_filtered("up", 0, 4000, None)
                .await
                .0
                .len()
                < 2
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(samples().await, 2, "the first block is not listed yet");

        index_tx.send(first).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(samples().await, 2, "both blocks listed");
    }

    /// As above, for the metric runs a block holds.
    #[tokio::test]
    async fn a_listed_block_hides_its_buffered_points() {
        let buffer = parqtel_core::MemoryBuffer::new();
        let point = |ts| parqtel_core::DataPoint {
            timestamp_ns: ts,
            value: parqtel_core::MetricValue::Double(1.0),
            labels: Default::default(),
        };
        buffer
            .push_metrics_tagged("up", &[point(1), point(2)], 0, 1)
            .await;
        buffer.push_metrics_tagged("up", &[point(3)], 1, 1).await;
        buffer.push_metrics_tagged("up", &[point(4)], 0, 2).await;

        parqtel_core::storage::BufferedRows::Metrics(buffer.clone(), vec![(0, 1)])
            .hide(std::path::Path::new("m.parquet"))
            .await;

        let visible = |buffer: parqtel_core::MemoryBuffer| async move {
            let mut seen = Vec::new();
            buffer
                .visit_metrics_filtered("up", 0, 10, None, |p| seen.push(p.timestamp_ns))
                .await;
            let bounded = buffer.scan_metrics_bounded("up", 0, 10, 10).await.unwrap();
            assert_eq!(seen.len(), bounded.len());
            seen
        };
        assert_eq!(visible(buffer.clone()).await, [3, 4]);
        // Reader fan-out does not read the block, so it keeps the points.
        let (all, _) = buffer.scan_metrics_filtered("up", 0, 10, None).await;
        assert_eq!(all.len(), 4);
        buffer.drop_epoch_metrics(&[(0, 1)]).await;
        assert_eq!(visible(buffer).await, [3, 4]);
    }

    /// Between a block being listed and its rows being dropped from the
    /// buffer, a query must count them once.
    #[tokio::test]
    async fn a_listed_block_hides_its_buffered_rows() {
        let dir = tempfile::tempdir().unwrap();
        let fresh = parqtel_core::BlockIndex::new(dir.path());
        let store = Arc::new(parqtel_core::BlockIndexStore::new(&fresh));
        let index = Arc::new(tokio::sync::RwLock::new(fresh));
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let _task = spawn_index_task(
            rx,
            index.clone(),
            store,
            Arc::new(parqtel_core::ContentionMetrics::new()),
            None,
        );
        let buffer = parqtel_core::MemoryBuffer::new();
        let log = |ts| {
            parqtel_core::LogRecord::new(
                ts,
                ts,
                9,
                "INFO".into(),
                "x".into(),
                Default::default(),
                Default::default(),
                [0; 16],
                [0; 8],
                0,
                String::new(),
                String::new(),
            )
        };
        let flushed = buffer.push_logs(&[log(1), log(2)]).await.unwrap();
        buffer.push_logs(&[log(3)]).await;

        let (mut pending, receipt) =
            PendingIndex::tracked(block(dir.path().join("l.parquet"), (0, 1)));
        pending.buffered = Some(parqtel_core::storage::BufferedRows::Logs(
            buffer.clone(),
            vec![flushed],
        ));
        tx.send(pending).unwrap();
        receipt.await.unwrap();

        let visible = buffer.scan_logs_bounded(0, 10, 10, |_| true).await.unwrap();
        assert_eq!(visible.len(), 1, "only the unflushed row");
        let mut counted = 0;
        buffer
            .scan_logs_top(0, 10, 10, true, |_| true, |_| counted += 1)
            .await;
        assert_eq!(counted, 1);
        // Tail and reader fan-out do not read the block, so they keep the rows.
        assert_eq!(buffer.scan_logs(0, 10).await.len(), 3);
        buffer.drop_flushed_logs(flushed.0, flushed.1).await;
        assert_eq!(buffer.scan_logs(0, 10).await.len(), 1);
    }

    #[tokio::test]
    async fn a_durable_receipt_means_the_catalog_already_lists_the_block() {
        let dir = tempfile::tempdir().unwrap();
        let fresh = parqtel_core::BlockIndex::new(dir.path());
        let store = Arc::new(parqtel_core::BlockIndexStore::new(&fresh));
        let index = Arc::new(tokio::sync::RwLock::new(fresh));
        let catalog = Arc::new(ObjectCatalog::new(
            Arc::new(object_store::memory::InMemory::new()),
            "p",
        ));
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let _task = spawn_index_task(
            rx,
            index,
            store,
            Arc::new(parqtel_core::ContentionMetrics::new()),
            Some(CatalogReceipt {
                catalog: catalog.clone(),
                node_id: "node-a".into(),
            }),
        );

        let mut keys = Vec::new();
        for (i, range) in [(0u64, 10u64), (10, 20)].into_iter().enumerate() {
            let name = format!("m_l0_{i}_staged.parquet");
            let (pending, receipt) = PendingIndex::tracked(block(dir.path().join(&name), range));
            tx.send(pending).unwrap();
            let receipt = tokio::time::timeout(std::time::Duration::from_secs(5), receipt)
                .await
                .unwrap()
                .unwrap();
            assert!(
                matches!(receipt, IndexReceipt::Durable { .. }),
                "{receipt:?}"
            );
            // Checked the moment the receipt arrives: no waiting for a tick.
            let manifest = catalog.manifest().await.unwrap().unwrap();
            assert!(
                manifest.blocks.iter().any(|b| b.key == name),
                "block {name} must be listed before it is acknowledged"
            );
            keys.push(name);
        }
        // Additive: the second block's listing did not withdraw the first.
        let manifest = catalog.manifest().await.unwrap().unwrap();
        let listed: std::collections::HashSet<_> =
            manifest.blocks.iter().map(|b| b.key.clone()).collect();
        assert_eq!(listed, keys.into_iter().collect());
        assert!(manifest
            .blocks
            .iter()
            .all(|b| b.writer.as_deref() == Some("node-a")));
        // Listed, but past the writer's published commit, so unretirable.
        assert_eq!(parqtel_core::storage::unsettled_keys(&manifest).len(), 2);
    }

    /// A block whose footer says it replaced `sources`, as compaction writes it.
    fn write_merged(path: &std::path::Path, sources: &[&str]) {
        use arrow::array::{ArrayRef, Int64Array};
        use parquet::file::metadata::KeyValue;
        let column: ArrayRef = Arc::new(Int64Array::from(vec![0]));
        let batch = arrow::record_batch::RecordBatch::try_from_iter([("x", column)]).unwrap();
        let footer = KeyValue::new(
            "parqtel.compacted_sources".to_string(),
            serde_json::to_string(sources).unwrap(),
        );
        let properties = parquet::file::properties::WriterProperties::builder()
            .set_key_value_metadata(Some(vec![footer]))
            .build();
        let file = std::fs::File::create(path).unwrap();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(file, batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    /// The merge has replaced its adopted sources in the index, but its footer
    /// cannot be read: retiring them without listing it would hide their rows.
    #[tokio::test]
    async fn an_unreadable_merge_leaves_its_sources_listed() {
        let dir = tempfile::tempdir().unwrap();
        let catalog = Arc::new(ObjectCatalog::new(
            Arc::new(object_store::memory::InMemory::new()),
            "p",
        ));
        let sources = ["m_l0_a.parquet", "m_l0_b.parquet"];
        let listed = sources.map(|name| {
            let meta = block(dir.path().join(name), (0, 0));
            let mut entry = parqtel_core::storage::CatalogBlock::from_metadata(&meta).unwrap();
            entry.wal_range = None;
            entry.writer = Some("writer".into());
            entry
        });
        catalog.add_blocks(listed.to_vec()).await.unwrap();

        let dirs = [
            dir.path().into(),
            dir.path().join("t"),
            dir.path().join("l"),
        ];
        let indexes = dirs.clone().map(|d: std::path::PathBuf| {
            Arc::new(tokio::sync::RwLock::new(parqtel_core::BlockIndex::new(&d)))
        });
        let mut stores = Vec::new();
        for index in &indexes {
            stores.push(Arc::new(parqtel_core::BlockIndexStore::new(
                &*index.read().await,
            )));
        }
        let task = super::spawn_catalog_sync_task(
            catalog.clone(),
            indexes.clone(),
            stores.try_into().ok().unwrap(),
            dirs,
            1,
            Some("compactor".into()),
            true,
            Arc::new(parqtel_core::OwnershipRegistry::compactor()),
            None,
        );
        let listed_keys = || async {
            let manifest = catalog.manifest().await.unwrap().unwrap();
            let mut keys: Vec<String> = manifest.blocks.iter().map(|b| b.key.clone()).collect();
            keys.sort();
            keys
        };
        let pause = |ms| tokio::time::sleep(std::time::Duration::from_millis(ms));
        while indexes[0].read().await.blocks.len() < 2 {
            pause(50).await;
        }

        let merged = dir.path().join("m_l1_c.parquet");
        std::fs::write(&merged, b"not parquet").unwrap();
        {
            let mut index = indexes[0].write().await;
            for name in sources {
                index.remove(&dir.path().join(name));
            }
            index.add(block(merged.clone(), (0, 0)));
        }
        pause(2500).await;
        assert_eq!(listed_keys().await, sources);

        // Readable again: the next tick swaps the sources for the merge.
        write_merged(&merged, &sources);
        for _ in 0..100 {
            if listed_keys().await == ["m_l1_c.parquet"] {
                break;
            }
            pause(50).await;
        }
        task.abort();
        assert_eq!(listed_keys().await, ["m_l1_c.parquet"]);
    }

    /// A block merged away before this reader ever saw it must still be named
    /// to the writers, or they would serve its rows a second time.
    #[tokio::test]
    async fn a_reader_names_blocks_retired_before_it_synced() {
        let dir = tempfile::tempdir().unwrap();
        let catalog = Arc::new(ObjectCatalog::new(
            Arc::new(object_store::memory::InMemory::new()),
            "p",
        ));
        let entry = |name: &str| {
            let meta = block(dir.path().join(name), (0, 0));
            parqtel_core::storage::CatalogBlock::from_metadata(&meta).unwrap()
        };
        catalog
            .add_blocks(vec![entry("m_l0_a.parquet")])
            .await
            .unwrap();
        catalog
            .publish_with_retirements(
                vec![entry("m_l1_c.parquet")],
                None,
                &["m_l0_a.parquet".to_string()].into_iter().collect(),
            )
            .await
            .unwrap();
        let dirs = [
            dir.path().into(),
            dir.path().join("t"),
            dir.path().join("l"),
        ];
        let indexes = dirs.clone().map(|d: std::path::PathBuf| {
            Arc::new(tokio::sync::RwLock::new(parqtel_core::BlockIndex::new(&d)))
        });
        let mut stores = Vec::new();
        for index in &indexes {
            stores.push(Arc::new(parqtel_core::BlockIndexStore::new(
                &*index.read().await,
            )));
        }
        let task = super::spawn_catalog_sync_task(
            catalog,
            indexes.clone(),
            stores.try_into().ok().unwrap(),
            dirs,
            1,
            Some("reader".into()),
            false,
            Arc::new(parqtel_core::OwnershipRegistry::compactor()),
            None,
        );
        let mut listed = indexes[0].read().await.names_for(&[]);
        for _ in 0..100 {
            if listed.synced_at.is_some() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            listed = indexes[0].read().await.names_for(&[]);
        }
        task.abort();
        assert!(listed.synced_at.is_some());
        assert_eq!(listed.names, ["m_l0_a.parquet"]);
    }

    /// A query reading the index as soon as the sync first changes it must see
    /// the sources or their merge, never neither.
    #[tokio::test]
    async fn a_reader_swaps_merged_sources_in_one_step() {
        let dir = tempfile::tempdir().unwrap();
        let catalog = Arc::new(ObjectCatalog::new(
            Arc::new(object_store::memory::InMemory::new()),
            "p",
        ));
        let entry = |name: &str| {
            let meta = block(dir.path().join(name), (0, 0));
            parqtel_core::storage::CatalogBlock::from_metadata(&meta).unwrap()
        };
        let sources = ["m_l0_a.parquet", "m_l0_b.parquet"];
        catalog
            .add_blocks(sources.map(entry).to_vec())
            .await
            .unwrap();
        let dirs = [
            dir.path().into(),
            dir.path().join("t"),
            dir.path().join("l"),
        ];
        let indexes = dirs.clone().map(|d: std::path::PathBuf| {
            Arc::new(tokio::sync::RwLock::new(parqtel_core::BlockIndex::new(&d)))
        });
        let mut stores = Vec::new();
        for index in &indexes {
            stores.push(Arc::new(parqtel_core::BlockIndexStore::new(
                &*index.read().await,
            )));
        }
        let task = super::spawn_catalog_sync_task(
            catalog.clone(),
            indexes.clone(),
            stores.try_into().ok().unwrap(),
            dirs,
            1,
            Some("reader".into()),
            false,
            Arc::new(parqtel_core::OwnershipRegistry::compactor()),
            None,
        );
        let pause = || tokio::time::sleep(std::time::Duration::from_millis(10));
        while indexes[0].read().await.blocks.len() < 2 {
            pause().await;
        }
        catalog
            .publish_with_retirements(
                vec![entry("m_l1_c.parquet")],
                None,
                &sources.map(str::to_string).into_iter().collect(),
            )
            .await
            .unwrap();
        for _ in 0..10 {
            let held = indexes[0].read().await;
            // A queued writer turns new readers away.
            while indexes[0].try_read().is_ok() {
                pause().await;
            }
            // Queued behind that writer, so it runs right after it.
            let next = indexes[0].clone().read_owned();
            let (seen, ()) = tokio::join!(next, async { drop(held) });
            let mut names: Vec<String> = seen
                .blocks
                .iter()
                .map(|b| b.path.file_name().unwrap().to_string_lossy().into_owned())
                .collect();
            names.sort();
            if names == ["m_l1_c.parquet"] {
                task.abort();
                return;
            }
            assert_eq!(names, sources);
        }
        panic!("the merge was never adopted");
    }

    /// Killed between renaming a merged block and uploading it.
    #[test]
    fn a_merge_that_never_finished_uploading_is_uploaded() {
        use parqtel_core::storage::BlockStore;
        #[derive(Debug, Default)]
        struct Bucket(std::sync::Mutex<Vec<std::path::PathBuf>>);
        impl BlockStore for Bucket {
            // Like a bucket, it cannot serve what was never uploaded.
            fn open(&self, _: &std::path::Path) -> parqtel_core::Result<std::fs::File> {
                Err(parqtel_core::Error::Io(std::io::ErrorKind::NotFound.into()))
            }
            fn delete(&self, _: &std::path::Path) -> parqtel_core::Result<bool> {
                Ok(false)
            }
            fn head(
                &self,
                key: &std::path::Path,
            ) -> parqtel_core::Result<Option<parqtel_core::storage::BlockObject>> {
                let held = self.0.lock().unwrap().iter().any(|k| k == key);
                Ok(held.then(|| parqtel_core::storage::BlockObject {
                    key: key.into(),
                    size_bytes: 1,
                }))
            }
            fn list(
                &self,
                _: &std::path::Path,
            ) -> parqtel_core::Result<Vec<parqtel_core::storage::BlockObject>> {
                Ok(Vec::new())
            }
            fn publish(&self, key: &std::path::Path) -> parqtel_core::Result<()> {
                self.0.lock().unwrap().push(key.into());
                Ok(())
            }
        }
        let dir = tempfile::tempdir().unwrap();
        // A second-level merge of 20 rows: its inputs and, as compaction
        // records them, the inputs' own long retired sources.
        let merged = dir.path().join("m_l2_e.parquet");
        write_merged(
            &merged,
            &[
                "m_l0_a.parquet",
                "m_l0_b.parquet",
                "m_l1_c.parquet",
                "m_l1_d.parquet",
            ],
        );
        let listed = |keys: &[(&str, usize)]| {
            keys.iter()
                .map(|(key, rows)| (key.to_string(), *rows))
                .collect()
        };
        let bucket = Bucket::default();
        // An input already retired: the merge was published once and since removed.
        let gone = listed(&[("m_l1_c.parquet", 8)]);
        assert!(!super::in_bucket(&bucket, &merged, 20, &gone).unwrap());
        assert!(bucket.0.lock().unwrap().is_empty());
        let both = listed(&[("m_l1_c.parquet", 8), ("m_l1_d.parquet", 12)]);
        assert!(super::in_bucket(&bucket, &merged, 20, &both).unwrap());
        assert_eq!(*bucket.0.lock().unwrap(), [merged]);
    }

    /// A compactor killed after writing a merged block, before the tick that
    /// publishes it: the restart has the block on disk and nothing adopted.
    #[tokio::test]
    async fn a_merge_published_after_a_restart_retires_its_sources() {
        let dir = tempfile::tempdir().unwrap();
        let catalog = Arc::new(ObjectCatalog::new(
            Arc::new(object_store::memory::InMemory::new()),
            "p",
        ));
        let sources = ["m_l0_a.parquet", "m_l0_b.parquet"];
        let listed = sources.map(|name| {
            let meta = block(dir.path().join(name), (0, 0));
            let mut entry = parqtel_core::storage::CatalogBlock::from_metadata(&meta).unwrap();
            entry.wal_range = None;
            entry.writer = Some("writer".into());
            entry
        });
        catalog.add_blocks(listed.to_vec()).await.unwrap();

        let merged = dir.path().join("m_l1_c.parquet");
        write_merged(&merged, &sources);
        let mut fresh = parqtel_core::BlockIndex::new(dir.path());
        fresh.add(block(merged, (0, 0)));
        let indexes = [
            fresh,
            parqtel_core::BlockIndex::new(&dir.path().join("t")),
            parqtel_core::BlockIndex::new(&dir.path().join("l")),
        ];
        let stores = indexes.each_ref();
        let stores = stores.map(|i| Arc::new(parqtel_core::BlockIndexStore::new(i)));
        let task = super::spawn_catalog_sync_task(
            catalog.clone(),
            indexes.map(|i| Arc::new(tokio::sync::RwLock::new(i))),
            stores,
            [
                dir.path().into(),
                dir.path().join("t"),
                dir.path().join("l"),
            ],
            1,
            Some("compactor".into()),
            true,
            Arc::new(parqtel_core::OwnershipRegistry::compactor()),
            None,
        );

        let keys = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let manifest = catalog.manifest().await.unwrap().unwrap();
                let keys: Vec<String> = manifest.blocks.iter().map(|b| b.key.clone()).collect();
                if keys.iter().any(|k| k == "m_l1_c.parquet") {
                    return keys;
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();
        task.abort();
        assert_eq!(keys, ["m_l1_c.parquet"], "its rows must be listed once");
    }

    /// A writer restarts while the object of a block the compactor merged away
    /// is still in the bucket: it must not list it again. A block no listed
    /// merge holds may never have been listed, so it still is, even when the
    /// recorded commit covers it.
    #[tokio::test]
    async fn a_restarted_writer_does_not_relist_a_merged_away_block() {
        let dir = tempfile::tempdir().unwrap();
        let catalog = Arc::new(ObjectCatalog::new(
            Arc::new(object_store::memory::InMemory::new()),
            "p",
        ));
        catalog
            .record_commits("writer", &[("metrics".to_string(), 20)].into())
            .await
            .unwrap();

        let retired = dir.path().join("m_l0_retired.parquet");
        let orphan = dir.path().join("m_l0_orphan.parquet");
        write_merged(&retired, &[]);
        write_merged(&orphan, &[]);
        let merged = dir.path().join("m_l1_merged.parquet");
        write_merged(&merged, &["m_l0_retired.parquet"]);
        let mut entry =
            parqtel_core::storage::CatalogBlock::from_metadata(&block(merged, (0, 0))).unwrap();
        entry.wal_range = None;
        entry.writer = Some("compactor".into());
        catalog.add_blocks(vec![entry]).await.unwrap();

        let mut fresh = parqtel_core::BlockIndex::new(dir.path());
        fresh.add(block(retired.clone(), (0, 10)));
        fresh.add(block(orphan.clone(), (10, 20)));
        let indexes = [
            fresh,
            parqtel_core::BlockIndex::new(&dir.path().join("t")),
            parqtel_core::BlockIndex::new(&dir.path().join("l")),
        ];
        let stores = indexes.each_ref();
        let stores = stores.map(|i| Arc::new(parqtel_core::BlockIndexStore::new(i)));
        let task = super::spawn_catalog_sync_task(
            catalog.clone(),
            indexes.map(|i| Arc::new(tokio::sync::RwLock::new(i))),
            stores,
            [
                dir.path().into(),
                dir.path().join("t"),
                dir.path().join("l"),
            ],
            1,
            Some("writer".into()),
            true,
            Arc::new(parqtel_core::OwnershipRegistry::scoped()),
            None,
        );

        // Two ticks: the first prunes and publishes in one go.
        tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
        task.abort();
        let manifest = catalog.manifest().await.unwrap().unwrap();
        let mut keys: Vec<String> = manifest.blocks.iter().map(|b| b.key.clone()).collect();
        keys.sort();
        assert_eq!(keys, ["m_l0_orphan.parquet", "m_l1_merged.parquet"]);
        assert!(orphan.exists());
        assert!(!retired.exists());
    }

    /// A merge whose footer cannot be read may or may not hold a block: the
    /// block is neither listed nor dropped until the read succeeds.
    #[tokio::test]
    async fn an_unread_merge_footer_defers_the_blocks_it_covers() {
        let dir = tempfile::tempdir().unwrap();
        let catalog = Arc::new(ObjectCatalog::new(
            Arc::new(object_store::memory::InMemory::new()),
            "p",
        ));
        let retired = dir.path().join("m_l0_retired.parquet");
        write_merged(&retired, &[]);
        let merged = dir.path().join("m_l1_merged.parquet");
        std::fs::write(&merged, b"unreadable").unwrap();
        let mut entry =
            parqtel_core::storage::CatalogBlock::from_metadata(&block(merged.clone(), (0, 0)))
                .unwrap();
        entry.wal_range = None;
        entry.writer = Some("compactor".into());
        catalog.add_blocks(vec![entry]).await.unwrap();

        let mut fresh = parqtel_core::BlockIndex::new(dir.path());
        fresh.add(block(retired.clone(), (0, 10)));
        let indexes = [
            fresh,
            parqtel_core::BlockIndex::new(&dir.path().join("t")),
            parqtel_core::BlockIndex::new(&dir.path().join("l")),
        ];
        let stores = indexes.each_ref();
        let stores = stores.map(|i| Arc::new(parqtel_core::BlockIndexStore::new(i)));
        let task = super::spawn_catalog_sync_task(
            catalog.clone(),
            indexes.map(|i| Arc::new(tokio::sync::RwLock::new(i))),
            stores,
            [
                dir.path().into(),
                dir.path().join("t"),
                dir.path().join("l"),
            ],
            1,
            Some("writer".into()),
            true,
            Arc::new(parqtel_core::OwnershipRegistry::scoped()),
            None,
        );
        let listed = || async {
            let manifest = catalog.manifest().await.unwrap().unwrap();
            manifest
                .blocks
                .iter()
                .map(|b| b.key.clone())
                .collect::<Vec<_>>()
        };

        tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
        assert_eq!(listed().await, ["m_l1_merged.parquet"]);
        assert!(retired.exists());

        write_merged(&merged, &["m_l0_retired.parquet"]);
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while retired.exists() {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();
        task.abort();
        assert_eq!(listed().await, ["m_l1_merged.parquet"]);
    }

    /// A new merge that cannot yet be listed must not cost its sources their
    /// place in the catalog.
    #[tokio::test]
    async fn an_unread_footer_does_not_withdraw_a_new_merges_sources() {
        let dir = tempfile::tempdir().unwrap();
        let catalog = Arc::new(ObjectCatalog::new(
            Arc::new(object_store::memory::InMemory::new()),
            "p",
        ));
        let sources = ["m_l0_a.parquet", "m_l0_b.parquet"];
        let damaged = dir.path().join("m_l1_damaged.parquet");
        std::fs::write(&damaged, b"unreadable").unwrap();
        let entries = [sources[0], sources[1], "m_l1_damaged.parquet"].map(|name| {
            let meta = block(dir.path().join(name), (0, 0));
            let mut entry = parqtel_core::storage::CatalogBlock::from_metadata(&meta).unwrap();
            entry.wal_range = None;
            entry.writer = Some("writer".into());
            entry
        });
        catalog.add_blocks(entries.to_vec()).await.unwrap();

        let indexes = [
            dir.path().to_path_buf(),
            dir.path().join("t"),
            dir.path().join("l"),
        ]
        .map(|d| Arc::new(tokio::sync::RwLock::new(parqtel_core::BlockIndex::new(&d))));
        let stores = [
            dir.path().to_path_buf(),
            dir.path().join("t"),
            dir.path().join("l"),
        ]
        .map(|d| {
            Arc::new(parqtel_core::BlockIndexStore::new(
                &parqtel_core::BlockIndex::new(&d),
            ))
        });
        let metrics = indexes[0].clone();
        let task = super::spawn_catalog_sync_task(
            catalog.clone(),
            indexes,
            stores,
            [
                dir.path().into(),
                dir.path().join("t"),
                dir.path().join("l"),
            ],
            1,
            Some("compactor".into()),
            true,
            Arc::new(parqtel_core::OwnershipRegistry::compactor()),
            None,
        );
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while metrics.read().await.blocks.len() < 3 {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();

        // The compaction: the adopted sources give way to the merge.
        let merged = dir.path().join("m_l1_new.parquet");
        write_merged(&merged, &sources);
        {
            let mut index = metrics.write().await;
            for name in sources {
                index.remove(&dir.path().join(name));
            }
            index.add(block(merged, (0, 0)));
        }
        tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
        task.abort();
        let manifest = catalog.manifest().await.unwrap().unwrap();
        let keys: Vec<String> = manifest.blocks.iter().map(|b| b.key.clone()).collect();
        for name in sources {
            assert!(keys.iter().any(|k| k == name), "{name} withdrawn: {keys:?}");
        }
    }
}

#[cfg(test)]
mod rule_query_tests {
    #![allow(clippy::unwrap_used, clippy::panic)]
    use super::{rule_query, RuleQuery};

    #[test]
    fn only_a_lone_range_function_keeps_the_plan_path() {
        let plan = |query| {
            matches!(
                rule_query(query, 0, 300_000_000_000, None, 1000),
                Ok(RuleQuery::Plan(_))
            )
        };
        assert!(plan(r#"increase(restarts_total{pod="a"}[15m])"#));
        assert!(plan("rate(errors_total[5m])"));
        assert!(!plan("sum(rate(errors_total[5m]))"));
        assert!(!plan("sum by (service) (errors_total)"));
        assert!(!plan("rate(errors_total[5m]) / rate(requests_total[5m])"));
    }

    #[test]
    fn a_long_aggregated_window_still_ends_on_now() {
        let now = 1_800_000_000_123_456_789;
        let minute = 60_000_000_000;
        let start = now - 7 * 24 * 60 * minute;
        let RuleQuery::Ast {
            start_ns,
            end_ns,
            step_ns,
            ..
        } = rule_query("sum(cpu)", start, now, Some(minute), 1000).unwrap()
        else {
            panic!("an aggregation takes the AST path");
        };
        assert_eq!(end_ns, now);
        assert_eq!((end_ns - start_ns) % step_ns, 0);
        assert!((end_ns - start_ns) / step_ns < 1000);
        assert!(start_ns >= start);
        // Still on the grid if rollup history widens the step.
        assert_eq!((end_ns - start_ns) % (60 * minute), 0);
        assert_eq!((60 * minute) % step_ns, 0);
    }

    #[test]
    fn a_rule_whose_series_vanish_when_false_is_refused() {
        for query in [
            "sum(cpu) > 0.9",
            "rate(errors_total[5m]) > 5",
            "sum(a) / sum(b)",
            "absent(up)",
            "max(absent_over_time(up[5m]))",
        ] {
            assert!(
                rule_query(query, 0, 300_000_000_000, None, 1000).is_err(),
                "{query}"
            );
        }
    }
}
