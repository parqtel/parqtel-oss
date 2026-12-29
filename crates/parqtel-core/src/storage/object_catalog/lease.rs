//! One live publisher per name, and the point at which its deltas count.
//!
//! A publisher withdraws "its own" blocks by `writer` name, so two processes
//! sharing a name would retire each other's data. Each name has one head object
//! that says who holds it and which of its deltas are committed. A delta is
//! visible only once the head lists it, and both that write and a takeover are
//! compare-and-swap on the head, so a replaced holder cannot publish however
//! long it was paused. Liveness is judged by the head changing while it is
//! watched, never by comparing clocks.
//!
//! Object deletes need no lease: they wait until the catalog no longer lists
//! the block, which only a committed retirement makes true.

use super::ObjectCatalog;
use crate::error::{Error, Result};
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, UpdateVersion};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// Past this many committed names, those already folded away are dropped.
const PRUNE_ABOVE: usize = 64;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Head {
    /// Empty once released.
    owner: String,
    /// Makes every renewal a new version.
    beat: u64,
    /// Names of this publisher's deltas that count.
    #[serde(default)]
    committed: BTreeSet<String>,
}

/// The head as this process last wrote it. One lock orders renewals and commits.
struct Held {
    head: Head,
    version: UpdateVersion,
}

/// A held lease.
pub(super) struct Lease {
    pub(super) name: String,
    heartbeat: tokio::task::JoinHandle<()>,
    path: object_store::path::Path,
    held: Arc<tokio::sync::Mutex<Held>>,
}

fn io(e: object_store::Error) -> Error {
    Error::Io(std::io::Error::other(e.to_string()))
}

/// The head and its version, `None` when there is none.
async fn read(
    store: &dyn ObjectStore,
    path: &object_store::path::Path,
) -> Result<Option<(Head, UpdateVersion)>> {
    let result = match store.get(path).await {
        Ok(result) => result,
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(e) => return Err(io(e)),
    };
    let version = UpdateVersion {
        e_tag: result.meta.e_tag.clone(),
        version: result.meta.version.clone(),
    };
    let bytes = result.bytes().await.map_err(io)?;
    Ok(Some((
        serde_json::from_slice(&bytes).map_err(Error::Serde)?,
        version,
    )))
}

/// Writes the head if `mode` still holds; `None` when someone else got there.
async fn write(
    store: &dyn ObjectStore,
    path: &object_store::path::Path,
    head: &Head,
    mode: PutMode,
) -> Result<Option<UpdateVersion>> {
    let options = PutOptions {
        mode,
        ..Default::default()
    };
    let body = serde_json::to_vec(head).map_err(Error::Serde)?;
    match store.put_opts(path, body.into(), options).await {
        Ok(put) => Ok(Some(UpdateVersion {
            e_tag: put.e_tag,
            version: put.version,
        })),
        Err(object_store::Error::AlreadyExists { .. })
        | Err(object_store::Error::Precondition { .. }) => Ok(None),
        Err(e) => Err(io(e)),
    }
}

/// Changes the held head, failing for good once another process holds it.
async fn update(
    store: &dyn ObjectStore,
    path: &object_store::path::Path,
    held: &mut Held,
    fenced: &AtomicBool,
    change: impl Fn(&mut Head),
) -> Result<()> {
    for _ in 0..4 {
        let mut next = held.head.clone();
        change(&mut next);
        let mode = PutMode::Update(held.version.clone());
        if let Some(version) = write(store, path, &next, mode).await? {
            *held = Held {
                head: next,
                version,
            };
            return Ok(());
        }
        // A write that timed out may still have landed, which leaves our
        // version behind. Only another holder fences this process.
        match read(store, path).await? {
            Some((head, version)) if head.owner == held.head.owner => {
                *held = Held { head, version };
            }
            _ => {
                fenced.store(true, Ordering::Release);
                tracing::error!(
                    lease = %path,
                    "writer lease taken by another process; this node no longer publishes"
                );
                return Err(lost());
            }
        }
    }
    Err(Error::Validation(format!("could not update {path}")))
}

fn lost() -> Error {
    Error::Validation("writer lease lost: not writing the catalog".into())
}

async fn renew(
    store: Arc<dyn ObjectStore>,
    path: object_store::path::Path,
    held: Arc<tokio::sync::Mutex<Held>>,
    interval: Duration,
    fenced: Arc<AtomicBool>,
) {
    while !fenced.load(Ordering::Acquire) {
        tokio::time::sleep(interval).await;
        let mut held = held.lock().await;
        let renewed = update(store.as_ref(), &path, &mut held, &fenced, |head| {
            head.beat += 1
        });
        if let Err(e) = renewed.await {
            tracing::warn!(error = %e, "writer lease renewal failed");
        }
    }
}

impl ObjectCatalog {
    fn lease_path(&self, name: &str) -> object_store::path::Path {
        self.key
            .parent()
            .unwrap_or_default()
            .join("leases")
            .join(name)
    }

    fn held_lease(&self) -> Option<Arc<Lease>> {
        self.lease.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Takes the lease `name` and renews it every `interval` until
    /// [`Self::release_lease`]. Deltas written through this handle are committed
    /// under it.
    ///
    /// A lease left by a process that died is taken over once it has not
    /// changed for three intervals.
    ///
    /// # Errors
    /// [`Error::Validation`] when a live process holds `name`.
    pub async fn acquire_lease(&self, name: &str, interval: Duration) -> Result<()> {
        let interval = interval.max(Duration::from_secs(1));
        let path = self.lease_path(name);
        let store = self.store.as_ref();
        let taken = || {
            Error::Validation(format!(
                "another live process publishes as `{name}`; give each writer its own \
                 server.node_id and run one compactor per prefix"
            ))
        };
        let owner = uuid::Uuid::new_v4().simple().to_string();
        let mut head = Head {
            owner: owner.clone(),
            ..Default::default()
        };
        let version = match read(store, &path).await? {
            None => write(store, &path, &head, PutMode::Create)
                .await?
                .ok_or_else(taken)?,
            Some((mut seen, mut version)) => {
                if !seen.owner.is_empty() {
                    tracing::info!(lease = %path, "waiting to see whether the lease holder is alive");
                    tokio::time::sleep(interval * 3).await;
                    let (now, current) = read(store, &path).await?.ok_or_else(taken)?;
                    if !now.owner.is_empty() && current.e_tag != version.e_tag {
                        return Err(taken());
                    }
                    (seen, version) = (now, current);
                }
                // What earlier holders committed stays committed.
                head.committed = seen.committed;
                write(store, &path, &head, PutMode::Update(version))
                    .await?
                    .ok_or_else(taken)?
            }
        };
        let held = Arc::new(tokio::sync::Mutex::new(Held { head, version }));
        let heartbeat = tokio::spawn(renew(
            self.store.clone(),
            path.clone(),
            held.clone(),
            interval,
            self.fenced.clone(),
        ));
        *self.lease.lock().unwrap_or_else(|e| e.into_inner()) = Some(Arc::new(Lease {
            name: name.to_string(),
            heartbeat,
            path,
            held,
        }));
        Ok(())
    }

    /// The name deltas of this handle are committed under, if it holds a lease.
    pub(super) fn publisher(&self) -> Option<String> {
        self.held_lease().map(|lease| lease.name.clone())
    }

    /// Makes the staged delta `name` count. Fails once the lease has moved.
    pub(super) async fn commit_delta(&self, name: &str) -> Result<()> {
        let Some(lease) = self.held_lease() else {
            return Ok(());
        };
        let mut held = lease.held.lock().await;
        let listed = if held.head.committed.len() > PRUNE_ABOVE {
            Some(self.list_deltas().await?)
        } else {
            None
        };
        update(
            self.store.as_ref(),
            &lease.path,
            &mut held,
            &self.fenced,
            |head| {
                if let Some(listed) = &listed {
                    head.committed.retain(|n| listed.contains(n));
                }
                head.committed.insert(name.to_string());
            },
        )
        .await
    }

    /// The committed delta names of `publisher`; empty when it has no head.
    pub(super) async fn committed_deltas(&self, publisher: &str) -> Result<BTreeSet<String>> {
        Ok(read(self.store.as_ref(), &self.lease_path(publisher))
            .await?
            .map(|(head, _)| head.committed)
            .unwrap_or_default())
    }

    /// Gives the lease up, so a restart does not have to wait it out.
    pub async fn release_lease(&self) {
        let lease = self.lease.lock().unwrap_or_else(|e| e.into_inner()).take();
        let Some(lease) = lease else {
            return;
        };
        lease.heartbeat.abort();
        let mut held = lease.held.lock().await;
        let released = update(
            self.store.as_ref(),
            &lease.path,
            &mut held,
            &self.fenced,
            |head| head.owner.clear(),
        );
        if let Err(e) = released.await {
            tracing::warn!(error = %e, "writer lease release failed");
        }
    }

    /// Whether another process took this one's lease.
    pub fn is_fenced(&self) -> bool {
        self.fenced.load(Ordering::Acquire)
    }

    pub(super) fn check_fenced(&self) -> Result<()> {
        if self.is_fenced() {
            return Err(lost());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::super::CatalogBlock;
    use super::super::CatalogDelta;
    use super::*;

    const BEAT: Duration = Duration::from_secs(1);

    #[tokio::test(start_paused = true)]
    async fn one_live_publisher_per_name() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let first = ObjectCatalog::new(store.clone(), "p");
        let second = ObjectCatalog::new(store.clone(), "p");
        first.acquire_lease("node-a", BEAT).await.unwrap();
        let refused = second.acquire_lease("node-a", BEAT).await.unwrap_err();
        assert!(refused.to_string().contains("node-a"), "{refused}");
        second.acquire_lease("node-b", BEAT).await.unwrap();

        first.release_lease().await;
        let restarted = ObjectCatalog::new(store, "p");
        let before = tokio::time::Instant::now();
        restarted.acquire_lease("node-a", BEAT).await.unwrap();
        assert_eq!(before.elapsed(), Duration::ZERO);
    }

    fn adds(key: &str) -> CatalogDelta {
        CatalogDelta {
            add: vec![CatalogBlock {
                key: key.into(),
                start_timestamp_ns: 1,
                end_timestamp_ns: 2,
                row_count: 1,
                size_bytes: 1,
                metric_names: Default::default(),
                label_names: Default::default(),
                signal_type: crate::models::storage::SignalType::Logs,
                writer: Some("node-a".into()),
                wal_range: None,
                services: None,
                log_counts: None,
                source_crc: None,
            }],
            ..Default::default()
        }
    }

    async fn keys(store: &Arc<dyn ObjectStore>) -> Vec<String> {
        ObjectCatalog::new(store.clone(), "p")
            .manifest()
            .await
            .unwrap()
            .map(|m| m.blocks.into_iter().map(|b| b.key).collect())
            .unwrap_or_default()
    }

    /// A holder paused between writing its delta and committing it, while
    /// another process takes the name, must not publish.
    #[tokio::test(start_paused = true)]
    async fn a_replaced_holder_cannot_publish_what_it_had_staged() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let old = ObjectCatalog::new(store.clone(), "p");
        old.acquire_lease("node-a", BEAT).await.unwrap();
        old.append_delta(&adds("before")).await.unwrap();
        let staged = old.stage_delta(&adds("stale")).await.unwrap();
        // The old process stalls: its heartbeat stops, the lease stays.
        old.held_lease().unwrap().heartbeat.abort();

        let new = ObjectCatalog::new(store.clone(), "p");
        new.acquire_lease("node-a", BEAT).await.unwrap();

        assert!(old.commit_delta(&staged).await.is_err());
        assert!(old.is_fenced());
        assert!(old.append_delta(&adds("later")).await.is_err());
        assert_eq!(keys(&store).await, ["before"]);

        new.append_delta(&adds("after")).await.unwrap();
        assert_eq!(keys(&store).await, ["after", "before"]);
        assert_eq!(new.fold_when(0, None).await.unwrap(), 2);
        assert_eq!(keys(&store).await, ["after", "before"]);
    }
}
