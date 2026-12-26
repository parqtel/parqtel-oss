//! One live publisher per name: a heartbeat object next to the manifest.
//!
//! A publisher withdraws "its own" blocks by `writer` name, so two processes
//! sharing a name would retire each other's data. The lease refuses the second
//! one. Liveness is judged by the object changing while it is watched, never by
//! comparing clocks.

use super::ObjectCatalog;
use crate::error::{Error, Result};
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, UpdateVersion};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// A held lease: the heartbeat task and what releasing it needs.
pub(super) struct Lease {
    heartbeat: tokio::task::JoinHandle<()>,
    path: object_store::path::Path,
    owner: String,
}

fn io(e: object_store::Error) -> Error {
    Error::Io(std::io::Error::other(e.to_string()))
}

/// The holder is the first line; the beat makes every renewal a new version.
fn body(owner: &str, beat: u64) -> object_store::PutPayload {
    format!("{owner}\n{beat}").into()
}

/// The holder and version of the lease object, `None` when there is none.
async fn read(
    store: &dyn ObjectStore,
    path: &object_store::path::Path,
) -> Result<Option<(String, UpdateVersion)>> {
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
    let owner = String::from_utf8_lossy(&bytes);
    let owner = owner.lines().next().unwrap_or_default().to_string();
    Ok(Some((owner, version)))
}

/// Writes the lease if `mode` still holds; `None` when someone else got there.
async fn write(
    store: &dyn ObjectStore,
    path: &object_store::path::Path,
    payload: object_store::PutPayload,
    mode: PutMode,
) -> Result<Option<UpdateVersion>> {
    let options = PutOptions {
        mode,
        ..Default::default()
    };
    match store.put_opts(path, payload, options).await {
        Ok(put) => Ok(Some(UpdateVersion {
            e_tag: put.e_tag,
            version: put.version,
        })),
        Err(object_store::Error::AlreadyExists { .. })
        | Err(object_store::Error::Precondition { .. }) => Ok(None),
        Err(e) => Err(io(e)),
    }
}

async fn renew(
    store: Arc<dyn ObjectStore>,
    path: object_store::path::Path,
    owner: String,
    mut version: UpdateVersion,
    interval: Duration,
    fenced: Arc<AtomicBool>,
) {
    let mut beat = 0u64;
    loop {
        tokio::time::sleep(interval).await;
        beat += 1;
        let mode = PutMode::Update(version.clone());
        match write(store.as_ref(), &path, body(&owner, beat), mode).await {
            Ok(Some(next)) => version = next,
            // A renewal that timed out may still have landed, which leaves
            // our version behind. Only another holder fences this process.
            Ok(None) => match read(store.as_ref(), &path).await {
                Ok(Some((holder, current))) if holder == owner => version = current,
                Ok(_) => {
                    fenced.store(true, Ordering::Release);
                    tracing::error!(
                        lease = %path,
                        "writer lease taken by another process; this node no longer publishes"
                    );
                    return;
                }
                Err(e) => tracing::warn!(error = %e, "writer lease read failed"),
            },
            Err(e) => tracing::warn!(error = %e, "writer lease renewal failed"),
        }
    }
}

impl ObjectCatalog {
    /// Takes the lease `name` and renews it every `interval` until
    /// [`Self::release_lease`].
    ///
    /// A lease left by a process that died is taken over once it has not
    /// changed for three intervals.
    ///
    /// # Errors
    /// [`Error::Validation`] when a live process holds `name`.
    pub async fn acquire_lease(&self, name: &str, interval: Duration) -> Result<()> {
        let interval = interval.max(Duration::from_secs(1));
        let path = self
            .key
            .parent()
            .unwrap_or_default()
            .join("leases")
            .join(name);
        let owner = uuid::Uuid::new_v4().simple().to_string();
        let store = self.store.as_ref();
        let held = || {
            Error::Validation(format!(
                "another live process publishes as `{name}`; give each writer its own \
                 server.node_id and run one compactor per prefix"
            ))
        };
        let version = match write(store, &path, body(&owner, 0), PutMode::Create).await? {
            Some(version) => version,
            None => {
                let seen = read(store, &path).await?;
                tracing::info!(lease = %path, "waiting to see whether the lease holder is alive");
                tokio::time::sleep(interval * 3).await;
                let mode = match (seen, read(store, &path).await?) {
                    (_, None) => PutMode::Create,
                    (Some((_, before)), Some((_, now))) if before.e_tag == now.e_tag => {
                        PutMode::Update(now)
                    }
                    _ => return Err(held()),
                };
                write(store, &path, body(&owner, 0), mode)
                    .await?
                    .ok_or_else(held)?
            }
        };
        let heartbeat = tokio::spawn(renew(
            self.store.clone(),
            path.clone(),
            owner.clone(),
            version,
            interval,
            self.fenced.clone(),
        ));
        *self.lease.lock().unwrap_or_else(|e| e.into_inner()) = Some(Lease {
            heartbeat,
            path,
            owner,
        });
        Ok(())
    }

    /// Gives the lease up, so a restart does not have to wait it out.
    pub async fn release_lease(&self) {
        let lease = self.lease.lock().unwrap_or_else(|e| e.into_inner()).take();
        let Some(lease) = lease else {
            return;
        };
        lease.heartbeat.abort();
        match read(self.store.as_ref(), &lease.path).await {
            Ok(Some((holder, _))) if holder == lease.owner => {
                if let Err(e) = self.store.delete(&lease.path).await {
                    tracing::warn!(error = %e, "writer lease release failed");
                }
            }
            Ok(_) => {}
            Err(e) => tracing::warn!(error = %e, "writer lease release failed"),
        }
    }

    /// Whether another process took this one's lease.
    pub fn is_fenced(&self) -> bool {
        self.fenced.load(Ordering::Acquire)
    }

    pub(super) fn check_fenced(&self) -> Result<()> {
        if self.is_fenced() {
            return Err(Error::Validation(
                "writer lease lost: not writing the catalog".into(),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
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

    #[tokio::test(start_paused = true)]
    async fn a_dead_holder_is_replaced_and_fenced() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let old = ObjectCatalog::new(store.clone(), "p");
        old.acquire_lease("node-a", BEAT).await.unwrap();
        // The old process stalls: its heartbeat stops, the lease stays.
        old.lease
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .heartbeat
            .abort();
        let new = ObjectCatalog::new(store.clone(), "p");
        new.acquire_lease("node-a", BEAT).await.unwrap();
        assert!(!new.is_fenced());

        // It wakes up and renews with a version that is gone.
        let path = object_store::path::Path::from("p/_catalog/leases/node-a");
        let stale = UpdateVersion {
            e_tag: Some("stale".into()),
            version: None,
        };
        let task = tokio::spawn(renew(
            store,
            path,
            "old".into(),
            stale,
            BEAT,
            old.fenced.clone(),
        ));
        task.await.unwrap();
        assert!(old.is_fenced());
        assert!(old.append_delta(&Default::default()).await.is_err());
    }
}
