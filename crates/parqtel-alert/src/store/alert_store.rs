use chrono::{DateTime, Utc};
use std::cmp::Reverse;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::{Mutex, RwLock};
use ulid::Ulid;

use crate::state::machine::AlertState;
use crate::AlertInstance;

/// A change reached memory but could not be made durable.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("alert store write failed: {0}")]
    Write(String),
}

/// What [`AlertStore::update`] did.
#[derive(Debug)]
pub enum Update<R, E> {
    /// No instance has that id.
    NotFound,
    /// The change was refused; nothing was modified.
    Rejected(E),
    /// The change is in memory and in the file.
    Applied {
        instance: Box<AlertInstance>,
        value: R,
    },
}

/// Everything a transition reads or writes, behind one lock so an instance and
/// its fingerprint lookup can never disagree.
#[derive(Debug, Default)]
struct State {
    instances: HashMap<Ulid, AlertInstance>,
    by_fingerprint: HashMap<u64, Ulid>,
    /// Bumped by every change. A snapshot written to disk names the generation
    /// it captured, so "durable" is a statement about a generation.
    generation: u64,
    /// The generation of each instance's latest change, to roll back exactly
    /// the change a failed save refused and nothing newer.
    touched: HashMap<Ulid, u64>,
}

impl State {
    fn put(&mut self, instance: AlertInstance) -> u64 {
        self.generation += 1;
        self.by_fingerprint
            .insert(instance.fingerprint, instance.id);
        self.touched.insert(instance.id, self.generation);
        self.instances.insert(instance.id, instance);
        self.generation
    }
}

/// The single owner of `alerts.json`.
#[derive(Debug)]
struct Disk {
    dir: PathBuf,
    /// Held while a snapshot is written; its value is the newest generation
    /// that reached disk. Writes are serialized here, so an older snapshot can
    /// never replace a newer one, and a waiter whose generation an earlier
    /// write already covered returns without writing.
    persisted: Mutex<u64>,
}

/// Persisted alert store backed by a JSON file.
///
/// Reads never wait for a write: a save clones a snapshot under a short read
/// lock and serializes and writes it on the blocking pool.
#[derive(Debug, Clone)]
pub struct AlertStore {
    state: Arc<RwLock<State>>,
    disk: Option<Arc<Disk>>,
}

impl AlertStore {
    pub async fn new(data_dir: Option<PathBuf>) -> Self {
        if let Some(ref dir) = data_dir {
            let _ = std::fs::create_dir_all(dir);
        }
        let store = Self {
            state: Arc::new(RwLock::new(State::default())),
            disk: data_dir.map(|dir| {
                Arc::new(Disk {
                    dir,
                    persisted: Mutex::new(0),
                })
            }),
        };
        store.load_from_disk().await;
        store
    }

    /// Create a store without loading from disk (for tests).
    pub fn in_memory() -> Self {
        Self {
            state: Arc::new(RwLock::new(State::default())),
            disk: None,
        }
    }

    /// Stores `instance` and returns once the file holds it.
    pub async fn save(&self, instance: &AlertInstance) -> Result<(), StoreError> {
        let generation = self.state.write().await.put(instance.clone());
        self.persist_through(generation).await
    }

    /// Stores `instance` in memory only. The caller owns a later [`Self::flush`]:
    /// the evaluator stages a whole tick of changes and flushes once.
    pub async fn stage(&self, instance: AlertInstance) {
        self.state.write().await.put(instance);
    }

    /// Reads, changes and writes one instance as a single step.
    ///
    /// `change` sees the current instance, not a copy taken earlier, and runs
    /// with the lock held: keep it free of I/O. A refused change leaves the
    /// instance as it was. If the file cannot be written the change is undone,
    /// unless a newer change to the same instance has landed since, and the
    /// error says so: an operator is never told a change happened that a
    /// restart would lose.
    pub async fn update<R, E>(
        &self,
        id: Ulid,
        change: impl FnOnce(&mut AlertInstance) -> Result<R, E>,
    ) -> Result<Update<R, E>, StoreError> {
        let (previous, updated, value, generation) = {
            let mut state = self.state.write().await;
            let Some(current) = state.instances.get(&id) else {
                return Ok(Update::NotFound);
            };
            let previous = current.clone();
            let mut next = previous.clone();
            let value = match change(&mut next) {
                Ok(value) => value,
                Err(refused) => return Ok(Update::Rejected(refused)),
            };
            let generation = state.put(next.clone());
            (previous, next, value, generation)
        };
        if let Err(error) = self.persist_through(generation).await {
            let mut state = self.state.write().await;
            if state.touched.get(&id) == Some(&generation) {
                state.put(previous);
            }
            return Err(error);
        }
        Ok(Update::Applied {
            instance: Box::new(updated),
            value,
        })
    }

    /// Looks the instance up by fingerprint and lets `decide` replace it, as one
    /// step. `decide` returns the instance to store, if any, and a value handed
    /// back to the caller. Nothing is written to disk: see [`Self::stage`].
    ///
    /// `decide` runs with the lock held; keep it free of I/O. Events for other
    /// tasks belong in the returned value and are sent after the lock is gone.
    pub async fn apply<R>(
        &self,
        fingerprint: u64,
        decide: impl FnOnce(Option<&AlertInstance>) -> (Option<AlertInstance>, R),
    ) -> R {
        let mut state = self.state.write().await;
        let existing = state
            .by_fingerprint
            .get(&fingerprint)
            .and_then(|id| state.instances.get(id));
        let (next, value) = decide(existing);
        if let Some(next) = next {
            state.put(next);
        }
        value
    }

    /// Writes everything staged so far. Concurrent callers share one write.
    pub async fn flush(&self) -> Result<(), StoreError> {
        let generation = self.state.read().await.generation;
        self.persist_through(generation).await
    }

    pub async fn get_by_id(&self, id: Ulid) -> Option<AlertInstance> {
        self.state.read().await.instances.get(&id).cloned()
    }

    pub async fn get_by_fingerprint(&self, fingerprint: u64) -> Option<AlertInstance> {
        let state = self.state.read().await;
        let id = state.by_fingerprint.get(&fingerprint)?;
        state.instances.get(id).cloned()
    }

    pub async fn list_active(&self) -> Vec<AlertInstance> {
        self.state
            .read()
            .await
            .instances
            .values()
            .filter(|i| {
                matches!(
                    i.state,
                    AlertState::Firing
                        | AlertState::Acknowledged
                        | AlertState::Pending
                        | AlertState::Suppressed
                        | AlertState::NoiseFlagged
                )
            })
            .cloned()
            .collect()
    }

    pub async fn list_recent(&self, since: DateTime<Utc>, limit: usize) -> Vec<AlertInstance> {
        let mut results: Vec<_> = self
            .state
            .read()
            .await
            .instances
            .values()
            .filter(|i| i.updated_at >= since)
            .cloned()
            .collect();
        results.sort_by_key(|a| Reverse(a.updated_at));
        results.truncate(limit);
        results
    }

    pub async fn list_by_rule(&self, rule_id: &str, since: DateTime<Utc>) -> Vec<AlertInstance> {
        self.state
            .read()
            .await
            .instances
            .values()
            .filter(|i| i.rule_id == rule_id && i.updated_at >= since)
            .cloned()
            .collect()
    }

    pub async fn list_suppressed(&self) -> Vec<AlertInstance> {
        self.state
            .read()
            .await
            .instances
            .values()
            .filter(|i| i.state == AlertState::Suppressed)
            .cloned()
            .collect()
    }

    /// Returns once a write holding at least `target` has reached disk.
    async fn persist_through(&self, target: u64) -> Result<(), StoreError> {
        let Some(disk) = &self.disk else {
            return Ok(());
        };
        let mut persisted = disk.persisted.lock().await;
        if *persisted >= target {
            return Ok(());
        }
        // The snapshot is whatever is current now, which is at least `target`
        // and may carry changes other callers are still waiting to save.
        let (generation, snapshot) = {
            let state = self.state.read().await;
            (
                state.generation,
                state.instances.values().cloned().collect::<Vec<_>>(),
            )
        };
        let dir = disk.dir.clone();
        tokio::task::spawn_blocking(move || write_snapshot(&dir, &snapshot))
            .await
            .map_err(|e| StoreError::Write(format!("write task failed: {e}")))?
            .map_err(|e| StoreError::Write(e.to_string()))?;
        *persisted = generation;
        Ok(())
    }

    async fn load_from_disk(&self) {
        let Some(disk) = &self.disk else { return };
        let path = disk.dir.join("alerts.json");
        if !path.exists() {
            return;
        }
        let content = match std::fs::read_to_string(&path) {
            Ok(content) => content,
            Err(e) => {
                tracing::error!(path = %path.display(), error = %e, "cannot read the alert store");
                return;
            }
        };
        let alerts: Vec<AlertInstance> = match serde_json::from_str(&content) {
            Ok(alerts) => alerts,
            Err(e) => {
                // Starting empty and then overwriting the file would destroy
                // whatever is in it. Set it aside for an operator instead.
                let aside = disk.dir.join(format!(
                    "alerts.json.corrupt-{}",
                    Utc::now().format("%Y%m%dT%H%M%S")
                ));
                tracing::error!(
                    path = %path.display(),
                    moved_to = %aside.display(),
                    error = %e,
                    "the alert store is unreadable; starting empty"
                );
                let _ = std::fs::rename(&path, &aside);
                return;
            }
        };
        let mut state = self.state.write().await;
        for mut alert in alerts {
            alert.fingerprint = AlertInstance::compute_fingerprint(&alert.rule_id, &alert.labels);
            state.put(alert);
        }
        // What was just loaded is already on disk.
        let loaded = state.generation;
        drop(state);
        *disk.persisted.lock().await = loaded;
    }
}

/// Replaces `alerts.json` atomically: the new content is written and synced
/// under a temporary name, renamed over the old file, and the directory is
/// synced so the rename survives a crash. The format is the existing one.
fn write_snapshot(dir: &std::path::Path, instances: &[AlertInstance]) -> std::io::Result<()> {
    use std::io::Write as _;
    let json = serde_json::to_vec_pretty(instances).map_err(std::io::Error::other)?;
    let path = dir.join("alerts.json");
    let tmp = dir.join("alerts.json.tmp");
    let mut file = std::fs::File::create(&tmp)?;
    file.write_all(&json)?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&tmp, &path)?;
    std::fs::File::open(dir)?.sync_all()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::*;
    use crate::{AlertInstance, RuleType, Severity};
    use std::collections::BTreeMap;

    fn sample_instance(rule_id: &str) -> AlertInstance {
        let labels = BTreeMap::from([("env".to_string(), "prod".to_string())]);
        let fp = AlertInstance::compute_fingerprint(rule_id, &labels);
        AlertInstance {
            id: Ulid::new(),
            rule_id: rule_id.into(),
            rule_name: "test".into(),
            fingerprint: fp,
            labels,
            annotations: BTreeMap::new(),
            state: AlertState::Firing,
            severity: Severity::Warning,
            value: Some(95.0),
            started_at: Utc::now(),
            updated_at: Utc::now(),
            resolved_at: None,
            acknowledged_by: None,
            noise_score: 0.0,
            transition_log: vec![],
            notification_sent: false,
            source_rule_type: RuleType::Static,

            evidence: None,

            rca: None,
        }
    }

    #[tokio::test]
    async fn test_save_and_get_by_id() {
        let store = AlertStore::in_memory();
        let instance = sample_instance("r1");
        store.save(&instance).await.unwrap();
        let fetched = store.get_by_id(instance.id).await.unwrap();
        assert_eq!(fetched.rule_id, "r1");
    }

    #[tokio::test]
    async fn test_get_by_fingerprint() {
        let store = AlertStore::in_memory();
        let instance = sample_instance("r2");
        let fp = instance.fingerprint;
        store.save(&instance).await.unwrap();
        let fetched = store.get_by_fingerprint(fp).await.unwrap();
        assert_eq!(fetched.id, instance.id);
    }

    #[tokio::test]
    async fn test_list_active() {
        let store = AlertStore::in_memory();
        let mut firing = sample_instance("r1");
        firing.state = AlertState::Firing;
        let mut resolved = sample_instance("r2");
        resolved.state = AlertState::Resolved;
        store.save(&firing).await.unwrap();
        store.save(&resolved).await.unwrap();
        let active = store.list_active().await;
        assert_eq!(active.len(), 1);
    }

    #[tokio::test]
    async fn test_list_recent() {
        let store = AlertStore::in_memory();
        store.save(&sample_instance("r1")).await.unwrap();
        let recent = store
            .list_recent(Utc::now() - chrono::Duration::hours(1), 10)
            .await;
        assert_eq!(recent.len(), 1);
    }

    #[tokio::test]
    async fn test_list_by_rule() {
        let store = AlertStore::in_memory();
        store.save(&sample_instance("target")).await.unwrap();
        store.save(&sample_instance("other")).await.unwrap();
        let results = store
            .list_by_rule("target", Utc::now() - chrono::Duration::hours(1))
            .await;
        assert_eq!(results.len(), 1);
    }

    #[tokio::test]
    async fn test_reload_recomputes_firing_fingerprint_without_duplicate() {
        let dir = tempfile::tempdir().unwrap();
        let mut instance = sample_instance("r1");
        let expected_fingerprint = instance.fingerprint;
        instance.fingerprint ^= 1;

        let store = AlertStore::new(Some(dir.path().to_path_buf())).await;
        store.save(&instance).await.unwrap();
        drop(store);

        let reloaded = AlertStore::new(Some(dir.path().to_path_buf())).await;
        let matched = reloaded
            .get_by_fingerprint(expected_fingerprint)
            .await
            .unwrap();

        assert_eq!(matched.id, instance.id);
        assert_eq!(matched.fingerprint, expected_fingerprint);
        assert_eq!(reloaded.list_active().await.len(), 1);
    }

    /// The evaluator writes while an operator's ACK is in flight. Both futures
    /// are polled in turn on one thread, so the evaluator runs at the first
    /// point the ACK gives up control. With `update` the ACK has no such point
    /// between reading the alert and writing it, so the evaluator's value
    /// survives. A read-copy-write ACK yields there and writes its stale copy
    /// back over the evaluator's value.
    #[tokio::test]
    async fn an_evaluator_write_during_an_ack_is_kept() {
        let store = AlertStore::in_memory();
        let instance = sample_instance("r1");
        let (id, fp) = (instance.id, instance.fingerprint);
        store.save(&instance).await.unwrap();

        let ack = store.update(id, |alert| {
            alert.acknowledged_by = Some("ops".into());
            alert.state = AlertState::Acknowledged;
            Ok::<_, ()>(())
        });
        let evaluate = store.apply(fp, |existing| {
            let mut next = existing.unwrap().clone();
            next.value = Some(7.0);
            (Some(next), ())
        });
        let (acked, ()) = tokio::join!(ack, evaluate);
        assert!(matches!(acked.unwrap(), Update::Applied { .. }));

        let end = store.get_by_id(id).await.unwrap();
        assert_eq!(end.state, AlertState::Acknowledged);
        assert_eq!(end.acknowledged_by.as_deref(), Some("ops"));
        assert_eq!(
            end.value,
            Some(7.0),
            "the evaluator write must survive the ack"
        );
    }

    /// The evaluator's own step must not clobber an operator change made after
    /// the evaluator started: `apply` hands it the alert as it is at that moment.
    #[tokio::test]
    async fn the_evaluator_step_sees_an_ack_made_just_before_it() {
        let store = AlertStore::in_memory();
        let instance = sample_instance("r1");
        let (id, fp) = (instance.id, instance.fingerprint);
        store.save(&instance).await.unwrap();
        store
            .update(id, |alert| {
                alert.acknowledged_by = Some("ops".into());
                alert.state = AlertState::Acknowledged;
                Ok::<_, ()>(())
            })
            .await
            .unwrap();
        store
            .apply(fp, |existing| {
                let seen = existing.unwrap();
                assert_eq!(seen.state, AlertState::Acknowledged, "no stale copy");
                let mut next = seen.clone();
                next.value = Some(7.0);
                (Some(next), ())
            })
            .await;
        let end = store.get_by_id(id).await.unwrap();
        assert_eq!(end.acknowledged_by.as_deref(), Some("ops"));
        assert_eq!(end.value, Some(7.0));
    }

    /// A refused change leaves the alert exactly as it was.
    #[tokio::test]
    async fn a_refused_update_changes_nothing() {
        let store = AlertStore::in_memory();
        let instance = sample_instance("r1");
        store.save(&instance).await.unwrap();
        let outcome = store
            .update(instance.id, |alert| {
                alert.value = Some(1.0);
                Err::<(), _>("no")
            })
            .await
            .unwrap();
        assert!(matches!(outcome, Update::Rejected("no")));
        assert_eq!(
            store.get_by_id(instance.id).await.unwrap().value,
            Some(95.0)
        );
        assert!(matches!(
            store
                .update(Ulid::new(), |_| Ok::<(), ()>(()))
                .await
                .unwrap(),
            Update::NotFound
        ));
    }

    /// Reads never wait for a write to finish.
    #[tokio::test]
    async fn a_save_in_flight_does_not_block_reads() {
        let dir = tempfile::tempdir().unwrap();
        let store = AlertStore::new(Some(dir.path().to_path_buf())).await;
        let instance = sample_instance("r1");
        store.save(&instance).await.unwrap();

        // Hold the disk owner: any save now waits for it.
        let disk = store.disk.clone().unwrap();
        let held = disk.persisted.lock().await;
        let saver = {
            let (store, mut next) = (store.clone(), sample_instance("r2"));
            next.value = Some(3.0);
            tokio::spawn(async move { store.save(&next).await })
        };
        tokio::task::yield_now().await;

        let read = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            (
                store.list_active().await.len(),
                store.get_by_id(instance.id).await.is_some(),
            )
        })
        .await
        .expect("a read must not wait for a blocked save");
        assert!(read.1);
        assert!(read.0 >= 1);
        assert!(!saver.is_finished(), "the save is still waiting");
        drop(held);
        saver.await.unwrap().unwrap();
    }

    /// Many changes staged in one tick are written once, and a caller whose
    /// changes an earlier write already covered writes nothing.
    #[tokio::test]
    async fn a_tick_of_many_changes_is_one_write() {
        let dir = tempfile::tempdir().unwrap();
        let store = AlertStore::new(Some(dir.path().to_path_buf())).await;
        let path = dir.path().join("alerts.json");
        for i in 0..50 {
            let mut alert = sample_instance(&format!("rule-{i}"));
            alert.labels.insert("i".into(), i.to_string());
            alert.fingerprint = AlertInstance::compute_fingerprint(&alert.rule_id, &alert.labels);
            store.stage(alert).await;
        }
        assert!(!path.exists(), "staging writes nothing");

        let (a, b) = tokio::join!(store.flush(), store.flush());
        a.unwrap();
        b.unwrap();
        let on_disk: Vec<AlertInstance> =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(on_disk.len(), 50);
        let first = std::fs::metadata(&path).unwrap().modified().unwrap();
        // Nothing changed: a further flush leaves the file alone.
        store.flush().await.unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().modified().unwrap(), first);
    }

    /// A save the disk refuses is an error, not a success the next restart would
    /// undo, and an operator change is rolled back with it.
    #[tokio::test]
    async fn a_failed_write_is_reported_and_the_change_is_undone() {
        let dir = tempfile::tempdir().unwrap();
        let store = AlertStore::new(Some(dir.path().to_path_buf())).await;
        let instance = sample_instance("r1");
        store.save(&instance).await.unwrap();

        // A directory where the temp file belongs makes the write fail.
        std::fs::create_dir(dir.path().join("alerts.json.tmp")).unwrap();
        let outcome = store
            .update(instance.id, |alert| {
                alert.acknowledged_by = Some("ops".into());
                alert.state = AlertState::Acknowledged;
                Ok::<_, ()>(())
            })
            .await;
        assert!(outcome.is_err(), "the failure reaches the caller");
        let now = store.get_by_id(instance.id).await.unwrap();
        assert_eq!(now.state, AlertState::Firing, "the change was undone");
        assert!(now.acknowledged_by.is_none());
        assert!(store.save(&sample_instance("r2")).await.is_err());

        // Once the disk works again, the next save lands.
        std::fs::remove_dir(dir.path().join("alerts.json.tmp")).unwrap();
        store.save(&sample_instance("r3")).await.unwrap();
        let on_disk: Vec<AlertInstance> =
            serde_json::from_slice(&std::fs::read(dir.path().join("alerts.json")).unwrap())
                .unwrap();
        assert!(on_disk.iter().any(|a| a.rule_id == "r3"));
    }

    /// An acknowledged alert survives a restart, and a file in the existing
    /// format loads.
    #[tokio::test]
    async fn an_acknowledged_alert_survives_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let store = AlertStore::new(Some(dir.path().to_path_buf())).await;
        let instance = sample_instance("r1");
        store.save(&instance).await.unwrap();
        store
            .update(instance.id, |alert| {
                alert.acknowledged_by = Some("ops".into());
                alert.state = AlertState::Acknowledged;
                Ok::<_, ()>(())
            })
            .await
            .unwrap();
        drop(store);
        let reloaded = AlertStore::new(Some(dir.path().to_path_buf())).await;
        let back = reloaded.get_by_id(instance.id).await.unwrap();
        assert_eq!(back.state, AlertState::Acknowledged);
        assert_eq!(back.acknowledged_by.as_deref(), Some("ops"));
    }

    /// A file that cannot be parsed is set aside, not overwritten by the first
    /// save of an empty store.
    #[tokio::test]
    async fn an_unreadable_file_is_kept_aside() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("alerts.json"), b"{ not json").unwrap();
        let store = AlertStore::new(Some(dir.path().to_path_buf())).await;
        assert!(store.list_active().await.is_empty());
        store.save(&sample_instance("r1")).await.unwrap();
        let kept = std::fs::read_dir(dir.path()).unwrap().flatten().any(|e| {
            e.file_name()
                .to_string_lossy()
                .starts_with("alerts.json.corrupt-")
        });
        assert!(kept, "the unreadable file must be preserved");
    }

    /// The pattern the handlers used to follow: read a copy, change it, save it
    /// back. An evaluator write between the read and the save is lost. This test
    /// documents why `update` exists; it passes by showing the loss.
    #[tokio::test]
    async fn a_stale_copy_overwrites_a_newer_write() {
        let store = AlertStore::in_memory();
        let instance = sample_instance("r1");
        store.save(&instance).await.unwrap();

        let mut stale = store.get_by_id(instance.id).await.unwrap();
        // The evaluator updates the alert after the operator's read.
        store
            .apply(instance.fingerprint, |existing| {
                let mut next = existing.unwrap().clone();
                next.value = Some(7.0);
                (Some(next), ())
            })
            .await;
        stale.acknowledged_by = Some("ops".into());
        store.save(&stale).await.unwrap();
        assert_eq!(
            store.get_by_id(instance.id).await.unwrap().value,
            Some(95.0),
            "the evaluator's write was lost to the stale copy"
        );
    }

    /// Writes reach disk in generation order: with several writers racing, the
    /// file ends holding every change, and a slower, older snapshot never
    /// replaces a newer one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn racing_saves_leave_every_change_on_disk() {
        let dir = tempfile::tempdir().unwrap();
        let store = AlertStore::new(Some(dir.path().to_path_buf())).await;
        let mut tasks = tokio::task::JoinSet::new();
        for i in 0..32 {
            let store = store.clone();
            tasks.spawn(async move {
                let mut alert = sample_instance(&format!("rule-{i}"));
                alert.labels.insert("i".into(), i.to_string());
                alert.fingerprint =
                    AlertInstance::compute_fingerprint(&alert.rule_id, &alert.labels);
                store.save(&alert).await
            });
        }
        while let Some(done) = tasks.join_next().await {
            done.unwrap().unwrap();
        }
        let on_disk: Vec<AlertInstance> =
            serde_json::from_slice(&std::fs::read(dir.path().join("alerts.json")).unwrap())
                .unwrap();
        assert_eq!(on_disk.len(), 32, "no save was lost to an older snapshot");
    }

    /// What the evaluator stages through `apply` is not on disk until `flush`,
    /// and is after it: this is the write the shutdown path makes for a tick the
    /// server aborted before its own flush.
    #[tokio::test]
    async fn staged_evaluator_changes_reach_disk_on_flush() {
        let dir = tempfile::tempdir().unwrap();
        let store = AlertStore::new(Some(dir.path().to_path_buf())).await;
        let instance = sample_instance("r1");
        store.save(&instance).await.unwrap();

        store
            .apply(instance.fingerprint, |existing| {
                let mut next = existing.unwrap().clone();
                next.notification_sent = true;
                next.value = Some(7.0);
                (Some(next), ())
            })
            .await;
        // Not flushed: a restart now would lose it.
        let before = AlertStore::new(Some(dir.path().to_path_buf())).await;
        let seen = before.get_by_id(instance.id).await.unwrap();
        assert!(!seen.notification_sent);
        assert_eq!(seen.value, Some(95.0));

        store.flush().await.unwrap();
        let after = AlertStore::new(Some(dir.path().to_path_buf())).await;
        let seen = after.get_by_id(instance.id).await.unwrap();
        assert!(
            seen.notification_sent,
            "notification_sent must survive a restart"
        );
        assert_eq!(seen.value, Some(7.0));
    }
}
