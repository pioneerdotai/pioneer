//! Reads of a published snapshot never join a background task. Foreground
//! writers serialize per physical context. A reader of an ancestor only
//! defers the next optional batch and never takes that ancestor's writer.
use anyhow::Result;
use pioneer_compaction::{CompactionMode, ModelSelection};
use pioneer_crud::compaction::ManifestEntry;
use pioneer_observability::turn_startup::Stage;
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
};
use tokio::sync::OwnedMutexGuard;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ContextWorkPriority {
    Reader,
    Foreground,
    Background,
}

#[derive(Default)]
struct Activity {
    readers: usize,
    batch: Option<Arc<Batch>>,
}

#[derive(Default)]
struct Owner {
    foreground: Arc<tokio::sync::Mutex<()>>,
    #[cfg(test)]
    foreground_arrived: tokio::sync::Notify,
    background: Arc<tokio::sync::Mutex<()>>,
    activity: Mutex<Activity>,
}

// A scheduling hint only. The shared reducer still proves the entire provider
// input, and projection independently checks coverage against the frozen input.
struct Batch {
    count: usize,
    digest: [u8; 32],
    publication: Arc<Publication>,
}

#[derive(Default)]
pub(super) struct Publication {
    gate: tokio::sync::Mutex<()>,
    displaced: CancellationToken,
    done: CancellationToken,
}

impl Publication {
    pub(super) fn settled(&self) {
        self.done.cancel();
    }

    pub(super) fn displaced(&self) -> bool {
        self.displaced.is_cancelled()
    }

    pub(super) async fn displaced_signal(&self) {
        self.displaced.cancelled().await;
    }

    pub(super) async fn enter(&self) -> Option<tokio::sync::MutexGuard<'_, ()>> {
        let guard = self.gate.lock().await;
        (!self.displaced()).then_some(guard)
    }
}

pub(super) struct Work<'a> {
    pub head: Option<&'a str>,
    pub basis: Option<&'a str>,
    pub selection: &'a ModelSelection,
    pub mode: CompactionMode,
    pub manifest: &'a [ManifestEntry],
}

impl Work<'_> {
    // A cumulative suffix supplies the previous checkpoint out of band.
    // The corresponding foreground plan can include it as its first unit.
    // Keep the basis in the hint exactly once, without cutting a round.
    fn selected(&self) -> &[ManifestEntry] {
        let end = self.manifest.partition_point(|entry| !entry.reference_only);
        let selected = &self.manifest[..end];
        if let Some((first, rest)) = selected.split_first()
            && first.source.scope.starts_with("checkpoint:")
            && Some(first.source.id.as_str()) == self.basis
            && rest.first().is_none_or(|next| next.unit != first.unit)
        {
            return rest;
        }
        selected
    }

    fn digest(&self, entries: &[ManifestEntry]) -> Result<[u8; 32]> {
        let mut hash = Sha256::new();
        hash.update(serde_json::to_vec(&(
            self.head,
            self.basis,
            self.selection,
            self.mode,
        ))?);
        // Absolute ordinals change when a provider adds framing. Keep the
        // actual grouping and ordered, versioned sources instead.
        let mut previous = None;
        for entry in entries {
            hash.update(serde_json::to_vec(&(
                &entry.thread_id,
                &entry.source,
                previous != Some(entry.unit),
            ))?);
            previous = Some(entry.unit);
        }
        Ok(hash.finalize().into())
    }

    fn includes(&self, batch: &Batch) -> Result<bool> {
        let n = batch.count;
        let entries = self.selected();
        Ok(n > 0
            && n <= entries.len()
            && entries
                .get(n)
                .is_none_or(|next| next.unit != entries[n - 1].unit)
            && self.digest(&entries[..n])? == batch.digest)
    }
}

pub(super) struct BatchGuard<'a> {
    owner: &'a Owner,
    batch: Arc<Batch>,
}
impl BatchGuard<'_> {
    pub(super) fn publication(&self) -> Arc<Publication> {
        self.batch.publication.clone()
    }
}
impl Drop for BatchGuard<'_> {
    fn drop(&mut self) {
        self.owner.activity.lock().unwrap().batch = None;
        self.batch.publication.settled();
    }
}

#[derive(Default)]
pub(crate) struct ContextCompactionCoordinator {
    owners: Arc<Mutex<HashMap<(String, String), Weak<Owner>>>>,
    released: pioneer_postgres_pools::WorkSignal,
}
struct OwnerReference {
    owner: Arc<Owner>,
    registry: Weak<Mutex<HashMap<(String, String), Weak<Owner>>>>,
    key: (String, String),
}
impl Drop for OwnerReference {
    fn drop(&mut self) {
        if let Some(registry) = self.registry.upgrade() {
            if let Ok(mut registry) = registry.lock() {
                // Acquisition upgrades the weak reference under this same lock.
                // Every waiter owns this guard, including cancelled waiters.
                if Arc::strong_count(&self.owner) == 1
                    && registry
                        .get(&self.key)
                        .is_some_and(|owner| owner.ptr_eq(&Arc::downgrade(&self.owner)))
                {
                    registry.remove(&self.key);
                }
            }
        }
    }
}
pub(crate) struct ContextCompactionLease {
    reference: OwnerReference,
    cancellation: CancellationToken,
    guard: Option<OwnedMutexGuard<()>>,
    priority: ContextWorkPriority,
    overlapped: bool,
    released: pioneer_postgres_pools::WorkSignal,
}
impl ContextCompactionLease {
    pub(crate) fn cancellation(&self) -> CancellationToken {
        self.cancellation.clone()
    }

    #[cfg(test)]
    pub(crate) async fn wait_for_next_foreground(&self) {
        self.reference.owner.foreground_arrived.notified().await;
    }

    pub(super) fn overlapped_batch(&self) -> bool {
        self.overlapped
    }

    pub(super) fn announce(&self, work: Work<'_>) -> Result<Option<BatchGuard<'_>>> {
        debug_assert!(self.priority == ContextWorkPriority::Background);
        let selected = work.selected();
        let batch = Arc::new(Batch {
            count: selected.len(),
            digest: work.digest(selected)?,
            publication: Arc::default(),
        });
        let owner = self.reference.owner.as_ref();
        let mut activity = owner.activity.lock().unwrap();
        if activity.readers != 0 {
            return Ok(None);
        }
        debug_assert!(activity.batch.is_none());
        activity.batch = Some(batch.clone());
        Ok(Some(BatchGuard { owner, batch }))
    }

    // Only called after a complete request failed sizing. No new batch can
    // be admitted while this foreground lease is alive. Waiting never holds
    // the publication gate or a DB connection. A competing plan can finish
    // its current neutral call but cannot overwrite this writer's result.
    pub(super) async fn before_write(&self, work: Work<'_>) -> Result<()> {
        debug_assert!(self.priority == ContextWorkPriority::Foreground);
        let batch = self.reference.owner.activity.lock().unwrap().batch.clone();
        let Some(batch) = batch else { return Ok(()) };
        if batch.publication.displaced() {
            return Ok(());
        }
        let same_prefix = work.includes(&batch)?;
        let _wait = pioneer_observability::turn_startup::current_stage(if same_prefix {
            Stage::CompactionBatchWait
        } else {
            Stage::CompactionPublishWait
        });
        if same_prefix {
            batch.publication.done.cancelled().await;
        } else {
            let _publishing = batch.publication.gate.lock().await;
            batch.publication.displaced.cancel();
        }
        Ok(())
    }
}
impl Drop for ContextCompactionLease {
    fn drop(&mut self) {
        self.cancellation.cancel();
        drop(self.guard.take());
        if self.priority != ContextWorkPriority::Background {
            self.reference.owner.activity.lock().unwrap().readers -= 1;
        }
        self.released.notify();
    }
}
impl ContextCompactionCoordinator {
    pub(crate) fn release_subscription(&self) -> pioneer_postgres_pools::WorkSubscription {
        self.released.subscribe()
    }
    pub(crate) async fn acquire(
        &self,
        workspace: &str,
        thread: &str,
        priority: ContextWorkPriority,
        cancellation: &CancellationToken,
    ) -> Result<Option<ContextCompactionLease>> {
        let key = (workspace.to_owned(), thread.to_owned());
        let owner = {
            let mut registry = self
                .owners
                .lock()
                .map_err(|_| anyhow::anyhow!("context ownership unavailable"))?;
            match registry.get(&key).and_then(Weak::upgrade) {
                Some(owner) => owner,
                None => {
                    let owner = Arc::new(Owner::default());
                    registry.insert(key.clone(), Arc::downgrade(&owner));
                    owner
                }
            }
        };
        let reference = OwnerReference {
            owner,
            registry: Arc::downgrade(&self.owners),
            key,
        };
        anyhow::ensure!(
            !cancellation.is_cancelled(),
            "context preparation cancelled"
        );
        let owner = &reference.owner;
        #[cfg(test)]
        if priority == ContextWorkPriority::Foreground && owner.foreground.try_lock().is_err() {
            owner.foreground_arrived.notify_one();
        }
        let guard = match priority {
            ContextWorkPriority::Reader => None,
            ContextWorkPriority::Background => {
                let Ok(guard) = owner.background.clone().try_lock_owned() else {
                    return Ok(None);
                };
                if owner.activity.lock().unwrap().readers != 0 {
                    return Ok(None);
                }
                Some(guard)
            }
            ContextWorkPriority::Foreground => Some(tokio::select! { biased;
                _ = cancellation.cancelled() => anyhow::bail!("context preparation cancelled while waiting"),
                guard = owner.foreground.clone().lock_owned() => guard,
            }),
        };
        let overlapped = if priority != ContextWorkPriority::Background {
            let mut activity = owner.activity.lock().unwrap();
            activity.readers += 1;
            activity.batch.is_some()
        } else {
            false
        };
        Ok(Some(ContextCompactionLease {
            overlapped,
            reference,
            cancellation: cancellation.child_token(),
            priority,
            guard,
            released: self.released.clone(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn foreground_reads_during_background_and_defers_next_batch() {
        let coordinator = ContextCompactionCoordinator::default();
        let mut released = coordinator.release_subscription();
        let parent = CancellationToken::new();
        let background = coordinator
            .acquire("ws", "thread", ContextWorkPriority::Background, &parent)
            .await
            .unwrap()
            .unwrap();
        let reader = coordinator
            .acquire("ws", "thread", ContextWorkPriority::Reader, &parent)
            .await
            .unwrap()
            .unwrap();
        let foreground = coordinator
            .acquire("ws", "thread", ContextWorkPriority::Foreground, &parent)
            .await
            .unwrap()
            .unwrap();
        assert!(!background.cancellation().is_cancelled());
        drop(background);
        assert!(futures_util::FutureExt::now_or_never(released.changed()).is_some());
        drop(foreground);
        assert!(
            coordinator
                .acquire("ws", "thread", ContextWorkPriority::Background, &parent)
                .await
                .unwrap()
                .is_none()
        );
        drop(reader);
        assert!(!parent.is_cancelled());
        assert!(coordinator.owners.lock().unwrap().is_empty());
    }
    fn entries() -> Vec<ManifestEntry> {
        (0..3)
            .map(|i| ManifestEntry {
                ordinal: i,
                unit: i,
                reference_only: false,
                thread_id: "origin".into(),
                source: pioneer_compaction::SourceRef {
                    scope: "item:turn".into(),
                    id: i.to_string(),
                    version: "v1".into(),
                },
            })
            .collect()
    }
    fn selection() -> ModelSelection {
        ModelSelection {
            transport: pioneer_compaction::Transport::Api,
            instance: "p".into(),
            model: "m".into(),
            effort: None,
            service_mode: None,
            context_authority: None,
            context_window: None,
        }
    }
    fn work<'a>(selection: &'a ModelSelection, manifest: &'a [ManifestEntry]) -> Work<'a> {
        Work {
            head: Some("base"),
            basis: Some("base"),
            selection,
            mode: CompactionMode::Normal,
            manifest,
        }
    }

    #[tokio::test]
    async fn wait_only_for_one_matching_batch_and_keep_producer_on_waiter_drop() {
        let c = ContextCompactionCoordinator::default();
        let token = CancellationToken::new();
        let bg = c
            .acquire("w", "t", ContextWorkPriority::Background, &token)
            .await
            .unwrap()
            .unwrap();
        let model = selection();
        let manifest = entries();
        let batch = bg.announce(work(&model, &manifest[..2])).unwrap().unwrap();
        let fg = c
            .acquire("w", "t", ContextWorkPriority::Foreground, &token)
            .await
            .unwrap()
            .unwrap();
        assert!(fg.overlapped_batch());
        let mut explicit_basis = manifest.clone();
        let mut basis = manifest[0].clone();
        basis.source.scope = "checkpoint:owner".into();
        basis.source.id = "base".into();
        for entry in &mut explicit_basis {
            entry.unit += 7;
        }
        explicit_basis.insert(0, basis);
        assert!(
            work(&model, &explicit_basis)
                .includes(&batch.batch)
                .unwrap()
        );
        assert!(
            futures_util::FutureExt::now_or_never(fg.before_write(work(&model, &manifest)))
                .is_none()
        );
        assert!(!batch.publication().displaced());
        assert!(!bg.cancellation().is_cancelled());
        let waiting = fg.before_write(work(&model, &manifest));
        tokio::pin!(waiting);
        assert!(futures_util::FutureExt::now_or_never(waiting.as_mut()).is_none());
        drop(batch);
        waiting.await.unwrap();
        assert!(bg.announce(work(&model, &manifest)).unwrap().is_none());
    }

    #[tokio::test]
    async fn incompatible_work_never_waits_for_a_provider_and_fences_only_publication() {
        let c = ContextCompactionCoordinator::default();
        let token = CancellationToken::new();
        let bg = c
            .acquire("w", "t", ContextWorkPriority::Background, &token)
            .await
            .unwrap()
            .unwrap();
        let model = selection();
        let manifest = entries();
        let batch = bg.announce(work(&model, &manifest[..2])).unwrap().unwrap();
        let fg = c
            .acquire("w", "t", ContextWorkPriority::Foreground, &token)
            .await
            .unwrap()
            .unwrap();
        let mut changed = manifest.clone();
        changed[1].source.version = "v2".into();
        assert!(!work(&model, &manifest[..1]).includes(&batch.batch).unwrap());
        let mut atomic = manifest.clone();
        atomic[2].unit = 1;
        assert!(!work(&model, &atomic).includes(&batch.batch).unwrap());
        let mut other = model.clone();
        other.model = "other".into();
        assert!(!work(&other, &manifest).includes(&batch.batch).unwrap());
        futures_util::FutureExt::now_or_never(fg.before_write(work(&model, &changed)))
            .unwrap()
            .unwrap();
        assert!(!bg.cancellation().is_cancelled());
        assert!(batch.publication().enter().await.is_none());
    }

    #[tokio::test]
    async fn racing_commit_finishes_before_the_next_writer_can_read_the_head() {
        let c = ContextCompactionCoordinator::default();
        let token = CancellationToken::new();
        let bg = c
            .acquire("w", "t", ContextWorkPriority::Background, &token)
            .await
            .unwrap()
            .unwrap();
        let model = selection();
        let manifest = entries();
        let batch = bg.announce(work(&model, &manifest)).unwrap().unwrap();
        let publication = batch.publication();
        let writing = publication.enter().await.unwrap();
        let fg = c
            .acquire("w", "t", ContextWorkPriority::Foreground, &token)
            .await
            .unwrap()
            .unwrap();
        let waiting = fg.before_write(work(&model, &manifest[..1]));
        tokio::pin!(waiting);
        assert!(futures_util::FutureExt::now_or_never(waiting.as_mut()).is_none());
        drop(writing);
        waiting.await.unwrap();
        assert!(publication.displaced());
    }

    #[tokio::test]
    async fn cancelled_waiter_does_not_cancel_foreground_or_keep_the_context_locked() {
        let coordinator = Arc::new(ContextCompactionCoordinator::default());
        let foreground = coordinator
            .acquire(
                "ws",
                "thread",
                ContextWorkPriority::Foreground,
                &CancellationToken::new(),
            )
            .await
            .unwrap()
            .unwrap();
        let token = CancellationToken::new();
        let waiting_token = token.clone();
        let waiting_owner = coordinator.clone();
        let waiting = tokio::spawn(async move {
            waiting_owner
                .acquire(
                    "ws",
                    "thread",
                    ContextWorkPriority::Foreground,
                    &waiting_token,
                )
                .await
        });
        tokio::task::yield_now().await;
        token.cancel();
        assert!(waiting.await.unwrap().is_err());
        assert!(!foreground.cancellation().is_cancelled());
        drop(foreground);
        let next = coordinator
            .acquire(
                "ws",
                "thread",
                ContextWorkPriority::Background,
                &CancellationToken::new(),
            )
            .await
            .unwrap()
            .unwrap();
        drop(next);
        assert!(coordinator.owners.lock().unwrap().is_empty());
    }
}
