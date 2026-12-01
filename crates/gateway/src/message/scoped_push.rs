//! Connection-owned, bounded derived-value delivery. No offline subscribers.
use super::*;
use crate::authorization::{
    AuthorizationResolver, AuthorizationService, ProofResolution, ResourceAction,
};
use crate::thread::ThreadSubscriptionIdentity;
use anyhow::anyhow;
use axum::extract::ws::Message;
use pioneer_protocol::{
    TaskInboxPatch, ThreadIndicatorPatch, ThreadSectionEntry, ThreadSectionRecentPatch,
    ThreadSectionTitlePatch, ThreadSectionsPatch, WorkspacePushNotification, WorkspacePushParams,
    WorkspacePushResponse,
};
use std::{
    collections::BTreeSet,
    sync::{
        Weak,
        atomic::{AtomicU64, Ordering},
    },
};

const MAX_SCOPES: usize = 256;
const MAX_METADATA_IDS: usize = 4096;
const MAX_DIRTY_IDS: usize = 100;
const MAX_PACKET_BYTES: usize = 1024 * 1024;

const SECTION_PAGE_SIZE: usize = 64;
// At most one keyset page plus the bounded dirty set share a section frame.
// Budget the JSON encoding, including escapes, rather than raw UTF-8 bytes.
const MAX_SECTION_ROW_BYTES: usize = 4096;

fn bound_display_text(value: &mut String, characters: usize) {
    if let Some((end, _)) = value.char_indices().nth(characters) {
        *value = value[..end].to_owned();
    }
}

fn bound_section_row(mut row: ThreadSectionEntry) -> ThreadSectionEntry {
    if serde_json::to_vec(&row).is_ok_and(|bytes| bytes.len() <= MAX_SECTION_ROW_BYTES) {
        return row;
    }
    trim_section_thread(&mut row.thread);
    row
}

fn trim_section_thread(thread: &mut pioneer_protocol::Thread) {
    // Keep section membership, identity and the title prefix. Opening a row
    // uses its original ID and the ordinary canonical thread endpoint.
    if let Some(name) = &mut thread.name {
        *name = name.trim_start().chars().take(160).collect();
    }
    bound_display_text(&mut thread.preview, 80);
    bound_display_text(&mut thread.model, 24);
    bound_display_text(&mut thread.model_provider, 24);
    thread.context_authority = None;
    thread.reasoning_effort = None;
    thread.agent_nickname = None;
    thread.agent_role = None;
    thread.preview_author = None;
}

fn continuation_packet(
    packet: &WorkspacePushNotification,
    revision: u64,
) -> WorkspacePushNotification {
    WorkspacePushNotification {
        workspace_id: packet.workspace_id.clone(),
        epoch: packet.epoch.clone(),
        revision,
        snapshot: false,
        resync_required: false,
        thread_summaries: Vec::new(),
        indicators: Vec::new(),
        inbox: None,
        thread_sections: None,
    }
}

fn recovery_packet(packet: &WorkspacePushNotification, revision: u64) -> WorkspacePushNotification {
    WorkspacePushNotification {
        resync_required: true,
        ..continuation_packet(packet, revision)
    }
}

fn pack_push_frames(
    mut packet: WorkspacePushNotification,
    first_revision: u64,
    split: bool,
    encode: impl Fn(&WorkspacePushNotification) -> anyhow::Result<String>,
) -> anyhow::Result<(Vec<(WorkspacePushNotification, String)>, bool)> {
    packet.revision = first_revision;
    let mut text = encode(&packet)?;
    if text.len() <= MAX_PACKET_BYTES {
        return Ok((vec![(packet, text)], false));
    }

    // Preserve the usual atomic frame when it fits. On overflow, detach
    // directory summaries and sections from the inbox/indicator envelope.
    let metadata = if split {
        std::mem::take(&mut packet.thread_summaries)
    } else {
        Vec::new()
    };
    // The first revision always carries the section window marker, if
    // negotiated. Snapshot rows arrive in subsequent keyset pages.
    let sections = (split && !packet.snapshot)
        .then(|| packet.thread_sections.take())
        .flatten();
    text = encode(&packet)?;
    while text.len() > MAX_PACKET_BYTES
        && (packet.snapshot || packet.inbox.as_ref().is_some_and(|inbox| inbox.replace))
        && packet
            .inbox
            .as_ref()
            .is_some_and(|inbox| inbox.upserts.len() > 1)
    {
        let inbox = packet.inbox.as_mut().expect("checked inbox");
        inbox.upserts.truncate(inbox.upserts.len() / 2);
        inbox.next_cursor = inbox
            .upserts
            .last()
            .and_then(|entry| serde_json::to_string(&(&entry.completed_key, &entry.run_id)).ok());
        text = encode(&packet)?;
    }
    anyhow::ensure!(
        text.len() <= MAX_PACKET_BYTES,
        "workspace push envelope exceeds byte budget"
    );
    let mut frames = vec![(packet.clone(), text)];
    let mut refresh_tree = false;
    let mut pending = if metadata.is_empty() {
        Vec::new()
    } else {
        vec![metadata]
    };
    while let Some(mut rows) = pending.pop() {
        let mut frame = continuation_packet(&packet, first_revision + frames.len() as u64);
        frame.thread_summaries = rows;
        let text = encode(&frame)?;
        if text.len() <= MAX_PACKET_BYTES {
            frames.push((frame, text));
        } else {
            rows = frame.thread_summaries;
            if rows.len() == 1 {
                refresh_tree = true;
                continue;
            }
            let tail = rows.split_off(rows.len() / 2);
            pending.push(tail);
            pending.push(rows);
        }
    }
    if let Some(sections) = sections {
        let mut frame = continuation_packet(&packet, first_revision + frames.len() as u64);
        frame.thread_sections = Some(sections);
        let text = encode(&frame)?;
        anyhow::ensure!(
            text.len() <= MAX_PACKET_BYTES,
            "section page exceeds byte budget"
        );
        frames.push((frame, text));
    }
    Ok((frames, refresh_tree))
}

#[derive(Clone, Default)]
struct SectionState {
    window_hours: Option<u16>,
    bootstrap: Option<SectionBootstrap>,
}
#[derive(Clone)]
struct SectionBootstrap {
    after: Option<String>,
    active: Arc<HashSet<String>>,
}

#[derive(Default)]
pub(super) struct PushScopes(
    std::sync::Mutex<HashMap<ConnectionId, Arc<PushScope>>>,
    std::sync::Mutex<HashMap<UnreadBatchKey, Weak<UnreadBatch>>>,
    Arc<AtomicU64>,
);

type UnreadBatch = tokio::sync::OnceCell<HashMap<String, u64>>;
#[derive(PartialEq, Eq, Hash)]
struct UnreadBatchKey {
    workspace: String,
    principal: pioneer_protocol::PrincipalId,
    ids: Vec<String>,
    epoch: u64,
}
enum FrameDelivery {
    Sent,
    Retry,
    Retired,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FrameBackpressure {
    Abort,
    RetryUnsent,
    FinishBatch,
}

struct PushScope {
    params: WorkspacePushParams,
    principal: crate::auth::AuthenticatedSessionPrincipal,
    pending: std::sync::Mutex<Pending>,
    wake: tokio::sync::Notify,
    cancel: tokio_util::sync::CancellationToken,
}
#[derive(Default)]
struct Pending {
    generation: u64,
    unread: BTreeSet<String>,
    activity: BTreeSet<String>,
    recent: BTreeSet<String>,
    inbox: BTreeSet<String>,
    metadata: BTreeSet<String>,
    titles: BTreeSet<String>,
    metadata_seen: BTreeSet<String>,
    known_inbox: BTreeSet<String>,
    retained_cursor: Option<String>,
    retained_initialized: bool,
    recovery: bool,
    inbox_reset: bool,
    mutation_holds: usize,
    ready: Option<ReadyValues>,
}
impl Pending {
    fn enforce_limits(&mut self) {
        if self.inbox.len() > MAX_DIRTY_IDS {
            self.inbox.clear();
            self.inbox_reset = true;
            if let Some(ready) = &mut self.ready {
                ready.inbox = None;
            }
        }
        self.recovery |= self.unread.len()
            + self.activity.len()
            + self.recent.len()
            + self.metadata.union(&self.titles).count()
            > MAX_DIRTY_IDS;
        if self.recovery {
            self.unread.clear();
            self.activity.clear();
            self.recent.clear();
            self.metadata.clear();
            self.titles.clear();
            self.inbox.clear();
            self.ready = None;
        }
    }
}
#[derive(Default, Clone)]
struct ReadyValues {
    generation: u64,
    unread: HashMap<String, u64>,
    inbox: Option<TaskInboxPatch>,
}
/// Holds only a source scope, never DB capacity. Drop safely recovers a failed RPC.
pub(super) struct PushMutation {
    scope: Arc<PushScope>,
    generation: u64,
    unread_epoch: Arc<AtomicU64>,
    recheck_unread: Option<String>,
    finished: bool,
}
impl PushMutation {
    pub(super) fn finish(mut self, unread: Option<(String, u64)>, inbox: Option<TaskInboxPatch>) {
        let bounded_inbox = inbox.as_ref().is_none_or(|patch| {
            patch.upserts.len() + patch.removes.len() <= MAX_DIRTY_IDS
                && serde_json::to_vec(patch).is_ok_and(|bytes| bytes.len() <= MAX_PACKET_BYTES)
        });
        let mut pending = self.scope.pending.lock().expect("push pending poisoned");
        let unchanged = pending.generation == self.generation;
        pending.mutation_holds = pending.mutation_holds.saturating_sub(1);
        pending.generation = pending.generation.wrapping_add(1);
        let mut ready = ReadyValues {
            generation: pending.generation,
            ..Default::default()
        };
        if let Some((id, count)) = unread {
            self.unread_epoch.fetch_add(1, Ordering::SeqCst);
            pending.unread.insert(id.clone());
            if unchanged {
                ready.unread.insert(id, count);
            }
        }
        if let Some(patch) = inbox {
            let covered = patch.replace
                || (!pending.inbox_reset
                    && pending.inbox.iter().all(|id| {
                        patch.removes.contains(id)
                            || patch.upserts.iter().any(|row| &row.run_id == id)
                    }));
            if patch.replace {
                pending.inbox_reset = true;
            }
            pending.inbox.extend(patch.removes.iter().cloned());
            pending
                .inbox
                .extend(patch.upserts.iter().map(|row| row.run_id.clone()));
            if unchanged && covered && bounded_inbox {
                ready.inbox = Some(patch);
            }
        }
        pending.ready = unchanged.then_some(ready);
        pending.enforce_limits();
        self.finished = true;
        self.scope.wake.notify_one();
    }
}
impl Drop for PushMutation {
    fn drop(&mut self) {
        if !self.finished {
            let mut pending = self.scope.pending.lock().expect("push pending poisoned");
            pending.mutation_holds = pending.mutation_holds.saturating_sub(1);
            pending.generation = pending.generation.wrapping_add(1);
            if let Some(thread) = self.recheck_unread.take() {
                self.unread_epoch.fetch_add(1, Ordering::SeqCst);
                pending.unread.insert(thread);
            } else {
                pending.recovery = true;
            }
            pending.ready = None;
            pending.enforce_limits();
            self.scope.wake.notify_one();
        }
    }
}

impl PushScopes {
    fn unread_batch(&self, key: UnreadBatchKey) -> Arc<UnreadBatch> {
        let mut batches = self.1.lock().expect("unread batches poisoned");
        batches.retain(|_, batch| batch.strong_count() > 0);
        if let Some(active) = batches.get(&key).and_then(Weak::upgrade) {
            return active;
        }
        let batch = Arc::new(UnreadBatch::new());
        if batches.len() < MAX_SCOPES * 2 {
            batches.insert(key, Arc::downgrade(&batch));
        }
        batch
    }

    fn remove(&self, connection: ConnectionId, scope: &Arc<PushScope>) {
        let mut scopes = self.0.lock().expect("push scopes poisoned");
        if scopes
            .get(&connection)
            .is_some_and(|current| Arc::ptr_eq(current, scope))
        {
            scopes.remove(&connection);
        }
    }
}

impl MessageProcessor {
    pub(super) async fn workspace_push(
        &self,
        context: &RequestContext,
        id: RequestId,
        params: WorkspacePushParams,
    ) {
        if params.epoch.is_empty()
            || params.epoch.len() > 128
            || (params.thread_sections && !params.tree)
            || params.thread_ids.len() > MAX_METADATA_IDS
            || params.run_ids.len() > MAX_METADATA_IDS
            || params.inbox_cursor.as_deref().is_some_and(|cursor| {
                super::task_completion_inbox::decode_inbox_cursor(cursor).is_err()
            })
            || params
                .thread_ids
                .iter()
                .chain(&params.run_ids)
                .any(|id| id.is_empty() || id.len() > 128)
        {
            self.send_error(
                context.connection_id(),
                JsonRpcErrorResponse::new(Some(id), INVALID_PARAMS_CODE, "invalid push scope"),
            )
            .await;
            return;
        }
        let pending = Pending {
            known_inbox: params.run_ids.iter().cloned().collect(),
            retained_cursor: params.inbox_cursor.clone(),
            ..Default::default()
        };
        let scope = Arc::new(PushScope {
            params,
            principal: context.principal().clone(),
            pending: std::sync::Mutex::new(pending),
            wake: Default::default(),
            cancel: Default::default(),
        });
        let supported = {
            let mut scopes = self.push_scopes.0.lock().expect("push scopes poisoned");
            let unsubscribe = !scope.params.tree && !scope.params.inbox;
            let matches_workspace = scopes
                .get(&context.connection_id())
                .is_some_and(|old| old.params.workspace_id == scope.params.workspace_id);
            if !unsubscribe || matches_workspace {
                if let Some(old) = scopes.remove(&context.connection_id()) {
                    old.cancel.cancel();
                }
            }
            if !scope.params.tree && !scope.params.inbox {
                true
            } else if scopes.len() >= MAX_SCOPES {
                false
            } else {
                scopes.insert(context.connection_id(), scope.clone());
                true
            }
        };
        self.send_task_response(
            context.connection_id(),
            id,
            &WorkspacePushResponse { supported },
        )
        .await;
        if supported && (scope.params.tree || scope.params.inbox) {
            let processor = self.clone();
            let connection = context.connection_id();
            tokio::spawn(async move {
                processor.run_push_scope(connection, scope).await;
            });
        }
    }

    pub(super) fn begin_push_mutation(
        &self,
        connection: ConnectionId,
        workspace: &str,
        tree: bool,
    ) -> Option<PushMutation> {
        let scopes = self.push_scopes.0.lock().expect("push scopes poisoned");
        let scope = scopes.get(&connection)?.clone();
        if scope.params.workspace_id != workspace
            || (tree && !scope.params.tree)
            || (!tree && !scope.params.inbox)
        {
            return None;
        }
        let mut pending = scope.pending.lock().expect("push pending poisoned");
        pending.generation = pending.generation.wrapping_add(1);
        // Existing WebSocket domain dispatch serializes source RPCs; this is
        // a scalar operation hold, not a queue or an independently scheduled job.
        pending.mutation_holds += 1;
        pending.ready = None;
        let generation = pending.generation;
        drop(pending);
        Some(PushMutation {
            scope,
            generation,
            unread_epoch: self.push_scopes.2.clone(),
            recheck_unread: None,
            finished: false,
        })
    }

    pub(super) fn begin_thread_read_push_mutation(
        &self,
        connection: ConnectionId,
        workspace: &str,
        thread: &str,
    ) -> Option<PushMutation> {
        let mut mutation = self.begin_push_mutation(connection, workspace, true)?;
        if mutation.scope.params.thread_sections {
            // A rejected read or a failed count after commit affects only this
            // thread. Re-enter the normal authorized unread delta path.
            mutation.recheck_unread = Some(thread.to_owned());
        }
        Some(mutation)
    }

    pub(super) fn dirty_push_inbox(
        &self,
        workspace: &str,
        principal: Option<&pioneer_protocol::PrincipalId>,
        exclude: Option<ConnectionId>,
    ) {
        let scopes = self.push_scopes.0.lock().expect("push scopes poisoned");
        for (connection, scope) in scopes.iter() {
            if Some(*connection) == exclude
                || !scope.params.inbox
                || scope.params.workspace_id != workspace
                || principal.is_some_and(|id| id != &scope.principal.principal_id)
            {
                continue;
            }
            let mut pending = scope.pending.lock().expect("push pending poisoned");
            pending.generation = pending.generation.wrapping_add(1);
            pending.ready = None;
            pending.inbox_reset = true;
            pending.inbox.clear();
            scope.wake.notify_one();
        }
    }

    pub(super) fn dirty_push_peers(
        &self,
        context: &RequestContext,
        workspace: &str,
        unread: Option<&str>,
        run: Option<&str>,
    ) {
        self.dirty_push_except(
            workspace,
            unread,
            None,
            run,
            false,
            Some(&context.principal().principal_id),
            Some(context.connection_id()),
            false,
        );
    }

    /// Called after durable domain commits. Repetition unions keys; no event queue.
    pub(super) fn dirty_push(
        &self,
        workspace: &str,
        unread: Option<&str>,
        activity: Option<&str>,
        run: Option<&str>,
        recovery: bool,
        principal: Option<&pioneer_protocol::PrincipalId>,
    ) {
        self.dirty_push_except(
            workspace,
            unread,
            activity,
            run,
            recovery,
            principal,
            None,
            unread.is_some(),
        );
    }

    fn dirty_push_except(
        &self,
        workspace: &str,
        unread: Option<&str>,
        activity: Option<&str>,
        run: Option<&str>,
        recovery: bool,
        principal: Option<&pioneer_protocol::PrincipalId>,
        exclude: Option<ConnectionId>,
        metadata: bool,
    ) {
        if unread.is_some() || recovery {
            self.push_scopes.2.fetch_add(1, Ordering::SeqCst);
        }
        let scopes = self.push_scopes.0.lock().expect("push scopes poisoned");
        for (connection, scope) in scopes.iter() {
            if Some(*connection) == exclude
                || scope.params.workspace_id != workspace
                || principal.is_some_and(|p| p != &scope.principal.principal_id)
            {
                continue;
            }
            if !recovery
                && !(scope.params.tree && (unread.is_some() || activity.is_some()))
                && !(scope.params.inbox && run.is_some())
            {
                continue;
            }
            let mut pending = scope.pending.lock().expect("push pending poisoned");
            pending.generation = pending.generation.wrapping_add(1);
            pending.ready = None;
            if scope.params.tree {
                if let Some(id) = unread {
                    pending.unread.insert(id.to_owned());
                    if metadata {
                        pending.metadata.insert(id.to_owned());
                        if !scope.params.thread_sections {
                            if pending.metadata_seen.len() < MAX_METADATA_IDS {
                                pending.metadata_seen.insert(id.to_owned());
                            } else if !pending.metadata_seen.contains(id) {
                                pending.recovery = true;
                            }
                        }
                    }
                }
                if let Some(id) = activity {
                    pending.activity.insert(id.to_owned());
                }
            }
            if scope.params.inbox {
                if let Some(id) = run {
                    pending.inbox.insert(id.to_owned());
                }
            }
            pending.recovery |= recovery;
            pending.enforce_limits();
            scope.wake.notify_one();
        }
    }

    pub(super) async fn notify_thread_title_changed(&self, workspace: &str, thread: &str) {
        let mut legacy = self
            .session_manager
            .connection_ids_for_workspace(workspace)
            .await;
        {
            let scopes = self.push_scopes.0.lock().expect("push scopes poisoned");
            for (connection, scope) in scopes
                .iter()
                .filter(|(_, scope)| scope.params.workspace_id == workspace && scope.params.tree)
            {
                let mut pending = scope.pending.lock().expect("push pending poisoned");
                pending.generation = pending.generation.wrapping_add(1);
                pending.ready = None;
                if scope.params.thread_sections {
                    pending.titles.insert(thread.to_owned());
                    legacy.retain(|id| id != connection);
                } else {
                    pending.recovery = true;
                }
                pending.enforce_limits();
                scope.wake.notify_one();
            }
        }
        let notification = ThreadTreeChangedNotification {
            workspace_id: workspace.to_owned(),
        };
        self.send_notification_to_reauthorized_workspace_connections(
            workspace,
            events::THREAD_TREE_CHANGED,
            &notification,
            legacy,
        )
        .await;
    }

    pub(super) fn dirty_recent_activity(&self, workspace: &str, thread: &str) {
        self.queue_recent_activity(workspace, thread, false);
    }

    pub(super) fn dirty_recent_resume(&self, workspace: &str, thread: &str) {
        self.queue_recent_activity(workspace, thread, true);
    }

    fn queue_recent_activity(&self, workspace: &str, thread: &str, recent_only: bool) {
        let scopes = self.push_scopes.0.lock().expect("push scopes poisoned");
        for scope in scopes
            .values()
            .filter(|scope| scope.params.workspace_id == workspace && scope.params.thread_sections)
        {
            let mut pending = scope.pending.lock().expect("push pending poisoned");
            pending.generation = pending.generation.wrapping_add(1);
            pending.ready = None;
            let ids = if recent_only {
                &mut pending.recent
            } else {
                &mut pending.activity
            };
            ids.insert(thread.to_owned());
            pending.enforce_limits();
            scope.wake.notify_one();
        }
    }

    pub(super) fn dirty_recent_window(&self, workspace: &str) {
        let scopes = self.push_scopes.0.lock().expect("push scopes poisoned");
        for scope in scopes
            .values()
            .filter(|scope| scope.params.workspace_id == workspace && scope.params.thread_sections)
        {
            let mut pending = scope.pending.lock().expect("push pending poisoned");
            pending.generation = pending.generation.wrapping_add(1);
            pending.recovery = true;
            pending.enforce_limits();
            scope.wake.notify_one();
        }
    }

    pub(super) fn retire_push_workspace(
        &self,
        workspace: &str,
        principal: Option<&pioneer_protocol::PrincipalId>,
        keep_section_scopes: bool,
    ) {
        self.push_scopes
            .0
            .lock()
            .expect("push scopes poisoned")
            .retain(|_, scope| {
                if scope.params.workspace_id == workspace
                    && principal.is_none_or(|id| id == &scope.principal.principal_id)
                    && !(keep_section_scopes && scope.params.thread_sections)
                {
                    scope.cancel.cancel();
                    false
                } else {
                    true
                }
            });
    }

    pub(super) async fn notify_thread_unread_changed(&self, workspace: &str, thread: &str) {
        // Reuse loaded materialized metadata without cloning its timeline.
        // Only an unloaded completion needs one persisted row, never per-peer
        // metadata/history. Authorization remains the publisher's own gate.
        let visible = match self
            .thread_manager
            .loaded_thread_sidebar_visibility(workspace, thread)
            .await
        {
            Some(visibility) => visibility == pioneer_protocol::ThreadSidebarVisibility::Visible,
            None => match self.crud_store.get_thread_by_id(thread).await {
                Ok(Some(row)) if row.workspace_id == workspace => {
                    row.sidebar_visibility == "visible"
                }
                _ => {
                    // Missing/failed metadata cannot establish eligibility.
                    // Recover without accumulating an unproven sidebar ID.
                    self.dirty_push(workspace, None, None, None, true, None);
                    self.notify_thread_unread_legacy(workspace, thread).await;
                    return;
                }
            },
        };
        if !visible {
            return;
        }
        self.dirty_push(workspace, Some(thread), None, None, false, None);
        self.notify_thread_unread_legacy(workspace, thread).await;
    }

    pub(super) async fn notify_thread_materialized(&self, workspace: &str, thread: &str) {
        self.push_scopes.2.fetch_add(1, Ordering::SeqCst);
        let mut legacy = self
            .session_manager
            .connection_ids_for_workspace(workspace)
            .await;
        {
            let scopes = self.push_scopes.0.lock().expect("push scopes poisoned");
            for (connection, scope) in scopes
                .iter()
                .filter(|(_, scope)| scope.params.workspace_id == workspace && scope.params.tree)
            {
                let mut pending = scope.pending.lock().expect("push pending poisoned");
                pending.generation = pending.generation.wrapping_add(1);
                pending.ready = None;
                if scope.params.thread_sections {
                    pending.unread.insert(thread.to_owned());
                    pending.metadata.insert(thread.to_owned());
                    legacy.retain(|id| id != connection);
                } else {
                    pending.recovery = true;
                }
                pending.enforce_limits();
                scope.wake.notify_one();
            }
        }
        self.send_notification_to_reauthorized_workspace_connections(
            workspace,
            events::THREAD_TREE_CHANGED,
            &ThreadTreeChangedNotification {
                workspace_id: workspace.to_owned(),
            },
            legacy,
        )
        .await;
    }

    pub(super) async fn notify_thread_unread_legacy(&self, workspace: &str, thread: &str) {
        let notification = ThreadTreeChangedNotification {
            workspace_id: workspace.to_owned(),
        };
        let connections = self
            .session_manager
            .connection_ids_for_workspace(workspace)
            .await;
        // A scope installed after the commit sees it in its bootstrap.
        // Established section scopes receive the event through their dirty keys.
        let connections = {
            let scopes = self.push_scopes.0.lock().expect("push scopes poisoned");
            connections
                .into_iter()
                .filter(|connection| {
                    !scopes.get(connection).is_some_and(|scope| {
                        scope.params.workspace_id == workspace
                            && scope.params.tree
                            && (scope.params.thread_sections
                                || scope
                                    .pending
                                    .lock()
                                    .expect("push pending poisoned")
                                    .metadata_seen
                                    .contains(thread))
                    })
                })
                .collect()
        };
        #[cfg(test)]
        if super::turn_handlers::foreground_start::FOREGROUND_UNREAD_EXTRAS
            .try_with(|_| ())
            .is_ok()
        {
            self.completed_history_preparation_barrier
                .wait_if_armed(
                    "__foreground_start_unread_extras__",
                    &tokio_util::sync::CancellationToken::new(),
                )
                .await;
        }
        self.send_notification_to_reauthorized_workspace_connections(
            workspace,
            events::THREAD_TREE_CHANGED,
            &notification,
            connections,
        )
        .await;
    }

    pub(super) fn legacy_push_connections(
        &self,
        connections: Vec<ConnectionId>,
        tree: bool,
        inbox: bool,
    ) -> Vec<ConnectionId> {
        let scopes = self.push_scopes.0.lock().expect("push scopes poisoned");
        connections
            .into_iter()
            .filter(|id| {
                !scopes
                    .get(id)
                    .is_some_and(|s| (tree && s.params.tree) || (inbox && s.params.inbox))
            })
            .collect()
    }

    async fn run_push_scope(&self, connection: ConnectionId, scope: Arc<PushScope>) {
        let Ok(mut termination) = self
            .session_manager
            .connection_termination_receiver(connection)
            .await
        else {
            self.push_scopes.remove(connection, &scope);
            return;
        };
        let Ok(mut scope_changes) = self
            .session_manager
            .connection_scope_receiver(connection)
            .await
        else {
            self.push_scopes.remove(connection, &scope);
            return;
        };
        // Every helper below inherits Maintenance, including authorization SQL.
        let mut processor = self.clone();
        processor.crud_store = Arc::new(self.crud_store.with_maintenance_access());
        let mut revision = 0_u64;
        let mut retry_dirty = false;
        let mut wait_for_mutation = false;
        let mut section_state = SectionState::default();
        'scope: loop {
            if (revision != 0 && !retry_dirty && section_state.bootstrap.is_none())
                || wait_for_mutation
            {
                tokio::select! {
                    _ = scope.cancel.cancelled() => break,
                    _ = termination.changed() => break,
                    _ = scope_changes.changed() => break,
                    _ = scope.wake.notified() => {},
                }
            }
            if scope.cancel.is_cancelled() {
                break;
            }
            let (
                generation,
                unread,
                activity,
                recent,
                runs,
                metadata_ids,
                title_ids,
                recovery,
                inbox_reset,
                ready,
            ) = {
                let mut pending = scope.pending.lock().expect("push pending poisoned");
                if pending.mutation_holds != 0 {
                    wait_for_mutation = true;
                    continue;
                }
                wait_for_mutation = false;
                let values = (
                    pending.generation,
                    std::mem::take(&mut pending.unread),
                    std::mem::take(&mut pending.activity),
                    std::mem::take(&mut pending.recent),
                    std::mem::take(&mut pending.inbox),
                    std::mem::take(&mut pending.metadata),
                    std::mem::take(&mut pending.titles),
                    pending.recovery,
                    std::mem::take(&mut pending.inbox_reset),
                    pending.ready.take(),
                );
                pending.recovery = false;
                values
            };
            let snapshot = revision == 0;
            if !snapshot
                && !recovery
                && !inbox_reset
                && unread.is_empty()
                && activity.is_empty()
                && recent.is_empty()
                && runs.is_empty()
                && metadata_ids.is_empty()
                && title_ids.is_empty()
                && section_state.bootstrap.is_none()
            {
                continue;
            }
            let result = if recovery {
                Err(anyhow!("push scope requires recovery"))
            } else {
                tokio::select! {
                    _ = scope.cancel.cancelled() => break,
                    _ = termination.changed() => break,
                    _ = scope_changes.changed() => break,
                    result = processor.compute_push(connection, &scope, snapshot, unread.clone(), activity.clone(), recent.clone(), runs.clone(), metadata_ids.clone(), title_ids.clone(), inbox_reset, ready.filter(|ready| ready.generation == generation), &section_state) => result,
                }
            };
            let requeue = |pending: &mut Pending| {
                pending.unread.extend(unread);
                pending.activity.extend(activity);
                pending.recent.extend(recent);
                // A source RPC's prepared delta covered the pending keys it
                // saw. It cannot replace inbox work we just put back.
                if (inbox_reset || !runs.is_empty())
                    && let Some(ready) = &mut pending.ready
                {
                    ready.inbox = None;
                }
                if !pending.inbox_reset && !inbox_reset {
                    pending.inbox.extend(runs);
                }
                pending.metadata.extend(metadata_ids);
                pending.titles.extend(title_ids);
                pending.inbox_reset |= inbox_reset;
                pending.enforce_limits();
            };
            // A stale computation of A followed by a dirty B must reconcile
            // both. Legacy streams keep their single coalesced follow-up.
            // Section pages can keep their cursor while ordinary changes fit
            // the bounded dirty set and no frame of this batch has been sent.
            let changed = {
                let mut pending = scope.pending.lock().expect("push pending poisoned");
                let changed = pending.generation != generation;
                if changed
                    && !recovery
                    && !pending.recovery
                    && (!retry_dirty || scope.params.thread_sections)
                {
                    requeue(&mut pending);
                    retry_dirty = true;
                    continue;
                }
                changed
            };
            #[cfg(test)]
            if result.is_err() || changed {
                eprintln!(
                    "push recovery: snapshot={snapshot}, dirty={changed}, retried={retry_dirty}, error={:?}",
                    result.as_ref().err()
                );
            }
            retry_dirty = false;
            let (mut packet, next_section_state, membership_changed) = match result {
                Ok(result) if !changed => result,
                _ => (
                    WorkspacePushNotification {
                        thread_sections: None,
                        workspace_id: scope.params.workspace_id.clone(),
                        epoch: scope.params.epoch.clone(),
                        revision: 0,
                        snapshot: false,
                        resync_required: true,
                        thread_summaries: Vec::new(),
                        indicators: Vec::new(),
                        inbox: None,
                    },
                    SectionState::default(),
                    false,
                ),
            };
            if let Some(inbox) = packet.inbox.as_mut() {
                let mut pending = scope.pending.lock().expect("push pending poisoned");
                // A workspace hint never disclosed another task's run ID.
                // Removes may therefore name only identities this scope knew.
                inbox.removes.retain(|id| pending.known_inbox.contains(id));
                if !inbox.replace && !packet.snapshot {
                    let additional = inbox
                        .upserts
                        .iter()
                        .filter(|entry| !pending.known_inbox.contains(&entry.run_id))
                        .count();
                    let retained = pending
                        .known_inbox
                        .iter()
                        .filter(|id| !inbox.removes.contains(id))
                        .count();
                    if retained + additional > MAX_METADATA_IDS {
                        pending.inbox_reset = true;
                        pending.inbox.clear();
                        pending.generation = pending.generation.wrapping_add(1);
                        pending.ready = None;
                        requeue(&mut pending);
                        retry_dirty = true;
                        continue;
                    }
                }
            }
            // Work may have been dirty only for a thread this client cannot
            // read, or a full candidate page may contain no section entries.
            // Neither case requires a wire revision.
            if scope.params.thread_sections
                && !packet.snapshot
                && !packet.resync_required
                && packet.thread_summaries.is_empty()
                && packet.indicators.is_empty()
                && packet.thread_sections.is_none()
                && packet.inbox.is_none()
                && !membership_changed
            {
                section_state = next_section_state;
                if section_state.bootstrap.is_some() {
                    tokio::task::yield_now().await;
                }
                continue;
            }
            let recovery = recovery_packet(&packet, revision + 1);
            let frames = pack_push_frames(
                packet,
                revision + 1,
                scope.params.thread_sections,
                |frame| {
                    processor
                        .serialize_notification(events::WORKSPACE_PUSH_CHANGED, frame)
                        .ok_or_else(|| anyhow!("cannot serialize workspace push"))
                },
            );
            let (frames, refresh_tree) = match frames {
                Ok(result) => result,
                Err(error) => {
                    #[cfg(test)]
                    eprintln!("push recovery: failed to pack frames: {error:#}");
                    let _ = error;
                    let Some(text) =
                        processor.serialize_notification(events::WORKSPACE_PUSH_CHANGED, &recovery)
                    else {
                        break;
                    };
                    (vec![(recovery.clone(), text)], false)
                }
            };
            for (index, (frame, text)) in frames.into_iter().enumerate() {
                let backpressure = match (scope.params.thread_sections, index) {
                    (true, 0) => FrameBackpressure::RetryUnsent,
                    (true, _) => FrameBackpressure::FinishBatch,
                    (false, _) => FrameBackpressure::Abort,
                };
                let sent = tokio::select! {
                    _ = scope.cancel.cancelled() => return self.push_scopes.remove(connection, &scope),
                    _ = termination.changed() => return self.push_scopes.remove(connection, &scope),
                    _ = scope_changes.changed() => return self.push_scopes.remove(connection, &scope),
                    sent = processor.send_push_frame(connection, &scope, generation, &frame, text, backpressure) => sent,
                };
                match sent {
                    Ok(FrameDelivery::Sent) => revision = frame.revision,
                    Ok(FrameDelivery::Retry) => {
                        // The client has received none of this batch. Recompute
                        // from the same cursor and revision with the merged keys.
                        let mut pending = scope.pending.lock().expect("push pending poisoned");
                        requeue(&mut pending);
                        retry_dirty = true;
                        continue 'scope;
                    }
                    Ok(FrameDelivery::Retired) => break 'scope,
                    Err(_) => {
                        processor
                            .session_manager
                            .unregister_connection(connection)
                            .await;
                        break 'scope;
                    }
                }
            }
            if refresh_tree || membership_changed {
                // Refresh the bounded tree when a row enters it or a summary
                // exceeds the frame budget. Section deltas keep their epoch.
                let hint = ThreadTreeChangedNotification {
                    workspace_id: scope.params.workspace_id.clone(),
                };
                let Some(text) =
                    processor.serialize_notification(events::THREAD_TREE_CHANGED, &hint)
                else {
                    break;
                };
                let frame = continuation_packet(&recovery, revision + 1);
                let sent = tokio::select! {
                    _ = scope.cancel.cancelled() => break,
                    _ = termination.changed() => break,
                    _ = scope_changes.changed() => break,
                    sent = processor.send_push_frame(connection, &scope, generation, &frame, text, FrameBackpressure::FinishBatch) => sent,
                };
                match sent {
                    // This is a legacy tree hint, not a numbered push packet.
                    Ok(FrameDelivery::Sent) => {}
                    Ok(FrameDelivery::Retired | FrameDelivery::Retry) => break,
                    Err(_) => {
                        processor
                            .session_manager
                            .unregister_connection(connection)
                            .await;
                        break;
                    }
                }
            }
            section_state = next_section_state;
        }
        self.push_scopes.remove(connection, &scope);
    }

    async fn send_push_frame(
        &self,
        connection: ConnectionId,
        scope: &Arc<PushScope>,
        generation: u64,
        frame: &WorkspacePushNotification,
        text: String,
        backpressure: FrameBackpressure,
    ) -> anyhow::Result<FrameDelivery> {
        enum Delivery {
            Complete(FrameDelivery),
            Capacity(crate::session::SessionOutbound),
        }
        let payload = Message::Text(text.into());
        let recovery = self
            .serialize_notification(
                events::WORKSPACE_PUSH_CHANGED,
                &recovery_packet(frame, frame.revision),
            )
            .ok_or_else(|| anyhow!("cannot serialize recovery"))?;
        let recovery = Message::Text(recovery.into());
        let mut sender: Option<crate::session::SessionOutbound> = None;
        loop {
            let watch = sender.clone();
            let capacity = watch
                .as_ref()
                .map(|sender| sender.data_capacity_changed().notified());
            tokio::pin!(capacity);
            if let Some(capacity) = capacity.as_mut().as_pin_mut() {
                capacity.enable();
            }
            let sent = self
                .session_manager
                .with_notification_outbound(
                    connection,
                    &scope.principal,
                    &scope.params.workspace_id,
                    |outbound| {
                        let scopes = self.push_scopes.0.lock().expect("push scopes poisoned");
                        if !scopes
                            .get(&connection)
                            .is_some_and(|current| Arc::ptr_eq(current, scope))
                            || scope.cancel.is_cancelled()
                        {
                            return Ok(Delivery::Complete(FrameDelivery::Retired));
                        }
                        let mut pending = scope.pending.lock().expect("push pending poisoned");
                        let changed = pending.generation != generation;
                        if backpressure == FrameBackpressure::RetryUnsent
                            && changed
                            && !frame.resync_required
                            && !pending.recovery
                        {
                            return Ok(Delivery::Complete(FrameDelivery::Retry));
                        }
                        let recover = frame.resync_required
                            || pending.recovery
                            || (changed && backpressure != FrameBackpressure::FinishBatch);
                        let message = if recover {
                            recovery.clone()
                        } else {
                            payload.clone()
                        };
                        match outbound.try_send_data(message) {
                            Ok(()) if recover => {
                                return Ok(Delivery::Complete(FrameDelivery::Retired));
                            }
                            Ok(()) => {}
                            Err(tokio::sync::mpsc::error::TrySendError::Full(_))
                                if backpressure != FrameBackpressure::Abort =>
                            {
                                return Ok(Delivery::Capacity(outbound.clone()));
                            }
                            Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                                outbound.abort();
                                anyhow::bail!("push outbound full");
                            }
                            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                                anyhow::bail!("push outbound closed");
                            }
                        }
                        if let Some(inbox) = &frame.inbox {
                            if inbox.replace || frame.snapshot {
                                pending.known_inbox.clear();
                                pending.retained_cursor = inbox.next_cursor.clone();
                                pending.retained_initialized = true;
                            }
                            for id in &inbox.removes {
                                pending.known_inbox.remove(id);
                            }
                            pending
                                .known_inbox
                                .extend(inbox.upserts.iter().map(|entry| entry.run_id.clone()));
                        }
                        Ok(Delivery::Complete(FrameDelivery::Sent))
                    },
                )
                .await?;
            match sent {
                Some(Delivery::Complete(delivery)) => return Ok(delivery),
                Some(Delivery::Capacity(outbound)) if sender.is_none() => {
                    // Retry with the notification armed before trusting Full.
                    // Capacity may have changed since the first attempt.
                    sender = Some(outbound);
                }
                Some(Delivery::Capacity(_)) => {
                    if let Some(capacity) = capacity.as_mut().as_pin_mut() {
                        capacity.await;
                    }
                }
                None => return Ok(FrameDelivery::Retired),
            }
        }
    }

    async fn compute_push(
        &self,
        connection: ConnectionId,
        scope: &PushScope,
        snapshot: bool,
        unread: BTreeSet<String>,
        activity: BTreeSet<String>,
        recent: BTreeSet<String>,
        runs: BTreeSet<String>,
        metadata_ids: BTreeSet<String>,
        title_ids: BTreeSet<String>,
        inbox_reset: bool,
        ready: Option<ReadyValues>,
        section_state: &SectionState,
    ) -> anyhow::Result<(WorkspacePushNotification, SectionState, bool)> {
        let principal = self
            .session_manager
            .connection_principal(connection)
            .await?;
        anyhow::ensure!(
            principal.as_ref() == &scope.principal,
            "push identity changed"
        );
        if let Some(auth) = &self.auth_service {
            auth.validate_session_lease_with_database(
                &principal,
                &self.crud_store.database_connection(),
            )
            .await?;
        }
        let workspace = &scope.params.workspace_id;
        anyhow::ensure!(
            self.session_manager
                .connection_workspace_id(connection)
                .await
                .as_deref()
                == Some(workspace.as_str()),
            "push workspace changed"
        );
        let resolver = AuthorizationResolver::new((*self.crud_store).clone());
        let gate = AuthorizationService::new().authorize_action(
            principal.kind,
            principal.role_key.as_ref(),
            ResourceAction::WorkspaceRead,
        );
        let ProofResolution::Authorized(workspace_proof) = resolver
            .authorize_workspace(&principal, &gate, ResourceAction::WorkspaceRead, workspace)
            .await?
        else {
            anyhow::bail!("push workspace revoked");
        };
        let section_dirty: Vec<_> = unread.union(&activity).cloned().collect();
        let unread = if snapshot && scope.params.tree {
            scope.params.thread_ids.iter().cloned().collect()
        } else {
            unread
        };
        let activity = if snapshot && scope.params.tree {
            scope.params.thread_ids.iter().cloned().collect()
        } else {
            activity
        };
        let snapshot_active = if snapshot && scope.params.thread_sections {
            Some(Arc::new(
                resolver
                    .running_task_roots(&principal, workspace, None)
                    .await?
                    .into_iter()
                    .collect::<HashSet<_>>(),
            ))
        } else {
            None
        };
        let in_directory =
            |id: &String| !scope.params.thread_sections || scope.params.thread_ids.contains(id);
        let candidates: BTreeSet<_> = unread
            .union(&activity)
            .filter(|id| in_directory(id))
            .chain(metadata_ids.iter())
            .chain(title_ids.iter())
            .cloned()
            .collect();
        let thread_gate = AuthorizationService::new().authorize_action(
            principal.kind,
            principal.role_key.as_ref(),
            ResourceAction::ThreadRead,
        );
        let mut authorized = Vec::new();
        for thread in candidates {
            // Resolve an explicit proof, retaining unavailable as an error:
            // a transient SQL/auth failure is not a safely irrelevant denial.
            let mut resolution = resolver
                .authorize_thread(
                    &principal,
                    &thread_gate,
                    ResourceAction::ThreadRead,
                    &thread,
                    Some(workspace),
                )
                .await?;
            if matches!(
                resolution.denial(),
                Some(crate::authorization::AuthorizationDecision::Deny {
                    reason: crate::authorization::DenyReason::MissingAuthoritativeResource,
                    ..
                })
            ) {
                // thread/tree can include the connection's draft before its
                // first committed turn. It has no durable indicators to send.
                if scope.params.thread_ids.contains(&thread)
                    && self
                        .thread_manager
                        .authorize_runtime_draft(
                            connection,
                            &ThreadSubscriptionIdentity::new(
                                principal.principal_id.clone(),
                                principal.session_id.clone(),
                            ),
                            &thread,
                            Some(workspace),
                        )
                        .await
                        .is_some()
                {
                    continue;
                }
                resolution = resolver
                    .authorize_internal_thread_via_root(
                        &principal,
                        &thread_gate,
                        ResourceAction::ThreadRead,
                        &thread,
                        Some(workspace),
                    )
                    .await?;
            }
            if !matches!(resolution, ProofResolution::Authorized(_)) {
                if scope.params.thread_ids.contains(&thread) {
                    anyhow::bail!("push thread scope changed");
                }
                continue;
            }
            authorized.push(thread);
        }
        let mut metadata = Vec::new();
        let mut titles = Vec::new();
        let mut outside_visible_rows = HashSet::new();
        for thread_id in metadata_ids
            .union(&title_ids)
            .filter(|id| authorized.contains(id))
        {
            if let Some(thread) = self.crud_store.get_thread_model(thread_id).await? {
                anyhow::ensure!(
                    thread.workspace_id == *workspace,
                    "metadata workspace changed"
                );
                let visible =
                    thread.sidebar_visibility == pioneer_protocol::ThreadSidebarVisibility::Visible;
                if visible && title_ids.contains(thread_id) {
                    titles.push(ThreadSectionTitlePatch {
                        thread_id: thread.id.clone(),
                        name: thread
                            .name
                            .as_deref()
                            .map(|name| name.trim_start().chars().take(160).collect()),
                        updated_at: thread.updated_at,
                    });
                }
                if !in_directory(thread_id) {
                    if visible {
                        outside_visible_rows.insert(thread_id.as_str());
                    }
                    continue;
                }
                let original_preview_len = thread.preview.len();
                let thread = thread.into_directory_summary();
                metadata.push(pioneer_protocol::ThreadMetadataPatch {
                    preview_truncated: thread.preview.len() < original_preview_len,
                    thread,
                });
            } else {
                anyhow::bail!("metadata removed");
            }
        }
        // Publication and rename can promote an outside row into the bounded
        // directory. Check only visible authorized misses, using the same
        // ordering and runtime draft merge as thread/tree.
        let membership_changed = if outside_visible_rows.is_empty() {
            false
        } else {
            self.thread_tree_includes_any(
                &workspace_proof,
                connection,
                &ThreadSubscriptionIdentity::new(
                    principal.principal_id.clone(),
                    principal.session_id.clone(),
                ),
                &outside_visible_rows,
            )
            .await?
        };
        let ready = ready.unwrap_or_default();
        let unread_ids: Vec<_> = authorized
            .iter()
            .filter(|id| {
                in_directory(id) && unread.contains(*id) && !ready.unread.contains_key(*id)
            })
            .cloned()
            .collect();
        let activity_ids: Vec<_> = authorized
            .iter()
            .filter(|id| in_directory(id) && activity.contains(*id))
            .cloned()
            .collect();
        let unread_epoch = (!snapshot).then(|| self.push_scopes.2.load(Ordering::SeqCst));
        let mut counts = self
            .push_unread_counts(
                &principal.principal_id,
                workspace,
                &unread_ids,
                unread_epoch,
            )
            .await?;
        counts.extend(ready.unread);
        let active = if let Some(active) = &snapshot_active {
            activity_ids
                .iter()
                .filter(|id| active.contains(*id))
                .cloned()
                .collect()
        } else {
            resolver
                .running_task_thread_ids(&principal, workspace, &activity_ids)
                .await?
        };
        let known_unread = authorized
            .iter()
            .filter(|id| in_directory(id) && unread.contains(*id))
            .map(|id| (id.clone(), counts.get(id).copied().unwrap_or(0)))
            .chain(counts.iter().map(|(id, count)| (id.clone(), *count)))
            .collect::<HashMap<_, _>>();
        let known_running = activity_ids
            .iter()
            .map(|id| (id.clone(), active.contains(id)))
            .collect::<HashMap<_, _>>();
        let indicators = authorized
            .into_iter()
            .filter(|id| in_directory(id) && (unread.contains(id) || activity.contains(id)))
            .map(|thread_id| ThreadIndicatorPatch {
                unread_count: unread
                    .contains(&thread_id)
                    .then(|| counts.get(&thread_id).copied().unwrap_or(0)),
                has_running_tasks: activity
                    .contains(&thread_id)
                    .then(|| active.contains(&thread_id)),
                thread_id,
            })
            .collect();
        // Cached values come only from this exact authorized source RPC. The
        // captured scope/generation must survive the whole operation; any ACL
        // signal retires the scope, any dirty event invalidates the cache, and
        // the final enqueue checks current principal/workspace/lease expiry.
        // This cache is never reused across connections or authorization scopes.
        let inbox = if scope.params.inbox
            && ready
                .inbox
                .as_ref()
                .is_some_and(|patch| (!(snapshot || inbox_reset)) || patch.replace)
        {
            ready.inbox
        } else if scope.params.inbox && (snapshot || inbox_reset || !runs.is_empty()) {
            let gate = AuthorizationService::new().authorize_action(
                principal.kind,
                principal.role_key.as_ref(),
                ResourceAction::TaskRead,
            );
            anyhow::ensure!(
                !matches!(gate, crate::authorization::ActionGateDecision::Deny { .. }),
                "push inbox denied"
            );
            let access = pioneer_crud::TaskCompletionInboxAccess {
                workspace_id: workspace,
                principal_id: principal.principal_id.as_str(),
                absolute: matches!(
                    gate,
                    crate::authorization::ActionGateDecision::AllowAbsolute
                ),
            };
            let db = self.crud_store.database_connection();
            let ids: Vec<_> = if snapshot {
                scope.params.run_ids.clone()
            } else {
                runs.into_iter().collect()
            };
            let reset = snapshot || inbox_reset;
            let retained_cursor = scope
                .pending
                .lock()
                .expect("push pending poisoned")
                .retained_cursor
                .clone();
            let (rows, total) = if !reset {
                self.crud_store
                    .task_completion_inbox_patch(&access, &ids)
                    .await?
            } else {
                let (retained_count, initialized) = {
                    let pending = scope.pending.lock().expect("push pending poisoned");
                    (pending.known_inbox.len(), pending.retained_initialized)
                };
                let frontier = retained_cursor
                    .as_deref()
                    .map(super::task_completion_inbox::decode_inbox_cursor)
                    .transpose()?;
                let cap = if !initialized && retained_count == 0 && frontier.is_none() {
                    30
                } else {
                    MAX_METADATA_IDS
                };
                let read = db.begin_read().await?;
                let mut rows = Vec::new();
                {
                    let mut before: Option<(String, String)> = None;
                    while rows.len() < cap {
                        let limit = (cap - rows.len()).min(100);
                        let page = pioneer_crud::list_task_completion_inbox(
                            &read,
                            &access,
                            before.as_ref().map(|(key, id)| (key.as_str(), id.as_str())),
                            limit,
                        )
                        .await?;
                        let count = page.len();
                        before = page
                            .last()
                            .map(|row| (row.completed_key.clone(), row.run_id.clone()));
                        let crossed_frontier = frontier.as_ref().is_some_and(|frontier| {
                            before.as_ref().is_some_and(|key| key <= frontier)
                        });
                        rows.extend(page.into_iter().filter(|row| {
                            frontier.as_ref().is_none_or(|(key, id)| {
                                (&row.completed_key, &row.run_id) >= (key, id)
                            })
                        }));
                        if count < limit || crossed_frontier {
                            break;
                        }
                    }
                }
                let total =
                    pioneer_crud::count_unread_task_completion_inbox(&read, &access).await?;
                read.commit().await?;
                (rows, total)
            };
            let next_cursor = if reset && total > rows.len() as u64 {
                if rows.len() < MAX_METADATA_IDS && retained_cursor.is_some() {
                    retained_cursor.clone()
                } else {
                    rows.last()
                        .map(|row| serde_json::to_string(&(&row.completed_key, &row.run_id)))
                        .transpose()?
                }
            } else {
                None
            };
            let members: HashSet<_> = rows.iter().map(|row| row.run_id.clone()).collect();
            let removes = ids.into_iter().filter(|id| !members.contains(id)).collect();
            let mut seen = HashSet::new();
            let mut upserts = Vec::new();
            for row in rows {
                if !seen.insert(row.run_id.clone()) {
                    continue;
                }
                anyhow::ensure!(
                    !self
                        .authorized_task_notification_recipients(
                            &row.task_id,
                            workspace,
                            vec![connection]
                        )
                        .await
                        .is_empty(),
                    "push task scope changed"
                );
                upserts.push(super::task_completion_inbox::completion_inbox_entry(
                    workspace, row,
                )?);
            }
            Some(TaskInboxPatch {
                replace: reset,
                upserts,
                removes,
                unread_count: total,
                next_cursor,
            })
        } else {
            None
        };
        anyhow::ensure!(
            self.session_manager
                .connection_principal(connection)
                .await?
                .as_ref()
                == &scope.principal,
            "push identity changed"
        );
        let mut next = section_state.clone();
        let thread_sections = if !scope.params.thread_sections {
            None
        } else if snapshot {
            let window_hours = pioneer_crud::workspace_repository::recent_window_overrides(
                &self.crud_store.database_connection(),
                std::slice::from_ref(workspace),
            )
            .await?
            .get(workspace)
            .copied()
            .unwrap_or(self.default_recent_window_hours);
            next.window_hours = Some(window_hours);
            next.bootstrap = thread_gate
                .permits_resource_resolution()
                .then(|| SectionBootstrap {
                    after: None,
                    active: snapshot_active.expect("opt-in snapshot resolves active roots"),
                });
            Some(ThreadSectionsPatch {
                recent_activity: Vec::new(),
                titles,
                window_hours: Some(window_hours),
                snapshot_end: !thread_gate.permits_resource_resolution(),
                upserts: Vec::new(),
            })
        } else {
            let window = next.window_hours.expect("section bootstrap configured");
            let cutoff = chrono::Utc::now().timestamp() - i64::from(window) * 3600;
            let principal_filter = match thread_gate {
                crate::authorization::ActionGateDecision::AllowAbsolute => None,
                crate::authorization::ActionGateDecision::Deny { .. } => {
                    next.bootstrap = None;
                    return Ok((
                        WorkspacePushNotification {
                            thread_sections: None,
                            workspace_id: workspace.clone(),
                            epoch: scope.params.epoch.clone(),
                            revision: 0,
                            snapshot,
                            resync_required: false,
                            thread_summaries: metadata,
                            indicators,
                            inbox,
                        },
                        next,
                        membership_changed,
                    ));
                }
                _ => Some(&principal.principal_id),
            };
            let mut upserts = Vec::new();
            if let Some(bootstrap) = &section_state.bootstrap {
                let page = self
                    .crud_store
                    .thread_activity_candidates(
                        workspace,
                        principal_filter,
                        bootstrap.after.as_deref(),
                        None,
                    )
                    .await?;
                let frontier = (page.len() == SECTION_PAGE_SIZE)
                    .then(|| page.last().expect("nonempty full page").0.clone());
                let page: Vec<_> = page
                    .into_iter()
                    .filter(|(id, _)| !section_dirty.contains(id))
                    .collect();
                let running = page
                    .iter()
                    .map(|(id, _)| (id.clone(), bootstrap.active.contains(id)))
                    .collect::<HashMap<_, _>>();
                upserts = self
                    .thread_section_entries(
                        &principal,
                        workspace,
                        cutoff,
                        page,
                        &known_unread,
                        &running,
                        None,
                        true,
                    )
                    .await?;
                next.bootstrap = frontier.map(|after| SectionBootstrap {
                    after: Some(after),
                    active: bootstrap.active.clone(),
                });
            }
            if !section_dirty.is_empty() {
                let page = self
                    .crud_store
                    .thread_activity_candidates(
                        workspace,
                        principal_filter,
                        None,
                        Some(&section_dirty),
                    )
                    .await?;
                let unknown = page
                    .iter()
                    .filter(|(id, _)| !known_running.contains_key(id))
                    .map(|(id, _)| id.clone())
                    .collect::<Vec<_>>();
                let other_active = resolver
                    .running_task_thread_ids(&principal, workspace, &unknown)
                    .await?
                    .into_iter()
                    .collect::<HashSet<_>>();
                let mut running = known_running;
                running.extend(unknown.into_iter().map(|id| {
                    let is_running = other_active.contains(&id);
                    (id, is_running)
                }));
                if let Some(bootstrap) = &mut next.bootstrap {
                    let active = Arc::make_mut(&mut bootstrap.active);
                    for id in &section_dirty {
                        if running.get(id).copied().unwrap_or(false) {
                            active.insert(id.clone());
                        } else {
                            active.remove(id);
                        }
                    }
                }
                upserts.extend(
                    self.thread_section_entries(
                        &principal,
                        workspace,
                        cutoff,
                        page,
                        &known_unread,
                        &running,
                        unread_epoch,
                        false,
                    )
                    .await?,
                );
            }
            // A full delta already carries the timestamp. A resume by itself
            // only needs the activity and display metadata for the affected IDs.
            let recent_ids = recent
                .into_iter()
                .filter(|id| !unread.contains(id) && !activity.contains(id))
                .collect::<Vec<_>>();
            let recent_activity = self
                .thread_section_recent_activity(workspace, principal_filter, cutoff, &recent_ids)
                .await?;
            let snapshot_end = section_state.bootstrap.is_some() && next.bootstrap.is_none();
            (snapshot_end
                || !upserts.is_empty()
                || !recent_activity.is_empty()
                || !titles.is_empty())
            .then_some(ThreadSectionsPatch {
                recent_activity,
                titles,
                window_hours: None,
                snapshot_end,
                upserts,
            })
        };
        Ok((
            WorkspacePushNotification {
                thread_sections,
                workspace_id: workspace.clone(),
                epoch: scope.params.epoch.clone(),
                revision: 0,
                snapshot,
                resync_required: false,
                thread_summaries: metadata,
                indicators,
                inbox,
            },
            next,
            membership_changed,
        ))
    }

    async fn thread_section_recent_activity(
        &self,
        workspace: &str,
        principal_filter: Option<&pioneer_protocol::PrincipalId>,
        cutoff: i64,
        ids: &[String],
    ) -> anyhow::Result<Vec<ThreadSectionRecentPatch>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let activity: HashMap<_, _> = self
            .crud_store
            .thread_activity_candidates(workspace, principal_filter, None, Some(ids))
            .await?
            .into_iter()
            .filter_map(|(id, at)| {
                crate::authorization::ThreadResourceId::new(id.as_str()).ok()?;
                Some((id, at.filter(|at| *at > cutoff)?))
            })
            .collect();
        let ids = activity.keys().cloned().collect::<Vec<_>>();
        let threads = self
            .crud_store
            .thread_activity_summaries(workspace, &ids)
            .await?;
        Ok(threads
            .into_iter()
            .map(|thread| {
                let last_activity_at = activity[&thread.id];
                let mut row = ThreadSectionRecentPatch {
                    thread,
                    last_activity_at,
                };
                if !serde_json::to_vec(&row).is_ok_and(|bytes| bytes.len() <= MAX_SECTION_ROW_BYTES)
                {
                    trim_section_thread(&mut row.thread);
                }
                row
            })
            .collect())
    }

    async fn push_unread_counts(
        &self,
        principal: &pioneer_protocol::PrincipalId,
        workspace: &str,
        ids: &[String],
        epoch: Option<u64>,
    ) -> anyhow::Result<HashMap<String, u64>> {
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        let Some(epoch) = epoch else {
            return self
                .crud_store
                .unread_counts_for_threads(principal, ids)
                .await;
        };
        let mut ids = ids.to_vec();
        ids.sort_unstable();
        let batch = self.push_scopes.unread_batch(UnreadBatchKey {
            workspace: workspace.to_owned(),
            principal: principal.clone(),
            ids: ids.clone(),
            epoch,
        });
        let result = batch
            .get_or_try_init(|| self.crud_store.unread_counts_for_threads(principal, &ids))
            .await?;
        Ok(result.clone())
    }

    async fn thread_section_entries(
        &self,
        principal: &crate::auth::AuthenticatedSessionPrincipal,
        workspace: &str,
        cutoff: i64,
        candidates: Vec<(String, Option<i64>)>,
        known_unread: &HashMap<String, u64>,
        running: &HashMap<String, bool>,
        unread_epoch: Option<u64>,
        snapshot: bool,
    ) -> anyhow::Result<Vec<ThreadSectionEntry>> {
        let unread_ids = candidates
            .iter()
            .filter(|(id, _)| !known_unread.contains_key(id))
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>();
        let unread = self
            .push_unread_counts(
                &principal.principal_id,
                workspace,
                &unread_ids,
                unread_epoch,
            )
            .await?;
        let mut recent_legacy = Vec::new();
        let mut older_legacy = Vec::new();
        for (id, _) in candidates.iter().filter(|(_, at)| at.is_none()) {
            let count = known_unread
                .get(id)
                .or_else(|| unread.get(id))
                .copied()
                .unwrap_or(0);
            if count > 0 || running.get(id).copied().unwrap_or(false) {
                older_legacy.push(id.clone());
            } else {
                recent_legacy.push(id.clone());
            }
        }
        let mut legacy = self
            .crud_store
            .legacy_thread_activity(workspace, &recent_legacy, cutoff)
            .await?;
        legacy.extend(
            self.crud_store
                .legacy_thread_activity(workspace, &older_legacy, 0)
                .await?,
        );
        let values = candidates
            .into_iter()
            .filter_map(|(id, at)| {
                // IDs outside the authoritative ThreadRead domain cannot be
                // opened. The same bound reserves their JSON key budget.
                crate::authorization::ThreadResourceId::new(id.as_str()).ok()?;
                let count = known_unread
                    .get(&id)
                    .or_else(|| unread.get(&id))
                    .copied()
                    .unwrap_or(0);
                let active = running.get(&id).copied().unwrap_or(false);
                let at = at.or_else(|| legacy.get(&id).copied());
                (!snapshot || count > 0 || active || at.is_some_and(|at| at > cutoff))
                    .then_some((id, (count, active, at)))
            })
            .collect::<HashMap<_, _>>();
        let ids = values.keys().cloned().collect::<Vec<_>>();
        let summaries = self
            .crud_store
            .thread_activity_summaries(workspace, &ids)
            .await?;
        Ok(summaries
            .into_iter()
            .map(|thread| {
                let (unread_count, has_running_tasks, last_activity_at) = values[&thread.id];
                bound_section_row(ThreadSectionEntry {
                    thread,
                    unread_count,
                    has_running_tasks,
                    last_activity_at,
                })
            })
            .collect())
    }
}

#[cfg(test)]
mod section_budget_tests {
    use super::*;

    #[tokio::test]
    async fn unsent_section_page_retries_after_dirty_capacity_wait() {
        use crate::message::tests::{
            setup_postgres_workspace_manager, test_gateway_secrets, test_provider,
            test_summary_config, test_tool_loop_config,
        };
        use crate::session::test_support::{
            outbound_channel, register_authenticated_test_connection,
        };

        pioneer_postgres_test::with_database(async |fixture| {
            let (workspaces, store, workspace) = setup_postgres_workspace_manager(fixture).await;
            let sessions = Arc::new(SessionManager::new());
            let (outbound, mut receiver) = outbound_channel(2);
            let connection =
                register_authenticated_test_connection(&sessions, outbound.clone()).await;
            sessions
                .set_connection_workspace(connection, Some(workspace.clone()))
                .await;
            let scope = Arc::new(PushScope {
                params: WorkspacePushParams {
                    workspace_id: workspace.clone(),
                    epoch: "section-page".into(),
                    tree: true,
                    thread_sections: true,
                    inbox: false,
                    thread_ids: Vec::new(),
                    run_ids: Vec::new(),
                    inbox_cursor: None,
                },
                principal: (*sessions.connection_principal(connection).await.unwrap()).clone(),
                pending: Default::default(),
                wake: Default::default(),
                cancel: Default::default(),
            });
            let processor = MessageProcessor::new(
                Arc::new(ThreadManager::new("o4-mini", "openai")),
                test_provider(),
                sessions,
                workspaces,
                store,
                test_gateway_secrets(),
                test_summary_config(),
                test_tool_loop_config(),
            );
            processor
                .push_scopes
                .0
                .lock()
                .unwrap()
                .insert(connection, scope.clone());
            let frame = WorkspacePushNotification {
                workspace_id: workspace.clone(),
                epoch: scope.params.epoch.clone(),
                revision: 3,
                snapshot: false,
                resync_required: false,
                thread_summaries: Vec::new(),
                indicators: Vec::new(),
                inbox: None,
                thread_sections: Some(ThreadSectionsPatch {
                    recent_activity: Vec::new(),
                    titles: Vec::new(),
                    window_hours: None,
                    snapshot_end: true,
                    upserts: Vec::new(),
                }),
            };
            let text = processor
                .serialize_notification(events::WORKSPACE_PUSH_CHANGED, &frame)
                .unwrap();
            let filler = Message::Text("queued frame".into());
            outbound.try_send_data(filler.clone()).unwrap();
            let send = processor.send_push_frame(
                connection,
                &scope,
                0,
                &frame,
                text.clone(),
                FrameBackpressure::RetryUnsent,
            );
            tokio::pin!(send);
            assert!(futures_util::poll!(&mut send).is_pending());
            processor.dirty_push(&workspace, None, Some("affected-root"), None, false, None);
            assert_eq!(receiver.recv().await, Some(filler));
            assert!(matches!(send.await.unwrap(), FrameDelivery::Retry));
            assert!(matches!(
                receiver.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            ));
            let generation = scope.pending.lock().unwrap().generation;
            assert!(matches!(
                processor
                    .send_push_frame(
                        connection,
                        &scope,
                        generation,
                        &frame,
                        text.clone(),
                        FrameBackpressure::RetryUnsent,
                    )
                    .await
                    .unwrap(),
                FrameDelivery::Sent
            ));
            assert_eq!(
                receiver.recv().await,
                Some(Message::Text(text.clone().into()))
            );

            processor.dirty_push(&workspace, None, Some("next-root"), None, false, None);
            assert!(matches!(
                processor
                    .send_push_frame(
                        connection,
                        &scope,
                        generation,
                        &frame,
                        text.clone(),
                        FrameBackpressure::FinishBatch,
                    )
                    .await
                    .unwrap(),
                FrameDelivery::Sent
            ));
            assert_eq!(
                receiver.recv().await,
                Some(Message::Text(text.clone().into()))
            );

            scope.pending.lock().unwrap().recovery = true;
            assert!(matches!(
                processor
                    .send_push_frame(
                        connection,
                        &scope,
                        generation,
                        &frame,
                        text,
                        FrameBackpressure::FinishBatch,
                    )
                    .await
                    .unwrap(),
                FrameDelivery::Retired
            ));
            let Some(Message::Text(recovery)) = receiver.recv().await else {
                panic!("expected recovery frame");
            };
            let recovery: pioneer_protocol::JsonRpcNotification =
                serde_json::from_str(&recovery).unwrap();
            let recovery: WorkspacePushNotification =
                serde_json::from_value(recovery.params.unwrap()).unwrap();
            assert!(recovery.resync_required);
            Ok(())
        })
        .await
        .expect("run the scoped push database test");
    }

    #[test]
    fn escaped_section_rows_fit_a_full_page_and_delta() {
        let row: ThreadSectionEntry = serde_json::from_value(serde_json::json!({
            "thread": {
                "id": "\"".repeat(256), "workspace_id": "\\".repeat(256),
                "name": "\u{0001}".repeat(MAX_PACKET_BYTES),
                "preview": "\u{0002}".repeat(8192),
                "model": "\u{0003}".repeat(8192),
                "model_provider": "\u{0004}".repeat(8192),
                "status": "Idle", "mode": "Chat", "created_at": 1, "updated_at": 2,
                "turns": []
            },
            "unread_count": 1, "has_running_tasks": true, "last_activity_at": 2
        }))
        .unwrap();
        let id = row.thread.id.clone();
        let row = bound_section_row(row);
        assert_eq!(row.thread.id, id);
        assert_eq!(row.unread_count, 1);
        assert!(row.has_running_tasks);
        assert!(serde_json::to_vec(&row).unwrap().len() <= MAX_SECTION_ROW_BYTES);
        let packet = WorkspacePushNotification {
            workspace_id: row.thread.workspace_id.clone(),
            epoch: "\u{0005}".repeat(128),
            revision: u64::MAX,
            snapshot: false,
            resync_required: false,
            thread_summaries: Vec::new(),
            indicators: Vec::new(),
            inbox: None,
            thread_sections: Some(ThreadSectionsPatch {
                recent_activity: Vec::new(),
                titles: Vec::new(),
                window_hours: None,
                snapshot_end: true,
                upserts: vec![row; SECTION_PAGE_SIZE + MAX_DIRTY_IDS],
            }),
        };
        let wire =
            JsonRpcNotification::from_params(events::WORKSPACE_PUSH_CHANGED, &packet).unwrap();
        assert!(serde_json::to_vec(&wire).unwrap().len() <= MAX_PACKET_BYTES);
    }

    #[test]
    fn push_splits_canonical_summaries_and_keeps_section_completion() {
        let name = "n".repeat(600 * 1024);
        let preview = format!("{}first message", " ".repeat(512));
        let thread = |id: &str, name: &str| {
            serde_json::from_value::<pioneer_protocol::Thread>(serde_json::json!({
                "id": id, "workspace_id": "workspace", "name": name,
                "preview": preview.as_str(),
                "model": "model", "model_provider": "provider",
                "status": "Idle", "mode": "Chat", "created_at": 1, "updated_at": 2,
                "turns": []
            }))
            .unwrap()
        };
        let mut packet: WorkspacePushNotification = serde_json::from_value(serde_json::json!({
            "workspaceId": "workspace", "epoch": "epoch", "revision": 0,
            "snapshot": false, "resyncRequired": false, "indicators": []
        }))
        .unwrap();
        let oversized_name = "o".repeat(MAX_PACKET_BYTES);
        packet.thread_summaries = [("a", name.as_str()), ("b", &name), ("c", &oversized_name)]
            .into_iter()
            .map(|(id, name)| pioneer_protocol::ThreadMetadataPatch {
                thread: thread(id, name),
                preview_truncated: false,
            })
            .collect();
        packet.thread_sections = Some(ThreadSectionsPatch {
            recent_activity: Vec::new(),
            titles: Vec::new(),
            window_hours: None,
            snapshot_end: true,
            upserts: Vec::new(),
        });
        let (frames, needs_tree_refresh) = pack_push_frames(packet, 3, true, |frame| {
            Ok(serde_json::to_string(&JsonRpcNotification::from_params(
                events::WORKSPACE_PUSH_CHANGED,
                frame,
            )?)?)
        })
        .unwrap();
        assert!(needs_tree_refresh);
        assert!(frames.len() >= 3);
        assert!(frames.iter().enumerate().all(|(index, (frame, text))| {
            frame.revision == 3 + index as u64 && text.len() <= MAX_PACKET_BYTES
        }));
        let sent: Vec<_> = frames
            .iter()
            .flat_map(|(frame, _)| &frame.thread_summaries)
            .collect();
        assert_eq!(sent.len(), 2);
        for (row, id) in sent.into_iter().zip(["a", "b"]) {
            assert_eq!(row.thread.id, id);
            assert_eq!(row.thread.name.as_deref(), Some(name.as_str()));
            assert_eq!(row.thread.preview, preview);
            assert!(!row.preview_truncated);
        }
        assert!(
            frames
                .last()
                .unwrap()
                .0
                .thread_sections
                .as_ref()
                .unwrap()
                .snapshot_end
        );
    }
}
