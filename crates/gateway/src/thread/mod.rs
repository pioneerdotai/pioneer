pub(crate) mod replay;
use anyhow::{Context, Result, anyhow, bail};
use pioneer_config::AppConfig;
use pioneer_protocol::{
    AuthSessionId, PrincipalId, SandboxMode, SandboxPolicy, Thread, ThreadClosedNotification,
    ThreadMode, ThreadOriginKind, ThreadSidebarVisibility, ThreadStartParams, ThreadStartResponse,
    ThreadStartedNotification, ThreadStatus, ThreadUnsubscribeResponse, ThreadUnsubscribeStatus,
    Turn, TurnKind, TurnOrigin, TurnStartParams, TurnStartResponse, TurnStartedNotification,
    TurnStatus, UserInput,
};
use std::collections::{HashMap, HashSet};
use tokio::sync::RwLock;

use crate::helpers::unix_timestamp_secs;
use crate::session::ConnectionId;

const DEFAULT_SANDBOX_MODE: SandboxMode = SandboxMode::FullAccess;
const DEFAULT_THREAD_MODE: ThreadMode = ThreadMode::Message;

/// The atomic foreground admission guard rejected a competing turn.
#[derive(Debug)]
pub(crate) struct ForegroundTurnConflict;
impl std::fmt::Display for ForegroundTurnConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("thread already has a running turn")
    }
}
impl std::error::Error for ForegroundTurnConflict {}

#[derive(Debug)]
pub struct ThreadStartOutcome {
    pub(crate) subscription_incarnations: Vec<std::sync::Arc<replay::SubscriptionIncarnation>>,
    pub response: ThreadStartResponse,
    pub started_notification: ThreadStartedNotification,
    pub started_notification_connection_ids: Vec<ConnectionId>,
}

#[derive(Debug)]
pub struct TurnStartOutcome {
    pub response: TurnStartResponse,
    pub started_notification: TurnStartedNotification,
    pub started_notification_connection_ids: Vec<ConnectionId>,
    pub materialization: TurnStartMaterialization,
    pub rollback_context: TurnStartRollbackContext,
}

#[derive(Debug, Clone)]
pub struct CompletedMessageTurnStartOutcome {
    pub response: TurnStartResponse,
    pub started_notification: TurnStartedNotification,
    pub completed_notification: pioneer_protocol::TurnCompletedNotification,
    pub notification_connection_ids: Vec<ConnectionId>,
    pub materialization: TurnStartMaterialization,
    final_thread: Thread,
}

#[derive(Debug, Clone)]
pub struct TurnStartMaterialization {
    pub thread: Thread,
    pub turn: pioneer_protocol::Turn,
    pub input: Vec<pioneer_protocol::UserInput>,
    pub capabilities: Vec<pioneer_protocol::TurnCapability>,
    pub sandbox_mode: SandboxMode,
}

#[derive(Debug, Clone)]
pub struct TurnStartRollbackContext {
    pub thread_id: String,
    pub turn_id: String,
    pub previous_preview: String,
    pub previous_preview_author: Option<pioneer_protocol::TurnAuthorSnapshot>,
    pub previous_status: ThreadStatus,
    pub previous_updated_at: i64,
    pub previous_mode: ThreadMode,
    pub previous_model: String,
    pub previous_model_provider: String,
    pub previous_reasoning_effort: Option<String>,
    pub previous_context_window: Option<u64>,
    pub previous_context_authority: Option<String>,
    pub previous_sandbox_mode: SandboxMode,
}

#[derive(Debug, Clone)]
pub struct TurnFinishRollbackContext {
    pub thread_id: String,
    pub turn_id: String,
    pub previous_thread_status: ThreadStatus,
    pub previous_thread_updated_at: i64,
    pub previous_turn_status: TurnStatus,
    pub previous_turn_error: Option<String>,
}

#[derive(Debug)]
pub struct TurnFinishOutcome {
    pub thread_id: String,
    pub workspace_id: String,
    pub turn: pioneer_protocol::Turn,
    pub rollback_context: TurnFinishRollbackContext,
}

pub struct ThreadUnsubscribeOutcome {
    pub response: ThreadUnsubscribeResponse,
    pub closed_notification: Option<ThreadClosedNotification>,
    pub(crate) closed_notification_subscribers: Vec<ThreadSubscriber>,
}

pub(crate) struct LoadedTurnStartScope {
    pub(crate) workspace_id: String,
    pub(crate) mode: ThreadMode,
    pub(crate) was_runtime_draft: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct UnloadedThreadRuntime {
    pub(crate) thread_id: String,
    pub(crate) workspace_id: String,
    pub(crate) was_runtime_draft: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ThreadSubscriptionIdentity {
    pub(crate) principal_id: PrincipalId,
    pub(crate) session_id: AuthSessionId,
}

impl ThreadSubscriptionIdentity {
    pub(crate) fn new(principal_id: PrincipalId, session_id: AuthSessionId) -> Self {
        Self {
            principal_id,
            session_id,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ThreadSubscriber {
    pub(crate) connection_id: ConnectionId,
    pub(crate) identity: ThreadSubscriptionIdentity,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RuntimeDraftAccess {
    workspace_id: String,
    thread_id: String,
    visibility: Option<pioneer_protocol::ThreadVisibility>,
    owner: ThreadSubscriber,
}

impl RuntimeDraftAccess {
    pub(crate) fn workspace_id(&self) -> &str {
        self.workspace_id.as_str()
    }

    pub(crate) fn thread_id(&self) -> &str {
        self.thread_id.as_str()
    }

    pub(crate) const fn visibility(&self) -> Option<pioneer_protocol::ThreadVisibility> {
        self.visibility
    }

    pub(crate) fn owner(&self) -> &ThreadSubscriber {
        &self.owner
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ThreadEntryLifecycle {
    RuntimeDraft { owner: ThreadSubscriber },
    Durable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ThreadStartKind {
    RuntimeDraft,
    Durable,
}

struct ThreadEntry {
    thread: Thread,
    sandbox_mode: SandboxMode,
    subscribers: HashMap<ConnectionId, ThreadSubscriptionIdentity>,
    subscription_incarnations:
        HashMap<ConnectionId, std::sync::Arc<replay::SubscriptionIncarnation>>,
    lifecycle: ThreadEntryLifecycle,
}

impl ThreadEntry {
    fn authorized_draft_owner(
        &self,
        connection_id: ConnectionId,
        identity: &ThreadSubscriptionIdentity,
    ) -> Option<&ThreadSubscriber> {
        let ThreadEntryLifecycle::RuntimeDraft { owner } = &self.lifecycle else {
            return None;
        };
        (owner.connection_id == connection_id
            && &owner.identity == identity
            && self.subscribers.get(&connection_id) == Some(identity))
        .then_some(owner)
    }
}

#[derive(Default)]
struct ThreadStateManager {
    threads: HashMap<String, ThreadEntry>,
    thread_ids_by_connection: HashMap<ConnectionId, HashSet<String>>,
}

pub struct ThreadManager {
    default_model: String,
    default_model_provider: String,
    state: RwLock<ThreadStateManager>,
}

impl ThreadManager {
    pub fn new(
        default_model: impl Into<String>,
        default_model_provider: impl Into<String>,
    ) -> Self {
        Self {
            default_model: default_model.into(),
            default_model_provider: default_model_provider.into(),
            state: RwLock::new(ThreadStateManager::default()),
        }
    }

    pub(crate) fn model_defaults(&self) -> (&str, &str) {
        (&self.default_model, &self.default_model_provider)
    }

    pub fn from_app_config(config: &AppConfig) -> Self {
        Self::new(
            config
                .gateway
                .thread
                .default_model
                .clone()
                .unwrap_or_default(),
            config
                .gateway
                .thread
                .default_model_provider
                .clone()
                .unwrap_or_default(),
        )
    }

    /// Validates and prepares a new user-addressable thread without publishing
    /// it into either the in-memory subscription graph or durable storage.
    /// The caller selects the runtime-draft or immediately durable lifecycle.
    pub(crate) fn prepare_new_user_thread(
        &self,
        workspace_id: String,
        params: &ThreadStartParams,
    ) -> Result<(Thread, SandboxMode)> {
        let thread_id = params.thread_id.trim();
        if thread_id.is_empty() {
            bail!("`thread_id` is required for `thread/start`");
        }
        let workspace_id = workspace_id.trim();
        if workspace_id.is_empty() {
            bail!("`workspace_id` is required for `thread/start`");
        }
        if matches!(
            params.origin_kind,
            Some(ThreadOriginKind::TaskRun | ThreadOriginKind::System | ThreadOriginKind::Pioneer)
        ) || matches!(
            params.sidebar_visibility,
            Some(ThreadSidebarVisibility::Hidden)
        ) {
            bail!("internal thread attributes are not accepted by `thread/start`");
        }

        let trimmed_optional =
            |field: &'static str, value: Option<&str>| -> Result<Option<String>> {
                value
                    .map(|value| {
                        let value = value.trim();
                        if value.is_empty() {
                            bail!("`{field}` cannot be empty for `thread/start`");
                        }
                        Ok(value.to_owned())
                    })
                    .transpose()
            };
        let name = trimmed_optional("name", params.name.as_deref())?;
        let model = trimmed_optional("model", params.model.as_deref())?
            .unwrap_or_else(|| self.default_model.clone());
        let model_provider = trimmed_optional("model_provider", params.model_provider.as_deref())?
            .unwrap_or_else(|| self.default_model_provider.clone());
        let now = unix_timestamp_secs()? as i64;
        let sandbox_mode = params.sandbox.unwrap_or(DEFAULT_SANDBOX_MODE);

        Ok((
            Thread {
                context_window: None,
                service_mode: None,
                context_authority: None,
                id: thread_id.to_owned(),
                workspace_id: workspace_id.to_owned(),
                name,
                preview: String::new(),
                preview_author: None,
                mode: params.mode.unwrap_or(DEFAULT_THREAD_MODE),
                model,
                model_provider,
                reasoning_effort: None,
                created_at: now,
                updated_at: now,
                status: ThreadStatus::Idle,
                origin_kind: params.origin_kind.unwrap_or(ThreadOriginKind::User),
                sidebar_visibility: ThreadSidebarVisibility::Visible,
                agent_nickname: params.agent_nickname.clone(),
                agent_role: params.agent_role.clone(),
                visibility: None,
                turns: Vec::new(),
            },
            sandbox_mode,
        ))
    }

    #[cfg(test)]
    pub async fn thread_start(
        &self,
        connection_id: ConnectionId,
        workspace_id: String,
        params: ThreadStartParams,
    ) -> Result<ThreadStartOutcome> {
        self.thread_start_authenticated(
            connection_id,
            test_subscription_identity(connection_id),
            workspace_id,
            params,
        )
        .await
    }

    #[cfg(test)]
    pub(crate) async fn thread_start_authenticated(
        &self,
        connection_id: ConnectionId,
        identity: ThreadSubscriptionIdentity,
        workspace_id: String,
        params: ThreadStartParams,
    ) -> Result<ThreadStartOutcome> {
        self.thread_start_draft_authenticated(
            connection_id,
            identity,
            workspace_id,
            params,
            None,
            None,
        )
        .await
    }

    pub(crate) async fn thread_start_draft_authenticated(
        &self,
        connection_id: ConnectionId,
        identity: ThreadSubscriptionIdentity,
        workspace_id: String,
        params: ThreadStartParams,
        seed_thread: Option<Thread>,
        seed_sandbox_mode: Option<SandboxMode>,
    ) -> Result<ThreadStartOutcome> {
        self.thread_start_with_seed(
            Some(ThreadSubscriber {
                connection_id,
                identity,
            }),
            workspace_id,
            params,
            seed_thread,
            seed_sandbox_mode,
            ThreadStartKind::RuntimeDraft,
        )
        .await
    }

    #[cfg(test)]
    pub(crate) async fn thread_start_seeded(
        &self,
        connection_id: ConnectionId,
        workspace_id: String,
        params: ThreadStartParams,
        seed_thread: Option<Thread>,
        seed_sandbox_mode: Option<SandboxMode>,
    ) -> Result<ThreadStartOutcome> {
        self.thread_start_seeded_authenticated(
            connection_id,
            test_subscription_identity(connection_id),
            workspace_id,
            params,
            seed_thread,
            seed_sandbox_mode,
        )
        .await
    }

    pub(crate) async fn thread_start_seeded_authenticated(
        &self,
        connection_id: ConnectionId,
        identity: ThreadSubscriptionIdentity,
        workspace_id: String,
        params: ThreadStartParams,
        seed_thread: Option<Thread>,
        seed_sandbox_mode: Option<SandboxMode>,
    ) -> Result<ThreadStartOutcome> {
        self.thread_start_with_seed(
            Some(ThreadSubscriber {
                connection_id,
                identity,
            }),
            workspace_id,
            params,
            seed_thread,
            seed_sandbox_mode,
            ThreadStartKind::Durable,
        )
        .await
    }

    pub async fn system_thread_start_seeded(
        &self,
        workspace_id: String,
        params: ThreadStartParams,
        seed_thread: Option<Thread>,
        seed_sandbox_mode: Option<SandboxMode>,
    ) -> Result<ThreadStartOutcome> {
        self.thread_start_with_seed(
            None,
            workspace_id,
            params,
            seed_thread,
            seed_sandbox_mode,
            ThreadStartKind::Durable,
        )
        .await
    }

    /// Restores persisted thread state for background lifecycle processing.
    /// Unlike `system_thread_start_seeded`, this preserves existing turns and
    /// status because the caller is resuming projection of an already-running
    /// turn rather than starting a new thread session.
    pub async fn system_thread_restore_persisted(
        &self,
        mut thread: Thread,
        sandbox_mode: Option<SandboxMode>,
    ) -> Result<()> {
        let thread_id = thread.id.clone();
        let workspace_id = thread.workspace_id.clone();
        let mut state = self.state.write().await;
        if let Some(entry) = state.threads.get_mut(thread_id.as_str()) {
            if entry.thread.workspace_id != workspace_id {
                bail!(
                    "thread `{thread_id}` belongs to workspace `{}`",
                    entry.thread.workspace_id
                );
            }
            merge_thread_metadata(&mut entry.thread, &thread);
            for turn in thread.turns {
                if !entry
                    .thread
                    .turns
                    .iter()
                    .any(|existing| existing.id == turn.id)
                {
                    entry.thread.turns.push(turn);
                }
            }
            entry.thread.status = foreground_thread_status(&entry.thread);
            entry.lifecycle = ThreadEntryLifecycle::Durable;
            return Ok(());
        }

        thread.status = foreground_thread_status(&thread);
        state.threads.insert(
            thread_id,
            ThreadEntry {
                thread,
                sandbox_mode: sandbox_mode.unwrap_or(DEFAULT_SANDBOX_MODE),
                subscribers: HashMap::new(),
                subscription_incarnations: HashMap::new(),
                lifecycle: ThreadEntryLifecycle::Durable,
            },
        );
        Ok(())
    }

    async fn thread_start_with_seed(
        &self,
        subscriber: Option<ThreadSubscriber>,
        workspace_id: String,
        params: ThreadStartParams,
        seed_thread: Option<Thread>,
        seed_sandbox_mode: Option<SandboxMode>,
        start_kind: ThreadStartKind,
    ) -> Result<ThreadStartOutcome> {
        let thread_id = params.thread_id.trim();
        if thread_id.is_empty() {
            return Err(anyhow!("`thread_id` is required for `thread/start`"));
        }
        let thread_id = thread_id.to_owned();

        let requested_model = match params.model.as_deref() {
            Some(value) => {
                let trimmed = value.trim();
                if trimmed.is_empty() {
                    bail!("`model` cannot be empty for `thread/start`");
                }
                Some(trimmed.to_owned())
            }
            None => None,
        };

        let requested_name = match params.name.as_deref() {
            Some(value) => {
                let trimmed = value.trim();
                if trimmed.is_empty() {
                    bail!("`name` cannot be empty for `thread/start`");
                }
                Some(trimmed.to_owned())
            }
            None => None,
        };

        let requested_model_provider = match params.model_provider.as_deref() {
            Some(value) => {
                let trimmed = value.trim();
                if trimmed.is_empty() {
                    bail!("`model_provider` cannot be empty for `thread/start`");
                }
                Some(trimmed.to_owned())
            }
            None => None,
        };

        let requested_mode = params.mode;
        let requested_origin_kind = params.origin_kind;
        let requested_sidebar_visibility = params.sidebar_visibility;
        let requested_agent_nickname = params.agent_nickname.clone();
        let requested_agent_role = params.agent_role.clone();

        let model = requested_model
            .clone()
            .unwrap_or_else(|| self.default_model.clone());
        let model_provider = requested_model_provider
            .clone()
            .unwrap_or_else(|| self.default_model_provider.clone());

        let sandbox_mode = params.sandbox.unwrap_or(DEFAULT_SANDBOX_MODE);
        let mode = requested_mode.unwrap_or(DEFAULT_THREAD_MODE);

        let now = unix_timestamp_secs()? as i64;
        let (thread, effective_sandbox_mode, subscription_incarnations) = {
            let mut state = self.state.write().await;
            if state.threads.contains_key(thread_id.as_str()) {
                let existing_workspace_id = state
                    .threads
                    .get(thread_id.as_str())
                    .map(|entry| entry.thread.workspace_id.clone())
                    .unwrap_or_default();
                if existing_workspace_id != workspace_id {
                    bail!(
                        "thread `{thread_id}` belongs to workspace `{}`",
                        existing_workspace_id
                    );
                }

                let promote_to_durable = match (
                    &state
                        .threads
                        .get(thread_id.as_str())
                        .expect("thread should still exist")
                        .lifecycle,
                    start_kind,
                    subscriber.as_ref(),
                ) {
                    (
                        ThreadEntryLifecycle::RuntimeDraft { owner },
                        ThreadStartKind::RuntimeDraft,
                        Some(candidate),
                    ) if owner == candidate => false,
                    (
                        ThreadEntryLifecycle::RuntimeDraft { .. },
                        ThreadStartKind::RuntimeDraft,
                        _,
                    ) => bail!("thread `{thread_id}` is owned by another connection"),
                    (ThreadEntryLifecycle::RuntimeDraft { .. }, ThreadStartKind::Durable, _) => {
                        true
                    }
                    (ThreadEntryLifecycle::Durable, ThreadStartKind::RuntimeDraft, _) => {
                        bail!("thread `{thread_id}` is already durable")
                    }
                    (ThreadEntryLifecycle::Durable, ThreadStartKind::Durable, _) => false,
                };
                if let Some(subscriber) = subscriber.as_ref() {
                    state
                        .thread_ids_by_connection
                        .entry(subscriber.connection_id)
                        .or_default()
                        .insert(thread_id.clone());
                }

                let existing_entry = state
                    .threads
                    .get_mut(thread_id.as_str())
                    .expect("thread should still exist");
                if promote_to_durable {
                    existing_entry.lifecycle = ThreadEntryLifecycle::Durable;
                }
                if let Some(subscriber) = subscriber.as_ref() {
                    if existing_entry.subscribers.get(&subscriber.connection_id)
                        != Some(&subscriber.identity)
                    {
                        if let Some(old) = existing_entry
                            .subscription_incarnations
                            .remove(&subscriber.connection_id)
                        {
                            old.retire();
                        }
                    }
                    existing_entry
                        .subscription_incarnations
                        .entry(subscriber.connection_id)
                        .or_insert_with(|| {
                            replay::SubscriptionIncarnation::new(
                                subscriber.connection_id,
                                subscriber.identity.clone(),
                            )
                        });
                    existing_entry
                        .subscribers
                        .insert(subscriber.connection_id, subscriber.identity.clone());
                }

                if let Some(seed_thread) = seed_thread.as_ref() {
                    merge_thread_metadata(&mut existing_entry.thread, seed_thread);
                }
                if requested_name.is_some() {
                    existing_entry.thread.name = requested_name.clone();
                }

                (
                    existing_entry.thread.clone(),
                    existing_entry.sandbox_mode,
                    subscriber
                        .as_ref()
                        .and_then(|subscriber| {
                            existing_entry
                                .subscription_incarnations
                                .get(&subscriber.connection_id)
                                .cloned()
                        })
                        .into_iter()
                        .collect(),
                )
            } else {
                let thread = if let Some(mut seed_thread) = seed_thread {
                    if seed_thread.id != thread_id {
                        bail!(
                            "seed thread id mismatch: expected `{thread_id}`, got `{}`",
                            seed_thread.id
                        );
                    }
                    if seed_thread.workspace_id != workspace_id {
                        bail!(
                            "seed thread workspace mismatch: expected `{workspace_id}`, got `{}`",
                            seed_thread.workspace_id
                        );
                    }

                    if let Some(requested_mode) = requested_mode {
                        seed_thread.mode = requested_mode;
                    }
                    if let Some(requested_model) = requested_model.clone() {
                        seed_thread.model = requested_model;
                    }
                    if let Some(requested_model_provider) = requested_model_provider.clone() {
                        seed_thread.model_provider = requested_model_provider;
                    }
                    if let Some(requested_origin_kind) = requested_origin_kind {
                        seed_thread.origin_kind = requested_origin_kind;
                    }
                    if let Some(requested_sidebar_visibility) = requested_sidebar_visibility {
                        seed_thread.sidebar_visibility = requested_sidebar_visibility;
                    }
                    if requested_name.is_some() {
                        seed_thread.name = requested_name.clone();
                    }
                    if requested_agent_nickname.is_some() {
                        seed_thread.agent_nickname = requested_agent_nickname.clone();
                    }
                    if requested_agent_role.is_some() {
                        seed_thread.agent_role = requested_agent_role.clone();
                    }

                    seed_thread.status = ThreadStatus::Idle;
                    seed_thread.turns = Vec::new();
                    seed_thread
                } else {
                    Thread {
                        context_window: None,
                        service_mode: None,
                        context_authority: None,
                        id: thread_id.clone(),
                        workspace_id,
                        name: requested_name,
                        preview: String::new(),
                        preview_author: None,
                        mode,
                        model: model.clone(),
                        model_provider: model_provider.clone(),
                        reasoning_effort: None,
                        created_at: now,
                        updated_at: now,
                        status: ThreadStatus::Idle,
                        origin_kind: requested_origin_kind.unwrap_or(ThreadOriginKind::User),
                        sidebar_visibility: requested_sidebar_visibility
                            .unwrap_or(ThreadSidebarVisibility::Visible),
                        agent_nickname: requested_agent_nickname,
                        agent_role: requested_agent_role,
                        visibility: None,
                        turns: Vec::new(),
                    }
                };

                let sandbox_mode = seed_sandbox_mode.unwrap_or(sandbox_mode);

                if let Some(subscriber) = subscriber.as_ref() {
                    state
                        .thread_ids_by_connection
                        .entry(subscriber.connection_id)
                        .or_default()
                        .insert(thread_id.clone());
                }
                let subscribers = subscriber
                    .as_ref()
                    .map(|subscriber| {
                        HashMap::from([(subscriber.connection_id, subscriber.identity.clone())])
                    })
                    .unwrap_or_default();
                let lifecycle = match start_kind {
                    ThreadStartKind::RuntimeDraft => ThreadEntryLifecycle::RuntimeDraft {
                        owner: subscriber.as_ref().cloned().ok_or_else(|| {
                            anyhow!("runtime draft requires an authenticated owner")
                        })?,
                    },
                    ThreadStartKind::Durable => ThreadEntryLifecycle::Durable,
                };
                state.threads.insert(
                    thread_id.clone(),
                    ThreadEntry {
                        thread: thread.clone(),
                        sandbox_mode,
                        subscription_incarnations: subscribers
                            .iter()
                            .map(|(connection, identity)| {
                                (
                                    *connection,
                                    replay::SubscriptionIncarnation::new(
                                        *connection,
                                        identity.clone(),
                                    ),
                                )
                            })
                            .collect(),
                        subscribers,
                        lifecycle,
                    },
                );

                let incarnations = subscriber
                    .as_ref()
                    .and_then(|subscriber| {
                        state.threads[&thread_id]
                            .subscription_incarnations
                            .get(&subscriber.connection_id)
                            .cloned()
                    })
                    .into_iter()
                    .collect();
                (thread, sandbox_mode, incarnations)
            }
        };

        let response = ThreadStartResponse {
            root_thread_id: None,
            thread: thread.clone(),
            sandbox: SandboxPolicy::from_mode(effective_sandbox_mode),
        };

        Ok(ThreadStartOutcome {
            subscription_incarnations,
            response,
            started_notification: ThreadStartedNotification { thread },
            started_notification_connection_ids: subscriber
                .into_iter()
                .map(|subscriber| subscriber.connection_id)
                .collect(),
        })
    }

    /// Inspect sidebar membership without cloning loaded timeline/preview.
    /// Completion and item delivery reuse their already materialized thread;
    /// an unloaded target needs a persisted point lookup at the operation owner.
    pub(crate) async fn loaded_thread_sidebar_visibility(
        &self,
        workspace_id: &str,
        thread_id: &str,
    ) -> Option<ThreadSidebarVisibility> {
        let state = self.state.read().await;
        state
            .threads
            .get(thread_id)
            .filter(|entry| entry.thread.workspace_id == workspace_id)
            .map(|entry| entry.thread.sidebar_visibility)
    }

    /// Snapshot mode and lifecycle under one read lock. The lifecycle is a
    /// hint for detecting a concurrent first commit, never an access proof.
    pub(crate) async fn loaded_turn_start_scope(
        &self,
        thread_id: &str,
    ) -> Option<LoadedTurnStartScope> {
        let state = self.state.read().await;
        let entry = state.threads.get(thread_id)?;
        Some(LoadedTurnStartScope {
            workspace_id: entry.thread.workspace_id.clone(),
            mode: entry.thread.mode,
            was_runtime_draft: matches!(
                &entry.lifecycle,
                ThreadEntryLifecycle::RuntimeDraft { .. }
            ),
        })
    }

    pub async fn thread_get(&self, thread_id: &str) -> Option<Thread> {
        let state = self.state.read().await;
        state
            .threads
            .get(thread_id)
            .map(|entry| entry.thread.clone())
    }

    pub async fn sync_thread_metadata_from_persisted(&self, thread: &Thread) {
        let mut state = self.state.write().await;
        let Some(entry) = state.threads.get_mut(thread.id.as_str()) else {
            return;
        };
        merge_thread_metadata(&mut entry.thread, thread);
    }

    /// Applies the committed mutable fields of one Message Turn without
    /// replacing unrelated foreground execution state held by the loaded
    /// thread. The persisted snapshot remains authoritative for preview and
    /// the mutated Turn itself.
    pub async fn sync_message_mutation_from_persisted(
        &self,
        persisted_thread: &Thread,
        turn_id: &str,
    ) -> Result<()> {
        let persisted_turn = persisted_thread
            .turns
            .iter()
            .find(|turn| turn.id == turn_id)
            .filter(|turn| turn.mode == ThreadMode::Message && turn.status == TurnStatus::Completed)
            .context("persisted Message mutation snapshot is unavailable")?
            .clone();

        let mut state = self.state.write().await;
        let Some(entry) = state.threads.get_mut(persisted_thread.id.as_str()) else {
            return Ok(());
        };
        if entry.thread.workspace_id != persisted_thread.workspace_id {
            bail!("persisted Message mutation workspace differs from loaded thread");
        }
        let loaded_turn = entry
            .thread
            .turns
            .iter_mut()
            .find(|turn| turn.id == turn_id)
            .context("persisted Message mutation target is missing from loaded thread")?;
        *loaded_turn = persisted_turn;
        entry.thread.preview = persisted_thread.preview.clone();
        entry.thread.updated_at = entry.thread.updated_at.max(persisted_thread.updated_at);
        Ok(())
    }

    #[cfg(test)]
    pub async fn list_threads_for_workspace_visible_to(
        &self,
        workspace_id: &str,
        connection_id: Option<ConnectionId>,
    ) -> Vec<Thread> {
        let state = self.state.read().await;
        state
            .threads
            .values()
            .filter(|entry| entry.thread.workspace_id == workspace_id)
            .filter(|entry| match &entry.lifecycle {
                ThreadEntryLifecycle::Durable => true,
                ThreadEntryLifecycle::RuntimeDraft { owner } => {
                    connection_id == Some(owner.connection_id)
                }
            })
            .map(|entry| entry.thread.clone())
            .collect()
    }

    /// Project only runtime rows admitted by the same persisted page or by
    /// exact draft ownership. The caller chooses whether it needs full threads.
    pub(crate) async fn thread_tree_runtime_rows<T>(
        &self,
        workspace_id: &str,
        connection_id: ConnectionId,
        identity: &ThreadSubscriptionIdentity,
        persisted_ids: &HashSet<&str>,
        project: impl Fn(&Thread) -> T,
    ) -> Vec<T> {
        let state = self.state.read().await;
        state
            .threads
            .values()
            .filter(|entry| entry.thread.workspace_id == workspace_id)
            .filter(|entry| {
                let persisted = persisted_ids.contains(entry.thread.id.as_str());
                match &entry.lifecycle {
                    ThreadEntryLifecycle::Durable => persisted,
                    ThreadEntryLifecycle::RuntimeDraft { owner } => {
                        owner.connection_id == connection_id
                            && (persisted
                                || entry
                                    .authorized_draft_owner(connection_id, identity)
                                    .is_some())
                    }
                }
            })
            .map(|entry| project(&entry.thread))
            .collect()
    }

    /// Resolves a runtime-only draft only for its exact authenticated owner.
    /// Persisted threads deliberately never pass through this path.
    pub(crate) async fn authorize_runtime_draft(
        &self,
        connection_id: ConnectionId,
        identity: &ThreadSubscriptionIdentity,
        thread_id: &str,
        expected_workspace_id: Option<&str>,
    ) -> Option<RuntimeDraftAccess> {
        let state = self.state.read().await;
        let entry = state.threads.get(thread_id)?;
        let owner = entry.authorized_draft_owner(connection_id, identity)?;
        if expected_workspace_id
            .is_some_and(|workspace_id| workspace_id != entry.thread.workspace_id)
        {
            return None;
        }
        Some(RuntimeDraftAccess {
            workspace_id: entry.thread.workspace_id.clone(),
            thread_id: entry.thread.id.clone(),
            visibility: entry.thread.visibility,
            owner: owner.clone(),
        })
    }

    /// Noncreating open of an already subscribed runtime draft. Recheck the
    /// exact owner under the state lock; never promote or recreate a retired draft.
    pub(crate) async fn open_runtime_draft(
        &self,
        access: &RuntimeDraftAccess,
    ) -> Option<ThreadStartOutcome> {
        let state = self.state.read().await;
        let entry = state.threads.get(access.thread_id())?;
        let ThreadEntryLifecycle::RuntimeDraft { owner } = &entry.lifecycle else {
            return None;
        };
        if owner != access.owner()
            || entry.thread.workspace_id != access.workspace_id()
            || entry.subscribers.get(&owner.connection_id) != Some(&owner.identity)
        {
            return None;
        }
        let thread = entry.thread.clone();
        Some(ThreadStartOutcome {
            subscription_incarnations: vec![
                entry
                    .subscription_incarnations
                    .get(&owner.connection_id)?
                    .clone(),
            ],
            response: ThreadStartResponse {
                root_thread_id: None,
                thread: thread.clone(),
                sandbox: SandboxPolicy::from_mode(entry.sandbox_mode),
            },
            started_notification: ThreadStartedNotification { thread },
            started_notification_connection_ids: vec![owner.connection_id],
        })
    }

    /// Completes the in-memory half of the first-turn transaction after the
    /// durable thread, creator membership, and turn have committed.
    pub(crate) async fn mark_runtime_draft_durable(&self, access: &RuntimeDraftAccess) -> bool {
        let mut state = self.state.write().await;
        let Some(entry) = state.threads.get_mut(access.thread_id()) else {
            return false;
        };
        if entry.thread.workspace_id != access.workspace_id {
            return false;
        }
        match &entry.lifecycle {
            ThreadEntryLifecycle::RuntimeDraft { owner } if owner == access.owner() => {
                entry.lifecycle = ThreadEntryLifecycle::Durable;
                true
            }
            ThreadEntryLifecycle::Durable => true,
            ThreadEntryLifecycle::RuntimeDraft { .. } => false,
        }
    }

    #[cfg(test)]
    pub async fn turn_start(
        &self,
        connection_id: ConnectionId,
        params: TurnStartParams,
    ) -> Result<TurnStartOutcome> {
        self.turn_start_for_actor(Some(connection_id), params, None, Vec::new())
            .await
    }

    pub async fn turn_start_with_user_metadata(
        &self,
        connection_id: ConnectionId,
        params: TurnStartParams,
        author: Option<pioneer_protocol::TurnAuthorSnapshot>,
        mentions: Vec<pioneer_protocol::TurnMention>,
    ) -> Result<TurnStartOutcome> {
        self.turn_start_for_actor(Some(connection_id), params, author, mentions)
            .await
    }

    /// Only the Gateway normalizer supplies this internal expansion. Validate
    /// the public parent envelope before replacing it with bounded native leaves.
    pub(crate) async fn turn_start_with_plugin_capabilities(
        &self,
        connection_id: ConnectionId,
        params: TurnStartParams,
        capabilities: Vec<pioneer_protocol::TurnCapability>,
        permission_profile: Option<pioneer_protocol::TurnPermissionProfileSnapshot>,
        author: Option<pioneer_protocol::TurnAuthorSnapshot>,
        mentions: Vec<pioneer_protocol::TurnMention>,
    ) -> Result<TurnStartOutcome> {
        self.turn_start_for_actor_with_permission_profile_concurrency(
            Some(connection_id),
            params,
            permission_profile,
            author,
            mentions,
            TurnOrigin::User,
            false,
            Some(capabilities),
            pioneer_protocol::TurnWorkOwner::Turn,
        )
        .await
    }

    pub async fn turn_start_with_user_metadata_and_permission_profile(
        &self,
        connection_id: ConnectionId,
        params: TurnStartParams,
        permission_profile: pioneer_protocol::TurnPermissionProfileSnapshot,
        author: Option<pioneer_protocol::TurnAuthorSnapshot>,
        mentions: Vec<pioneer_protocol::TurnMention>,
    ) -> Result<TurnStartOutcome> {
        self.turn_start_for_actor_with_permission_profile(
            Some(connection_id),
            params,
            Some(permission_profile),
            author,
            mentions,
            TurnOrigin::User,
        )
        .await
    }

    pub async fn system_turn_start_with_permission_profile(
        &self,
        params: TurnStartParams,
        permission_profile: pioneer_protocol::TurnPermissionProfileSnapshot,
    ) -> Result<TurnStartOutcome> {
        self.system_turn_start_with_permission_profile_and_origin(
            params,
            permission_profile,
            TurnOrigin::User,
        )
        .await
    }

    pub async fn system_turn_start_with_permission_profile_and_origin(
        &self,
        params: TurnStartParams,
        permission_profile: pioneer_protocol::TurnPermissionProfileSnapshot,
        origin: TurnOrigin,
    ) -> Result<TurnStartOutcome> {
        self.turn_start_for_actor_with_permission_profile(
            None,
            params,
            Some(permission_profile),
            None,
            Vec::new(),
            origin,
        )
        .await
    }

    /// Starts an execution-capable Task turn with the immutable Agent actor
    /// resolved during admission. Runtime lifecycle events may remain
    /// System-authored, but visible task instructions retain their exact
    /// AgentExecution author and presentation snapshot.
    pub async fn agent_turn_start_with_permission_profile(
        &self,
        params: TurnStartParams,
        permission_profile: pioneer_protocol::TurnPermissionProfileSnapshot,
        author: pioneer_protocol::TurnAuthorSnapshot,
    ) -> Result<TurnStartOutcome> {
        self.agent_turn_start_with_permission_profile_and_origin(
            params,
            permission_profile,
            author,
            TurnOrigin::User,
        )
        .await
    }

    /// Same admission as ordinary Agent/Task turns; only Gateway callers may
    /// replace a validated parent envelope with its bounded native expansion.
    pub(crate) async fn agent_turn_start_with_plugin_capabilities(
        &self,
        params: TurnStartParams,
        capabilities: Vec<pioneer_protocol::TurnCapability>,
        permission_profile: pioneer_protocol::TurnPermissionProfileSnapshot,
        author: pioneer_protocol::TurnAuthorSnapshot,
        concurrent: bool,
    ) -> Result<TurnStartOutcome> {
        if !params.capabilities.iter().any(|cap| {
            matches!(
                cap.kind,
                pioneer_protocol::TurnCapabilityKind::Plugin { .. }
                    | pioneer_protocol::TurnCapabilityKind::App { .. }
            )
        }) {
            anyhow::ensure!(
                params.capabilities == capabilities,
                "standalone execution projection changed"
            );
            return if concurrent {
                self.concurrent_agent_turn_start_with_permission_profile(
                    params,
                    permission_profile,
                    author,
                )
                .await
            } else {
                self.agent_turn_start_with_permission_profile(params, permission_profile, author)
                    .await
            };
        }
        self.turn_start_for_actor_with_permission_profile_concurrency(
            None,
            params,
            Some(permission_profile),
            Some(author),
            Vec::new(),
            TurnOrigin::User,
            concurrent,
            Some(capabilities),
            pioneer_protocol::TurnWorkOwner::Turn,
        )
        .await
    }

    pub async fn agent_turn_start_with_permission_profile_and_origin(
        &self,
        params: TurnStartParams,
        permission_profile: pioneer_protocol::TurnPermissionProfileSnapshot,
        author: pioneer_protocol::TurnAuthorSnapshot,
        origin: TurnOrigin,
    ) -> Result<TurnStartOutcome> {
        self.turn_start_for_actor_with_permission_profile(
            None,
            params,
            Some(permission_profile),
            Some(author),
            Vec::new(),
            origin,
        )
        .await
    }

    /// Starts an Agent-authored child Turn without taking the interactive
    /// foreground-start gate. A model can only call `threads_turn_start` while its
    /// parent Turn is still running, and routed collaborative targets may also
    /// have an active Turn. These child Turns remain ordinary conversation
    /// Turns, are independently cancellable, and keep the Thread active until
    /// the final concurrent Turn reaches a terminal state.
    pub async fn concurrent_agent_turn_start_with_permission_profile(
        &self,
        params: TurnStartParams,
        permission_profile: pioneer_protocol::TurnPermissionProfileSnapshot,
        author: pioneer_protocol::TurnAuthorSnapshot,
    ) -> Result<TurnStartOutcome> {
        if params.mode != Some(ThreadMode::Agent) {
            bail!("concurrent Agent child start requires Agent mode");
        }
        self.turn_start_for_actor_with_permission_profile_concurrency(
            None,
            params,
            Some(permission_profile),
            Some(author),
            Vec::new(),
            TurnOrigin::User,
            true,
            None,
            pioneer_protocol::TurnWorkOwner::Turn,
        )
        .await
    }

    /// Message admission for the shared detached thread launch. It owns no
    /// foreground model work, regardless of its immutable author.
    pub(crate) async fn detached_thread_turn_start(
        &self,
        connection_id: Option<ConnectionId>,
        params: TurnStartParams,
        profile: pioneer_protocol::TurnPermissionProfileSnapshot,
        author: Option<pioneer_protocol::TurnAuthorSnapshot>,
        mentions: Vec<pioneer_protocol::TurnMention>,
        plugin_capabilities: Option<Vec<pioneer_protocol::TurnCapability>>,
    ) -> Result<TurnStartOutcome> {
        self.turn_start_for_actor_with_permission_profile_concurrency(
            connection_id,
            params,
            Some(profile),
            author,
            mentions,
            TurnOrigin::User,
            true,
            plugin_capabilities,
            pioneer_protocol::TurnWorkOwner::DetachedTask,
        )
        .await
    }

    /// Rebuild the runtime-only start envelope for a Turn whose canonical
    /// events were committed before a crash. This method is read-only: the
    /// durable Turn, author and input remain authoritative and no second Turn
    /// is appended to the in-memory thread.
    pub async fn rehydrate_committed_agent_turn(
        &self,
        params: &TurnStartParams,
        persisted_input: Vec<UserInput>,
    ) -> Result<TurnStartOutcome> {
        let state = self.state.read().await;
        let entry = state
            .threads
            .get(params.thread_id.as_str())
            .with_context(|| format!("thread `{}` is not loaded", params.thread_id))?;
        let turn = entry
            .thread
            .turns
            .iter()
            .find(|turn| turn.id == params.turn_id)
            .cloned()
            .with_context(|| {
                format!(
                    "committed Agent Turn `{}` is missing from thread `{}`",
                    params.turn_id, params.thread_id
                )
            })?;
        let ask_child = turn.mode.is_tool_free()
            && params.mode == Some(turn.mode)
            && entry.thread.origin_kind == ThreadOriginKind::TaskRun
            && turn.permission_profile.denies_all_actions();
        if turn.status != TurnStatus::InProgress
            || (turn.mode != ThreadMode::Agent && !ask_child)
            || params.mode.is_some_and(|mode| mode != turn.mode)
        {
            bail!("committed Agent Turn is not runnable");
        }
        // The thread's composer settings may have changed since this Turn
        // committed. Runtime preparation must use the launch pinned by its
        // outbox without changing the current thread or rollback snapshot.
        let mut materialization_thread = entry.thread.clone();
        materialization_thread.model = params
            .model
            .clone()
            .context("committed Agent Turn has no pinned model")?;
        materialization_thread.model_provider = params
            .model_provider
            .clone()
            .context("committed Agent Turn has no pinned provider")?;
        materialization_thread.context_window = params.context_window;
        materialization_thread.context_authority =
            params.context_window.and(params.context_authority.clone());
        materialization_thread.reasoning_effort = params
            .reasoning
            .as_ref()
            .map(|reasoning| reasoning.effort.clone());
        let started_notification = TurnStartedNotification {
            workspace_id: entry.thread.workspace_id.clone(),
            thread_id: entry.thread.id.clone(),
            turn: turn.clone(),
        };
        Ok(TurnStartOutcome {
            response: TurnStartResponse { turn: turn.clone() },
            started_notification,
            started_notification_connection_ids: entry.subscribers.keys().copied().collect(),
            materialization: TurnStartMaterialization {
                thread: materialization_thread,
                turn,
                input: persisted_input,
                capabilities: params.capabilities.clone(),
                sandbox_mode: entry.sandbox_mode,
            },
            // Recovery never calls rollback: durable events have already
            // committed. Keep a structurally valid snapshot for the shared
            // preparation/dispatch type without granting an undo path.
            rollback_context: TurnStartRollbackContext {
                thread_id: entry.thread.id.clone(),
                turn_id: params.turn_id.clone(),
                previous_preview: entry.thread.preview.clone(),
                previous_preview_author: entry.thread.preview_author.clone(),
                previous_status: entry.thread.status,
                previous_updated_at: entry.thread.updated_at,
                previous_mode: entry.thread.mode,
                previous_model: entry.thread.model.clone(),
                previous_model_provider: entry.thread.model_provider.clone(),
                previous_reasoning_effort: entry.thread.reasoning_effort.clone(),
                previous_context_window: entry.thread.context_window,
                previous_context_authority: entry.thread.context_authority.clone(),
                previous_sandbox_mode: entry.sandbox_mode,
            },
        })
    }

    async fn turn_start_for_actor(
        &self,
        connection_id: Option<ConnectionId>,
        params: TurnStartParams,
        author: Option<pioneer_protocol::TurnAuthorSnapshot>,
        mentions: Vec<pioneer_protocol::TurnMention>,
    ) -> Result<TurnStartOutcome> {
        self.turn_start_for_actor_with_permission_profile(
            connection_id,
            params,
            None,
            author,
            mentions,
            TurnOrigin::User,
        )
        .await
    }

    async fn turn_start_for_actor_with_permission_profile(
        &self,
        connection_id: Option<ConnectionId>,
        params: TurnStartParams,
        resolved_permission_profile: Option<pioneer_protocol::TurnPermissionProfileSnapshot>,
        author: Option<pioneer_protocol::TurnAuthorSnapshot>,
        mentions: Vec<pioneer_protocol::TurnMention>,
        origin: TurnOrigin,
    ) -> Result<TurnStartOutcome> {
        self.turn_start_for_actor_with_permission_profile_concurrency(
            connection_id,
            params,
            resolved_permission_profile,
            author,
            mentions,
            origin,
            false,
            None,
            pioneer_protocol::TurnWorkOwner::Turn,
        )
        .await
    }

    async fn turn_start_for_actor_with_permission_profile_concurrency(
        &self,
        connection_id: Option<ConnectionId>,
        params: TurnStartParams,
        resolved_permission_profile: Option<pioneer_protocol::TurnPermissionProfileSnapshot>,
        author: Option<pioneer_protocol::TurnAuthorSnapshot>,
        mentions: Vec<pioneer_protocol::TurnMention>,
        origin: TurnOrigin,
        allow_concurrent_agent_child: bool,
        plugin_capabilities: Option<Vec<pioneer_protocol::TurnCapability>>,
        work_owner: pioneer_protocol::TurnWorkOwner,
    ) -> Result<TurnStartOutcome> {
        pioneer_protocol::validate_turn_execution_envelope(&params)
            .map_err(|message| anyhow!(message))?;
        let mut params = params;
        if let Some(capabilities) = plugin_capabilities {
            validate_plugin_expansion(&params, &capabilities)?;
            params.capabilities = capabilities;
        }
        let thread_id = params.thread_id.trim();
        if thread_id.is_empty() {
            bail!("`thread_id` is required for `turn/start`");
        }

        let turn_id = params.turn_id.trim();
        if turn_id.is_empty() {
            return Err(anyhow!("`turn_id` is required for `turn/start`"));
        }
        let turn_id = turn_id.to_owned();

        let requested_model = match params.model.as_deref() {
            Some(value) => {
                let trimmed = value.trim();
                if trimmed.is_empty() {
                    bail!("`model` cannot be empty for `turn/start`");
                }
                Some(trimmed.to_owned())
            }
            None => None,
        };

        let requested_model_provider = match params.model_provider.as_deref() {
            Some(value) => {
                let trimmed = value.trim();
                if trimmed.is_empty() {
                    bail!("`model_provider` cannot be empty for `turn/start`");
                }
                Some(trimmed.to_owned())
            }
            None => None,
        };

        let requested_mode = params.mode;
        let permission_profile = resolved_permission_profile.unwrap_or_else(|| {
            pioneer_protocol::resolve_turn_permission_profile(params.permission_profile.as_ref())
        });
        let now = unix_timestamp_secs()? as i64;

        let mut state = self.state.write().await;

        let Some(entry) = state.threads.get_mut(thread_id) else {
            bail!("thread `{thread_id}` is not loaded");
        };

        if let Some(connection_id) = connection_id
            && !entry.subscribers.contains_key(&connection_id)
        {
            bail!("connection `{connection_id}` is not subscribed to thread `{thread_id}`");
        }

        if let Some(existing) = entry.thread.turns.iter().find(|turn| turn.id == turn_id) {
            bail!(
                "turn `{turn_id}` already exists in thread `{thread_id}` with status `{:?}`",
                existing.status
            );
        }

        let has_running_turn = entry.thread.turns.iter().any(turn_owns_foreground);

        if has_running_turn && !allow_concurrent_agent_child {
            return Err(ForegroundTurnConflict.into());
        }

        let previous_preview = entry.thread.preview.clone();
        let previous_preview_author = entry.thread.preview_author.clone();
        let previous_status = entry.thread.status;
        let previous_updated_at = entry.thread.updated_at;
        let previous_mode = entry.thread.mode;
        let previous_model = entry.thread.model.clone();
        let previous_model_provider = entry.thread.model_provider.clone();
        let previous_reasoning_effort = entry.thread.reasoning_effort.clone();
        let previous_context_window = entry.thread.context_window;
        let previous_context_authority = entry.thread.context_authority.clone();
        let previous_sandbox_mode = entry.sandbox_mode;
        let requested_reasoning_effort = params
            .reasoning
            .as_ref()
            .map(|reasoning| reasoning.effort.trim())
            .filter(|effort| !effort.is_empty())
            .map(str::to_owned);

        let effective_mode = requested_mode.unwrap_or(entry.thread.mode);
        let permission_profile = if effective_mode.is_tool_free() {
            let denied = pioneer_protocol::ask_turn_permission_profile();
            pioneer_protocol::intersect_turn_permission_profiles(
                &denied,
                &permission_profile,
                if entry.thread.origin_kind == ThreadOriginKind::TaskRun {
                    pioneer_protocol::TurnPermissionProfileSource::TaskPermissionCap
                } else {
                    pioneer_protocol::TurnPermissionProfileSource::System
                },
            )
        } else {
            permission_profile
        };
        let turn = pioneer_protocol::Turn {
            work_owner,
            id: turn_id,
            status: TurnStatus::InProgress,
            turn_kind: Default::default(),
            origin,
            mode: effective_mode,
            author,
            reply_to_turn_id: params.reply_to_turn_id.clone(),
            mentions,
            message_revision: 0,
            message_deleted: false,
            error: None,
            prompt_manifest: None,
            permission_profile,
        };

        if entry.thread.preview.is_empty() {
            if let Some(text_input) = params.input.iter().find_map(|input| match input {
                pioneer_protocol::UserInput::Text { text, .. } => Some(text.trim()),
                _ => None,
            }) {
                if !text_input.is_empty() {
                    entry.thread.preview = text_input.to_owned();
                    entry.thread.preview_author = turn.author.clone();
                }
            }
        }

        entry.thread.turns.push(turn.clone());
        entry.thread.status = ThreadStatus::Active;
        entry.thread.updated_at = now;

        let started_notification = TurnStartedNotification {
            workspace_id: entry.thread.workspace_id.clone(),
            thread_id: thread_id.to_owned(),
            turn: turn.clone(),
        };

        let response = TurnStartResponse { turn };

        let started_notification_connection_ids = entry.subscribers.keys().copied().collect();

        // The turn always owns its execution settings. Only conversational
        // operations also update the defaults for subsequent text turns.
        let mut execution_thread = entry.thread.clone();
        if let Some(model) = requested_model {
            execution_thread.model = model;
        }
        if let Some(model_provider) = requested_model_provider {
            execution_thread.model_provider = model_provider;
        }
        execution_thread.reasoning_effort = requested_reasoning_effort;
        execution_thread.context_window = params.context_window;
        execution_thread.context_authority =
            params.context_window.and(params.context_authority.clone());
        if effective_mode.updates_conversation_model() {
            entry.thread.model.clone_from(&execution_thread.model);
            entry
                .thread
                .model_provider
                .clone_from(&execution_thread.model_provider);
            entry
                .thread
                .reasoning_effort
                .clone_from(&execution_thread.reasoning_effort);
            entry.thread.context_window = execution_thread.context_window;
            entry
                .thread
                .context_authority
                .clone_from(&execution_thread.context_authority);
        }
        let materialization = TurnStartMaterialization {
            thread: execution_thread,
            turn: started_notification.turn.clone(),
            input: params.input.clone(),
            capabilities: params.capabilities.clone(),
            sandbox_mode: entry.sandbox_mode,
        };

        let rollback_context = TurnStartRollbackContext {
            thread_id: thread_id.to_owned(),
            turn_id: started_notification.turn.id.clone(),
            previous_preview,
            previous_preview_author,
            previous_status,
            previous_updated_at,
            previous_mode,
            previous_model,
            previous_model_provider,
            previous_reasoning_effort,
            previous_context_window,
            previous_context_authority,
            previous_sandbox_mode,
        };

        Ok(TurnStartOutcome {
            response,
            started_notification,
            started_notification_connection_ids,
            materialization,
            rollback_context,
        })
    }

    /// Prepares one ordinary Message Turn as Started + immediately Completed
    /// without mutating in-memory state or acquiring foreground execution
    /// ownership. The caller persists both canonical events atomically before
    /// applying the final state with `commit_completed_message_turn`.
    pub async fn prepare_completed_message_turn(
        &self,
        connection_id: ConnectionId,
        params: &TurnStartParams,
        author: pioneer_protocol::TurnAuthorSnapshot,
        mentions: Vec<pioneer_protocol::TurnMention>,
    ) -> Result<CompletedMessageTurnStartOutcome> {
        self.prepare_instant_turn(Some(connection_id), params, author, mentions, None)
            .await
    }

    /// Agent-authored Message preparation has no client subscription. The
    /// exact execution is authorized before this method and the durable
    /// transaction remains authoritative; subscribers are only notification
    /// recipients, never an authorship requirement.
    pub async fn prepare_completed_agent_message_turn(
        &self,
        params: &TurnStartParams,
        author: pioneer_protocol::TurnAuthorSnapshot,
    ) -> Result<CompletedMessageTurnStartOutcome> {
        self.prepare_instant_turn(None, params, author, Vec::new(), None)
            .await
    }

    pub(crate) async fn prepare_linked_composer_turn(
        &self,
        connection_id: ConnectionId,
        params: &TurnStartParams,
        author: pioneer_protocol::TurnAuthorSnapshot,
        mentions: Vec<pioneer_protocol::TurnMention>,
        profile: pioneer_protocol::TurnPermissionProfileSnapshot,
    ) -> Result<CompletedMessageTurnStartOutcome> {
        self.prepare_instant_turn(Some(connection_id), params, author, mentions, Some(profile))
            .await
    }

    async fn prepare_instant_turn(
        &self,
        connection_id: Option<ConnectionId>,
        params: &TurnStartParams,
        author: pioneer_protocol::TurnAuthorSnapshot,
        mentions: Vec<pioneer_protocol::TurnMention>,
        linked_profile: Option<pioneer_protocol::TurnPermissionProfileSnapshot>,
    ) -> Result<CompletedMessageTurnStartOutcome> {
        let thread_id = params.thread_id.trim();
        if thread_id.is_empty() {
            bail!("`thread_id` is required for `turn/start`");
        }
        let turn_id = params.turn_id.trim();
        if turn_id.is_empty() {
            bail!("`turn_id` is required for `turn/start`");
        }

        let now = unix_timestamp_secs()? as i64;
        let state = self.state.read().await;
        let Some(entry) = state.threads.get(thread_id) else {
            bail!("thread `{thread_id}` is not loaded");
        };
        if let Some(connection_id) = connection_id
            && !entry.subscribers.contains_key(&connection_id)
        {
            bail!("connection `{connection_id}` is not subscribed to thread `{thread_id}`");
        }
        if entry.thread.turns.iter().any(|turn| turn.id == turn_id) {
            bail!("turn `{turn_id}` already exists in thread `{thread_id}`");
        }
        let effective_mode = params.mode.unwrap_or(entry.thread.mode);
        let (work_owner, permission_profile) = match linked_profile {
            Some(profile)
                if effective_mode.uses_text_model()
                    && entry.thread.origin_kind.composer_execution_mode()
                        == pioneer_protocol::ThreadComposerExecutionMode::DetachedTask =>
            {
                (pioneer_protocol::TurnWorkOwner::DetachedTask, profile)
            }
            None if effective_mode == ThreadMode::Message => (
                pioneer_protocol::TurnWorkOwner::Turn,
                pioneer_protocol::resolve_turn_permission_profile(None),
            ),
            _ => bail!("invalid completed-on-start transition"),
        };
        let started_turn = Turn {
            work_owner,
            id: turn_id.to_owned(),
            status: TurnStatus::InProgress,
            turn_kind: Default::default(),
            origin: Default::default(),
            mode: effective_mode,
            author: Some(author),
            reply_to_turn_id: params.reply_to_turn_id.clone(),
            mentions,
            message_revision: 0,
            message_deleted: false,
            error: None,
            prompt_manifest: None,
            permission_profile,
        };
        let mut completed_turn = started_turn.clone();
        completed_turn.status = TurnStatus::Completed;

        let mut started_thread = entry.thread.clone();
        if started_thread.preview.is_empty()
            && let Some(text) = params.input.iter().find_map(|input| match input {
                UserInput::Text { text, .. } => Some(text.trim()),
                _ => None,
            })
            && !text.is_empty()
        {
            started_thread.preview = text.to_owned();
            started_thread.preview_author = started_turn.author.clone();
        }
        started_thread.updated_at = now;
        started_thread.turns.push(started_turn.clone());

        let mut final_thread = started_thread.clone();
        if let Some(turn) = final_thread.turns.last_mut() {
            *turn = completed_turn.clone();
        }

        Ok(CompletedMessageTurnStartOutcome {
            response: TurnStartResponse {
                turn: completed_turn.clone(),
            },
            started_notification: TurnStartedNotification {
                workspace_id: started_thread.workspace_id.clone(),
                thread_id: thread_id.to_owned(),
                turn: started_turn.clone(),
            },
            completed_notification: pioneer_protocol::TurnCompletedNotification {
                workspace_id: started_thread.workspace_id.clone(),
                thread_id: thread_id.to_owned(),
                turn: completed_turn,
            },
            notification_connection_ids: entry.subscribers.keys().copied().collect(),
            materialization: TurnStartMaterialization {
                thread: started_thread,
                turn: started_turn,
                input: params.input.clone(),
                capabilities: Vec::new(),
                sandbox_mode: entry.sandbox_mode,
            },
            final_thread,
        })
    }

    /// Applies only the already-committed terminal Message projection to the
    /// loaded Thread. Durable state remains authoritative if the Thread was
    /// unloaded between prepare and commit.
    pub async fn commit_completed_message_turn(
        &self,
        outcome: &CompletedMessageTurnStartOutcome,
    ) -> Result<()> {
        let thread_id = outcome.completed_notification.thread_id.as_str();
        let turn_id = outcome.completed_notification.turn.id.as_str();
        let mut state = self.state.write().await;
        let Some(entry) = state.threads.get_mut(thread_id) else {
            bail!("thread `{thread_id}` is not loaded");
        };
        if let Some(existing) = entry.thread.turns.iter().find(|turn| turn.id == turn_id) {
            if existing == &outcome.completed_notification.turn {
                return Ok(());
            }
            bail!("turn `{turn_id}` already exists with different state");
        }
        if entry.thread.preview.is_empty()
            && let Some(preview) =
                outcome
                    .materialization
                    .input
                    .iter()
                    .find_map(|input| match input {
                        UserInput::Text { text, .. } => Some(text.trim()),
                        _ => None,
                    })
            && !preview.is_empty()
        {
            entry.thread.preview = preview.to_owned();
            entry.thread.preview_author = outcome.completed_notification.turn.author.clone();
        }
        entry.thread.updated_at = entry.thread.updated_at.max(outcome.final_thread.updated_at);
        entry
            .thread
            .turns
            .push(outcome.completed_notification.turn.clone());
        Ok(())
    }

    pub async fn rollback_turn_start(&self, context: TurnStartRollbackContext) {
        let mut state = self.state.write().await;
        let Some(entry) = state.threads.get_mut(&context.thread_id) else {
            return;
        };

        entry.thread.turns.retain(|turn| turn.id != context.turn_id);
        entry.thread.preview = context.previous_preview;
        entry.thread.preview_author = context.previous_preview_author;
        entry.thread.status = context.previous_status;
        entry.thread.updated_at = context.previous_updated_at;
        entry.thread.mode = context.previous_mode;
        entry.thread.model = context.previous_model;
        entry.thread.model_provider = context.previous_model_provider;
        entry.thread.reasoning_effort = context.previous_reasoning_effort;
        entry.thread.context_window = context.previous_context_window;
        entry.thread.context_authority = context.previous_context_authority;
        entry.sandbox_mode = context.previous_sandbox_mode;

        let discard_disconnected_runtime_draft = entry.subscribers.is_empty()
            && matches!(&entry.lifecycle, ThreadEntryLifecycle::RuntimeDraft { .. })
            && !has_in_progress_conversation_turn(&entry.thread);
        if discard_disconnected_runtime_draft {
            state.threads.remove(&context.thread_id);
        }
    }

    pub async fn turn_finish(
        &self,
        thread_id: &str,
        turn_id: &str,
        status: TurnStatus,
        error: Option<String>,
    ) -> Result<TurnFinishOutcome> {
        let now = unix_timestamp_secs()? as i64;
        let mut state = self.state.write().await;

        let Some(entry) = state.threads.get_mut(thread_id) else {
            bail!("thread `{thread_id}` is not loaded");
        };

        let Some(turn) = entry
            .thread
            .turns
            .iter_mut()
            .find(|turn| turn.id == turn_id)
        else {
            bail!("turn `{turn_id}` not found in thread `{thread_id}`");
        };

        if turn.status != TurnStatus::InProgress {
            bail!("turn `{turn_id}` is not in progress");
        }

        let previous_thread_status = entry.thread.status;
        let previous_thread_updated_at = entry.thread.updated_at;
        let previous_turn_status = turn.status;
        let previous_turn_error = turn.error.clone();

        turn.status = status;
        turn.error = error;
        let finished_turn = turn.clone();
        entry.thread.status = if entry.thread.turns.iter().any(turn_owns_foreground) {
            ThreadStatus::Active
        } else {
            ThreadStatus::Idle
        };
        entry.thread.updated_at = now;

        Ok(TurnFinishOutcome {
            thread_id: thread_id.to_owned(),
            workspace_id: entry.thread.workspace_id.clone(),
            turn: finished_turn,
            rollback_context: TurnFinishRollbackContext {
                thread_id: thread_id.to_owned(),
                turn_id: turn_id.to_owned(),
                previous_thread_status,
                previous_thread_updated_at,
                previous_turn_status,
                previous_turn_error,
            },
        })
    }

    pub async fn rollback_turn_finish(&self, context: TurnFinishRollbackContext) {
        let mut state = self.state.write().await;
        let Some(entry) = state.threads.get_mut(&context.thread_id) else {
            return;
        };

        let Some(turn) = entry
            .thread
            .turns
            .iter_mut()
            .find(|turn| turn.id == context.turn_id)
        else {
            return;
        };

        turn.status = context.previous_turn_status;
        turn.error = context.previous_turn_error;
        entry.thread.status = context.previous_thread_status;
        entry.thread.updated_at = context.previous_thread_updated_at;
    }

    /// Applies an authoritative terminal Turn only after its database
    /// transaction committed. Missing unloaded state is harmless; a different
    /// terminal outcome or duplicate in-memory identity is rejected.
    pub async fn commit_terminal_turn(&self, thread_id: &str, terminal: &Turn) -> Result<bool> {
        let now = unix_timestamp_secs()? as i64;
        let mut state = self.state.write().await;
        Self::commit_terminal_turn_in_state(&mut state, thread_id, terminal, now, false)
    }

    /// Validate the canonical source while holding the memory lock also used by
    /// resume/recovery. Their memory application either precedes validation or
    /// follows this commit. The proof releases all DB capacity before returning.
    pub(crate) async fn commit_terminal_turn_if_current(
        &self,
        workspace_id: &str,
        thread_id: &str,
        terminal: &Turn,
        confirm: impl std::future::Future<Output = Result<bool>> + Send,
    ) -> Result<bool> {
        let now = unix_timestamp_secs()? as i64;
        let mut state = self.state.write().await;
        if !confirm.await? {
            return Ok(false);
        }
        if let Some(entry) = state.threads.get(thread_id) {
            anyhow::ensure!(
                entry.thread.workspace_id == workspace_id,
                "loaded terminal Turn workspace changed"
            );
        }
        if state
            .threads
            .get(thread_id)
            .is_some_and(|entry| !entry.thread.turns.iter().any(|turn| turn.id == terminal.id))
        {
            return Ok(true);
        }
        Self::commit_terminal_turn_in_state(&mut state, thread_id, terminal, now, true)?;
        Ok(true) // unloaded state needs no synchronization
    }

    /// The existing generic Blocked resume transition shares terminal sync's
    /// memory lock. Only its durable transition and canonical read run here;
    /// recovery/provider dispatch starts after this method releases the lock.
    pub(crate) async fn resume_blocked_turn_with_projection<T: Send>(
        &self,
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
        resume: impl std::future::Future<Output = Result<(T, Option<Turn>)>> + Send,
    ) -> Result<T> {
        let mut state = self.state.write().await;
        if let Some(entry) = state.threads.get(thread_id) {
            anyhow::ensure!(
                entry.thread.workspace_id == workspace_id,
                "resume workspace changed"
            );
            let mut matching = entry.thread.turns.iter().filter(|turn| turn.id == turn_id);
            if let Some(turn) = matching.next() {
                anyhow::ensure!(
                    matching.next().is_none(),
                    "loaded thread has duplicate Turns before resume"
                );
                anyhow::ensure!(
                    matches!(turn.status, TurnStatus::Blocked | TurnStatus::InProgress),
                    "loaded Turn has a conflicting terminal result before resume"
                );
            }
        }
        let (result, turn) = resume.await?;
        if let Some(turn) = turn {
            anyhow::ensure!(
                turn.id == turn_id && turn.status == TurnStatus::InProgress,
                "resume did not project its canonical InProgress Turn"
            );
            if let Some(entry) = state.threads.get_mut(thread_id) {
                if let Some(current) = entry
                    .thread
                    .turns
                    .iter_mut()
                    .find(|current| current.id == turn_id)
                {
                    *current = turn;
                } else {
                    entry.thread.turns.push(turn);
                }
                entry.thread.status = foreground_thread_status(&entry.thread);
            }
        }
        Ok(result)
    }

    fn commit_terminal_turn_in_state(
        state: &mut ThreadStateManager,
        thread_id: &str,
        terminal: &Turn,
        now: i64,
        hydrate_interrupted_manifest: bool,
    ) -> Result<bool> {
        let Some(entry) = state.threads.get_mut(thread_id) else {
            return Ok(false);
        };
        let matching = entry
            .thread
            .turns
            .iter_mut()
            .filter(|turn| turn.id == terminal.id)
            .collect::<Vec<_>>();
        if matching.len() != 1 {
            bail!(
                "thread `{thread_id}` has {} in-memory Turns with identity `{}`",
                matching.len(),
                terminal.id
            );
        }
        let current = matching.into_iter().next().expect("one matching Turn");
        if current.status != TurnStatus::InProgress {
            if current == terminal {
                return Ok(true);
            }
            // Snapshot restoration intentionally omits the persisted manifest.
            // Only the guarded canonical projection may hydrate this one field;
            // every other identity/result field must still match exactly.
            if hydrate_interrupted_manifest
                && current.status == TurnStatus::Interrupted
                && current.prompt_manifest.is_none()
                && terminal.prompt_manifest.is_some()
            {
                let mut hydrated = current.clone();
                hydrated.prompt_manifest = terminal.prompt_manifest.clone();
                if &hydrated == terminal {
                    *current = hydrated;
                    return Ok(true);
                }
            }
            bail!(
                "turn `{}` already has conflicting terminal status `{:?}`",
                terminal.id,
                current.status
            );
        }
        *current = terminal.clone();
        entry.thread.status = if entry.thread.turns.iter().any(turn_owns_foreground) {
            ThreadStatus::Active
        } else {
            ThreadStatus::Idle
        };
        entry.thread.updated_at = entry.thread.updated_at.max(now);
        Ok(true)
    }

    #[cfg(test)]
    pub(crate) async fn subscription_incarnation(
        &self,
        connection: ConnectionId,
        thread: &str,
    ) -> Option<std::sync::Arc<replay::SubscriptionIncarnation>> {
        self.state
            .read()
            .await
            .threads
            .get(thread)?
            .subscription_incarnations
            .get(&connection)
            .cloned()
    }

    /// Snapshot subscriptions without holding the registry lock during delivery.
    pub(crate) async fn composer_subscriptions(&self) -> Vec<(String, String, Vec<ConnectionId>)> {
        let state = self.state.read().await;
        state
            .threads
            .values()
            .filter(|entry| !entry.subscribers.is_empty())
            .map(|entry| {
                (
                    entry.thread.workspace_id.clone(),
                    entry.thread.id.clone(),
                    entry.subscribers.keys().copied().collect(),
                )
            })
            .collect()
    }

    pub async fn subscribed_connection_ids(&self, thread_id: &str) -> Vec<ConnectionId> {
        let state = self.state.read().await;
        state
            .threads
            .get(thread_id)
            .map(|entry| entry.subscribers.keys().copied().collect())
            .unwrap_or_default()
    }

    pub(crate) async fn subscribed_connections(&self, thread_id: &str) -> Vec<ThreadSubscriber> {
        let state = self.state.read().await;
        state
            .threads
            .get(thread_id)
            .map(|entry| {
                entry
                    .subscribers
                    .iter()
                    .map(|(connection_id, identity)| ThreadSubscriber {
                        connection_id: *connection_id,
                        identity: identity.clone(),
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    pub(crate) async fn subscribed_connections_for_candidates(
        &self,
        thread_id: &str,
        candidate_connection_ids: Vec<ConnectionId>,
    ) -> Vec<ThreadSubscriber> {
        let state = self.state.read().await;
        let Some(entry) = state.threads.get(thread_id) else {
            return Vec::new();
        };

        candidate_connection_ids
            .into_iter()
            .filter_map(|connection_id| {
                entry
                    .subscribers
                    .get(&connection_id)
                    .cloned()
                    .map(|identity| ThreadSubscriber {
                        connection_id,
                        identity,
                    })
            })
            .collect()
    }

    /// Removes only subscriptions in the committed authorization scope.
    ///
    /// A workspace-wide access loss removes every thread subscription in that
    /// workspace for the connection. A thread-scoped loss removes only the
    /// exact thread. Unrelated subscriptions and active background turns are
    /// preserved.
    pub(crate) async fn evict_connection_scope(
        &self,
        connection_id: ConnectionId,
        workspace_id: &str,
        thread_id: Option<&str>,
    ) -> Vec<ThreadSubscriber> {
        let workspace_id = workspace_id.trim();
        if workspace_id.is_empty() {
            return Vec::new();
        }

        let mut state = self.state.write().await;
        let candidates = state
            .thread_ids_by_connection
            .get(&connection_id)
            .into_iter()
            .flat_map(|thread_ids| thread_ids.iter())
            .filter_map(|candidate_thread_id| {
                let entry = state.threads.get(candidate_thread_id)?;
                (entry.thread.workspace_id == workspace_id
                    && thread_id.is_none_or(|thread_id| thread_id == candidate_thread_id))
                .then(|| candidate_thread_id.clone())
            })
            .collect::<Vec<_>>();
        let mut removed = Vec::with_capacity(candidates.len());

        for candidate_thread_id in candidates {
            let identity = state
                .threads
                .get_mut(candidate_thread_id.as_str())
                .and_then(|entry| {
                    if let Some(token) = entry.subscription_incarnations.remove(&connection_id) {
                        token.retire();
                    }
                    entry.subscribers.remove(&connection_id)
                });
            if let Some(identity) = identity {
                removed.push(ThreadSubscriber {
                    connection_id,
                    identity,
                });
            }
            if let Some(thread_ids) = state.thread_ids_by_connection.get_mut(&connection_id) {
                thread_ids.remove(candidate_thread_id.as_str());
            }
            let remove_thread =
                state
                    .threads
                    .get(candidate_thread_id.as_str())
                    .is_some_and(|entry| {
                        entry.subscribers.is_empty()
                            && !has_in_progress_conversation_turn(&entry.thread)
                    });
            if remove_thread {
                state.threads.remove(candidate_thread_id.as_str());
            }
        }

        if state
            .thread_ids_by_connection
            .get(&connection_id)
            .is_some_and(HashSet::is_empty)
        {
            state.thread_ids_by_connection.remove(&connection_id);
        }

        removed
    }

    pub async fn turn_get(&self, thread_id: &str, turn_id: &str) -> Option<(String, Turn)> {
        let state = self.state.read().await;
        let entry = state.threads.get(thread_id)?;
        let turn = entry.thread.turns.iter().find(|turn| turn.id == turn_id)?;
        Some((entry.thread.workspace_id.clone(), turn.clone()))
    }

    pub(crate) async fn has_running_turn_other_than(&self, thread_id: &str, turn_id: &str) -> bool {
        self.state
            .read()
            .await
            .threads
            .get(thread_id)
            .is_some_and(|entry| {
                entry
                    .thread
                    .turns
                    .iter()
                    .any(|turn| turn.id != turn_id && turn_owns_foreground(turn))
            })
    }

    pub async fn set_turn_prompt_manifest(
        &self,
        thread_id: &str,
        turn_id: &str,
        manifest: pioneer_protocol::PromptManifest,
    ) {
        let mut state = self.state.write().await;
        let Some(entry) = state.threads.get_mut(thread_id) else {
            return;
        };
        let Some(turn) = entry
            .thread
            .turns
            .iter_mut()
            .find(|turn| turn.id == turn_id)
        else {
            return;
        };
        turn.prompt_manifest = Some(manifest);
    }

    pub async fn unload_orphaned_thread_if_idle(&self, thread_id: &str) -> bool {
        let mut state = self.state.write().await;

        let Some(entry) = state.threads.get(thread_id) else {
            return false;
        };

        if !entry.subscribers.is_empty() || has_in_progress_conversation_turn(&entry.thread) {
            return false;
        }

        state.threads.remove(thread_id);
        true
    }

    pub(crate) async fn connection_closed_with_runtime_details(
        &self,
        connection_id: ConnectionId,
    ) -> Vec<UnloadedThreadRuntime> {
        let mut removed_threads = Vec::new();

        let mut state = self.state.write().await;

        let thread_ids = state
            .thread_ids_by_connection
            .remove(&connection_id)
            .unwrap_or_default();

        for thread_id in thread_ids {
            let should_remove = match state.threads.get_mut(&thread_id) {
                Some(entry) => {
                    if let Some(token) = entry.subscription_incarnations.remove(&connection_id) {
                        token.retire();
                    }
                    entry.subscribers.remove(&connection_id);
                    entry.subscribers.is_empty()
                        && !has_in_progress_conversation_turn(&entry.thread)
                }
                None => false,
            };

            if should_remove {
                if let Some(entry) = state.threads.remove(&thread_id) {
                    removed_threads.push(UnloadedThreadRuntime {
                        thread_id,
                        workspace_id: entry.thread.workspace_id,
                        was_runtime_draft: matches!(
                            entry.lifecycle,
                            ThreadEntryLifecycle::RuntimeDraft { .. }
                        ),
                    });
                }
            }
        }

        removed_threads
    }

    #[cfg(test)]
    pub async fn connection_closed(&self, connection_id: ConnectionId) -> Vec<String> {
        self.connection_closed_with_runtime_details(connection_id)
            .await
            .into_iter()
            .map(|thread| thread.thread_id)
            .collect()
    }

    pub async fn thread_unsubscribe(
        &self,
        connection_id: ConnectionId,
        thread_id: &str,
    ) -> ThreadUnsubscribeOutcome {
        self.release_thread_subscription(connection_id, thread_id, None)
            .await
    }

    pub(crate) async fn release_runtime_draft_subscription(
        &self,
        access: &RuntimeDraftAccess,
    ) -> ThreadUnsubscribeOutcome {
        self.release_thread_subscription(
            access.owner().connection_id,
            access.thread_id(),
            Some(access),
        )
        .await
    }

    async fn release_thread_subscription(
        &self,
        connection_id: ConnectionId,
        thread_id: &str,
        draft: Option<&RuntimeDraftAccess>,
    ) -> ThreadUnsubscribeOutcome {
        let mut state = self.state.write().await;

        let Some(entry) = state.threads.get_mut(thread_id) else {
            return ThreadUnsubscribeOutcome {
                response: ThreadUnsubscribeResponse {
                    status: ThreadUnsubscribeStatus::NotLoaded,
                },
                closed_notification: None,
                closed_notification_subscribers: Vec::new(),
            };
        };

        if let Some(access) = draft
            && (entry.thread.workspace_id != access.workspace_id()
                || !matches!(&entry.lifecycle, ThreadEntryLifecycle::RuntimeDraft { owner } if owner == access.owner())
                || entry
                    .thread
                    .turns
                    .iter()
                    .any(|turn| turn.turn_kind == TurnKind::Conversation))
        {
            return ThreadUnsubscribeOutcome {
                response: ThreadUnsubscribeResponse {
                    status: ThreadUnsubscribeStatus::NotSubscribed,
                },
                closed_notification: None,
                closed_notification_subscribers: Vec::new(),
            };
        }

        if let Some(token) = entry.subscription_incarnations.remove(&connection_id) {
            token.retire();
        }
        let Some(removed_identity) = entry.subscribers.remove(&connection_id) else {
            return ThreadUnsubscribeOutcome {
                response: ThreadUnsubscribeResponse {
                    status: ThreadUnsubscribeStatus::NotSubscribed,
                },
                closed_notification: None,
                closed_notification_subscribers: Vec::new(),
            };
        };

        if let Some(thread_ids) = state.thread_ids_by_connection.get_mut(&connection_id) {
            thread_ids.remove(thread_id);
            if thread_ids.is_empty() {
                state.thread_ids_by_connection.remove(&connection_id);
            }
        }

        let should_remove_thread = state.threads.get(thread_id).is_some_and(|entry| {
            entry.subscribers.is_empty() && !has_in_progress_conversation_turn(&entry.thread)
        });

        let closed_notification = if should_remove_thread {
            let workspace_id = state
                .threads
                .get(thread_id)
                .map(|entry| entry.thread.workspace_id.clone())
                .unwrap_or_default();
            state.threads.remove(thread_id);
            Some(ThreadClosedNotification {
                workspace_id,
                thread_id: thread_id.to_owned(),
            })
        } else {
            None
        };

        ThreadUnsubscribeOutcome {
            response: ThreadUnsubscribeResponse {
                status: ThreadUnsubscribeStatus::Unsubscribed,
            },
            closed_notification,
            closed_notification_subscribers: if should_remove_thread {
                vec![ThreadSubscriber {
                    connection_id,
                    identity: removed_identity,
                }]
            } else {
                Vec::new()
            },
        }
    }
}

fn turn_owns_foreground(turn: &Turn) -> bool {
    turn.turn_kind == TurnKind::Conversation
        && turn.work_owner == pioneer_protocol::TurnWorkOwner::Turn
        && turn.status == TurnStatus::InProgress
}

fn has_in_progress_conversation_turn(thread: &Thread) -> bool {
    thread.turns.iter().any(turn_owns_foreground)
}

fn foreground_thread_status(thread: &Thread) -> ThreadStatus {
    if has_in_progress_conversation_turn(thread) {
        ThreadStatus::Active
    } else {
        ThreadStatus::Idle
    }
}

fn merge_thread_metadata(existing_thread: &mut Thread, incoming_thread: &Thread) {
    if existing_thread.id != incoming_thread.id
        || existing_thread.workspace_id != incoming_thread.workspace_id
    {
        return;
    }

    if let Some(name) = incoming_thread
        .name
        .as_ref()
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
    {
        existing_thread.name = Some(name.to_owned());
    }

    if existing_thread.preview.trim().is_empty() && !incoming_thread.preview.trim().is_empty() {
        existing_thread.preview = incoming_thread.preview.clone();
    }

    if incoming_thread.updated_at > existing_thread.updated_at {
        existing_thread.updated_at = incoming_thread.updated_at;
    }

    existing_thread.origin_kind = incoming_thread.origin_kind;
    existing_thread.sidebar_visibility = incoming_thread.sidebar_visibility;
}

#[cfg(test)]
impl ThreadManager {
    pub(crate) async fn subscribe_connection(
        &self,
        thread_id: &str,
        connection_id: ConnectionId,
    ) -> bool {
        let mut state = self.state.write().await;
        let Some(entry) = state.threads.get_mut(thread_id) else {
            return false;
        };

        entry
            .subscribers
            .insert(connection_id, test_subscription_identity(connection_id));
        state
            .thread_ids_by_connection
            .entry(connection_id)
            .or_default()
            .insert(thread_id.to_owned());
        true
    }

    pub(crate) async fn has_thread(&self, thread_id: &str) -> bool {
        self.state.read().await.threads.contains_key(thread_id)
    }
}

#[cfg(test)]
fn test_subscription_identity(connection_id: ConnectionId) -> ThreadSubscriptionIdentity {
    let _ = connection_id;
    ThreadSubscriptionIdentity::new(
        PrincipalId::new("P00000000000000000001").expect("test principal id"),
        AuthSessionId::new("S00000000000000000001").expect("test auth session id"),
    )
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::{ThreadManager, ThreadSubscriptionIdentity};
    use pioneer_protocol::{
        PermissionBehavior, Thread, ThreadMode, ThreadOriginKind, ThreadSidebarVisibility,
        ThreadStartParams, ThreadStatus, ThreadUnsubscribeStatus, ToolPermissionPolicySnapshot,
        TurnKind, TurnOrigin, TurnPermissionMode, TurnPermissionProfileSelection,
        TurnPermissionProfileSource, TurnReasoningSelection, TurnStartParams, TurnStatus,
        UserInput,
    };

    fn start_params(thread_id: &str) -> ThreadStartParams {
        ThreadStartParams {
            thread_id: thread_id.to_owned(),
            workspace_id: "ws_000000000000000001".to_owned(),
            name: None,
            model: None,
            model_provider: None,
            sandbox: None,
            mode: Some(ThreadMode::Chat),
            origin_kind: None,
            sidebar_visibility: None,
            visibility: None,
            agent_nickname: None,
            agent_role: None,
        }
    }

    #[tokio::test]
    async fn thread_start_creates_idle_thread_and_response() {
        let manager = ThreadManager::new("o4-mini", "openai");
        let params = ThreadStartParams {
            thread_id: "thr_000000000000000001".to_owned(),
            workspace_id: "ws_000000000000000001".to_owned(),
            name: None,
            model: Some("o3".to_owned()),
            model_provider: None,
            sandbox: None,
            mode: Some(ThreadMode::Chat),
            origin_kind: None,
            sidebar_visibility: None,
            visibility: None,
            agent_nickname: None,
            agent_role: None,
        };

        let outcome = manager
            .thread_start(1, "ws_000000000000000001".to_owned(), params)
            .await
            .expect("thread start should succeed");

        assert_eq!(outcome.response.thread.status, ThreadStatus::Idle);
        assert_eq!(outcome.response.thread.mode, ThreadMode::Chat);
        assert_eq!(
            outcome.response.thread.workspace_id,
            "ws_000000000000000001"
        );
    }

    #[tokio::test]
    async fn new_user_thread_without_mode_defaults_to_message() {
        let manager = ThreadManager::new("o4-mini", "openai");
        let mut params = start_params("thr_message_default");
        params.mode = None;
        let outcome = manager
            .thread_start(10, "ws_000000000000000001".to_owned(), params)
            .await
            .expect("thread start should succeed");
        assert_eq!(outcome.response.thread.mode, ThreadMode::Message);
    }

    #[tokio::test]
    async fn completed_message_does_not_take_foreground_ownership() {
        let manager = ThreadManager::new("o4-mini", "openai");
        let thread_id = "thr_message_during_agent";
        let thread_start = manager
            .thread_start(
                10,
                "ws_000000000000000001".to_owned(),
                start_params(thread_id),
            )
            .await
            .expect("thread start should succeed");
        let running = manager
            .turn_start(
                10,
                TurnStartParams {
                    service_mode: None,
                    context_authority: None,
                    context_window: None,
                    agent_delegation_routes: Vec::new(),
                    thread_id: thread_id.to_owned(),
                    turn_id: "turn_running_agent".to_owned(),
                    input: vec![UserInput::Text {
                        text: "run".to_owned(),
                        text_elements: Vec::new(),
                    }],
                    capabilities: Vec::new(),
                    model: None,
                    model_provider: None,
                    sandbox_policy: None,
                    mode: Some(ThreadMode::Agent),
                    agent_launch: None,
                    reply_to_turn_id: None,
                    mentioned_principal_ids: Vec::new(),
                    execution_backend: None,
                    reasoning: None,
                    permission_profile: None,
                    cli_runtime_options: None,
                },
            )
            .await
            .expect("Agent turn should start");
        assert_eq!(running.response.turn.status, TurnStatus::InProgress);

        let message = manager
            .prepare_completed_message_turn(
                10,
                &TurnStartParams {
                    service_mode: None,
                    context_authority: None,
                    context_window: None,
                    agent_delegation_routes: Vec::new(),
                    thread_id: thread_id.to_owned(),
                    turn_id: "turn_message".to_owned(),
                    input: vec![UserInput::Text {
                        text: "hello".to_owned(),
                        text_elements: Vec::new(),
                    }],
                    capabilities: Vec::new(),
                    model: None,
                    model_provider: None,
                    sandbox_policy: None,
                    mode: Some(ThreadMode::Message),
                    agent_launch: None,
                    reply_to_turn_id: None,
                    mentioned_principal_ids: Vec::new(),
                    execution_backend: None,
                    reasoning: None,
                    permission_profile: None,
                    cli_runtime_options: None,
                },
                pioneer_protocol::TurnAuthorSnapshot {
                    cli_runtime_kind: None,
                    actor: pioneer_protocol::PersistedActorRef::System,
                    display_name: "System".to_owned(),
                    nickname: "system".to_owned(),
                    avatar_revision: None,
                    agent: None,
                },
                Vec::new(),
            )
            .await
            .expect("Message should prepare while Agent runs");
        assert_eq!(message.response.turn.status, TurnStatus::Completed);
        assert_eq!(
            message.started_notification.turn.status,
            TurnStatus::InProgress
        );
        assert_eq!(
            message.completed_notification.turn.status,
            TurnStatus::Completed
        );
        assert_eq!(
            manager
                .thread_get(thread_id)
                .await
                .expect("thread")
                .turns
                .len(),
            1,
            "prepare must not expose a running Message"
        );

        manager
            .commit_completed_message_turn(&message)
            .await
            .expect("committed Message should apply");
        let loaded_thread = manager.thread_get(thread_id).await.expect("thread");
        assert_eq!(loaded_thread.status, ThreadStatus::Active);
        assert_eq!(loaded_thread.mode, ThreadMode::Chat);
        assert_eq!(loaded_thread.turns.len(), 2);
        assert_eq!(loaded_thread.turns[0].status, TurnStatus::InProgress);
        assert_eq!(loaded_thread.turns[1].status, TurnStatus::Completed);
        assert_eq!(loaded_thread.turns[1].mode, ThreadMode::Message);
        assert_eq!(
            loaded_thread.workspace_id,
            thread_start.response.thread.workspace_id
        );

        let mut persisted_thread = loaded_thread.clone();
        persisted_thread.preview.clear();
        persisted_thread.updated_at = persisted_thread.updated_at.saturating_add(1);
        let persisted_message = persisted_thread
            .turns
            .iter_mut()
            .find(|turn| turn.id == "turn_message")
            .expect("persisted Message");
        persisted_message.message_revision = 1;
        persisted_message.message_deleted = true;
        manager
            .sync_message_mutation_from_persisted(&persisted_thread, "turn_message")
            .await
            .expect("Message mutation should synchronize");
        let synchronized = manager.thread_get(thread_id).await.expect("thread");
        assert_eq!(synchronized.status, ThreadStatus::Active);
        assert_eq!(synchronized.turns[0].status, TurnStatus::InProgress);
        assert!(synchronized.turns[1].message_deleted);
        assert_eq!(synchronized.turns[1].message_revision, 1);
        assert!(synchronized.preview.is_empty());
    }

    #[tokio::test]
    async fn concurrent_native_turn_identity_admission_has_exactly_one_winner() {
        let manager = ThreadManager::new("o4-mini", "openai");
        let thread_id = "thr_native_duplicate_concurrent";
        manager
            .thread_start(
                10,
                "ws_000000000000000001".to_owned(),
                start_params(thread_id),
            )
            .await
            .expect("thread should start");
        let params = TurnStartParams {
            service_mode: None,
            context_authority: None,
            context_window: None,
            agent_delegation_routes: Vec::new(),
            thread_id: thread_id.to_owned(),
            turn_id: "turn_native_duplicate_concurrent".to_owned(),
            input: vec![UserInput::Text {
                text: "execute one admission".to_owned(),
                text_elements: Vec::new(),
            }],
            capabilities: Vec::new(),
            model: None,
            model_provider: None,
            sandbox_policy: None,
            mode: Some(ThreadMode::Agent),
            agent_launch: None,
            reply_to_turn_id: None,
            mentioned_principal_ids: Vec::new(),
            execution_backend: None,
            reasoning: None,
            permission_profile: None,
            cli_runtime_options: None,
        };
        let (first, second) = tokio::join!(
            manager.turn_start(10, params.clone()),
            manager.turn_start(10, params)
        );
        assert_eq!(usize::from(first.is_ok()) + usize::from(second.is_ok()), 1);
        let rejected = first.err().or_else(|| second.err()).expect("one rejection");
        assert!(format!("{rejected:#}").contains("already exists"));
        let loaded = manager.thread_get(thread_id).await.expect("thread");
        assert_eq!(
            loaded
                .turns
                .iter()
                .filter(|turn| turn.id == "turn_native_duplicate_concurrent")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn every_native_terminal_status_fences_sequential_identity_reuse() {
        let manager = ThreadManager::new("o4-mini", "openai");
        let thread_id = "thr_native_terminal_identity_matrix";
        manager
            .thread_start(
                10,
                "ws_000000000000000001".to_owned(),
                start_params(thread_id),
            )
            .await
            .expect("thread should start");
        for (suffix, status) in [
            ("completed", TurnStatus::Completed),
            ("failed", TurnStatus::Failed),
            ("blocked", TurnStatus::Blocked),
            ("interrupted", TurnStatus::Interrupted),
        ] {
            let params = TurnStartParams {
                service_mode: None,
                context_authority: None,
                context_window: None,
                agent_delegation_routes: Vec::new(),
                thread_id: thread_id.to_owned(),
                turn_id: format!("turn_terminal_{suffix}"),
                input: vec![UserInput::Text {
                    text: suffix.to_owned(),
                    text_elements: Vec::new(),
                }],
                capabilities: Vec::new(),
                model: None,
                model_provider: None,
                sandbox_policy: None,
                mode: Some(ThreadMode::Agent),
                agent_launch: None,
                reply_to_turn_id: None,
                mentioned_principal_ids: Vec::new(),
                execution_backend: None,
                reasoning: None,
                permission_profile: None,
                cli_runtime_options: None,
            };
            manager
                .turn_start(10, params.clone())
                .await
                .expect("first admission should succeed");
            manager
                .turn_finish(thread_id, params.turn_id.as_str(), status, None)
                .await
                .expect("turn should become terminal");
            let turn_id = params.turn_id.clone();
            let error = manager
                .turn_start(10, params)
                .await
                .expect_err("terminal turn identity must not be admitted twice");
            assert!(
                format!("{error:#}").contains("already exists"),
                "duplicate admission must return an identity conflict: {error:#}"
            );
            let loaded = manager.thread_get(thread_id).await.expect("thread");
            let matching = loaded
                .turns
                .iter()
                .filter(|turn| turn.id == turn_id)
                .collect::<Vec<_>>();
            assert_eq!(matching.len(), 1);
            assert_eq!(matching[0].status, status);
        }
    }

    #[tokio::test]
    async fn concurrent_completed_messages_merge_without_regressing_loaded_thread_state() {
        let manager = ThreadManager::new("o4-mini", "openai");
        let thread_id = "thr_concurrent_messages";
        let started = manager
            .thread_start(
                10,
                "ws_000000000000000001".to_owned(),
                start_params(thread_id),
            )
            .await
            .expect("thread should start");
        let base_updated_at = started.response.thread.updated_at;
        let author = pioneer_protocol::TurnAuthorSnapshot {
            cli_runtime_kind: None,
            actor: pioneer_protocol::PersistedActorRef::System,
            display_name: "System".to_owned(),
            nickname: "system".to_owned(),
            avatar_revision: None,
            agent: None,
        };
        let params = |turn_id: &str, text: &str| TurnStartParams {
            service_mode: None,
            context_authority: None,
            context_window: None,
            agent_delegation_routes: Vec::new(),
            thread_id: thread_id.to_owned(),
            turn_id: turn_id.to_owned(),
            input: vec![UserInput::Text {
                text: text.to_owned(),
                text_elements: Vec::new(),
            }],
            capabilities: Vec::new(),
            model: None,
            model_provider: None,
            sandbox_policy: None,
            mode: Some(ThreadMode::Message),
            agent_launch: None,
            reply_to_turn_id: None,
            mentioned_principal_ids: Vec::new(),
            execution_backend: None,
            reasoning: None,
            permission_profile: None,
            cli_runtime_options: None,
        };
        let mut older = manager
            .prepare_completed_message_turn(
                10,
                &params("turn_message_older", "older"),
                author.clone(),
                Vec::new(),
            )
            .await
            .expect("older Message should prepare");
        let mut newer = manager
            .prepare_completed_message_turn(
                10,
                &params("turn_message_newer", "newer"),
                author,
                Vec::new(),
            )
            .await
            .expect("newer Message should prepare");
        older.final_thread.updated_at = base_updated_at + 1;
        newer.final_thread.updated_at = base_updated_at + 2;

        manager
            .commit_completed_message_turn(&newer)
            .await
            .expect("newer committed Message should apply");
        manager
            .commit_completed_message_turn(&older)
            .await
            .expect("older committed Message should merge");

        let thread = manager.thread_get(thread_id).await.expect("thread");
        assert_eq!(thread.preview, "newer");
        assert_eq!(thread.updated_at, base_updated_at + 2);
        assert_eq!(thread.turns.len(), 2);
        assert!(thread.turns.iter().all(|turn| {
            turn.mode == ThreadMode::Message && turn.status == TurnStatus::Completed
        }));
    }

    #[tokio::test]
    async fn thread_start_accepts_agent_mode() {
        let manager = ThreadManager::new("o4-mini", "openai");
        let mut params = start_params("thr_000000000000000099");
        params.mode = Some(ThreadMode::Agent);

        let outcome = manager
            .thread_start(1, "ws_000000000000000001".to_owned(), params)
            .await
            .expect("thread start should succeed");

        assert_eq!(outcome.response.thread.mode, ThreadMode::Agent);
    }

    #[tokio::test]
    async fn thread_start_uses_configured_model_defaults() {
        let manager = ThreadManager::new("gpt-4.1", "custom-provider");

        let outcome = manager
            .thread_start(
                1,
                "ws_000000000000000001".to_owned(),
                start_params("thr_000000000000000003"),
            )
            .await
            .expect("thread start should succeed");

        assert_eq!(outcome.response.thread.model, "gpt-4.1");
        assert_eq!(outcome.response.thread.model_provider, "custom-provider");
    }

    #[tokio::test]
    async fn thread_start_with_seed_preserves_updated_at_on_subscribe() {
        let manager = ThreadManager::new("o4-mini", "openai");
        let seed_updated_at = 1_700_000_000_i64;
        let seed_thread = Thread {
            context_window: None,
            service_mode: None,
            context_authority: None,
            workspace_id: "ws_000000000000000001".to_owned(),
            id: "thr_000000000000000099".to_owned(),
            name: Some("seed".to_owned()),
            preview: "seed preview".to_owned(),
            preview_author: None,
            mode: ThreadMode::Chat,
            model: "o4-mini".to_owned(),
            model_provider: "openai".to_owned(),
            reasoning_effort: None,
            created_at: seed_updated_at - 10,
            updated_at: seed_updated_at,
            status: ThreadStatus::Idle,
            origin_kind: ThreadOriginKind::User,
            sidebar_visibility: ThreadSidebarVisibility::Visible,
            agent_nickname: None,
            agent_role: None,
            visibility: None,
            turns: vec![pioneer_protocol::Turn {
                work_owner: Default::default(),
                id: "turn_000000000000000099".to_owned(),
                status: TurnStatus::Completed,
                turn_kind: Default::default(),
                origin: Default::default(),
                mode: Default::default(),
                author: None,
                reply_to_turn_id: None,
                mentions: Vec::new(),
                message_revision: 0,
                message_deleted: false,
                error: None,
                prompt_manifest: None,
                permission_profile: pioneer_protocol::default_turn_permission_profile_snapshot(),
            }],
        };

        let outcome = manager
            .thread_start_seeded(
                1,
                "ws_000000000000000001".to_owned(),
                start_params("thr_000000000000000099"),
                Some(seed_thread),
                None,
            )
            .await
            .expect("thread start with seed should succeed");

        assert_eq!(outcome.response.thread.updated_at, seed_updated_at);
    }

    #[tokio::test]
    async fn thread_start_with_seed_refreshes_existing_thread_name() {
        let manager = ThreadManager::new("o4-mini", "openai");
        let thread_id = "thr_000000000000000120";

        let initial = manager
            .thread_start(
                1,
                "ws_000000000000000001".to_owned(),
                start_params(thread_id),
            )
            .await
            .expect("initial thread start should succeed");

        let mut seed_thread = initial.response.thread.clone();
        seed_thread.name = Some("Обновленный заголовок".to_owned());

        let outcome = manager
            .thread_start_seeded(
                2,
                "ws_000000000000000001".to_owned(),
                start_params(thread_id),
                Some(seed_thread),
                None,
            )
            .await
            .expect("seeded thread start should succeed");

        assert_eq!(
            outcome.response.thread.name.as_deref(),
            Some("Обновленный заголовок")
        );
    }

    #[tokio::test]
    async fn persisted_thread_restore_preserves_running_turn_for_terminal_lifecycle() {
        let manager = ThreadManager::new("o4-mini", "openai");
        let thread_id = "thr_000000000000000121";
        let turn_id = "turn_000000000000000121";
        let thread = Thread {
            context_window: None,
            service_mode: None,
            context_authority: None,
            workspace_id: "ws_000000000000000001".to_owned(),
            id: thread_id.to_owned(),
            name: Some("restored".to_owned()),
            preview: "running work".to_owned(),
            preview_author: None,
            mode: ThreadMode::Agent,
            model: "o4-mini".to_owned(),
            model_provider: "openai".to_owned(),
            reasoning_effort: None,
            created_at: 1_700_000_000,
            updated_at: 1_700_000_010,
            status: ThreadStatus::Active,
            origin_kind: ThreadOriginKind::User,
            sidebar_visibility: ThreadSidebarVisibility::Visible,
            agent_nickname: None,
            agent_role: None,
            visibility: None,
            turns: vec![pioneer_protocol::Turn {
                work_owner: Default::default(),
                id: turn_id.to_owned(),
                status: TurnStatus::InProgress,
                turn_kind: Default::default(),
                origin: Default::default(),
                mode: Default::default(),
                author: None,
                reply_to_turn_id: None,
                mentions: Vec::new(),
                message_revision: 0,
                message_deleted: false,
                error: None,
                prompt_manifest: None,
                permission_profile: pioneer_protocol::default_turn_permission_profile_snapshot(),
            }],
        };

        manager
            .system_thread_restore_persisted(thread, None)
            .await
            .expect("persisted thread restore should succeed");
        manager
            .turn_finish(thread_id, turn_id, TurnStatus::Completed, None)
            .await
            .expect("restored turn should use the normal terminal lifecycle");

        let (_, turn) = manager
            .turn_get(thread_id, turn_id)
            .await
            .expect("restored turn should remain addressable");
        assert_eq!(turn.status, TurnStatus::Completed);
    }

    #[tokio::test]
    async fn resume_rejects_conflicting_loaded_turns_before_durable_transition() {
        for statuses in [
            vec![TurnStatus::Blocked, TurnStatus::Blocked],
            vec![TurnStatus::Blocked, TurnStatus::Completed],
            vec![TurnStatus::Completed],
        ] {
            let manager = ThreadManager::new("o4-mini", "openai");
            let thread_id = "thr_resume_loaded_conflict";
            let workspace_id = "ws_000000000000000001";
            manager
                .thread_start(10, workspace_id.to_owned(), start_params(thread_id))
                .await
                .unwrap();
            // Corrupt only the loaded projection, preserving the real resume
            // boundary: it must refuse before polling the durable transition.
            {
                let mut state = manager.state.write().await;
                let entry = state.threads.get_mut(thread_id).unwrap();
                entry.thread.turns = statuses
                    .iter()
                    .map(|status| pioneer_protocol::Turn {
                        work_owner: Default::default(),
                        id: "turn_resume_loaded_conflict".into(),
                        status: *status,
                        turn_kind: Default::default(),
                        origin: Default::default(),
                        mode: ThreadMode::Agent,
                        author: None,
                        reply_to_turn_id: None,
                        mentions: Vec::new(),
                        message_revision: 0,
                        message_deleted: false,
                        error: None,
                        prompt_manifest: None,
                        permission_profile:
                            pioneer_protocol::default_turn_permission_profile_snapshot(),
                    })
                    .collect();
            }
            let before = manager.thread_get(thread_id).await.unwrap();
            let transitioned = std::sync::atomic::AtomicBool::new(false);
            let error = manager
                .resume_blocked_turn_with_projection(
                    workspace_id,
                    thread_id,
                    "turn_resume_loaded_conflict",
                    async {
                        transitioned.store(true, std::sync::atomic::Ordering::SeqCst);
                        Ok(((), None))
                    },
                )
                .await
                .unwrap_err();
            assert!(error.to_string().contains(if statuses.len() > 1 {
                "duplicate Turns"
            } else {
                "conflicting terminal result"
            }));
            assert!(!transitioned.load(std::sync::atomic::Ordering::SeqCst));
            assert_eq!(manager.thread_get(thread_id).await.unwrap(), before);
        }
    }

    #[tokio::test]
    async fn persisted_task_run_occurrence_does_not_block_new_conversation_turn() {
        let manager = ThreadManager::new("o4-mini", "openai");
        let workspace_id = "ws_000000000000000001";
        let thread_id = "thr_000000000000000122";
        let task_turn_id = "run_0000000000000000122";
        let thread = Thread {
            context_window: None,
            service_mode: None,
            context_authority: None,
            workspace_id: workspace_id.to_owned(),
            id: thread_id.to_owned(),
            name: Some("restored detached task".to_owned()),
            preview: "background work".to_owned(),
            preview_author: None,
            mode: ThreadMode::Agent,
            model: "o4-mini".to_owned(),
            model_provider: "openai".to_owned(),
            reasoning_effort: None,
            created_at: 1_700_000_000,
            updated_at: 1_700_000_010,
            // Legacy projections marked the parent active for this task turn.
            status: ThreadStatus::Active,
            origin_kind: ThreadOriginKind::User,
            sidebar_visibility: ThreadSidebarVisibility::Visible,
            agent_nickname: None,
            agent_role: None,
            visibility: None,
            turns: vec![pioneer_protocol::Turn {
                work_owner: Default::default(),
                id: task_turn_id.to_owned(),
                status: TurnStatus::InProgress,
                turn_kind: TurnKind::TaskRun,
                origin: TurnOrigin::DetachedTask,
                mode: Default::default(),
                author: None,
                reply_to_turn_id: None,
                mentions: Vec::new(),
                message_revision: 0,
                message_deleted: false,
                error: None,
                prompt_manifest: None,
                permission_profile: pioneer_protocol::default_turn_permission_profile_snapshot(),
            }],
        };

        manager
            .system_thread_restore_persisted(thread, None)
            .await
            .expect("persisted task occurrence should restore");
        assert_eq!(
            manager
                .thread_get(thread_id)
                .await
                .expect("restored parent should exist")
                .status,
            ThreadStatus::Idle
        );

        manager
            .thread_start_seeded(
                10,
                workspace_id.to_owned(),
                start_params(thread_id),
                None,
                None,
            )
            .await
            .expect("user should subscribe to restored parent");
        let foreground = manager
            .turn_start(
                10,
                TurnStartParams {
                    service_mode: None,
                    context_authority: None,
                    context_window: None,
                    agent_delegation_routes: Vec::new(),
                    thread_id: thread_id.to_owned(),
                    turn_id: "turn_000000000000000122".to_owned(),
                    input: vec![UserInput::Text {
                        text: "continue chatting".to_owned(),
                        text_elements: Vec::new(),
                    }],
                    capabilities: Vec::new(),
                    model: None,
                    model_provider: None,
                    sandbox_policy: None,
                    mode: None,
                    agent_launch: None,
                    reply_to_turn_id: None,
                    mentioned_principal_ids: Vec::new(),
                    execution_backend: None,
                    reasoning: None,
                    permission_profile: None,
                    cli_runtime_options: None,
                },
            )
            .await
            .expect("detached task occurrence must not block a conversation turn");

        assert_eq!(foreground.response.turn.turn_kind, TurnKind::Conversation);
        assert_eq!(foreground.response.turn.status, TurnStatus::InProgress);
        assert_eq!(
            manager
                .turn_get(thread_id, task_turn_id)
                .await
                .expect("task occurrence should remain independently in progress")
                .1
                .status,
            TurnStatus::InProgress
        );
    }

    #[tokio::test]
    async fn connection_closed_discards_runtime_draft_with_its_owner() {
        let manager = ThreadManager::new("o4-mini", "openai");
        let outcome = manager
            .thread_start(
                10,
                "ws_000000000000000001".to_owned(),
                start_params("thr_000000000000000004"),
            )
            .await
            .expect("thread start should succeed");

        let thread_id = outcome.response.thread.id.clone();
        let removed = manager.connection_closed(10).await;

        assert_eq!(removed, vec![thread_id.clone()]);
        assert!(!manager.has_thread(&thread_id).await);
    }

    #[tokio::test]
    async fn runtime_draft_authorization_requires_exact_connection_and_identity() {
        let manager = ThreadManager::new("o4-mini", "openai");
        let identity = ThreadSubscriptionIdentity::new(
            pioneer_protocol::PrincipalId::new("P00000000000000000001").expect("principal id"),
            pioneer_protocol::AuthSessionId::new("S00000000000000000001").expect("session id"),
        );
        let thread_id = "thr_runtime_owner_exact";
        manager
            .thread_start_authenticated(
                10,
                identity.clone(),
                "ws_000000000000000001".to_owned(),
                start_params(thread_id),
            )
            .await
            .expect("runtime draft should start");

        assert!(
            manager
                .authorize_runtime_draft(10, &identity, thread_id, Some("ws_000000000000000001"),)
                .await
                .is_some()
        );
        assert!(
            manager
                .authorize_runtime_draft(11, &identity, thread_id, Some("ws_000000000000000001"),)
                .await
                .is_none()
        );
        let access = manager
            .authorize_runtime_draft(10, &identity, thread_id, None)
            .await
            .unwrap();
        let opened = manager.open_runtime_draft(&access).await.unwrap();
        assert_eq!(opened.response.thread.id, thread_id);
        // Opening must preserve runtime-only lifecycle and exact owner policy.
        assert!(
            manager
                .authorize_runtime_draft(10, &identity, thread_id, None)
                .await
                .is_some()
        );
        let other_session = ThreadSubscriptionIdentity::new(
            identity.principal_id.clone(),
            pioneer_protocol::AuthSessionId::new("S00000000000000000002")
                .expect("other session id"),
        );
        assert!(
            manager
                .authorize_runtime_draft(
                    10,
                    &other_session,
                    thread_id,
                    Some("ws_000000000000000001"),
                )
                .await
                .is_none()
        );
        let workspace_id = "ws_000000000000000001";
        let persisted = HashSet::new();
        let id = |thread: &Thread| thread.id.clone();
        assert_eq!(
            manager
                .thread_tree_runtime_rows(workspace_id, 10, &identity, &persisted, id)
                .await,
            vec![thread_id.to_owned()],
        );
        assert!(
            manager
                .thread_tree_runtime_rows(workspace_id, 11, &identity, &persisted, id)
                .await
                .is_empty()
        );
        assert!(
            manager
                .thread_tree_runtime_rows(workspace_id, 10, &other_session, &persisted, id)
                .await
                .is_empty()
        );
        manager.connection_closed(10).await;
        assert!(manager.open_runtime_draft(&access).await.is_none());
        assert!(!manager.has_thread(thread_id).await);
    }

    #[tokio::test]
    async fn connection_closed_keeps_durable_thread_when_other_subscriber_exists() {
        let manager = ThreadManager::new("o4-mini", "openai");
        let outcome = manager
            .thread_start(
                10,
                "ws_000000000000000001".to_owned(),
                start_params("thr_000000000000000005"),
            )
            .await
            .expect("thread start should succeed");

        let thread_id = outcome.response.thread.id.clone();
        manager
            .thread_start_seeded(
                11,
                "ws_000000000000000001".to_owned(),
                start_params(thread_id.as_str()),
                Some(outcome.response.thread),
                None,
            )
            .await
            .expect("persisted thread should accept another subscriber");

        let removed = manager.connection_closed(10).await;
        assert!(removed.is_empty());
        assert!(manager.has_thread(&thread_id).await);

        let removed = manager.connection_closed(11).await;
        assert_eq!(removed, vec![thread_id.clone()]);
        assert!(!manager.has_thread(&thread_id).await);
    }

    #[tokio::test]
    async fn connection_closed_keeps_thread_when_turn_is_in_progress() {
        let manager = ThreadManager::new("o4-mini", "openai");
        let thread_outcome = manager
            .thread_start(
                10,
                "ws_000000000000000001".to_owned(),
                start_params("thr_000000000000000012"),
            )
            .await
            .expect("thread start should succeed");

        let thread_id = thread_outcome.response.thread.id.clone();
        let turn_id = "turn_000000000000000200".to_owned();
        manager
            .turn_start(
                10,
                TurnStartParams {
                    service_mode: None,
                    context_authority: None,
                    context_window: None,
                    agent_delegation_routes: Vec::new(),
                    thread_id: thread_id.clone(),
                    turn_id: turn_id.clone(),
                    input: vec![UserInput::Text {
                        text: "long running".to_owned(),
                        text_elements: Vec::new(),
                    }],
                    capabilities: Vec::new(),
                    model: None,
                    model_provider: None,
                    sandbox_policy: None,
                    mode: None,
                    agent_launch: None,
                    reply_to_turn_id: None,
                    mentioned_principal_ids: Vec::new(),
                    execution_backend: None,
                    reasoning: None,
                    permission_profile: None,
                    cli_runtime_options: None,
                },
            )
            .await
            .expect("turn start should succeed");

        let removed = manager.connection_closed(10).await;
        assert!(removed.is_empty());
        assert!(manager.has_thread(&thread_id).await);

        manager
            .turn_finish(&thread_id, &turn_id, TurnStatus::Completed, None)
            .await
            .expect("turn finish should succeed");

        let unloaded = manager.unload_orphaned_thread_if_idle(&thread_id).await;
        assert!(unloaded);
        assert!(!manager.has_thread(&thread_id).await);
    }

    #[tokio::test]
    async fn concurrent_agent_child_keeps_thread_active_until_both_turns_finish() {
        let manager = ThreadManager::new("o4-mini", "openai");
        let thread_id = "thr_concurrent_agent_child";
        manager
            .thread_start(
                10,
                "ws_000000000000000001".to_owned(),
                start_params(thread_id),
            )
            .await
            .expect("thread should start");

        let parent_turn_id = "turn_parent_agent";
        manager
            .turn_start(
                10,
                TurnStartParams {
                    service_mode: None,
                    context_authority: None,
                    context_window: None,
                    agent_delegation_routes: Vec::new(),
                    thread_id: thread_id.to_owned(),
                    turn_id: parent_turn_id.to_owned(),
                    input: vec![UserInput::Text {
                        text: "parent".to_owned(),
                        text_elements: Vec::new(),
                    }],
                    capabilities: Vec::new(),
                    model: None,
                    model_provider: None,
                    sandbox_policy: None,
                    mode: Some(ThreadMode::Agent),
                    agent_launch: None,
                    reply_to_turn_id: None,
                    mentioned_principal_ids: Vec::new(),
                    execution_backend: None,
                    reasoning: None,
                    permission_profile: None,
                    cli_runtime_options: None,
                },
            )
            .await
            .expect("parent Agent turn should start");

        let child_turn_id = "turn_child_agent";
        let child = manager
            .concurrent_agent_turn_start_with_permission_profile(
                TurnStartParams {
                    service_mode: None,
                    context_authority: None,
                    context_window: None,
                    agent_delegation_routes: Vec::new(),
                    thread_id: thread_id.to_owned(),
                    turn_id: child_turn_id.to_owned(),
                    input: vec![UserInput::Text {
                        text: "child".to_owned(),
                        text_elements: Vec::new(),
                    }],
                    capabilities: Vec::new(),
                    model: None,
                    model_provider: None,
                    sandbox_policy: None,
                    mode: Some(ThreadMode::Agent),
                    agent_launch: None,
                    reply_to_turn_id: None,
                    mentioned_principal_ids: Vec::new(),
                    execution_backend: None,
                    reasoning: None,
                    permission_profile: None,
                    cli_runtime_options: None,
                },
                pioneer_protocol::resolve_turn_permission_profile(None),
                pioneer_protocol::TurnAuthorSnapshot {
                    cli_runtime_kind: None,
                    actor: pioneer_protocol::PersistedActorRef::System,
                    display_name: "Child Agent".to_owned(),
                    nickname: "child-agent".to_owned(),
                    avatar_revision: None,
                    agent: None,
                },
            )
            .await
            .expect("concurrent child Agent turn should start");
        assert_eq!(child.response.turn.status, TurnStatus::InProgress);
        assert_eq!(
            manager.thread_get(thread_id).await.expect("thread").status,
            ThreadStatus::Active
        );

        manager
            .turn_finish(thread_id, parent_turn_id, TurnStatus::Completed, None)
            .await
            .expect("parent should finish");
        assert_eq!(
            manager.thread_get(thread_id).await.expect("thread").status,
            ThreadStatus::Active,
            "the running child must retain active thread state"
        );

        manager
            .turn_finish(thread_id, child_turn_id, TurnStatus::Completed, None)
            .await
            .expect("child should finish");
        assert_eq!(
            manager.thread_get(thread_id).await.expect("thread").status,
            ThreadStatus::Idle
        );
    }

    #[tokio::test]
    async fn thread_unsubscribe_returns_not_loaded_for_unknown_thread() {
        let manager = ThreadManager::new("o4-mini", "openai");

        let outcome = manager.thread_unsubscribe(1, "missing").await;

        assert_eq!(outcome.response.status, ThreadUnsubscribeStatus::NotLoaded);
        assert!(outcome.closed_notification.is_none());
    }

    #[tokio::test]
    async fn thread_unsubscribe_returns_not_subscribed_for_other_connection() {
        let manager = ThreadManager::new("o4-mini", "openai");
        let outcome = manager
            .thread_start(
                10,
                "ws_000000000000000001".to_owned(),
                start_params("thr_000000000000000006"),
            )
            .await
            .expect("thread start should succeed");
        let thread_id = outcome.response.thread.id;

        let outcome = manager.thread_unsubscribe(11, &thread_id).await;

        assert_eq!(
            outcome.response.status,
            ThreadUnsubscribeStatus::NotSubscribed
        );
        assert!(outcome.closed_notification.is_none());
        assert!(manager.has_thread(&thread_id).await);
    }

    #[tokio::test]
    async fn thread_unsubscribe_discards_runtime_draft_when_owner_leaves() {
        let manager = ThreadManager::new("o4-mini", "openai");
        let outcome = manager
            .thread_start(
                10,
                "ws_000000000000000001".to_owned(),
                start_params("thr_000000000000000007"),
            )
            .await
            .expect("thread start should succeed");
        let thread_id = outcome.response.thread.id;

        let outcome = manager.thread_unsubscribe(10, &thread_id).await;

        assert_eq!(
            outcome.response.status,
            ThreadUnsubscribeStatus::Unsubscribed
        );
        assert_eq!(
            outcome
                .closed_notification
                .map(|value| (value.workspace_id, value.thread_id)),
            Some(("ws_000000000000000001".to_owned(), thread_id.clone()))
        );
        assert!(!manager.has_thread(&thread_id).await);
    }

    #[tokio::test]
    async fn thread_unsubscribe_keeps_durable_thread_when_subscribers_remain() {
        let manager = ThreadManager::new("o4-mini", "openai");
        let outcome = manager
            .thread_start(
                10,
                "ws_000000000000000001".to_owned(),
                start_params("thr_000000000000000008"),
            )
            .await
            .expect("thread start should succeed");
        let thread_id = outcome.response.thread.id.clone();
        manager
            .thread_start_seeded(
                11,
                "ws_000000000000000001".to_owned(),
                start_params(thread_id.as_str()),
                Some(outcome.response.thread),
                None,
            )
            .await
            .expect("persisted thread should accept another subscriber");

        let outcome = manager.thread_unsubscribe(10, &thread_id).await;

        assert_eq!(
            outcome.response.status,
            ThreadUnsubscribeStatus::Unsubscribed
        );
        assert!(outcome.closed_notification.is_none());
        assert!(manager.has_thread(&thread_id).await);
    }

    #[tokio::test]
    async fn ask_overrides_explicit_full_access_even_when_mode_comes_from_thread() {
        let manager = ThreadManager::new("o4-mini", "openai");
        let thread_outcome = manager
            .thread_start(
                10,
                "ws_000000000000000001".to_owned(),
                start_params("thr_000000000000000009"),
            )
            .await
            .expect("thread start should succeed");

        let turn_outcome = manager
            .turn_start(
                10,
                TurnStartParams {
                    service_mode: None,
                    context_authority: None,
                    context_window: None,
                    agent_delegation_routes: Vec::new(),
                    thread_id: thread_outcome.response.thread.id.clone(),
                    turn_id: "turn_000000000000000001".to_owned(),
                    input: vec![UserInput::Text {
                        text: "hello world".to_owned(),
                        text_elements: Vec::new(),
                    }],
                    capabilities: Vec::new(),
                    model: None,
                    model_provider: None,
                    sandbox_policy: None,
                    mode: None,
                    agent_launch: None,
                    reply_to_turn_id: None,
                    mentioned_principal_ids: Vec::new(),
                    execution_backend: None,
                    reasoning: None,
                    permission_profile: Some(TurnPermissionProfileSelection::full_access()),
                    cli_runtime_options: None,
                },
            )
            .await
            .expect("turn start should succeed");

        assert_eq!(turn_outcome.response.turn.status, TurnStatus::InProgress);
        assert_eq!(
            turn_outcome.started_notification.turn.status,
            TurnStatus::InProgress
        );
        let permission_profile = &turn_outcome.response.turn.permission_profile;
        assert_eq!(
            permission_profile,
            &pioneer_protocol::ask_turn_permission_profile()
        );
        assert_eq!(
            &turn_outcome.materialization.turn.permission_profile,
            permission_profile
        );
    }

    #[tokio::test]
    async fn manual_image_in_task_thread_keeps_the_conversation_selection() {
        let manager = ThreadManager::new("o4-mini", "openai");
        let thread_outcome = manager
            .thread_start(
                10,
                "ws_000000000000000001".to_owned(),
                start_params("thr_000000000000000009"),
            )
            .await
            .expect("thread start should succeed");

        let id = &thread_outcome.response.thread.id;
        manager
            .state
            .write()
            .await
            .threads
            .get_mut(id)
            .unwrap()
            .thread
            .origin_kind = ThreadOriginKind::TaskRun;
        let turn_outcome = manager
            .turn_start(
                10,
                TurnStartParams {
                    service_mode: None,
                    context_authority: None,
                    context_window: None,
                    agent_delegation_routes: Vec::new(),
                    thread_id: thread_outcome.response.thread.id.clone(),
                    turn_id: "turn_000000000000000001".to_owned(),
                    input: vec![UserInput::Text {
                        text: "hello world".to_owned(),
                        text_elements: Vec::new(),
                    }],
                    capabilities: Vec::new(),
                    model: Some("picture".into()),
                    model_provider: Some("images".into()),
                    sandbox_policy: None,
                    mode: Some(ThreadMode::Image),
                    agent_launch: None,
                    reply_to_turn_id: None,
                    mentioned_principal_ids: Vec::new(),
                    execution_backend: None,
                    reasoning: None,
                    permission_profile: None,
                    cli_runtime_options: None,
                },
            )
            .await
            .expect("turn start should succeed");

        let stored = manager.thread_get(id).await.unwrap();
        assert_eq!(stored.model, "o4-mini");
        assert_eq!(stored.model_provider, "openai");
        assert_eq!(turn_outcome.materialization.thread.model, "picture");
        assert_eq!(turn_outcome.materialization.thread.model_provider, "images");
        assert_eq!(turn_outcome.response.turn.mode, ThreadMode::Image);
        assert!(
            turn_outcome
                .response
                .turn
                .permission_profile
                .denies_all_actions()
        );
    }

    #[tokio::test]
    async fn turn_start_creates_running_turn_and_marks_thread_active() {
        let manager = ThreadManager::new("o4-mini", "openai");
        let thread_outcome = manager
            .thread_start(
                10,
                "ws_000000000000000001".to_owned(),
                start_params("thr_000000000000000009"),
            )
            .await
            .expect("thread start should succeed");

        let turn_outcome = manager
            .turn_start(
                10,
                TurnStartParams {
                    service_mode: None,
                    context_authority: None,
                    context_window: None,
                    agent_delegation_routes: Vec::new(),
                    thread_id: thread_outcome.response.thread.id.clone(),
                    turn_id: "turn_000000000000000001".to_owned(),
                    input: vec![UserInput::Text {
                        text: "hello world".to_owned(),
                        text_elements: Vec::new(),
                    }],
                    capabilities: Vec::new(),
                    model: None,
                    model_provider: None,
                    sandbox_policy: None,
                    mode: Some(ThreadMode::Agent),
                    agent_launch: None,
                    reply_to_turn_id: None,
                    mentioned_principal_ids: Vec::new(),
                    execution_backend: None,
                    reasoning: None,
                    permission_profile: None,
                    cli_runtime_options: None,
                },
            )
            .await
            .expect("turn start should succeed");

        assert_eq!(turn_outcome.response.turn.status, TurnStatus::InProgress);
        assert_eq!(
            turn_outcome.started_notification.turn.status,
            TurnStatus::InProgress
        );
        let permission_profile = &turn_outcome.response.turn.permission_profile;
        assert_eq!(permission_profile.mode, TurnPermissionMode::FullAccess);
        assert_eq!(
            permission_profile.source,
            TurnPermissionProfileSource::Defaulted
        );
        assert_eq!(
            permission_profile.effective_policy,
            ToolPermissionPolicySnapshot::all(PermissionBehavior::Allow)
        );
    }

    #[tokio::test]
    async fn turn_start_uses_composer_permission_profile_selection() {
        let manager = ThreadManager::new("o4-mini", "openai");
        let thread_outcome = manager
            .thread_start(
                10,
                "ws_000000000000000001".to_owned(),
                start_params("thr_000000000000000013"),
            )
            .await
            .expect("thread start should succeed");

        let turn_outcome = manager
            .turn_start(
                10,
                TurnStartParams {
                    service_mode: None,
                    context_authority: None,
                    context_window: None,
                    agent_delegation_routes: Vec::new(),
                    thread_id: thread_outcome.response.thread.id.clone(),
                    turn_id: "turn_000000000000000013".to_owned(),
                    input: Vec::new(),
                    capabilities: Vec::new(),
                    model: None,
                    model_provider: None,
                    sandbox_policy: None,
                    mode: Some(ThreadMode::Agent),
                    agent_launch: None,
                    reply_to_turn_id: None,
                    mentioned_principal_ids: Vec::new(),
                    execution_backend: None,
                    reasoning: None,
                    permission_profile: Some(TurnPermissionProfileSelection {
                        mode: TurnPermissionMode::Supervised,
                    }),
                    cli_runtime_options: None,
                },
            )
            .await
            .expect("turn start should succeed");

        let permission_profile = &turn_outcome.response.turn.permission_profile;
        assert_eq!(permission_profile.mode, TurnPermissionMode::Supervised);
        assert_eq!(
            permission_profile.source,
            TurnPermissionProfileSource::Composer
        );
        assert_eq!(
            permission_profile.effective_policy.default_behavior,
            PermissionBehavior::Ask
        );
        assert_eq!(
            permission_profile.effective_policy.file_read,
            PermissionBehavior::Allow
        );
        assert_eq!(
            turn_outcome.materialization.turn.permission_profile.mode,
            TurnPermissionMode::Supervised
        );
    }

    #[tokio::test]
    async fn turn_start_rejects_when_thread_missing() {
        let manager = ThreadManager::new("o4-mini", "openai");

        let error = manager
            .turn_start(
                10,
                TurnStartParams {
                    service_mode: None,
                    context_authority: None,
                    context_window: None,
                    agent_delegation_routes: Vec::new(),
                    thread_id: "thr_missing".to_owned(),
                    turn_id: "turn_000000000000000002".to_owned(),
                    input: Vec::new(),
                    capabilities: Vec::new(),
                    model: None,
                    model_provider: None,
                    sandbox_policy: None,
                    mode: None,
                    agent_launch: None,
                    reply_to_turn_id: None,
                    mentioned_principal_ids: Vec::new(),
                    execution_backend: None,
                    reasoning: None,
                    permission_profile: None,
                    cli_runtime_options: None,
                },
            )
            .await
            .expect_err("missing thread should fail");

        assert!(
            error.to_string().contains("not loaded"),
            "unexpected error: {error:#}"
        );
    }

    #[tokio::test]
    async fn rollback_turn_start_restores_previous_thread_state() {
        let manager = ThreadManager::new("o4-mini", "openai");
        let thread_outcome = manager
            .thread_start(
                10,
                "ws_000000000000000001".to_owned(),
                start_params("thr_000000000000000011"),
            )
            .await
            .expect("thread start should succeed");

        let turn_outcome = manager
            .turn_start(
                10,
                TurnStartParams {
                    service_mode: None,
                    context_authority: None,
                    context_window: None,
                    agent_delegation_routes: Vec::new(),
                    thread_id: thread_outcome.response.thread.id.clone(),
                    turn_id: "turn_000000000000000099".to_owned(),
                    model: Some("o3".to_owned()),
                    model_provider: Some("custom-provider".to_owned()),
                    input: vec![UserInput::Text {
                        text: "hello world".to_owned(),
                        text_elements: Vec::new(),
                    }],
                    capabilities: Vec::new(),
                    sandbox_policy: None,
                    mode: None,
                    agent_launch: None,
                    reply_to_turn_id: None,
                    mentioned_principal_ids: Vec::new(),
                    execution_backend: None,
                    reasoning: Some(TurnReasoningSelection {
                        effort: "high".to_owned(),
                    }),
                    permission_profile: None,
                    cli_runtime_options: None,
                },
            )
            .await
            .expect("turn start should succeed");

        assert_eq!(turn_outcome.materialization.thread.model, "o3");
        assert_eq!(
            turn_outcome.materialization.thread.model_provider,
            "custom-provider"
        );
        assert_eq!(
            turn_outcome
                .materialization
                .thread
                .reasoning_effort
                .as_deref(),
            Some("high")
        );

        manager
            .rollback_turn_start(turn_outcome.rollback_context.clone())
            .await;

        let second_turn_outcome = manager
            .turn_start(
                10,
                TurnStartParams {
                    service_mode: None,
                    context_authority: None,
                    context_window: None,
                    agent_delegation_routes: Vec::new(),
                    thread_id: thread_outcome.response.thread.id.clone(),
                    turn_id: "turn_000000000000000100".to_owned(),
                    input: vec![UserInput::Text {
                        text: "second".to_owned(),
                        text_elements: Vec::new(),
                    }],
                    capabilities: Vec::new(),
                    model: None,
                    model_provider: None,
                    sandbox_policy: None,
                    mode: None,
                    agent_launch: None,
                    reply_to_turn_id: None,
                    mentioned_principal_ids: Vec::new(),
                    execution_backend: None,
                    reasoning: None,
                    permission_profile: None,
                    cli_runtime_options: None,
                },
            )
            .await
            .expect("second turn start should succeed");
        assert_eq!(second_turn_outcome.materialization.thread.model, "o4-mini");
        assert_eq!(
            second_turn_outcome.materialization.thread.model_provider,
            "openai"
        );
        assert!(
            second_turn_outcome
                .materialization
                .thread
                .reasoning_effort
                .is_none()
        );

        manager
            .rollback_turn_start(second_turn_outcome.rollback_context)
            .await;

        let removed = manager.connection_closed(10).await;
        assert_eq!(removed, vec!["thr_000000000000000011".to_owned()]);
    }
}

/// Private preparation boundary; no RPC can supply the expanded argument.
fn validate_plugin_expansion(
    params: &TurnStartParams,
    capabilities: &[pioneer_protocol::TurnCapability],
) -> Result<()> {
    pioneer_protocol::validate_turn_execution_envelope(params)
        .map_err(|message| anyhow!(message))?;
    if !params.capabilities.iter().any(|c| {
        matches!(
            c.kind,
            pioneer_protocol::TurnCapabilityKind::Plugin { .. }
                | pioneer_protocol::TurnCapabilityKind::App { .. }
        )
    }) || capabilities.len() > 256
        || capabilities.iter().any(|c| {
            !matches!(
                c.kind,
                pioneer_protocol::TurnCapabilityKind::Skill { pack_id: None, .. }
                    | pioneer_protocol::TurnCapabilityKind::McpServer { .. }
                    | pioneer_protocol::TurnCapabilityKind::McpTool { .. }
            )
        })
    {
        bail!("invalid prepared plugin capabilities");
    }
    Ok(())
}

#[cfg(test)]
mod plugin_expansion_tests {
    use super::*;
    // Sources only: NOT_RUN / NOT_COMPILED. Exercises the actual boundary.
    #[test]
    fn public_and_internal_capability_limits_have_separate_trust_boundaries() {
        let plugin_id = "P".repeat(21);
        let parent = pioneer_protocol::TurnCapability {
            id: pioneer_protocol::plugin_capability_key(&plugin_id),
            label: None,
            kind: pioneer_protocol::TurnCapabilityKind::Plugin {
                plugin_id,
                expected_revision: 1,
            },
        };
        let mut params = TurnStartParams {
            context_authority: None,
            context_window: None,
            service_mode: None,
            thread_id: "thread".into(),
            turn_id: "turn".into(),
            input: vec![],
            capabilities: vec![parent.clone()],
            model: None,
            model_provider: None,
            sandbox_policy: None,
            mode: Some(ThreadMode::Agent),
            agent_launch: None,
            reply_to_turn_id: None,
            mentioned_principal_ids: vec![],
            execution_backend: None,
            reasoning: None,
            permission_profile: None,
            cli_runtime_options: None,
            agent_delegation_routes: vec![],
        };
        let leaves: Vec<_> = (0..257)
            .map(|index| {
                let skill_id = pioneer_protocol::SkillId::new(format!("{index:021}")).unwrap();
                pioneer_protocol::TurnCapability {
                    id: pioneer_protocol::skill_capability_key(&skill_id),
                    label: None,
                    kind: pioneer_protocol::TurnCapabilityKind::Skill {
                        skill_id,
                        pack_id: None,
                    },
                }
            })
            .collect();
        assert!(validate_plugin_expansion(&params, &leaves[..256]).is_ok());
        assert!(validate_plugin_expansion(&params, &leaves).is_err());
        params.capabilities = leaves[..65].to_vec();
        assert!(validate_plugin_expansion(&params, &leaves[..256]).is_err());
        params.capabilities = vec![parent.clone()];
        assert!(validate_plugin_expansion(&params, &[parent]).is_err());
    }
}
