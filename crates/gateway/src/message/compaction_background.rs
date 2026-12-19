//! Owned background preparation of active user conversations. Queue rows contain
//! locators/settings only; the existing canonical history remains authoritative.
use super::*;
use crate::compaction::{CompactionClock, SystemCompactionClock};
use pioneer_compaction::{CompactionSettings, ModelSelection, Transport};
use pioneer_crud::compaction::{HistoryCheckDiagnostic, HistoryCheckOutcome};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::atomic::AtomicBool;
use tokio_util::sync::CancellationToken;

#[derive(Serialize, Deserialize)]
struct CapturedCheck {
    current: ModelSelection,
    settings: CompactionSettings,
    cli_override: Option<ModelSelection>,
    deadline_ms: u64,
    #[serde(default)]
    target_output_cap: Option<u32>,
    #[serde(default)]
    fixed_input_tokens: u64,
}
pub(super) struct OwnedHistoryCheck {
    turn: String,
    cancel: CancellationToken,
    suspending: Arc<AtomicBool>,
    completed: Arc<AtomicBool>,
    pub(super) handle: Option<JoinHandle<anyhow::Result<()>>>,
}

#[cfg(test)]
#[derive(Default)]
pub(crate) struct CompletedHistoryPreparationBarrier {
    turn: std::sync::Mutex<Option<String>>,
    reached: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[cfg(test)]
impl CompletedHistoryPreparationBarrier {
    pub(super) fn arm(&self, turn: &str) {
        *self.turn.lock().expect("preparation barrier lock") = Some(turn.to_owned());
    }

    pub(super) async fn wait_if_armed(&self, turn: &str, cancel: &CancellationToken) {
        self.wait_at_cut(turn, cancel).await;
    }

    pub(super) async fn cut_if_armed(&self, phase: &str) -> bool {
        self.wait_at_cut(phase, &CancellationToken::new()).await
    }

    async fn wait_at_cut(&self, turn: &str, cancel: &CancellationToken) -> bool {
        let armed = {
            let mut target = self.turn.lock().expect("preparation barrier lock");
            if target.as_deref() == Some(turn) {
                target.take();
                true
            } else {
                false
            }
        };
        if armed {
            self.reached.notify_one();
            tokio::select! {
                _ = self.release.notified() => {}
                _ = cancel.cancelled() => {}
            }
        }
        armed
    }

    pub(super) async fn wait_until_reached(&self) {
        self.reached.notified().await;
    }

    pub(super) fn release(&self) {
        self.release.notify_one();
    }
}

impl Drop for OwnedHistoryCheck {
    fn drop(&mut self) {
        self.cancel.cancel();
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}
impl MessageProcessor {
    #[cfg(test)]
    pub(crate) fn arm_completed_history_preparation_barrier(&self, turn: &str) {
        self.completed_history_preparation_barrier.arm(turn);
    }

    #[cfg(test)]
    pub(crate) async fn wait_for_completed_history_preparation_barrier(&self) {
        self.completed_history_preparation_barrier
            .wait_until_reached()
            .await;
    }

    #[cfg(test)]
    pub(crate) async fn wait_at_completed_history_preparation_barrier(&self, phase: &str) {
        self.completed_history_preparation_barrier
            .wait_if_armed(phase, &CancellationToken::new())
            .await;
    }

    #[cfg(test)]
    pub(crate) fn release_completed_history_preparation_barrier(&self) {
        self.completed_history_preparation_barrier.release();
    }

    pub(crate) async fn enqueue_native_history_check(
        &self,
        context: &pioneer_agent::compaction::controller::NativeContext,
        prepared: &pioneer_agent::compaction::controller::NativePreparedRequest,
        settings: CompactionSettings,
        deadline: u64,
    ) -> anyhow::Result<()> {
        let clock = SystemCompactionClock::default();
        let current = ModelSelection {
            service_mode: context
                .context_budget
                .as_ref()
                .and_then(|saved| saved.service_choice()),
            context_authority: context.context_budget.as_ref().and_then(|saved| {
                saved.authority.as_deref().map(|authority| {
                    pioneer_provider::catalog::context_choice_authority(authority, &saved.model)
                })
            }),
            context_window: context
                .context_budget
                .as_ref()
                .map(|saved| saved.context_window),
            transport: Transport::Api,
            instance: context.provider_instance.clone(),
            model: prepared.request.model.clone(),
            effort: match prepared.request.reasoning {
                Some(pioneer_provider::ReasoningConfig::Effort(effort)) => {
                    Some(effort.as_str().to_owned())
                }
                Some(pioneer_provider::ReasoningConfig::Disabled) => Some("none".to_owned()),
                None => None,
            },
        };
        let captured = CapturedCheck {
            current,
            settings,
            cli_override: None,
            target_output_cap: Some(prepared.history_check.target_output_cap),
            fixed_input_tokens: prepared.history_check.fixed_input_tokens,
            deadline_ms: deadline,
        };
        let descriptor = serde_json::to_string(&captured)?;
        let enqueue = async {
            self.crud_store
                .compaction_enqueue_native_history_check(
                    &context.workspace_id,
                    &context.thread_id,
                    &context.turn_id,
                    &descriptor,
                )
                .await
        };
        tokio::select! { biased;
            _=context.cancellation.cancelled()=>anyhow::bail!("background history registration cancelled"),
            _=clock.sleep_until(deadline)=>anyhow::bail!("background history registration deadline exceeded"),
            result=enqueue=>result,
        }
    }
    /// Root activity limits optional work only. Mandatory request preparation
    /// never consults this policy. Strict subtraction avoids deadline overflow.
    pub(crate) async fn root_history_check_admission(
        &self,
        workspace: &str,
        thread: &str,
        turn: &str,
        now_ms: u64,
    ) -> anyhow::Result<Option<HistoryCheckOutcome>> {
        let activity = self
            .crud_store
            .compaction_root_history_activity(workspace, thread, turn)
            .await?;
        let Some(activity) = activity.and_then(|value| u64::try_from(value).ok()) else {
            return Ok(Some(HistoryCheckOutcome::Cancelled));
        };
        let window = self
            .context_compaction_config
            .hot_conversation_window_secs
            .checked_mul(1000)
            .filter(|value| *value > 0)
            .ok_or_else(|| anyhow::anyhow!("invalid hot conversation window"))?;
        if now_ms.saturating_sub(activity) >= window {
            return Ok(Some(HistoryCheckOutcome::Cancelled));
        }
        if self
            .crud_store
            .compaction_root_history_busy(workspace, thread)
            .await?
        {
            return Ok(Some(HistoryCheckOutcome::WaitingExecutor));
        }
        Ok(None)
    }

    pub(crate) async fn acquire_composer_history_priority(
        &self,
        store: &pioneer_crud::CrudStore,
        workspace: &str,
        thread: &str,
        turn: &str,
        cancellation: &CancellationToken,
    ) -> anyhow::Result<Option<crate::compaction::ContextCompactionLease>> {
        let Some(root) = store
            .compaction_root_for_execution(workspace, thread, turn)
            .await?
        else {
            return Ok(None);
        };
        self.compaction_coordinator
            .acquire(
                workspace,
                &root,
                crate::compaction::ContextWorkPriority::Reader,
                cancellation,
            )
            .await
    }

    /// Separate owner: caller installs this in the resilience worker guard and
    /// removes the general-control poll at the same time.
    pub(super) async fn run_compaction_background_worker(processor: Weak<Self>) {
        let Some(owner) = processor.upgrade() else {
            return;
        };
        let database = owner.crud_store.database_connection().maintenance();
        let shutdown = owner.cli_history_shutdown.clone();
        let mut changes = database.work_signal("compaction").subscribe();
        let mut releases = owner.compaction_coordinator.release_subscription();
        drop(owner);
        loop {
            if shutdown.is_cancelled() {
                return;
            }
            let Some(owner) = processor.upgrade() else {
                return;
            };
            let owner = owner.for_background_reconciliation();
            let result = AssertUnwindSafe(async {
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => anyhow::bail!("compaction owner stopping"),
                    result = changes.begin_pass(&database) => result?,
                }
                releases.begin_pass(&database).await?;
                if !owner.agent_manager.has_context_controller().await {
                    return Ok(None);
                }
                if owner
                    .compaction_lifecycle_not_before
                    .read()
                    .expect("lifecycle schedule lock")
                    .is_some_and(|due| tokio::time::Instant::now() < due)
                {
                    anyhow::bail!("compaction lifecycle retry is deferred");
                }
                #[cfg(test)]
                owner
                    .completed_history_preparation_barrier
                    .wait_if_armed("__resilience_before_history_poll__", &shutdown)
                    .await;
                owner.poll_completed_history_checks().await?;
                let owned = {
                    let jobs = owner.completed_history_checks.lock().await;
                    jobs.keys().cloned().collect::<Vec<_>>()
                };
                owner
                    .crud_store
                    .next_compaction_background_deadline(&owned)
                    .await
            })
            .catch_unwind()
            .await;
            drop(owner);
            match result {
                Ok(Ok(deadline)) => tokio::select! {
                    _ = shutdown.cancelled() => return,
                    _ = changes.wait(deadline) => {},
                    _ = releases.changed() => {}
                },
                _ => {
                    warn!("compaction background pass failed");
                    tokio::select! {
                        _ = shutdown.cancelled() => return,
                        _ = sleep(Duration::from_secs(5)) => {}
                    }
                }
            }
            tokio::task::yield_now().await;
        }
    }

    /// Existing resilience owner polls only durable completion intents, not all
    /// histories. Service work runs separately and never stalls its poll loop.
    pub(crate) async fn poll_completed_history_checks(&self) -> anyhow::Result<()> {
        if !self.agent_manager.has_context_controller().await {
            return Ok(());
        }
        let lifecycle_result = self.reconcile_compaction_lifecycle().await;
        if lifecycle_result.is_err() {
            warn!("compaction lifecycle maintenance deferred after storage failure");
        }
        let store = self.crud_store.with_maintenance_access();
        let finished = {
            let mut jobs = self.completed_history_checks.lock().await;
            let keys: Vec<_> = jobs
                .iter()
                .filter(|(_, job)| {
                    job.completed.load(Ordering::Acquire)
                        || job.handle.as_ref().is_none_or(JoinHandle::is_finished)
                })
                .map(|(key, _)| key.clone())
                .collect();
            keys.into_iter()
                .filter_map(|key| jobs.remove(&key))
                .collect::<Vec<_>>()
        };
        let mut service_failed = false;
        for mut job in finished {
            if let Some(handle) = job.handle.take() {
                service_failed |= !matches!(handle.await, Ok(Ok(())));
            }
        }
        if service_failed {
            // A panic/failed claim or unconfirmed result write is not EOF.
            // Let the owner back off before this same due row is rediscovered.
            anyhow::bail!("completed history service failed before durable settlement");
        }
        let owned = {
            let jobs = self.completed_history_checks.lock().await;
            jobs.keys().cloned().collect::<Vec<_>>()
        };
        for mut row in store
            .compaction_due_history_checks_excluding(
                self.compaction_clock.now_ms().min(i64::MAX as u64) as i64,
                &owned,
            )
            .await?
        {
            let key = (row.workspace_id.clone(), row.thread_id.clone());
            let mut jobs = self.completed_history_checks.lock().await;
            if self.cli_history_shutdown.is_cancelled() {
                break;
            }
            if jobs.contains_key(&key) {
                continue;
            }
            // Bounded service ownership. Unclaimed durable rows remain pending.
            if jobs.len() >= 16 {
                break;
            }
            let processor =
                Arc::new(self.scoped_with_database_class(PostgresWriteClass::Maintenance));
            let cancel = CancellationToken::new();
            let suspending = Arc::new(AtomicBool::new(false));
            let task_cancel = cancel.clone();
            let task_suspending = suspending.clone();
            let turn = row.turn_id.clone();
            // Construct before spawn so cancellation of an unpolled future also
            // releases the 16-job capacity and wakes its discovery owner.
            struct CompletionWake(pioneer_postgres_pools::WorkSignal, Arc<AtomicBool>);
            impl Drop for CompletionWake {
                fn drop(&mut self) {
                    self.1.store(true, Ordering::Release);
                    self.0.notify();
                }
            }
            let completed = Arc::new(AtomicBool::new(false));
            let completion = CompletionWake(
                self.crud_store
                    .database_connection()
                    .work_signal("compaction"),
                completed.clone(),
            );
            let handle = tokio::spawn(async move {
                let _completion = completion;
                if task_cancel.is_cancelled() {
                    return Ok(());
                }
                let change = processor
                    .crud_store
                    .database_connection()
                    .work_signal("compaction")
                    .changing();
                let now = processor.compaction_clock.now_ms();
                let claimed = tokio::select! { biased;
                    _ = task_cancel.cancelled() => return Ok(()),
                    result = processor.crud_store.compaction_claim_history_check(&row.turn_id, row.revision, now.min(i64::MAX as u64) as i64) => result,
                };
                let claimed = match claimed {
                    Ok(Some(value)) => value,
                    Ok(None) => {
                        change.completed(false);
                        return Ok(());
                    }
                    Err(error) => {
                        warn!("failed to claim history check");
                        return Err(error);
                    }
                };
                let mut diagnostic = claimed
                    .diagnostic
                    .and_then(|value| serde_json::from_value::<HistoryCheckDiagnostic>(value).ok())
                    .unwrap_or_default();
                diagnostic.legacy_reason_unknown |=
                    row.managed == 0 && row.outcome.as_deref() == Some("failed");
                row.revision = claimed.revision;
                row.attempt_deadline_ms = claimed.attempt_deadline_ms;
                row.descriptor = claimed.descriptor;
                row.config_hash = claimed.config_hash;
                row.failures = claimed.failures;
                row.outcome = claimed.outcome;
                let mut result = processor
                    .run_completed_history_check(
                        &row,
                        task_cancel.clone(),
                        task_suspending.clone(),
                        &mut diagnostic,
                    )
                    .await;
                if !task_suspending.load(Ordering::Acquire) {
                    // Technical foreground work can preempt the same user
                    // conversation without replacing its publication request.
                    let mut deferred = false;
                    let mut cancellation_observed = task_cancel.is_cancelled();
                    if matches!(&result, Ok(HistoryCheckOutcome::Cancelled)) {
                        let readiness = async {
                            Ok::<_, anyhow::Error>(
                                processor
                                    .crud_store
                                    .compaction_history_check_is_current(&row.turn_id)
                                    .await?
                                    && matches!(
                                        processor
                                            .root_history_check_admission(
                                                &row.workspace_id,
                                                &row.thread_id,
                                                &row.turn_id,
                                                processor.compaction_clock.now_ms(),
                                            )
                                            .await?,
                                        Some(HistoryCheckOutcome::WaitingExecutor)
                                    ),
                            )
                        }
                        .await;
                        match readiness {
                            Ok(true) => {
                                deferred = true;
                                result = Ok(HistoryCheckOutcome::WaitingExecutor);
                            }
                            Ok(false) => {}
                            Err(error) => {
                                cancellation_observed = false;
                                result = Err(error);
                            }
                        }
                    }
                    let outcome = classify_check_result(
                        result,
                        &mut diagnostic,
                        cancellation_observed && !deferred,
                    );
                    let failures = if diagnostic.checkpoint.is_some()
                        && matches!(
                            outcome,
                            HistoryCheckOutcome::WaitingExecutor
                                | HistoryCheckOutcome::RunnerBackoff(_)
                        ) {
                        0
                    } else {
                        row.failures
                    };
                    let exhausted = outcome == HistoryCheckOutcome::Retryable
                        && outcome.schedule(failures, 0).0 == "finished";
                    if exhausted {
                        diagnostic
                            .explanation
                            .push_str(". Automatic retry limit reached");
                    }
                    diagnostic.observed_ms = processor.compaction_clock.now_ms();
                    match processor
                        .crud_store
                        .compaction_record_history_result(
                            &row.turn_id,
                            row.revision,
                            failures,
                            outcome,
                            &diagnostic,
                            diagnostic.observed_ms.min(i64::MAX as u64) as i64,
                        )
                        .await
                    {
                        Ok(true) if exhausted || outcome == HistoryCheckOutcome::Failed => {
                            warn!(
                                stage = %diagnostic.stage,
                                code = %diagnostic.code,
                                "background history check stopped"
                            );
                        }
                        Ok(_) => {}
                        Err(error) => {
                            warn!("failed to persist history check result");
                            return Err(error);
                        }
                    }
                }
                change.completed(false);
                Ok(())
            });
            jobs.insert(
                key,
                OwnedHistoryCheck {
                    turn,
                    cancel,
                    suspending,
                    completed,
                    handle: Some(handle),
                },
            );
        }
        lifecycle_result
    }
    fn defer_compaction_lifecycle(&self) {
        // Local scheduling only: when storage cannot persist a deferral, durable
        // backoff is unproven. Preserve the debt and let the common poll proceed.
        *self
            .compaction_lifecycle_not_before
            .write()
            .expect("lifecycle schedule lock") =
            Some(tokio::time::Instant::now() + std::time::Duration::from_secs(5));
    }
    async fn reconcile_compaction_lifecycle(&self) -> anyhow::Result<()> {
        use futures_util::FutureExt;
        use pioneer_crud::compaction::CompactionLifecycleStorageError;
        if self
            .compaction_lifecycle_not_before
            .read()
            .expect("lifecycle schedule lock")
            .is_some_and(|due| tokio::time::Instant::now() < due)
        {
            return Ok(());
        }
        let mut storage_error = None;
        let processor = Arc::new(self.scoped_with_database_class(PostgresWriteClass::Maintenance));
        let store = &processor.crud_store;
        let clock = || i64::try_from(self.compaction_clock.now_ms()).unwrap_or(i64::MAX);
        // One shared input budget: 4 seed + 4 scope + 8 pending. Neither an
        // outer lock-race retry nor per-row repair can rediscover this batch.
        for seed in [true, false] {
            let result =
                std::panic::AssertUnwindSafe(store.compaction_expand_lifecycle_scope(seed, &clock))
                    .catch_unwind()
                    .await;
            match result {
                Ok(Ok(_)) => {}
                Ok(Err(error))
                    if error
                        .downcast_ref::<CompactionLifecycleStorageError>()
                        .is_some() =>
                {
                    warn!("compaction lifecycle scope bookkeeping unavailable");
                    self.defer_compaction_lifecycle();
                    storage_error.get_or_insert(error);
                }
                _ => warn!("failed to expand compaction lifecycle scope"),
            }
        }
        let rows = match store.compaction_due_lifecycle(clock()).await {
            Ok(rows) => rows,
            Err(error) => {
                warn!("compaction lifecycle discovery unavailable");
                self.defer_compaction_lifecycle();
                storage_error.get_or_insert(error);
                Vec::new()
            }
        };
        for row in rows {
            let result = std::panic::AssertUnwindSafe(async {
                let Some(claim) = store.compaction_claim_lifecycle(&row, &clock).await? else {
                    return Ok(());
                };
                let Some(prepared) = store.compaction_prepare_lifecycle(&claim, clock()).await?
                else {
                    return Ok(());
                };
                let token = CancellationToken::new();
                let scope = prepared
                    .scope()
                    .map(|(w, t, u)| (w.to_owned(), t.to_owned(), u.to_owned()));
                let _lease = if let Some((workspace, thread, _)) = &scope {
                    let Some(lease) = processor
                        .compaction_coordinator
                        .acquire(
                            workspace,
                            thread,
                            crate::compaction::ContextWorkPriority::Background,
                            &token,
                        )
                        .await?
                    else {
                        return Ok(());
                    };
                    Some(lease)
                } else {
                    None
                };
                let event = if prepared.needs_publication() {
                    let (workspace, thread, turn) = scope
                        .ok_or_else(|| anyhow::anyhow!("compaction lifecycle scope missing"))?;
                    let item = crate::compaction::HubCompactionObserver::item(
                        prepared.operation_id(),
                        prepared
                            .state()
                            .ok_or_else(|| anyhow::anyhow!("compaction runner missing"))?,
                        true,
                    );
                    Some(AgentDurableEvent::ItemCompleted {
                        notification: pioneer_protocol::ItemCompletedNotification {
                            workspace_id: workspace,
                            thread_id: thread,
                            turn_id: turn,
                            item,
                        },
                    })
                } else {
                    None
                };
                let canonical = event.as_ref().map(|event| match event {
                    AgentDurableEvent::ItemCompleted { notification } => {
                        pioneer_crud::CanonicalTurnEventPayload::ItemCompleted(notification.clone())
                    }
                    _ => unreachable!(),
                });
                if store
                    .compaction_repair_lifecycle(
                        prepared,
                        canonical,
                        chrono::Utc::now().timestamp(),
                    )
                    .await?
                {
                    if let Some(event) = event {
                        let thread = match &event {
                            AgentDurableEvent::ItemCompleted { notification } => {
                                notification.thread_id.clone()
                            }
                            _ => unreachable!(),
                        };
                        processor.kick_native_turn_event_deliveries();
                        processor
                            .agent_manager
                            .publish_committed(&thread, event)
                            .await;
                    }
                }
                Ok::<_, anyhow::Error>(())
            })
            .catch_unwind()
            .await;
            match result {
                Ok(Ok(())) => {}
                Ok(Err(error))
                    if error
                        .downcast_ref::<CompactionLifecycleStorageError>()
                        .is_some() =>
                {
                    warn!("compaction lifecycle candidate bookkeeping unavailable");
                    self.defer_compaction_lifecycle();
                    storage_error.get_or_insert(error);
                }
                _ => warn!("failed to reconcile compaction lifecycle record"),
            }
        }
        storage_error.map_or(Ok(()), Err)
    }
    async fn run_completed_history_check(
        self: &Arc<Self>,
        row: &pioneer_crud::compaction::CompletedHistoryCheck,
        cancel: CancellationToken,
        suspending: Arc<AtomicBool>,
        diagnostic: &mut HistoryCheckDiagnostic,
    ) -> anyhow::Result<HistoryCheckOutcome> {
        // Only waiting_settings needs the last diagnostic. A stale operation
        // or checkpoint must not classify a later preparation failure as a
        // provider failure or count as progress in the new quantum.
        let previous_diagnostic = std::mem::take(diagnostic);
        diagnostic.legacy_reason_unknown = previous_diagnostic.legacy_reason_unknown;
        diagnostic.attempt = row.failures.saturating_add(1).max(1) as u64;
        diagnostic.stage = "currency".into();
        let current = tokio::select! { biased;
            _ = cancel.cancelled() => return Ok(HistoryCheckOutcome::Cancelled),
            result = self.crud_store.compaction_history_check_is_current(&row.turn_id) => result?,
        };
        if !current {
            return Ok(HistoryCheckOutcome::Cancelled);
        }
        let admission = tokio::select! { biased;
            _ = cancel.cancelled() => return Ok(HistoryCheckOutcome::Cancelled),
            result = self.root_history_check_admission(&row.workspace_id, &row.thread_id, &row.turn_id, self.compaction_clock.now_ms()) => result?,
        };
        if let Some(outcome) = admission {
            return Ok(outcome);
        }
        diagnostic.stage = "configuration".into();
        let legacy = self.compaction_settings()?;
        let (mut settings, mut cli_override) = {
            let workspace = self
                .workspace_compaction_settings
                .read()
                .map_err(|_| anyhow::anyhow!("workspace settings unavailable"))?;
            match workspace.get(&row.workspace_id) {
                Some(value) => (
                    value.compaction(&legacy),
                    value
                        .cli_overrides
                        .get(
                            row.runtime_id
                                .strip_prefix("cli_runtime:")
                                .unwrap_or(&row.runtime_id),
                        )
                        .cloned(),
                ),
                None => (legacy, None),
            }
        };
        diagnostic.stage = "descriptor".into();
        let mut captured: CapturedCheck = if let Some(descriptor) = &row.descriptor {
            serde_json::from_str(descriptor)?
        } else {
            let transport = match row.runtime_kind.as_str() {
                "codex" => Transport::Codex,
                "claude" => Transport::Claude,
                "opencode" => Transport::OpenCode,
                "acp" => Transport::Acp,
                _ => {
                    let runtime_id = row.runtime_id.strip_prefix("cli_runtime:");
                    if let Some(runtime_id) = runtime_id {
                        match self
                            .load_cli_runtime_instances()?
                            .into_iter()
                            .find(|value| value.id == runtime_id)
                            .map(|value| value.kind)
                        {
                            Some(pioneer_config::GatewayCliAgentRuntimeKindConfig::Codex) => {
                                Transport::Codex
                            }
                            Some(pioneer_config::GatewayCliAgentRuntimeKindConfig::Claude) => {
                                Transport::Claude
                            }
                            Some(pioneer_config::GatewayCliAgentRuntimeKindConfig::OpenCode) => {
                                Transport::OpenCode
                            }
                            Some(pioneer_config::GatewayCliAgentRuntimeKindConfig::Acp) => {
                                Transport::Acp
                            }
                            None => {
                                diagnostic.code = "unknown_transport".into();
                                return Ok(HistoryCheckOutcome::WaitingSettings);
                            }
                        }
                    } else {
                        Transport::Api
                    }
                }
            };
            let Some(model) = row.model.clone().filter(|model| !model.trim().is_empty()) else {
                diagnostic.code = "missing_turn_model".into();
                return Ok(HistoryCheckOutcome::Failed);
            };
            CapturedCheck {
                current: ModelSelection {
                    service_mode: None,
                    context_authority: None,
                    context_window: None,
                    transport,
                    instance: row
                        .runtime_id
                        .strip_prefix("cli_runtime:")
                        .unwrap_or(&row.runtime_id)
                        .to_owned(),
                    model,
                    effort: row.reasoning_effort.clone(),
                },
                settings: settings.clone(),
                cli_override: cli_override.clone(),
                deadline_ms: 0,
                target_output_cap: None,
                fixed_input_tokens: 0,
            }
        };
        diagnostic.stage = "configuration".into();
        crate::compaction::isolate_cli_summary_service_modes(
            &mut captured.current,
            &mut captured.settings,
            &mut captured.cli_override,
        );
        crate::compaction::isolate_cli_summary_service_modes(
            &mut captured.current,
            &mut settings,
            &mut cli_override,
        );
        // Compare only relevant settings/authorities. No secrets or paths are
        // persisted; the fingerprint is a one-way digest. Waiting never calls a model.
        let waiting_settings = row.outcome.as_deref() == Some("waiting_settings");
        let (hash_settings, hash_override) = if waiting_settings {
            (&settings, &cli_override)
        } else {
            (&captured.settings, &captured.cli_override)
        };
        let candidate = pioneer_compaction::effective_selection(
            &captured.current,
            hash_settings.selection.as_ref(),
            hash_override.as_ref(),
        );
        let registry = self.provider_registry();
        let authority = |selection: &ModelSelection| -> anyhow::Result<String> {
            Ok(match selection.transport {
                Transport::Api => registry
                    .authority_fingerprint_for_workspace(&row.workspace_id, &selection.instance)
                    .map(|v| v.as_str().to_owned())
                    .unwrap_or_else(|_| "unavailable".into()),
                _ => serde_json::to_string(
                    &self
                        .load_cli_runtime_instances()?
                        .into_iter()
                        .find(|instance| instance.id == selection.instance),
                )?,
            })
        };
        let hash = hex::encode(Sha256::digest(serde_json::to_vec(&(
            candidate,
            &captured.current,
            authority(candidate)?,
            authority(&captured.current)?,
        ))?));
        if row.outcome.as_deref() == Some("waiting_settings") {
            if row.config_hash.as_deref() == Some(&hash) {
                *diagnostic = previous_diagnostic;
                return Ok(HistoryCheckOutcome::WaitingSettings);
            }
            captured.settings = settings;
            captured.cli_override = cli_override;
        }
        // Restart never extends a live attempt. Settle an expired one before
        // loading history. Lifecycle reconciliation fences any orphaned runner.
        // The next claim will revalidate the root and read its published head.
        let now = self.compaction_clock.now_ms();
        if row
            .attempt_deadline_ms
            .is_some_and(|due| due <= now.min(i64::MAX as u64) as i64)
        {
            diagnostic.stage = "recovery".into();
            diagnostic.code = "expired_history_attempt".into();
            diagnostic.explanation =
                "Saved background attempt expired while the worker was away".into();
            return Ok(HistoryCheckOutcome::Retryable);
        }
        let descriptor = serde_json::to_string(&captured)?;
        let deadline = tokio::select! { biased;
            _ = cancel.cancelled() => return Ok(HistoryCheckOutcome::Cancelled),
            result = self.crud_store.compaction_begin_history_attempt(&row.turn_id, row.revision, &descriptor, &hash, now.min(i64::MAX as u64) as i64) => result?,
        };
        let Some(deadline) = deadline else {
            return Ok(HistoryCheckOutcome::Cancelled);
        };
        captured.deadline_ms = deadline as u64;
        let hub = Arc::new(pioneer_runtime_events::ExecutionEventHub::new());
        let mut progress = hub.subscribe_live();
        let observer = Arc::new(crate::compaction::HubCompactionObserver {
            hub: hub.clone(),
            processor: Arc::downgrade(self),
            lifecycle_store: self.crud_store.as_ref().clone(),
            workspace: row.workspace_id.clone(),
            thread: row.thread_id.clone(),
            turn: row.turn_id.clone(),
        });
        let result = {
            #[cfg(test)]
            self.completed_history_preparation_barrier
                .wait_if_armed(&row.turn_id, &cancel)
                .await;
            let work = crate::compaction::prepare_completed_history_owned(
                self,
                self.crud_store.as_ref(),
                &row.workspace_id,
                &row.thread_id,
                &row.turn_id,
                &captured.current,
                &captured.settings,
                captured.cli_override.as_ref(),
                observer,
                cancel.clone(),
                crate::compaction::ContextWorkPriority::Background,
                Some(captured.deadline_ms),
                captured.target_output_cap,
                captured.fixed_input_tokens,
                None,
                suspending,
                None,
                None,
                Some(row.revision),
                diagnostic,
            );
            tokio::pin!(work);
            'work: loop {
                tokio::select! { biased;
                    result = &mut work => break 'work result,
                    event = progress.recv() => if let Ok(event) = event {
                        // The progress handler may need the same DB contour as
                        // the runner. Keep polling the runner while its
                        // heartbeat is being committed, so neither can hold
                        // the other behind a pending query.
                        let update = self.handle_progress_agent_event(event);
                        tokio::pin!(update);
                        loop {
                            tokio::select! { biased;
                                result = &mut work => break 'work result,
                                _ = &mut update => break,
                            }
                        }
                    },
                }
            }
        };
        hub.shutdown_progress().await;
        result
    }
    pub(crate) async fn stop_completed_history_check(
        &self,
        workspace: &str,
        thread: &str,
        turn: &str,
    ) {
        let job = {
            let mut jobs = self.completed_history_checks.lock().await;
            let key = (workspace.to_owned(), thread.to_owned());
            if jobs.get(&key).is_some_and(|job| job.turn == turn) {
                jobs.remove(&key)
            } else {
                None
            }
        };
        if let Some(mut job) = job {
            job.cancel.cancel();
            if let Some(handle) = job.handle.take() {
                let _ = handle.await;
            }
        }
    }
    pub(crate) async fn suspend_completed_history_checks(&self) {
        let jobs = std::mem::take(&mut *self.completed_history_checks.lock().await);
        for job in jobs.values() {
            job.suspending.store(true, Ordering::Release);
            job.cancel.cancel();
        }
        for (_, mut job) in jobs {
            if let Some(handle) = job.handle.take() {
                let _ = handle.await;
            }
        }
    }
}

/// Never persist arbitrary provider/SQL errors: fixed codes and explanations
/// identify the failing boundary without retaining payloads or credentials.
fn classify_check_result(
    result: anyhow::Result<HistoryCheckOutcome>,
    diagnostic: &mut HistoryCheckDiagnostic,
    cancelled: bool,
) -> HistoryCheckOutcome {
    if cancelled && !matches!(&result, Ok(HistoryCheckOutcome::Compacted)) {
        diagnostic.code = "cancelled".into();
        diagnostic.explanation = "Check cancelled by Stop, newer input or foreground work".into();
        return HistoryCheckOutcome::Cancelled;
    }
    match result {
        Ok(outcome) => {
            if diagnostic.code.is_empty() {
                diagnostic.code = outcome.as_str().into();
            }
            if diagnostic.explanation.is_empty() {
                diagnostic.explanation = match outcome {
                HistoryCheckOutcome::Fits => "Complete retained history fits the measured budget; no summary generated",
                HistoryCheckOutcome::Compacted => "Summary applied to the context head",
                HistoryCheckOutcome::Preparing => "History registration is incomplete. The saved cursor will resume",
                HistoryCheckOutcome::Advanced => "Background compaction will continue from saved progress",
                HistoryCheckOutcome::RunnerBackoff(_) => "Waiting for the next admitted service attempt",
                HistoryCheckOutcome::WaitingCatalog => "Model catalog has not loaded",
                HistoryCheckOutcome::WaitingExecutor => "Context executor is occupied",
                HistoryCheckOutcome::WaitingSettings => "Waiting for a relevant model or provider configuration change",
                HistoryCheckOutcome::Failed => "Compaction operation finished unsuccessfully; its retry budget is not reset",
                HistoryCheckOutcome::Cancelled => "Check is no longer current",
                HistoryCheckOutcome::Retryable => "Background check stopped before making progress",
            }.into();
            }
            outcome
        }
        Err(error) => {
            // A database error is typed; payload text is deliberately discarded.
            let database = error.downcast_ref::<sea_orm::DbErr>().is_some();
            if error
                .downcast_ref::<crate::compaction::HistoryCheckDeadline>()
                .is_some()
            {
                if diagnostic.checkpoint.is_some() {
                    diagnostic.code = "history_prefix_applied".into();
                    return HistoryCheckOutcome::Advanced;
                }
                if matches!(
                    diagnostic.stage.as_str(),
                    "history_capture" | "history_preparation"
                ) {
                    diagnostic.code = "history_preparation_incomplete".into();
                    diagnostic.explanation =
                        "Preparation time quantum ended. No incomplete history was budgeted".into();
                    return HistoryCheckOutcome::Preparing;
                }
                diagnostic.code = "history_check_deadline".into();
                diagnostic.explanation = "Background preparation reached its deadline".into();
                return HistoryCheckOutcome::Retryable;
            }
            let outcome = if diagnostic.operation.is_some()
                || matches!(diagnostic.stage.as_str(), "admission" | "summarization")
            {
                HistoryCheckOutcome::Failed
            } else if database {
                HistoryCheckOutcome::Retryable
            } else {
                match diagnostic.stage.as_str() {
                    "target_configuration" | "summary_configuration" => {
                        HistoryCheckOutcome::WaitingSettings
                    }
                    "descriptor" | "planning" | "budget" => HistoryCheckOutcome::Failed,
                    _ => HistoryCheckOutcome::Retryable,
                }
            };
            diagnostic.code = if database {
                "database_error"
            } else {
                match diagnostic.stage.as_str() {
                    "descriptor" => "invalid_descriptor",
                    "planning" => "no_fitting_plan",
                    "budget" => "invalid_budget",
                    "target_configuration" | "summary_configuration" => "model_configuration_error",
                    "history_capture" => "history_capture_error",
                    "history_preparation" => "history_preparation_error",
                    "admission" => "operation_admission_error",
                    "summarization" => "operation_execution_error",
                    _ => "check_preparation_error",
                }
            }
            .into();
            diagnostic.explanation = format!(
                "Check stopped during {}. Raw error payload omitted",
                diagnostic.stage
            );
            // Recognized validation errors have fixed public explanations. Only
            // exact known strings are accepted; arbitrary text is never copied.
            for cause in error.chain().take(8) {
                let known = match cause.to_string().as_str() {
                    "compaction source revisions or accepted imports do not match the admitted manifest" => {
                        Some((
                            "invalid_source_manifest",
                            "Source revisions or accepted import evidence do not match the selected history; no provider call was made",
                        ))
                    }
                    "compaction resume plan changed" => Some((
                        "compaction_resume_plan_changed",
                        "Saved compaction progress belongs to a different plan; restart from zero was refused",
                    )),
                    "compaction resume sources changed" => Some((
                        "compaction_resume_sources_changed",
                        "Saved compaction sources no longer match the admitted manifest",
                    )),
                    "compaction resume snapshot is unavailable" => Some((
                        "compaction_resume_snapshot_unavailable",
                        "Saved compaction input snapshot is unavailable or expired",
                    )),
                    "compaction resume checkpoint is unavailable" => Some((
                        "compaction_resume_checkpoint_unavailable",
                        "Saved compaction checkpoint is missing or belongs to another operation",
                    )),
                    "compaction resume phase is unsafe" => Some((
                        "compaction_resume_unsafe_phase",
                        "Saved compaction state cannot safely restore the attempt purpose",
                    )),
                    "compaction resume plan is unavailable" => Some((
                        "compaction_resume_plan_unavailable",
                        "Saved compaction plan is missing or incomplete",
                    )),
                    "compaction resume requires a new user execution" => Some((
                        "compaction_resume_new_execution_required",
                        "Compaction progress may resume only on a new user execution",
                    )),
                    "compaction resume state or execution fence changed" => Some((
                        "compaction_resume_fence_changed",
                        "Compaction state, head, checkpoint or execution no longer admits resume",
                    )),
                    "compaction resume request deadline expired" => Some((
                        "compaction_resume_request_deadline",
                        "The new request deadline expired before compaction resume",
                    )),
                    "selected CLI service instance is unavailable" => Some((
                        "summary_instance_missing",
                        "Selected CLI summary instance is not configured",
                    )),
                    "selected CLI service instance is disabled" => Some((
                        "summary_instance_disabled",
                        "Selected CLI summary instance is disabled",
                    )),
                    "selected CLI service instance changed kind" => Some((
                        "summary_transport_changed",
                        "Configured CLI kind does not match the selected transport",
                    )),
                    "explicit output limit is not supported by the selected model" => Some((
                        "output_limit_unsupported",
                        "Requested output limit exceeds model capabilities",
                    )),
                    "selected history source disappeared" => Some((
                        "history_source_missing",
                        "A referenced canonical history source is missing",
                    )),
                    "context authority workspace changed" => Some((
                        "history_scope_changed",
                        "History authorization no longer matches the workspace",
                    )),
                    _ => None,
                };
                if let Some((code, explanation)) = known {
                    diagnostic.code = code.into();
                    diagnostic.explanation = explanation.into();
                    break;
                }
            }
            outcome
        }
    }
}

#[cfg(test)]
mod result_tests {
    use super::*;
    #[test]
    fn history_check_failure_policy_never_restarts_a_provider_budget() {
        for stage in ["admission", "summarization"] {
            let mut d = HistoryCheckDiagnostic::new(stage, "", "");
            let result = Err(anyhow::Error::new(sea_orm::DbErr::Custom(
                "private SQL and credentials".into(),
            )));
            assert_eq!(
                classify_check_result(result, &mut d, false),
                HistoryCheckOutcome::Failed
            );
            assert!(!serde_json::to_string(&d).unwrap().contains("private SQL"));
        }
        let mut d = HistoryCheckDiagnostic::new("history_capture", "", "");
        assert_eq!(
            classify_check_result(
                Err(anyhow::Error::new(sea_orm::DbErr::Custom("private".into()))),
                &mut d,
                false
            ),
            HistoryCheckOutcome::Retryable
        );
        assert_eq!(d.code, "database_error");
        let mut d = HistoryCheckDiagnostic::new("summary_configuration", "", "");
        assert_eq!(
            classify_check_result(
                Err(anyhow::anyhow!("selected CLI service instance is disabled")),
                &mut d,
                false
            ),
            HistoryCheckOutcome::WaitingSettings
        );
    }
    #[test]
    fn compaction_resume_refusals_keep_fixed_public_diagnostics() {
        for (message, code) in [
            ("plan changed", "plan_changed"),
            ("sources changed", "sources_changed"),
            ("snapshot is unavailable", "snapshot_unavailable"),
            ("checkpoint is unavailable", "checkpoint_unavailable"),
            ("phase is unsafe", "unsafe_phase"),
            ("plan is unavailable", "plan_unavailable"),
            ("requires a new user execution", "new_execution_required"),
            ("state or execution fence changed", "fence_changed"),
            ("request deadline expired", "request_deadline"),
        ] {
            let mut diagnostic = HistoryCheckDiagnostic::new("admission", "", "");
            let error = anyhow::anyhow!("private provider payload")
                .context(format!("compaction resume {message}"));
            assert_eq!(
                classify_check_result(Err(error), &mut diagnostic, false),
                HistoryCheckOutcome::Failed
            );
            assert_eq!(diagnostic.code, format!("compaction_resume_{code}"));
            assert!(!diagnostic.explanation.contains("private"));
        }
    }

    #[test]
    fn admission_deadlines_only_reset_the_failure_streak_after_publication() {
        for (checkpoint, expected) in [
            (None, HistoryCheckOutcome::Retryable),
            (Some("head"), HistoryCheckOutcome::Advanced),
        ] {
            let mut d = HistoryCheckDiagnostic::new("admission", "", "");
            d.checkpoint = checkpoint.map(str::to_owned);
            let result = classify_check_result(
                Err(crate::compaction::HistoryCheckDeadline.into()),
                &mut d,
                false,
            );
            assert_eq!(result, expected);
            assert_eq!(
                classify_check_result(Ok(result), &mut d, true),
                HistoryCheckOutcome::Cancelled
            );
        }
    }

    #[test]
    fn history_check_wait_cancel_and_fit_remain_distinct() {
        let mut d = HistoryCheckDiagnostic::new("history_capture", "", "");
        assert_eq!(
            classify_check_result(
                Err(crate::compaction::HistoryCheckDeadline.into()),
                &mut d,
                false
            ),
            HistoryCheckOutcome::Preparing
        );
        assert_eq!(
            classify_check_result(Ok(HistoryCheckOutcome::Fits), &mut d, true),
            HistoryCheckOutcome::Cancelled
        );
        let mut d = HistoryCheckDiagnostic::new("budget", "", "");
        d.estimated_input_tokens = Some(1000);
        d.context_tokens = Some(272000);
        assert_eq!(
            classify_check_result(Ok(HistoryCheckOutcome::Fits), &mut d, false),
            HistoryCheckOutcome::Fits
        );
        assert_eq!(d.code, "fits");
        assert_eq!(d.estimated_input_tokens, Some(1000));
        assert!(d.checkpoint.is_none());
    }
}
