use super::*;
use anyhow::Result;
use pioneer_crud::TaskEventContext;
use pioneer_crud::{
    TaskRunOccurrenceClaimDeferral, TaskRunOccurrenceClaimFailure,
    TaskRunOccurrenceClaimFailurePhase, TaskRunOccurrenceClock,
    TaskRunOccurrenceTerminalizationOutcome,
};
use pioneer_observability::closing::{Closing, Fact, Phase};
use pioneer_protocol::{
    ItemUpdatedNotification, TaskDeliveryStatus, TaskEventPayload, TaskRescheduleReason,
    TaskTriggerKind,
};
use serde_json::json;

pub(super) fn subscription_authority_storage_failure(error: &anyhow::Error) -> bool {
    is_anyhow_database_transient_access(error)
        || error
            .chain()
            .any(|cause| cause.downcast_ref::<sea_orm::DbErr>().is_some())
}

/// Batch ownership is local to terminal-child reconciliation. Only descriptors
/// enter this aggregate; TaskStartFailure's private source never does.
#[derive(Debug, Default)]
pub(super) struct TaskChildReconciliationFailures {
    reported: Vec<pioneer_tasks::TaskStartFailureDescriptor>,
    independent: Vec<String>,
    independent_transient_storage_access: bool,
    pending_projection: usize,
}

impl TaskChildReconciliationFailures {
    fn push(&mut self, thread_id: &str, turn_id: &str, mut error: anyhow::Error) {
        if error.chain().any(|cause| {
            cause
                .downcast_ref::<pioneer_crud::TurnEventProjectionAfterAppendError>()
                .is_some_and(|error| error.is_pending())
        }) {
            self.pending_projection += 1;
        } else if let Some(failure) = error.downcast_mut::<pioneer_tasks::TaskStartFailure>() {
            failure.report_in_place();
            self.reported.push(failure.descriptor().clone());
        } else {
            // Classify the typed error before retaining its diagnostic.
            // The aggregate exposes no private source through its error chain.
            self.independent_transient_storage_access |=
                is_anyhow_database_transient_access(&error);
            self.independent
                .push(format!("{thread_id}/{turn_id}: {error:#}"));
        }
    }

    pub(super) fn retry_transient_storage_access(&self) -> bool {
        self.independent_transient_storage_access
    }

    pub(super) fn report_worker_failure(&self) {
        if self.pending_projection > 0 {
            // No child ACK or capsule deletion: the canonical projection owner
            // retains its durable obligation and reports failed/stuck streams.
            debug!(
                pending_projection = self.pending_projection,
                "task child reconciliation awaits authoritative projection receipt"
            );
        }
        if !self.independent.is_empty() {
            error!(
                error = %self.independent.join("; "),
                "task child terminal reconciler failed"
            );
        }
    }
}

impl std::fmt::Display for TaskChildReconciliationFailures {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "terminal task child reconciliation deferred/failed: pending_projection={}, reported={:?}",
            self.pending_projection, self.reported
        )?;
        if !self.independent.is_empty() {
            write!(f, "; {}", self.independent.join("; "))?;
        }
        Ok(())
    }
}

// Deliberately no source: private typed causes must not become a worker chain.
impl std::error::Error for TaskChildReconciliationFailures {}

pub(super) fn retry_task_child_reconciliation_error(error: &anyhow::Error) -> bool {
    if error
        .downcast_ref::<pioneer_tasks::TaskStartFailure>()
        .is_some()
    {
        return false;
    }
    if let Some(batch) = error.downcast_ref::<TaskChildReconciliationFailures>() {
        return batch.retry_transient_storage_access();
    }
    is_anyhow_database_transient_access(error)
}

pub(super) fn report_task_child_reconciliation_error(mut error: anyhow::Error) {
    if let Some(batch) = error.downcast_ref::<TaskChildReconciliationFailures>() {
        batch.report_worker_failure();
    } else if let Some(failure) = error.downcast_mut::<pioneer_tasks::TaskStartFailure>() {
        failure.report_in_place();
    } else {
        error!(error = %format!("{error:#}"), "task child terminal reconciler failed");
    }
}

/// Partial progress survives candidate errors. Only an allowlisted diagnostic
/// classification of first_error reaches reporting; no IDs or raw errors.
#[derive(Default)]
pub(super) struct TaskRunOccurrenceReconcileSummary {
    pub selected: usize,
    pub claimed: usize,
    pub changed: usize,
    pub lost_claims: usize,
    pub stale: usize,
    pub unresolved: usize,
    pub no_change: usize,
    pub claim_errors: usize,
    pub claim_deferrals: usize,
    pub claim_deferral_conflicts: usize,
    pub claim_deferral_errors: usize,
    pub claim_without_snapshot: usize,
    pub claim_commit_unknown: usize,
    pub repair_errors: usize,
    pub storage_errors: usize,
    pub notification_errors: usize,
    pub queue_state_errors: usize,
    // None means unobserved/unknown, never evidence of recovery.
    pub pending: Option<bool>,
    pub first_error: Option<anyhow::Error>,
}
impl TaskRunOccurrenceReconcileSummary {
    pub(super) fn record_pending_state(&mut self, result: Result<bool>) {
        match result {
            Ok(pending) => self.pending = Some(pending),
            Err(error) => {
                self.pending = None;
                self.queue_state_errors += 1;
                self.record_error(error);
            }
        }
    }
    fn record_error(&mut self, error: anyhow::Error) {
        let storage = super::reconciliation_diagnostics::is_storage_failure(&error);
        self.storage_errors += usize::from(storage);
        // A later global storage failure must not be hidden by an earlier poison
        // candidate. Retain at most one error for typed, allowlisted reporting.
        if self.first_error.is_none()
            || (storage
                && self.first_error.as_ref().is_some_and(|first| {
                    !super::reconciliation_diagnostics::is_storage_failure(first)
                }))
        {
            self.first_error = Some(error);
        }
    }
}

struct TaskTimelineChangedTarget {
    workspace_id: String,
    thread_id: String,
    turn_id: String,
    run_id: Option<String>,
}

// Advisory only: one finite due-set pass, shared by scoped processor clones.
// Ownership remains entirely in durable claim/revision fences.
#[derive(Clone, Default)]
pub(super) struct ChildDiscoveryPass<K> {
    after: Option<K>,
    upper: Option<K>,
}

fn task_subscription_configuration(
    payload: &TaskEventPayload,
) -> Option<&pioneer_protocol::TaskDependencyTriggerPolicy> {
    match payload {
        TaskEventPayload::TriggerCreated { trigger }
        | TaskEventPayload::TaskRescheduled {
            trigger,
            reason: pioneer_protocol::TaskRescheduleReason::UserRequested,
            ..
        }
        | TaskEventPayload::TaskUpdated {
            trigger: Some(trigger),
            ..
        } => trigger.spec.dependency(),
        TaskEventPayload::TaskResumed { triggers, .. } => triggers
            .iter()
            .find_map(|trigger| trigger.spec.dependency()),
        _ => None,
    }
}

pub(super) enum TaskSubscriptionFanoutWork {
    Source {
        source: pioneer_protocol::TaskSubscriptionSource,
        frontier: String,
    },
    Configuration(pioneer_protocol::TaskDependencyTriggerPolicy),
}

impl MessageProcessor {
    pub(super) async fn reconcile_terminal_task_child_turns_with_retry(
        &self,
        limit: u64,
    ) -> Result<usize> {
        retry_with_backoff(
            || self.reconcile_terminal_task_child_turns(limit),
            retry_task_child_reconciliation_error,
            DEFAULT_LOCK_RETRY_ATTEMPTS,
            Duration::from_millis(DEFAULT_LOCK_RETRY_BASE_DELAY_MS),
        )
        .await
    }

    pub(super) async fn reconcile_terminal_task_child_turns(&self, limit: u64) -> Result<usize> {
        let store = self.crud_store.with_maintenance_access();
        let clock = || chrono::Utc::now().timestamp();
        let mut errors = TaskChildReconciliationFailures::default();
        let mut scope_pass = self.task_child_scope_cursor.lock().await.clone();
        let scope_candidate = async {
            if scope_pass.upper.is_none() {
                scope_pass.upper = store.child_scope_due_upper(clock()).await?;
                scope_pass.after = None;
            }
            if let Some(upper) = &scope_pass.upper {
                store
                    .discover_child_scope_in_pass(clock(), scope_pass.after.as_ref(), upper)
                    .await
            } else {
                Ok(None)
            }
        }
        .await;
        match scope_candidate {
            Ok(Some(candidate)) => {
                // Publish raw discovery progress before any potentially failing
                // claim/page. New suffix growth cannot extend the captured pass.
                scope_pass.after = candidate.next_attempt_at.map(|due| {
                    (
                        due,
                        candidate.scope_kind.clone(),
                        candidate.scope_key.clone(),
                    )
                });
                if scope_pass.after == scope_pass.upper {
                    scope_pass = Default::default();
                }
                *self.task_child_scope_cursor.lock().await = scope_pass;
                if let Err(error) = store
                    .expand_child_scope_candidate_with_clock(&candidate, &clock)
                    .await
                {
                    errors.push("", "", error);
                }
            }
            Ok(None) => *self.task_child_scope_cursor.lock().await = Default::default(),
            Err(error) => errors.push("", "", error),
        }
        let mut point_pass = self.task_child_point_cursor.lock().await.clone();
        if point_pass.upper.is_none() {
            point_pass.upper = store.child_point_due_upper(clock()).await?;
            point_pass.after = None;
        }
        let candidates = if let Some(upper) = &point_pass.upper {
            store
                .discover_child_points_in_pass(clock(), limit, point_pass.after.as_ref(), upper)
                .await?
        } else {
            Vec::new()
        };
        point_pass.after = candidates
            .last()
            .and_then(|row| row.next_attempt_at.map(|due| (due, row.turn_id.clone())));
        if candidates.len() < limit.min(32) as usize || point_pass.after == point_pass.upper {
            point_pass = Default::default();
        }
        // Save the complete raw page before processing, including poison rows.
        *self.task_child_point_cursor.lock().await = point_pass;
        let mut reconciled = 0usize;
        for candidate in candidates {
            let claim = match store.claim_child_point_with_clock(&candidate, &clock).await {
                Ok(Some(claim)) => claim,
                Ok(None) => continue,
                Err(error) => {
                    errors.push(&candidate.thread_id, &candidate.turn_id, error);
                    if let Err(error) = store.defer_child_point_snapshot(&candidate, &clock).await {
                        errors.push(&candidate.thread_id, &candidate.turn_id, error);
                    }
                    continue;
                }
            };
            // Claim exactly one candidate and process it before claiming another.
            // Every record/executor/ACK error is isolated to this exact snapshot.
            match self
                .reconcile_claimed_task_child_point(&store, &claim, &clock)
                .await
            {
                Ok(changed) => reconciled = reconciled.saturating_add(changed),
                Err(error) => {
                    errors.push(&claim.thread_id, &claim.turn_id, error);
                    if let Err(error) = store.defer_child_point_snapshot(&claim, &clock).await {
                        errors.push(&claim.thread_id, &claim.turn_id, error);
                    }
                }
            }
        }
        if errors.pending_projection > 0
            || !errors.reported.is_empty()
            || !errors.independent.is_empty()
        {
            return Err(anyhow::Error::new(errors));
        }
        Ok(reconciled)
    }

    async fn reconcile_claimed_task_child_point<F: Fn() -> i64 + Sync>(
        &self,
        store: &CrudStore,
        claim: &pioneer_entity::task_child_reconcile_pending::Model,
        clock: &F,
    ) -> Result<usize> {
        let Some(turn) = store.child_point_record(claim).await? else {
            store.finish_child_point(claim, None, true).await?;
            return Ok(0);
        };
        if turn.status != TurnStatus::Blocked
            && store
                .terminal_task_child_cleanup_ready(&turn.thread_id, &turn.turn_id)
                .await?
                == Some(false)
        {
            store.finish_child_point(claim, None, false).await?;
            return Ok(0);
        }
        let result = match turn.status {
            TurnStatus::Completed => {
                self.task_agent_executor
                    .reconcile_child_turn_completed(
                        turn.thread_id.as_str(),
                        turn.turn_id.as_str(),
                        TaskChildReconciliationOrigin::DurableBackground,
                    )
                    .await
            }
            TurnStatus::Failed => {
                let error = turn.error.as_deref().unwrap_or("child turn failed");
                self.task_agent_executor
                    .reconcile_child_turn_failed(
                        turn.thread_id.as_str(),
                        turn.turn_id.as_str(),
                        error,
                        TaskChildReconciliationOrigin::DurableBackground,
                    )
                    .await
            }
            TurnStatus::Interrupted => {
                let reason = turn
                    .error
                    .as_deref()
                    .unwrap_or("child turn was interrupted");
                self.task_agent_executor
                    .reconcile_child_turn_cancelled(
                        turn.thread_id.as_str(),
                        turn.turn_id.as_str(),
                        reason,
                        TaskChildReconciliationOrigin::DurableBackground,
                    )
                    .await
            }
            TurnStatus::Blocked => {
                let reason = turn.error.as_deref().unwrap_or("child turn was blocked");
                self.task_agent_executor
                    .reconcile_child_turn_blocked(
                        turn.thread_id.as_str(),
                        turn.turn_id.as_str(),
                        reason,
                        TaskChildReconciliationOrigin::DurableBackground,
                    )
                    .await
            }
            TurnStatus::InProgress => {
                store
                    .finish_child_point(claim, Some(clock().saturating_add(2)), false)
                    .await?;
                return Ok(0);
            }
        };
        match result? {
            true if turn.status != TurnStatus::Blocked => {
                if store.cleanup_claimed_child_capsule(claim).await? {
                    Ok(1)
                } else {
                    store
                        .finish_child_point(claim, Some(clock().saturating_add(2)), false)
                        .await?;
                    Ok(0)
                }
            }
            true => Ok(usize::from(
                store.finish_child_point(claim, None, true).await?,
            )),
            false => {
                store
                    .finish_child_point(claim, Some(clock().saturating_add(2)), false)
                    .await?;
                Ok(0)
            }
        }
    }

    pub(super) async fn reconcile_terminal_task_run_occurrence_turns(
        &self,
        limit: u64,
    ) -> Result<TaskRunOccurrenceReconcileSummary> {
        self.reconcile_task_run_occurrences_with_clock(&now_timestamp_secs, limit)
            .await
    }

    #[cfg(test)]
    pub(super) async fn reconcile_task_run_occurrences_at(
        &self,
        now: i64,
        limit: u64,
    ) -> Result<TaskRunOccurrenceReconcileSummary> {
        self.reconcile_task_run_occurrences_with_clock(&|| now, limit)
            .await
    }

    pub(super) async fn reconcile_task_run_occurrences_with_clock(
        &self,
        clock: &TaskRunOccurrenceClock<'_>,
        limit: u64,
    ) -> Result<TaskRunOccurrenceReconcileSummary> {
        // Exactly one advisory discovery per pass. Every selected candidate
        // consumes budget, including lost claims and failed preparations.
        let candidates = self
            .crud_store
            .discover_task_run_occurrence_reconcile(clock(), limit)
            .await?;
        let mut summary = TaskRunOccurrenceReconcileSummary {
            selected: candidates.len(),
            ..Default::default()
        };
        for candidate in candidates {
            let claim = match self
                .crud_store
                .claim_task_run_occurrence_reconcile(&candidate, clock)
                .await
            {
                Ok(Some(claim)) => claim,
                Ok(None) => {
                    summary.lost_claims += 1;
                    continue;
                }
                Err(error) => {
                    summary.claim_errors += 1;
                    match error.downcast::<TaskRunOccurrenceClaimFailure>() {
                        Ok(failure) => {
                            summary.claim_commit_unknown += usize::from(
                                failure.phase
                                    == TaskRunOccurrenceClaimFailurePhase::CommitOutcomeUnknown,
                            );
                            match failure.deferral {
                                TaskRunOccurrenceClaimDeferral::Deferred => {
                                    summary.claim_deferrals += 1
                                }
                                TaskRunOccurrenceClaimDeferral::StateChanged => {
                                    summary.claim_deferral_conflicts += 1
                                }
                                TaskRunOccurrenceClaimDeferral::Failed => {
                                    summary.claim_deferral_errors += 1
                                }
                                TaskRunOccurrenceClaimDeferral::NoSnapshot => {
                                    summary.claim_without_snapshot += 1
                                }
                            }
                            summary.record_error(failure.error);
                            if let Some(error) = failure.deferral_error {
                                summary.record_error(error);
                            }
                        }
                        Err(error) => summary.record_error(error),
                    }
                    continue;
                }
            };
            summary.claimed += 1;
            match self
                .crud_store
                .reconcile_claimed_task_run_occurrence(&claim, clock())
                .await
            {
                Ok(TaskRunOccurrenceTerminalizationOutcome::Changed) => {
                    summary.changed += 1;
                    if self
                        .notify_task_run_occurrence_terminal(&claim.run_id)
                        .await
                        .is_err()
                    {
                        summary.notification_errors += 1;
                    }
                }
                Ok(TaskRunOccurrenceTerminalizationOutcome::StaleClaim) => summary.stale += 1,
                Ok(TaskRunOccurrenceTerminalizationOutcome::NotFound) => summary.unresolved += 1,
                Ok(
                    TaskRunOccurrenceTerminalizationOutcome::AlreadyConsistent
                    | TaskRunOccurrenceTerminalizationOutcome::InvalidBinding,
                ) => summary.no_change += 1,
                Err(error) => {
                    summary.repair_errors += 1;
                    summary.record_error(error);
                }
            }
        }
        // LIMIT 1 service-table probe, not due discovery or a queue COUNT.
        // A read failure remains visible in the partial summary and cannot
        // turn an unknown queue state into recovery.
        summary.record_pending_state(
            self.crud_store
                .has_pending_task_run_occurrence_reconcile()
                .await,
        );
        Ok(summary)
    }

    pub(crate) async fn authorize_task_subscription_sources(
        &self,
        principal: &crate::auth::AuthenticatedSessionPrincipal,
        workspace: &str,
        root: &str,
        policy: &pioneer_protocol::TaskDependencyTriggerPolicy,
    ) -> Result<bool> {
        use crate::authorization::{
            AuthorizationResolver, AuthorizationService, ProofResolution, ResourceAction,
        };
        if policy.depends_on_task_ids.len() > 128 {
            return Ok(false);
        }
        let action = ResourceAction::TaskRead;
        let gate = AuthorizationService::new().authorize_action(
            principal.kind,
            principal.role_key.as_ref(),
            action,
        );
        let resolver = AuthorizationResolver::new(self.crud_store.as_ref().clone());
        for source in &policy.depends_on_task_ids {
            if !matches!(
                resolver
                    .authorize_task(
                        principal,
                        &gate,
                        action,
                        source,
                        Some(workspace),
                        Some(root)
                    )
                    .await?,
                ProofResolution::Authorized(_)
            ) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(super) async fn subscriber_can_read_source(
        &self,
        subscriber: &str,
        source: &str,
    ) -> Result<bool> {
        if let Some(target) = self.crud_store.linked_task_origin(subscriber).await? {
            let Some(producer) = self.crud_store.linked_task_origin(source).await? else {
                return Ok(false);
            };
            return Ok(pioneer_crud::shared_linked_task_scope(&target, &producer)
                && self.active_linked_origin(subscriber).await.is_ok());
        }
        let Some(admission) = self
            .crud_store
            .get_task_execution_admission(subscriber)
            .await?
        else {
            return Ok(false);
        };
        self.subscription_admission_can_read_source(&admission, source)
            .await
    }

    pub(super) async fn subscription_admission_can_read_source(
        &self,
        admission: &pioneer_crud::TaskExecutionAdmissionRecord,
        source: &str,
    ) -> Result<bool> {
        use crate::authorization::{
            AuthorizationResolver, AuthorizationService, ProofResolution, ResourceAction,
        };
        let action = ResourceAction::TaskRead;
        let context =
            match crate::authorization::ExecutionAuthorizationContext::load_for_task_admission(
                self.crud_store.as_ref(),
                admission,
            )
            .await
            {
                Ok(context) => context,
                Err(error) if subscription_authority_storage_failure(&error) => return Err(error),
                Err(_) => return Ok(false),
            };
        let current = match self
            .execution_leases
            .revalidate_context(
                self.crud_store.as_ref(),
                &context,
                action,
                self.current_authorization_revision().await?,
            )
            .await
        {
            Ok(current) => current,
            Err(error) if subscription_authority_storage_failure(&error) => return Err(error),
            Err(_) => return Ok(false),
        };
        let principal = current.principal()?;
        let gate = AuthorizationService::new().authorize_action(
            principal.kind,
            principal.role_key.as_ref(),
            action,
        );
        Ok(matches!(
            AuthorizationResolver::new(self.crud_store.as_ref().clone())
                .authorize_task(
                    principal,
                    &gate,
                    action,
                    source,
                    Some(&admission.workspace_id),
                    Some(&admission.root_thread_id)
                )
                .await?,
            ProofResolution::Authorized(_)
        ))
    }

    pub(super) async fn task_subscription_fanout_work(
        &self,
        event: &pioneer_crud::AppendedTaskEvent,
    ) -> Result<Option<TaskSubscriptionFanoutWork>> {
        if let Some(policy) = task_subscription_configuration(&event.payload) {
            return Ok(Some(TaskSubscriptionFanoutWork::Configuration(
                policy.clone(),
            )));
        }
        let Some(source) = pioneer_crud::task_subscription_source(&event.id, &event.payload) else {
            return Ok(None);
        };
        let frontier = self
            .crud_store
            .task_event_subscriber_frontier(&source.task_id)
            .await?;
        Ok(frontier.map(|frontier| TaskSubscriptionFanoutWork::Source { source, frontier }))
    }

    pub(super) async fn deliver_task_subscription_event(
        &self,
        claim: &pioneer_crud::TaskEventFanoutClaim,
        event: &pioneer_crud::AppendedTaskEvent,
        work: TaskSubscriptionFanoutWork,
    ) -> Result<pioneer_crud::TaskEventFanoutOutcome> {
        use pioneer_crud::{
            TASK_SUBSCRIPTION_PAGE_SIZE, TaskEventFanoutOutcome as Outcome,
            TaskSubscriptionFanoutPosition as Position, TaskSubscriptionFanoutProgress,
        };

        // A persisted source index identifies an entry in this immutable event.
        // enqueue_task_subscription checks today's trigger and source again.
        let store = &self.crud_store;
        let progress = store
            .task_subscription_fanout_progress(claim, &event.id)
            .await?;
        let service = self.task_runtime.maintenance_service();
        let next = match work {
            TaskSubscriptionFanoutWork::Source {
                mut source,
                frontier,
            } => {
                let (after, through) = match progress {
                    Some(Position::Subscribers { after, through }) => (after, through),
                    None => (String::new(), frontier),
                    _ => anyhow::bail!("unexpected checkpoint for source event"),
                };
                if !store.current_subscription_source(&source).await? {
                    return Ok(Outcome::Delivered);
                }
                let subscribers = store
                    .task_event_subscribers(&source.task_id, &after, &through)
                    .await?;
                store
                    .resolve_task_subscription_candidate(&mut source)
                    .await?;
                for subscriber in &subscribers {
                    if self
                        .subscriber_can_read_source(subscriber, &source.task_id)
                        .await?
                    {
                        service
                            .enqueue_task_subscription(subscriber, &source)
                            .await?;
                    }
                }
                if subscribers.len() < TASK_SUBSCRIPTION_PAGE_SIZE as usize {
                    return Ok(Outcome::Delivered);
                }
                let after = subscribers
                    .into_iter()
                    .last()
                    .expect("full subscription page");
                if after == through {
                    return Ok(Outcome::Delivered);
                }
                Position::Subscribers { after, through }
            }
            TaskSubscriptionFanoutWork::Configuration(policy) => {
                let (source_index, runs) = match progress {
                    Some(Position::CatchUp { source_index, runs }) => (source_index, runs),
                    None => (0, None),
                    _ => anyhow::bail!("unexpected checkpoint for subscription configuration"),
                };
                let Some(source_id) = policy.depends_on_task_ids.get(source_index) else {
                    return Ok(Outcome::Delivered);
                };
                let mut next = None;
                if self
                    .subscriber_can_read_source(&event.task_id, source_id)
                    .await?
                {
                    let (sources, continuation) = store
                        .task_subscription_catch_up(source_id, policy.source_events(), runs)
                        .await?;
                    for mut source in sources {
                        store
                            .resolve_task_subscription_candidate(&mut source)
                            .await?;
                        service
                            .enqueue_task_subscription(&event.task_id, &source)
                            .await?;
                    }
                    next = continuation;
                }
                let source_index = if next.is_some() {
                    source_index
                } else {
                    source_index + 1
                };
                if source_index == policy.depends_on_task_ids.len() {
                    return Ok(Outcome::Delivered);
                }
                Position::CatchUp {
                    source_index,
                    runs: next,
                }
            }
        };

        store
            .save_task_subscription_fanout_progress(
                claim,
                TaskSubscriptionFanoutProgress {
                    event_id: event.id.clone(),
                    position: next,
                },
            )
            .await?;
        Ok(Outcome::SubscriptionContinues)
    }

    pub(super) async fn emit_task_event(
        &self,
        event: pioneer_crud::AppendedTaskEvent,
    ) -> Result<()> {
        use pioneer_observability::{
            updates,
            work::{Boundary, ExecutorRole, Trigger, WorkCarrier, WorkKind},
        };
        let parent = self
            .task_runtime
            .event_bus()
            .closing_publication_parent(&event.task_id, event.sequence);
        let origin = if parent.is_some() {
            updates::Origin::Observed
        } else {
            updates::Origin::Recovery
        };
        let parent = parent.unwrap_or_else(|| {
            use pioneer_observability::scenario::Correlation;
            Correlation::default().run(Correlation::capture)
        });
        let context = updates::with_context(None, || {
            parent.run(|| updates::UpdateContext::source_with_origin(None, origin))
        });
        let work = updates::with_context(context, || {
            WorkCarrier::child(
                Boundary::EventLane,
                WorkKind::Event,
                Trigger::Event,
                ExecutorRole::Event,
            )
        });
        work.scope_result(parent.scope(self.emit_task_event_observed(event)))
            .await
    }

    async fn emit_task_event_observed(&self, event: pioneer_crud::AppendedTaskEvent) -> Result<()> {
        if self.linked_event(&event).await? {
            return Ok(());
        }
        let revision_retry_pending = match &event.payload {
            TaskEventPayload::RunBlocked { error, .. }
            | TaskEventPayload::TaskBlocked { error, .. } => error
                .as_ref()
                .is_some_and(pioneer_protocol::TaskError::is_revision_retry_pending),
            _ => false,
        };
        let closing_fact = match &event.payload {
            TaskEventPayload::RunCompleted { .. } => {
                Some((Phase::TaskState, Fact::ExecutionSucceeded))
            }
            TaskEventPayload::RunFailed { .. } => Some((Phase::TaskState, Fact::ExecutionFailed)),
            TaskEventPayload::RunBlocked { .. } if !revision_retry_pending => {
                Some((Phase::TaskState, Fact::Blocked))
            }
            TaskEventPayload::RunCancelled { .. } => Some((Phase::TaskState, Fact::Cancelled)),
            TaskEventPayload::TaskRunEnteredReview { .. } => {
                Some((Phase::TaskState, Fact::PendingReview))
            }
            TaskEventPayload::TaskResultCandidateAccepted { .. } => {
                Some((Phase::TaskState, Fact::Accepted))
            }
            TaskEventPayload::TaskResultCandidateRejected { .. } => {
                Some((Phase::TaskState, Fact::Rejected))
            }
            TaskEventPayload::TaskResultCandidateCancelled { .. } => {
                Some((Phase::TaskState, Fact::Cancelled))
            }
            TaskEventPayload::DeliveryQueued { .. } => {
                Some((Phase::DestinationState, Fact::Scheduled))
            }
            TaskEventPayload::DeliveryDelivered { .. } => {
                Some((Phase::DestinationState, Fact::Delivered))
            }
            TaskEventPayload::DeliveryCancelled { .. } => {
                Some((Phase::DestinationState, Fact::Cancelled))
            }
            TaskEventPayload::DeliveryFailed { delivery, .. } => Some((
                Phase::DestinationState,
                if delivery.status == TaskDeliveryStatus::Failed {
                    if delivery.attempt_count >= delivery.max_attempts {
                        Fact::Exhausted
                    } else {
                        Fact::DeliveryFailed
                    }
                } else {
                    Fact::Retrying
                },
            )),
            _ => None,
        };
        if let Some((phase, fact)) = closing_fact {
            Closing::committed_event(phase, fact);
        }
        let Some(task_response) = self
            .crud_store
            .get_task_event_context(&event.payload)
            .await?
        else {
            return Ok(());
        };
        if let Some(work) = task_response
            .task
            .metadata
            .as_ref()
            .and_then(|m| m.composer_work.as_ref())
        {
            let outcome = match &event.payload {
                TaskEventPayload::TaskCancelled { .. } => Some("cancelled"),
                TaskEventPayload::TaskFailed { .. } => Some("failed"),
                TaskEventPayload::TaskBlocked { .. } if !revision_retry_pending => Some("blocked"),
                _ => None,
            };
            if let Some(outcome) = outcome {
                self.send_delegated_startup_outcome(
                    &work.launch.thread_id,
                    &work.launch.turn_id,
                    outcome,
                )
                .await;
            }
        }
        // Activity changes use the existing authorized tree invalidation path.
        // Progress/heartbeat/streaming deltas deliberately do not enter it.
        if task_event_changes_tree_activity(&event.payload) {
            if let Some(root) = pioneer_crud::resolve_task_authorization_scope(
                &self.crud_store.database_connection(),
                &task_response.task.id,
                Some(&task_response.task.workspace_id),
                None,
            )
            .await?
            .and_then(|scope| scope.root_thread_id)
            {
                self.dirty_push(
                    &task_response.task.workspace_id,
                    None,
                    Some(&root),
                    None,
                    false,
                    None,
                );
                self.send_notification_to_task_workspace_connections(
                    &task_response.task.id,
                    &task_response.task.workspace_id,
                    events::THREAD_TREE_CHANGED,
                    &ThreadTreeChangedNotification {
                        workspace_id: task_response.task.workspace_id.clone(),
                    },
                )
                .await;
            }
        }
        if matches!(event.payload, TaskEventPayload::RunStarting { .. }) {
            // The dispatch claim has no conversation/timeline side effects.
            return Ok(());
        }
        let context = pioneer_protocol::TaskNotificationContext {
            workspace_id: task_response.task.workspace_id.clone(),
            task_id: task_response.task.id.clone(),
            run_id: event.payload.run_id().map(str::to_owned),
            parent_task_id: task_response.task.parent_task_id.clone(),
            root_task_id: task_response.task.root_task_id.clone(),
            thread_id: event.payload.thread_id().map(str::to_owned),
            turn_id: event.payload.turn_id().map(str::to_owned),
            event_id: event.id,
            sequence: event.sequence,
        };
        let workspace_id = context.workspace_id.clone();
        let notification_task_id = context.task_id.clone();
        let is_progress_event = matches!(event.payload, TaskEventPayload::Progress { .. });
        let is_terminal_event = event.payload.is_terminal() && !revision_retry_pending;
        // Saved runs are already committed. Invalidate independently of timeline
        // projection and delivery so offline history and deliveryPolicy=none use
        // the same source. This small hint also avoids coupling inbox refresh to
        // the richer Task/TaskRun presentation notification payloads.
        if matches!(
            &event.payload,
            TaskEventPayload::RunCompleted { .. }
                | TaskEventPayload::RunFailed { .. }
                | TaskEventPayload::RunBlocked { .. }
                | TaskEventPayload::RunCancelled { .. }
                | TaskEventPayload::RunCreated { .. }
                | TaskEventPayload::RunStarted { .. }
                | TaskEventPayload::TaskCompleted { .. }
                | TaskEventPayload::TaskFailed { .. }
                | TaskEventPayload::TaskBlocked { .. }
                | TaskEventPayload::TaskCancelled { .. }
                | TaskEventPayload::TaskResumed { .. }
                | TaskEventPayload::TaskUpdated { .. }
                | TaskEventPayload::TaskRecovered { .. }
                | TaskEventPayload::TaskRevisionRequested { .. }
                | TaskEventPayload::TaskRunEnteredReview { .. }
                | TaskEventPayload::DepthLimitExceeded { .. }
                | TaskEventPayload::TaskThreadLineageCreated { .. }
                | TaskEventPayload::ChildThreadLinked { .. }
        ) {
            let changes_inbox =
                !matches!(
                    &event.payload,
                    TaskEventPayload::RunStarted { .. } | TaskEventPayload::TaskResumed { .. }
                        // Task terminal projections change lifecycle only. Each
                        // changed run has its own durable Run terminal event;
                        // direct task terminal/cancel does not rewrite historical
                        // run cards. Metadata/root/access events below still reset.
                        | TaskEventPayload::TaskCompleted { .. }
                        | TaskEventPayload::TaskFailed { .. }
                        | TaskEventPayload::TaskBlocked { .. }
                        | TaskEventPayload::TaskCancelled { .. }
                ) && (!matches!(&event.payload, TaskEventPayload::RunCreated { .. })
                    || task_response
                        .run
                        .as_ref()
                        .is_some_and(|run| run.status.is_terminal()));
            if changes_inbox {
                if let Some(run_id) = context.run_id.as_deref() {
                    self.dirty_push(&workspace_id, None, None, Some(run_id), false, None);
                } else {
                    // Task metadata/root/lineage may affect several historical
                    // unread runs; a latest-only lookup is insufficient.
                    self.dirty_push_inbox(&workspace_id, None, None);
                }
            }
            self.send_notification_to_task_workspace_connections(
                &notification_task_id,
                &workspace_id,
                events::TASK_COMPLETION_INBOX_CHANGED,
                &pioneer_protocol::TaskCompletionInboxChangedNotification {
                    workspace_id: workspace_id.clone(),
                },
            )
            .await;
        }
        let awaits_occurrence_thread_delivery = match event.payload.run_id() {
            Some(run_id) => {
                self.task_run_awaits_occurrence_thread_delivery(&task_response, run_id)
                    .await?
            }
            None => false,
        };
        if is_progress_event {
            self.publish_parent_task_progress_snapshot(&task_response, &event.payload)
                .await?;
        } else if is_terminal_event {
            self.flush_parent_task_progress_snapshot(&task_response, &event.payload)
                .await;
        }
        let timeline_changed = if is_progress_event {
            None
        } else {
            self.task_timeline_changed_target(&task_response, &event.payload)
                .await
        };
        let refresh_parent_anchor = !is_progress_event
            && !awaits_occurrence_thread_delivery
            && should_refresh_parent_task_anchor(&self.crud_store, &task_response, &event.payload)
                .await?;
        if refresh_parent_anchor {
            self.refresh_parent_task_anchor(&task_response).await?;
        }
        if !awaits_occurrence_thread_delivery
            && let Some(notification) = timeline_changed.as_ref()
            && task_response.task.created_by_turn_id.as_deref()
                != Some(notification.turn_id.as_str())
        {
            self.refresh_task_anchor_in_turn(
                &task_response,
                notification.thread_id.as_str(),
                notification.turn_id.as_str(),
                notification.run_id.as_deref(),
            )
            .await?;
        }

        match event.payload {
            TaskEventPayload::TaskCreated { task } => {
                self.send_notification_to_task_workspace_connections(
                    notification_task_id.as_str(),
                    workspace_id.as_str(),
                    events::TASK_CREATED,
                    &json!({
                        "context": context,
                        "task": crate::task_projection::project_task(&task),
                    }),
                )
                .await;
            }
            TaskEventPayload::TriggerCreated { trigger } => {
                if trigger.kind() != TaskTriggerKind::Immediate {
                    self.send_notification_to_task_workspace_connections(
                        notification_task_id.as_str(),
                        workspace_id.as_str(),
                        events::TASK_SCHEDULED,
                        &json!({
                            "context": context,
                            "trigger": crate::task_projection::project_trigger(&trigger),
                        }),
                    )
                    .await;
                }
            }
            TaskEventPayload::TaskScheduled { trigger_id, .. } => {
                if let Some(trigger) = task_response
                    .scheduled_trigger
                    .as_ref()
                    .filter(|trigger| trigger.id == trigger_id)
                {
                    self.send_notification_to_task_workspace_connections(
                        notification_task_id.as_str(),
                        workspace_id.as_str(),
                        events::TASK_SCHEDULED,
                        &json!({
                            "context": context,
                            "trigger": crate::task_projection::project_trigger(&trigger),
                        }),
                    )
                    .await;
                }
            }
            TaskEventPayload::TaskQueued { .. } => {
                let run = task_response.run.as_ref();
                self.send_notification_to_task_workspace_connections(
                    notification_task_id.as_str(),
                    workspace_id.as_str(),
                    events::TASK_QUEUED,
                    &json!({
                        "context": context,
                        "run": run.map(|run| crate::task_projection::project_run(&task_response.task, run)),
                    }),
                )
                .await;
            }
            TaskEventPayload::RunCreated { run, .. } => {
                self.send_notification_to_task_workspace_connections(
                    notification_task_id.as_str(),
                    workspace_id.as_str(),
                    events::TASK_RUN_CREATED,
                    &json!({
                        "context": context,
                        "run": crate::task_projection::project_run(&task_response.task, &run),
                    }),
                )
                .await;
            }
            TaskEventPayload::RunStarting { .. } => {}
            TaskEventPayload::RunStarted { run_id, .. } => {
                if let Some(run) = task_response.run.as_ref().filter(|run| run.id == run_id) {
                    self.send_notification_to_task_workspace_connections(
                        notification_task_id.as_str(),
                        workspace_id.as_str(),
                        events::TASK_RUN_STARTED,
                        &json!({
                            "context": context,
                            "run": crate::task_projection::project_run(&task_response.task, run),
                        }),
                    )
                    .await;
                }
            }
            TaskEventPayload::Progress {
                message: _,
                details,
                ..
            } => {
                self.send_notification_to_task_workspace_connections(
                    notification_task_id.as_str(),
                    workspace_id.as_str(),
                    events::TASK_PROGRESS,
                    &json!({
                        "context": context,
                        "message": "Task progress updated.",
                        "details": details.map(|details| json!({
                            "stage": details.stage,
                            "percent": details.percent,
                        })),
                    }),
                )
                .await;
            }
            TaskEventPayload::RunCompleted { run_id, .. } => {
                self.mark_task_run_occurrence_turn_terminal(run_id.as_str())
                    .await?;
                if let Some(run) = task_response.run.as_ref().filter(|run| run.id == run_id) {
                    self.send_notification_to_task_workspace_connections(
                        notification_task_id.as_str(),
                        workspace_id.as_str(),
                        events::TASK_RUN_COMPLETED,
                        &json!({
                            "context": context,
                            "run": crate::task_projection::project_run(&task_response.task, run),
                        }),
                    )
                    .await;
                }
            }
            TaskEventPayload::RunFailed { run_id, .. } => {
                self.mark_task_run_occurrence_turn_terminal(run_id.as_str())
                    .await?;
                if let Some(run) = task_response.run.as_ref().filter(|run| run.id == run_id) {
                    self.send_notification_to_task_workspace_connections(
                        notification_task_id.as_str(),
                        workspace_id.as_str(),
                        events::TASK_RUN_FAILED,
                        &json!({
                            "context": context,
                            "run": crate::task_projection::project_run(&task_response.task, run),
                        }),
                    )
                    .await;
                }
            }
            TaskEventPayload::RunBlocked { run_id, .. } => {
                if revision_retry_pending {
                    return Ok(());
                }
                self.mark_task_run_occurrence_turn_terminal(run_id.as_str())
                    .await?;
                if let Some(run) = task_response.run.as_ref().filter(|run| run.id == run_id) {
                    self.send_notification_to_task_workspace_connections(
                        notification_task_id.as_str(),
                        workspace_id.as_str(),
                        events::TASK_RUN_BLOCKED,
                        &json!({
                            "context": context,
                            "run": crate::task_projection::project_run(&task_response.task, run),
                        }),
                    )
                    .await;
                }
            }
            TaskEventPayload::RunCancelled { run_id, .. } => {
                self.mark_task_run_occurrence_turn_terminal(run_id.as_str())
                    .await?;
                if let Some(run) = task_response.run.as_ref().filter(|run| run.id == run_id) {
                    self.send_notification_to_task_workspace_connections(
                        notification_task_id.as_str(),
                        workspace_id.as_str(),
                        events::TASK_RUN_CANCELLED,
                        &json!({
                            "context": context,
                            "run": crate::task_projection::project_run(&task_response.task, run),
                        }),
                    )
                    .await;
                }
            }
            TaskEventPayload::TaskCompleted { .. } => {
                self.send_notification_to_task_workspace_connections(
                    notification_task_id.as_str(),
                    workspace_id.as_str(),
                    events::TASK_COMPLETED,
                    &json!({
                        "context": context,
                        "task": crate::task_projection::project_task(&task_response.task),
                    }),
                )
                .await;
            }
            TaskEventPayload::TaskFailed { .. } => {
                self.send_notification_to_task_workspace_connections(
                    notification_task_id.as_str(),
                    workspace_id.as_str(),
                    events::TASK_FAILED,
                    &json!({
                        "context": context,
                        "task": crate::task_projection::project_task(&task_response.task),
                    }),
                )
                .await;
            }
            TaskEventPayload::TaskBlocked { .. } => {
                if revision_retry_pending {
                    return Ok(());
                }
                self.send_notification_to_task_workspace_connections(
                    notification_task_id.as_str(),
                    workspace_id.as_str(),
                    events::TASK_BLOCKED,
                    &json!({
                        "context": context,
                        "task": crate::task_projection::project_task(&task_response.task),
                    }),
                )
                .await;
            }
            TaskEventPayload::TaskCancelled { .. } => {
                self.send_notification_to_task_workspace_connections(
                    notification_task_id.as_str(),
                    workspace_id.as_str(),
                    events::TASK_CANCELLED,
                    &json!({
                        "context": context,
                        "task": crate::task_projection::project_task(&task_response.task),
                    }),
                )
                .await;
            }
            TaskEventPayload::TaskDetached { .. } => {
                self.send_notification_to_task_workspace_connections(
                    notification_task_id.as_str(),
                    workspace_id.as_str(),
                    events::TASK_DETACHED,
                    &json!({
                        "context": context,
                        "task": crate::task_projection::project_task(&task_response.task),
                    }),
                )
                .await;
            }
            TaskEventPayload::TaskUpdated {
                task,
                trigger,
                agent_spec: _,
                changed_fields,
                ..
            } => {
                self.send_notification_to_task_workspace_connections(
                    notification_task_id.as_str(),
                    workspace_id.as_str(),
                    events::TASK_UPDATED,
                    &json!({
                        "context": context.clone(),
                        "task": crate::task_projection::project_task(&task),
                        "trigger": trigger.as_ref().map(crate::task_projection::project_trigger),
                        "changedFields": changed_fields,
                    }),
                )
                .await;
                self.send_notification_to_task_workspace_connections(
                    notification_task_id.as_str(),
                    workspace_id.as_str(),
                    events::TASK_TREE_CHANGED,
                    &pioneer_protocol::TaskTreeChangedNotification { context },
                )
                .await;
            }
            TaskEventPayload::TaskRescheduled {
                trigger, reason, ..
            } => {
                self.send_notification_to_task_workspace_connections(
                    notification_task_id.as_str(),
                    workspace_id.as_str(),
                    events::TASK_RESCHEDULED,
                    &json!({
                        "context": context,
                        "trigger": crate::task_projection::project_trigger(&trigger),
                        "reason": reason,
                    }),
                )
                .await;
            }
            TaskEventPayload::TaskPaused {
                task,
                triggers,
                reason,
                ..
            } => {
                self.send_notification_to_task_workspace_connections(
                    notification_task_id.as_str(),
                    workspace_id.as_str(),
                    events::TASK_PAUSED,
                    &json!({
                        "context": context.clone(),
                        "task": crate::task_projection::project_task(&task),
                        "triggers": triggers.iter().map(crate::task_projection::project_trigger).collect::<Vec<_>>(),
                        "reason": reason,
                    }),
                )
                .await;
                self.send_notification_to_task_workspace_connections(
                    notification_task_id.as_str(),
                    workspace_id.as_str(),
                    events::TASK_TREE_CHANGED,
                    &pioneer_protocol::TaskTreeChangedNotification { context },
                )
                .await;
            }
            TaskEventPayload::TaskResumed {
                task,
                triggers,
                reason,
                ..
            } => {
                let scheduled_trigger = triggers
                    .iter()
                    .rev()
                    .find(|trigger| trigger.next_fire_at.is_some())
                    .cloned();
                self.send_notification_to_task_workspace_connections(
                    notification_task_id.as_str(),
                    workspace_id.as_str(),
                    events::TASK_RESUMED,
                    &json!({
                        "context": context.clone(),
                        "task": crate::task_projection::project_task(&task),
                        "triggers": triggers.iter().map(crate::task_projection::project_trigger).collect::<Vec<_>>(),
                        "reason": reason,
                    }),
                )
                .await;
                if let Some(trigger) = scheduled_trigger {
                    self.send_notification_to_task_workspace_connections(
                        notification_task_id.as_str(),
                        workspace_id.as_str(),
                        events::TASK_SCHEDULED,
                        &json!({
                            "context": context.clone(),
                            "trigger": crate::task_projection::project_trigger(&trigger),
                        }),
                    )
                    .await;
                }
                self.send_notification_to_task_workspace_connections(
                    notification_task_id.as_str(),
                    workspace_id.as_str(),
                    events::TASK_TREE_CHANGED,
                    &pioneer_protocol::TaskTreeChangedNotification { context },
                )
                .await;
            }
            TaskEventPayload::TaskRecovered { recovered_at, .. } => {
                self.send_notification_to_task_workspace_connections(
                    notification_task_id.as_str(),
                    workspace_id.as_str(),
                    events::TASK_RECOVERED,
                    &pioneer_protocol::TaskRecoveredNotification {
                        context,
                        recovered_at,
                    },
                )
                .await;
            }
            TaskEventPayload::RunRetryScheduled { .. }
            | TaskEventPayload::RunRetryExhausted { .. }
            | TaskEventPayload::WriteLockAcquired { .. }
            | TaskEventPayload::WriteLockReleased { .. }
            | TaskEventPayload::WriteLockBlocked { .. }
            | TaskEventPayload::WriteLockExpired { .. } => {
                self.send_notification_to_task_workspace_connections(
                    notification_task_id.as_str(),
                    workspace_id.as_str(),
                    events::TASK_TREE_CHANGED,
                    &pioneer_protocol::TaskTreeChangedNotification { context },
                )
                .await;
            }
            TaskEventPayload::ChildThreadLinked { .. }
            | TaskEventPayload::TaskThreadLineageCreated { .. } => {
                self.send_notification_to_task_workspace_connections(
                    notification_task_id.as_str(),
                    workspace_id.as_str(),
                    events::TASK_TREE_CHANGED,
                    &pioneer_protocol::TaskTreeChangedNotification { context },
                )
                .await;
            }
            TaskEventPayload::DeliveryQueued { delivery } => {
                let (child_thread_id, child_turn_id) =
                    task_delivery_child_lineage(&self.crud_store, delivery.run_id.as_str()).await;
                self.send_notification_to_task_workspace_connections(
                    notification_task_id.as_str(),
                    workspace_id.as_str(),
                    events::TASK_DELIVERY_QUEUED,
                    &json!({
                        "context": context,
                        "summary": delivery.result_snapshot.as_ref().and_then(|result| result.summary.clone()),
                        "childThreadId": child_thread_id,
                        "childTurnId": child_turn_id,
                        "delivery": crate::task_projection::project_delivery(&delivery),
                    }),
                )
                .await;
            }
            TaskEventPayload::DeliveryStarted { delivery, attempt } => {
                self.send_notification_to_task_workspace_connections(
                    notification_task_id.as_str(),
                    workspace_id.as_str(),
                    events::TASK_DELIVERY_STARTED,
                    &json!({
                        "context": context,
                        "delivery": crate::task_projection::project_delivery(&delivery),
                        "attempt": crate::task_projection::project_delivery_attempt(&attempt),
                    }),
                )
                .await;
            }
            TaskEventPayload::DeliveryDelivered { delivery, attempt } => {
                self.mark_task_run_occurrence_turn_terminal(delivery.run_id.as_str())
                    .await?;
                self.send_notification_to_task_workspace_connections(
                    notification_task_id.as_str(),
                    workspace_id.as_str(),
                    events::TASK_DELIVERY_DELIVERED,
                    &json!({
                        "context": context,
                        "delivery": crate::task_projection::project_delivery(&delivery),
                        "attempt": crate::task_projection::project_delivery_attempt(&attempt),
                    }),
                )
                .await;
            }
            TaskEventPayload::DeliveryFailed { delivery, attempt } => {
                if delivery.status == TaskDeliveryStatus::Failed {
                    self.mark_task_run_occurrence_turn_terminal(delivery.run_id.as_str())
                        .await?;
                }
                self.send_notification_to_task_workspace_connections(
                    notification_task_id.as_str(),
                    workspace_id.as_str(),
                    events::TASK_DELIVERY_FAILED,
                    &json!({
                        "context": context,
                        "delivery": crate::task_projection::project_delivery(&delivery),
                        "attempt": crate::task_projection::project_delivery_attempt(&attempt),
                    }),
                )
                .await;
            }
            TaskEventPayload::DeliveryCancelled {
                delivery, reason, ..
            } => {
                self.mark_task_run_occurrence_turn_terminal(delivery.run_id.as_str())
                    .await?;
                self.send_notification_to_task_workspace_connections(
                    notification_task_id.as_str(),
                    workspace_id.as_str(),
                    events::TASK_DELIVERY_CANCELLED,
                    &json!({
                        "context": context,
                        "delivery": crate::task_projection::project_delivery(&delivery),
                        "reason": reason,
                    }),
                )
                .await;
            }
            TaskEventPayload::DependencyCreated { .. }
            | TaskEventPayload::AgentSpecCreated { .. }
            | TaskEventPayload::TaskRunThreadBindingCreated { .. }
            | TaskEventPayload::TaskRunTurnStarted { .. }
            | TaskEventPayload::TaskRunTurnCompleted { .. }
            | TaskEventPayload::TaskRunTurnFailed { .. }
            | TaskEventPayload::TaskRunTurnBlocked { .. }
            | TaskEventPayload::TaskResultCandidateCreated { .. }
            | TaskEventPayload::TaskResultReviewEventRecorded { .. }
            | TaskEventPayload::TaskRevisionRequested { .. }
            | TaskEventPayload::TaskRunRevisionBudgetUpdated { .. }
            | TaskEventPayload::TaskRunEnteredReview { .. }
            | TaskEventPayload::DepthLimitExceeded { .. }
            | TaskEventPayload::WriteLockExtended { .. } => {
                self.send_notification_to_task_workspace_connections(
                    notification_task_id.as_str(),
                    workspace_id.as_str(),
                    events::TASK_TREE_CHANGED,
                    &pioneer_protocol::TaskTreeChangedNotification { context },
                )
                .await;
            }
            TaskEventPayload::TaskResultCandidateAccepted { .. }
            | TaskEventPayload::TaskResultCandidateRejected { .. }
            | TaskEventPayload::TaskResultCandidateCancelled { .. } => {
                // Candidate projection resolves the acceptance gate in the
                // durable terminal-effect outbox. Wake execution after the
                // committed task event is visible; otherwise an effect whose
                // Turn committed first can remain asleep until the periodic
                // resilience sweep.
                self.kick_native_terminal_effects();
                self.send_notification_to_task_workspace_connections(
                    notification_task_id.as_str(),
                    workspace_id.as_str(),
                    events::TASK_TREE_CHANGED,
                    &pioneer_protocol::TaskTreeChangedNotification { context },
                )
                .await;
            }
        }
        if let Some(notification) = timeline_changed {
            self.notify_semantic_timeline_turn_state_changed(
                notification.workspace_id.as_str(),
                notification.thread_id.as_str(),
                notification.turn_id.as_str(),
            )
            .await;
        }
        Ok(())
    }

    async fn refresh_parent_task_anchor(&self, response: &TaskEventContext) -> Result<bool> {
        let Some(parent_thread_id) = response.task.created_by_thread_id.as_deref() else {
            return Ok(false);
        };
        let Some(parent_turn_id) = response.task.created_by_turn_id.as_deref() else {
            return Ok(false);
        };
        self.refresh_task_anchor_in_turn(response, parent_thread_id, parent_turn_id, None)
            .await
    }

    /// Independent task anchors retain their canonical LIVE owner after start
    /// publication; generic/occurrence anchors retain their eager path.
    pub(crate) async fn persist_task_anchor_event(
        &self,
        event: pioneer_crud::CanonicalTurnEventPayload,
        timestamp: i64,
    ) -> Result<bool> {
        if self
            .materialize_independent_item_lifecycle(event.clone(), timestamp)
            .await?
        {
            return Ok(true);
        }
        match event {
            pioneer_crud::CanonicalTurnEventPayload::ItemCompleted(notification) => {
                self.send_notification_to_thread_subscribers(
                    &notification.thread_id,
                    events::ITEM_COMPLETED,
                    &notification,
                )
                .await;
            }
            pioneer_crud::CanonicalTurnEventPayload::ItemUpdated(notification) => {
                self.send_notification_to_thread_subscribers(
                    &notification.thread_id,
                    events::ITEM_UPDATED,
                    &notification,
                )
                .await;
            }
            _ => anyhow::bail!("task anchor requires an item completion or update"),
        }
        Ok(false)
    }

    pub(super) async fn refresh_task_anchor_in_turn(
        &self,
        response: &TaskEventContext,
        thread_id: &str,
        turn_id: &str,
        run_id: Option<&str>,
    ) -> Result<bool> {
        self.refresh_task_anchor_in_turn_with_progress(response, thread_id, turn_id, run_id, None)
            .await
    }

    async fn refresh_task_anchor_in_turn_with_progress(
        &self,
        response: &TaskEventContext,
        thread_id: &str,
        turn_id: &str,
        run_id: Option<&str>,
        progress_preview: Option<String>,
    ) -> Result<bool> {
        let anchor = if run_id.is_some() {
            self.crud_store
                .get_task_run_anchor_context(
                    &response.task,
                    response.run.as_ref(),
                    response.run_trigger.as_ref(),
                )
                .await?
        } else {
            self.crud_store
                .get_task_creation_anchor_context(&response.task)
                .await?
        };
        let item_id = parent_task_anchor_item_id(response, run_id);
        let item = crate::task_tools::task_turn_item_from_context(
            &self.crud_store,
            &response.task,
            anchor.run.as_ref(),
            anchor.trigger.as_ref(),
            anchor.agent.as_ref(),
            item_id,
            progress_preview,
        )
        .await?;
        let Some(existing) = self
            .crud_store
            .get_turn_item(turn_id, item.id.as_str())
            .await?
        else {
            return Ok(false);
        };
        if matches!(existing, TurnItem::Task { item: existing_item } if existing_item == item) {
            return Ok(false);
        }
        let notification = ItemUpdatedNotification {
            workspace_id: response.task.workspace_id.clone(),
            thread_id: thread_id.to_owned(),
            turn_id: turn_id.to_owned(),
            item: TurnItem::Task { item },
        };
        let event_timestamp_secs = now_timestamp_secs();
        let deferred = self
            .persist_task_anchor_event(
                pioneer_crud::CanonicalTurnEventPayload::ItemUpdated(notification.clone()),
                event_timestamp_secs,
            )
            .await?;
        if !deferred {
            self.notify_semantic_timeline_item_changed(
                notification.workspace_id.as_str(),
                notification.thread_id.as_str(),
                notification.turn_id.as_str(),
                &notification.item,
                Some("completed"),
            )
            .await;
        }
        Ok(true)
    }

    async fn publish_parent_task_progress_snapshot(
        &self,
        response: &TaskEventContext,
        payload: &TaskEventPayload,
    ) -> Result<()> {
        let TaskEventPayload::Progress {
            task_id,
            run_id,
            message,
            ..
        } = payload
        else {
            return Ok(());
        };
        let Some((parent_thread_id, parent_turn_id)) =
            self.task_progress_parent_target(response, payload).await
        else {
            return Ok(());
        };
        let item_id = parent_task_anchor_item_id(response, run_id.as_deref());
        if !self
            .task_progress_target_has_anchor(parent_turn_id.as_str(), item_id.as_str())
            .await
        {
            debug!(
                task_id,
                parent_thread_id,
                parent_turn_id,
                "dropped task progress snapshot because target turn has no durable task anchor"
            );
            return Ok(());
        }
        let progress_preview = crate::task_tools::task_progress_preview(message);
        if progress_preview.is_some() {
            self.refresh_task_anchor_in_turn_with_progress(
                response,
                parent_thread_id.as_str(),
                parent_turn_id.as_str(),
                run_id.as_deref(),
                progress_preview,
            )
            .await?;
        }
        let published = self
            .agent_manager
            .publish_progress(
                parent_thread_id.as_str(),
                AgentProgressEvent::TaskProgress {
                    workspace_id: response.task.workspace_id.clone(),
                    thread_id: parent_thread_id.clone(),
                    turn_id: parent_turn_id.clone(),
                    item_id,
                    task_id: task_id.clone(),
                    run_id: run_id.clone(),
                    summary: message.clone(),
                },
            )
            .await;
        if !published {
            debug!(
                task_id,
                parent_thread_id,
                parent_turn_id,
                "dropped task progress snapshot because parent agent thread is not active"
            );
        }
        Ok(())
    }

    async fn flush_parent_task_progress_snapshot(
        &self,
        response: &TaskEventContext,
        payload: &TaskEventPayload,
    ) {
        let item_id = parent_task_anchor_item_id(response, payload.run_id());
        for (parent_thread_id, parent_turn_id) in
            self.task_progress_flush_targets(response, payload).await
        {
            if !self
                .task_progress_target_has_anchor(parent_turn_id.as_str(), item_id.as_str())
                .await
            {
                continue;
            }
            let _ = self
                .agent_manager
                .flush_progress_for_item(
                    parent_thread_id.as_str(),
                    response.task.workspace_id.as_str(),
                    parent_turn_id.as_str(),
                    item_id.as_str(),
                )
                .await;
        }
    }

    async fn task_timeline_changed_target(
        &self,
        response: &TaskEventContext,
        payload: &TaskEventPayload,
    ) -> Option<TaskTimelineChangedTarget> {
        let task = &response.task;
        let (parent_thread_id, parent_turn_id) = self
            .task_timeline_parent_target(response, payload)
            .await
            .or_else(|| {
                Some((
                    task.created_by_thread_id.clone()?,
                    task.created_by_turn_id.clone()?,
                ))
            })?;
        Some(TaskTimelineChangedTarget {
            workspace_id: task.workspace_id.clone(),
            thread_id: parent_thread_id,
            turn_id: parent_turn_id,
            run_id: payload.run_id().map(str::to_owned),
        })
    }

    async fn task_timeline_parent_target(
        &self,
        response: &TaskEventContext,
        payload: &TaskEventPayload,
    ) -> Option<(String, String)> {
        if let TaskEventPayload::ChildThreadLinked { lineage } = payload {
            return lineage
                .parent_turn_id
                .as_ref()
                .map(|turn_id| (lineage.parent_thread_id.clone(), turn_id.clone()));
        }
        if let TaskEventPayload::TaskThreadLineageCreated { lineage, .. } = payload {
            return lineage.created_by_turn_id.as_ref().map(|turn_id| {
                (
                    lineage
                        .created_by_thread_id
                        .clone()
                        .unwrap_or_else(|| lineage.parent_thread_id.clone()),
                    turn_id.clone(),
                )
            });
        }

        self.task_run_parent_target(response, payload.run_id()?)
            .await
    }

    async fn task_progress_parent_target(
        &self,
        response: &TaskEventContext,
        payload: &TaskEventPayload,
    ) -> Option<(String, String)> {
        match payload.run_id() {
            Some(run_id) => self.task_run_parent_target(response, run_id).await,
            None => Some((
                response.task.created_by_thread_id.clone()?,
                response.task.created_by_turn_id.clone()?,
            )),
        }
    }

    async fn task_progress_flush_targets(
        &self,
        response: &TaskEventContext,
        payload: &TaskEventPayload,
    ) -> Vec<(String, String)> {
        let mut targets = Vec::new();
        if let Some(run_id) = payload.run_id() {
            if let Some(target) = self.task_run_parent_target(response, run_id).await {
                targets.push(target);
            }
            return targets;
        }

        if let (Some(thread_id), Some(turn_id)) = (
            response.task.created_by_thread_id.clone(),
            response.task.created_by_turn_id.clone(),
        ) {
            targets.push((thread_id, turn_id));
        }

        // Task terminal events have no run_id. Only buffered snapshots can
        // produce a flush; empty historical targets were no-ops. Consult the
        // existing bounded coalescers instead of loading every historical run.
        for target in self
            .agent_manager
            .pending_progress_targets_for_item(
                response.task.workspace_id.as_str(),
                crate::task_tools::task_anchor_id(response.task.id.as_str()).as_str(),
            )
            .await
        {
            if !targets.contains(&target) {
                targets.push(target);
            }
        }

        targets
    }

    async fn task_run_parent_target(
        &self,
        response: &TaskEventContext,
        run_id: &str,
    ) -> Option<(String, String)> {
        // The occurrence Turn is the authoritative presentation address and is
        // committed before child launch. Resolve it directly so progress and
        // pre-child failures do not depend on child lineage.
        if let Ok(Some((thread_id, workspace_id))) = self.crud_store.get_turn_location(run_id).await
            && workspace_id == response.task.workspace_id
            && let Ok(Some((_, turn))) = self.crud_store.get_turn(thread_id.as_str(), run_id).await
            && turn.turn_kind == pioneer_protocol::TurnKind::TaskRun
        {
            return Some((thread_id, run_id.to_owned()));
        }
        if let Ok(Some(binding)) = self
            .crud_store
            .get_task_run_primary_thread_binding(run_id)
            .await
            && let Ok(Some(lineage)) = self
                .crud_store
                .get_task_thread_lineage(binding.thread_id.as_str())
                .await
            && let Some(parent_turn_id) = lineage.created_by_turn_id
        {
            let parent_thread_id = lineage
                .created_by_thread_id
                .unwrap_or(lineage.parent_thread_id);
            return Some((parent_thread_id, parent_turn_id));
        }

        let parent_thread_id = response.task.created_by_thread_id.clone()?;
        if task_run_uses_creation_anchor(response, run_id) {
            return Some((parent_thread_id, response.task.created_by_turn_id.clone()?));
        }
        Some((parent_thread_id, run_id.to_owned()))
    }

    async fn task_progress_target_has_anchor(&self, turn_id: &str, item_id: &str) -> bool {
        matches!(
            self.crud_store.get_turn_item(turn_id, item_id).await,
            Ok(Some(TurnItem::Task { .. }))
        )
    }

    #[cfg(test)]
    pub(super) async fn task_progress_parent_target_for_test(
        &self,
        _response: &pioneer_protocol::TaskGetResponse,
        payload: &TaskEventPayload,
    ) -> Option<(String, String)> {
        let response = self
            .crud_store
            .get_task_event_context(payload)
            .await
            .ok()
            .flatten()?;
        self.task_progress_parent_target(&response, payload).await
    }
}

impl MessageProcessor {
    pub(super) async fn mark_task_run_occurrence_turn_terminal(
        &self,
        run_id: &str,
    ) -> Result<TaskRunOccurrenceTerminalizationOutcome> {
        let outcome = self
            .crud_store
            .compare_and_materialize_task_run_occurrence_terminal(run_id, now_timestamp_secs())
            .await?;
        if outcome != TaskRunOccurrenceTerminalizationOutcome::Changed {
            return Ok(outcome);
        }

        // Commit is authoritative; fanout failure cannot retry a domain change.
        if self
            .notify_task_run_occurrence_terminal(run_id)
            .await
            .is_err()
        {
            warn!(
                cause = "notification",
                "TaskRun occurrence subscriber fanout failed after commit"
            );
        }
        Ok(outcome)
    }

    pub(super) async fn notify_task_run_occurrence_terminal(&self, run_id: &str) -> Result<()> {
        let Some((parent_thread_id, _)) = self.crud_store.get_turn_location(run_id).await? else {
            return Ok(());
        };
        let Some((workspace_id, turn)) =
            self.crud_store.get_turn(&parent_thread_id, run_id).await?
        else {
            return Ok(());
        };

        match turn.status {
            TurnStatus::Completed => {
                let notification = TurnCompletedNotification {
                    workspace_id,
                    thread_id: parent_thread_id.clone(),
                    turn,
                };
                self.send_notification_to_thread_subscribers(
                    parent_thread_id.as_str(),
                    events::TURN_COMPLETED,
                    &notification,
                )
                .await;
                self.notify_semantic_timeline_turn_state_changed(
                    notification.workspace_id.as_str(),
                    notification.thread_id.as_str(),
                    notification.turn.id.as_str(),
                )
                .await;
            }
            TurnStatus::Failed | TurnStatus::Interrupted => {
                let notification = TurnFailedNotification {
                    workspace_id,
                    thread_id: parent_thread_id.clone(),
                    turn,
                };
                self.send_notification_to_thread_subscribers(
                    parent_thread_id.as_str(),
                    events::TURN_FAILED,
                    &notification,
                )
                .await;
                self.notify_semantic_timeline_turn_state_changed(
                    notification.workspace_id.as_str(),
                    notification.thread_id.as_str(),
                    notification.turn.id.as_str(),
                )
                .await;
            }
            TurnStatus::Blocked => {
                let notification = TurnBlockedNotification {
                    workspace_id,
                    thread_id: parent_thread_id.clone(),
                    turn,
                    resume: None,
                };
                self.send_notification_to_thread_subscribers(
                    parent_thread_id.as_str(),
                    events::TURN_BLOCKED,
                    &notification,
                )
                .await;
                self.notify_semantic_timeline_turn_state_changed(
                    notification.workspace_id.as_str(),
                    notification.thread_id.as_str(),
                    notification.turn.id.as_str(),
                )
                .await;
            }
            TurnStatus::InProgress => warn!(
                cause = "changed_again",
                "TaskRun occurrence changed before subscriber fanout"
            ),
        }
        Ok(())
    }
}

async fn should_refresh_parent_task_anchor(
    store: &pioneer_crud::CrudStore,
    response: &TaskEventContext,
    payload: &TaskEventPayload,
) -> Result<bool> {
    if let Some(run_id) = payload.run_id() {
        return Ok(task_run_uses_creation_anchor(response, run_id));
    }

    Ok(match payload {
        TaskEventPayload::TaskScheduled { .. }
        | TaskEventPayload::TaskUpdated { .. }
        | TaskEventPayload::TaskPaused { .. }
        | TaskEventPayload::TaskResumed { .. }
        | TaskEventPayload::TaskDetached { .. }
        | TaskEventPayload::TaskCancelled { .. } => true,
        TaskEventPayload::TaskRescheduled { reason, .. } => matches!(
            reason,
            TaskRescheduleReason::UserRequested | TaskRescheduleReason::MissedFireSkipped
        ),
        TaskEventPayload::TaskCompleted { .. }
        | TaskEventPayload::TaskFailed { .. }
        | TaskEventPayload::TaskBlocked { .. } => {
            response.task.created_by_turn_id.is_some()
                && store
                    .latest_task_run_uses_creation_anchor(&response.task)
                    .await?
        }
        _ => false,
    })
}

fn task_run_uses_creation_anchor(response: &TaskEventContext, run_id: &str) -> bool {
    response.run_uses_creation_anchor(run_id)
}

fn parent_task_anchor_item_id(response: &TaskEventContext, run_id: Option<&str>) -> String {
    match run_id {
        Some(run_id) if !task_run_uses_creation_anchor(response, run_id) => {
            crate::task_tools::task_run_anchor_id(run_id)
        }
        _ => crate::task_tools::task_anchor_id(response.task.id.as_str()),
    }
}

async fn task_delivery_child_lineage(
    store: &std::sync::Arc<pioneer_crud::CrudStore>,
    run_id: &str,
) -> (Option<String>, Option<String>) {
    match store.get_task_run_child_anchor(run_id).await {
        Ok(anchor) => (anchor.child_thread_id, anchor.child_turn_id),
        Err(error) => {
            warn!(
                run_id,
                error = %format!("{error:#}"),
                "failed to load child lineage for task delivery notification"
            );
            (None, None)
        }
    }
}

fn task_event_changes_tree_activity(payload: &TaskEventPayload) -> bool {
    // Active-run state owns this projection. Pure TaskCompleted/Failed/Blocked/
    // Cancelled lifecycle mirrors do not change it; direct cancellation emits
    // a separate event for each changed run just like terminal orchestration.
    matches!(
        payload,
        TaskEventPayload::RunStarting { .. }
            | TaskEventPayload::RunStarted { .. }
            | TaskEventPayload::RunCompleted { .. }
            | TaskEventPayload::RunFailed { .. }
            | TaskEventPayload::RunBlocked { .. }
            | TaskEventPayload::RunCancelled { .. }
            | TaskEventPayload::RunCreated {
                run: pioneer_protocol::TaskRun {
                    status: pioneer_protocol::TaskRunStatus::Starting
                        | pioneer_protocol::TaskRunStatus::Running,
                    ..
                },
                ..
            }
            | TaskEventPayload::RunRetryScheduled {
                retry_run: pioneer_protocol::TaskRun {
                    status: pioneer_protocol::TaskRunStatus::Starting
                        | pioneer_protocol::TaskRunStatus::Running,
                    ..
                },
                ..
            }
            | TaskEventPayload::DepthLimitExceeded {
                run_id: Some(_),
                ..
            }
            | TaskEventPayload::TaskRunEnteredReview { .. }
            | TaskEventPayload::TaskRevisionRequested { .. }
            | TaskEventPayload::TaskThreadLineageCreated { .. }
            | TaskEventPayload::ChildThreadLinked { .. }
            | TaskEventPayload::TaskRecovered { .. }
    )
}

#[cfg(test)]
mod task_child_failure_tests {
    use super::*;
    use pioneer_tasks::{TaskStartCause, TaskStartFailure, TaskStartStage};

    #[test]
    fn task_activity_invalidates_on_execution_changes_but_not_progress_or_future_work() {
        for payload in [
            TaskEventPayload::RunStarting {
                task_id: "t".into(),
                run_id: "r".into(),
                claimed_at: 1,
            },
            TaskEventPayload::RunStarted {
                task_id: "t".into(),
                run_id: "r".into(),
                started_at: 1,
            },
            TaskEventPayload::RunCompleted {
                task_id: "t".into(),
                run_id: "r".into(),
                result: None,
                completed_at: 1,
            },
            TaskEventPayload::RunFailed {
                task_id: "t".into(),
                run_id: "r".into(),
                error: None,
                completed_at: 1,
            },
            TaskEventPayload::RunBlocked {
                task_id: "t".into(),
                run_id: "r".into(),
                error: None,
                blocked_at: 1,
            },
            TaskEventPayload::RunCancelled {
                task_id: "t".into(),
                run_id: "r".into(),
                reason: None,
                cancelled_at: 1,
            },
            TaskEventPayload::DepthLimitExceeded {
                task_id: "t".into(),
                run_id: Some("r".into()),
                depth: 10,
                max_depth: 9,
            },
            TaskEventPayload::TaskRunEnteredReview {
                task_id: "t".into(),
                run_id: "r".into(),
                candidate_id: "c".into(),
                entered_at: 1,
            },
        ] {
            assert!(task_event_changes_tree_activity(&payload));
        }
        for payload in [
            TaskEventPayload::Progress {
                task_id: "t".into(),
                run_id: Some("r".into()),
                message: "delta".into(),
                details: None,
            },
            TaskEventPayload::TaskQueued {
                task_id: "t".into(),
                run_id: Some("r".into()),
            },
            TaskEventPayload::DepthLimitExceeded {
                task_id: "t".into(),
                run_id: None,
                depth: 10,
                max_depth: 9,
            },
            TaskEventPayload::TaskScheduled {
                task_id: "t".into(),
                trigger_id: "future".into(),
                next_fire_at: Some(i64::MAX),
            },
        ] {
            assert!(!task_event_changes_tree_activity(&payload));
        }
    }

    #[test]
    fn aggregate_owns_only_safe_reported_descriptors_and_preserves_independent_retry_input() {
        let (_, events) = crate::public_error::test_support::capture_events(|| {
            let mut batch = TaskChildReconciliationFailures::default();
            // A typed expected refusal cannot be reclassified from the Context.
            batch.push(
                "PRIVATE_THREAD",
                "PRIVATE_TURN",
                anyhow::Error::new(
                    TaskStartFailure::new(TaskStartStage::CliAdmission, TaskStartCause::Policy)
                        .with_correlation_id("existing-correlation".to_owned()),
                )
                .context("PRIVATE_SQL_PATH_HISTORY_SECRET PostgreSQL connection failed"),
            );
            assert!(!batch.retry_transient_storage_access());
            let display = format!("{batch}");
            let debug = format!("{batch:?}");
            assert!(!display.contains("PRIVATE_"));
            assert!(!debug.contains("PRIVATE_"));
            assert!(std::error::Error::source(&batch).is_none());
            assert_eq!(
                batch.reported[0].correlation_id.as_deref(),
                Some("existing-correlation")
            );
            batch.report_worker_failure();
            // The independent legacy storage failure still drives its former
            // predicate and retains a separate worker ERROR in a mixed batch.
            batch.push(
                "independent-thread",
                "independent-turn",
                anyhow::Error::new(sea_orm::DbErr::ConnectionAcquire(
                    sea_orm::ConnAcquireErr::Timeout,
                )),
            );
            assert!(batch.retry_transient_storage_access());
            batch.report_worker_failure();
        });
        assert_eq!(
            events.len(),
            1,
            "only the independent failure creates ERROR"
        );
        assert!(!serde_json::to_string(&events).unwrap().contains("PRIVATE_"));
    }
}
