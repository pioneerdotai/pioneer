use crate::message::{MessageProcessor, now_timestamp_secs};
use async_trait::async_trait;
use pioneer_agent::{
    PendingAttachedTask, ReviewRequiredTaskObservation, TaskFinalizationSnapshot,
    TaskToolMaterialization, TaskToolProvider, TaskTurnContext, TerminalTaskObservation,
};
use pioneer_crud::CrudStore;
use pioneer_crud::LinkedTaskReference;
#[cfg(test)]
use pioneer_protocol::PrincipalKind;
use pioneer_protocol::linked_tasks::AttachedObservation;
use pioneer_protocol::{
    AgentControlTaskToolInput, AgentModelToolName, AgentReviewDecision, AgentReviewTaskToolInput,
    AgentScheduleTaskToolInput, AgentTaskControl, AgentTaskToolInput, AgentToolCapability,
    AgentToolLaunchSelection, AgentToolProfileChoice, ItemCompletedNotification,
    ItemUpdatedNotification, PublicTaskReviewContent, Task, TaskAcceptParams, TaskAcceptResponse,
    TaskAgentContextPolicy, TaskAgentInput, TaskAgentPrompt, TaskAgentResultContract,
    TaskAgentSpec, TaskAgentSpecInput, TaskAttachmentMode, TaskCancelParams, TaskCancelScope,
    TaskCompletionBehavior, TaskCreateParams, TaskCreateResponse, TaskDeliveryMode,
    TaskDeliveryPolicy, TaskDependencyTriggerPolicy, TaskDetachParams, TaskError, TaskExecutorKind,
    TaskExternalTriggerFilter, TaskFinishParams, TaskGetParams, TaskGetResponse,
    TaskLifecyclePolicy, TaskListParams, TaskManualActor, TaskMetadata, TaskOwnerKind,
    TaskParentTerminalAction, TaskPauseParams, TaskRescheduleParams, TaskResult,
    TaskResultCandidateStatus, TaskResultReviewerKind, TaskResumeParams, TaskRetryPolicy,
    TaskReviseParams, TaskReviseResponse, TaskRun, TaskRunStatus, TaskRunThreadBindingKind,
    TaskStatus, TaskTimeoutPolicy, TaskTrigger, TaskTriggerCatchUpPolicy, TaskTriggerInput,
    TaskTriggerKind, TaskTriggerSpec, TaskTurnItem, TaskUpdateParams, TaskUpdateResponse,
    TaskWaitMode, TaskWaitParams, ToolCallStatus, ToolStoragePayload, TurnItem,
};
use pioneer_tools::{
    ConfiguredToolSpec, ExecutionClass, FunctionToolOutput, PayloadKind, ToolError,
    ToolExtensionBundle, ToolHandler, ToolIdempotencyMode, ToolInvocation, ToolOutput, ToolPayload,
    ToolRecoveryMetadata, ToolRetryClass, ToolSpec, dynamic_unknown_output_policy,
    normalize_tool_arguments_from_schema,
};
use schemars::{JsonSchema, schema_for};
use serde::{Deserialize, Serialize};
use serde_json::{Value as JsonValue, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Weak};
use tokio::sync::{Mutex, OwnedMutexGuard};
use tokio::task::JoinHandle;

mod resources;
use resources::{TaskCapabilityQuery, TaskLaunchInput};
const TASK_CAPABILITIES_TOOL: &str = "task_capabilities_list";
pub(crate) mod workflows;

const TASK_CREATE_TOOL: &str = "task_create";
const TASK_WAIT_TOOL: &str = "task_wait";
const TASK_ACCEPT_TOOL: &str = "task_accept";
const TASK_REVISE_TOOL: &str = "task_revise";
const TASK_CANCEL_TOOL: &str = "task_cancel";
const TASK_FINISH_TOOL: &str = "task_finish";
const TASK_UPDATE_TOOL: &str = "task_update";
const TASK_DETACH_TOOL: &str = "task_detach";
const TASK_LIST_TOOL: &str = "task_list";
const TASK_GET_TOOL: &str = "task_get";
const TASK_RESULT_TOOL: &str = "task_result";
const TASK_RUN_NOW_TOOL: &str = "task_run_now";
const TASK_RESCHEDULE_TOOL: &str = "task_reschedule";
const TASK_PAUSE_TOOL: &str = "task_pause";
const TASK_RESUME_TOOL: &str = "task_resume";
const DEFAULT_ROOT_MAX_DEPTH: i64 = 3;
const DEFAULT_TASK_LIST_LIMIT: u32 = 20;
const MAX_TASK_OBSERVATION_TARGETS: usize = 64;

type TaskToolFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

// Task tool handlers compose large protocol and CRUD futures; this is the explicit heap boundary.
fn task_tool_future<'a, F, T>(future: F) -> TaskToolFuture<'a, T>
where
    F: Future<Output = T> + Send + 'a,
{
    Box::pin(future)
}

struct AbortOnDropJoinHandle<T> {
    handle: Option<JoinHandle<T>>,
}

impl<T> AbortOnDropJoinHandle<T> {
    fn new(handle: JoinHandle<T>) -> Self {
        Self {
            handle: Some(handle),
        }
    }

    async fn join(mut self) -> Result<T, tokio::task::JoinError> {
        let result = self
            .handle
            .as_mut()
            .expect("join handle should be present")
            .await;
        self.handle = None;
        result
    }
}

impl<T> Drop for AbortOnDropJoinHandle<T> {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take()
            && !handle.is_finished()
        {
            handle.abort();
        }
    }
}

// Service calls from agent tool execution can otherwise inherit a very deep poll stack.
async fn task_tool_fresh_task<F, T>(future: F) -> Result<T, tokio::task::JoinError>
where
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    AbortOnDropJoinHandle::new(tokio::spawn(future))
        .join()
        .await
}

#[derive(Clone)]
pub(crate) struct GatewayTaskToolProvider {
    processor: Weak<MessageProcessor>,
    cli_replay: bool,
}

impl GatewayTaskToolProvider {
    pub(crate) fn new(processor: Weak<MessageProcessor>) -> Self {
        Self {
            processor,
            cli_replay: false,
        }
    }

    pub(crate) fn for_cli(processor: Weak<MessageProcessor>) -> Self {
        Self {
            processor,
            cli_replay: true,
        }
    }

    fn processor(&self) -> Result<Arc<MessageProcessor>, String> {
        self.processor
            .upgrade()
            .ok_or_else(|| "message processor is no longer available".to_owned())
    }
}

impl GatewayTaskToolProvider {
    // Only the internal CLI catalog keeps infrastructure failures typed. The
    // public TaskToolProvider contract and handler diagnostics remain unchanged.
    pub(crate) async fn materialize_cli_task_tools(
        &self,
        context: TaskTurnContext,
    ) -> anyhow::Result<TaskToolMaterialization> {
        let processor = self.processor().map_err(anyhow::Error::msg)?;
        #[cfg(test)]
        processor
            .wait_at_completed_history_preparation_barrier(
                "__cli_agent_catalog_before_task_proof__",
            )
            .await;
        let Some(authorization) = resolve_task_tool_action_scope_proof(
            processor.as_ref(),
            &context,
            crate::authorization::ResourceAction::AgentTurnStart,
        )
        .await?
        else {
            return Ok(TaskToolMaterialization::default());
        };
        let can_create = authorization
            .authorize_root_action_proof(
                processor.crud_store.as_ref(),
                crate::authorization::ResourceAction::TaskCreate,
            )
            .await?;
        self.materialize_admitted_task_tools(processor, context, authorization, can_create)
            .await
            .map_err(anyhow::Error::msg)
    }

    async fn materialize_admitted_task_tools(
        &self,
        processor: Arc<MessageProcessor>,
        context: TaskTurnContext,
        authorization: TaskToolAuthorizationScope,
        can_create: bool,
    ) -> Result<TaskToolMaterialization, String> {
        let agent_capabilities = processor
            .agent_action_binding(context.turn_id.as_str())
            .await
            .map(|binding| binding.capabilities);
        let mutation_cache = if self.cli_replay {
            processor.cli_task_mutation_cache(&context.turn_id).await
        } else {
            Arc::new(TaskToolMutationCache::default())
        };
        let handler = Arc::new(TaskToolHandler {
            processor,
            context,
            mutation_cache,
            cli_replay: self.cli_replay,
        });
        let mut bundle = ToolExtensionBundle::default();
        for configured in task_tool_specs() {
            let name = configured.spec.name.clone();
            if !authorization
                .granted_actions
                .contains(&task_tool_resource_action(&name).map_err(|error| error.to_string())?)
            {
                continue;
            }
            if matches!(name.as_str(), TASK_CREATE_TOOL | TASK_CAPABILITIES_TOOL) && !can_create {
                continue;
            }
            if let Some(capabilities) = agent_capabilities.as_ref()
                && !agent_bound_task_tool_visible(name.as_str(), capabilities)
            {
                continue;
            }
            bundle.specs.push(configured);
            bundle.handlers.push((name, handler.clone()));
        }
        let workflows = workflows::bundle(
            &handler.processor,
            &handler.context,
            &authorization,
            agent_capabilities.as_ref(),
            can_create,
        );
        let mut bundles = vec![bundle];
        if !workflows.specs.is_empty() {
            bundles.push(workflows);
        }
        Ok(TaskToolMaterialization {
            bundles,
            diagnostics: Vec::new(),
        })
    }
}

#[async_trait]
impl TaskToolProvider for GatewayTaskToolProvider {
    fn terminal_cleanup_runtime_contract(&self) -> &'static str {
        "pioneer.gateway.attached-task-cleanup.v1"
    }

    async fn materialize_task_tools(
        &self,
        context: TaskTurnContext,
    ) -> Result<TaskToolMaterialization, String> {
        let processor = self.processor()?;
        let Some(authorization) =
            resolve_task_tool_authorization_scope(processor.as_ref(), &context)
                .await
                .map_err(|error| error.to_string())?
        else {
            return Ok(TaskToolMaterialization::default());
        };
        let can_create = authorization
            .authorize_root_action(
                processor.crud_store.as_ref(),
                crate::authorization::ResourceAction::TaskCreate,
            )
            .await
            .is_ok();
        self.materialize_admitted_task_tools(processor, context, authorization, can_create)
            .await
    }

    async fn attached_parent_input(
        &self,
        context: TaskTurnContext,
    ) -> Result<Vec<(String, String)>, String> {
        let p = self.processor()?;
        let rows = p
            .crud_store
            .list_turn_items_by_type(&context.turn_id, "user_message")
            .await
            .map_err(|e| e.to_string())?;
        Ok(rows
            .into_iter()
            .filter_map(|item| match item {
                pioneer_protocol::TurnItem::UserMessage { id, text, .. }
                    if id.starts_with("steer_") =>
                {
                    Some((id, text))
                }
                _ => None,
            })
            .collect())
    }

    async fn attached_task_finalization_snapshot(
        &self,
        context: TaskTurnContext,
    ) -> Result<TaskFinalizationSnapshot, String> {
        let processor = self.processor()?;
        let authorization = resolve_task_tool_authorization_scope(processor.as_ref(), &context)
            .await
            .map_err(|error| error.to_string())?;

        // Fence the logical Task Service snapshot with the canonical durable
        // aggregate revision. The wait snapshot currently spans several
        // repository reads, so matching revisions before and after it provide
        // an optimistic seqlock and reject a child transition between reads.
        let revision_before = processor
            .crud_store
            .task_finalization_revision(context.thread_id.as_str(), context.turn_id.as_str())
            .await
            .map_err(|error| format!("{error:#}"))?;

        // Resolve creator identity in SQL before any limit, then ask Task
        // Service for one zero-timeout wait snapshot rather than three
        // independently changing queries.
        let tasks = authorized_attached_tasks(&processor, &context, authorization.as_ref()).await?;
        let mut task_ids = tasks.into_iter().map(|task| task.id).collect::<Vec<_>>();
        task_ids.sort();
        task_ids.dedup();

        let links = authorized_attached_links(&processor, &context, authorization.as_ref()).await?;
        if task_ids.len() + links.len() != revision_before.attached_task_count {
            return Err(
                "attached-task aggregate changed while resolving creator identity".to_owned(),
            );
        }
        if task_ids.is_empty() {
            let revision_after = processor
                .crud_store
                .task_finalization_revision(context.thread_id.as_str(), context.turn_id.as_str())
                .await
                .map_err(|error| format!("{error:#}"))?;
            if revision_after != revision_before {
                return Err(format!(
                    "attached-task aggregate changed during empty finalization snapshot: before `{}`, after `{}`",
                    revision_before.token, revision_after.token
                ));
            }
            let mut snapshot = TaskFinalizationSnapshot {
                revision: revision_after.token,
                ..Default::default()
            };
            add_linked_outcomes(&mut snapshot, &links)?;
            return Ok(snapshot);
        }

        let expected_task_ids = task_ids.clone();
        let task_service = processor.task_runtime.service();
        let wait_state = task_tool_fresh_task(async move {
            task_service
                .get_wait_state_snapshot(TaskWaitParams {
                    task_ids,
                    run_ids: Vec::new(),
                    timeout_ms: Some(0),
                    mode: TaskWaitMode::AllTerminalOrReviewRequired,
                    return_completed: true,
                    return_pending: true,
                })
                .await
        })
        .await
        .map_err(|error| format!("task finalization snapshot task failed: {error}"))?
        .map_err(|error| format!("{error:#}"))?;

        let mut observed_task_ids = wait_state
            .pending
            .iter()
            .map(|item| item.task.id.clone())
            .chain(
                wait_state
                    .review_required
                    .iter()
                    .map(|item| item.item.task.id.clone()),
            )
            .chain(wait_state.completed.iter().map(|item| item.task.id.clone()))
            .chain(wait_state.failed.iter().map(|item| item.task.id.clone()))
            .chain(wait_state.blocked.iter().map(|item| item.task.id.clone()))
            .chain(wait_state.cancelled.iter().map(|item| item.task.id.clone()))
            .collect::<Vec<_>>();
        observed_task_ids.sort();
        observed_task_ids.dedup();
        if observed_task_ids != expected_task_ids {
            return Err(format!(
                "Task Service returned an incomplete finalization partition: expected {expected_task_ids:?}, observed {observed_task_ids:?}"
            ));
        }

        let mut accepted_candidates = BTreeMap::new();
        for item in &wait_state.completed {
            if let Some(run) = &item.run {
                if let Some(candidate) = processor
                    .crud_store
                    .get_accepted_task_result_candidate(&run.id)
                    .await
                    .map_err(|error| format!("{error:#}"))?
                {
                    if candidate.task_id == item.task.id && candidate.run_id == run.id {
                        accepted_candidates.insert(
                            item.task.id.clone(),
                            (candidate.id, candidate.result.and_then(|v| v.summary)),
                        );
                    }
                }
            }
        }

        let revision_after = processor
            .crud_store
            .task_finalization_revision(context.thread_id.as_str(), context.turn_id.as_str())
            .await
            .map_err(|error| format!("{error:#}"))?;
        if revision_after != revision_before {
            return Err(format!(
                "attached-task aggregate changed during finalization snapshot: before `{}`, after `{}`",
                revision_before.token, revision_after.token
            ));
        }

        let pending = wait_state
            .pending
            .iter()
            .map(|item| PendingAttachedTask {
                task_id: item.task.id.clone(),
                run_id: item.run.as_ref().map(|run| run.id.clone()),
                title: item.task.title.clone(),
                status: task_status_label(item.task.status),
            })
            .collect::<Vec<_>>();
        let mut review_required = wait_state
            .review_required
            .iter()
            .map(review_required_task_observation)
            .collect::<Vec<_>>();
        review_required.sort_by(|left, right| {
            left.task_id
                .cmp(&right.task_id)
                .then_with(|| left.run_id.cmp(&right.run_id))
                .then_with(|| left.candidate_id.cmp(&right.candidate_id))
        });

        let terminal_items = wait_state
            .completed
            .iter()
            .chain(wait_state.failed.iter())
            .chain(wait_state.blocked.iter())
            .chain(wait_state.cancelled.iter())
            .collect::<Vec<_>>();
        let terminal = terminal_items
            .iter()
            .map(|item| {
                let run = item.run.as_ref();
                TerminalTaskObservation {
                    task_id: item.task.id.clone(),
                    task_revision: item.task.revision,
                    accepted_candidate_id: accepted_candidates
                        .get(&item.task.id)
                        .map(|v| v.0.clone()),
                    run_id: run.map(|run| run.id.clone()),
                    title: item.task.title.clone(),
                    status: task_status_label(item.task.status),
                    summary: accepted_candidates
                        .get(&item.task.id)
                        .and_then(|v| v.1.clone())
                        .or_else(|| {
                            run.and_then(|run| run.result.as_ref())
                                .and_then(|result| result.summary.clone())
                        })
                        .or_else(|| {
                            item.task
                                .result
                                .as_ref()
                                .and_then(|result| result.summary.clone())
                        }),
                    error_message: run
                        .and_then(|run| run.error.as_ref())
                        .map(|error| {
                            error
                                .recovery_public_message()
                                .unwrap_or_else(|| error.message.clone())
                        })
                        .or_else(|| {
                            item.task.error.as_ref().map(|error| {
                                error
                                    .recovery_public_message()
                                    .unwrap_or_else(|| error.message.clone())
                            })
                        }),
                    child_thread_id: item.child_thread_id.clone(),
                    child_turn_id: item.child_turn_id.clone(),
                }
            })
            .collect::<Vec<_>>();

        let mut snapshot = TaskFinalizationSnapshot {
            revision: revision_after.token,
            pending,
            review_required,
            terminal,
        };
        add_linked_outcomes(&mut snapshot, &links)?;
        Ok(snapshot)
    }

    async fn wait_for_attached_task_finalization_snapshot(
        &self,
        context: TaskTurnContext,
        timeout_ms: u64,
    ) -> Result<TaskFinalizationSnapshot, String> {
        let processor = self.processor()?;
        let authorization = resolve_task_tool_authorization_scope(processor.as_ref(), &context)
            .await
            .map_err(|error| error.to_string())?;
        let tasks = authorized_attached_tasks(&processor, &context, authorization.as_ref()).await?;
        let mut task_ids = tasks.into_iter().map(|task| task.id).collect::<Vec<_>>();
        task_ids.sort();
        task_ids.dedup();

        let changes = processor.linked_task_changes(&context.turn_id);
        let links = authorized_attached_links(&processor, &context, authorization.as_ref())
            .await?
            .into_iter()
            .filter(|r| !r.revoked && r.observation.is_some())
            .collect::<Vec<_>>();
        if timeout_ms > 0 && (!task_ids.is_empty() || !links.is_empty()) {
            let authorization =
                authorization.ok_or_else(|| task_tool_authorization_error().to_string())?;
            processor
                .task_runtime
                .service()
                .wait_tasks_with_links(
                    authorization.wait_context(None),
                    TaskWaitParams {
                        task_ids,
                        run_ids: Vec::new(),
                        timeout_ms: Some(timeout_ms),
                        mode: TaskWaitMode::AllTerminalOrReviewRequired,
                        return_completed: true,
                        return_pending: true,
                    },
                    &links,
                    Some(changes),
                )
                .await
                .map_err(|error| format!("{error:#}"))?;
        }

        self.attached_task_finalization_snapshot(context).await
    }

    async fn pending_attached_tasks(
        &self,
        context: TaskTurnContext,
    ) -> Result<Vec<PendingAttachedTask>, String> {
        Ok(self
            .attached_task_finalization_snapshot(context)
            .await?
            .pending)
    }

    async fn review_required_attached_task_observations(
        &self,
        context: TaskTurnContext,
    ) -> Result<Vec<ReviewRequiredTaskObservation>, String> {
        Ok(self
            .attached_task_finalization_snapshot(context)
            .await?
            .review_required)
    }

    async fn terminal_attached_task_observations(
        &self,
        context: TaskTurnContext,
    ) -> Result<Vec<TerminalTaskObservation>, String> {
        let processor = self.processor()?;
        let observed = observed_terminal_task_outcomes(&processor, &context)
            .await
            .map_err(|e| e.to_string())?;
        Ok(self
            .attached_task_finalization_snapshot(context)
            .await?
            .terminal
            .into_iter()
            .filter(|o| !o.was_observed(&observed))
            .collect())
    }

    async fn cleanup_attached_tasks(
        &self,
        context: TaskTurnContext,
        reason: String,
    ) -> Result<(), String> {
        let processor = self.processor()?;
        processor
            .cancel_linked_children(&context.thread_id, &context.turn_id)
            .await
            .map_err(|e| e.to_string())?;
        let tasks = attached_tasks_for_turn(&processor, &context)
            .await
            .map_err(|error| format!("{error:#}"))?;
        for task in tasks {
            if task.status.is_terminal() {
                continue;
            }
            processor
                .task_runtime
                .service()
                .cancel_task(
                    pioneer_tasks::TaskMutationContext::default(),
                    TaskCancelParams {
                        task_id: task.id,
                        reason: Some(reason.clone()),
                        scope: pioneer_protocol::TaskCancelScope::AttachedSubtree,
                    },
                )
                .await
                .map_err(|error| format!("{error:#}"))?;
        }
        Ok(())
    }

    async fn cleanup_attached_tasks_idempotent(
        &self,
        _effect_id: &str,
        context: TaskTurnContext,
        reason: String,
    ) -> Result<(), String> {
        // Cancellation is reconciled from authoritative task state on every
        // attempt. Terminal children are skipped and cancel_task itself owns
        // the task revision fence, so replay after an unknown outbox ACK is a
        // logical no-op rather than a second cancellation transition.
        self.cleanup_attached_tasks(context, reason).await
    }
}

pub(crate) fn agent_bound_task_tool_visible(
    name: &str,
    capabilities: &BTreeSet<AgentToolCapability>,
) -> bool {
    match name {
        TASK_CREATE_TOOL | TASK_CAPABILITIES_TOOL => {
            capabilities.contains(&AgentToolCapability::TaskCreate)
                || capabilities.contains(&AgentToolCapability::TaskSchedule)
        }
        TASK_WAIT_TOOL | TASK_GET_TOOL | TASK_LIST_TOOL => {
            capabilities.contains(&AgentToolCapability::TaskObserve)
                || capabilities.contains(&AgentToolCapability::ResultRead)
        }
        TASK_RESULT_TOOL => capabilities.contains(&AgentToolCapability::ResultRead),
        TASK_ACCEPT_TOOL | TASK_REVISE_TOOL => {
            capabilities.contains(&AgentToolCapability::TaskReview)
        }
        TASK_CANCEL_TOOL | TASK_FINISH_TOOL | TASK_DETACH_TOOL | TASK_RESUME_TOOL
        | TASK_UPDATE_TOOL | TASK_RUN_NOW_TOOL | TASK_RESCHEDULE_TOOL | TASK_PAUSE_TOOL => {
            capabilities.contains(&AgentToolCapability::TaskControl)
        }
        _ => false,
    }
}

#[derive(Clone)]
struct TaskToolHandler {
    cli_replay: bool,
    processor: Arc<MessageProcessor>,
    context: TaskTurnContext,
    mutation_cache: Arc<TaskToolMutationCache>,
}

#[derive(Clone)]
struct TaskToolAuthorizationScope {
    granted_actions: BTreeSet<crate::authorization::ResourceAction>,
    principal: crate::auth::AuthenticatedSessionPrincipal,
    workspace_id: String,
    root_thread_id: String,
}

struct TaskToolObservationAdmission {
    budget: pioneer_protocol::TaskResourceBudget,
    _permit: crate::authorization::ObservationAdmissionPermit,
}

impl TaskToolAuthorizationScope {
    async fn acquire_observation_page(
        &self,
        processor: &MessageProcessor,
    ) -> Result<TaskToolObservationAdmission, ToolError> {
        let policy = crate::authorization::AuthorizationService::new();
        let role_key = policy
            .resolved_role_key(self.principal.kind, self.principal.role_key.as_ref())
            .ok_or_else(task_tool_authorization_error)?;
        let observation_policy = policy
            .observation_resource_policy(self.principal.kind, self.principal.role_key.as_ref())
            .ok_or_else(task_tool_authorization_error)?;
        let budget = policy
            .task_resource_budget(self.principal.kind, self.principal.role_key.as_ref())
            .ok_or_else(task_tool_authorization_error)?;
        let permit = processor
            .observation_governor()
            .acquire_page(
                self.principal.principal_id.as_str(),
                role_key,
                self.workspace_id.as_str(),
                observation_policy,
            )
            .await
            .map_err(|_| task_tool_authorization_error())?;
        Ok(TaskToolObservationAdmission {
            budget,
            _permit: permit,
        })
    }

    async fn authorize_root_action(
        &self,
        store: &CrudStore,
        action: crate::authorization::ResourceAction,
    ) -> Result<(), ToolError> {
        match self.authorize_root_action_proof(store, action).await {
            Ok(true) => Ok(()),
            Ok(false) | Err(_) => Err(task_tool_authorization_error()),
        }
    }

    async fn authorize_root_action_proof(
        &self,
        store: &CrudStore,
        action: crate::authorization::ResourceAction,
    ) -> anyhow::Result<bool> {
        if !self.granted_actions.contains(&action) {
            return Ok(false);
        }
        let principal = &self.principal;
        let workspace_id = &self.workspace_id;
        let root_thread_id = &self.root_thread_id;
        let action_gate = crate::authorization::AuthorizationService::new().authorize_action(
            principal.kind,
            principal.role_key.as_ref(),
            action,
        );
        match crate::authorization::AuthorizationResolver::new(store.clone())
            .authorize_thread(
                principal,
                &action_gate,
                action,
                root_thread_id.as_str(),
                Some(workspace_id.as_str()),
            )
            .await
        {
            Ok(crate::authorization::ProofResolution::Authorized(proof)) => {
                crate::authorization::record_task_tool_decision(action, proof.decision());
                Ok(true)
            }
            Ok(crate::authorization::ProofResolution::Denied(decision)) => {
                crate::authorization::record_task_tool_decision(action, &decision);
                Ok(false)
            }
            Err(error) => {
                crate::authorization::record_authorization_unavailable(
                    action.safe_name(),
                    "thread",
                    "tool",
                );
                Err(error)
            }
        }
    }

    async fn authorize_execution_intent(
        &self,
        processor: &MessageProcessor,
        params: &TaskCreateParams,
        profile: Option<&pioneer_protocol::AgentExecutionProfileProjection>,
    ) -> Result<Option<pioneer_tasks::TaskExecutionAdmissionSeed>, ToolError> {
        let principal = &self.principal;
        let workspace_id = &self.workspace_id;
        let root_thread_id = &self.root_thread_id;
        if params.executor_kind != pioneer_protocol::TaskExecutorKind::Agent {
            return Ok(None);
        }
        let thread = processor
            .crud_store
            .get_thread_by_id(root_thread_id.as_str())
            .await
            .map_err(|_| task_tool_authorization_error())?
            .filter(|thread| thread.workspace_id == *workspace_id)
            .ok_or_else(task_tool_authorization_error)?;
        let mut request = crate::authorization::ExecutionAdmissionRequest::for_task(
            params,
            root_thread_id,
            thread.model_provider.as_str(),
            thread.model.as_str(),
            None,
        )
        .map_err(|_| task_tool_authorization_error())?;
        if let Some(launch) = params.launch.as_ref() {
            request.capabilities = processor
                .normalize_task_launch_capabilities(workspace_id.as_str(), &launch.execution)
                .await
                .map_err(|_| task_tool_authorization_error())?
                .execution;
        }
        if let Some(profile) = profile {
            request.provider = profile.provider_id.clone();
            request.model = profile.model_id.clone();
            request.execution_backend =
                crate::message::agent_action_tools::execution_backend_for_profile(
                    processor, profile,
                )?;
        }
        if !matches!(
            request.execution_backend,
            Some(pioneer_protocol::AgentExecutionBackend::CLIAgentRuntime { .. })
                | Some(pioneer_protocol::AgentExecutionBackend::ACPAgentRuntime { .. })
        ) {
            request.provider_authority_fingerprint = Some(
                processor
                    .provider_registry()
                    .authority_fingerprint_for_workspace(
                        workspace_id.as_str(),
                        request.provider.as_str(),
                    )
                    .map_err(|_| task_tool_authorization_error())?
                    .as_str()
                    .to_owned(),
            );
        }
        let revision = processor
            .current_authorization_revision()
            .await
            .map_err(|_| task_tool_authorization_error())?;
        let requested_permission_cap = params
            .agent_spec
            .as_ref()
            .and_then(|spec| spec.permission_cap.as_ref());
        let mut context = crate::authorization::ExecutionAdmissionService::new(
            processor.crud_store.as_ref().clone(),
        )
        .admit_context(principal, revision, &request, requested_permission_cap)
        .await
        .map_err(|_| task_tool_authorization_error())?;
        context.constrain_thread_creation_grants(&self.granted_actions);
        Ok(Some(pioneer_tasks::TaskExecutionAdmissionSeed {
            workspace_id: context.workspace_id().to_owned(),
            root_thread_id: context.root_thread_id().to_owned(),
            initiating_principal_id: context.initiating_principal_id().to_string(),
            authorization_context_json: context
                .to_persisted_json()
                .map_err(|_| task_tool_authorization_error())?,
            role_key: context.role_key().to_owned(),
            policy_fingerprint: context.policy_fingerprint().to_owned(),
            execution_resources: crate::authorization::AuthorizationService::new()
                .execution_resource_policy(principal.kind, principal.role_key.as_ref())
                .ok_or_else(task_tool_authorization_error)?,
            task_resources: crate::authorization::AuthorizationService::new()
                .task_resource_budget(principal.kind, principal.role_key.as_ref())
                .ok_or_else(task_tool_authorization_error)?,
        }))
    }

    fn task_root_access_filter(&self) -> Option<pioneer_crud::TaskRootAccessFilter> {
        Some(pioneer_crud::TaskRootAccessFilter::Collaboration {
            allowed_root_thread_ids: vec![self.root_thread_id.clone()],
        })
    }

    fn mutation_context(
        &self,
        turn_context: &TaskTurnContext,
    ) -> pioneer_tasks::TaskMutationContext {
        let mut context =
            pioneer_tasks::TaskMutationContext::user(self.principal.principal_id.to_string());
        context.thread_id = Some(turn_context.thread_id.clone());
        context.turn_id = Some(turn_context.turn_id.clone());
        context
    }

    fn wait_context(
        &self,
        confirmed_activity: Option<pioneer_tasks::TaskWaitActivityObserver>,
    ) -> pioneer_tasks::TaskWaitContext {
        pioneer_tasks::TaskWaitContext {
            actor_id: Some(self.principal.principal_id.to_string()),
            task_resource_budget: crate::authorization::AuthorizationService::new()
                .task_resource_budget(self.principal.kind, self.principal.role_key.as_ref()),
            confirmed_activity,
        }
    }

    fn constrain_create_params(&self, params: &mut TaskCreateParams) {
        params.workspace_id = self.workspace_id.clone();
        // Task ownership scopes access and delivery. The durable creator is
        // recorded independently in TaskActorContract by the create context.
        params.owner_kind = TaskOwnerKind::User;
        params.owner_id = Some(self.principal.principal_id.to_string());
    }

    async fn authorize_task(
        &self,
        store: &CrudStore,
        task_id: &str,
        action: crate::authorization::ResourceAction,
    ) -> Result<(), ToolError> {
        if !self.granted_actions.contains(&action) {
            return Err(task_tool_authorization_error());
        }
        let principal = &self.principal;
        let workspace_id = &self.workspace_id;
        let root_thread_id = &self.root_thread_id;
        let action_gate = crate::authorization::AuthorizationService::new().authorize_action(
            principal.kind,
            principal.role_key.as_ref(),
            action,
        );
        match crate::authorization::AuthorizationResolver::new(store.clone())
            .authorize_task(
                principal,
                &action_gate,
                action,
                task_id,
                Some(workspace_id.as_str()),
                Some(root_thread_id.as_str()),
            )
            .await
        {
            Ok(crate::authorization::ProofResolution::Authorized(proof)) => {
                crate::authorization::record_task_tool_decision(action, proof.decision());
                Ok(())
            }
            Ok(crate::authorization::ProofResolution::Denied(decision)) => {
                crate::authorization::record_task_tool_decision(action, &decision);
                Err(task_tool_authorization_error())
            }
            Err(_) => {
                crate::authorization::record_authorization_unavailable(
                    action.safe_name(),
                    "task",
                    "tool",
                );
                Err(task_tool_authorization_error())
            }
        }
    }

    /// Configuration is more sensitive than ordinary Task status. Expose it
    /// only when the current execution may manage the exact Task; denial or an
    /// unavailable authority check degrades to the existing public view.
    async fn task_configuration_allowed(&self, store: &CrudStore, task_id: &str) -> bool {
        let action = crate::authorization::ResourceAction::TaskScheduleManage;
        if !self.granted_actions.contains(&action) {
            return false;
        }
        let gate = crate::authorization::AuthorizationService::new().authorize_action(
            self.principal.kind,
            self.principal.role_key.as_ref(),
            action,
        );
        match crate::authorization::AuthorizationResolver::new(store.clone())
            .authorize_task(
                &self.principal,
                &gate,
                action,
                task_id,
                Some(self.workspace_id.as_str()),
                Some(self.root_thread_id.as_str()),
            )
            .await
        {
            Ok(crate::authorization::ProofResolution::Authorized(proof)) => {
                crate::authorization::record_task_tool_decision(action, proof.decision());
                true
            }
            Ok(crate::authorization::ProofResolution::Denied(decision)) => {
                crate::authorization::record_task_tool_decision(action, &decision);
                false
            }
            Err(_) => {
                crate::authorization::record_authorization_unavailable(
                    action.safe_name(),
                    "task",
                    "tool_configuration",
                );
                false
            }
        }
    }

    async fn authorize_subscription(
        &self,
        store: &CrudStore,
        spec: &TaskTriggerSpec,
        subscriber: Option<&str>,
    ) -> Result<(), ToolError> {
        if let Some(policy) = spec.dependency() {
            if policy.depends_on_task_ids.len() > 128 {
                return Err(ToolError::invalid_arguments(
                    "task event subscriptions support at most 128 sources",
                ));
            }
            for source in &policy.depends_on_task_ids {
                validate_entity_id(source.clone(), "dependsOnTaskIds")?;
                if Some(source.as_str()) == subscriber {
                    return Err(ToolError::invalid_arguments(
                        "a task cannot subscribe to itself",
                    ));
                }
                self.authorize_task(
                    store,
                    source,
                    crate::authorization::ResourceAction::TaskRead,
                )
                .await?;
            }
        }
        Ok(())
    }

    async fn authorize_wait_targets(
        &self,
        store: &CrudStore,
        params: &mut TaskWaitParams,
    ) -> Result<Vec<LinkedTaskReference>, ToolError> {
        use crate::authorization::ResourceAction::TaskRead;
        let mut links = BTreeMap::new();
        for id in std::mem::take(&mut params.task_ids) {
            if let Some(r) = store
                .linked_task_reference(&id)
                .await
                .map_err(task_runtime_tool_error)?
            {
                links.insert(id, r);
            } else {
                self.authorize_task(store, &id, TaskRead).await?;
                params.task_ids.push(id);
            }
        }
        for id in std::mem::take(&mut params.run_ids) {
            let local = store
                .get_task_run(&id)
                .await
                .map_err(task_runtime_tool_error)?;
            let linked = store
                .linked_reference_by_run(&self.workspace_id, &self.root_thread_id, &id)
                .await
                .map_err(task_runtime_tool_error)?;
            match (local, linked) {
                (Some(run), None) => {
                    self.authorize_task(store, &run.task_id, TaskRead).await?;
                    params.run_ids.push(id);
                }
                (None, Some(r)) => {
                    links.insert(r.id.clone(), r);
                }
                _ => return Err(task_tool_authorization_error()),
            }
        }
        if !links.is_empty() {
            self.authorize_root_action(store, TaskRead).await?;
        }
        for r in links.values() {
            if r.root_thread_id != self.root_thread_id
                || r.workspace_id != self.workspace_id
                || r.revoked
            {
                return Err(task_tool_authorization_error());
            }
            if !r.attached || r.observation.is_none() {
                return Err(ToolError::invalid_arguments(
                    "Use task_get for background or unconfirmed linked work",
                ));
            }
        }
        Ok(links.into_values().collect())
    }

    async fn authorize_delivery_policy(
        &self,
        store: &CrudStore,
        policy: Option<&TaskDeliveryPolicy>,
    ) -> Result<(), ToolError> {
        let principal = &self.principal;
        let workspace_id = &self.workspace_id;
        let Some(policy) = policy else {
            return Ok(());
        };

        match policy.mode {
            TaskDeliveryMode::None | TaskDeliveryMode::UserNotification => Ok(()),
            TaskDeliveryMode::Thread => {
                let thread_id = policy
                    .thread_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .ok_or_else(|| {
                        ToolError::invalid_arguments(
                            "thread delivery requires deliveryPolicy.threadId",
                        )
                    })?;
                let action = crate::authorization::ResourceAction::MessageCreate;
                let gate = crate::authorization::AuthorizationService::new().authorize_action(
                    principal.kind,
                    principal.role_key.as_ref(),
                    action,
                );
                let resolver = crate::authorization::AuthorizationResolver::new(store.clone());
                let mut resolution = resolver
                    .authorize_thread(
                        principal,
                        &gate,
                        action,
                        thread_id,
                        Some(workspace_id.as_str()),
                    )
                    .await;
                if matches!(
                    resolution.as_ref().ok().and_then(|value| value.denial()),
                    Some(crate::authorization::AuthorizationDecision::Deny {
                        reason: crate::authorization::DenyReason::MissingAuthoritativeResource,
                        ..
                    })
                ) {
                    resolution = resolver
                        .authorize_internal_thread_via_root(
                            principal,
                            &gate,
                            action,
                            thread_id,
                            Some(workspace_id.as_str()),
                        )
                        .await;
                }
                match resolution {
                    Ok(crate::authorization::ProofResolution::Authorized(proof)) => {
                        crate::authorization::record_task_tool_decision(action, proof.decision());
                        Ok(())
                    }
                    Ok(crate::authorization::ProofResolution::Denied(decision)) => {
                        crate::authorization::record_task_tool_decision(action, &decision);
                        Err(task_tool_authorization_error())
                    }
                    Err(_) => {
                        crate::authorization::record_authorization_unavailable(
                            action.safe_name(),
                            "thread",
                            "tool",
                        );
                        Err(task_tool_authorization_error())
                    }
                }
            }
            TaskDeliveryMode::LinkedGateway => Err(ToolError::invalid_arguments(
                "linked delivery is server-owned",
            )),
            TaskDeliveryMode::Webhook => Err(ToolError::invalid_arguments(
                "webhook task delivery is unavailable to a scoped execution",
            )),
        }
    }
}

pub(crate) const TASK_LAUNCH_SELECTION_ERROR: &str = "agent_execution_selection_not_allowed: check launch identity, model and reasoning with threads_identity_models_list. Use launch.useDefaultReasoning=true for the selected model's default.";
pub(crate) const TASK_LAUNCH_UNAVAILABLE_ERROR: &str = "agent_execution_profile_unavailable: the selected launch is unavailable. Check launch options before retrying.";

fn task_tool_authorization_error() -> ToolError {
    ToolError::Rejected("task_access_denied: unavailable to this execution; this does not confirm absence or cancellation".to_owned())
}

const TASK_DETACH_REVIEW_PENDING: &str = "task_state_conflict: cannot detach while a candidate awaits review. Accept, revise or cancel it first.";
const TASK_DETACH_UNCONFIRMED: &str = "task_detach_unconfirmed: the linked gateway did not confirm detachment. Check task_get before retrying.";

const TASK_REVISION_QUOTA_FULL: &str =
    "task_quota_exhausted: Task execution quota is full. Retry when capacity is available.";

fn task_runtime_tool_error(error: pioneer_tasks::TaskRuntimeError) -> ToolError {
    if let Some(blocker) = error.downcast_ref::<pioneer_protocol::TaskRevisionRetryBlocker>() {
        return ToolError::Rejected(blocker.code().to_owned());
    }
    match error.downcast_ref::<pioneer_tasks::TaskOperationError>() {
        Some(pioneer_tasks::TaskOperationError::AccessDenied) => task_tool_authorization_error(),
        Some(pioneer_tasks::TaskOperationError::StateConflict) => ToolError::Rejected(
            "task_state_conflict: reload the task before changing it".to_owned(),
        ),
        None => ToolError::execution_failed("task_operation_failed"),
    }
}

pub(crate) fn sanitize_task_tool_error(error: ToolError) -> ToolError {
    match error {
        ToolError::Rejected(code)
            if pioneer_protocol::TaskRevisionRetryBlocker::from_code(&code).is_some() =>
        {
            let blocker = pioneer_protocol::TaskRevisionRetryBlocker::from_code(&code)
                .expect("allowlisted blocker");
            ToolError::Rejected(format!("{}: {}", blocker.code(), blocker.message()))
        }
        ToolError::Rejected(message)
            if message.starts_with("task_access_denied:")
                || message == "task_state_conflict: reload the task before changing it"
                || message == TASK_DETACH_REVIEW_PENDING
                || message == TASK_REVISION_QUOTA_FULL =>
        {
            // Only server-authored constants enter these variants.
            if message.starts_with("task_access_denied:") {
                task_tool_authorization_error()
            } else {
                ToolError::Rejected(message)
            }
        }
        ToolError::InvalidArguments(message)
            if message == "agent_execution_selection_not_allowed"
                || message == TASK_LAUNCH_SELECTION_ERROR =>
        {
            ToolError::invalid_arguments(TASK_LAUNCH_SELECTION_ERROR)
        }
        ToolError::InvalidArguments(message)
            if message == "agent_execution_profile_unavailable"
                || message == TASK_LAUNCH_UNAVAILABLE_ERROR =>
        {
            ToolError::invalid_arguments(TASK_LAUNCH_UNAVAILABLE_ERROR)
        }
        ToolError::InvalidArguments(_) => ToolError::invalid_arguments("task_invalid_arguments"),
        ToolError::NotFound(_) | ToolError::NotVisible(_) | ToolError::Rejected(_) => {
            task_tool_authorization_error()
        }
        ToolError::Cancelled(_) => ToolError::cancelled("task_operation_cancelled"),
        ToolError::ExecutionFailed(message) if message == TASK_DETACH_UNCONFIRMED => {
            ToolError::execution_failed(TASK_DETACH_UNCONFIRMED)
        }
        ToolError::ExecutionFailed(message)
            if message == "task is unavailable for the current execution" =>
        {
            task_tool_authorization_error()
        }
        ToolError::ExecutionFailed(message)
            if message == "agent_execution_profile_unavailable"
                || message == TASK_LAUNCH_UNAVAILABLE_ERROR =>
        {
            ToolError::execution_failed(TASK_LAUNCH_UNAVAILABLE_ERROR)
        }
        ToolError::ExecutionFailed(message) if message.starts_with("agent_") => {
            match crate::message::agent_action_tools::sanitize_agent_tool_error(
                ToolError::ExecutionFailed(message.clone()),
            ) {
                ToolError::ExecutionFailed(safe) if safe == message => {
                    ToolError::ExecutionFailed(safe)
                }
                _ => ToolError::execution_failed("task_operation_failed"),
            }
        }
        _ => ToolError::execution_failed("task_operation_failed"),
    }
}

pub(crate) fn task_tool_resource_action(
    name: &str,
) -> Result<crate::authorization::ResourceAction, ToolError> {
    use crate::authorization::ResourceAction;
    Ok(match name {
        TASK_CAPABILITIES_TOOL => ResourceAction::ThreadRead,
        TASK_CREATE_TOOL => ResourceAction::TaskCreate,
        TASK_GET_TOOL | TASK_LIST_TOOL | TASK_WAIT_TOOL | TASK_RESULT_TOOL => {
            ResourceAction::TaskRead
        }
        TASK_ACCEPT_TOOL | TASK_REVISE_TOOL => ResourceAction::TaskReview,
        TASK_CANCEL_TOOL => ResourceAction::TaskCancel,
        TASK_DETACH_TOOL => ResourceAction::TaskDetach,
        TASK_FINISH_TOOL | TASK_UPDATE_TOOL | TASK_PAUSE_TOOL | TASK_RESUME_TOOL
        | TASK_RESCHEDULE_TOOL | TASK_RUN_NOW_TOOL => ResourceAction::TaskScheduleManage,
        _ => return Err(ToolError::NotFound(name.to_owned())),
    })
}

async fn resolve_task_tool_authorization_scope(
    processor: &MessageProcessor,
    context: &TaskTurnContext,
) -> Result<Option<TaskToolAuthorizationScope>, ToolError> {
    let action = crate::authorization::ResourceAction::AgentTurnStart;
    resolve_task_tool_action_scope_proof(processor, context, action)
        .await
        .map_err(|_| task_scope_unavailable(action))
}

fn task_scope_unavailable(action: crate::authorization::ResourceAction) -> ToolError {
    crate::authorization::record_authorization_unavailable(action.safe_name(), "thread", "tool");
    task_tool_authorization_error()
}

async fn resolve_task_tool_action_scope(
    processor: &MessageProcessor,
    context: &TaskTurnContext,
    action: crate::authorization::ResourceAction,
) -> Result<TaskToolAuthorizationScope, ToolError> {
    resolve_task_tool_action_scope_proof(processor, context, action)
        .await
        .map_err(|_| task_scope_unavailable(action))?
        .ok_or_else(|| task_scope_unavailable(action))
}

// None means a revalidated linked execution with no local task tools.
// Failed authorization (including a revoked link) always remains an error.
async fn resolve_task_tool_action_scope_proof(
    processor: &MessageProcessor,
    context: &TaskTurnContext,
    action: crate::authorization::ResourceAction,
) -> anyhow::Result<Option<TaskToolAuthorizationScope>> {
    let current = processor
        .revalidate_tool_execution_authorization(
            context.workspace_id.as_str(),
            context.thread_id.as_str(),
            context.turn_id.as_str(),
            None,
            action,
        )
        .await?;
    match current.resource_boundary() {
        crate::authorization::ExecutionResourceBoundary::LinkedTask => return Ok(None),
        crate::authorization::ExecutionResourceBoundary::RootThreadCapsule => {}
    }
    let admission = processor
        .load_turn_execution_authorization_context(&context.turn_id)
        .await?;
    Ok(Some(TaskToolAuthorizationScope {
        granted_actions: admission
            .granted_action_names()
            .iter()
            .filter_map(|name| crate::authorization::ResourceAction::from_safe_name(name))
            .collect(),
        principal: current.principal()?.clone(),
        workspace_id: current.authorization()?.workspace_id().to_owned(),
        root_thread_id: current
            .authorization()?
            .collaboration_root_thread_id()
            .to_owned(),
    }))
}

#[derive(Default)]
pub(crate) struct TaskToolMutationCache {
    arguments: Mutex<HashMap<String, String>>,
    outputs: Mutex<HashMap<String, JsonValue>>,
    locks: Mutex<HashMap<String, Arc<Mutex<()>>>>,
}

#[async_trait]
impl ToolHandler for TaskToolHandler {
    async fn handle(
        &self,
        invocation: ToolInvocation,
        trace: pioneer_tools::ToolEventTrace,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        let handler = self.clone();
        let result = match task_tool_fresh_task(async move {
            handler.handle_in_fresh_task(invocation, trace).await
        })
        .await
        {
            Ok(result) => result,
            Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
            Err(error) => Err(ToolError::execution_failed(format!(
                "task tool handler failed: {error}"
            ))),
        };
        result.map_err(sanitize_task_tool_error)
    }
}

impl TaskToolHandler {
    async fn merged_immediate_task_capabilities(
        &self,
        agent_launch: &pioneer_protocol::AgentLaunchSelection,
    ) -> Result<
        (
            Vec<pioneer_protocol::TurnCapability>,
            Vec<pioneer_protocol::TurnCapability>,
        ),
        ToolError,
    > {
        let snapshot = self
            .processor
            .crud_store
            .get_turn_runtime_snapshot(self.context.turn_id.as_str())
            .await
            .map_err(|error| {
                ToolError::execution_failed(format!(
                    "failed to load parent Turn capabilities: {error:#}"
                ))
            })?
            .filter(|snapshot| {
                snapshot.workspace_id == self.context.workspace_id
                    && snapshot.thread_id == self.context.thread_id
            })
            .ok_or_else(|| {
                ToolError::execution_failed("parent Turn capability snapshot is unavailable")
            })?;
        let mut capabilities = crate::turn_runtime_snapshot::restored_execution_capabilities(
            snapshot.capabilities_json.as_str(),
        )
        .map_err(|error| {
            ToolError::execution_failed(format!("parent Turn capabilities are invalid: {error:#}"))
        })?;
        let requested = crate::message::agent_action_tools::task_launch_selection_capabilities(
            &agent_launch.execution,
        )
        .map_err(|error| {
            ToolError::invalid_arguments(format!(
                "invalid child Agent launch capabilities: {error:#}"
            ))
        })?;
        let expanded = self
            .processor
            .normalize_task_launch_capabilities(&self.context.workspace_id, &agent_launch.execution)
            .await
            .map_err(|_| ToolError::invalid_arguments("Unavailable task selection"))?;
        capabilities = merge_task_capabilities(capabilities, expanded.execution);
        let ceiling = capabilities
            .iter()
            .map(|cap| cap.id.clone())
            .collect::<std::collections::HashSet<_>>();
        let presentation = self
            .processor
            .inherited_plugin_presentation(
                self.context.workspace_id.as_str(),
                self.context.turn_id.as_str(),
                &capabilities,
            )
            .await
            .map_err(|error| {
                ToolError::execution_failed(format!(
                    "parent plugin selection unavailable: {error:#}"
                ))
            })?;
        let mut presentation = presentation;
        if expanded.plugin_selection.is_some() {
            presentation.retain(|cap| !expanded.plugin_capability_ids.contains(&cap.id));
            if requested.iter().any(|cap| {
                presentation
                    .iter()
                    .any(|old| old.id == cap.id && old.kind != cap.kind)
            }) {
                return Err(ToolError::invalid_arguments(
                    "Conflicting inherited package revisions",
                ));
            }
            presentation = merge_task_capabilities(presentation, requested);
        }
        self.processor
            .normalize_selected_turn_capabilities(
                self.context.workspace_id.as_str(),
                presentation.as_slice(),
            )
            .await
            .map(|mut normalized| {
                normalized.execution.retain(|cap| ceiling.contains(&cap.id));
                let selection = normalized.task_selection();
                (normalized.execution, selection)
            })
            .map_err(|error| {
                ToolError::invalid_arguments(format!(
                    "immediate Task capabilities are unavailable: {error}"
                ))
            })
    }

    async fn handle_in_fresh_task(
        &self,
        invocation: ToolInvocation,
        trace: pioneer_tools::ToolEventTrace,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        let authorization = resolve_task_tool_action_scope(
            self.processor.as_ref(),
            &self.context,
            task_tool_resource_action(&invocation.tool_name)?,
        )
        .await?;
        if let Some(binding) = self
            .processor
            .agent_action_binding(&self.context.turn_id)
            .await
            && !agent_bound_task_tool_visible(&invocation.tool_name, &binding.capabilities)
        {
            return Err(task_tool_authorization_error());
        }
        match invocation.tool_name.as_str() {
            TASK_CAPABILITIES_TOOL => task_tool_future(self.resources_list(invocation)).await,
            TASK_CREATE_TOOL => {
                task_tool_future(self.handle_create(invocation, &authorization)).await
            }
            TASK_WAIT_TOOL => {
                task_tool_future(self.handle_wait(invocation, &authorization, trace)).await
            }
            TASK_ACCEPT_TOOL => {
                task_tool_future(self.handle_accept(invocation, &authorization)).await
            }
            TASK_REVISE_TOOL => {
                task_tool_future(self.handle_revise(invocation, &authorization)).await
            }
            TASK_CANCEL_TOOL => {
                task_tool_future(self.handle_cancel(invocation, &authorization)).await
            }
            TASK_FINISH_TOOL => {
                task_tool_future(self.handle_finish(invocation, &authorization)).await
            }
            TASK_UPDATE_TOOL => {
                task_tool_future(self.handle_update(invocation, &authorization)).await
            }
            TASK_DETACH_TOOL => {
                task_tool_future(self.handle_detach(invocation, &authorization)).await
            }
            TASK_LIST_TOOL => task_tool_future(self.handle_list(invocation, &authorization)).await,
            TASK_GET_TOOL => task_tool_future(self.handle_get(invocation, &authorization)).await,
            TASK_RESULT_TOOL => {
                task_tool_future(self.handle_result(invocation, &authorization)).await
            }
            TASK_RUN_NOW_TOOL => {
                task_tool_future(self.handle_run_now(invocation, &authorization)).await
            }
            TASK_RESCHEDULE_TOOL => {
                task_tool_future(self.handle_reschedule(invocation, &authorization)).await
            }
            TASK_PAUSE_TOOL => {
                task_tool_future(self.handle_pause(invocation, &authorization)).await
            }
            TASK_RESUME_TOOL => {
                task_tool_future(self.handle_resume(invocation, &authorization)).await
            }
            other => Err(ToolError::NotFound(other.to_owned())),
        }
    }
}

fn merge_task_capabilities(
    mut inherited: Vec<pioneer_protocol::TurnCapability>,
    additional: Vec<pioneer_protocol::TurnCapability>,
) -> Vec<pioneer_protocol::TurnCapability> {
    inherited.extend(additional);
    inherited.sort_by(|left, right| left.id.cmp(&right.id));
    inherited.dedup_by(|left, right| left.id == right.id);
    inherited
}

fn inherits_task_capabilities(
    trigger_kind: TaskTriggerKind,
    target: Option<&pioneer_protocol::AgentStartTarget>,
) -> bool {
    trigger_kind == TaskTriggerKind::Immediate
        && matches!(
            target,
            Some(pioneer_protocol::AgentStartTarget::CurrentThread)
                | Some(pioneer_protocol::AgentStartTarget::SameCapsuleThread { .. })
                | None
        )
}

impl TaskToolHandler {
    async fn bound_task_actor_context(
        &self,
        capability: AgentToolCapability,
    ) -> Result<Option<pioneer_tasks::TaskMutationContext>, ToolError> {
        let Some(binding) = self
            .processor
            .agent_action_binding(self.context.turn_id.as_str())
            .await
        else {
            return Ok(None);
        };
        if !binding.capabilities.contains(&capability) {
            return Ok(None);
        }

        let adapter = binding.adapter.lock().await;
        // Callers have already authorized capsule-level observation. This is
        // the actual acting identity; TaskService verifies the turn/execution
        // binding and capsule independently of the historical creator.
        let mut context = pioneer_tasks::TaskMutationContext::parent_agent(
            self.context.thread_id.clone(),
            self.context.turn_id.clone(),
        );
        context.actor_id = Some(adapter.execution_id().as_str().to_owned());
        Ok(Some(context))
    }

    async fn wait_result_content(
        &self,
        response: &pioneer_protocol::TaskWaitResponse,
    ) -> Result<BTreeMap<String, PublicTaskReviewContent>, ToolError> {
        let completed = response.completed.iter().filter_map(|item| {
            Some((
                item.auto_accepted_candidate_id.as_deref()?,
                item.task.id.as_str(),
            ))
        });
        let has_completed_candidates = completed.clone().next().is_some();
        if response.review_required.is_empty() && !has_completed_candidates {
            return Ok(BTreeMap::new());
        }
        let Some(context) = self
            .bound_task_actor_context(AgentToolCapability::ResultRead)
            .await?
        else {
            return Ok(BTreeMap::new());
        };

        // The wait may have outlived its receiver's original read authority.
        let completed_authorization = if has_completed_candidates {
            resolve_task_tool_action_scope(
                self.processor.as_ref(),
                &self.context,
                crate::authorization::ResourceAction::TaskRead,
            )
            .await
            .ok()
        } else {
            None
        };
        let service = self.processor.task_runtime.service();
        let mut contents = BTreeMap::new();
        let candidates = response
            .review_required
            .iter()
            .map(|item| (item.candidate.id.as_str(), None))
            .chain(completed.map(|(candidate, task)| (candidate, Some(task))));
        for (candidate_id, completed_task_id) in candidates {
            if let Some(task_id) = completed_task_id {
                let Some(authorization) = &completed_authorization else {
                    continue;
                };
                if authorization
                    .authorize_task(
                        self.processor.crud_store.as_ref(),
                        task_id,
                        crate::authorization::ResourceAction::TaskRead,
                    )
                    .await
                    .is_err()
                {
                    continue;
                }
            }
            // An otherwise valid observation can still have summary-only access.
            let Ok(candidate) = service
                .get_task_result_candidate_for_reviewer(context.clone(), candidate_id)
                .await
            else {
                continue;
            };
            let Ok(content) = crate::task_projection::project_task_review_content(
                &candidate,
                None,
                crate::task_projection::DEFAULT_TASK_REVIEW_CONTENT_BYTES,
            ) else {
                continue;
            };
            contents.insert(candidate.id, content);
        }
        Ok(contents)
    }

    fn uses_durable_mutation_receipt(&self, invocation: &ToolInvocation) -> bool {
        self.cli_replay
            || invocation.tool_name == TASK_RUN_NOW_TOOL
            || is_revision_budget_update(invocation)
            || (invocation.tool_name == TASK_RESUME_TOOL
                && matches!(&invocation.payload, ToolPayload::Function { arguments }
                    if arguments.get("retryRevisionTurnId").is_some_and(JsonValue::is_string)))
    }

    fn mutation_arguments_fingerprint(
        &self,
        invocation: &ToolInvocation,
    ) -> Result<String, ToolError> {
        let custom;
        let arguments = match &invocation.payload {
            ToolPayload::Function { arguments } => arguments,
            ToolPayload::Custom { input }
                if !self.cli_replay && invocation.tool_name == TASK_CREATE_TOOL =>
            {
                custom = serde_json::from_str(input)
                    .map_err(|_| ToolError::invalid_arguments("task_invalid_arguments"))?;
                &custom
            }
            _ => return Err(ToolError::invalid_arguments("task_invalid_arguments")),
        };
        crate::cli_runtime::codex_mcp::canonical_value_fingerprint(arguments)
            .map_err(|_| ToolError::invalid_arguments("task_invalid_arguments"))
    }

    fn bind_mutation_receipt(
        &self,
        invocation: &ToolInvocation,
        plan: &mut crate::authorization::AgentActionCommitPlan,
        api_create_receipt: bool,
    ) -> Result<(), ToolError> {
        if !api_create_receipt && !self.uses_durable_mutation_receipt(invocation) {
            return Ok(());
        }
        let fingerprint = self.mutation_arguments_fingerprint(invocation)?;
        let mut response: JsonValue =
            serde_json::from_str(plan.input.receipt_response_json.as_deref().unwrap_or("{}"))
                .map_err(|_| ToolError::internal("task action receipt is invalid"))?;
        response["pioneerTaskToolCall"] = json!({
            "tool": invocation.tool_name,
            "argumentsFingerprint": fingerprint,
            "mutationKey": invocation.idempotency_key.as_deref().map(str::trim),
        });
        if let ToolPayload::Function { arguments } = &invocation.payload {
            let marker = &mut response["pioneerTaskToolCall"];
            for key in ["taskId", "runId", "candidateId"] {
                marker[key] = arguments.get(key).cloned().unwrap_or_default();
            }
            if invocation.tool_name == TASK_UPDATE_TOOL
                && let Some(run_id) = arguments.pointer("/revisionBudget/runId")
            {
                marker["runId"] = run_id.clone();
            }
        }
        let response = serde_json::to_string(&response)
            .map_err(|_| ToolError::internal("task action receipt cannot serialize"))?;
        plan.input.action_response_json = Some(response.clone());
        plan.input.receipt_response_json = Some(response);
        Ok(())
    }

    fn mutation_cache_key(&self, invocation: &ToolInvocation) -> Option<String> {
        invocation
            .idempotency_key
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| format!("{}:{value}", invocation.tool_name))
    }

    async fn mutation_key_guard(&self, cache_key: Option<&str>) -> Option<OwnedMutexGuard<()>> {
        let key = cache_key?;
        let lock = {
            let mut locks = self.mutation_cache.locks.lock().await;
            locks
                .entry(key.to_owned())
                .or_insert_with(|| Arc::new(Mutex::new(())))
                .clone()
        };
        Some(lock.lock_owned().await)
    }

    async fn cached_mutation_output(&self, cache_key: Option<&str>) -> Option<JsonValue> {
        let key = cache_key?;
        let mutation_outputs = self.mutation_cache.outputs.lock().await;
        mutation_outputs.get(key).cloned()
    }

    async fn cache_mutation_output(&self, cache_key: Option<&str>, output: &JsonValue) {
        if let Some(key) = cache_key {
            let mut mutation_outputs = self.mutation_cache.outputs.lock().await;
            mutation_outputs.insert(key.to_owned(), output.clone());
        }
    }

    async fn cached_or_prior_mutation_output(
        &self,
        invocation: &ToolInvocation,
        cache_key: Option<&str>,
        api_create_receipt: bool,
    ) -> Result<Option<JsonValue>, ToolError> {
        if let Some(cache_key) = cache_key
            && (self.uses_durable_mutation_receipt(invocation)
                || invocation.tool_name == TASK_CREATE_TOOL)
        {
            let fingerprint = self.mutation_arguments_fingerprint(invocation)?;
            let mut fingerprints = self.mutation_cache.arguments.lock().await;
            if fingerprints
                .get(cache_key)
                .is_some_and(|previous| previous != &fingerprint)
            {
                return Err(ToolError::invalid_arguments(
                    "task mutation identity was reused with different input",
                ));
            }
            fingerprints.insert(cache_key.to_owned(), fingerprint);
        }
        if let Some(output) = self.cached_mutation_output(cache_key).await {
            return Ok(Some(output));
        }
        let Some(output) = self
            .prior_successful_mutation_output(invocation, api_create_receipt)
            .await?
        else {
            return Ok(None);
        };
        self.cache_mutation_output(cache_key, &output).await;
        Ok(Some(output))
    }

    async fn prepare_bound_task_action(
        &self,
        invocation: &ToolInvocation,
        tool: AgentModelToolName,
        arguments: JsonValue,
        required_capability: AgentToolCapability,
    ) -> Result<Option<crate::authorization::AgentActionCommitPlan>, ToolError> {
        let Some(binding) = self
            .processor
            .agent_action_binding(self.context.turn_id.as_str())
            .await
        else {
            return Ok(None);
        };
        if !binding.capabilities.contains(&required_capability) {
            return Err(task_tool_authorization_error());
        }
        let execution_id = binding.adapter.lock().await.execution_id().clone();
        // Capsule access and current grants were checked by the operation's
        // shared authorizer. The commit plan still binds the actual actor.
        let source_fence = crate::message::agent_action_tools::current_agent_identity_source_fence(
            self.processor.as_ref(),
            execution_id.as_str(),
        )
        .await
        .map_err(|error| {
            ToolError::execution_failed(format!(
                "Agent identity source revalidation failed: {error:#}"
            ))
        })?;

        let mut adapter = binding.adapter.lock().await;
        let intent = adapter
            .intent_from_model_call(
                invocation.call_id.as_str(),
                tool,
                arguments,
                Some(&binding.options),
            )
            .map_err(crate::message::agent_action_tools::adapter_tool_error)?
            .ok_or_else(task_tool_authorization_error)?;
        let prepared = adapter
            .prepare(&intent)
            .map_err(crate::message::agent_action_tools::adapter_tool_error)?;
        let policy_fingerprint = adapter.policy_fingerprint().to_owned();
        let policy_generation = adapter.current_policy_generation();
        let mut plan = adapter
            .prepare_commit(
                &prepared,
                None,
                policy_fingerprint.as_str(),
                policy_generation,
            )
            .map_err(crate::message::agent_action_tools::adapter_tool_error)?;
        crate::message::agent_action_tools::apply_current_identity_source_fence(
            &mut plan,
            &source_fence,
        );
        self.bind_mutation_receipt(invocation, &mut plan, false)?;
        Ok(Some(plan))
    }

    fn attach_agent_action_result(
        output: &mut JsonValue,
        plan: Option<&crate::authorization::AgentActionCommitPlan>,
    ) -> Result<(), ToolError> {
        let Some(plan) = plan else {
            return Ok(());
        };
        let object = output
            .as_object_mut()
            .ok_or_else(|| ToolError::internal("Task mutation output is not an object"))?;
        object.insert(
            "agentAction".to_owned(),
            serde_json::to_value(crate::authorization::BoundAgentActionAdapter::safe_result(
                &plan.projection,
            ))
            .map_err(|error| {
                ToolError::internal(format!("failed to encode agent action result: {error}"))
            })?,
        );
        Ok(())
    }

    async fn linked_review(
        &self,
        scope: &TaskToolAuthorizationScope,
        id: &str,
        operation: pioneer_protocol::linked_tasks::ReviewOperation,
    ) -> Result<JsonValue, ToolError> {
        use crate::authorization::ResourceAction;
        use pioneer_protocol::linked_tasks::{ReviewOperation, TaskOperation, TaskReply};
        let store = &self.processor.crud_store;
        let r = store
            .linked_task_reference(id)
            .await
            .map_err(task_runtime_tool_error)?
            .ok_or_else(task_tool_authorization_error)?;
        if r.root_thread_id != scope.root_thread_id
            || r.workspace_id != scope.workspace_id
            || r.revoked
        {
            return Err(task_tool_authorization_error());
        }
        let (action, capability) = match &operation {
            ReviewOperation::Read { .. } => {
                (ResourceAction::TaskRead, AgentToolCapability::ResultRead)
            }
            _ => (ResourceAction::TaskReview, AgentToolCapability::TaskReview),
        };
        scope.authorize_root_action(store, action).await?;
        let binding = self
            .processor
            .agent_action_binding(&self.context.turn_id)
            .await
            .filter(|binding| binding.capabilities.contains(&capability))
            .ok_or_else(task_tool_authorization_error)?;
        let reviewer = binding.adapter.lock().await.presentation_snapshot();
        let current = pioneer_crud::load_agent_turn_response(
            &store.database_connection(),
            &self.context.turn_id,
        )
        .await
        .map_err(task_runtime_tool_error)?
        .ok_or_else(task_tool_authorization_error)?;
        if current.execution_id != reviewer.agent_execution_id.as_str() {
            return Err(task_tool_authorization_error());
        }
        let accepting = matches!(&operation, ReviewOperation::Accept(_));
        let op = TaskOperation::Review {
            reviewer: Box::new(reviewer),
            thread_id: self.context.thread_id.clone(),
            turn_id: self.context.turn_id.clone(),
            operation: Box::new(operation),
        };
        match self
            .processor
            .forward_linked_task(&r, op)
            .await
            .map_err(task_runtime_tool_error)?
        {
            TaskReply::Candidate(mut page) => {
                page.candidate.id = format!("linked/{id}/{}", page.candidate.id);
                page.candidate.task_id = id.to_owned();
                Ok(json!(page))
            }
            TaskReply::State(state) => {
                let item = self
                    .processor
                    .record_linked_state(&r, *state)
                    .await
                    .map_err(task_runtime_tool_error)?;
                let mut result = json!({"taskId":id,"runId":item.run_id,"status":item.status,"taskTerminal":item.status.is_terminal()});
                if accepting && item.status == TaskStatus::Completed {
                    let current = store
                        .linked_task_reference(id)
                        .await
                        .map_err(task_runtime_tool_error)?
                        .filter(|v| !v.revoked)
                        .ok_or_else(task_tool_authorization_error)?;
                    if let Some(obs) =
                        linked_observation(&current).map_err(task_runtime_tool_error)?
                    {
                        result["candidateId"] = json!(obs.candidate());
                    }
                }
                Ok(result)
            }
            _ => Err(task_tool_authorization_error()),
        }
    }

    async fn linked_control(
        &self,
        scope: &TaskToolAuthorizationScope,
        id: &str,
        action: crate::authorization::ResourceAction,
        call: Option<&ToolInvocation>,
    ) -> Result<Option<JsonValue>, ToolError> {
        use crate::authorization::ResourceAction;
        use pioneer_protocol::linked_tasks::{TaskOperation as Op, TaskReply};
        let p = &self.processor;
        let Some(r) = p
            .crud_store
            .linked_task_reference(id)
            .await
            .map_err(task_runtime_tool_error)?
        else {
            return Ok(None);
        };
        if r.root_thread_id != scope.root_thread_id
            || r.workspace_id != scope.workspace_id
            || r.revoked
        {
            return Err(task_tool_authorization_error());
        }
        scope.authorize_root_action(&p.crud_store, action).await?;
        if action != ResourceAction::TaskRead
            && !p
                .agent_action_binding(&self.context.turn_id)
                .await
                .is_some_and(|b| b.capabilities.contains(&AgentToolCapability::TaskControl))
        {
            return Err(task_tool_authorization_error());
        }
        let op = match action {
            ResourceAction::TaskCancel => Op::Cancel { run_id: None },
            ResourceAction::TaskScheduleManage => {
                let call = call.ok_or_else(task_tool_authorization_error)?;
                let key = call
                    .idempotency_key
                    .as_deref()
                    .filter(|k| !k.is_empty())
                    .unwrap_or(&call.call_id);
                Op::RunNow {
                    action_id: hex::encode(Sha256::digest(format!(
                        "{}\0{}\0{}",
                        r.id, self.context.turn_id, key
                    ))),
                }
            }
            ResourceAction::TaskRead => Op::State,
            ResourceAction::TaskDetach => {
                if r.attached
                    && (r.turn_id != self.context.turn_id || r.thread_id != self.context.thread_id)
                {
                    return Err(task_tool_authorization_error());
                }
                if r.attached { Op::Detach } else { Op::State }
            }
            _ => return Err(task_tool_authorization_error()),
        };
        let reply = match p.forward_linked_task(&r, op).await {
            Err(_) if action == ResourceAction::TaskDetach => {
                // A lost ACK is not evidence of a failed or successful detach.
                p.forward_linked_task(&r, Op::State)
                    .await
                    .map_err(task_runtime_tool_error)?
            }
            reply => reply.map_err(task_runtime_tool_error)?,
        };
        let data = match reply {
            TaskReply::State(state) => {
                let webhook = state.webhook_url.clone();
                let candidate = state
                    .candidate_id
                    .as_ref()
                    .map(|candidate| format!("linked/{id}/{candidate}"));
                let item = p
                    .record_linked_state(&r, *state)
                    .await
                    .map_err(task_runtime_tool_error)?;
                let mut output = json!({"task":item,"taskId":id,"gatewayName":r.gateway_name,"runId":item.run_id,"candidateId":candidate});
                if action == ResourceAction::TaskDetach
                    && item.attachment == TaskAttachmentMode::Attached
                    && !item.status.is_terminal()
                {
                    return Err(if item.status == TaskStatus::WaitingReview {
                        ToolError::Rejected(TASK_DETACH_REVIEW_PENDING.to_owned())
                    } else {
                        ToolError::execution_failed(TASK_DETACH_UNCONFIRMED)
                    });
                }
                if item.attachment == TaskAttachmentMode::Attached {
                    let fresh = p
                        .crud_store
                        .linked_task_reference(id)
                        .await
                        .map_err(task_runtime_tool_error)?
                        .filter(|v| !v.revoked)
                        .ok_or_else(task_tool_authorization_error)?;
                    if let Some(obs) =
                        linked_observation(&fresh).map_err(task_runtime_tool_error)?
                    {
                        output["task"] = json!(obs.item().task);
                        output["task"]["attachment"] = json!(item.attachment);
                        output["candidateId"] = json!(obs.candidate());
                        if let Some(run) = &obs.item().run {
                            output["runs"] = json!([run]);
                            output["runs"][0]["candidateId"] = json!(obs.candidate());
                        }
                        if let pioneer_protocol::linked_tasks::AttachedObservation::Review(review) =
                            obs
                        {
                            output["reviewRequired"] = json!([review]);
                        }
                    }
                }
                if let Some(url) = webhook {
                    output["webhookUrl"] = json!(url);
                }
                output
            }
            TaskReply::Run(run_id) => json!({"taskId":id,"runId":run_id}),
            _ => return Err(ToolError::execution_failed("Unexpected task receipt")),
        };
        Ok(Some(data))
    }

    async fn create_linked_task(
        &self,
        invocation: ToolInvocation,
        authorization: &TaskToolAuthorizationScope,
        input: TaskCreateToolInput,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        use pioneer_protocol::{
            AgentExecutionProfileSelection, AgentIdentitySelection, linked_tasks::*,
        };
        let target = match (&input.gateway_id, &input.publication_id) {
            (Some(g), Some(p)) if !g.trim().is_empty() && !p.trim().is_empty() => {
                LinkedTaskTarget {
                    gateway_id: g.clone(),
                    publication_id: p.clone(),
                }
            }
            _ => {
                return Err(ToolError::invalid_arguments(
                    "gatewayId and publicationId must be provided together",
                ));
            }
        };
        if input.target_option_id.is_some()
            || input.metadata.is_some()
            || input.delivery_policy.is_some()
        {
            return Err(ToolError::invalid_arguments(
                "Linked tasks return to this conversation and cannot specify another destination",
            ));
        }
        let resources = input
            .launch
            .as_ref()
            .map(|l| l.resources(Some(&target)))
            .transpose()?
            .unwrap_or_default();
        let launch = input
            .launch
            .clone()
            .ok_or_else(|| {
                ToolError::invalid_arguments("Select an identity and model from the linked catalog")
            })?
            .selection
            .into_server_selection();
        let AgentIdentitySelection::Exact {
            agent_identity_id: _,
        } = &launch.agent
        else {
            return Err(ToolError::invalid_arguments("Select a published identity"));
        };
        let AgentExecutionProfileSelection::Model {
            provider_id: Some(provider),
            model_id,
        } = &launch.execution.profile
        else {
            return Err(ToolError::invalid_arguments(
                "Select providerId and modelId from the linked catalog",
            ));
        };
        let mut params = self.create_params(input, authorization).await?;
        let immediate = params.trigger.spec.kind() == TaskTriggerKind::Immediate;
        let lifecycle = params.lifecycle_policy.get_or_insert_with(|| {
            pioneer_tasks::default_lifecycle_policy_for_trigger(&params.trigger.spec, true)
        });
        let attached = lifecycle.attachment == TaskAttachmentMode::Attached;
        if !pioneer_tasks::valid_linked_lifecycle(&params) {
            return Err(ToolError::invalid_arguments(
                "Only immediate agent work can be attached to the current turn on a linked gateway.",
            ));
        }
        let p = &self.processor;
        let store = &p.crud_store;
        let authority = p
            .load_turn_execution_authorization_context(&self.context.turn_id)
            .await
            .map_err(task_runtime_tool_error)?;
        let runtime = provider.strip_prefix("cli_runtime:");
        let executor = runtime.unwrap_or(provider.as_str());
        if !authority.child_launch_executor_allowed(executor, runtime.is_some())
            || !authority.child_launch_model_allowed(executor, model_id, runtime.is_some())
        {
            return Err(task_tool_authorization_error());
        }
        let binding = p
            .agent_action_binding(&self.context.turn_id)
            .await
            .ok_or_else(task_tool_authorization_error)?;
        if !binding.capabilities.contains(&if immediate {
            AgentToolCapability::TaskCreate
        } else {
            AgentToolCapability::TaskSchedule
        }) {
            return Err(task_tool_authorization_error());
        }
        let (creator, creator_graph_root) = {
            let mut actions = vec![];
            if params.parent_task_id.is_some() {
                actions.push(crate::authorization::ResourceAction::ChildTaskCreate);
            }
            if immediate && !attached {
                actions.push(crate::authorization::ResourceAction::TaskDetach);
            }
            let adapter = binding.adapter.lock().await;
            adapter
                .require_source_actions(actions)
                .map_err(crate::message::agent_action_tools::adapter_tool_error)?;
            (
                adapter.presentation_snapshot(),
                adapter.work_graph_root_execution_id().clone(),
            )
        };
        crate::message::agent_action_tools::current_agent_identity_source_fence(
            p,
            creator.agent_execution_id.as_str(),
        )
        .await
        .map_err(task_runtime_tool_error)?;
        let source_depth = if let Some(id) = &params.parent_task_id {
            store
                .get_task(id)
                .await
                .map_err(task_runtime_tool_error)?
                .and_then(|t| t.agent_specs.last().map(|s| s.depth))
                .ok_or_else(task_tool_authorization_error)?
        } else {
            0
        };
        let links = p
            .gateway_links
            .as_ref()
            .ok_or_else(task_tool_authorization_error)?;
        let peer = links
            .peers()
            .await
            .into_iter()
            .find(|g| g.machine.id == target.gateway_id)
            .ok_or_else(task_tool_authorization_error)?;
        let grant = store
            .link_grants(&peer.pairing, Some(&self.context.workspace_id))
            .await
            .map_err(task_runtime_tool_error)?
            .into_iter()
            .find(|g| g.remote.as_ref() == Some(&target.publication_id))
            .ok_or_else(task_tool_authorization_error)?;
        let scope_id = hex::encode(Sha256::digest(format!(
            "task-scope\0{}\0{}",
            grant.id, authorization.root_thread_id
        )));
        let call = invocation
            .idempotency_key
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or(&invocation.call_id);
        let request_id = hex::encode(Sha256::digest(format!(
            "task-dispatch\0{}\0{}\0{}",
            scope_id, self.context.turn_id, call
        )));
        if let TaskTriggerSpec::Dependency { policy } = &mut params.trigger.spec {
            if policy.depends_on_task_ids.len() > 128 {
                return Err(ToolError::invalid_arguments("Too many task dependencies"));
            }
            authorization
                .authorize_root_action(store, crate::authorization::ResourceAction::TaskRead)
                .await?;
            for id in &mut policy.depends_on_task_ids {
                let reference = store
                    .linked_task_reference(id)
                    .await
                    .map_err(task_runtime_tool_error)?
                    .ok_or_else(task_tool_authorization_error)?;
                if reference.revoked
                    || reference.pairing != peer.pairing
                    || reference.scope_id != scope_id
                    || reference.grant_id != grant.id
                {
                    return Err(task_tool_authorization_error());
                }
                *id = reference
                    .remote_task_id
                    .ok_or_else(task_tool_authorization_error)?;
            }
        }
        params.launch = Some(launch);
        let mut hash = Sha256::new();
        if !resources.is_empty() {
            hash.update(
                serde_json::to_vec(&resources)
                    .map_err(|_| ToolError::internal("Invalid selection"))?,
            );
        }
        hash.update(
            serde_json::to_vec(&params).map_err(|_| ToolError::internal("Cannot encode task"))?,
        );
        let fingerprint = hex::encode(hash.finalize());
        let draft = pioneer_crud::LinkedTaskReference {
            id: pioneer_crud::canonical_agent_id('K', &request_id),
            pairing: peer.pairing.clone(),
            workspace_id: self.context.workspace_id.clone(),
            scope_id,
            request_id,
            fingerprint,
            gateway_id: target.gateway_id,
            gateway_name: peer.machine.name,
            publication: target.publication_id,
            grant_id: grant.id,
            thread_id: self.context.thread_id.clone(),
            turn_id: self.context.turn_id.clone(),
            root_thread_id: authorization.root_thread_id.clone(),
            remote_task_id: None,
            anchor: None,
            revision: 0,
            revoked: false,
            revoke_pending: false,
            attached,
            parent_cancel_pending: false,
            run_id: None,
            observation: None,
        };
        if let Some(previous) = store
            .linked_task_by_request(&draft.pairing, &draft.request_id)
            .await
            .map_err(task_runtime_tool_error)?
        {
            if previous.revoked
                || previous.fingerprint != draft.fingerprint
                || previous.turn_id != draft.turn_id
                || previous.thread_id != draft.thread_id
                || previous.grant_id != draft.grant_id
                || previous.publication != draft.publication
                || previous.scope_id != draft.scope_id
                || previous.root_thread_id != draft.root_thread_id
            {
                return Err(task_tool_authorization_error());
            }
            if let Some(anchor) = &previous.anchor {
                let item: TaskTurnItem = serde_json::from_str(anchor)
                    .map_err(|_| ToolError::internal("Invalid receipt"))?;
                return Ok(function_output(linked_create_output(&previous, &item)));
            }
        }
        if !peer.tasks
            || (!resources.is_empty() && !peer.resources)
            || (attached && peer.attached == 0)
        {
            return Err(ToolError::execution_failed(
                "Gateway is offline or does not support the requested assignment mode",
            ));
        }
        let spec = params
            .agent_spec
            .as_mut()
            .ok_or_else(task_tool_authorization_error)?;
        if spec
            .prompt
            .input
            .as_ref()
            .is_some_and(|i| !i.attachments.is_empty() || !i.references.is_empty())
            || spec
                .context_policy
                .as_ref()
                .and_then(|p| p.custom_context.as_ref())
                .is_some_and(|i| !i.attachments.is_empty() || !i.references.is_empty())
        {
            return Err(ToolError::invalid_arguments(
                "Linked Tasks cannot transfer local attachments or references",
            ));
        }
        if let Some(policy) = &mut spec.context_policy {
            policy.include_artifacts = false;
        }
        let mut default_policy = crate::compaction::frozen::default_task_context_policy();
        default_policy.include_artifacts = false;
        let policy = params
            .agent_spec
            .as_ref()
            .and_then(|s| s.context_policy.as_ref())
            .unwrap_or(&default_policy);
        let history = p
            .capture_authorized_task_basis_prepared(
                store,
                &authorization.principal,
                &self.context.workspace_id,
                &self.context.thread_id,
                Some(&self.context.turn_id),
                None,
                Some(policy),
            )
            .await
            .map_err(task_runtime_tool_error)?;
        let context = linked_history(history.messages)
            .map_err(|_| ToolError::internal("Cannot encode Task context"))?;
        let source_permissions = store
            .get_turn_execution_security_snapshot(&self.context.turn_id)
            .await
            .map_err(task_runtime_tool_error)?
            .ok_or_else(task_tool_authorization_error)?
            .snapshot
            .permission_profile;
        params.workspace_id.clear();
        params.owner_kind = TaskOwnerKind::Workspace;
        params.owner_id = None;
        params.parent_task_id = None;
        params.created_by_thread_id = None;
        params.created_by_turn_id = None;
        params.delivery_policy = None;
        let launch = TaskLaunch {
            resources,
            creator: Some(creator),
            composer: None,
            creator_graph_root: Some(creator_graph_root),
            params,
            source_depth,
            context,
            source_permissions,
            backend: None,
            initiator: authority.initiating_principal_id().clone(),
            source_session: authority.initiating_session_id().clone(),
            source_root: authorization.root_thread_id.clone(),
            actions: authority.granted_action_names().to_vec(),
        };
        let _dispatch = p.linked_dispatch_lock(&draft.id).await.lock_owned().await;
        let reference = store
            .reserve_linked_task(draft)
            .await
            .map_err(task_runtime_tool_error)?;
        if let Some(anchor) = &reference.anchor {
            let item: TaskTurnItem =
                serde_json::from_str(anchor).map_err(|_| ToolError::internal("Invalid receipt"))?;
            return Ok(function_output(linked_create_output(&reference, &item)));
        }
        // A lost reply can race the first progress notification. Reuse the
        // original dispatch id, then read the committed assignment if necessary.
        let accepted = match p
            .forward_linked_task(&reference, TaskOperation::Create(Box::new(launch)))
            .await
        {
            Ok(TaskReply::Accepted(state)) => Some(state),
            Ok(_) => return Err(ToolError::execution_failed("Unexpected task receipt")),
            Err(_) => None,
        };
        let mut receipt = None;
        if let Some(state) = accepted {
            let webhook = state.webhook_url.clone();
            if let Ok(item) = p.record_linked_state(&reference, *state).await {
                receipt = Some((item, webhook));
            }
        }
        let (item, webhook) = match receipt {
            Some(receipt) => receipt,
            None if attached => (
                p.resolve_linked_creation(&reference)
                    .await
                    .map_err(task_runtime_tool_error)?,
                None,
            ),
            None => {
                let TaskReply::State(state) = p
                    .forward_linked_task(&reference, TaskOperation::State)
                    .await
                    .map_err(task_runtime_tool_error)?
                else {
                    return Err(ToolError::execution_failed(
                        "Gateway did not acknowledge this Task",
                    ));
                };
                let url = state.webhook_url.clone();
                (
                    p.record_linked_state(&reference, *state)
                        .await
                        .map_err(task_runtime_tool_error)?,
                    url,
                )
            }
        };
        let mut output = linked_create_output(&reference, &item);
        if let Some(url) = webhook {
            output["webhookUrl"] = json!(url);
        }
        Ok(function_output(output))
    }

    async fn handle_create(
        &self,
        invocation: ToolInvocation,
        authorization: &TaskToolAuthorizationScope,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        authorization
            .authorize_root_action(
                self.processor.crud_store.as_ref(),
                crate::authorization::ResourceAction::TaskCreate,
            )
            .await?;
        let input: TaskCreateToolInput = decode_tool_args(invocation.clone())?;
        if input.gateway_id.is_some() || input.publication_id.is_some() {
            return Box::pin(self.create_linked_task(invocation, authorization, input)).await;
        }
        let webhook_requested = matches!(input.trigger.as_ref(), Some(TaskTriggerToolInput::External { source, .. }) if source.trim() == "webhook");
        let requested_target_option_id = input.target_option_id.clone();
        let trigger_kind = input
            .trigger
            .as_ref()
            .map(TaskTriggerToolInput::kind)
            .unwrap_or(TaskTriggerKind::Immediate);
        // A cold receipt may skip launch resolution only for ordinary attached
        // creates. Other creates still go through their own admission checks.
        let api_create_receipt =
            !self.cli_replay && input.supports_api_create_receipt(trigger_kind);
        let inherits_launch = input.launch.is_none();
        let requested = input.launch.clone().unwrap_or_default();
        let resources = requested.resources(None)?;
        let requested_launch = requested.selection;
        let template_fingerprint = {
            let canonical = serde_json::to_vec(&input).map_err(|error| {
                ToolError::internal(format!("failed to fingerprint task_create: {error}"))
            })?;
            hex::encode(Sha256::digest(canonical))
        };
        let cache_key = self.mutation_cache_key(&invocation);
        let _mutation_guard = self.mutation_key_guard(cache_key.as_deref()).await;
        if let Some(mut output) = self
            .cached_or_prior_mutation_output(&invocation, cache_key.as_deref(), api_create_receipt)
            .await?
        {
            // A persisted historical tool response may contain a previous URL.
            // Strip it before checking today's task-read authority and host.
            if let Some(object) = output.as_object_mut() {
                object.remove("webhookUrl");
                object.remove("webhookScope");
            }
            if webhook_requested
                && let Some(task_id) = output
                    .get("taskId")
                    .and_then(JsonValue::as_str)
                    .map(str::to_owned)
            {
                // Creation grants alone do not authorize a later secret read.
                if authorization
                    .authorize_task(
                        self.processor.crud_store.as_ref(),
                        &task_id,
                        crate::authorization::ResourceAction::TaskRead,
                    )
                    .await
                    .is_ok()
                {
                    let response = self
                        .processor
                        .task_runtime
                        .service()
                        .get_task(TaskGetParams { task_id })
                        .await
                        .map_err(task_runtime_tool_error)?;
                    enrich_task_webhook_output(
                        self.processor.as_ref(),
                        &response.triggers,
                        &mut output,
                    )
                    .await
                    .map_err(|_| ToolError::execution_failed("task_operation_failed"))?;
                }
            }
            return Ok(function_output(output));
        }
        let inherit_current_model = matches!(
            requested_launch.profile,
            AgentToolProfileChoice::InheritParent
        );
        let (requested_launch, selected_profile) =
            crate::message::agent_action_tools::resolve_tool_launch(
                self.processor.as_ref(),
                &pioneer_agent::TurnToolContext {
                    workspace_id: self.context.workspace_id.clone(),
                    thread_id: self.context.thread_id.clone(),
                    turn_id: self.context.turn_id.clone(),
                },
                requested_launch,
                &invocation.call_id,
            )
            .await?;
        let mut requested_launch = requested_launch;
        let mut server_launch = requested_launch.clone().into_server_selection();
        if !resources.is_empty() {
            self.processor
                .prepare_resource_request(
                    &self.context.workspace_id,
                    &resources,
                    &mut server_launch,
                )
                .await
                .map_err(|_| {
                    ToolError::invalid_arguments("Task resources changed or unavailable")
                })?;
            // The action adapter authorizes the same native grant that is persisted.
            requested_launch.skill_ids = server_launch.execution.skill_ids.clone();
            requested_launch.mcp_server_ids = server_launch.execution.mcp_server_ids.clone();
        }

        let mut params = self.create_params(input, authorization).await?;
        let agent_binding = self
            .processor
            .agent_action_binding(self.context.turn_id.as_str())
            .await
            .ok_or_else(task_tool_authorization_error)?;
        let nested_task = params.parent_task_id.is_some();
        let immediate_detached = trigger_kind == TaskTriggerKind::Immediate
            && params
                .lifecycle_policy
                .as_ref()
                .map(|policy| policy.attachment)
                .unwrap_or_else(|| {
                    pioneer_tasks::default_lifecycle_policy(
                        trigger_kind,
                        params.created_by_turn_id.is_some(),
                    )
                    .attachment
                })
                == TaskAttachmentMode::Detached;
        let mut create_context = pioneer_tasks::TaskCreateContext::default();
        // Agent-authored Task creation is bound to the exact execution that
        // owns this turn.  Do not reuse the initiating human principal as the
        // durable creator when the execution-bound action adapter is present.
        let mut routed_task_return = None;
        let binding = agent_binding;
        let required_capability = if trigger_kind == TaskTriggerKind::Immediate {
            AgentToolCapability::TaskCreate
        } else {
            AgentToolCapability::TaskSchedule
        };
        if !binding.capabilities.contains(&required_capability) {
            return Err(task_tool_authorization_error());
        }
        let execution_id = {
            let adapter = binding.adapter.lock().await;
            adapter.execution_id().as_str().to_owned()
        };
        let source_fence = crate::message::agent_action_tools::current_agent_identity_source_fence(
            self.processor.as_ref(),
            execution_id.as_str(),
        )
        .await
        .map_err(|error| {
            ToolError::execution_failed(format!(
                "Agent identity source revalidation failed: {error:#}"
            ))
        })?;
        let mut adapter = binding.adapter.lock().await;
        let launch_options = adapter.install_selected_launch_profiles(vec![selected_profile]);
        let mut server_required_actions = Vec::new();
        if nested_task {
            server_required_actions.push(crate::authorization::ResourceAction::ChildTaskCreate);
        }
        if immediate_detached {
            server_required_actions.push(crate::authorization::ResourceAction::TaskDetach);
        }
        adapter
            .require_source_actions(server_required_actions)
            .map_err(crate::message::agent_action_tools::adapter_tool_error)?;
        let snapshot = adapter.presentation_snapshot();
        create_context.actor_id = Some(snapshot.agent_execution_id.to_string());
        create_context.creator_presentation_snapshot = Some(snapshot);
        let creator_work_graph_root_execution_id =
            adapter.work_graph_root_execution_id().to_string();
        create_context.creator_work_graph_root_execution_id =
            Some(creator_work_graph_root_execution_id.clone());
        if trigger_kind == TaskTriggerKind::Immediate {
            create_context.work_graph_root_execution_id =
                Some(creator_work_graph_root_execution_id);
        }
        let (identity, profile) = if matches!(
            server_launch.agent,
            pioneer_protocol::AgentIdentitySelection::ServerDerivedEphemeral { .. }
        ) {
            adapter
                .resolve_ephemeral_task_launch(&server_launch, invocation.call_id.as_str())
                .map_err(crate::message::agent_action_tools::adapter_tool_error)?
        } else {
            adapter
                .resolve_task_launch(&server_launch)
                .map_err(crate::message::agent_action_tools::adapter_tool_error)?
        };
        crate::message::agent_action_tools::validate_new_launch_model(
            self.processor.as_ref(),
            &pioneer_agent::TurnToolContext {
                workspace_id: self.context.workspace_id.clone(),
                thread_id: self.context.thread_id.clone(),
                turn_id: self.context.turn_id.clone(),
            },
            &profile,
            server_launch.execution.reasoning.as_ref(),
            &self
                .processor
                .load_turn_execution_authorization_context(&self.context.turn_id)
                .await
                .map_err(|_| task_tool_authorization_error())?,
            inherit_current_model,
        )
        .await?;
        if let Some(spec) = &mut params.agent_spec {
            spec.model = Some(profile.model_id.clone());
            spec.model_provider = Some(profile.provider_id.clone());
        }
        if inherits_launch {
            create_context.codex_model_options =
                crate::message::agent_action_tools::inherited_codex_model_options(
                    self.processor.as_ref(),
                    &pioneer_agent::TurnToolContext {
                        workspace_id: self.context.workspace_id.clone(),
                        thread_id: self.context.thread_id.clone(),
                        turn_id: self.context.turn_id.clone(),
                    },
                    &profile,
                )
                .await?;
        }
        create_context.resolved_launch_identity = Some(identity);
        create_context.resolved_launch_profile = Some(profile);
        crate::compaction::native_budget::freeze_task_context(
            self.processor.as_ref(),
            &self.context.workspace_id,
            Some(&self.context.turn_id),
            inherits_launch,
            &mut create_context,
        )
        .await
        .map_err(|error| {
            if error.is::<crate::compaction::native_budget::InheritedContextAuthorityChanged>() {
                ToolError::execution_failed("agent_execution_profile_unavailable")
            } else {
                ToolError::execution_failed(format!("Native Task context: {error:#}"))
            }
        })?;
        let target_option_id = requested_target_option_id
            .clone()
            .unwrap_or_else(|| adapter.current_target_option_id());

        let (tool, arguments) = if trigger_kind == TaskTriggerKind::Immediate {
            (
                AgentModelToolName::CreateTask,
                serde_json::to_value(AgentTaskToolInput {
                    target_option_id: target_option_id.clone(),
                    task_template_id: template_fingerprint,
                    launch: requested_launch.clone(),
                }),
            )
        } else {
            (
                AgentModelToolName::ScheduleTask,
                serde_json::to_value(AgentScheduleTaskToolInput {
                    target_option_id,
                    task_template_id: template_fingerprint,
                    schedule_option_id: format!("server-trigger:{trigger_kind:?}"),
                    launch: requested_launch.clone(),
                }),
            )
        };
        let arguments = arguments.map_err(|error| {
            ToolError::internal(format!("failed to encode canonical Task action: {error}"))
        })?;
        let intent = adapter
            .intent_from_model_call(
                invocation.call_id.as_str(),
                tool,
                arguments,
                Some(&launch_options),
            )
            .map_err(crate::message::agent_action_tools::adapter_tool_error)?
            .ok_or_else(task_tool_authorization_error)?;
        let prepared = adapter
            .prepare(&intent)
            .map_err(crate::message::agent_action_tools::adapter_tool_error)?;
        if let (Some(identity), Some(profile)) = (
            create_context.resolved_launch_identity.as_ref(),
            create_context.resolved_launch_profile.as_ref(),
        ) {
            create_context.agent_authorization_grant = Some(
                adapter
                    .task_authorization_grant_seed(&prepared, identity, profile)
                    .map_err(crate::message::agent_action_tools::adapter_tool_error)?,
            );
        }
        let policy_fingerprint = adapter.policy_fingerprint().to_owned();
        let policy_generation = adapter.current_policy_generation();
        let mut plan = adapter
            .prepare_commit(
                &prepared,
                None,
                policy_fingerprint.as_str(),
                policy_generation,
            )
            .map_err(crate::message::agent_action_tools::adapter_tool_error)?;
        crate::message::agent_action_tools::apply_current_identity_source_fence(
            &mut plan,
            &source_fence,
        );
        self.bind_mutation_receipt(&invocation, &mut plan, api_create_receipt)?;
        match prepared.normalized.target.as_ref() {
            Some(pioneer_protocol::AgentStartTarget::CurrentThread) | None => {}
            Some(pioneer_protocol::AgentStartTarget::SameCapsuleThread { thread_id }) => {
                create_context.execution_destination_thread_id = Some(thread_id.clone());
            }
            Some(pioneer_protocol::AgentStartTarget::RoutedThread {
                route_id,
                thread_id,
            }) => {
                let route = prepared
                    .route
                    .as_ref()
                    .ok_or_else(task_tool_authorization_error)?;
                if route.route_id != route_id.as_str() || route.destination_thread_id != *thread_id
                {
                    return Err(task_tool_authorization_error());
                }
                validate_routed_task_disclosure(&params, route.disclosure)?;
                create_context.execution_destination_thread_id = Some(thread_id.clone());
                create_context.execution_route_id = Some(route.route_id.clone());
                create_context.execution_route_receipt_json = plan.input.route_receipt_json.clone();
                create_context.execution_route_expires_at_millis = route.expires_at_millis;
                routed_task_return = route
                    .return_route_id
                    .as_ref()
                    .map(|return_route_id| (route.route_id.clone(), return_route_id.clone()));
            }
        }
        let inherit_capabilities =
            inherits_task_capabilities(trigger_kind, prepared.normalized.target.as_ref());
        let mut persisted_launch = server_launch.clone();
        if inherit_capabilities {
            let capabilities = self
                .merged_immediate_task_capabilities(&server_launch)
                .await?;
            crate::message::agent_action_tools::pin_immediate_task_capabilities(
                &mut persisted_launch,
                &capabilities.0,
            )
            .map_err(|error| {
                ToolError::invalid_arguments(format!(
                    "invalid immediate Task capabilities: {error:#}"
                ))
            })?;
            if capabilities.1.iter().any(|cap| {
                matches!(
                    cap.kind,
                    pioneer_protocol::TurnCapabilityKind::Plugin { .. }
                        | pioneer_protocol::TurnCapabilityKind::App { .. }
                )
            }) {
                persisted_launch.execution.selected_capabilities = capabilities.1;
            }
        }
        params.launch = Some(persisted_launch.clone());
        create_context.launch_selection = Some(persisted_launch);
        let execution_admission = authorization
            .authorize_execution_intent(
                self.processor.as_ref(),
                &params,
                create_context.resolved_launch_profile.as_ref(),
            )
            .await?;
        let agent_action_projection = plan.projection;
        create_context.agent_action_commit = Some(plan.input);
        if let Some((ingress_route_id, return_route_id)) = routed_task_return {
            let database = self.processor.crud_store.database_connection();
            let ingress = pioneer_crud::load_agent_delegation_route(&database, &ingress_route_id)
                .await
                .map_err(|_| task_tool_authorization_error())?
                .ok_or_else(task_tool_authorization_error)?;
            let return_route =
                pioneer_crud::load_agent_delegation_route(&database, &return_route_id)
                    .await
                    .map_err(|_| task_tool_authorization_error())?
                    .ok_or_else(task_tool_authorization_error)?;
            let ingress = pioneer_crud::agent_delegation_route_projection(&ingress)
                .map_err(|_| task_tool_authorization_error())?;
            let return_route = pioneer_crud::agent_delegation_route_projection(&return_route)
                .map_err(|_| task_tool_authorization_error())?;
            let now_millis = pioneer_crud::utc_now().timestamp_millis();
            let selected_identity = create_context
                .resolved_launch_identity
                .as_ref()
                .ok_or_else(task_tool_authorization_error)?;
            if return_route.kind != pioneer_protocol::AgentRouteKind::IdentityBound
                || return_route.source_agent_identity_id != selected_identity.id
                || !ingress.can_return_result_via(&return_route, Some(now_millis))
            {
                return Err(task_tool_authorization_error());
            }
            if let Some(policy) = params.delivery_policy.as_ref()
                && policy.include_result
                && !return_route.disclosure.permits_result_format(policy.format)
            {
                return Err(task_tool_authorization_error());
            }
            if params.delivery_policy.as_ref().is_some_and(|policy| {
                policy.mode == TaskDeliveryMode::Thread
                    && policy.thread_id.as_deref()
                        != Some(return_route.destination_thread_id.as_str())
            }) {
                return Err(task_tool_authorization_error());
            }
            let return_facts =
                crate::authorization::AgentRouteFacts::from_projection(&return_route)
                    .map_err(|_| task_tool_authorization_error())?;
            if params.delivery_policy.as_ref().is_some_and(|policy| {
                matches!(
                    policy.mode,
                    TaskDeliveryMode::Thread | TaskDeliveryMode::UserNotification
                )
            }) {
                create_context.delivery_route_id = Some(return_route.id.to_string());
                create_context.delivery_route_receipt_json =
                    Some(crate::authorization::safe_route_receipt(
                        &return_facts,
                        pioneer_protocol::AgentActionKind::DeliverResult,
                    ));
                create_context.delivery_route_expires_at_millis = return_route.expires_at;
            }
        }
        // Freeze after the adapter resolves and authorizes the destination.
        // A routed Task inherits that admitted parent, never the creator's
        // unrelated capsule. The service commits the seed with the TaskRun.
        let prepared = self
            .processor
            .task_create_context_for_destination(
                &params,
                create_context.execution_destination_thread_id.as_deref(),
                Some(&authorization.principal),
            )
            .await
            .map_err(|error| {
                ToolError::execution_failed(format!(
                    "failed to freeze accepted Task context: {error:#}"
                ))
            })?;
        attach_task_conversation(&mut create_context, prepared);
        create_context.execution_admission = execution_admission;
        if let Some(seed) = create_context.execution_admission.as_ref() {
            self.processor
                .validate_task_execution_admission_seed(seed)
                .await
                .map_err(|_| task_tool_authorization_error())?;
        }
        authorization
            .authorize_subscription(
                self.processor.crud_store.as_ref(),
                &params.trigger.spec,
                None,
            )
            .await?;
        if params.trigger.spec.subscription().is_some()
            && create_context
                .execution_admission
                .as_ref()
                .is_none_or(|admission| admission.root_thread_id != authorization.root_thread_id)
        {
            return Err(task_tool_authorization_error());
        }
        if is_webhook_trigger(&params.trigger.spec) {
            // The stable mutation identity survives a failed task commit and a
            // tool retry. Provision outside the serialized task transaction.
            let mut fingerprint = Sha256::new();
            for value in [
                self.context.workspace_id.as_str(),
                self.context.turn_id.as_str(),
                cache_key.as_deref().unwrap_or(invocation.call_id.as_str()),
            ] {
                fingerprint.update((value.len() as u64).to_be_bytes());
                fingerprint.update(value.as_bytes());
            }
            let secret_ref = hex::encode(fingerprint.finalize());
            self.processor
                .gateway_secrets()
                .ensure_webhook_secret(&secret_ref)
                .map_err(|_| ToolError::execution_failed("task_operation_failed"))?;
            create_context.webhook_secret_ref = Some(secret_ref);
        }
        let service = self.processor.task_runtime.service();
        let response =
            match task_tool_fresh_task(
                async move { service.create_task(create_context, params).await },
            )
            .await
            {
                Ok(response) => response.map_err(task_runtime_tool_error)?,
                Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
                Err(error) => {
                    return Err(ToolError::execution_failed(format!(
                        "task_create worker failed: {error}"
                    )));
                }
            };
        let anchor = self.persist_task_anchor(response.task.id.as_str()).await?;
        let mut output = task_create_tool_output(&response, &anchor);
        if let Some(object) = output.as_object_mut() {
            object.insert(
                "agentAction".to_owned(),
                serde_json::to_value(crate::authorization::BoundAgentActionAdapter::safe_result(
                    &agent_action_projection,
                ))
                .map_err(|error| {
                    ToolError::internal(format!("failed to encode agent action result: {error}"))
                })?,
            );
        }
        self.cache_mutation_output(cache_key.as_deref(), &output)
            .await;
        enrich_task_webhook_output(
            self.processor.as_ref(),
            std::slice::from_ref(&response.trigger),
            &mut output,
        )
        .await
        .map_err(|_| ToolError::execution_failed("task_operation_failed"))?;
        Ok(function_output(output))
    }

    async fn handle_wait(
        &self,
        invocation: ToolInvocation,
        authorization: &TaskToolAuthorizationScope,
        trace: pioneer_tools::ToolEventTrace,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        let attempt_id = invocation.attempt_id;
        let input: TaskWaitToolInput = decode_tool_args(invocation)?;
        let mut params = input.into_params()?;

        if !params.return_completed && !params.return_pending {
            params.return_completed = true;
            params.return_pending = true;
        }
        let signature = TaskWaitSignature::from_params(&params);
        let changes = self.processor.linked_task_changes(&self.context.turn_id);
        let links = authorization
            .authorize_wait_targets(self.processor.crud_store.as_ref(), &mut params)
            .await?;
        for r in &links {
            self.processor
                .check_reference(r)
                .await
                .map_err(task_runtime_tool_error)?;
        }

        if let Some(guard_output) = self
            .non_waitable_scheduled_guard(&signature, &params, &links)
            .await?
        {
            return Ok(function_output(guard_output));
        }

        let confirmed_activity: pioneer_tasks::TaskWaitActivityObserver = Arc::new(move || {
            trace.emit_heartbeat(attempt_id);
        });
        let (response, extra) = self
            .processor
            .task_runtime
            .service()
            .wait_tasks_with_links(
                authorization.wait_context(Some(confirmed_activity)),
                params,
                &links,
                Some(changes),
            )
            .await
            .map_err(task_runtime_tool_error)?;
        let mut review_content = self.wait_result_content(&response).await?;
        // Inline at most one authorized page. Other candidates remain readable
        // with task_result. A slow peer must not extend the observation deadline.
        if let Some(candidate) = extra.iter().find_map(AttachedObservation::candidate)
            && let Some((id, remote)) = candidate
                .strip_prefix("linked/")
                .and_then(|s| s.split_once('/'))
            && let Ok(Ok(page)) = tokio::time::timeout(
                std::time::Duration::from_millis(250),
                self.linked_review(
                    authorization,
                    id,
                    pioneer_protocol::linked_tasks::ReviewOperation::Read {
                        candidate_id: remote.to_owned(),
                        cursor: None,
                        max_bytes: crate::task_projection::DEFAULT_TASK_REVIEW_CONTENT_BYTES,
                    },
                ),
            )
            .await
            && let Some(value) = page.get("reviewContent")
            && let Ok(content) = serde_json::from_value::<PublicTaskReviewContent>(value.clone())
        {
            review_content.insert(candidate.to_owned(), content);
        }
        Ok(function_output(if extra.is_empty() {
            task_wait_tool_output(&response, &signature, &review_content)
        } else {
            task_wait_output_with_links(&response, &signature, &review_content, &extra)
        }))
    }

    async fn non_waitable_scheduled_guard(
        &self,
        signature: &TaskWaitSignature,
        params: &pioneer_protocol::TaskWaitParams,
        links: &[LinkedTaskReference],
    ) -> Result<Option<JsonValue>, ToolError> {
        if params.task_ids.is_empty() {
            return Ok(None);
        }

        let mut snapshot_params = params.clone();
        snapshot_params.timeout_ms = Some(0);
        snapshot_params.return_completed = true;
        snapshot_params.return_pending = true;
        let snapshot = self
            .processor
            .task_runtime
            .service()
            .get_wait_state_snapshot(snapshot_params)
            .await
            .map_err(task_runtime_tool_error)?;

        if snapshot.non_waitable.is_empty() {
            return Ok(None);
        }
        let non_waitable_ids = snapshot
            .non_waitable
            .iter()
            .map(|item| item.item.task.id.as_str())
            .collect::<BTreeSet<_>>();
        let waitable_task_ids = params
            .task_ids
            .iter()
            .filter(|task_id| !non_waitable_ids.contains(task_id.as_str()))
            .chain(links.iter().map(|r| &r.id))
            .cloned()
            .collect::<Vec<_>>();
        let non_waitable = snapshot
            .non_waitable
            .iter()
            .map(non_waitable_guard_item_output)
            .collect::<Vec<_>>();

        Ok(Some(task_wait_non_waitable_output(
            signature,
            non_waitable,
            waitable_task_ids,
            !params.run_ids.is_empty(),
        )))
    }

    async fn handle_accept(
        &self,
        invocation: ToolInvocation,
        authorization: &TaskToolAuthorizationScope,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        let input: TaskAcceptToolInput = decode_tool_args(invocation.clone())?;
        let mut params = input.into_params()?;
        if let Some((id, candidate)) = params
            .candidate_id
            .strip_prefix("linked/")
            .and_then(|s| s.split_once('/'))
        {
            if id != params.task_id || candidate.is_empty() {
                return Err(task_tool_authorization_error());
            }
            let id = id.to_owned();
            params.candidate_id = candidate.to_owned();
            let value = self
                .linked_review(
                    authorization,
                    &id,
                    pioneer_protocol::linked_tasks::ReviewOperation::Accept(params),
                )
                .await?;
            return Ok(function_output(value));
        }
        authorization
            .authorize_task(
                self.processor.crud_store.as_ref(),
                params.task_id.as_str(),
                crate::authorization::ResourceAction::TaskReview,
            )
            .await?;
        let cache_key = self.mutation_cache_key(&invocation);
        let _mutation_guard = self.mutation_key_guard(cache_key.as_deref()).await;
        if let Some(output) = self
            .cached_or_prior_mutation_output(&invocation, cache_key.as_deref(), false)
            .await?
        {
            return Ok(function_output(output));
        }

        let action_plan = self
            .prepare_bound_task_action(
                &invocation,
                AgentModelToolName::ReviewTask,
                serde_json::to_value(AgentReviewTaskToolInput {
                    task_id: params.task_id.clone(),
                    decision: AgentReviewDecision::Accept,
                })
                .map_err(|error| {
                    ToolError::internal(format!("failed to encode task_accept action: {error}"))
                })?,
                AgentToolCapability::TaskReview,
            )
            .await?;

        let service = self.processor.task_runtime.service();
        let mut context = pioneer_tasks::TaskMutationContext::parent_agent(
            self.context.thread_id.clone(),
            self.context.turn_id.clone(),
        );
        context.actor_id = Some(
            action_plan
                .as_ref()
                .ok_or_else(task_tool_authorization_error)?
                .projection
                .execution_id
                .as_str()
                .to_owned(),
        );
        context.agent_action_commit = action_plan.as_ref().map(|plan| plan.input.clone());
        let response = match task_tool_fresh_task(async move {
            service.accept_task_result_candidate(context, params).await
        })
        .await
        {
            Ok(response) => response.map_err(task_runtime_tool_error)?,
            Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
            Err(error) => {
                return Err(ToolError::execution_failed(format!(
                    "task_accept worker failed: {error}"
                )));
            }
        };
        let final_answer_allowed = self.final_answer_allowed_after_accept(&response).await;
        let mut output = task_accept_tool_output(&response, final_answer_allowed);
        Self::attach_agent_action_result(&mut output, action_plan.as_ref())?;
        self.cache_mutation_output(cache_key.as_deref(), &output)
            .await;
        Ok(function_output(output))
    }

    async fn final_answer_allowed_after_accept(&self, response: &TaskAcceptResponse) -> bool {
        if !response.task.status.is_terminal() {
            return false;
        }
        attached_tasks_for_turn(&self.processor, &self.context)
            .await
            .map(|tasks| tasks.into_iter().all(|task| task.status.is_terminal()))
            .unwrap_or(false)
    }

    async fn handle_revise(
        &self,
        invocation: ToolInvocation,
        authorization: &TaskToolAuthorizationScope,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        let input: TaskReviseToolInput = decode_tool_args(invocation.clone())?;
        let mut params = input.into_params()?;
        if let Some((id, candidate)) = params
            .candidate_id
            .strip_prefix("linked/")
            .and_then(|s| s.split_once('/'))
        {
            if id != params.task_id || candidate.is_empty() {
                return Err(task_tool_authorization_error());
            }
            let id = id.to_owned();
            params.candidate_id = candidate.to_owned();
            let value = self
                .linked_review(
                    authorization,
                    &id,
                    pioneer_protocol::linked_tasks::ReviewOperation::Revise(params),
                )
                .await?;
            return Ok(function_output(value));
        }
        authorization
            .authorize_task(
                self.processor.crud_store.as_ref(),
                params.task_id.as_str(),
                crate::authorization::ResourceAction::TaskReview,
            )
            .await?;
        let cache_key = self.mutation_cache_key(&invocation);
        let _mutation_guard = self.mutation_key_guard(cache_key.as_deref()).await;
        if let Some(output) = self
            .cached_or_prior_mutation_output(&invocation, cache_key.as_deref(), false)
            .await?
        {
            return Ok(function_output(output));
        }

        let action_plan = self
            .prepare_bound_task_action(
                &invocation,
                AgentModelToolName::ReviewTask,
                serde_json::to_value(AgentReviewTaskToolInput {
                    task_id: params.task_id.clone(),
                    decision: AgentReviewDecision::RequestChanges,
                })
                .map_err(|error| {
                    ToolError::internal(format!("failed to encode task_revise action: {error}"))
                })?,
                AgentToolCapability::TaskReview,
            )
            .await?;

        let service = self.processor.task_runtime.service();
        let executor = self.processor.task_agent_executor.clone();
        let mut context = pioneer_tasks::TaskMutationContext::parent_agent(
            self.context.thread_id.clone(),
            self.context.turn_id.clone(),
        );
        context.actor_id = Some(
            action_plan
                .as_ref()
                .ok_or_else(task_tool_authorization_error)?
                .projection
                .execution_id
                .as_str()
                .to_owned(),
        );
        context.agent_action_commit = action_plan.as_ref().map(|plan| plan.input.clone());
        let response = match task_tool_fresh_task(async move {
            let revised = service
                .revise_task_result_candidate(context, params)
                .await?;
            executor.dispatch_revision_turn(revised).await
        })
        .await
        {
            Ok(response) => response.map_err(task_runtime_tool_error)?,
            Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
            Err(error) => {
                return Err(ToolError::execution_failed(format!(
                    "task_revise worker failed: {error}"
                )));
            }
        };
        let mut output = task_revise_tool_output(&response);
        Self::attach_agent_action_result(&mut output, action_plan.as_ref())?;
        self.cache_mutation_output(cache_key.as_deref(), &output)
            .await;
        Ok(function_output(output))
    }

    async fn handle_cancel(
        &self,
        invocation: ToolInvocation,
        authorization: &TaskToolAuthorizationScope,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        let input: TaskCancelToolInput = decode_tool_args(invocation.clone())?;
        let params = input.into_params()?;
        if let Some(output) = self
            .linked_control(
                authorization,
                &params.task_id,
                crate::authorization::ResourceAction::TaskCancel,
                None,
            )
            .await?
        {
            return Ok(function_output(output));
        }
        authorization
            .authorize_task(
                self.processor.crud_store.as_ref(),
                params.task_id.as_str(),
                crate::authorization::ResourceAction::TaskCancel,
            )
            .await?;
        let cache_key = self.mutation_cache_key(&invocation);
        let _mutation_guard = self.mutation_key_guard(cache_key.as_deref()).await;
        if let Some(output) = self
            .cached_or_prior_mutation_output(&invocation, cache_key.as_deref(), false)
            .await?
        {
            return Ok(function_output(output));
        }
        let action_plan = self
            .prepare_bound_task_action(
                &invocation,
                AgentModelToolName::ControlTask,
                serde_json::to_value(AgentControlTaskToolInput {
                    task_id: params.task_id.clone(),
                    control: AgentTaskControl::Cancel,
                })
                .map_err(|error| {
                    ToolError::internal(format!("failed to encode task_cancel action: {error}"))
                })?,
                AgentToolCapability::TaskControl,
            )
            .await?;
        let mut mutation_context = authorization.mutation_context(&self.context);
        mutation_context.agent_action_commit = action_plan.as_ref().map(|plan| plan.input.clone());
        let response = self
            .processor
            .task_runtime
            .service()
            .cancel_task(mutation_context, params)
            .await
            .map_err(task_runtime_tool_error)?;
        let mut output = json!({ "task": task_summary(&response.task) });
        Self::attach_agent_action_result(&mut output, action_plan.as_ref())?;
        self.cache_mutation_output(cache_key.as_deref(), &output)
            .await;
        Ok(function_output(output))
    }

    async fn handle_finish(
        &self,
        invocation: ToolInvocation,
        authorization: &TaskToolAuthorizationScope,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        let input: TaskFinishToolInput = decode_tool_args(invocation.clone())?;
        let params = input.into_params()?;
        authorization
            .authorize_task(
                self.processor.crud_store.as_ref(),
                params.task_id.as_str(),
                crate::authorization::ResourceAction::TaskScheduleManage,
            )
            .await?;
        let cache_key = self.mutation_cache_key(&invocation);
        let _mutation_guard = self.mutation_key_guard(cache_key.as_deref()).await;
        if let Some(mut output) = self
            .cached_or_prior_mutation_output(&invocation, cache_key.as_deref(), false)
            .await?
        {
            // Durable CLI receipts survive handler reconstruction but carry
            // only mutation references. Preserve that receipt and restore the
            // finish response from the exact task authorized above, without
            // repeating the mutation or its queue cleanup.
            if output.get("alreadyCommitted").and_then(JsonValue::as_bool) == Some(true)
                && output.get("task").is_none()
            {
                let response = self
                    .processor
                    .crud_store
                    .get_task(params.task_id.as_str())
                    .await
                    .map_err(task_runtime_tool_error)?
                    .ok_or_else(task_tool_authorization_error)?;
                output["task"] = task_summary(&response.task);
                output["alreadyFinished"] = json!(response.task.status.is_terminal());
                self.cache_mutation_output(cache_key.as_deref(), &output)
                    .await;
            }
            return Ok(function_output(output));
        }
        let action_plan = self
            .prepare_bound_task_action(
                &invocation,
                AgentModelToolName::ControlTask,
                serde_json::to_value(AgentControlTaskToolInput {
                    task_id: params.task_id.clone(),
                    control: AgentTaskControl::Finish,
                })
                .map_err(|error| {
                    ToolError::internal(format!("failed to encode task_finish action: {error}"))
                })?,
                AgentToolCapability::TaskControl,
            )
            .await?;
        let mut mutation_context = authorization.mutation_context(&self.context);
        mutation_context.agent_action_commit = action_plan.as_ref().map(|plan| plan.input.clone());
        let response = self
            .processor
            .task_runtime
            .service()
            .finish_task(mutation_context, params)
            .await
            .map_err(task_runtime_tool_error)?;
        let mut output = json!({
            "task": task_summary(&response.task),
            "alreadyFinished": response.already_finished,
        });
        Self::attach_agent_action_result(&mut output, action_plan.as_ref())?;
        self.cache_mutation_output(cache_key.as_deref(), &output)
            .await;
        Ok(function_output(output))
    }

    async fn handle_update(
        &self,
        invocation: ToolInvocation,
        authorization: &TaskToolAuthorizationScope,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        let input: TaskUpdateToolInput = decode_tool_args(invocation.clone())?;
        let task_id = validate_entity_id(input.task_id.clone(), "taskId")?;
        authorization
            .authorize_task(
                self.processor.crud_store.as_ref(),
                task_id.as_str(),
                crate::authorization::ResourceAction::TaskScheduleManage,
            )
            .await?;
        let reviewer_context = if input.revision_budget.is_some() {
            authorization
                .authorize_task(
                    self.processor.crud_store.as_ref(),
                    task_id.as_str(),
                    crate::authorization::ResourceAction::TaskReview,
                )
                .await?;
            Some(
                self.bound_task_actor_context(AgentToolCapability::TaskReview)
                    .await?
                    .ok_or_else(task_tool_authorization_error)?,
            )
        } else {
            None
        };
        let mut params = self.update_params(input).await?;
        if let Some(trigger) = &params.trigger {
            authorization
                .authorize_subscription(
                    self.processor.crud_store.as_ref(),
                    &trigger.spec,
                    Some(&params.task_id),
                )
                .await?;
        }
        if let Some(policy) = params.delivery_policy.as_mut() {
            crate::task_delivery_policy::resolve_task_delivery_policy(
                policy,
                crate::task_delivery_policy::TaskDeliveryThreadContext {
                    current_thread_id: Some(self.context.thread_id.as_str()),
                    origin_thread_id: Some(authorization.root_thread_id.as_str()),
                    collaboration_root_thread_id: Some(authorization.root_thread_id.as_str()),
                },
            )
            .map_err(|error| ToolError::invalid_arguments(error.to_string()))?;
        }
        authorization
            .authorize_delivery_policy(
                self.processor.crud_store.as_ref(),
                params.delivery_policy.as_ref(),
            )
            .await?;
        let cache_key = self.mutation_cache_key(&invocation);
        let _mutation_guard = self.mutation_key_guard(cache_key.as_deref()).await;
        if let Some(output) = self
            .cached_or_prior_mutation_output(&invocation, cache_key.as_deref(), false)
            .await?
        {
            return Ok(function_output(output));
        }
        let action_plan = self
            .prepare_bound_task_action(
                &invocation,
                AgentModelToolName::ControlTask,
                serde_json::to_value(AgentControlTaskToolInput {
                    task_id: params.task_id.clone(),
                    control: AgentTaskControl::Update,
                })
                .map_err(|_| ToolError::internal("task control encoding failed"))?,
                AgentToolCapability::TaskControl,
            )
            .await?;
        if reviewer_context.is_some() && action_plan.is_none() {
            return Err(task_tool_authorization_error());
        }
        let mut mutation_context =
            reviewer_context.unwrap_or_else(|| authorization.mutation_context(&self.context));
        mutation_context.agent_action_commit = action_plan.as_ref().map(|plan| plan.input.clone());
        let response = self
            .processor
            .task_runtime
            .service()
            .update_task(mutation_context, params)
            .await
            .map_err(task_runtime_tool_error)?;
        let mut output = task_update_tool_output(&response);
        Self::attach_agent_action_result(&mut output, action_plan.as_ref())?;
        self.cache_mutation_output(cache_key.as_deref(), &output)
            .await;
        Ok(function_output(output))
    }

    async fn handle_detach(
        &self,
        invocation: ToolInvocation,
        authorization: &TaskToolAuthorizationScope,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        let input: TaskIdToolInput = decode_tool_args(invocation.clone())?;
        let params = input.into_detach_params()?;
        if let Some(output) = self
            .linked_control(
                authorization,
                &params.task_id,
                crate::authorization::ResourceAction::TaskDetach,
                Some(&invocation),
            )
            .await?
        {
            return Ok(function_output(output));
        }
        authorization
            .authorize_task(
                self.processor.crud_store.as_ref(),
                params.task_id.as_str(),
                crate::authorization::ResourceAction::TaskDetach,
            )
            .await?;
        let cache_key = self.mutation_cache_key(&invocation);
        let _mutation_guard = self.mutation_key_guard(cache_key.as_deref()).await;
        if let Some(output) = self
            .cached_or_prior_mutation_output(&invocation, cache_key.as_deref(), false)
            .await?
        {
            return Ok(function_output(output));
        }
        let action_plan = self
            .prepare_bound_task_action(
                &invocation,
                AgentModelToolName::ControlTask,
                serde_json::to_value(AgentControlTaskToolInput {
                    task_id: params.task_id.clone(),
                    control: AgentTaskControl::Detach,
                })
                .map_err(|error| {
                    ToolError::internal(format!("failed to encode task_detach action: {error}"))
                })?,
                AgentToolCapability::TaskControl,
            )
            .await?;
        let mut mutation_context = authorization.mutation_context(&self.context);
        mutation_context.agent_action_commit = action_plan.as_ref().map(|plan| plan.input.clone());
        let response = self
            .processor
            .task_runtime
            .service()
            .detach_task(mutation_context, params)
            .await
            .map_err(task_runtime_tool_error)?;
        let mut output = json!({ "task": task_summary(&response.task) });
        Self::attach_agent_action_result(&mut output, action_plan.as_ref())?;
        self.cache_mutation_output(cache_key.as_deref(), &output)
            .await;
        Ok(function_output(output))
    }

    async fn handle_list(
        &self,
        invocation: ToolInvocation,
        authorization: &TaskToolAuthorizationScope,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        authorization
            .authorize_root_action(
                self.processor.crud_store.as_ref(),
                crate::authorization::ResourceAction::TaskRead,
            )
            .await?;
        let observation = authorization
            .acquire_observation_page(self.processor.as_ref())
            .await?;
        let input: TaskListToolInput = decode_tool_args(invocation)?;
        let owner_kind = input.owner_kind;
        let owner_id = normalize_task_list_owner_id(
            owner_kind,
            input.owner_id,
            self.context.thread_id.as_str(),
        )?;
        let requested_limit = input
            .limit
            .unwrap_or(DEFAULT_TASK_LIST_LIMIT)
            .max(1)
            .min(observation.budget.max_page_items.min(u32::MAX as usize) as u32);
        let current_execution_task_id = self
            .processor
            .crud_store
            .get_task_run_turn_by_turn(
                self.context.thread_id.as_str(),
                self.context.turn_id.as_str(),
            )
            .await
            .map_err(task_runtime_tool_error)?
            .map(|task_run_turn| task_run_turn.task_id);
        let params = TaskListParams {
            workspace_id: self.context.workspace_id.clone(),
            owner_kind,
            owner_id,
            parent_task_id: validate_optional_entity_id(input.parent_task_id, "parentTaskId")?,
            root_task_id: validate_optional_entity_id(input.root_task_id, "rootTaskId")?,
            status: input.status,
            // Fetch one extra row so hiding the current orchestration task does
            // not reduce the caller-requested result count.
            limit: Some(requested_limit.saturating_add(1)),
            cursor: None,
        };
        let service = self.processor.task_runtime.service();
        let response = match authorization.task_root_access_filter() {
            Some(access) => {
                service
                    .list_tasks_scoped_with_budget(params, &access, observation.budget)
                    .await
            }
            None => {
                service
                    .list_tasks_with_budget(params, observation.budget)
                    .await
            }
        }
        .map_err(task_runtime_tool_error)?;
        let tasks = task_list_summaries(
            &response.tasks,
            current_execution_task_id.as_deref(),
            requested_limit as usize,
        );
        Ok(function_output(json!({ "tasks": tasks })))
    }

    async fn handle_get(
        &self,
        invocation: ToolInvocation,
        authorization: &TaskToolAuthorizationScope,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        let input: TaskIdToolInput = decode_tool_args(invocation)?;
        let params = input.into_get_params()?;
        if let Some(output) = self
            .linked_control(
                authorization,
                &params.task_id,
                crate::authorization::ResourceAction::TaskRead,
                None,
            )
            .await?
        {
            return Ok(function_output(output));
        }
        authorization
            .authorize_task(
                self.processor.crud_store.as_ref(),
                params.task_id.as_str(),
                crate::authorization::ResourceAction::TaskRead,
            )
            .await?;
        let configuration_allowed = authorization
            .task_configuration_allowed(self.processor.crud_store.as_ref(), params.task_id.as_str())
            .await;
        let _observation = authorization
            .acquire_observation_page(self.processor.as_ref())
            .await?;
        let mut response = self
            .processor
            .task_runtime
            .service()
            .get_task(params)
            .await
            .map_err(task_runtime_tool_error)?;
        crate::task_projection::observe_revision_recovery(
            self.processor.crud_store.as_ref(),
            &mut response,
        )
        .await
        .map_err(task_runtime_tool_error)?;
        let run_ids = response
            .runs
            .iter()
            .map(|run| run.id.clone())
            .collect::<Vec<_>>();
        let observations = self
            .processor
            .crud_store
            .list_task_run_execution_observations(&run_ids)
            .await
            .map_err(task_runtime_tool_error)?;
        let mut payload = task_get_tool_output(
            &response,
            configuration_allowed,
            &observations,
            now_timestamp_secs(),
        )?;
        if let Some(reviews) = payload
            .get_mut("reviewRequired")
            .and_then(JsonValue::as_array_mut)
        {
            let review_allowed = authorization
                .authorize_task(
                    self.processor.crud_store.as_ref(),
                    &response.task.id,
                    crate::authorization::ResourceAction::TaskReview,
                )
                .await
                .is_ok();
            let context = self
                .bound_task_actor_context(AgentToolCapability::TaskReview)
                .await?;
            let cancel_allowed = self
                .bound_task_actor_context(AgentToolCapability::TaskControl)
                .await?
                .is_some()
                && authorization
                    .authorize_task(
                        self.processor.crud_store.as_ref(),
                        &response.task.id,
                        crate::authorization::ResourceAction::TaskCancel,
                    )
                    .await
                    .is_ok();
            for review in reviews {
                let candidate = review["candidate"]["id"]
                    .as_str()
                    .and_then(|id| response.result_candidates.iter().find(|c| c.id == id));
                let mut actions = if review_allowed {
                    if let (Some(context), Some(candidate)) = (context.clone(), candidate) {
                        self.processor
                            .task_runtime
                            .service()
                            .candidate_review_actions(context, candidate)
                            .await
                    } else {
                        Vec::new()
                    }
                } else {
                    Vec::new()
                };
                if cancel_allowed {
                    actions.push(pioneer_protocol::TaskWaitReviewAction::TaskCancel);
                }
                if !actions.contains(&pioneer_protocol::TaskWaitReviewAction::TaskRevise)
                    && review["revisionBlockedReason"].is_null()
                {
                    review["revisionBlockedReason"] = json!("review_not_allowed");
                }
                review["allowedActions"] = serde_json::to_value(actions)
                    .map_err(|_| ToolError::internal("failed to project review actions"))?;
            }
        }
        enrich_task_webhook_output(self.processor.as_ref(), &response.triggers, &mut payload)
            .await
            .map_err(|_| ToolError::execution_failed("task_operation_failed"))?;
        Ok(function_output(payload))
    }

    async fn handle_result(
        &self,
        invocation: ToolInvocation,
        authorization: &TaskToolAuthorizationScope,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        let input: TaskResultToolInput = decode_tool_args(invocation)?;
        let candidate_id = validate_candidate_id(input.candidate_id, "candidateId")?;
        if let Some((id, candidate)) = candidate_id
            .strip_prefix("linked/")
            .and_then(|s| s.split_once('/'))
        {
            let _observation = authorization
                .acquire_observation_page(self.processor.as_ref())
                .await?;
            let value = self
                .linked_review(
                    authorization,
                    id,
                    pioneer_protocol::linked_tasks::ReviewOperation::Read {
                        candidate_id: candidate.into(),
                        cursor: input.cursor,
                        max_bytes: input
                            .max_bytes
                            .map(|v| v as usize)
                            .unwrap_or(crate::task_projection::DEFAULT_TASK_REVIEW_CONTENT_BYTES),
                    },
                )
                .await?;
            return Ok(function_output(value));
        }
        let candidate = self
            .processor
            .crud_store
            .get_task_result_candidate(candidate_id.as_str())
            .await
            .map_err(|_| task_tool_authorization_error())?
            .ok_or_else(task_tool_authorization_error)?;
        authorization
            .authorize_task(
                self.processor.crud_store.as_ref(),
                candidate.task_id.as_str(),
                crate::authorization::ResourceAction::TaskRead,
            )
            .await?;
        let _observation = authorization
            .acquire_observation_page(self.processor.as_ref())
            .await?;
        let context = self
            .bound_task_actor_context(AgentToolCapability::ResultRead)
            .await?
            .ok_or_else(task_tool_authorization_error)?;
        let candidate = self
            .processor
            .task_runtime
            .service()
            .get_task_result_candidate_for_reviewer(context, candidate_id.as_str())
            .await
            .map_err(|_| task_tool_authorization_error())?;
        let max_bytes = input
            .max_bytes
            .map(|value| value as usize)
            .unwrap_or(crate::task_projection::DEFAULT_TASK_REVIEW_CONTENT_BYTES);
        let response = crate::task_projection::project_task_result_read_response(
            &candidate,
            input.cursor.as_deref(),
            max_bytes,
        )
        .map_err(ToolError::invalid_arguments)?;
        let payload = serde_json::to_value(response).map_err(|error| {
            ToolError::execution_failed(format!("failed to project task result: {error}"))
        })?;
        Ok(function_output(payload))
    }

    async fn handle_run_now(
        &self,
        invocation: ToolInvocation,
        authorization: &TaskToolAuthorizationScope,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        let input: TaskRunNowToolInput = decode_tool_args(invocation.clone())?;
        let params = pioneer_protocol::TaskRunNowParams {
            task_id: validate_entity_id(input.task_id, "taskId")?,
        };
        if let Some(output) = self
            .linked_control(
                authorization,
                &params.task_id,
                crate::authorization::ResourceAction::TaskScheduleManage,
                Some(&invocation),
            )
            .await?
        {
            return Ok(function_output(output));
        }
        authorization
            .authorize_task(
                self.processor.crud_store.as_ref(),
                params.task_id.as_str(),
                crate::authorization::ResourceAction::TaskScheduleManage,
            )
            .await?;
        let cache_key = self.mutation_cache_key(&invocation);
        let _mutation_guard = self.mutation_key_guard(cache_key.as_deref()).await;
        if let Some(output) = self
            .cached_or_prior_mutation_output(&invocation, cache_key.as_deref(), false)
            .await?
        {
            return Ok(function_output(output));
        }
        let action_plan = self
            .prepare_bound_task_action(
                &invocation,
                AgentModelToolName::ControlTask,
                serde_json::to_value(AgentControlTaskToolInput {
                    task_id: params.task_id.clone(),
                    control: AgentTaskControl::RunNow,
                })
                .map_err(|_| ToolError::internal("task control encoding failed"))?,
                AgentToolCapability::TaskControl,
            )
            .await?;
        if action_plan.is_none() {
            return Err(task_tool_authorization_error());
        }
        let mut mutation_context = authorization.mutation_context(&self.context);
        mutation_context.agent_action_commit = action_plan.as_ref().map(|plan| plan.input.clone());
        let response = self
            .processor
            .task_runtime
            .service()
            .run_task_now(
                mutation_context,
                pioneer_protocol::TaskRunNowParams {
                    task_id: params.task_id,
                },
            )
            .await
            .map_err(task_runtime_tool_error)?;
        let mut output = json!({
            "taskId": response.task_id,
            "runId": response.run_id,
        });
        Self::attach_agent_action_result(&mut output, action_plan.as_ref())?;
        self.cache_mutation_output(cache_key.as_deref(), &output)
            .await;
        Ok(function_output(output))
    }

    async fn handle_reschedule(
        &self,
        invocation: ToolInvocation,
        authorization: &TaskToolAuthorizationScope,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        let input: TaskRescheduleToolInput = decode_tool_args(invocation.clone())?;
        let params = input.into_params()?;
        authorization
            .authorize_task(
                self.processor.crud_store.as_ref(),
                params.task_id.as_str(),
                crate::authorization::ResourceAction::TaskScheduleManage,
            )
            .await?;
        authorization
            .authorize_subscription(
                self.processor.crud_store.as_ref(),
                &params.trigger.spec,
                Some(&params.task_id),
            )
            .await?;
        let cache_key = self.mutation_cache_key(&invocation);
        let _mutation_guard = self.mutation_key_guard(cache_key.as_deref()).await;
        if let Some(output) = self
            .cached_or_prior_mutation_output(&invocation, cache_key.as_deref(), false)
            .await?
        {
            return Ok(function_output(output));
        }
        let action_plan = self
            .prepare_bound_task_action(
                &invocation,
                AgentModelToolName::ControlTask,
                serde_json::to_value(AgentControlTaskToolInput {
                    task_id: params.task_id.clone(),
                    control: AgentTaskControl::Reschedule,
                })
                .map_err(|_| ToolError::internal("task control encoding failed"))?,
                AgentToolCapability::TaskControl,
            )
            .await?;
        let mut mutation_context = authorization.mutation_context(&self.context);
        mutation_context.agent_action_commit = action_plan.as_ref().map(|plan| plan.input.clone());
        let response = self
            .processor
            .task_runtime
            .service()
            .reschedule_task(mutation_context, params)
            .await
            .map_err(task_runtime_tool_error)?;
        let mut output = json!({
            "task": task_summary(&response.task),
            "trigger": task_trigger_model_output(&response.trigger),
        });
        Self::attach_agent_action_result(&mut output, action_plan.as_ref())?;
        self.cache_mutation_output(cache_key.as_deref(), &output)
            .await;
        Ok(function_output(output))
    }

    async fn handle_pause(
        &self,
        invocation: ToolInvocation,
        authorization: &TaskToolAuthorizationScope,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        let input: TaskPauseToolInput = decode_tool_args(invocation.clone())?;
        let params = input.into_params()?;
        authorization
            .authorize_task(
                self.processor.crud_store.as_ref(),
                params.task_id.as_str(),
                crate::authorization::ResourceAction::TaskScheduleManage,
            )
            .await?;
        let cache_key = self.mutation_cache_key(&invocation);
        let _mutation_guard = self.mutation_key_guard(cache_key.as_deref()).await;
        if let Some(output) = self
            .cached_or_prior_mutation_output(&invocation, cache_key.as_deref(), false)
            .await?
        {
            return Ok(function_output(output));
        }
        let action_plan = self
            .prepare_bound_task_action(
                &invocation,
                AgentModelToolName::ControlTask,
                serde_json::to_value(AgentControlTaskToolInput {
                    task_id: params.task_id.clone(),
                    control: AgentTaskControl::Pause,
                })
                .map_err(|_| ToolError::internal("task control encoding failed"))?,
                AgentToolCapability::TaskControl,
            )
            .await?;
        let mut mutation_context = authorization.mutation_context(&self.context);
        mutation_context.agent_action_commit = action_plan.as_ref().map(|plan| plan.input.clone());
        let response = self
            .processor
            .task_runtime
            .service()
            .pause_task(mutation_context, params)
            .await
            .map_err(task_runtime_tool_error)?;
        let mut output = json!({
            "scheduleOutcome": response.schedule_outcome,
            "task": task_summary(&response.task),
            "triggers": task_trigger_details_output(&response.triggers),
        });
        Self::attach_agent_action_result(&mut output, action_plan.as_ref())?;
        self.cache_mutation_output(cache_key.as_deref(), &output)
            .await;
        Ok(function_output(output))
    }

    async fn handle_resume(
        &self,
        invocation: ToolInvocation,
        authorization: &TaskToolAuthorizationScope,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        let input: TaskResumeToolInput = decode_tool_args(invocation.clone())?;
        let params = input.into_params()?;
        authorization
            .authorize_task(
                self.processor.crud_store.as_ref(),
                params.task_id.as_str(),
                crate::authorization::ResourceAction::TaskScheduleManage,
            )
            .await?;
        let cache_key = self.mutation_cache_key(&invocation);
        let _mutation_guard = self.mutation_key_guard(cache_key.as_deref()).await;
        if let Some(output) = self
            .cached_or_prior_mutation_output(&invocation, cache_key.as_deref(), false)
            .await?
        {
            return Ok(function_output(output));
        }
        let action_plan = self
            .prepare_bound_task_action(
                &invocation,
                AgentModelToolName::ControlTask,
                serde_json::to_value(AgentControlTaskToolInput {
                    task_id: params.task_id.clone(),
                    control: AgentTaskControl::Resume,
                })
                .map_err(|error| {
                    ToolError::internal(format!("failed to encode task_resume action: {error}"))
                })?,
                AgentToolCapability::TaskControl,
            )
            .await?;
        if let Some(turn_id) = params.retry_revision_turn_id.as_deref() {
            let response = self
                .processor
                .task_agent_executor
                .retry_blocked_revision(
                    &params.task_id,
                    turn_id,
                    action_plan.as_ref().map(|plan| &plan.input),
                )
                .await
                .map_err(|error| {
                    if error.is::<pioneer_crud::ExecutionAdmissionQuotaExhausted>() {
                        ToolError::Rejected(TASK_REVISION_QUOTA_FULL.to_owned())
                    } else {
                        task_runtime_tool_error(error)
                    }
                })?;
            let mut output = json!({
                "task": task_summary(&response.task),
                "triggers": task_trigger_details_output(&response.triggers),
            });
            Self::attach_agent_action_result(&mut output, action_plan.as_ref())?;
            self.cache_mutation_output(cache_key.as_deref(), &output)
                .await;
            return Ok(function_output(output));
        }
        let execution_admission = self
            .processor
            .task_execution_readmission_seed(
                &authorization.principal,
                Some(authorization.root_thread_id.as_str()),
                params.task_id.as_str(),
                Some(&authorization.granted_actions),
            )
            .await
            .map_err(|_| task_tool_authorization_error())?;
        let mut mutation_context = authorization.mutation_context(&self.context);
        mutation_context.execution_admission = execution_admission;
        mutation_context.agent_action_commit = action_plan.as_ref().map(|plan| plan.input.clone());
        let response = self
            .processor
            .task_runtime
            .service()
            .resume_task(mutation_context, params)
            .await
            .map_err(task_runtime_tool_error)?;
        let mut output = json!({
            "task": task_summary(&response.task),
            "triggers": task_trigger_details_output(&response.triggers),
        });
        Self::attach_agent_action_result(&mut output, action_plan.as_ref())?;
        self.cache_mutation_output(cache_key.as_deref(), &output)
            .await;
        Ok(function_output(output))
    }

    async fn create_params(
        &self,
        input: TaskCreateToolInput,
        authorization: &TaskToolAuthorizationScope,
    ) -> Result<TaskCreateParams, ToolError> {
        let title = required_tool_string(Some(input.title.as_str()), "title")?;
        let goal = required_tool_string(Some(input.goal.as_str()), "goal")?;
        validate_model_visible_context_policy(input.context_policy.as_ref())?;
        validate_model_task_tool_policy(input.tool_policy.as_ref())?;
        let (model, model_provider) =
            current_thread_model_identity(&self.processor, &self.context).await?;
        let trigger = input
            .trigger
            .unwrap_or(TaskTriggerToolInput::Immediate)
            .into_trigger_input()?;
        let executor_kind = input
            .executor_kind
            .unwrap_or(TaskToolExecutorKind::Agent)
            .into_executor_kind();
        let parent_task_id = current_parent_task_id(&self.processor, &self.context)
            .await
            .map_err(task_runtime_tool_error)?;
        let inherited_max_depth =
            inherited_max_depth(&self.processor, parent_task_id.as_deref()).await?;
        let requested_max_depth = input.max_depth.unwrap_or(inherited_max_depth);
        if requested_max_depth < 0 {
            return Err(ToolError::invalid_arguments(
                "`maxDepth` must be greater than or equal to 0",
            ));
        }
        let trigger_kind = trigger.spec.kind();
        let require_review = input.require_review;
        if input.max_revision_rounds.is_some() && !require_review {
            return Err(ToolError::invalid_arguments(
                "maxRevisionRounds requires requireReview=true",
            ));
        }
        let lifecycle_policy =
            task_create_lifecycle_policy(input.background, trigger_kind, input.lifecycle_policy)?;
        let delivery_policy =
            task_create_delivery_policy(input.background, require_review, input.delivery_policy)?;
        let durable_prompt = requires_durable_agent_prompt(trigger_kind)
            || is_webhook_trigger(&trigger.spec)
            || trigger.spec.subscription().is_some();
        let instructions = normalize_task_instructions(input.instructions, durable_prompt)?;
        let output_instructions =
            normalize_task_output_instructions(input.output_instructions, durable_prompt)?;
        let prompt_input = merge_task_agent_input(input.input_text, input.input)?;
        let prompt = TaskAgentPrompt {
            goal: goal.clone(),
            instructions,
            input: prompt_input,
            output_instructions,
        };
        let security_cap = current_turn_security_cap(&self.processor, &self.context).await?;
        let permission_cap = security_cap.max_permission_profile.clone();
        let agent_spec = (executor_kind == TaskExecutorKind::Agent).then_some(TaskAgentSpecInput {
            agent_role: input.agent_role,
            agent_nickname: input.agent_nickname,
            model: Some(model),
            model_provider: Some(model_provider),
            prompt,
            context_policy: input.context_policy,
            tool_policy: input.tool_policy,
            permission_cap: Some(permission_cap),
            security_cap: Some(security_cap),
            result_contract: input.result_contract,
            review_policy: require_review.then(|| {
                let mut policy = self
                    .processor
                    .task_runtime
                    .service()
                    .explicit_review_policy();
                if let Some(limit) = input.max_revision_rounds {
                    policy.set_configured_max_revision_rounds(limit);
                }
                policy
            }),
            depth: 0,
            max_depth: requested_max_depth,
        });
        let mut params = TaskCreateParams {
            workspace_id: self.context.workspace_id.clone(),
            owner_kind: TaskOwnerKind::Thread,
            owner_id: Some(self.context.thread_id.clone()),
            created_by_thread_id: Some(self.context.thread_id.clone()),
            created_by_turn_id: Some(self.context.turn_id.clone()),
            parent_task_id,
            executor_kind,
            title,
            goal,
            priority: input.priority.unwrap_or_default(),
            trigger,
            launch: None,
            agent_spec,
            lifecycle_policy,
            delivery_policy,
            retry_policy: input.retry_policy,
            timeout_policy: input.timeout_policy,
            concurrency_policy: input.concurrency_policy,
            metadata: input.metadata,
        };
        authorization.constrain_create_params(&mut params);
        if params.delivery_policy.is_none() {
            let attachment = params
                .lifecycle_policy
                .as_ref()
                .map(|policy| policy.attachment)
                .unwrap_or_else(|| {
                    pioneer_tasks::default_lifecycle_policy(
                        trigger_kind,
                        params.created_by_turn_id.is_some(),
                    )
                    .attachment
                });
            params.delivery_policy = Some(pioneer_tasks::default_delivery_policy_for_trigger(
                &params.trigger.spec,
                attachment,
                params.owner_kind,
                params.owner_id.as_deref(),
                Some(authorization.root_thread_id.as_str()),
            ));
        }
        if let Some(policy) = params.delivery_policy.as_mut() {
            crate::task_delivery_policy::resolve_task_delivery_policy(
                policy,
                crate::task_delivery_policy::TaskDeliveryThreadContext {
                    current_thread_id: Some(self.context.thread_id.as_str()),
                    origin_thread_id: Some(authorization.root_thread_id.as_str()),
                    collaboration_root_thread_id: Some(authorization.root_thread_id.as_str()),
                },
            )
            .map_err(|error| ToolError::invalid_arguments(error.to_string()))?;
        }
        authorization
            .authorize_delivery_policy(
                self.processor.crud_store.as_ref(),
                params.delivery_policy.as_ref(),
            )
            .await?;
        Ok(params)
    }

    async fn prior_successful_mutation_output(
        &self,
        invocation: &ToolInvocation,
        api_create_receipt: bool,
    ) -> Result<Option<JsonValue>, ToolError> {
        let current_key = invocation.idempotency_key.as_deref().map(str::trim);
        if api_create_receipt
            || is_revision_budget_update(invocation)
            || (self.uses_durable_mutation_receipt(invocation)
                && current_key.is_some_and(|key| !key.is_empty()))
        {
            let binding = self
                .processor
                .agent_action_binding(&self.context.turn_id)
                .await
                .ok_or_else(task_tool_authorization_error)?;
            let execution_id = binding.adapter.lock().await.execution_id().to_string();
            let database = self.processor.crud_store.database_connection();
            let action_id = crate::authorization::action_id_for_call(&invocation.call_id);
            if let Some(action) = pioneer_crud::load_agent_action(&database, action_id.as_str())
                .await
                .map_err(|_| ToolError::execution_failed("task_operation_failed"))?
            {
                if action.execution_id != execution_id || action.status != "committed" {
                    return Err(task_tool_authorization_error());
                }
                let receipt =
                    pioneer_crud::load_agent_action_receipt(&database, action_id.as_str())
                        .await
                        .map_err(|_| ToolError::execution_failed("task_operation_failed"))?
                        .ok_or_else(|| ToolError::execution_failed("task_operation_failed"))?;
                let response: JsonValue =
                    serde_json::from_str(receipt.response_json.as_deref().unwrap_or("{}"))
                        .map_err(|_| ToolError::execution_failed("task_operation_failed"))?;
                // Older API create receipts had no tool marker. Keep their
                // history and canonical-action replay paths intact.
                if !(api_create_receipt
                    && matches!(action.action_kind.as_str(), "create_task" | "schedule_task")
                    && response.get("pioneerTaskToolCall").is_none())
                {
                    let fingerprint = self.mutation_arguments_fingerprint(invocation)?;
                    let marker = &response["pioneerTaskToolCall"];
                    if marker["tool"] != invocation.tool_name
                        || marker["argumentsFingerprint"] != fingerprint
                        || marker["mutationKey"].as_str() != current_key
                    {
                        return Err(ToolError::invalid_arguments(
                            "task mutation identity was reused with different input",
                        ));
                    }
                    if api_create_receipt {
                        if action.action_kind != "create_task"
                            || response.get("taskCreation").is_none()
                        {
                            return Err(ToolError::execution_failed("task_operation_failed"));
                        }
                        if !binding
                            .capabilities
                            .contains(&AgentToolCapability::TaskCreate)
                        {
                            return Err(task_tool_authorization_error());
                        }
                        use crate::authorization::ResourceAction;
                        let nested = current_parent_task_id(&self.processor, &self.context)
                            .await
                            .map_err(task_runtime_tool_error)?
                            .is_some();
                        binding
                            .adapter
                            .lock()
                            .await
                            .require_source_actions(
                                [ResourceAction::TaskCreate, ResourceAction::ChildStart]
                                    .into_iter()
                                    .chain(nested.then_some(ResourceAction::ChildTaskCreate)),
                            )
                            .map_err(crate::message::agent_action_tools::adapter_tool_error)?;
                    }
                    if let Some(created) = response.get("taskRunNow") {
                        return Ok(Some(
                            json!({"alreadyCommitted": true, "taskId": created["taskId"], "runId": created["runId"]}),
                        ));
                    }
                    if let Some(created) = response.get("taskCreation") {
                        let task_id = created["taskId"]
                            .as_str()
                            .ok_or_else(|| ToolError::execution_failed("task_operation_failed"))?;
                        // A creation grant is not a read grant. Replay only the
                        // references committed with the mutation; current state and
                        // waitability must be obtained through authorized tools.
                        return Ok(Some(json!({
                            "alreadyCommitted": true,
                            "taskId": task_id,
                            "triggerId": created["triggerId"],
                            "runId": created["runId"],
                            "guidance": "This Task was already created. Do not create it again. Use authorized task_get/task_wait to inspect current state; wait only for active attached work, never merely for a saved runId.",
                        })));
                    }
                    return Ok(Some(
                        json!({"alreadyCommitted": true, "taskId": marker["taskId"], "runId": marker["runId"], "candidateId": marker["candidateId"],
                        "guidance": "This mutation already committed. Observe current state with task_get/task_wait; do not repeat it."}),
                    ));
                }
            }
        }
        let Some(current_key) = current_key.filter(|key| !key.is_empty()) else {
            return Ok(None);
        };
        let parent_items = self
            .processor
            .crud_store
            .list_turn_items_by_type(self.context.turn_id.as_str(), "dynamic_tool_call")
            .await
            .map_err(task_runtime_tool_error)?;

        for item in parent_items.into_iter().rev() {
            let TurnItem::DynamicToolCall {
                id,
                tool_name,
                arguments,
                status,
                storage,
                success,
                ..
            } = item
            else {
                continue;
            };
            if tool_name != invocation.tool_name
                || status != ToolCallStatus::Completed
                || success == Some(false)
            {
                continue;
            }
            if mutation_idempotency_key_for_item(tool_name.as_str(), id.as_str(), &arguments)
                .as_deref()
                != Some(current_key)
            {
                continue;
            }
            if let Some(output) = wait_result_from_storage(&storage) {
                return Ok(Some(output));
            }
        }

        Ok(None)
    }

    async fn update_params(
        &self,
        input: TaskUpdateToolInput,
    ) -> Result<TaskUpdateParams, ToolError> {
        if !input.has_patch_fields() {
            return Err(ToolError::invalid_arguments(
                "`task_update` requires at least one field to change",
            ));
        }
        if input.clear_input && (input.input_text.is_some() || input.input.is_some()) {
            return Err(ToolError::invalid_arguments(
                "`task_update` cannot clear and set input in the same request",
            ));
        }
        validate_model_visible_context_policy(input.context_policy.as_ref())?;
        validate_model_task_tool_policy(input.tool_policy.as_ref())?;

        if input.revision_budget.is_some() && input.has_task_settings_patch() {
            return Err(ToolError::invalid_arguments(
                "revisionBudget must be a standalone patch",
            ));
        }
        let task_id = validate_entity_id(input.task_id, "taskId")?;
        if let Some(mut patch) = input.revision_budget {
            patch.run_id = validate_entity_id(patch.run_id, "revisionBudget.runId")?;
            return Ok(TaskUpdateParams {
                task_id,
                expected_revision: input.expected_revision,
                revision_budget: Some(patch),
                ..TaskUpdateParams::default()
            });
        }
        let trigger = input
            .trigger
            .map(TaskTriggerToolInput::into_trigger_input)
            .transpose()?;
        let durable_prompt = match trigger.as_ref() {
            Some(trigger) => {
                requires_durable_agent_prompt(trigger.spec.kind())
                    || is_webhook_trigger(&trigger.spec)
                    || trigger.spec.subscription().is_some()
            }
            None => {
                self.current_task_requires_durable_prompt(task_id.as_str())
                    .await?
            }
        };
        let instructions = input
            .instructions
            .map(|instructions| normalize_task_instructions(instructions, durable_prompt))
            .transpose()?;
        let output_instructions = input
            .output_instructions
            .map(Some)
            .map(|output| normalize_task_output_instructions(output, durable_prompt))
            .transpose()?
            .flatten();
        let merged_input = merge_task_agent_input(input.input_text, input.input)?;

        Ok(TaskUpdateParams {
            task_id,
            expected_revision: input.expected_revision,
            revision_budget: None,
            title: input.title,
            goal: input.goal,
            priority: input.priority,
            trigger,
            agent_role: input.agent_role,
            agent_nickname: input.agent_nickname,
            instructions,
            input_text: None,
            input: merged_input,
            output_instructions,
            context_policy: input.context_policy,
            tool_policy: input.tool_policy,
            result_contract: input.result_contract,
            lifecycle_policy: input.lifecycle_policy,
            delivery_policy: input.delivery_policy,
            retry_policy: input.retry_policy,
            timeout_policy: input.timeout_policy,
            concurrency_policy: input.concurrency_policy,
            metadata: input.metadata,
            clear_agent_role: input.clear_agent_role,
            clear_agent_nickname: input.clear_agent_nickname,
            clear_input: input.clear_input,
            clear_output_instructions: input.clear_output_instructions,
            clear_context_policy: input.clear_context_policy,
            clear_tool_policy: input.clear_tool_policy,
            clear_result_contract: input.clear_result_contract,
            clear_timeout_policy: input.clear_timeout_policy,
            clear_concurrency_policy: input.clear_concurrency_policy,
            clear_metadata: input.clear_metadata,
        })
    }

    async fn current_task_requires_durable_prompt(&self, task_id: &str) -> Result<bool, ToolError> {
        let response = self
            .processor
            .task_runtime
            .service()
            .get_task(TaskGetParams {
                task_id: task_id.to_owned(),
            })
            .await
            .map_err(task_runtime_tool_error)?;
        Ok(response.triggers.last().is_some_and(|trigger| {
            requires_durable_agent_prompt(trigger.kind())
                || is_webhook_trigger(&trigger.spec)
                || trigger.spec.subscription().is_some()
        }))
    }

    async fn persist_task_anchor(&self, task_id: &str) -> Result<TaskTurnItem, ToolError> {
        let task_response = self
            .processor
            .crud_store
            .get_task(task_id)
            .await
            .map_err(task_runtime_tool_error)?
            .ok_or_else(|| ToolError::execution_failed("created task was not found"))?;
        let item = task_turn_item_from_response(&self.processor, &task_response)
            .await
            .map_err(task_runtime_tool_error)?;
        let notification = ItemCompletedNotification {
            workspace_id: self.context.workspace_id.clone(),
            thread_id: self.context.thread_id.clone(),
            turn_id: self.context.turn_id.clone(),
            item: TurnItem::Task { item: item.clone() },
        };
        let now = now_timestamp_secs();
        self.processor
            .persist_task_anchor_event(
                pioneer_crud::CanonicalTurnEventPayload::ItemCompleted(notification.clone()),
                now,
            )
            .await
            .map_err(|error| {
                ToolError::execution_failed(format!(
                    "task was created but anchor persistence failed: {error:#}"
                ))
            })?;
        let latest_response = self
            .processor
            .crud_store
            .get_task(task_id)
            .await
            .map_err(task_runtime_tool_error)?
            .ok_or_else(|| ToolError::execution_failed("created task was not found"))?;
        let latest_item = task_turn_item_from_response(&self.processor, &latest_response)
            .await
            .map_err(task_runtime_tool_error)?;
        if latest_item != item {
            let update = ItemUpdatedNotification {
                workspace_id: self.context.workspace_id.clone(),
                thread_id: self.context.thread_id.clone(),
                turn_id: self.context.turn_id.clone(),
                item: TurnItem::Task {
                    item: latest_item.clone(),
                },
            };
            self.processor
                .persist_task_anchor_event(
                    pioneer_crud::CanonicalTurnEventPayload::ItemUpdated(update.clone()),
                    now,
                )
                .await
                .map_err(|error| {
                    ToolError::execution_failed(format!(
                        "task anchor was created but refresh failed: {error:#}"
                    ))
                })?;
        }
        Ok(latest_item)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Model-facing input for task_create. Do not pass runtime-owned fields such as workspaceId, ownerKind, parentTaskId, rootTaskId, depth, model, modelProvider, or trigger.spec.
struct TaskCreateToolInput {
    /// Use the gateway and publication together with an identity from that catalog.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    gateway_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    publication_id: Option<String>,
    /// Short human-readable task title. For child agents this becomes the hidden child thread title.
    title: String,
    /// Short concrete objective for the task executor. Put durable run instructions in instructions, task data in inputText/input, and result format in outputInstructions.
    goal: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Opaque destination from task_start_options. Omit for the current
    /// thread. A routed option is revalidated at Task commit and again for
    /// every occurrence; raw thread or route ids are never accepted here.
    target_option_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional launch. Use task_start_options for identity, exact profiles and
    /// additional Skill/MCP selection, or task_identity_models_list for an explicit
    /// provider/model pair and its reasoning options. Immediate tasks in the current capsule inherit the
    /// current Turn's selected capabilities. Empty lists keep that inheritance.
    /// Set useDefaultReasoning=true to use the model's native default instead
    /// of inheriting effort; this cannot be combined with reasoning.
    #[schemars(with = "Option<AgentToolLaunchSelection>")]
    launch: Option<TaskLaunchInput>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Omit for an immediate attached subagent. Use this object directly; do not wrap it in spec, schedule, or triggerInput. For daily scheduled work choose the cron trigger kind and fill its leaf fields. For incoming HTTP POST choose trigger kind external and source webhook; creation waits for requests and returns webhookUrl/webhookScope.
    trigger: Option<TaskTriggerToolInput>,
    #[serde(default)]
    /// Set true only when the user explicitly asks to run immediate work in the background. Omit trigger (or use kind "immediate"). This creates an Immediate + Detached Task that keeps running after the parent turn and must not be joined with task_wait. All tasks default to requireReview=false. Background work completes automatically with origin_thread delivery unless review is explicitly enabled. Reviewed background defaults to no delivery. An explicit permitted deliveryPolicy takes precedence for reviewed background work.
    background: bool,
    #[serde(default)]
    /// Defaults to false for every task, including attached/background, scheduled, interval, cron and webhook work.
    /// Set true when each run result must wait for explicit review without timeout acceptance.
    /// False disables review; background and trigger do not change this choice.
    require_review: bool,
    /// Cap for requireReview=true. Use null for unlimited, zero for no revisions, or omit for the site default.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_revision_limit"
    )]
    #[schemars(with = "Option<u32>")]
    max_revision_rounds: Option<Option<u32>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Model-facing task tools currently create agent tasks only. Omit this field unless explicitly setting "agent".
    executor_kind: Option<TaskToolExecutorKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional role label for the subagent, for example "researcher", "reviewer", or "implementer".
    agent_role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional short display name for the subagent.
    agent_nickname: Option<String>,
    #[serde(default)]
    /// Step-by-step executor instructions. For scheduled, interval, and cron tasks this is required and must be self-contained for future runs: say what to do, how to choose currently available tools/skills/MCP/built-ins by capability, when to fail clearly, and not to rely on hidden chat context or tool names from task creation time. Immediate subagents may omit this for a concise default.
    instructions: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Plain text task input and parameters, not behavior instructions. Prefer inputText over input for simple subagent tasks, for example city, path, date range, language, or user-provided facts.
    input_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Structured task input with variables, attachments, and references. Use this for data the future run should consume; keep execution behavior in instructions.
    input: Option<TaskAgentInput>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Final result format and delivery contract. Required for scheduled, interval, cron, and webhook tasks; specify language, markdown/json structure, required fields, and how to report failure.
    output_instructions: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Advanced context policy for the child agent. Omit unless the user asks for custom context handling.
    context_policy: Option<TaskAgentContextPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Advanced tool policy for the child agent. Omit unless restricting tools or write access is required.
    tool_policy: Option<pioneer_protocol::TaskAgentToolPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional result contract. Omit for normal text or markdown subagent results.
    result_contract: Option<TaskAgentResultContract>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 0))]
    /// Maximum allowed subagent nesting depth from this task. Omit to inherit the runtime default.
    max_depth: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional scheduling priority. Higher values are preferred by the task service.
    priority: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Advanced lifecycle policy. Omit for normal attached work and when background=true. background=true already selects Detached + KeepRunning + CompleteOnTerminalRun.
    lifecycle_policy: Option<TaskLifecyclePolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Advanced delivery policy for scheduled or detached work. Omit for attached subagent work. Background defaults to requireReview=false with mode=thread, threadTarget=origin_thread, includeResult=true. For background=true plus requireReview=true, omission selects mode=none; an explicit permitted policy, including none, overrides that default. Terminal errors follow the same policy. Use current_thread for the executing agent's thread, collaboration_root for the durable collaboration root, or exact_thread with an explicit threadId. Gateway resolves semantic targets.
    delivery_policy: Option<TaskDeliveryPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Advanced retry policy. Omit to use the task service default.
    retry_policy: Option<TaskRetryPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Advanced timeout policy. Omit to use the task service default.
    timeout_policy: Option<TaskTimeoutPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Advanced concurrency policy. Omit unless the task must serialize access to a shared resource.
    concurrency_policy: Option<pioneer_protocol::TaskConcurrencyPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional labels or structured metadata for later task lookup.
    metadata: Option<TaskMetadata>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "idempotency_key"
    )]
    /// Optional mutation idempotency key. Omit in normal model calls; runtime derives one from the tool call id.
    idempotency_key: Option<String>,
}

fn deserialize_optional_revision_limit<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Option<u32>>, D::Error> {
    Option::deserialize(deserializer).map(Some)
}

impl TaskCreateToolInput {
    fn supports_api_create_receipt(&self, trigger_kind: TaskTriggerKind) -> bool {
        self.target_option_id.is_none()
            && self.launch.is_none()
            && trigger_kind == TaskTriggerKind::Immediate
            && !self.background
            && self.lifecycle_policy.is_none()
            && self.delivery_policy.is_none()
    }
}

fn attach_task_conversation(
    context: &mut pioneer_tasks::TaskCreateContext,
    prepared: pioneer_tasks::TaskCreateContext,
) {
    // Keep the snapshot protected from expiry until TaskService commits it with the task.
    context.conversation_snapshot = prepared.conversation_snapshot;
    context.conversation_frozen_hold = prepared.conversation_frozen_hold;
}

fn task_create_lifecycle_policy(
    background: bool,
    trigger_kind: TaskTriggerKind,
    lifecycle_policy: Option<TaskLifecyclePolicy>,
) -> Result<Option<TaskLifecyclePolicy>, ToolError> {
    if !background {
        return Ok(lifecycle_policy);
    }
    if trigger_kind != TaskTriggerKind::Immediate {
        return Err(ToolError::invalid_arguments(
            "`background=true` is only valid for an immediate Task; omit it for scheduled, interval, and cron Tasks because those are already detached",
        ));
    }
    let expected = TaskLifecyclePolicy {
        attachment: TaskAttachmentMode::Detached,
        on_parent_cancel: TaskParentTerminalAction::KeepRunning,
        on_parent_failure: TaskParentTerminalAction::KeepRunning,
        completion: TaskCompletionBehavior::CompleteOnTerminalRun,
    };
    match lifecycle_policy {
        None => Ok(Some(expected)),
        Some(policy) if policy == expected => Ok(Some(policy)),
        Some(_) => Err(ToolError::invalid_arguments(
            "`background=true` already selects Detached + KeepRunning + CompleteOnTerminalRun; omit lifecyclePolicy or make it exactly equivalent",
        )),
    }
}

fn task_create_delivery_policy(
    background: bool,
    require_review: bool,
    delivery_policy: Option<TaskDeliveryPolicy>,
) -> Result<Option<TaskDeliveryPolicy>, ToolError> {
    if !background {
        return Ok(delivery_policy);
    }
    if require_review {
        // Persist the choice before actor/occurrence contracts are frozen.
        // Explicit policies still pass through the shared validation and authorization.
        return Ok(Some(delivery_policy.unwrap_or(TaskDeliveryPolicy {
            mode: TaskDeliveryMode::None,
            thread_target: None,
            thread_id: None,
            webhook_url: None,
            include_result: true,
            format: pioneer_protocol::TaskDeliveryFormat::Summary,
        })));
    }
    match delivery_policy {
        None => Ok(None),
        Some(policy) if policy.mode == TaskDeliveryMode::Thread && policy.include_result => {
            Ok(Some(policy))
        }
        Some(_) => Err(ToolError::invalid_arguments(
            "`background=true` requires thread delivery with includeResult=true; omit deliveryPolicy for origin_thread or select an explicit threadTarget",
        )),
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
/// Model-facing executor kind. Only "agent" is currently supported by task_create.
enum TaskToolExecutorKind {
    Agent,
}

impl TaskToolExecutorKind {
    fn into_executor_kind(self) -> TaskExecutorKind {
        match self {
            Self::Agent => TaskExecutorKind::Agent,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
/// Model-facing trigger union. Use it directly as trigger; do not use the internal spec wrapper and do not put trigger-specific fields at the top level.
enum TaskTriggerToolInput {
    /// Run immediately. This is the default when trigger is omitted.
    Immediate,
    /// Run once at a Unix timestamp in seconds.
    ScheduledAt {
        #[serde(rename = "scheduledAt")]
        #[schemars(range(min = 1))]
        /// Unix timestamp in seconds. Do not pass natural language dates here. Example value: 1893456000.
        scheduled_at: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        /// Optional IANA timezone label for display and scheduling context. Example value: Europe/Moscow.
        timezone: Option<String>,
        #[serde(
            default,
            rename = "catchUpPolicy",
            skip_serializing_if = "Option::is_none"
        )]
        /// Optional missed-fire policy. Defaults to run_once_for_latest_missed.
        catch_up_policy: Option<TaskTriggerCatchUpPolicy>,
    },
    /// Run every N seconds. The optional anchor is a Unix timestamp in seconds.
    Interval {
        #[serde(rename = "intervalSeconds")]
        #[schemars(range(min = 1))]
        /// Positive repeat interval in seconds. Example value: 900.
        interval_seconds: i64,
        #[serde(
            default,
            rename = "intervalAnchorAt",
            skip_serializing_if = "Option::is_none"
        )]
        #[schemars(range(min = 1))]
        /// Optional Unix timestamp in seconds used as the recurring schedule anchor. Example value: 1893456000.
        interval_anchor_at: Option<i64>,
        #[serde(
            default,
            rename = "catchUpPolicy",
            skip_serializing_if = "Option::is_none"
        )]
        /// Optional missed-fire policy. Defaults to run_once_for_latest_missed.
        catch_up_policy: Option<TaskTriggerCatchUpPolicy>,
    },
    /// Run on a five-field cron expression in a concrete IANA timezone.
    Cron {
        #[serde(rename = "cronExpr")]
        /// Five-field cron expression: minute hour day-of-month month day-of-week. Example value: 0 7 * * *.
        cron_expr: String,
        /// Required IANA timezone. Example value: Europe/Moscow.
        timezone: String,
        #[serde(
            default,
            rename = "catchUpPolicy",
            skip_serializing_if = "Option::is_none"
        )]
        /// Optional missed-fire policy. Defaults to run_once_for_latest_missed.
        catch_up_policy: Option<TaskTriggerCatchUpPolicy>,
    },
    /// Create a dormant task that must be triggered manually by an allowed actor.
    Manual {
        #[serde(
            default,
            rename = "allowedActor",
            skip_serializing_if = "Option::is_none"
        )]
        /// Optional actor allowed to manually fire the task.
        allowed_actor: Option<TaskManualActor>,
    },
    /// Trigger from an external event source.
    External {
        /// Use "webhook" for a universal inbound HTTP POST endpoint. Other external sources remain reserved.
        source: String,
        #[serde(default, rename = "eventType", skip_serializing_if = "Option::is_none")]
        /// Optional external event type. Example value: event.created.
        event_type: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        /// Optional structured event filter.
        filter: Option<TaskExternalTriggerFilter>,
    },
    /// Subscribe to worker results with policy.mode=task_events, dependsOnTaskIds,
    /// and events. Add policy.schedule (interval or cron) for periodic checks.
    Dependency { policy: TaskDependencyTriggerPolicy },
}

impl TaskTriggerToolInput {
    fn kind(&self) -> TaskTriggerKind {
        match self {
            Self::Immediate => TaskTriggerKind::Immediate,
            Self::ScheduledAt { .. } => TaskTriggerKind::ScheduledAt,
            Self::Interval { .. } => TaskTriggerKind::Interval,
            Self::Cron { .. } => TaskTriggerKind::Cron,
            Self::Manual { .. } => TaskTriggerKind::Manual,
            Self::External { .. } => TaskTriggerKind::External,
            Self::Dependency { .. } => TaskTriggerKind::Dependency,
        }
    }

    fn into_trigger_input(self) -> Result<TaskTriggerInput, ToolError> {
        let spec = match self {
            Self::Immediate => TaskTriggerSpec::Immediate,
            Self::ScheduledAt {
                scheduled_at,
                timezone,
                catch_up_policy,
            } => {
                if scheduled_at <= 0 {
                    return Err(ToolError::invalid_arguments(
                        "`trigger.scheduledAt` must be a positive Unix timestamp in seconds",
                    ));
                }
                TaskTriggerSpec::ScheduledAt {
                    scheduled_at,
                    timezone: clean_optional_string(timezone),
                    catch_up_policy,
                }
            }
            Self::Interval {
                interval_seconds,
                interval_anchor_at,
                catch_up_policy,
            } => {
                if interval_seconds <= 0 {
                    return Err(ToolError::invalid_arguments(
                        "`trigger.intervalSeconds` must be greater than 0",
                    ));
                }
                TaskTriggerSpec::Interval {
                    interval_seconds,
                    interval_anchor_at,
                    catch_up_policy,
                }
            }
            Self::Cron {
                cron_expr,
                timezone,
                catch_up_policy,
            } => TaskTriggerSpec::Cron {
                cron_expr: required_tool_string(Some(cron_expr.as_str()), "trigger.cronExpr")?,
                timezone: required_tool_string(Some(timezone.as_str()), "trigger.timezone")?,
                catch_up_policy,
            },
            Self::Manual { allowed_actor } => TaskTriggerSpec::Manual { allowed_actor },
            Self::External {
                source,
                event_type,
                filter,
            } => TaskTriggerSpec::External {
                source: required_tool_string(Some(source.as_str()), "trigger.source")?,
                event_type: clean_optional_string(event_type),
                filter,
            },
            Self::Dependency { policy } => TaskTriggerSpec::Dependency { policy },
        };
        Ok(TaskTriggerInput { spec })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Model-facing input for task_wait. Provide taskIds and/or runIds arrays; do not use a single taskId field.
struct TaskWaitToolInput {
    /// Active attached task ids to join. Each Pioneer entity id is exactly 21 characters. Use taskIds, not taskId, even for one task. Do not wait on scheduled/interval/cron tasks with waitable=false or runId=null; confirm their schedule instead.
    #[serde(default)]
    #[schemars(length(max = 64), inner(length(min = 21, max = 21)))]
    task_ids: Vec<String>,
    /// Task run ids to join. Each Pioneer entity id is exactly 21 characters.
    #[serde(default)]
    #[schemars(length(max = 64), inner(length(min = 21, max = 21)))]
    run_ids: Vec<String>,
    /// Optional window in milliseconds for this wait call. A timeout does not stop the run; active targets may be waited on again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1))]
    timeout_ms: Option<u64>,
    /// By default, return as soon as any target is terminal or ready for review. Use all_terminal only for an intentional barrier that does not process intermediate results.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    mode: Option<TaskWaitMode>,
    /// Include terminal task results in the response. The handler enables this by default when both return flags are false.
    #[serde(default)]
    return_completed: bool,
    /// Include still-pending task state in timeout responses. The handler enables this by default when both return flags are false.
    #[serde(default)]
    return_pending: bool,
}

impl TaskWaitToolInput {
    fn into_params(self) -> Result<pioneer_protocol::TaskWaitParams, ToolError> {
        let task_ids = validate_id_list(self.task_ids, "taskIds")?;
        let run_ids = validate_id_list(self.run_ids, "runIds")?;
        if task_ids.is_empty() && run_ids.is_empty() {
            return Err(ToolError::invalid_arguments(
                "`task_wait` requires at least one id in `taskIds` or `runIds`",
            ));
        }
        if task_ids.len().saturating_add(run_ids.len()) > MAX_TASK_OBSERVATION_TARGETS
            || task_ids.iter().collect::<BTreeSet<_>>().len() != task_ids.len()
            || run_ids.iter().collect::<BTreeSet<_>>().len() != run_ids.len()
        {
            return Err(ToolError::invalid_arguments(
                "`task_wait` accepts at most 64 distinct observation targets",
            ));
        }
        Ok(pioneer_protocol::TaskWaitParams {
            task_ids,
            run_ids,
            timeout_ms: self.timeout_ms,
            mode: self
                .mode
                .unwrap_or(TaskWaitMode::AnyTerminalOrReviewRequired),
            return_completed: self.return_completed,
            return_pending: self.return_pending,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Model-facing input for reading the full, reviewer-safe content of one immutable result candidate.
struct TaskResultToolInput {
    /// Exact candidate id of an automatically accepted result or a review candidate from task_get or task_wait.
    #[schemars(length(min = 1, max = 128))]
    candidate_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Opaque continuation cursor returned by task_result or task_wait.
    #[schemars(length(min = 1, max = 32))]
    cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Maximum UTF-8 bytes to return in this page. Values above 524288 are capped.
    #[schemars(range(min = 1, max = 524288))]
    max_bytes: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Model-facing input for task_accept. Use this only for a candidate returned by task_get or task_wait reviewRequired.
struct TaskAcceptToolInput {
    /// Task id that owns the candidate. Pioneer entity ids are exactly 21 characters.
    #[schemars(length(min = 21, max = 21))]
    task_id: String,
    /// Task run id that produced the candidate. Pioneer entity ids are exactly 21 characters.
    #[schemars(length(min = 21, max = 21))]
    run_id: String,
    /// Candidate id to accept. Use the exact candidateId returned by task_get or task_wait reviewRequired.
    #[schemars(length(min = 1, max = 128))]
    candidate_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional short reason for the acceptance.
    reason: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "idempotency_key"
    )]
    /// Optional mutation idempotency key. Omit in normal model calls; runtime derives one from the tool call id.
    idempotency_key: Option<String>,
}

impl TaskAcceptToolInput {
    fn into_params(self) -> Result<TaskAcceptParams, ToolError> {
        Ok(TaskAcceptParams {
            task_id: validate_entity_id(self.task_id, "taskId")?,
            run_id: validate_entity_id(self.run_id, "runId")?,
            candidate_id: validate_candidate_id(self.candidate_id, "candidateId")?,
            reason: clean_optional_string(self.reason),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Model-facing input for task_revise. Use this only for a candidate returned by task_get or task_wait reviewRequired.
struct TaskReviseToolInput {
    /// Task id that owns the candidate. Pioneer entity ids are exactly 21 characters.
    #[schemars(length(min = 21, max = 21))]
    task_id: String,
    /// Task run id that produced the candidate. Pioneer entity ids are exactly 21 characters.
    #[schemars(length(min = 21, max = 21))]
    run_id: String,
    /// Candidate id to reject and revise. Use the exact candidateId returned by task_get or task_wait reviewRequired.
    #[schemars(length(min = 1, max = 128))]
    candidate_id: String,
    /// Concrete feedback explaining what is wrong and what the child must fix.
    #[schemars(length(min = 1, max = 16000))]
    feedback: String,
    #[serde(default)]
    /// Optional additional instructions for the revision turn.
    additional_instructions: Vec<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "idempotency_key"
    )]
    /// Optional mutation idempotency key. Omit in normal model calls; runtime derives one from the tool call id.
    idempotency_key: Option<String>,
}

impl TaskReviseToolInput {
    fn into_params(self) -> Result<TaskReviseParams, ToolError> {
        let feedback = self.feedback.trim().to_owned();
        if feedback.is_empty() {
            return Err(ToolError::invalid_arguments("feedback must be non-empty"));
        }
        Ok(TaskReviseParams {
            task_id: validate_entity_id(self.task_id, "taskId")?,
            run_id: validate_entity_id(self.run_id, "runId")?,
            candidate_id: validate_candidate_id(self.candidate_id, "candidateId")?,
            feedback,
            additional_instructions: self
                .additional_instructions
                .into_iter()
                .filter_map(|value| clean_optional_string(Some(value)))
                .collect(),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Model-facing input for task_cancel.
struct TaskCancelToolInput {
    /// Task id to cancel. Pioneer entity ids are exactly 21 characters.
    #[schemars(length(min = 21, max = 21))]
    task_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional human-readable cancellation reason.
    reason: Option<String>,
    #[serde(default)]
    /// Cancellation scope. Defaults to attached_subtree.
    scope: TaskCancelScope,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "idempotency_key"
    )]
    /// Optional mutation idempotency key. Omit in normal model calls; runtime derives one from the tool call id.
    idempotency_key: Option<String>,
}

impl TaskCancelToolInput {
    fn into_params(self) -> Result<TaskCancelParams, ToolError> {
        Ok(TaskCancelParams {
            task_id: validate_entity_id(self.task_id, "taskId")?,
            reason: clean_optional_string(self.reason),
            scope: self.scope,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Model-facing input for task_finish.
struct TaskFinishToolInput {
    /// Task id to finish. Pioneer entity ids are exactly 21 characters.
    #[schemars(length(min = 21, max = 21))]
    task_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional human-readable finish reason.
    reason: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "idempotency_key"
    )]
    /// Optional mutation idempotency key. Omit in normal model calls; runtime derives one from the tool call id.
    idempotency_key: Option<String>,
}

impl TaskFinishToolInput {
    fn into_params(self) -> Result<TaskFinishParams, ToolError> {
        Ok(TaskFinishParams {
            task_id: validate_entity_id(self.task_id, "taskId")?,
            reason: clean_optional_string(self.reason),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Model-facing input for task_update. Patch only the fields that should change; omitted fields keep their current value. Use clear* flags to explicitly remove optional values.
struct TaskUpdateToolInput {
    /// Task id to update. Pioneer entity ids are exactly 21 characters.
    #[schemars(length(min = 21, max = 21))]
    task_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional optimistic-concurrency guard. If supplied, the task service rejects the update when the current revision differs.
    expected_revision: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Standalone reviewed-run patch. Set budget.maxRevisionRounds to a number, or null for unlimited.
    revision_budget: Option<pioneer_protocol::TaskRunRevisionBudgetPatch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Replacement task title. For child agents this is also the human-facing task label.
    title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Replacement short objective. Keep durable execution steps in instructions.
    goal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Replacement scheduling priority.
    priority: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Replacement trigger. Use this object directly; do not wrap it in spec. For daily scheduled work choose the cron trigger kind and fill its leaf fields. For incoming HTTP POST choose trigger kind external and source webhook; creation waits for requests and returns webhookUrl/webhookScope.
    trigger: Option<TaskTriggerToolInput>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Replacement role label for an agent task.
    agent_role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Replacement display name for an agent task.
    agent_nickname: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Replacement self-contained executor instructions. For scheduled, interval, and cron tasks these must describe future-run behavior, runtime capability selection, and failure conditions.
    instructions: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Replacement plain text task input and parameters. Prefer inputText over input for simple updates.
    input_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Replacement structured task input with variables, attachments, and references.
    input: Option<TaskAgentInput>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Replacement final result format and delivery contract. Required by the service for scheduled, interval, and cron agent tasks.
    output_instructions: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Replacement advanced context policy.
    context_policy: Option<TaskAgentContextPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Replacement advanced tool policy.
    tool_policy: Option<pioneer_protocol::TaskAgentToolPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Replacement result contract.
    result_contract: Option<TaskAgentResultContract>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Replacement lifecycle policy.
    lifecycle_policy: Option<TaskLifecyclePolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Replacement delivery policy.
    delivery_policy: Option<TaskDeliveryPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Replacement retry policy.
    retry_policy: Option<TaskRetryPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Replacement timeout policy.
    timeout_policy: Option<TaskTimeoutPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Replacement concurrency policy.
    concurrency_policy: Option<pioneer_protocol::TaskConcurrencyPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Replacement labels or structured metadata.
    metadata: Option<TaskMetadata>,
    #[serde(default)]
    /// Clear the agent role.
    clear_agent_role: bool,
    #[serde(default)]
    /// Clear the agent nickname.
    clear_agent_nickname: bool,
    #[serde(default)]
    /// Clear agent input.
    clear_input: bool,
    #[serde(default)]
    /// Clear output instructions. Scheduled, interval, and cron agent tasks cannot remain without output instructions.
    clear_output_instructions: bool,
    #[serde(default)]
    /// Clear context policy.
    clear_context_policy: bool,
    #[serde(default)]
    /// Clear tool policy.
    clear_tool_policy: bool,
    #[serde(default)]
    /// Clear result contract.
    clear_result_contract: bool,
    #[serde(default)]
    /// Clear timeout policy.
    clear_timeout_policy: bool,
    #[serde(default)]
    /// Clear concurrency policy.
    clear_concurrency_policy: bool,
    #[serde(default)]
    /// Clear metadata.
    clear_metadata: bool,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "idempotency_key"
    )]
    /// Optional mutation idempotency key. Omit in normal model calls; runtime derives one from the tool call id.
    idempotency_key: Option<String>,
}

impl TaskUpdateToolInput {
    fn has_patch_fields(&self) -> bool {
        self.revision_budget.is_some() || self.has_task_settings_patch()
    }

    fn has_task_settings_patch(&self) -> bool {
        self.title.is_some()
            || self.goal.is_some()
            || self.priority.is_some()
            || self.trigger.is_some()
            || self.agent_role.is_some()
            || self.agent_nickname.is_some()
            || self.instructions.is_some()
            || self.input_text.is_some()
            || self.input.is_some()
            || self.output_instructions.is_some()
            || self.context_policy.is_some()
            || self.tool_policy.is_some()
            || self.result_contract.is_some()
            || self.lifecycle_policy.is_some()
            || self.delivery_policy.is_some()
            || self.retry_policy.is_some()
            || self.timeout_policy.is_some()
            || self.concurrency_policy.is_some()
            || self.metadata.is_some()
            || self.clear_agent_role
            || self.clear_agent_nickname
            || self.clear_input
            || self.clear_output_instructions
            || self.clear_context_policy
            || self.clear_tool_policy
            || self.clear_result_contract
            || self.clear_timeout_policy
            || self.clear_concurrency_policy
            || self.clear_metadata
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Model-facing input for task_get and task_detach.
struct TaskIdToolInput {
    /// Task id. Pioneer entity ids are exactly 21 characters.
    #[schemars(length(min = 21, max = 21))]
    task_id: String,
}

impl TaskIdToolInput {
    fn into_get_params(self) -> Result<TaskGetParams, ToolError> {
        Ok(TaskGetParams {
            task_id: validate_entity_id(self.task_id, "taskId")?,
        })
    }

    fn into_detach_params(self) -> Result<TaskDetachParams, ToolError> {
        Ok(TaskDetachParams {
            task_id: validate_entity_id(self.task_id, "taskId")?,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Model-facing filters for task_list. Workspace is derived from the current thread and must not be supplied.
struct TaskListToolInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional owner kind filter. With ownerKind=thread and omitted ownerId, task_list uses the current thread.
    owner_kind: Option<TaskOwnerKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional owner id filter. Omit it with ownerKind=thread to list tasks owned by the current thread.
    owner_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 21, max = 21))]
    /// Optional parent task id filter. Pioneer entity ids are exactly 21 characters.
    parent_task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 21, max = 21))]
    /// Optional root task id filter. Pioneer entity ids are exactly 21 characters.
    root_task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional task status filter.
    status: Option<TaskStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1, max = 100))]
    /// Maximum number of tasks to return. The handler clamps this to 1..=100.
    limit: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TaskRunNowToolInput {
    task_id: String,
    #[serde(default, alias = "idempotency_key")]
    idempotency_key: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Model-facing input for task_reschedule.
struct TaskRescheduleToolInput {
    /// Task id to reschedule. Pioneer entity ids are exactly 21 characters.
    #[schemars(length(min = 21, max = 21))]
    task_id: String,
    /// New model-facing trigger. Use this object directly; do not wrap it in spec.
    trigger: TaskTriggerToolInput,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "idempotency_key"
    )]
    /// Optional mutation idempotency key. Omit in normal model calls; runtime derives one from the tool call id.
    idempotency_key: Option<String>,
}

impl TaskRescheduleToolInput {
    fn into_params(self) -> Result<TaskRescheduleParams, ToolError> {
        Ok(TaskRescheduleParams {
            task_id: validate_entity_id(self.task_id, "taskId")?,
            trigger: self.trigger.into_trigger_input()?,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Model-facing input for task_pause.
struct TaskPauseToolInput {
    /// Task id to pause. Pioneer entity ids are exactly 21 characters.
    #[schemars(length(min = 21, max = 21))]
    task_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional human-readable pause reason.
    reason: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "idempotency_key"
    )]
    /// Optional mutation idempotency key. Omit in normal model calls; runtime derives one from the tool call id.
    idempotency_key: Option<String>,
}

impl TaskPauseToolInput {
    fn into_params(self) -> Result<TaskPauseParams, ToolError> {
        Ok(TaskPauseParams {
            task_id: validate_entity_id(self.task_id, "taskId")?,
            reason: clean_optional_string(self.reason),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Model-facing input for task_resume.
struct TaskResumeToolInput {
    /// Task id to resume. Pioneer entity ids are exactly 21 characters.
    #[schemars(length(min = 21, max = 21))]
    task_id: String,
    /// Exact turnId from task_get revisionExecutions when requiresIntervention is true.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retry_revision_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional human-readable resume reason.
    reason: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "idempotency_key"
    )]
    /// Optional mutation idempotency key. Omit in normal model calls; runtime derives one from the tool call id.
    idempotency_key: Option<String>,
}

impl TaskResumeToolInput {
    fn into_params(self) -> Result<TaskResumeParams, ToolError> {
        Ok(TaskResumeParams {
            task_id: validate_entity_id(self.task_id, "taskId")?,
            retry_revision_turn_id: self
                .retry_revision_turn_id
                .as_deref()
                .map(|turn_id| required_tool_string(Some(turn_id), "retryRevisionTurnId"))
                .transpose()?,
            reason: clean_optional_string(self.reason),
        })
    }
}

pub(crate) fn task_tool_specs() -> Vec<ConfiguredToolSpec> {
    vec![
        task_tool_spec(TASK_CAPABILITIES_TOOL,"List available task resources. Use gatewayId and publicationId together for a linked workspace. Copy returned references into task_create launch.capabilities. Select an MCP server or individual tools.",tool_input_schema::<TaskCapabilityQuery>(),safe_read_recovery()),
        task_tool_spec(
            TASK_CREATE_TOOL,
            "Create a durable task or attached subagent for delegation. threads_turn_start starts a thread turn without creating a task. Use task_start_options for an explicit identity, exact launch profile, or destination. To run on a linked machine, use linkedGateways and its publication, then task_identity_models_list. Pass gatewayId, publicationId and an explicit launch identity and model from that catalog. Immediate linked work is attached by default. Use task_wait and integrate the result before answering. Use background=true for independent work or task_detach to continue an active child in the background. Omit deliveryPolicy and targetOptionId. Use task_identity_models_list for an explicit provider/model pair and its reasoning options. Inherited launch needs no lookup. Use existing fields: goal is the short objective, instructions is the self-contained future-run prompt, inputText/input is task data, and outputInstructions is the final result format. For ordinary immediate attached subagents omit trigger and background. The runtime carries the current Turn's selected Skills and MCP into immediate subagents in the same capsule, including background subagents; launch selections add to that set. When the user explicitly asks to run immediate work in the background, omit trigger and set background=true; this creates detached work, returns immediately without task_wait, keeps running after the parent turn, and defaults to automatic completion with origin_thread delivery. requireReview defaults to false for every task type and attachment. Set requireReview=true when each run result needs explicit acceptance or same-worker revision, including scheduled, interval, cron and webhook runs; enabled review has no timeout acceptance. Reviewed tasks can revise without a cap by default; maxRevisionRounds accepts a finite number or null for unlimited. An explicit site default can supply a cap when omitted. For reviewed background, the default delivery is none; an explicit permitted deliveryPolicy takes precedence. Review-required work remains observable through task_get/task_result; its delivery policy also governs terminal errors. For incoming HTTP POST requests, choose trigger kind external and source webhook; creation returns webhookUrl and webhookScope, waits without launching an agent, and each POST creates its own run. Use the full returned URL; authorized task_get retrieves its current address later. For scheduled, interval, cron, and webhook work, instructions and outputInstructions are required; instructions must tell the future agent to use currently available tools/skills/MCP/built-ins by capability and fail clearly if required capability or data is unavailable. For scheduled work use trigger directly, choose the trigger kind, and fill trigger leaf fields such as cronExpr and timezone. Do not wrap trigger in spec. Parent/root/depth context is derived by runtime and must not be supplied.",
            task_create_schema(),
            ToolRecoveryMetadata {
                retry_class: ToolRetryClass::Arguments,
                idempotency_mode: ToolIdempotencyMode::RequiresKey,
                max_attempts: 1,
                can_resume: false,
                max_wall_clock_secs: None,
            },
        ),
        task_tool_spec(
            TASK_WAIT_TOOL,
            "Wait for one or more active attached task ids or run ids using the task event bus. By default it returns as soon as any target is terminal or ready for review. For an authorized result reader, each reviewRequired item includes reviewer-safe reviewContent from the exact immutable candidate. Inspect that content before task_accept or task_revise. If reviewContent is truncated, or must be read again after recovery/compaction, call task_result with the returned candidateId and continue with nextCursor. Then handle the candidate and call task_wait again for remaining active runs. Use all_terminal only when an intentional barrier without intermediate result handling is required. timeoutMs limits only this observation window: timedOut=true does not cancel, stop, or diagnose a child, and active targets may be waited on again after a timeout. A run's own timeout appears in its run status and error. When timeoutMs is omitted, confirmed target activity keeps the durable wait alive until its condition is satisfied. Do not call task_wait after creating scheduled, interval, or cron tasks when task_create returned waitable=false/runId=null; confirm the schedule instead.",
            task_wait_schema(),
            ToolRecoveryMetadata {
                retry_class: ToolRetryClass::Transient,
                idempotency_mode: ToolIdempotencyMode::Safe,
                max_attempts: 2,
                can_resume: true,
                max_wall_clock_secs: None,
            },
        )
        .with_turn_item_execution_class(
            pioneer_protocol::TurnItemExecutionClass::DurableWait,
        ),
        task_tool_spec(
            TASK_RESULT_TOOL,
            "Read reviewer-safe content for the exact immutable candidate returned by task_get or task_wait. Use the run's candidateId for an automatically completed result or the candidate id from reviewRequired. Use candidateId, not taskId, so a revision round cannot race with the result being inspected. If truncated=true, call task_result again with nextCursor until the content is complete. This tool never returns extraction diagnostics, source runtime ids, host paths, or task configuration.",
            task_result_schema(),
            safe_read_recovery(),
        ),
        task_tool_spec(
            TASK_ACCEPT_TOOL,
            "Accept a pending review candidate returned by task_get or task_wait. This records the parent-agent approval, makes the candidate final, and completes the child task/run with that result.",
            task_accept_schema(),
            safe_mutation_recovery(),
        ),
        task_tool_spec(
            TASK_REVISE_TOOL,
            "Reject a review candidate returned by task_get or task_wait and send concrete feedback to the same child thread for another revision turn.",
            task_revise_schema(),
            safe_mutation_recovery(),
        ),
        task_tool_spec(
            TASK_CANCEL_TOOL,
            "Cancel a task through the task service.",
            task_cancel_schema(),
            safe_mutation_recovery(),
        ),
        task_tool_spec(
            TASK_FINISH_TOOL,
            "Permanently stop a task gently at the user's request: prohibit new runs and let all already-started work finish with results, required review/revisions, and configured delivery. Use only when the user asks to stop while finishing current work, including an explicitly specified stop condition. Ordinary run completion or a final answer does not call for task_finish. The response distinguishes an accepted stop request from an already-finished task; acceptance does not mean work or delivery has finished. Use task_pause for a temporary stop and task_cancel to interrupt work under the existing cancellation rules.",
            task_finish_schema(),
            safe_mutation_recovery(),
        ),
        task_tool_spec(
            TASK_UPDATE_TOOL,
            "Update a non-terminal task through the task service. To set or remove the cap for a particular reviewed run, supply only taskId and revisionBudget with runId and budget.maxRevisionRounds (number or null). This requires both task management and review authority. Patch only fields that should change; use existing prompt fields instructions, inputText/input, and outputInstructions. inputText and input may be supplied together: inputText fills input.text when input.text is absent; different values are rejected. For scheduled, interval, and cron agent tasks, instructions and outputInstructions must remain self-contained and valid for future runs. Pass trigger directly, choose the trigger kind, and fill trigger leaf fields such as cronExpr and timezone. Do not wrap trigger in spec.",
            task_update_schema(),
            safe_mutation_recovery(),
        ),
        task_tool_spec(
            TASK_DETACH_TOOL,
            "Detach a task from the current parent turn so it no longer blocks parent completion.",
            task_id_schema(),
            safe_mutation_recovery(),
        ),
        task_tool_spec(
            TASK_LIST_TOOL,
            "List durable tasks accessible in the current root-thread capsule, including tasks created in earlier turns and runs. Results are bounded and summarized by default; this is not a workspace-wide inventory.",
            task_list_schema(),
            safe_read_recovery(),
        ),
        task_tool_spec(
            TASK_GET_TOOL,
            "Get durable task status, runs, triggers, and dependencies by stable taskId within the authorized root-thread capsule, including tasks from earlier executions. task.finishRequest records an accepted permanent gentle stop; it does not mean active work or delivery is complete. Each run has an execution observation with its status, heartbeatAt, lastActivityAt when confirmed task progress was recorded for the current attempt, and observedAt. A null execution status means no execution row was observed; null activity means unknown, not stalled. A heartbeat shows periodic liveness, not meaningful work progress. A running run has not finished; an unchanged updatedAt or missing result does not prove it is stuck. Do not cancel or repeat work solely because task_get stays the same or a result takes time. An access error does not mean the task is absent or cancelled. When the current execution may manage the exact task, the response also includes a safe configuration view with exact ordinary schedules, executor instructions, output instructions, and lifecycle/delivery/retry/timeout/concurrency settings. Authorized reads of an inbound webhook task include the current webhookUrl and webhookScope (public, lan, or loopback). Treat this URL as a secret capability. Task input, outbound delivery webhook URLs, external-trigger filters, internal host paths, raw diagnostics, and execution-security snapshots are never returned; executor instructions are returned exactly as authored.",
            task_id_schema(),
            safe_read_recovery(),
        ),
        task_tool_spec(
            TASK_RESCHEDULE_TOOL,
            "Replace the schedule of a non-terminal task. For an additional run now use task_run_now; rescheduling to immediate replaces recurrence. Pass trigger directly, choose the trigger kind, and fill trigger leaf fields such as scheduledAt, cronExpr, and timezone. Do not wrap trigger in spec.",
            task_reschedule_schema(),
            safe_mutation_recovery(),
        ),
        task_tool_spec(
            TASK_RUN_NOW_TOOL,
            "Enqueue one additional run of an existing non-paused, non-terminal task without changing its schedule or next planned fire. Uses the same instructions, delivery and execution limits. Does not resume paused or blocked work, reopen terminal/finished tasks, or cancel running work. Returns the durable taskId and runId, or an error. Replays of the same tool call return the same run.",
            tool_input_schema::<TaskRunNowToolInput>(),
            safe_mutation_recovery(),
        ),
        task_tool_spec(
            TASK_PAUSE_TOOL,
            "Pause future schedule firings. Running runs continue. scheduleOutcome is paused, no_future_firings (including exhausted schedules), or not_applied. This does not cancel queued work or prevent later rescheduling.",
            task_pause_schema(),
            safe_mutation_recovery(),
        ),
        task_tool_spec(
            TASK_RESUME_TOOL,
            "Resume a paused task and recompute its next scheduled fire. To restart a blocked revision in a fresh execution, pass retryRevisionTurnId from task_get revisionExecutions where requiresIntervention is true. This continues the same review round. Repeating the same turn ID cannot start another attempt.",
            task_resume_schema(),
            safe_mutation_recovery(),
        ),
    ]
}

fn task_tool_spec(
    name: &str,
    description: &str,
    parameters: JsonValue,
    recovery: ToolRecoveryMetadata,
) -> ConfiguredToolSpec {
    ConfiguredToolSpec::with_output_projection(
        ToolSpec::new(name, description, parameters, PayloadKind::Function).with_recovery(recovery),
        ExecutionClass::Shared,
        dynamic_unknown_output_policy(),
        pioneer_tools::ToolOutputProjectionKind::DynamicGeneric,
    )
}

fn safe_read_recovery() -> ToolRecoveryMetadata {
    ToolRecoveryMetadata {
        retry_class: ToolRetryClass::Transient,
        idempotency_mode: ToolIdempotencyMode::Safe,
        max_attempts: 2,
        can_resume: true,
        max_wall_clock_secs: None,
    }
}

fn safe_mutation_recovery() -> ToolRecoveryMetadata {
    ToolRecoveryMetadata {
        retry_class: ToolRetryClass::Transient,
        idempotency_mode: ToolIdempotencyMode::RequiresKey,
        max_attempts: 1,
        can_resume: false,
        max_wall_clock_secs: None,
    }
}

/// Preserve the model-facing schemas installed before linked task dispatch.
pub(crate) fn restore_pre_linked_task_catalog(spec: &mut ToolSpec) {
    // A catalog predating links must also predate launch.capabilities and
    // all of the definitions reachable only through that property.
    if spec.name == TASK_CREATE_TOOL {
        spec.parameters = pre_resource_task_create_schema();
    }
    spec.parameters["$defs"]["TaskDeliveryMode"]["enum"]
        .as_array_mut()
        .expect("Task delivery modes")
        .retain(|mode| mode != "linked_gateway");
    if spec.name == TASK_CREATE_TOOL {
        let properties = spec.parameters["properties"]
            .as_object_mut()
            .expect("Task creation properties");
        properties.remove("gatewayId");
        properties.remove("publicationId");
        if let Some(start) = spec.description.find("To run on a linked machine,")
            && let Some(end) =
                spec.description[start..].find("Use task_identity_models_list for an explicit")
        {
            spec.description.replace_range(start..start + end, "");
        }
    }
}

/// Keep the trigger schema used by turns saved before worker subscriptions.
pub(crate) fn restore_pre_subscription_catalog(spec: &mut ToolSpec) {
    let definitions = spec.parameters["$defs"]
        .as_object_mut()
        .expect("Task trigger definitions");
    let policy = definitions
        .get_mut("TaskDependencyTriggerPolicy")
        .and_then(|schema| schema["properties"].as_object_mut())
        .expect("dependency policy properties");
    policy.remove("events");
    policy.remove("schedule");
    let modes = definitions
        .get_mut("TaskDependencyTriggerMode")
        .and_then(|schema| schema["enum"].as_array_mut())
        .expect("dependency policy modes");
    modes.retain(|mode| mode != "task_events");
    definitions.remove("TaskSubscriptionEvent");
    definitions.remove("TaskSubscriptionSchedule");

    let trigger = definitions
        .get_mut("TaskTriggerToolInput")
        .and_then(|schema| schema["oneOf"].as_array_mut())
        .expect("Task trigger variants");
    let dependency = trigger
        .iter_mut()
        .find(|variant| variant["properties"]["kind"]["const"] == "dependency")
        .expect("dependency trigger variant");
    dependency["description"] = json!("Trigger when dependency policy is satisfied.");
}

/// Reconstruct the catalog installed before revision budgets were exposed.
/// Keep the original descriptions as part of the frozen provider contract.
pub(crate) fn restore_pre_revision_budget_catalog(spec: &mut ToolSpec) {
    let properties = |schema: &mut JsonValue, property| {
        schema["properties"]
            .as_object_mut()
            .expect("Task input properties")
            .remove(property);
    };
    match spec.name.as_str() {
        TASK_CREATE_TOOL => {
            spec.description = "Create a durable task or attached subagent for delegation. threads_turn_start starts a thread turn without creating a task. Use task_start_options for an explicit identity, exact launch profile, or destination. Use task_identity_models_list for an explicit provider/model pair and its reasoning options. Inherited launch needs no lookup. Use existing fields: goal is the short objective, instructions is the self-contained future-run prompt, inputText/input is task data, and outputInstructions is the final result format. For ordinary immediate attached subagents omit trigger and background. The runtime carries the current Turn's selected Skills and MCP into immediate subagents in the same capsule, including background subagents; launch selections add to that set. When the user explicitly asks to run immediate work in the background, omit trigger and set background=true; this creates detached work, returns immediately without task_wait, keeps running after the parent turn, and defaults to automatic completion with origin_thread delivery. requireReview defaults to false for every task type and attachment. Set requireReview=true when each run result needs explicit acceptance or same-worker revision, including scheduled, interval, cron and webhook runs; enabled review has no timeout acceptance. For reviewed background, the default delivery is none; an explicit permitted deliveryPolicy takes precedence. Review-required work remains observable through task_get/task_result; its delivery policy also governs terminal errors. For incoming HTTP POST requests, choose trigger kind external and source webhook; creation returns webhookUrl and webhookScope, waits without launching an agent, and each POST creates its own run. Use the full returned URL; authorized task_get retrieves its current address later. For scheduled, interval, cron, and webhook work, instructions and outputInstructions are required; instructions must tell the future agent to use currently available tools/skills/MCP/built-ins by capability and fail clearly if required capability or data is unavailable. For scheduled work use trigger directly, choose the trigger kind, and fill trigger leaf fields such as cronExpr and timezone. Do not wrap trigger in spec. Parent/root/depth context is derived by runtime and must not be supplied.".to_owned();
            properties(&mut spec.parameters, "maxRevisionRounds");
        }
        TASK_UPDATE_TOOL => {
            spec.description = "Update a non-terminal task through the task service. Patch only fields that should change; use existing prompt fields instructions, inputText/input, and outputInstructions. inputText and input may be supplied together: inputText fills input.text when input.text is absent; different values are rejected. For scheduled, interval, and cron agent tasks, instructions and outputInstructions must remain self-contained and valid for future runs. Pass trigger directly, choose the trigger kind, and fill trigger leaf fields such as cronExpr and timezone. Do not wrap trigger in spec.".to_owned();
            properties(&mut spec.parameters, "revisionBudget");
            let definitions = spec.parameters["$defs"]
                .as_object_mut()
                .expect("Task update definitions");
            definitions.remove("TaskRunRevisionBudgetPatch");
            definitions.remove("TaskRevisionBudget");
        }
        _ => unreachable!("no previous revision-budget catalog for this tool"),
    }
}

// Frozen canonical schema hashes include the launch field descriptions.
pub(crate) fn restore_legacy_task_create_catalog(spec: &mut ToolSpec) {
    spec.description = spec.description.replacen(
        "Use task_start_options for an explicit identity, exact launch profile, or destination. Use task_identity_models_list for an explicit provider/model pair and its reasoning options. Inherited launch needs no lookup.",
        "For explicit launch or destination selection, call threads_start_options from the task domain; inherited launch needs no lookup.",
        1,
    );
    spec.parameters["properties"]["targetOptionId"]["description"] = json!(concat!(
        "Opaque destination from threads_start_options. Omit for the current\n",
        "thread. A routed option is revalidated at Task commit and again for\n",
        "every occurrence; raw thread or route ids are never accepted here."
    ));
    spec.parameters["properties"]["launch"]["description"] = json!(concat!(
        "Optional child identity/profile and additional Skill/MCP selection from\n",
        "threads_start_options. Immediate tasks in the current capsule inherit the\n",
        "current Turn's selected capabilities. Empty lists keep that inheritance.\n",
        "Set useDefaultReasoning=true to use the model's native default instead\n",
        "of inheriting effort; this cannot be combined with reasoning."
    ));
}

pub(crate) fn restore_legacy_task_result_catalog(spec: &mut ToolSpec) {
    spec.description = spec.description.replacen(
        " Use the run's candidateId for an automatically completed result or the candidate id from reviewRequired.",
        "",
        1,
    );
    spec.parameters["properties"]["candidateId"]["description"] =
        json!("Exact candidate id returned by task_get or task_wait reviewRequired.");
    spec.parameters["properties"]["cursor"]["description"] =
        json!("Opaque continuation cursor returned by a previous task_result call.");
}

pub(crate) fn pre_resource_task_create_schema() -> JsonValue {
    task_metadata_tool_input_schema::<TaskCreateToolInput>()
}

fn task_create_schema() -> JsonValue {
    let mut schema = pre_resource_task_create_schema();
    let mut references = tool_input_schema::<Vec<resources::TaskResourceRef>>();
    if let Some(definitions) = references.as_object_mut().and_then(|s| s.remove("$defs")) {
        for (k, v) in definitions.as_object().expect("resource definitions") {
            schema["$defs"][k] = v.clone();
        }
    }
    references["description"] = json!(
        "References returned by task_capabilities_list for this target. Do not combine with skillIds or mcpServerIds."
    );
    schema["$defs"]["AgentToolLaunchSelection"]["properties"]["capabilities"] = references;
    schema
}

fn task_wait_schema() -> JsonValue {
    tool_input_schema::<TaskWaitToolInput>()
}

fn task_result_schema() -> JsonValue {
    tool_input_schema::<TaskResultToolInput>()
}

fn task_accept_schema() -> JsonValue {
    tool_input_schema::<TaskAcceptToolInput>()
}

fn task_revise_schema() -> JsonValue {
    tool_input_schema::<TaskReviseToolInput>()
}

fn task_cancel_schema() -> JsonValue {
    tool_input_schema::<TaskCancelToolInput>()
}

fn task_finish_schema() -> JsonValue {
    tool_input_schema::<TaskFinishToolInput>()
}

fn task_update_schema() -> JsonValue {
    task_metadata_tool_input_schema::<TaskUpdateToolInput>()
}

fn task_id_schema() -> JsonValue {
    tool_input_schema::<TaskIdToolInput>()
}

fn task_list_schema() -> JsonValue {
    tool_input_schema::<TaskListToolInput>()
}

fn task_reschedule_schema() -> JsonValue {
    tool_input_schema::<TaskRescheduleToolInput>()
}

fn task_pause_schema() -> JsonValue {
    tool_input_schema::<TaskPauseToolInput>()
}

fn task_resume_schema() -> JsonValue {
    tool_input_schema::<TaskResumeToolInput>()
}

fn task_metadata_tool_input_schema<T: JsonSchema>() -> JsonValue {
    let mut schema = tool_input_schema::<T>();
    let definitions = schema["$defs"]
        .as_object_mut()
        .expect("Task input definitions");
    // The model-facing metadata schema reaches UserInput through composerWork.
    // App context is attached by the user's composer. Keep it out of Task tool
    // arguments so persisted Task bindings retain their canonical fingerprints.
    definitions
        .get_mut("UserInput")
        .and_then(|input| input["oneOf"].as_array_mut())
        .expect("Task composer input variants")
        .retain(|variant| variant["properties"]["type"]["const"] != "appContext");
    definitions.remove("AppContextAttachment");
    definitions.remove("AppContextData");
    schema
}

fn tool_input_schema<T>() -> JsonValue
where
    T: JsonSchema,
{
    let mut schema = serde_json::to_value(schema_for!(T)).expect("tool schema should serialize");
    if let Some(object) = schema.as_object_mut() {
        object.remove("$schema");
    }
    schema
}

fn decode_tool_args<T>(invocation: ToolInvocation) -> Result<T, ToolError>
where
    T: for<'de> Deserialize<'de>,
{
    let tool_name = invocation.tool_name.clone();
    let arguments = match invocation.payload {
        ToolPayload::Function { arguments } => arguments,
        ToolPayload::Custom { input } => serde_json::from_str(&input).map_err(|error| {
            ToolError::invalid_arguments(format!(
                "failed to parse custom input for `{tool_name}`: {error}. {}",
                task_tool_argument_hint(tool_name.as_str())
            ))
        })?,
        other => {
            return Err(ToolError::invalid_arguments(format!(
                "`{tool_name}` requires function arguments, got {}",
                other.log_payload(),
            )));
        }
    };
    let schema = task_tool_schema_for_name(tool_name.as_str());
    let arguments = normalize_tool_arguments_from_schema(arguments, &schema)
        .map_err(|error| {
            ToolError::invalid_arguments(format!(
                "{error}. {}",
                task_tool_argument_hint(tool_name.as_str())
            ))
        })?
        .arguments;
    serde_json::from_value(arguments).map_err(|error| {
        ToolError::invalid_arguments(format!(
            "invalid arguments for `{tool_name}`: {error}. {}",
            task_tool_argument_hint(tool_name.as_str())
        ))
    })
}

fn task_tool_schema_for_name(tool_name: &str) -> JsonValue {
    match tool_name {
        TASK_CAPABILITIES_TOOL => tool_input_schema::<TaskCapabilityQuery>(),
        TASK_CREATE_TOOL => task_create_schema(),
        TASK_WAIT_TOOL => task_wait_schema(),
        TASK_RESULT_TOOL => task_result_schema(),
        TASK_ACCEPT_TOOL => task_accept_schema(),
        TASK_REVISE_TOOL => task_revise_schema(),
        TASK_CANCEL_TOOL => task_cancel_schema(),
        TASK_FINISH_TOOL => task_finish_schema(),
        TASK_UPDATE_TOOL => task_update_schema(),
        TASK_DETACH_TOOL | TASK_GET_TOOL => task_id_schema(),
        TASK_LIST_TOOL => task_list_schema(),
        TASK_RUN_NOW_TOOL => tool_input_schema::<TaskRunNowToolInput>(),
        TASK_RESCHEDULE_TOOL => task_reschedule_schema(),
        TASK_PAUSE_TOOL => task_pause_schema(),
        TASK_RESUME_TOOL => task_resume_schema(),
        _ => json!({ "type": "object" }),
    }
}

fn task_tool_argument_hint(tool_name: &str) -> &'static str {
    match tool_name {
        TASK_CREATE_TOOL => {
            "Expected fields: title, goal, instructions, inputText or input, outputInstructions, and optional trigger. Use task_start_options for explicit launch profiles and destinations, and task_identity_models_list for provider/model options. For cron set trigger.kind to cron, trigger.cronExpr to 0 7 * * *, and trigger.timezone to Europe/Moscow. Do not use trigger.spec, trigger.schedule, or top-level cron/timezone."
        }
        TASK_RESCHEDULE_TOOL => {
            "Expected fields: taskId and trigger. For scheduled_at set trigger.scheduledAt to a Unix timestamp such as 1893456000 and optional trigger.timezone to UTC. For cron set trigger.cronExpr to 0 7 * * * and trigger.timezone to Europe/Moscow. Do not use trigger.spec."
        }
        TASK_UPDATE_TOOL => {
            "Expected field: taskId plus at least one patch field such as instructions, inputText, input, outputInstructions, or trigger. To change one reviewed run's cap use revisionBudget.runId and revisionBudget.budget.maxRevisionRounds (number or null). For cron set trigger.cronExpr to 0 7 * * * and trigger.timezone to Europe/Moscow. Do not use trigger.spec. Omitted fields stay unchanged; use clear* flags to remove optional values."
        }
        TASK_WAIT_TOOL => {
            "Expected fields: taskIds or runIds, with optional timeoutMs. Use taskIds or runIds arrays, not a single taskId. Example timeoutMs value: 180000."
        }
        TASK_RESULT_TOOL => {
            "Expected field: candidateId for the completed run or review candidate returned by task_get or task_wait. To continue truncated content, pass nextCursor from task_wait or task_result as cursor."
        }
        TASK_ACCEPT_TOOL => {
            "Expected fields: taskId, runId, candidateId, and optional reason. Use candidate ids returned by task_get or task_wait reviewRequired."
        }
        TASK_REVISE_TOOL => {
            "Expected fields: taskId, runId, candidateId, and feedback. Use candidate ids returned by task_get or task_wait reviewRequired and provide concrete fix instructions."
        }
        TASK_CANCEL_TOOL | TASK_FINISH_TOOL | TASK_DETACH_TOOL | TASK_GET_TOOL
        | TASK_PAUSE_TOOL | TASK_RESUME_TOOL | TASK_RUN_NOW_TOOL => {
            "Expected field: taskId. The value must be a 21-character Pioneer entity id."
        }
        TASK_LIST_TOOL => {
            "Expected optional filters such as ownerKind, status, and limit. For current thread tasks, use ownerKind=thread and omit ownerId. Example status value: running. Example limit value: 20."
        }
        _ => "Check the tool schema and use the documented camelCase fields.",
    }
}

fn normalize_task_list_owner_id(
    owner_kind: Option<TaskOwnerKind>,
    owner_id: Option<String>,
    current_thread_id: &str,
) -> Result<Option<String>, ToolError> {
    match (owner_kind, owner_id) {
        (Some(TaskOwnerKind::Thread), None) => Ok(Some(current_thread_id.to_owned())),
        (None, Some(_)) => Err(ToolError::invalid_arguments(
            "`ownerId` requires `ownerKind`; omit ownerId for current workspace tasks, or use ownerKind=thread without ownerId for the current thread",
        )),
        (_, owner_id) => Ok(owner_id),
    }
}

fn validate_id_list(values: Vec<String>, field: &str) -> Result<Vec<String>, ToolError> {
    values
        .into_iter()
        .map(|value| validate_entity_id(value, field))
        .collect()
}

fn validate_entity_id(value: String, field: &str) -> Result<String, ToolError> {
    let value = required_tool_string(Some(value.as_str()), field)?;
    let char_count = value.chars().count();
    if char_count != 21 {
        return Err(ToolError::invalid_arguments(format!(
            "`{field}` must be a Pioneer entity id with exactly 21 characters, got {char_count}"
        )));
    }
    Ok(value)
}

fn validate_candidate_id(value: String, field: &str) -> Result<String, ToolError> {
    let value = required_tool_string(Some(value.as_str()), field)?;
    let char_count = value.chars().count();
    if char_count > 128 {
        return Err(ToolError::invalid_arguments(format!(
            "`{field}` must be at most 128 characters, got {char_count}"
        )));
    }
    Ok(value)
}

fn validate_optional_entity_id(
    value: Option<String>,
    field: &str,
) -> Result<Option<String>, ToolError> {
    value
        .map(|value| validate_entity_id(value, field))
        .transpose()
}

fn clean_optional_string(value: Option<String>) -> Option<String> {
    value
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

fn normalize_task_instructions(
    instructions: Vec<String>,
    durable_prompt: bool,
) -> Result<Vec<String>, ToolError> {
    let mut instructions = instructions
        .into_iter()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
        .collect::<Vec<_>>();
    dedup_preserve_order(&mut instructions);

    if !durable_prompt {
        if instructions.is_empty() {
            instructions.push("Return a concise final result.".to_owned());
        }
        return Ok(instructions);
    }

    if instructions.is_empty() {
        return Err(ToolError::invalid_arguments(
            "`instructions` is required for scheduled, interval, cron, and webhook task_create calls; include self-contained future-run steps, runtime capability selection guidance, and failure conditions",
        ));
    }
    if instructions.len() == 1 && instructions[0] == "Return a concise final result." {
        return Err(ToolError::invalid_arguments(
            "`instructions` for scheduled, interval, cron, and webhook task_create calls cannot use the concise default; provide a self-contained future-run prompt",
        ));
    }

    instructions.insert(
        0,
        "This is a durable task that may run later. On each run, use the current date/time and currently available tools, skills, MCP servers, and built-ins by capability. Do not rely on hidden task-creation chat context or on tool/skill names that are unavailable at run time. If required capability or data is unavailable, fail clearly instead of fabricating a result."
            .to_owned(),
    );
    dedup_preserve_order(&mut instructions);
    Ok(instructions)
}

fn normalize_task_output_instructions(
    output_instructions: Option<String>,
    durable_prompt: bool,
) -> Result<Option<String>, ToolError> {
    let output_instructions = clean_optional_string(output_instructions);
    if durable_prompt && output_instructions.is_none() {
        return Err(ToolError::invalid_arguments(
            "`outputInstructions` is required for scheduled, interval, cron, and webhook task_create calls; specify final result format and failure reporting format",
        ));
    }
    Ok(output_instructions)
}

fn merge_task_agent_input(
    input_text: Option<String>,
    input: Option<TaskAgentInput>,
) -> Result<Option<TaskAgentInput>, ToolError> {
    let input_text = input_text
        .map(|value| required_tool_string(Some(value.as_str()), "inputText"))
        .transpose()?;
    let mut input = input.map(normalize_task_agent_input);
    if let Some(input_text) = input_text {
        match input.as_mut() {
            Some(input) => match input.text.as_deref() {
                Some(existing) if existing == input_text => {}
                Some(existing) => {
                    return Err(ToolError::invalid_arguments(format!(
                        "`inputText` conflicts with `input.text`: got different values `{input_text}` and `{existing}`"
                    )));
                }
                None => input.text = Some(input_text),
            },
            None => {
                input = Some(TaskAgentInput {
                    text: Some(input_text),
                    variables: Vec::new(),
                    attachments: Vec::new(),
                    references: Vec::new(),
                });
            }
        }
    }
    if let Some(input) = input.as_ref() {
        validate_model_visible_task_agent_input(input, "input")?;
    }
    Ok(input)
}

fn normalize_task_agent_input(mut input: TaskAgentInput) -> TaskAgentInput {
    input.text = input
        .text
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty());
    input
}

fn validate_model_visible_context_policy(
    policy: Option<&TaskAgentContextPolicy>,
) -> Result<(), ToolError> {
    let Some(context) = policy.and_then(|policy| policy.custom_context.as_ref()) else {
        return Ok(());
    };
    validate_model_visible_artifact_sources(
        &context.attachments,
        &context.references,
        "contextPolicy.customContext",
    )
}

fn validate_model_visible_task_agent_input(
    input: &TaskAgentInput,
    field: &str,
) -> Result<(), ToolError> {
    validate_model_visible_artifact_sources(&input.attachments, &input.references, field)
}

fn validate_routed_task_disclosure(
    params: &TaskCreateParams,
    disclosure: pioneer_protocol::AgentRouteDisclosurePolicy,
) -> Result<(), ToolError> {
    // A routed Task carries explicit user/agent-provided Task facts even when
    // the canonical action intent contains only the opaque server template.
    if !disclosure.user_input || !disclosure.text {
        return Err(task_tool_authorization_error());
    }
    let Some(spec) = params.agent_spec.as_ref() else {
        return Ok(());
    };
    let input_uses_artifacts = spec.prompt.input.as_ref().is_some_and(|input| {
        !input.attachments.is_empty()
            || input.references.iter().any(|reference| {
                reference.kind == pioneer_protocol::TaskAgentInputReferenceKind::Artifact
            })
    });
    let context_uses_artifacts = spec.context_policy.as_ref().is_some_and(|policy| {
        policy.include_artifacts
            || policy.custom_context.as_ref().is_some_and(|context| {
                !context.attachments.is_empty()
                    || context.references.iter().any(|reference| {
                        reference.kind == pioneer_protocol::TaskAgentInputReferenceKind::Artifact
                    })
            })
    });
    if (input_uses_artifacts || context_uses_artifacts) && !disclosure.artifacts {
        return Err(task_tool_authorization_error());
    }
    let exports_parent_context = spec.context_policy.as_ref().is_some_and(|policy| {
        policy.include_parent_summary
            || !matches!(
                policy.mode,
                pioneer_protocol::TaskAgentContextMode::Empty
                    | pioneer_protocol::TaskAgentContextMode::Custom
            )
    });
    if exports_parent_context && !disclosure.context {
        return Err(task_tool_authorization_error());
    }
    Ok(())
}

fn validate_model_visible_artifact_sources(
    attachments: &[pioneer_protocol::TaskAgentInputAttachment],
    references: &[pioneer_protocol::TaskAgentInputReference],
    field: &str,
) -> Result<(), ToolError> {
    for attachment in attachments {
        if attachment.kind != pioneer_protocol::TaskAgentInputAttachmentKind::Artifact {
            return Err(ToolError::invalid_arguments(format!(
                "`{field}.attachments` accepts only authorized artifact handles; local files and external URLs are not model-visible Task input"
            )));
        }
        if attachment.path.is_some() || attachment.url.is_some() {
            return Err(ToolError::invalid_arguments(format!(
                "`{field}.attachments` must not contain host paths or URLs; use an exact authorized artifactId/versionId handle"
            )));
        }
        validate_exact_artifact_handle_component(
            attachment.artifact_id.as_deref(),
            field,
            "artifactId",
        )?;
        validate_exact_artifact_handle_component(
            attachment.version_id.as_deref(),
            field,
            "versionId",
        )?;
    }
    for reference in references {
        if reference.kind != pioneer_protocol::TaskAgentInputReferenceKind::Artifact {
            continue;
        }
        validate_exact_artifact_handle_component(Some(reference.id.as_str()), field, "id")?;
        validate_exact_artifact_handle_component(
            reference.version_id.as_deref(),
            field,
            "versionId",
        )?;
    }
    Ok(())
}

fn validate_exact_artifact_handle_component(
    value: Option<&str>,
    field: &str,
    component: &str,
) -> Result<(), ToolError> {
    let Some(value) = value else {
        return Err(ToolError::invalid_arguments(format!(
            "`{field}` artifact handle requires `{component}`"
        )));
    };
    if value.is_empty() || value.trim() != value {
        return Err(ToolError::invalid_arguments(format!(
            "`{field}` artifact handle requires an exact non-empty `{component}`"
        )));
    }
    Ok(())
}

fn validate_model_task_tool_policy(
    policy: Option<&pioneer_protocol::TaskAgentToolPolicy>,
) -> Result<(), ToolError> {
    if policy.is_some_and(|policy| !policy.allowed_paths.is_empty()) {
        return Err(ToolError::invalid_arguments(
            "model-facing Task tools do not accept raw `toolPolicy.allowedPaths`; child filesystem authority is inherited from the immutable execution security cap",
        ));
    }
    Ok(())
}

fn requires_durable_agent_prompt(kind: TaskTriggerKind) -> bool {
    matches!(
        kind,
        TaskTriggerKind::ScheduledAt | TaskTriggerKind::Interval | TaskTriggerKind::Cron
    )
}

fn dedup_preserve_order(values: &mut Vec<String>) {
    let mut seen = BTreeSet::new();
    values.retain(|value| seen.insert(value.clone()));
}

fn function_output(payload: JsonValue) -> Box<dyn ToolOutput> {
    let text = serde_json::to_string_pretty(&payload).unwrap_or_else(|_| payload.to_string());
    Box::new(FunctionToolOutput::with_payload(text, true, payload))
}

fn required_tool_string(value: Option<&str>, field: &str) -> Result<String, ToolError> {
    let Some(value) = value.map(str::trim).filter(|value| !value.is_empty()) else {
        return Err(ToolError::invalid_arguments(format!(
            "`{field}` is required"
        )));
    };
    Ok(value.to_owned())
}

async fn current_parent_task_id(
    processor: &Arc<MessageProcessor>,
    context: &TaskTurnContext,
) -> anyhow::Result<Option<String>> {
    if let Some(binding) = processor
        .crud_store
        .get_task_run_thread_binding_by_thread(context.thread_id.as_str())
        .await?
        && binding.binding_kind == TaskRunThreadBindingKind::PrimaryExecutor
    {
        return Ok(Some(binding.task_id));
    }

    Ok(None)
}

async fn current_thread_model_identity(
    processor: &Arc<MessageProcessor>,
    context: &TaskTurnContext,
) -> Result<(String, String), ToolError> {
    let thread = processor
        .crud_store
        .get_thread_model(context.thread_id.as_str())
        .await
        .map_err(task_runtime_tool_error)?
        .ok_or_else(|| {
            ToolError::execution_failed(format!(
                "unable to resolve current thread `{}` model identity",
                context.thread_id
            ))
        })?;

    let model = thread.model.trim();
    if model.is_empty() {
        return Err(ToolError::execution_failed(format!(
            "thread `{}` has empty model",
            context.thread_id
        )));
    }

    let model_provider = thread.model_provider.trim();
    if model_provider.is_empty() {
        return Err(ToolError::execution_failed(format!(
            "thread `{}` has empty model_provider",
            context.thread_id
        )));
    }

    Ok((model.to_owned(), model_provider.to_owned()))
}

async fn current_turn_security_cap(
    processor: &Arc<MessageProcessor>,
    context: &TaskTurnContext,
) -> Result<pioneer_protocol::TaskAgentSecurityCap, ToolError> {
    let snapshot = processor
        .crud_store
        .get_turn_execution_security_snapshot(context.turn_id.as_str())
        .await
        .map_err(task_runtime_tool_error)?;

    let Some(record) = snapshot else {
        return Err(ToolError::execution_failed(format!(
            "turn `{}`/`{}` is missing execution security snapshot while resolving task security cap",
            context.thread_id, context.turn_id
        )));
    };

    Ok(crate::turn_security::task_security_cap_from_snapshot(
        &record.snapshot,
    ))
}

async fn inherited_max_depth(
    processor: &Arc<MessageProcessor>,
    parent_task_id: Option<&str>,
) -> Result<i64, ToolError> {
    let Some(parent_task_id) = parent_task_id else {
        return Ok(DEFAULT_ROOT_MAX_DEPTH);
    };
    let response = processor
        .crud_store
        .get_task(parent_task_id)
        .await
        .map_err(task_runtime_tool_error)?
        .ok_or_else(|| {
            ToolError::invalid_arguments(format!("parent task `{parent_task_id}` not found"))
        })?;
    Ok(response
        .agent_specs
        .last()
        .map(|spec| spec.max_depth)
        .unwrap_or(DEFAULT_ROOT_MAX_DEPTH))
}

fn linked_observation(r: &LinkedTaskReference) -> anyhow::Result<Option<AttachedObservation>> {
    let observation = r
        .observation
        .as_deref()
        .map(serde_json::from_str::<AttachedObservation>)
        .transpose()?;
    if let Some(obs) = &observation {
        anyhow::ensure!(
            obs.item().task.id == r.id
                && obs.item().run.as_ref().map(|run| &run.id) == r.run_id.as_ref(),
            "invalid linked task receipt"
        );
    }
    Ok(observation)
}

async fn authorized_attached_links(
    processor: &MessageProcessor,
    context: &TaskTurnContext,
    root: Option<&TaskToolAuthorizationScope>,
) -> Result<Vec<LinkedTaskReference>, String> {
    let links = processor
        .crud_store
        .linked_attached_for_turn(&context.thread_id, &context.turn_id)
        .await
        .map_err(|e| e.to_string())?;
    if links.iter().any(|r| {
        r.workspace_id != context.workspace_id
            || !root.is_some_and(|s| s.root_thread_id == r.root_thread_id)
    }) {
        return Err(task_tool_authorization_error().to_string());
    }
    Ok(links)
}

fn add_linked_outcomes(
    snapshot: &mut TaskFinalizationSnapshot,
    links: &[LinkedTaskReference],
) -> Result<(), String> {
    for r in links {
        let card = r
            .anchor
            .as_deref()
            .map(serde_json::from_str::<TaskTurnItem>)
            .transpose()
            .map_err(|e| e.to_string())?;
        let observation = linked_observation(r).map_err(|e| e.to_string())?;
        let title = card
            .as_ref()
            .map(|a| a.title.clone())
            .unwrap_or_else(|| r.gateway_name.clone());
        let child_thread_id = card.as_ref().and_then(|c| c.child_thread_id.clone());
        let child_turn_id = card.as_ref().and_then(|c| c.child_turn_id.clone());
        if r.revoked {
            snapshot.terminal.push(TerminalTaskObservation {
                task_id: r.id.clone(),
                task_revision: r.revision.saturating_add(1),
                accepted_candidate_id: None,
                run_id: r.run_id.clone(),
                title,
                status: "cancelled".into(),
                summary: None,
                error_message: None,
                child_thread_id: None,
                child_turn_id: None,
            });
            continue;
        }
        match observation {
            Some(AttachedObservation::Review(review)) => {
                let candidate = review.candidate;
                snapshot
                    .review_required
                    .push(ReviewRequiredTaskObservation {
                        task_id: r.id.clone(),
                        run_id: candidate.run_id,
                        candidate_id: candidate.id,
                        title,
                        status: task_status_label(review.item.task.status),
                        candidate_status: candidate_status_label(candidate.status),
                        round: candidate.round,
                        summary: candidate.summary,
                        result_preview: card.and_then(|c| c.result_preview),
                        diagnostics: vec![],
                        extraction_error_preview: None,
                        child_thread_id,
                        child_turn_id,
                        max_revision_rounds: (!review.unlimited_revision_rounds)
                            .then_some(review.max_revision_rounds),
                        remaining_revision_rounds: (!review.unlimited_revision_rounds)
                            .then_some(review.remaining_revision_rounds),
                        allowed_actions: review
                            .allowed_actions
                            .into_iter()
                            .map(wait_review_action_label)
                            .map(str::to_owned)
                            .collect(),
                        revision_blocked_reason: review
                            .revision_blocked_reason
                            .map(wait_revision_blocked_reason_label)
                            .map(str::to_owned),
                    });
            }
            Some(AttachedObservation::Item { item, accepted })
                if item.task.status.is_terminal() =>
            {
                snapshot.terminal.push(TerminalTaskObservation {
                    task_id: r.id.clone(),
                    task_revision: item.task.revision,
                    accepted_candidate_id: accepted,
                    run_id: r.run_id.clone(),
                    title,
                    status: task_status_label(item.task.status),
                    summary: card.as_ref().and_then(|c| c.result_preview.clone()),
                    error_message: card.and_then(|c| c.error_preview),
                    child_thread_id,
                    child_turn_id,
                });
            }
            _ => snapshot.pending.push(PendingAttachedTask {
                task_id: r.id.clone(),
                run_id: r.run_id.clone(),
                title,
                status: card
                    .map(|c| task_status_label(c.status))
                    .unwrap_or_else(|| "queued".into()),
            }),
        }
    }
    Ok(())
}

async fn authorized_attached_tasks(
    processor: &Arc<MessageProcessor>,
    context: &TaskTurnContext,
    root: Option<&TaskToolAuthorizationScope>,
) -> Result<Vec<Task>, String> {
    let tasks = attached_tasks_for_turn(processor, context)
        .await
        .map_err(|error| format!("{error:#}"))?;
    // A linked Turn can finalize its own empty aggregate. Only a root
    // capsule admits observing or managing attached children.
    if root.is_none() && !tasks.is_empty() {
        return Err(task_tool_authorization_error().to_string());
    }
    Ok(tasks)
}

async fn attached_tasks_for_turn(
    processor: &Arc<MessageProcessor>,
    context: &TaskTurnContext,
) -> anyhow::Result<Vec<Task>> {
    Ok(processor
        .crud_store
        .list_tasks_created_by_turn(
            context.workspace_id.as_str(),
            context.thread_id.as_str(),
            context.turn_id.as_str(),
        )
        .await?
        .into_iter()
        .filter(|task| {
            task.lifecycle_policy
                .as_ref()
                .map(|policy| policy.attachment == TaskAttachmentMode::Attached)
                .unwrap_or(false)
        })
        .collect())
}

pub(crate) async fn observed_terminal_task_outcomes(
    processor: &Arc<MessageProcessor>,
    context: &TaskTurnContext,
) -> anyhow::Result<BTreeSet<pioneer_agent::ObservedTaskOutcome>> {
    let parent_items = processor
        .crud_store
        .list_turn_items_by_type(context.turn_id.as_str(), "system_event")
        .await?;
    let mut outcomes = BTreeSet::new();
    for item in parent_items {
        let TurnItem::SystemEvent {
            code,
            details: Some(details),
            ..
        } = item
        else {
            continue;
        };
        if code.as_deref() != Some("task.terminal.observed") {
            continue;
        }
        // Legacy ID-only markers cannot prove which outcome was delivered.
        if let Some(keys) = details.get("outcomes") {
            outcomes.extend(
                serde_json::from_value::<BTreeSet<pioneer_agent::ObservedTaskOutcome>>(
                    keys.clone(),
                )
                .unwrap_or_default(),
            );
        }
    }
    // A mutation receipt proves commit, not delivery. Only a successful native
    // completion with its actual result can supplement the observation events.
    // The turn-scoped item lane survives restart and includes earlier attempts
    // of this logical turn; do not restrict it to the latest session generation.
    let Some(cli_binding) = processor
        .crud_store
        .get_cli_runtime_turn_binding_control(&context.turn_id)
        .await?
    else {
        return Ok(outcomes);
    };
    if cli_binding.workspace_id != context.workspace_id
        || cli_binding.thread_id != context.thread_id
    {
        return Ok(outcomes);
    }
    let bindings = processor
        .crud_store
        .list_turn_mcp_bindings(&context.turn_id)
        .await?;
    let mut tools = processor
        .crud_store
        .list_turn_items_with_status_by_type_for_turns(
            std::slice::from_ref(&context.turn_id),
            "dynamic_tool_call",
        )
        .await?;
    for (item, lifecycle) in tools.remove(&context.turn_id).unwrap_or_default() {
        if lifecycle.as_deref() != Some("completed") {
            continue;
        }
        let TurnItem::DynamicToolCall {
            id,
            tool_name,
            status: pioneer_protocol::ToolCallStatus::Completed,
            success: Some(true),
            storage,
            ..
        } = item
        else {
            continue;
        };
        let metadata = match storage {
            ToolStoragePayload::Metadata { metadata } => metadata.to_json(),
            ToolStoragePayload::Summary(summary) => summary.metadata.to_json(),
            _ => continue,
        };
        let Some(binding) = bindings.iter().find(|binding| {
            binding.canonical_callable_name == tool_name
                && binding.raw_tool_name == tool_name
                && crate::turn_mcp::native_tools::NativeToolFamily::from_server_id(
                    &binding.server_installation_id,
                ) == Some(crate::turn_mcp::native_tools::NativeToolFamily::Tasks)
                && crate::turn_mcp::native_tools::current_identity(&context.workspace_id, binding)
                    .is_ok()
        }) else {
            continue;
        };
        // The Gateway can confirm execution before the native response arrives.
        // Only the existing native observation/continuation receipts prove delivery.
        if metadata["responseDelivery"] == "unconfirmed" {
            continue;
        }
        if metadata["canonicalCallableName"].as_str() != Some(tool_name.as_str())
            || metadata["rawToolName"].as_str() != Some(binding.raw_tool_name.as_str())
            || metadata["serverInstallationId"].as_str()
                != Some(binding.server_installation_id.as_str())
            || metadata["serverName"].as_str() != Some(binding.server_name.as_str())
            || metadata["providerCallId"].as_str() != Some(id.as_str())
            || metadata["sessionGeneration"].as_u64().is_none()
            || metadata["invocationCorrelationId"]
                .as_str()
                .is_none_or(|id| id.is_empty())
            || metadata["status"].as_str() != Some("completed")
        {
            continue;
        }
        // Older items can still have sufficient canonical structuredContent.
        // Content-only metadata that was already redacted cannot be recovered.
        let payload = metadata
            .get("taskResult")
            .cloned()
            .or_else(|| delivered_task_payload(&metadata["result"]));
        if let Some(payload) = payload {
            outcomes.extend(pioneer_agent::observed_terminal_task_outcomes_from_payload(
                &tool_name, &payload,
            ));
        }
    }
    Ok(outcomes)
}

// These are native MCP result envelopes/content blocks, never display text or
// arguments. Codex preserves the envelope; Claude normalizes tool_result.content
// to it; OpenCode preserves the exact returned content array. Missing/omitted
// result metadata deliberately leaves the terminal task for the existing gate.
pub(crate) fn delivered_task_payload(result: &JsonValue) -> Option<JsonValue> {
    if result.get("isError").and_then(JsonValue::as_bool) == Some(true) {
        return None;
    }
    if let Some(payload) = result
        .get("structuredContent")
        .filter(|value| value.is_object())
    {
        return Some(payload.clone());
    }
    let content = result.get("content").unwrap_or(result);
    let text = if let Some(text) = content.as_str() {
        text
    } else {
        let blocks = content.as_array()?;
        let [block] = blocks.as_slice() else {
            return None;
        };
        if block.get("type")?.as_str()? != "text" {
            return None;
        }
        block.get("text")?.as_str()?
    };
    serde_json::from_str(text).ok()
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct TaskWaitSignature {
    task_ids: Vec<String>,
    run_ids: Vec<String>,
    mode: pioneer_protocol::TaskWaitMode,
}

impl TaskWaitSignature {
    fn from_params(params: &pioneer_protocol::TaskWaitParams) -> Self {
        let mut task_ids = params.task_ids.clone();
        task_ids.sort();
        task_ids.dedup();
        let mut run_ids = params.run_ids.clone();
        run_ids.sort();
        run_ids.dedup();
        Self {
            task_ids,
            run_ids,
            mode: params.mode,
        }
    }

    fn to_json(&self) -> JsonValue {
        json!({
            "taskIds": self.task_ids,
            "runIds": self.run_ids,
            "mode": wait_mode_label(self.mode),
        })
    }
}

fn wait_result_from_storage(storage: &ToolStoragePayload) -> Option<JsonValue> {
    match storage {
        ToolStoragePayload::Metadata { metadata } => {
            metadata.to_json().get("sanitizedResult").cloned()
        }
        ToolStoragePayload::Summary(summary) => {
            summary.metadata.to_json().get("sanitizedResult").cloned()
        }
        _ => None,
    }
}

fn is_revision_budget_update(invocation: &ToolInvocation) -> bool {
    invocation.tool_name == TASK_UPDATE_TOOL
        && matches!(&invocation.payload, ToolPayload::Function { arguments }
            if arguments.get("revisionBudget").is_some_and(JsonValue::is_object))
}

fn mutation_idempotency_key_for_item(
    tool_name: &str,
    item_id: &str,
    arguments: &JsonValue,
) -> Option<String> {
    arguments
        .get("idempotencyKey")
        .or_else(|| arguments.get("idempotency_key"))
        .and_then(JsonValue::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .or_else(|| Some(format!("{tool_name}:{item_id}")))
}

pub(crate) fn is_webhook_trigger(spec: &TaskTriggerSpec) -> bool {
    matches!(spec, TaskTriggerSpec::External { source, .. } if source == "webhook")
}

/// Only callers that just authorized creation or reading of this exact Task
/// may enrich a response. General projections and event notifications never
/// use this helper and never carry the capability URL.
pub(crate) async fn enrich_task_webhook_output(
    processor: &MessageProcessor,
    triggers: &[TaskTrigger],
    output: &mut JsonValue,
) -> anyhow::Result<()> {
    let Some(trigger) = triggers
        .iter()
        .find(|trigger| is_webhook_trigger(&trigger.spec) && trigger.webhook_secret_ref.is_some())
    else {
        return Ok(());
    };
    let secret_ref = trigger
        .webhook_secret_ref
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("webhook secret unavailable"))?;
    let (url, scope) = processor
        .webhook_endpoint(
            pioneer_protocol::WebhookTarget::Task,
            &trigger.id,
            secret_ref,
        )
        .await?;
    let object = output
        .as_object_mut()
        .ok_or_else(|| anyhow::anyhow!("invalid task response"))?;
    object.insert("webhookUrl".to_owned(), JsonValue::String(url));
    object.insert(
        "webhookScope".to_owned(),
        JsonValue::String(scope.to_owned()),
    );
    Ok(())
}

fn linked_create_output(r: &pioneer_crud::LinkedTaskReference, item: &TaskTurnItem) -> JsonValue {
    let waitable = item.attachment == TaskAttachmentMode::Attached && !item.status.is_terminal();
    let mut out = json!({"taskId":r.id,"title":item.title,"status":item.status,"runId":item.run_id,
        "gatewayId":r.gateway_id,"gatewayName":r.gateway_name,"attachment":item.attachment,"waitable":waitable});
    if waitable {
        out["waitRecommendation"] =
            json!("call_task_wait_for_active_attached_work_before_final_answer");
    }
    out
}

fn task_create_tool_output(response: &TaskCreateResponse, anchor: &TaskTurnItem) -> JsonValue {
    let attachment = task_create_response_attachment(response);
    let waitable = task_create_response_waitable(response);

    json!({
        "taskId": response.task.id,
        "runId": response.run.as_ref().map(|run| run.id.clone()),
        "waitable": waitable,
        "waitRecommendation": task_create_wait_recommendation(response, waitable),
        "status": task_status_label(response.task.status),
        "title": response.task.title,
        "attachment": match attachment {
            TaskAttachmentMode::Attached => "attached",
            TaskAttachmentMode::Detached => "detached",
        },
        "deliveryMode": response.task.delivery_policy.as_ref().map(|policy| {
            task_delivery_mode_label(policy.mode)
        }),
        "deliveryThreadTarget": response.task.delivery_policy.as_ref().and_then(|policy| {
            policy.thread_target.map(task_delivery_thread_target_label)
        }),
        "trigger": task_trigger_model_output(&response.trigger),
        "triggerKind": trigger_kind_label(response.trigger.kind()),
        "nextFireAt": response.trigger.next_fire_at,
        "validationHints": task_create_validation_hints(response, waitable),
        "depth": anchor.depth,
        "maxDepth": anchor.max_depth,
        "childThreadId": anchor.child_thread_id,
        "childTurnId": anchor.child_turn_id,
        "reviewBudget": response.agent_spec.as_ref()
            .and_then(|spec| spec.review_policy.as_ref())
            .filter(|policy| policy.is_enabled())
            .map(|policy| pioneer_protocol::TaskRevisionBudget {
                max_revision_rounds: policy.effective_max_revision_rounds(),
            }),
    })
}

fn task_accept_tool_output(response: &TaskAcceptResponse, final_answer_allowed: bool) -> JsonValue {
    let result = crate::task_projection::project_result(&response.result);
    json!({
        "accepted": response.accepted,
        "alreadyAccepted": response.already_accepted,
        "taskId": response.task.id,
        "runId": response.run.id,
        "candidateId": response.candidate.id,
        "status": task_status_label(response.task.status),
        "runStatus": run_status_label(response.run.status),
        "candidateStatus": candidate_status_label(response.candidate.status),
        "reviewEventId": response.review_event.id,
        "reviewerKind": reviewer_kind_label(response.review_event.reviewer_kind),
        "summary": result.summary,
        "result": result,
        "childThreadId": response.child_thread_id,
        "childTurnId": response.child_turn_id,
        "taskTerminal": response.task.status.is_terminal(),
        "finalAnswerAllowed": final_answer_allowed,
    })
}

fn task_revise_tool_output(response: &TaskReviseResponse) -> JsonValue {
    json!({
        "requested": response.requested,
        "alreadyRequested": response.already_requested,
        "taskId": response.task.id,
        "runId": response.run.id,
        "candidateId": response.candidate.id,
        "status": task_status_label(response.task.status),
        "runStatus": run_status_label(response.run.status),
        "candidateStatus": candidate_status_label(response.candidate.status),
        "reviewEventId": response.review_event.id,
        "revisionTaskRunTurnId": response.task_run_turn.id,
        "round": response.round,
        "childThreadId": response.child_thread_id,
        "childTurnId": response.child_turn_id,
        "feedback": response.feedback,
        "additionalInstructions": response.additional_instructions,
        "waitForRevision": true,
    })
}

fn task_trigger_model_output(trigger: &TaskTrigger) -> JsonValue {
    strip_json_nulls(match &trigger.spec {
        TaskTriggerSpec::Immediate => json!({
            "kind": "immediate",
        }),
        TaskTriggerSpec::ScheduledAt {
            scheduled_at,
            timezone,
            catch_up_policy,
        } => json!({
            "kind": "scheduled_at",
            "scheduledAt": scheduled_at,
            "timezone": timezone,
            "catchUpPolicy": catch_up_policy,
        }),
        TaskTriggerSpec::Interval {
            interval_seconds,
            interval_anchor_at,
            catch_up_policy,
        } => json!({
            "kind": "interval",
            "intervalSeconds": interval_seconds,
            "intervalAnchorAt": interval_anchor_at,
            "catchUpPolicy": catch_up_policy,
        }),
        TaskTriggerSpec::Cron {
            cron_expr,
            timezone,
            catch_up_policy,
        } => json!({
            "kind": "cron",
            "cronExpr": cron_expr,
            "timezone": timezone,
            "catchUpPolicy": catch_up_policy,
        }),
        TaskTriggerSpec::Manual { allowed_actor } => json!({
            "kind": "manual",
            "allowedActor": allowed_actor,
        }),
        TaskTriggerSpec::External {
            source,
            event_type,
            filter,
        } => json!({
            "kind": "external",
            "source": source,
            "eventType": event_type,
            "filter": filter,
        }),
        TaskTriggerSpec::Dependency { policy } => json!({
            "kind": "dependency",
            "policy": policy,
        }),
    })
}

fn task_trigger_details_output(triggers: &[TaskTrigger]) -> Vec<JsonValue> {
    triggers.iter().map(task_trigger_detail_output).collect()
}

fn task_trigger_detail_output(trigger: &TaskTrigger) -> JsonValue {
    let mut value = task_trigger_model_output(trigger);
    let Some(object) = value.as_object_mut() else {
        return value;
    };
    object.insert(
        "triggerId".to_owned(),
        JsonValue::String(trigger.id.clone()),
    );
    object.insert(
        "taskId".to_owned(),
        JsonValue::String(trigger.task_id.clone()),
    );
    object.insert(
        "status".to_owned(),
        serde_json::to_value(trigger.status).unwrap_or(JsonValue::Null),
    );
    if let Some(next_fire_at) = trigger.next_fire_at {
        object.insert("nextFireAt".to_owned(), JsonValue::from(next_fire_at));
    }
    if let Some(last_fire_at) = trigger.last_fire_at {
        object.insert("lastFireAt".to_owned(), JsonValue::from(last_fire_at));
    }
    object.insert("createdAt".to_owned(), JsonValue::from(trigger.created_at));
    object.insert("updatedAt".to_owned(), JsonValue::from(trigger.updated_at));
    value
}

fn strip_json_nulls(value: JsonValue) -> JsonValue {
    match value {
        JsonValue::Object(object) => JsonValue::Object(
            object
                .into_iter()
                .filter_map(|(key, value)| {
                    let value = strip_json_nulls(value);
                    (!value.is_null()).then_some((key, value))
                })
                .collect(),
        ),
        JsonValue::Array(items) => {
            JsonValue::Array(items.into_iter().map(strip_json_nulls).collect())
        }
        other => other,
    }
}

fn task_create_validation_hints(
    response: &TaskCreateResponse,
    waitable: bool,
) -> Vec<&'static str> {
    let mut hints = Vec::new();
    let immediate_detached = response.trigger.kind() == TaskTriggerKind::Immediate
        && task_create_response_attachment(response) == TaskAttachmentMode::Detached;
    if matches!(
        response.trigger.kind(),
        TaskTriggerKind::ScheduledAt | TaskTriggerKind::Interval | TaskTriggerKind::Cron
    ) {
        hints.push("scheduled_task_has_no_active_run_until_due");
        hints.push("do_not_call_task_wait_when_waitable_false");
        hints.push("future_run_prompt_must_be_self_contained");
    }
    if response.trigger.spec.subscription().is_some() {
        hints.push("task_waits_for_worker_events_or_configured_schedule");
        hints.push("do_not_call_task_wait_when_waitable_false");
        hints.push("future_run_prompt_must_be_self_contained");
    }
    if is_webhook_trigger(&response.trigger.spec) {
        hints.push("webhook_task_waits_for_request");
        hints.push("do_not_call_task_wait_when_waitable_false");
        hints.push("future_run_prompt_must_be_self_contained");
    }
    if waitable {
        hints.push("active_attached_task_should_be_joined_before_final_answer");
    }
    if immediate_detached {
        hints.push("immediate_detached_task_runs_in_background");
        hints.push("do_not_call_task_wait_for_detached_task");
        if response
            .task
            .delivery_policy
            .as_ref()
            .is_some_and(task_delivery_policy_targets_origin_thread)
        {
            hints.push("result_will_be_delivered_to_origin_thread");
        }
    }
    hints
}

fn task_create_response_waitable(response: &TaskCreateResponse) -> bool {
    if is_webhook_trigger(&response.trigger.spec)
        && response
            .run
            .as_ref()
            .is_none_or(|run| run.status.is_terminal())
    {
        return false;
    }
    task_create_response_attachment(response) == TaskAttachmentMode::Attached
        && (response
            .run
            .as_ref()
            .is_some_and(|run| !run.status.is_terminal())
            || matches!(
                response.task.status,
                TaskStatus::Queued | TaskStatus::Running | TaskStatus::Waiting
            ))
}

fn task_create_wait_recommendation(response: &TaskCreateResponse, waitable: bool) -> &'static str {
    if waitable {
        return "call_task_wait_for_active_attached_work_before_final_answer";
    }
    match response.trigger.kind() {
        TaskTriggerKind::Dependency if response.trigger.spec.subscription().is_some() => {
            "do_not_call_task_wait_confirm_task_event_subscription"
        }
        TaskTriggerKind::External if is_webhook_trigger(&response.trigger.spec) => {
            "do_not_call_task_wait_confirm_webhook_endpoint"
        }
        TaskTriggerKind::ScheduledAt | TaskTriggerKind::Interval | TaskTriggerKind::Cron => {
            "do_not_call_task_wait_confirm_schedule"
        }
        TaskTriggerKind::Immediate
            if task_create_response_attachment(response) == TaskAttachmentMode::Detached =>
        {
            if response
                .task
                .delivery_policy
                .as_ref()
                .is_some_and(task_delivery_policy_targets_origin_thread)
            {
                "do_not_call_task_wait_background_result_delivers_to_origin"
            } else {
                "do_not_call_task_wait_observe_detached_task"
            }
        }
        _ => "do_not_call_task_wait_unless_an_active_run_exists",
    }
}

fn task_create_response_attachment(response: &TaskCreateResponse) -> TaskAttachmentMode {
    response
        .task
        .lifecycle_policy
        .as_ref()
        .map(|policy| policy.attachment)
        .unwrap_or(TaskAttachmentMode::Detached)
}

fn task_delivery_mode_label(mode: TaskDeliveryMode) -> &'static str {
    match mode {
        TaskDeliveryMode::None => "none",
        TaskDeliveryMode::Thread => "thread",
        TaskDeliveryMode::UserNotification => "user_notification",
        TaskDeliveryMode::LinkedGateway => "linked_gateway",
        TaskDeliveryMode::Webhook => "webhook",
    }
}

fn task_delivery_thread_target_label(
    target: pioneer_protocol::TaskDeliveryThreadTarget,
) -> &'static str {
    match target {
        pioneer_protocol::TaskDeliveryThreadTarget::OriginThread => "origin_thread",
        pioneer_protocol::TaskDeliveryThreadTarget::CurrentThread => "current_thread",
        pioneer_protocol::TaskDeliveryThreadTarget::CollaborationRoot => "collaboration_root",
        pioneer_protocol::TaskDeliveryThreadTarget::ExactThread => "exact_thread",
    }
}

fn task_delivery_policy_targets_origin_thread(policy: &TaskDeliveryPolicy) -> bool {
    policy.mode == TaskDeliveryMode::Thread
        && policy.include_result
        && policy.thread_target == Some(pioneer_protocol::TaskDeliveryThreadTarget::OriginThread)
}

fn task_update_tool_output(response: &TaskUpdateResponse) -> JsonValue {
    let mut output = json!({
        "task": task_summary(&response.task),
        "changedFields": &response.changed_fields,
        "trigger": response.trigger.as_ref().map(task_trigger_detail_output),
        "revision": response.task.revision,
    });
    if let Some(spec) = response.agent_spec.as_ref()
        && let Some(run_id) = spec.run_id.as_ref()
        && let Some(budget) = spec
            .review_policy
            .as_ref()
            .and_then(|policy| policy.run_revision_budget.as_ref())
    {
        output["revisionBudget"] = json!({"runId": run_id, "budget": budget});
    }
    output
}

fn task_wait_tool_output(
    response: &pioneer_protocol::TaskWaitResponse,
    signature: &TaskWaitSignature,
    review_content: &BTreeMap<String, PublicTaskReviewContent>,
) -> JsonValue {
    task_wait_output_with_links(response, signature, review_content, &[])
}

fn task_wait_output_with_links(
    response: &pioneer_protocol::TaskWaitResponse,
    signature: &TaskWaitSignature,
    review_content: &BTreeMap<String, PublicTaskReviewContent>,
    links: &[AttachedObservation],
) -> JsonValue {
    let projected =
        crate::task_projection::project_task_wait_with_review_content(response, review_content);
    let mut output = serde_json::to_value(projected).unwrap_or_else(|_| json!({}));
    if let Some(object) = output.as_object_mut() {
        object.insert("waitSignature".to_owned(), signature.to_json());
    }
    if let Some(completed) = output
        .get_mut("completed")
        .and_then(JsonValue::as_array_mut)
    {
        for (item, projected) in response.completed.iter().zip(completed) {
            if let Some(id) = &item.auto_accepted_candidate_id
                && let Some(run) = projected.get_mut("run")
            {
                run["candidateId"] = json!(id);
            }
        }
    }

    for observation in links {
        let (key, value) = match observation {
            AttachedObservation::Review(review) => ("reviewRequired", json!(review)),
            AttachedObservation::Item { item, accepted } => {
                let key = match item.task.status {
                    TaskStatus::Completed => "completed",
                    TaskStatus::Failed => "failed",
                    TaskStatus::Blocked => "blocked",
                    TaskStatus::Cancelled => "cancelled",
                    _ => "pending",
                };
                let mut value = json!(item);
                if let Some(id) = accepted {
                    value["run"]["candidateId"] = json!(id);
                }
                (key, value)
            }
        };
        let mut value = value;
        if let Some(content) = observation
            .candidate()
            .and_then(|id| review_content.get(id))
        {
            value["reviewContent"] = json!(content);
            if pioneer_tools::thread_read_page_bytes(&output)
                .saturating_add(pioneer_tools::thread_read_page_bytes(&value))
                > pioneer_protocol::TOOL_RESPONSE_MAX_BYTES
            {
                value.as_object_mut().unwrap().remove("reviewContent");
            }
        }
        if let Some(items) = output[key].as_array_mut() {
            items.push(value);
        }
    }
    // Each inserted field increases both JSON envelopes by the same number of
    // bytes. Measure the larger envelope after adding all candidate references.
    if !response.completed.is_empty() && !review_content.is_empty() {
        let mut remaining_bytes = pioneer_protocol::TOOL_RESPONSE_MAX_BYTES
            .saturating_sub(pioneer_tools::thread_read_page_bytes(&output));
        if let Some(completed) = output
            .get_mut("completed")
            .and_then(JsonValue::as_array_mut)
        {
            for (item, projected) in response.completed.iter().zip(completed) {
                let Some(content) = item
                    .auto_accepted_candidate_id
                    .as_ref()
                    .and_then(|id| review_content.get(id))
                else {
                    continue;
                };
                let Ok(content) = serde_json::to_value(content) else {
                    continue;
                };
                let bytes = content.to_string().len() + r#","reviewContent":"#.len();
                if bytes <= remaining_bytes {
                    projected["reviewContent"] = content;
                    remaining_bytes -= bytes;
                }
            }
        }
    }
    output
}

fn task_get_tool_output(
    response: &TaskGetResponse,
    configuration_allowed: bool,
    observations: &[pioneer_crud::TaskRunExecutionObservationRecord],
    observed_at: i64,
) -> Result<JsonValue, ToolError> {
    let by_run = observations
        .iter()
        .map(|observation| (observation.run_id.as_str(), observation))
        .collect::<BTreeMap<_, _>>();
    let mut projected = crate::task_projection::project_task_get_with_configuration(
        response,
        false,
        configuration_allowed,
    );
    for run in &mut projected.runs {
        let observation = by_run.get(run.id.as_str()).copied();
        run.execution = Some(pioneer_protocol::PublicTaskRunExecutionObservation {
            status: observation.map(|value| value.status),
            heartbeat_at: observation.and_then(|value| value.heartbeat_at),
            last_activity_at: observation.and_then(|value| value.last_activity_at),
            observed_at,
        });
    }
    let mut output = serde_json::to_value(projected)
        .map_err(|error| ToolError::execution_failed(format!("failed to project task: {error}")))?;
    if let Some(runs) = output.get_mut("runs").and_then(JsonValue::as_array_mut) {
        for (source, projected) in response.runs.iter().zip(runs) {
            if let Some(id) = pioneer_tasks::auto_accepted_candidate_id(response, source) {
                projected["candidateId"] = json!(id);
            }
        }
    }
    Ok(output)
}

fn task_wait_non_waitable_output(
    signature: &TaskWaitSignature,
    non_waitable: Vec<JsonValue>,
    waitable_task_ids: Vec<String>,
    has_run_targets: bool,
) -> JsonValue {
    let recommendation = if waitable_task_ids.is_empty() && !has_run_targets {
        "confirm_scheduled_task"
    } else {
        "call_task_wait_again_only_for_waitable_active_runs"
    };

    json!({
        "waitable": false,
        "reason": "scheduled_task_has_no_active_run",
        "message": "One or more targets are scheduled for future execution and have no active run to wait for. Do not call task_wait for scheduled, interval, or cron tasks after task_create returned waitable=false/runId=null; confirm the schedule instead.",
        "waitSignature": signature.to_json(),
        "nonWaitable": non_waitable,
        "waitableTaskIds": waitable_task_ids,
        "hasRunTargets": has_run_targets,
        "recommendation": recommendation,
        "timedOut": false,
    })
}

fn non_waitable_guard_item_output(item: &pioneer_protocol::TaskWaitNonWaitableItem) -> JsonValue {
    json!({
        "taskId": item.item.task.id,
        "title": item.item.task.title,
        "status": task_status_label(item.item.task.status),
        "triggerKind": null,
        "nextFireAt": item.next_fire_at,
        "runId": null,
        "waitable": false,
        "reason": match item.reason {
            pioneer_protocol::TaskWaitNonWaitableReason::FutureScheduledTaskWithoutActiveRun => {
                "future_scheduled_task_without_active_run"
            }
        },
    })
}

fn wait_mode_label(mode: pioneer_protocol::TaskWaitMode) -> &'static str {
    match mode {
        pioneer_protocol::TaskWaitMode::AllTerminal => "all_terminal",
        pioneer_protocol::TaskWaitMode::AnyTerminal => "any_terminal",
        pioneer_protocol::TaskWaitMode::AllTerminalOrReviewRequired => {
            "all_terminal_or_review_required"
        }
        pioneer_protocol::TaskWaitMode::AnyTerminalOrReviewRequired => {
            "any_terminal_or_review_required"
        }
    }
}

fn review_required_task_observation(
    item: &pioneer_protocol::TaskWaitReviewItem,
) -> ReviewRequiredTaskObservation {
    let run = item.item.run.as_ref();
    let candidate = &item.candidate;
    let summary = candidate.summary.as_deref().or_else(|| {
        candidate
            .result
            .as_ref()
            .and_then(|result| result.summary.as_deref())
    });
    ReviewRequiredTaskObservation {
        task_id: item.item.task.id.clone(),
        run_id: run
            .map(|run| run.id.clone())
            .unwrap_or_else(|| candidate.run_id.clone()),
        candidate_id: candidate.id.clone(),
        title: bounded_preview(item.item.task.title.as_str(), 160),
        status: wait_item_status(&item.item.task, run),
        candidate_status: candidate_status_label(candidate.status),
        round: candidate.round,
        summary: summary.map(|summary| bounded_preview(summary, 240)),
        result_preview: result_preview(candidate.result.as_ref()),
        extraction_error_preview: error_preview(candidate.extraction_error.as_ref()),
        diagnostics: bounded_diagnostics(candidate.diagnostics.as_slice()),
        child_thread_id: item.item.child_thread_id.clone(),
        child_turn_id: item.item.child_turn_id.clone(),
        max_revision_rounds: (!item.unlimited_revision_rounds).then_some(item.max_revision_rounds),
        remaining_revision_rounds: (!item.unlimited_revision_rounds)
            .then_some(item.remaining_revision_rounds),
        allowed_actions: item
            .allowed_actions
            .iter()
            .copied()
            .map(wait_review_action_label)
            .map(str::to_owned)
            .collect(),
        revision_blocked_reason: item
            .revision_blocked_reason
            .map(wait_revision_blocked_reason_label)
            .map(str::to_owned),
    }
}

fn wait_item_status(task: &Task, run: Option<&TaskRun>) -> String {
    if let Some(run) = run {
        return run_status_label(run.status);
    }
    task_status_label(task.status)
}

fn candidate_status_label(status: TaskResultCandidateStatus) -> String {
    serde_json::to_value(status)
        .ok()
        .and_then(|value| value.as_str().map(str::to_owned))
        .unwrap_or_else(|| format!("{status:?}").to_ascii_lowercase())
}

fn reviewer_kind_label(kind: TaskResultReviewerKind) -> String {
    serde_json::to_value(kind)
        .ok()
        .and_then(|value| value.as_str().map(str::to_owned))
        .unwrap_or_else(|| format!("{kind:?}").to_ascii_lowercase())
}

fn wait_review_action_label(action: pioneer_protocol::TaskWaitReviewAction) -> &'static str {
    match action {
        pioneer_protocol::TaskWaitReviewAction::TaskAccept => "task_accept",
        pioneer_protocol::TaskWaitReviewAction::TaskRevise => "task_revise",
        pioneer_protocol::TaskWaitReviewAction::TaskCancel => "task_cancel",
    }
}

fn wait_revision_blocked_reason_label(
    reason: pioneer_protocol::TaskWaitRevisionBlockedReason,
) -> &'static str {
    match reason {
        pioneer_protocol::TaskWaitRevisionBlockedReason::MaxRevisionRoundsReached => {
            "max_revision_rounds_reached"
        }
        pioneer_protocol::TaskWaitRevisionBlockedReason::ReviewNotAllowed => "review_not_allowed",
        pioneer_protocol::TaskWaitRevisionBlockedReason::CandidateNotRevisable => {
            "candidate_not_revisable"
        }
    }
}

fn task_summary(task: &Task) -> JsonValue {
    serde_json::to_value(crate::task_projection::project_task(task))
        .unwrap_or_else(|_| json!({ "taskId": task.id }))
}

fn task_list_summaries(
    tasks: &[Task],
    current_execution_task_id: Option<&str>,
    requested_limit: usize,
) -> Vec<JsonValue> {
    tasks
        .iter()
        .filter(|task| current_execution_task_id != Some(task.id.as_str()))
        .take(requested_limit)
        .map(task_summary)
        .collect()
}

pub(crate) async fn task_turn_item_from_response(
    processor: &MessageProcessor,
    response: &TaskGetResponse,
) -> anyhow::Result<TaskTurnItem> {
    task_turn_item_from_response_with_progress(processor, response, None).await
}

pub(crate) async fn task_turn_item_from_response_with_progress(
    processor: &MessageProcessor,
    response: &TaskGetResponse,
    progress_preview: Option<String>,
) -> anyhow::Result<TaskTurnItem> {
    let run = select_task_anchor_run(response);
    task_turn_item_from_context(
        processor.crud_store.as_ref(),
        &response.task,
        run,
        anchor_trigger(response, run),
        select_anchor_agent_spec(response, run)
            .map(|a| pioneer_crud::TaskAnchorAgent {
                agent_role: a.agent_role.clone(),
                depth: a.depth,
                max_depth: a.max_depth,
            })
            .as_ref(),
        task_anchor_id(response.task.id.as_str()),
        progress_preview,
    )
    .await
}

pub(crate) async fn task_turn_item_from_response_for_run(
    processor: &MessageProcessor,
    response: &TaskGetResponse,
    run_id: &str,
    item_id: String,
) -> anyhow::Result<TaskTurnItem> {
    task_turn_item_from_response_for_run_with_progress(processor, response, run_id, item_id, None)
        .await
}

pub(crate) async fn task_turn_item_from_response_for_run_with_progress(
    processor: &MessageProcessor,
    response: &TaskGetResponse,
    run_id: &str,
    item_id: String,
    progress_preview: Option<String>,
) -> anyhow::Result<TaskTurnItem> {
    let run = response.runs.iter().find(|run| run.id == run_id);
    task_turn_item_from_context(
        processor.crud_store.as_ref(),
        &response.task,
        run,
        anchor_trigger(response, run),
        select_anchor_agent_spec(response, run)
            .map(|a| pioneer_crud::TaskAnchorAgent {
                agent_role: a.agent_role.clone(),
                depth: a.depth,
                max_depth: a.max_depth,
            })
            .as_ref(),
        item_id,
        progress_preview,
    )
    .await
}

fn anchor_trigger<'a>(
    response: &'a TaskGetResponse,
    run: Option<&TaskRun>,
) -> Option<&'a TaskTrigger> {
    run.and_then(|run| run.trigger_id.as_ref())
        .and_then(|id| response.triggers.iter().find(|t| t.id == *id))
        .or_else(|| response.triggers.last())
}

pub(crate) fn task_anchor_id(task_id: &str) -> String {
    format!("task_{task_id}")
}

pub(crate) fn task_run_anchor_id(run_id: &str) -> String {
    format!("task_run_{run_id}")
}

pub(crate) async fn task_turn_item_from_context(
    crud_store: &CrudStore,
    task: &Task,
    run: Option<&TaskRun>,
    trigger: Option<&TaskTrigger>,
    agent_spec: Option<&pioneer_crud::TaskAnchorAgent>,
    item_id: String,
    progress_preview: Option<String>,
) -> anyhow::Result<TaskTurnItem> {
    let child_anchor = match run {
        Some(run) => {
            crud_store
                .get_task_run_child_anchor(run.id.as_str())
                .await?
        }
        None => Default::default(),
    };
    let status = task_anchor_status(task, run);
    let error = run
        .and_then(|run| run.error.as_ref())
        .or(task.error.as_ref());
    let (progress_preview, error_preview) = if status == TaskStatus::Waiting
        && error.is_some_and(TaskError::is_revision_retry_pending)
    {
        (
            error.and_then(crate::task_projection::task_failure_detail),
            None,
        )
    } else {
        (progress_preview, error_preview(error))
    };
    Ok(TaskTurnItem {
        execution_author: None,
        linked: None,
        id: item_id,
        task_id: task.id.clone(),
        created_by_turn_id: task.created_by_turn_id.clone(),
        run_id: run.map(|run| run.id.clone()),
        parent_task_id: task.parent_task_id.clone(),
        root_task_id: task.root_task_id.clone(),
        title: task.title.clone(),
        status,
        attachment: task
            .lifecycle_policy
            .as_ref()
            .map(|policy| policy.attachment)
            .unwrap_or(TaskAttachmentMode::Detached),
        trigger_kind: trigger
            .map(TaskTrigger::kind)
            .unwrap_or(TaskTriggerKind::Manual),
        executor_kind: task.executor_kind,
        child_thread_id: child_anchor.child_thread_id,
        child_turn_id: child_anchor.child_turn_id,
        agent_role: agent_spec.and_then(|spec| spec.agent_role.clone()),
        depth: agent_spec.map(|spec| spec.depth).unwrap_or(0),
        max_depth: agent_spec
            .map(|spec| spec.max_depth)
            .unwrap_or(DEFAULT_ROOT_MAX_DEPTH),
        next_fire_at: if run.is_some() {
            None
        } else {
            trigger.and_then(|trigger| trigger.next_fire_at)
        },
        progress_preview,
        result_preview: result_preview(
            run.and_then(|run| run.result.as_ref())
                .or(task.result.as_ref()),
        ),
        error_preview,
        started_at: run.and_then(|run| run.started_at),
        created_at: task.created_at,
        updated_at: task_anchor_updated_at(task, run),
    })
}

fn task_anchor_status(task: &Task, run: Option<&TaskRun>) -> TaskStatus {
    run.map(|run| task_run_anchor_status(run.effective_status(task)))
        .unwrap_or_else(|| task.effective_status())
}

// A claim advances the Run to Starting before RunStarted advances the Task.
// Use the same display status as a local card, retaining Task status for waits.
pub(crate) fn linked_anchor_status(status: TaskStatus, run: Option<TaskRunStatus>) -> TaskStatus {
    if status.is_terminal() {
        return status;
    }
    run.map(task_run_anchor_status).unwrap_or(status)
}

fn task_run_anchor_status(status: TaskRunStatus) -> TaskStatus {
    match status {
        TaskRunStatus::Queued => TaskStatus::Queued,
        TaskRunStatus::Starting | TaskRunStatus::Running => TaskStatus::Running,
        TaskRunStatus::Waiting => TaskStatus::Waiting,
        TaskRunStatus::WaitingReview => TaskStatus::WaitingReview,
        TaskRunStatus::Succeeded => TaskStatus::Completed,
        TaskRunStatus::Failed | TaskRunStatus::TimedOut => TaskStatus::Failed,
        TaskRunStatus::Blocked => TaskStatus::Blocked,
        TaskRunStatus::Cancelled => TaskStatus::Cancelled,
    }
}

fn task_anchor_updated_at(task: &Task, run: Option<&TaskRun>) -> i64 {
    run.map(|run| {
        run.completed_at
            .filter(|_| run.effective_status(task) == run.status)
            .unwrap_or(run.updated_at)
    })
    .unwrap_or(task.updated_at)
}

fn select_task_anchor_run(response: &TaskGetResponse) -> Option<&TaskRun> {
    let run = response.runs.last()?;
    task_run_uses_task_anchor(response, run).then_some(run)
}

fn task_run_uses_task_anchor(response: &TaskGetResponse, run: &TaskRun) -> bool {
    let attached = response
        .task
        .lifecycle_policy
        .as_ref()
        .map(|policy| policy.attachment == TaskAttachmentMode::Attached)
        .unwrap_or(false);
    if !attached {
        return false;
    }

    run.trigger_id
        .as_ref()
        .and_then(|trigger_id| {
            response
                .triggers
                .iter()
                .find(|trigger| trigger.id == *trigger_id)
        })
        .map(|trigger| trigger.kind() == TaskTriggerKind::Immediate)
        .unwrap_or(false)
}

fn select_anchor_agent_spec<'a>(
    response: &'a TaskGetResponse,
    run: Option<&TaskRun>,
) -> Option<&'a TaskAgentSpec> {
    run.and_then(|run| {
        response
            .agent_specs
            .iter()
            .rev()
            .find(|spec| spec.run_id.as_deref() == Some(run.id.as_str()))
    })
    .or_else(|| response.agent_specs.iter().rev().next())
}

fn result_preview(result: Option<&TaskResult>) -> Option<String> {
    result
        .and_then(|result| result.summary.clone())
        .map(|summary| bounded_preview(summary.as_str(), 240))
}

fn error_preview(error: Option<&TaskError>) -> Option<String> {
    error.map(|error| {
        if let Some(message) = crate::task_projection::task_failure_detail(error) {
            return message;
        }
        match error.class {
            pioneer_protocol::TaskErrorClass::Cancelled => "Task was cancelled.",
            pioneer_protocol::TaskErrorClass::Timeout => "Task execution timed out.",
            pioneer_protocol::TaskErrorClass::Validation => "Task input is invalid.",
            pioneer_protocol::TaskErrorClass::Dependency => "A task dependency is unavailable.",
            pioneer_protocol::TaskErrorClass::Policy => "Task execution is not permitted.",
            pioneer_protocol::TaskErrorClass::Provider
            | pioneer_protocol::TaskErrorClass::Tool
            | pioneer_protocol::TaskErrorClass::Internal
            | pioneer_protocol::TaskErrorClass::Unknown => "Task execution failed.",
        }
        .to_owned()
    })
}

pub(crate) fn task_progress_preview(message: &str) -> Option<String> {
    let trimmed = message.trim();
    if trimmed.is_empty() {
        return None;
    }

    Some("Task progress updated.".to_owned())
}

fn bounded_preview(value: &str, max_chars: usize) -> String {
    let mut chars = value.chars();
    let preview = chars.by_ref().take(max_chars).collect::<String>();
    if chars.next().is_some() {
        format!("{preview}...")
    } else {
        preview
    }
}

fn bounded_diagnostics(values: &[String]) -> Vec<String> {
    values
        .iter()
        .take(5)
        .map(|value| bounded_preview(value, 240))
        .collect()
}

fn task_status_label(status: TaskStatus) -> String {
    serde_json::to_value(status)
        .ok()
        .and_then(|value| value.as_str().map(str::to_owned))
        .unwrap_or_else(|| format!("{status:?}").to_ascii_lowercase())
}

fn run_status_label(status: TaskRunStatus) -> String {
    serde_json::to_value(status)
        .ok()
        .and_then(|value| value.as_str().map(str::to_owned))
        .unwrap_or_else(|| format!("{status:?}").to_ascii_lowercase())
}

fn trigger_kind_label(kind: TaskTriggerKind) -> String {
    serde_json::to_value(kind)
        .ok()
        .and_then(|value| value.as_str().map(str::to_owned))
        .unwrap_or_else(|| format!("{kind:?}").to_ascii_lowercase())
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm::ConnectionTrait;
    use std::path::PathBuf;

    #[test]
    fn task_create_transfers_the_frozen_hold_with_the_snapshot() {
        let readers = Default::default();
        let hold = pioneer_crud::FrozenReadHold::register(&readers, "manifest");
        let snapshot = pioneer_tasks::TaskRunConversationSnapshotSeed {
            conversation_thread_id: "parent".into(),
            source_turn_id: None,
            history_json: "{}".into(),
        };
        let prepared = pioneer_tasks::TaskCreateContext {
            conversation_snapshot: Some(snapshot.clone()),
            conversation_frozen_hold: Some(Arc::new(hold)),
            ..Default::default()
        };
        let mut context = pioneer_tasks::TaskCreateContext {
            actor_id: Some("creator".into()),
            ..Default::default()
        };

        attach_task_conversation(&mut context, prepared);

        assert_eq!(context.actor_id.as_deref(), Some("creator"));
        assert_eq!(context.conversation_snapshot, Some(snapshot));
        assert!(readers.lock().unwrap().contains_key("manifest"));
        drop(context);
        assert!(readers.lock().unwrap().is_empty());
    }

    #[test]
    fn attached_task_launch_keeps_exact_inherited_capabilities_across_nested_launches() {
        use pioneer_protocol::{McpScopeKind, TurnCapability, TurnCapabilityKind};

        let skill = |letter: &str| {
            let skill_id = pioneer_protocol::SkillId::new(letter.repeat(21)).unwrap();
            TurnCapability {
                id: pioneer_protocol::skill_capability_key(&skill_id),
                kind: TurnCapabilityKind::Skill {
                    skill_id,
                    pack_id: None,
                },
                label: None,
            }
        };
        let tool = TurnCapability {
            id: pioneer_protocol::mcp_tool_capability_key(
                McpScopeKind::Workspace,
                "resend",
                "send",
            ),
            kind: TurnCapabilityKind::McpTool {
                server_name: "resend".to_owned(),
                raw_tool_name: "send".to_owned(),
                scope_kind: McpScopeKind::Workspace,
            },
            label: None,
        };
        let server = TurnCapability {
            id: pioneer_protocol::mcp_server_capability_key(McpScopeKind::Workspace, "resend"),
            kind: TurnCapabilityKind::McpServer {
                name: "resend".to_owned(),
                scope_kind: McpScopeKind::Workspace,
            },
            label: None,
        };
        // The parent snapshot has already expanded a package to individual
        // Skills. A repeated child selection must not expand it again.
        let inherited = vec![skill("A"), skill("B"), tool.clone()];
        assert_eq!(
            merge_task_capabilities(inherited.clone(), Vec::new()),
            merge_task_capabilities(Vec::new(), inherited.clone())
        );
        let merged =
            merge_task_capabilities(inherited, vec![skill("B"), skill("C"), server.clone()]);
        assert_eq!(merged.len(), 5);
        let mut launch = AgentToolLaunchSelection {
            identity: pioneer_protocol::AgentToolIdentityChoice::InheritParent,
            profile: AgentToolProfileChoice::InheritParent,
            reasoning: None,
            use_default_reasoning: false,
            permission_profile: None,
            skill_ids: Vec::new(),
            mcp_server_ids: Vec::new(),
        }
        .into_server_selection();
        crate::message::agent_action_tools::pin_immediate_task_capabilities(&mut launch, &merged)
            .unwrap();
        let persisted: pioneer_protocol::AgentLaunchSelection =
            serde_json::from_str(&serde_json::to_string(&launch).unwrap()).unwrap();
        let child = crate::message::agent_action_tools::task_launch_selection_capabilities(
            &persisted.execution,
        )
        .unwrap();
        assert_eq!(child, merged);
        assert!(child.contains(&tool));
        assert!(child.contains(&server));
        assert_eq!(persisted.execution.mcp_server_ids, vec![server.id]);
        assert_eq!(merge_task_capabilities(child.clone(), child), merged);
        let mut invalid = persisted.execution;
        invalid.mcp_server_ids.clear();
        assert!(
            crate::message::agent_action_tools::task_launch_selection_capabilities(&invalid)
                .is_err(),
            "a persisted exact tool must remain inside its authorized server grant"
        );

        let mut tool_only_launch = AgentToolLaunchSelection {
            identity: pioneer_protocol::AgentToolIdentityChoice::InheritParent,
            profile: AgentToolProfileChoice::InheritParent,
            reasoning: None,
            use_default_reasoning: false,
            permission_profile: None,
            skill_ids: Vec::new(),
            mcp_server_ids: Vec::new(),
        }
        .into_server_selection();
        crate::message::agent_action_tools::pin_immediate_task_capabilities(
            &mut tool_only_launch,
            &[tool.clone()],
        )
        .unwrap();
        assert_eq!(
            crate::message::agent_action_tools::task_launch_selection_capabilities(
                &tool_only_launch.execution
            )
            .unwrap(),
            vec![tool]
        );
    }

    #[test]
    fn task_capability_inheritance_stays_with_immediate_same_capsule_work() {
        assert!(inherits_task_capabilities(TaskTriggerKind::Immediate, None));
        assert!(inherits_task_capabilities(
            TaskTriggerKind::Immediate,
            Some(&pioneer_protocol::AgentStartTarget::SameCapsuleThread {
                thread_id: "sibling".to_owned(),
            })
        ));
        assert!(!inherits_task_capabilities(TaskTriggerKind::Cron, None));
        assert!(!inherits_task_capabilities(
            TaskTriggerKind::Immediate,
            Some(&pioneer_protocol::AgentStartTarget::RoutedThread {
                route_id: pioneer_protocol::AgentDelegationRouteId::new("R12345678901234567890")
                    .unwrap(),
                thread_id: "other-capsule".to_owned(),
            })
        ));
    }

    #[test]
    fn task_run_anchor_status_is_independent_of_recurring_task_status() {
        let mut task = sample_task(TaskStatus::Scheduled);
        task.updated_at = 110;
        let mut succeeded_run = sample_run(TaskRunStatus::Succeeded);
        succeeded_run.completed_at = Some(90);
        succeeded_run.updated_at = 100;
        assert_eq!(
            task_anchor_status(&task, Some(&succeeded_run)),
            TaskStatus::Completed
        );
        assert_eq!(
            task_anchor_updated_at(&task, Some(&succeeded_run)),
            90,
            "a terminal occurrence must retain its actual completion timestamp"
        );
        assert_eq!(task_anchor_updated_at(&task, None), 110);
        assert_eq!(
            task_run_anchor_status(TaskRunStatus::TimedOut),
            TaskStatus::Failed
        );
        assert_eq!(
            task_run_anchor_status(TaskRunStatus::WaitingReview),
            TaskStatus::WaitingReview
        );
        assert_eq!(task_anchor_status(&task, None), TaskStatus::Scheduled);
    }

    #[test]
    fn domain_map_matches_task_tool_specs() {
        let specs = task_tool_specs();
        let actual = specs
            .iter()
            .map(|configured| configured.spec.name.as_str())
            .collect::<Vec<_>>();

        assert_eq!(
            actual.as_slice(),
            pioneer_tools::BuiltinToolDomain::Task
                .tool_names()
                .iter()
                .copied()
                .filter(
                    |name| !crate::turn_mcp::native_tools::NativeToolFamily::Tasks
                        .is_launch_catalog(name)
                )
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn task_catalog_and_dispatch_cover_each_operation_without_granting_control_to_observers() {
        let observer = BTreeSet::from([AgentToolCapability::TaskObserve]);
        let controller = BTreeSet::from([AgentToolCapability::TaskControl]);
        for spec in task_tool_specs() {
            let name = spec.spec.name.as_str();
            let action = task_tool_resource_action(name).expect("every tool has an exact action");
            if [TASK_LIST_TOOL, TASK_GET_TOOL, TASK_WAIT_TOOL].contains(&name) {
                assert!(agent_bound_task_tool_visible(name, &observer));
                assert_eq!(action, crate::authorization::ResourceAction::TaskRead);
            } else {
                assert!(!agent_bound_task_tool_visible(name, &observer));
            }
            if [
                TASK_FINISH_TOOL,
                TASK_UPDATE_TOOL,
                TASK_PAUSE_TOOL,
                TASK_RESCHEDULE_TOOL,
                TASK_RUN_NOW_TOOL,
                TASK_RESUME_TOOL,
            ]
            .contains(&name)
            {
                assert!(agent_bound_task_tool_visible(name, &controller));
                assert_eq!(
                    action,
                    crate::authorization::ResourceAction::TaskScheduleManage
                );
            }
        }
    }

    #[test]
    fn task_failures_distinguish_denial_conflict_and_internal_failure_without_private_details() {
        let denied = sanitize_task_tool_error(task_tool_authorization_error());
        assert!(matches!(denied, ToolError::Rejected(_)));
        assert!(denied.to_string().contains("task_access_denied"));
        for (kind, code) in [
            (
                pioneer_tasks::TaskOperationError::AccessDenied,
                "task_access_denied",
            ),
            (
                pioneer_tasks::TaskOperationError::StateConflict,
                "task_state_conflict",
            ),
        ] {
            let error = anyhow::Error::new(kind).context("private task id /host/path secret");
            let public = sanitize_task_tool_error(task_runtime_tool_error(error)).to_string();
            assert!(public.contains(code));
            assert!(!public.contains("private"));
            assert!(!public.contains("integrity"));
        }
        let selection = sanitize_task_tool_error(ToolError::invalid_arguments(
            "agent_execution_selection_not_allowed",
        ));
        assert!(selection.to_string().contains("launch.useDefaultReasoning"));
        assert_eq!(
            sanitize_task_tool_error(selection).to_string(),
            format!("invalid arguments: {TASK_LAUNCH_SELECTION_ERROR}"),
        );
        let raw = sanitize_task_tool_error(ToolError::invalid_arguments(
            "agent_execution_selection_not_allowed: /host/path secret",
        ));
        assert_eq!(raw.to_string(), "invalid arguments: task_invalid_arguments");
        for error in [
            ToolError::Rejected(TASK_DETACH_REVIEW_PENDING.to_owned()),
            ToolError::execution_failed(TASK_DETACH_UNCONFIRMED),
        ] {
            let expected = error.to_string();
            assert_eq!(
                sanitize_task_tool_error(sanitize_task_tool_error(error)).to_string(),
                expected
            );
        }
        for error in [
            ToolError::execution_failed(format!("{TASK_DETACH_UNCONFIRMED} private task id")),
            ToolError::execution_failed("private SQL /host/path secret"),
            ToolError::execution_failed("agent_private_secret"),
            ToolError::internal("private database error"),
        ] {
            let public = sanitize_task_tool_error(error).to_string();
            assert!(public.contains("task_operation_failed"));
            assert!(!public.contains("private"));
            assert!(!public.contains("integrity"));
        }
    }

    #[tokio::test]
    async fn member_task_tools_reject_foreign_private_task_ids() {
        pioneer_postgres_test::with_database(async |test_database| {
            async {
                use crate::tests::authorization::{
                    IsolatedEpic4Harness, MEMBER_A_ID, THREAD_RED_PRIVATE_A_ID, THREAD_RED_PRIVATE_B_ID,
                    WORKSPACE_RED_ID,
                };

                let harness = IsolatedEpic4Harness::new(test_database)
                    .await
                    .expect("create isolated Epic 4 task-tool fixture");
                harness
                    .database
                    .execute_unprepared(
                        "INSERT INTO task(\
                            id,workspace_id,owner_kind,owner_id,created_by_thread_id,\
                            root_task_id,parent_task_id,executor_kind,status,title,goal\
                         ) VALUES(\
                            'K0000000000000000000A','W00000000000000000001','user',\
                            'P0000000000000000000A','T00000000000000000001',NULL,NULL,\
                            'agent','waiting','Member A task','Member A task'),(\
                            'K0000000000000000000B','W00000000000000000001','user',\
                            'P0000000000000000000B','T00000000000000000002',NULL,NULL,\
                            'agent','waiting','Member B task','Member B task');",
                    )
                    .await
                    .expect("materialize two private task roots");
                let store = CrudStore::new(harness.database.clone());
                let scope = TaskToolAuthorizationScope {
                    granted_actions: task_tool_specs()
                        .iter()
                        .map(|spec| task_tool_resource_action(&spec.spec.name).unwrap())
                        .collect(),
                    principal: crate::auth::AuthenticatedSessionPrincipal {
                        gateway_id: pioneer_protocol::GatewayId::new("G00000000000000000001")
                            .expect("gateway id"),
                        principal_id: pioneer_protocol::PrincipalId::new(MEMBER_A_ID)
                            .expect("Member principal id"),
                        kind: PrincipalKind::User,
                        role_key: Some(pioneer_protocol::RoleKey::member()),
                        device_id: pioneer_protocol::DeviceId::new("D0000000000000000000A")
                            .expect("device id"),
                        session_id: pioneer_protocol::AuthSessionId::new("S0000000000000000000A")
                            .expect("session id"),
                        access_jti: "task-tool-test".to_owned(),
                        access_expires_at_unix: u64::MAX,
                    },
                    workspace_id: WORKSPACE_RED_ID.to_owned(),
                    root_thread_id: THREAD_RED_PRIVATE_A_ID.to_owned(),
                };

                scope
                    .authorize_task(
                        &store,
                        "K0000000000000000000A",
                        crate::authorization::ResourceAction::TaskRead,
                    )
                    .await
                    .expect("Member may read task rooted in its authorized private thread");
                scope
                    .authorize_task(
                        &store,
                        "K0000000000000000000A",
                        crate::authorization::ResourceAction::TaskReview,
                    )
                    .await
                    .expect("initiating Member may manage its task");
                assert!(
                    scope
                        .task_configuration_allowed(&store, "K0000000000000000000A")
                        .await,
                    "a principal that may manage the exact Task may inspect its safe configuration"
                );

                let mut read_only_scope = scope.clone();
                for action in [
                    crate::authorization::ResourceAction::TaskRead,
                    crate::authorization::ResourceAction::TaskCancel,
                    crate::authorization::ResourceAction::TaskScheduleManage,
                    crate::authorization::ResourceAction::TaskReview,
                ] {
                    let mut narrowed = scope.clone();
                    narrowed.granted_actions.remove(&action);
                    assert!(
                        narrowed
                            .authorize_task(&store, "K0000000000000000000A", action)
                            .await
                            .is_err(),
                        "current principal permissions cannot widen the immutable execution grant"
                    );
                    if action == crate::authorization::ResourceAction::TaskScheduleManage {
                        assert!(
                            !narrowed
                                .task_configuration_allowed(&store, "K0000000000000000000A")
                                .await
                        );
                    }
                }
                read_only_scope.principal.role_key = Some(
                    pioneer_protocol::RoleKey::new("synthetic_observer")
                        .expect("synthetic observer role key"),
                );
                read_only_scope
                    .authorize_task(
                        &store,
                        "K0000000000000000000A",
                        crate::authorization::ResourceAction::TaskRead,
                    )
                    .await
                    .expect("read-only observer may inspect Task status");
                assert!(
                    !read_only_scope
                        .task_configuration_allowed(&store, "K0000000000000000000A")
                        .await,
                    "read-only Task access must not disclose management configuration"
                );
                assert!(
                    scope
                        .authorize_task(
                            &store,
                            "K0000000000000000000B",
                            crate::authorization::ResourceAction::TaskRead,
                        )
                        .await
                        .is_err(),
                    "a guessed task id from another private thread must fail closed"
                );
                assert!(
                    !scope
                        .task_configuration_allowed(&store, "K0000000000000000000B")
                        .await,
                    "management authority over one root must not disclose another root's Task configuration"
                );
                assert_eq!(
                    scope
                        .task_root_access_filter()
                        .expect("Member list must be root-scoped"),
                    pioneer_crud::TaskRootAccessFilter::Collaboration { allowed_root_thread_ids: vec![THREAD_RED_PRIVATE_A_ID.to_owned()] }
                );
                assert_ne!(THREAD_RED_PRIVATE_A_ID, THREAD_RED_PRIVATE_B_ID);
                harness.database.execute_unprepared(
                    "DELETE FROM workspace_membership WHERE principal_id='P0000000000000000000A' AND workspace_id='W00000000000000000001'"
                ).await.expect("revoke fixture membership");
                for action in [
                    crate::authorization::ResourceAction::TaskRead,
                    crate::authorization::ResourceAction::TaskCancel,
                    crate::authorization::ResourceAction::TaskScheduleManage,
                    crate::authorization::ResourceAction::TaskReview,
                ] {
                    assert!(
                        scope
                            .authorize_task(&store, "K0000000000000000000A", action)
                            .await
                            .is_err(),
                        "an admitted scope must not retain access after membership revocation"
                    );
                }
                assert!(
                    !scope
                        .task_configuration_allowed(&store, "K0000000000000000000A")
                        .await
                );
            }.await;
            Ok(())
        }).await.unwrap();
    }

    #[tokio::test]
    async fn member_task_delivery_is_limited_to_authorized_threads_and_safe_modes() {
        pioneer_postgres_test::with_database(async |test_database| {
            async {
                use crate::tests::authorization::{
                    IsolatedEpic4Harness, MEMBER_A_ID, THREAD_RED_INTERNAL_ID,
                    THREAD_RED_PRIVATE_A_ID, THREAD_RED_PRIVATE_B_ID, WORKSPACE_RED_ID,
                };

                let harness = IsolatedEpic4Harness::new(test_database)
                    .await
                    .expect("create isolated Epic 4 delivery fixture");
                let store = CrudStore::new(harness.database.clone());
                let scope = TaskToolAuthorizationScope {
                    granted_actions: task_tool_specs()
                        .iter()
                        .map(|spec| task_tool_resource_action(&spec.spec.name).unwrap())
                        .collect(),
                    principal: crate::auth::AuthenticatedSessionPrincipal {
                        gateway_id: pioneer_protocol::GatewayId::new("G00000000000000000001")
                            .expect("gateway id"),
                        principal_id: pioneer_protocol::PrincipalId::new(MEMBER_A_ID)
                            .expect("Member principal id"),
                        kind: PrincipalKind::User,
                        role_key: Some(pioneer_protocol::RoleKey::member()),
                        device_id: pioneer_protocol::DeviceId::new("D0000000000000000000A")
                            .expect("device id"),
                        session_id: pioneer_protocol::AuthSessionId::new("S0000000000000000000A")
                            .expect("session id"),
                        access_jti: "task-delivery-test".to_owned(),
                        access_expires_at_unix: u64::MAX,
                    },
                    workspace_id: WORKSPACE_RED_ID.to_owned(),
                    root_thread_id: THREAD_RED_PRIVATE_A_ID.to_owned(),
                };
                let parent_turn_id = "U0000000000000000000A";
                let root_thread = store
                    .get_thread_model(THREAD_RED_PRIVATE_A_ID)
                    .await
                    .expect("delivery root lookup should succeed")
                    .expect("delivery root should exist");
                store
                    .materialize_turn_start(
                        &root_thread,
                        pioneer_protocol::SandboxMode::FullAccess,
                        &pioneer_protocol::Turn {
                            work_owner: Default::default(),
                            id: parent_turn_id.to_owned(),
                            status: pioneer_protocol::TurnStatus::InProgress,
                            turn_kind: pioneer_protocol::TurnKind::Conversation,
                            origin: pioneer_protocol::TurnOrigin::User,
                            mode: Default::default(),
                            author: None,
                            reply_to_turn_id: None,
                            mentions: Vec::new(),
                            message_revision: 0,
                            message_deleted: false,
                            error: None,
                            prompt_manifest: None,
                            permission_profile:
                                pioneer_protocol::default_turn_permission_profile_snapshot(),
                        },
                        &[],
                        pioneer_protocol::PersistedActorRef::Principal(
                            scope.principal.principal_id.clone(),
                        ),
                    )
                    .await
                    .expect("delivery parent turn should persist");
                let parent_authority =
                    crate::authorization::ExecutionAuthorizationContext::for_test(
                        &scope.principal,
                        WORKSPACE_RED_ID,
                        THREAD_RED_PRIVATE_A_ID,
                        &pioneer_protocol::default_turn_permission_profile_snapshot(),
                        None,
                    )
                    .to_persisted_json()
                    .expect("delivery parent authority should serialize");
                assert!(
                    store
                        .set_turn_execution_authorization_context(parent_turn_id, &parent_authority)
                        .await
                        .expect("delivery parent authority should persist")
                );
                harness
                    .database
                    .execute_unprepared(
                        format!(
                            "UPDATE thread_lineage SET created_by_turn_id='{parent_turn_id}' \
                             WHERE child_thread_id='{THREAD_RED_INTERNAL_ID}'"
                        )
                        .as_str(),
                    )
                    .await
                    .expect("delivery child lineage should reference its typed parent execution");
                let policy =
                    |mode, thread_id: Option<&str>, webhook_url: Option<&str>| TaskDeliveryPolicy {
                        mode,
                        thread_target: (mode == TaskDeliveryMode::Thread)
                            .then_some(pioneer_protocol::TaskDeliveryThreadTarget::ExactThread),
                        thread_id: thread_id.map(str::to_owned),
                        webhook_url: webhook_url.map(str::to_owned),
                        include_result: true,
                        format: pioneer_protocol::TaskDeliveryFormat::Summary,
                    };

                for mode in [TaskDeliveryMode::None, TaskDeliveryMode::UserNotification] {
                    scope
                        .authorize_delivery_policy(&store, Some(&policy(mode, None, None)))
                        .await
                        .expect("safe Member delivery mode");
                }
                scope
                    .authorize_delivery_policy(
                        &store,
                        Some(&policy(
                            TaskDeliveryMode::Thread,
                            Some(THREAD_RED_PRIVATE_A_ID),
                            None,
                        )),
                    )
                    .await
                    .expect("Member may deliver to its authorized root thread");
                scope
                    .authorize_delivery_policy(
                        &store,
                        Some(&policy(
                            TaskDeliveryMode::Thread,
                            Some(THREAD_RED_INTERNAL_ID),
                            None,
                        )),
                    )
                    .await
                    .expect("Member task result may return through persisted child-thread lineage");
                assert!(
                    scope
                        .authorize_delivery_policy(
                            &store,
                            Some(&policy(
                                TaskDeliveryMode::Thread,
                                Some(THREAD_RED_PRIVATE_B_ID),
                                None,
                            )),
                        )
                        .await
                        .is_err(),
                    "delivery to another Member's private thread must fail closed"
                );
                assert!(
                    scope
                        .authorize_delivery_policy(
                            &store,
                            Some(&policy(
                                TaskDeliveryMode::Webhook,
                                None,
                                Some("https://example.invalid/result"),
                            )),
                        )
                        .await
                        .is_err(),
                    "detached webhook egress requires a future explicit capability"
                );
            }
            .await;
            Ok(())
        })
        .await
        .unwrap();
    }

    #[test]
    fn member_task_tool_creation_is_owned_by_the_initiating_principal() {
        let principal_id =
            pioneer_protocol::PrincipalId::new("P0000000000000000000A").expect("principal id");
        let scope = TaskToolAuthorizationScope {
            granted_actions: task_tool_specs()
                .iter()
                .map(|spec| task_tool_resource_action(&spec.spec.name).unwrap())
                .collect(),
            principal: crate::auth::AuthenticatedSessionPrincipal {
                gateway_id: pioneer_protocol::GatewayId::new("G00000000000000000001")
                    .expect("gateway id"),
                principal_id: principal_id.clone(),
                kind: PrincipalKind::User,
                role_key: Some(pioneer_protocol::RoleKey::member()),
                device_id: pioneer_protocol::DeviceId::new("D0000000000000000000A")
                    .expect("device id"),
                session_id: pioneer_protocol::AuthSessionId::new("S0000000000000000000A")
                    .expect("session id"),
                access_jti: "task-tool-test".to_owned(),
                access_expires_at_unix: u64::MAX,
            },
            workspace_id: "W00000000000000000001".to_owned(),
            root_thread_id: "T00000000000000000001".to_owned(),
        };
        let mut params = TaskCreateParams {
            workspace_id: "W00000000000000000002".to_owned(),
            owner_kind: TaskOwnerKind::Thread,
            owner_id: Some("T00000000000000000002".to_owned()),
            created_by_thread_id: Some("T00000000000000000001".to_owned()),
            created_by_turn_id: Some("U00000000000000000001".to_owned()),
            parent_task_id: None,
            executor_kind: TaskExecutorKind::Agent,
            title: "Member task".to_owned(),
            goal: "Remain in the authorized root".to_owned(),
            priority: 0,
            trigger: TaskTriggerInput {
                spec: TaskTriggerSpec::Immediate,
            },
            launch: None,
            agent_spec: None,
            lifecycle_policy: None,
            delivery_policy: None,
            retry_policy: None,
            timeout_policy: None,
            concurrency_policy: None,
            metadata: None,
        };

        scope.constrain_create_params(&mut params);

        assert_eq!(params.workspace_id, "W00000000000000000001");
        assert_eq!(params.owner_kind, TaskOwnerKind::User);
        assert_eq!(params.owner_id.as_deref(), Some(principal_id.as_str()));
        assert_eq!(
            params.created_by_thread_id.as_deref(),
            Some("T00000000000000000001")
        );
    }

    #[test]
    fn task_wait_declares_resumable_durable_observation() {
        let specs = task_tool_specs();
        let task_wait = specs
            .iter()
            .find(|configured| configured.spec.name == TASK_WAIT_TOOL)
            .expect("task_wait spec should exist");

        assert_eq!(task_wait.spec.recovery.max_wall_clock_secs, None);
        assert_eq!(
            task_wait.spec.turn_item_execution_class,
            pioneer_protocol::TurnItemExecutionClass::DurableWait
        );
    }

    fn sample_task(status: TaskStatus) -> Task {
        Task {
            id: "task_1234567890123456".to_owned(),
            workspace_id: "workspace_12345678901".to_owned(),
            owner_kind: TaskOwnerKind::Workspace,
            owner_id: Some("workspace_12345678901".to_owned()),
            created_by_thread_id: Some("thread_12345678901234".to_owned()),
            created_by_turn_id: Some("turn_123456789012345".to_owned()),
            root_task_id: None,
            parent_task_id: None,
            executor_kind: TaskExecutorKind::Agent,
            status,
            title: "Daily Weather Forecast".to_owned(),
            goal: "Send weather".to_owned(),
            priority: 0,
            lifecycle_policy: None,
            delivery_policy: None,
            retry_policy: None,
            timeout_policy: None,
            concurrency_policy: None,
            metadata: None,
            result: None,
            error: None,
            revision: 1,
            created_at: 100,
            updated_at: 100,
            completed_at: None,
        }
    }

    fn sample_cron_trigger(next_fire_at: Option<i64>) -> TaskTrigger {
        TaskTrigger {
            webhook_secret_ref: None,
            id: "trigger_1234567890123".to_owned(),
            task_id: "task_1234567890123456".to_owned(),
            status: pioneer_protocol::TaskTriggerStatus::Active,
            spec: TaskTriggerSpec::Cron {
                cron_expr: "0 7 * * *".to_owned(),
                timezone: "Europe/Moscow".to_owned(),
                catch_up_policy: None,
            },
            next_fire_at,
            last_fire_at: None,
            created_at: 100,
            updated_at: 100,
        }
    }

    fn sample_run(status: TaskRunStatus) -> TaskRun {
        TaskRun {
            trigger_input: None,
            id: "run_12345678901234567".to_owned(),
            task_id: "task_1234567890123456".to_owned(),
            trigger_id: Some("trigger_1234567890123".to_owned()),
            parent_run_id: None,
            run_group_id: "group_123456789012345".to_owned(),
            attempt_number: 1,
            retry_of_run_id: None,
            ready_at: Some(100),
            run_number: 1,
            status,
            executor_kind: TaskExecutorKind::Agent,
            started_at: None,
            completed_at: None,
            heartbeat_at: None,
            locked_by: None,
            lock_expires_at: None,
            result: None,
            error: None,
            created_at: 100,
            updated_at: 100,
        }
    }

    fn sample_review_candidate(
        status: TaskResultCandidateStatus,
        round: u32,
    ) -> pioneer_protocol::TaskResultCandidate {
        pioneer_protocol::TaskResultCandidate {
            id: "candidate_123456789012".to_owned(),
            task_id: "task_1234567890123456".to_owned(),
            run_id: "run_12345678901234567".to_owned(),
            task_run_turn_id: "task_run_turn_123456".to_owned(),
            thread_id: "thread_child12345678".to_owned(),
            turn_id: "turn_child123456789".to_owned(),
            round,
            status,
            result: (status == TaskResultCandidateStatus::PendingReview).then(|| TaskResult {
                summary: Some("candidate summary".to_owned()),
                data: Some(pioneer_protocol::TaskValue::String(
                    "candidate data".to_owned(),
                )),
                artifacts: Vec::new(),
                completed_by_run_id: Some("run_12345678901234567".to_owned()),
            }),
            extraction_error: (status == TaskResultCandidateStatus::ExtractionFailed).then(|| {
                TaskError {
                    recovery_diagnostic: None,
                    code: "extraction_failed".to_owned(),
                    message: "could not extract task result".to_owned(),
                    class: pioneer_protocol::TaskErrorClass::Validation,
                    details: None,
                    failed_run_id: Some("run_12345678901234567".to_owned()),
                }
            }),
            summary: Some("candidate summary".to_owned()),
            diagnostics: vec!["used fallback text result".to_owned()],
            final_review_event_id: None,
            created_at: 120,
            updated_at: 120,
            resolved_at: None,
        }
    }

    fn sample_review_wait_response(
        allowed_actions: Vec<pioneer_protocol::TaskWaitReviewAction>,
        remaining_revision_rounds: u32,
        revision_blocked_reason: Option<pioneer_protocol::TaskWaitRevisionBlockedReason>,
        candidate_status: TaskResultCandidateStatus,
    ) -> pioneer_protocol::TaskWaitResponse {
        pioneer_protocol::TaskWaitResponse {
            completed: Vec::new(),
            failed: Vec::new(),
            blocked: Vec::new(),
            cancelled: Vec::new(),
            review_required: vec![pioneer_protocol::TaskWaitReviewItem {
                item: pioneer_protocol::TaskWaitItem {
                    auto_accepted_candidate_id: None,
                    task: sample_task(TaskStatus::WaitingReview),
                    run: Some(sample_run(TaskRunStatus::WaitingReview)),
                    child_thread_id: Some("thread_child12345678".to_owned()),
                    child_turn_id: Some("turn_child123456789".to_owned()),
                    permission_profile: None,
                },
                candidate: sample_review_candidate(candidate_status, 2),
                review_policy: Some(
                    pioneer_protocol::TaskAgentReviewPolicy::parent_agent_default(2),
                ),
                max_revision_rounds: 2,
                remaining_revision_rounds,
                unlimited_revision_rounds: false,
                allowed_actions,
                revision_blocked_reason,
            }],
            pending: Vec::new(),
            non_waitable: Vec::new(),
            timed_out: false,
            total_count: 1,
            terminal_count: 0,
            pending_count: 0,
            review_required_count: 1,
            blocked_count: 0,
            non_waitable_count: 0,
            mode: TaskWaitMode::AllTerminalOrReviewRequired,
        }
    }

    fn sample_task_response(
        task_status: TaskStatus,
        runs: Vec<TaskRun>,
        next_fire_at: Option<i64>,
    ) -> TaskGetResponse {
        TaskGetResponse {
            task: sample_task(task_status),
            triggers: vec![sample_cron_trigger(next_fire_at)],
            runs,
            agent_specs: Vec::new(),
            dependencies: Vec::new(),
            write_locks: Vec::new(),
            thread_lineage: Vec::new(),
            task_run_thread_bindings: Vec::new(),
            task_run_turns: Vec::new(),
            result_candidates: Vec::new(),
            result_review_events: Vec::new(),
        }
    }

    #[test]
    fn task_get_model_output_keeps_execution_evidence_separate_from_run_timestamps() {
        let mut running = sample_run(TaskRunStatus::Running);
        running.updated_at = 900;
        let mut waiting_review = sample_run(TaskRunStatus::WaitingReview);
        waiting_review.id = "run_review_1234567890".to_owned();
        let mut queued = sample_run(TaskRunStatus::Queued);
        queued.id = "run_queued_1234567890".to_owned();
        let response = sample_task_response(
            TaskStatus::Running,
            vec![running.clone(), waiting_review.clone(), queued.clone()],
            None,
        );
        let observations = vec![
            pioneer_crud::TaskRunExecutionObservationRecord {
                run_id: running.id.clone(),
                status: pioneer_protocol::TaskRunExecutionStatus::Running,
                heartbeat_at: Some(120),
                last_activity_at: None,
            },
            pioneer_crud::TaskRunExecutionObservationRecord {
                run_id: waiting_review.id.clone(),
                status: pioneer_protocol::TaskRunExecutionStatus::WaitingReview,
                heartbeat_at: Some(130),
                last_activity_at: Some(125),
            },
        ];

        let output = task_get_tool_output(&response, false, &observations, 200)
            .expect("task_get output should project");

        assert_eq!(output["runs"][0]["execution"]["status"], "running");
        assert_eq!(output["runs"][0]["execution"]["heartbeatAt"], 120);
        assert_eq!(
            output["runs"][0]["execution"]["lastActivityAt"],
            JsonValue::Null
        );
        assert_eq!(output["runs"][0]["updatedAt"], 900);
        assert_eq!(output["runs"][1]["execution"]["status"], "waiting_review");
        assert_eq!(output["runs"][1]["execution"]["lastActivityAt"], 125);
        assert_eq!(output["runs"][2]["execution"]["status"], JsonValue::Null);
        assert_eq!(
            output["runs"][2]["execution"]["heartbeatAt"],
            JsonValue::Null
        );
        assert_eq!(
            output["runs"][2]["execution"]["lastActivityAt"],
            JsonValue::Null
        );
        assert_eq!(output["runs"][2]["execution"]["observedAt"], 200);
        assert_eq!(output["operator"], JsonValue::Null);
        assert_eq!(output["configuration"], JsonValue::Null);
        assert!(output["runs"][0]["execution"].get("workerId").is_none());

        let raw = output.to_string();
        let arguments = json!({"taskId": response.task.id});
        let outcome = pioneer_tools::ToolOutcome::ok();
        let policy = pioneer_tools::ToolOutputPolicySnapshot::for_tool_name(TASK_GET_TOOL);
        let projected = pioneer_tools::project_tool_result(pioneer_tools::ToolProjectionInput {
            call_id: "call_task_get",
            tool_name: TASK_GET_TOOL,
            arguments: &arguments,
            raw_output_text: &raw,
            raw_output_json: &output,
            success: true,
            outcome: &outcome,
            output_policy: &policy,
            output_projection: &pioneer_tools::ToolOutputProjectionKind::DynamicGeneric,
        });
        let pioneer_tools::ToolResultView::Json { value, truncated } = projected.llm_view else {
            panic!("task_get should reach the model as structured JSON");
        };
        assert!(!truncated);
        assert_eq!(value["runs"][0]["execution"]["heartbeatAt"], 120);
        assert_eq!(value["runs"][1]["execution"]["lastActivityAt"], 125);
        assert_eq!(value["runs"][2]["execution"]["status"], JsonValue::Null);
    }

    #[test]
    fn terminal_observation_uses_current_public_task_projections() {
        fn observed(tool: &str, value: &JsonValue) -> BTreeSet<String> {
            pioneer_agent::observed_terminal_task_outcomes_from_payload(tool, value)
                .into_iter()
                .map(|outcome| match outcome {
                    pioneer_agent::ObservedTaskOutcome::TaskRevision { task_id, .. }
                    | pioneer_agent::ObservedTaskOutcome::AcceptedCandidate { task_id, .. } => {
                        task_id
                    }
                })
                .collect()
        }
        let mut response = sample_review_wait_response(
            vec![pioneer_protocol::TaskWaitReviewAction::TaskAccept],
            1,
            None,
            TaskResultCandidateStatus::PendingReview,
        );
        let mut item = response.review_required[0].item.clone();
        let mut terminal_ids = BTreeSet::new();
        for (bucket, status) in [
            (&mut response.completed, TaskStatus::Completed),
            (&mut response.failed, TaskStatus::Failed),
            (&mut response.blocked, TaskStatus::Blocked),
            (&mut response.cancelled, TaskStatus::Cancelled),
        ] {
            item.task.status = status;
            item.task.id = format!("terminal_{status:?}");
            item.task.completed_at = Some(200);
            if let Some(run) = &mut item.run {
                run.id = format!("terminal_run_{status:?}");
                run.task_id = item.task.id.clone();
                run.status = match status {
                    TaskStatus::Completed => TaskRunStatus::Succeeded,
                    TaskStatus::Failed => TaskRunStatus::Failed,
                    TaskStatus::Blocked => TaskRunStatus::Blocked,
                    TaskStatus::Cancelled => TaskRunStatus::Cancelled,
                    _ => unreachable!(),
                };
                run.completed_at = Some(200);
            }
            terminal_ids.insert(item.task.id.clone());
            bucket.push(item.clone());
        }
        item.task.id = "still_running".into();
        item.task.status = TaskStatus::Running;
        item.task.completed_at = None;
        if let Some(run) = &mut item.run {
            run.id = "still_running_run".into();
            run.task_id = item.task.id.clone();
            run.status = TaskRunStatus::Running;
            run.completed_at = None;
        }
        response.pending.push(item.clone());
        item.task.id = "future_scheduled".into();
        item.task.status = TaskStatus::Scheduled;
        item.run = None;
        response
            .non_waitable
            .push(pioneer_protocol::TaskWaitNonWaitableItem {
                item,
                reason: pioneer_protocol::TaskWaitNonWaitableReason::FutureScheduledTaskWithoutActiveRun,
                next_fire_at: Some(9999),
            });
        response.mode = TaskWaitMode::AllTerminal;
        response.timed_out = true;
        response.terminal_count = 4;
        response.pending_count = 1;
        response.non_waitable_count = 1;
        response.blocked_count = 1;
        response.total_count = 7;
        let signature = TaskWaitSignature {
            task_ids: terminal_ids
                .iter()
                .cloned()
                .chain(response.pending.iter().map(|item| item.task.id.clone()))
                .chain(
                    response
                        .review_required
                        .iter()
                        .map(|review| review.item.task.id.clone()),
                )
                .chain(
                    response
                        .non_waitable
                        .iter()
                        .map(|future| future.item.task.id.clone()),
                )
                .chain(["unreturned_target".into()])
                .collect(),
            run_ids: vec![],
            mode: response.mode,
        };
        let payload = task_wait_tool_output(&response, &signature, &BTreeMap::new());
        let _: pioneer_protocol::PublicTaskWaitResponse =
            serde_json::from_value(payload.clone()).unwrap();
        assert_eq!(observed("task_wait", &payload), terminal_ids);
        let durable =
            pioneer_protocol::ToolMetadata::from_json(json!({"taskResult":payload})).to_json();
        assert_eq!(
            observed("task_wait", &durable["taskResult"]),
            terminal_ids,
            "raw result body redaction must preserve terminal public task identities"
        );
        for item in response
            .completed
            .iter()
            .chain(&response.failed)
            .chain(&response.blocked)
            .chain(&response.cancelled)
        {
            assert!(
                pioneer_agent::observed_terminal_task_outcomes_from_payload(
                    "task_wait",
                    &durable["taskResult"]
                )
                .contains(&pioneer_agent::ObservedTaskOutcome::TaskRevision {
                    task_id: item.task.id.clone(),
                    revision: item.task.revision
                })
            );
        }
        assert!(observed("foreign_task_wait", &payload).is_empty());
        for status in [
            TaskStatus::Completed,
            TaskStatus::Failed,
            TaskStatus::Blocked,
            TaskStatus::Cancelled,
            TaskStatus::Running,
            TaskStatus::Queued,
            TaskStatus::WaitingReview,
            TaskStatus::Scheduled,
        ] {
            let response = sample_task_response(status, vec![], None);
            let get = task_get_tool_output(&response, false, &[], 200).unwrap();
            let cancel = json!({"task": task_summary(&response.task)});
            for (tool, payload) in [("task_get", get), ("task_cancel", cancel)] {
                assert_eq!(
                    observed(tool, &payload).contains(&response.task.id),
                    status.is_terminal()
                );
            }
        }
        response.completed.clear();
        response.failed.clear();
        response.blocked.clear();
        response.cancelled.clear();
        response.review_required.clear();
        response.non_waitable.clear();
        response.terminal_count = 0;
        response.blocked_count = 0;
        response.review_required_count = 0;
        response.non_waitable_count = 0;
        response.total_count = 1;
        assert!(
            observed(
                "task_wait",
                &task_wait_tool_output(&response, &signature, &BTreeMap::new())
            )
            .is_empty()
        );
        for (tool, payload) in [
            (
                "task_accept",
                json!({"alreadyCommitted":true,"taskId":"committed","runId":"run"}),
            ),
            (
                "task_accept",
                json!({"taskId":"pending","taskTerminal":false,"finalAnswerAllowed":true}),
            ),
            (
                "task_revise",
                json!({"taskId":"revised","taskTerminal":true}),
            ),
            ("task_wait", json!({"error":"failed"})),
        ] {
            assert!(observed(tool, &payload).is_empty());
        }
    }

    #[test]
    fn native_task_delivery_requires_a_complete_result_not_preview_or_arguments() {
        let payload = json!({"taskId":"accepted", "taskTerminal":true});
        let content = json!([{"type":"text","text":payload.to_string()}]);
        for result in [
            json!({"structuredContent":payload,"isError":false}),
            json!({"content":content,"isError":false}),
            content.clone(),
            json!({"content":payload.to_string(),"isError":false}),
        ] {
            assert_eq!(delivered_task_payload(&result), Some(payload.clone()));
        }
        for result in [
            json!({"structuredContent":payload,"isError":true}),
            json!({"message":payload.to_string()}),
            json!({"arguments":payload}),
            json!({"content":[{"type":"text","text":"truncated {"}]}),
            json!({"content":[{"type":"text","text":payload.to_string()},{"type":"text","text":"extra"}]}),
        ] {
            assert!(delivered_task_payload(&result).is_none());
        }
    }

    #[test]
    fn remote_review_survives_join_with_local_partition_and_keeps_its_scoped_id() {
        let mut response = sample_review_wait_response(
            vec![pioneer_protocol::TaskWaitReviewAction::TaskAccept],
            1,
            None,
            TaskResultCandidateStatus::PendingReview,
        );
        let mut projection = crate::task_projection::project_task_wait_with_review_content(
            &response,
            &BTreeMap::new(),
        );
        let mut review = projection.review_required.pop().unwrap();
        review.candidate.id = "linked/ref/candidate".into();
        review.item.task.id = "ref".into();
        review.candidate.task_id = "ref".into();
        let signature = TaskWaitSignature {
            task_ids: vec!["ref".into()],
            run_ids: vec![],
            mode: TaskWaitMode::AnyTerminalOrReviewRequired,
        };
        response.review_required.clear();
        let output = task_wait_output_with_links(
            &response,
            &signature,
            &BTreeMap::new(),
            &[AttachedObservation::Review(Box::new(review))],
        );
        assert_eq!(output["reviewRequiredCount"], 1);
        assert_eq!(
            output["reviewRequired"][0]["candidate"]["id"],
            "linked/ref/candidate"
        );
        assert_eq!(output["reviewRequired"][0]["item"]["task"]["id"], "ref");
    }

    #[test]
    fn linked_claim_is_a_running_card_while_task_is_queued() {
        assert_eq!(
            linked_anchor_status(TaskStatus::Queued, Some(TaskRunStatus::Starting)),
            TaskStatus::Running
        );
        assert_eq!(
            linked_anchor_status(TaskStatus::Queued, None),
            TaskStatus::Queued
        );
        assert_eq!(
            linked_anchor_status(TaskStatus::Cancelled, Some(TaskRunStatus::Starting)),
            TaskStatus::Cancelled
        );
    }

    #[test]
    fn task_wait_tool_output_uses_safe_review_projection() {
        let mut response = sample_review_wait_response(
            vec![
                pioneer_protocol::TaskWaitReviewAction::TaskAccept,
                pioneer_protocol::TaskWaitReviewAction::TaskRevise,
                pioneer_protocol::TaskWaitReviewAction::TaskCancel,
            ],
            1,
            None,
            TaskResultCandidateStatus::PendingReview,
        );
        response.review_required[0].item.task.owner_kind = TaskOwnerKind::User;
        response.review_required[0].item.task.owner_id = Some("principal_member".to_owned());
        let signature = TaskWaitSignature {
            task_ids: vec!["task_1234567890123456".to_owned()],
            run_ids: Vec::new(),
            mode: TaskWaitMode::AllTerminalOrReviewRequired,
        };

        let output = task_wait_tool_output(&response, &signature, &BTreeMap::new());

        assert_eq!(output["reviewRequiredCount"], 1);
        assert_eq!(output["completed"].as_array().unwrap().len(), 0);
        let review = &output["reviewRequired"][0];
        assert_eq!(review["item"]["task"]["id"], "task_1234567890123456");
        assert_eq!(review["item"]["task"]["ownerId"], "principal_member");
        assert_eq!(review["item"]["run"]["id"], "run_12345678901234567");
        assert_eq!(review["item"]["task"]["status"], "waiting_review");
        assert_eq!(review["candidate"]["id"], "candidate_123456789012");
        assert_eq!(review["candidate"]["status"], "pending_review");
        assert_eq!(review["candidate"]["summary"], "candidate summary");
        assert_eq!(review["remainingRevisionRounds"], 1);
        assert_eq!(
            review["allowedActions"],
            json!(["task_accept", "task_revise", "task_cancel"])
        );
        assert_eq!(review["revisionBlockedReason"], JsonValue::Null);
        assert!(review.get("reviewPolicy").is_none());
        assert!(review.get("reviewContent").is_none());
        assert!(review.get("diagnostics").is_none());
        assert!(review["item"].get("childThreadId").is_none());
        assert!(review["item"].get("childTurnId").is_none());
    }

    #[test]
    fn task_wait_includes_full_content_only_when_reviewer_projection_supplies_it() {
        let response = sample_review_wait_response(
            vec![
                pioneer_protocol::TaskWaitReviewAction::TaskAccept,
                pioneer_protocol::TaskWaitReviewAction::TaskRevise,
            ],
            1,
            None,
            TaskResultCandidateStatus::PendingReview,
        );
        let signature = TaskWaitSignature {
            task_ids: vec!["task_1234567890123456".to_owned()],
            run_ids: Vec::new(),
            mode: TaskWaitMode::AnyTerminalOrReviewRequired,
        };
        let review_content = BTreeMap::from([(
            "candidate_123456789012".to_owned(),
            PublicTaskReviewContent {
                format: pioneer_protocol::PublicTaskReviewContentFormat::Text,
                content: "complete immutable candidate".to_owned(),
                total_bytes: 28,
                content_sha256: "sha256:test".to_owned(),
                truncated: false,
                next_cursor: None,
            },
        )]);

        let output = task_wait_tool_output(&response, &signature, &review_content);
        let content = &output["reviewRequired"][0]["reviewContent"];

        assert_eq!(content["format"], "text");
        assert_eq!(content["content"], "complete immutable candidate");
        assert_eq!(content["truncated"], false);
    }

    #[test]
    fn task_wait_keeps_completed_references_when_a_page_exceeds_the_model_budget() {
        let mut response =
            sample_review_wait_response(vec![], 0, None, TaskResultCandidateStatus::PendingReview);
        let review = response.review_required.pop().unwrap();
        response.review_required_count = 0;
        response.total_count = 2;
        response.terminal_count = 2;

        let mut pages = BTreeMap::new();
        let page_text =
            "\u{0001}".repeat(crate::task_projection::DEFAULT_TASK_REVIEW_CONTENT_BYTES);
        for index in 0..2 {
            let mut item = review.item.clone();
            item.task.status = TaskStatus::Completed;
            item.task.id = format!("task-{index}");
            let run = item.run.as_mut().unwrap();
            run.status = TaskRunStatus::Succeeded;
            run.id = format!("run-{index}");
            run.task_id = item.task.id.clone();
            run.result = review.candidate.result.clone();
            let id = format!("candidate-{index}");
            item.auto_accepted_candidate_id = Some(id.clone());
            response.completed.push(item);
            pages.insert(
                id,
                PublicTaskReviewContent {
                    format: pioneer_protocol::PublicTaskReviewContentFormat::Text,
                    content: page_text.clone(),
                    total_bytes: page_text.len() as u64,
                    content_sha256: "sha256:test".to_owned(),
                    truncated: false,
                    next_cursor: None,
                },
            );
        }
        let signature = TaskWaitSignature {
            task_ids: response
                .completed
                .iter()
                .map(|item| item.task.id.clone())
                .collect(),
            run_ids: vec![],
            mode: TaskWaitMode::AllTerminalOrReviewRequired,
        };

        let limit = pioneer_protocol::TOOL_RESPONSE_MAX_BYTES;
        let both_pages = task_wait_tool_output(&response, &signature, &pages);
        assert!(both_pages["completed"][1].get("reviewContent").is_some());
        let view_bytes = |value| {
            pioneer_tools::ToolResultView::Json {
                value,
                truncated: false,
            }
            .serialized_size_bytes()
        };

        // Pad the base payload so both pages still fit the view but overflow
        // the delivered model JSON after its outcome fields are added.
        let padding = limit - view_bytes(both_pages);
        response.completed[0]
            .task
            .goal
            .push_str(&"x".repeat(padding));
        let mut with_both_pages = task_wait_tool_output(&response, &signature, &pages);
        assert!(pioneer_tools::thread_read_page_fits(&with_both_pages));
        assert_eq!(
            with_both_pages["completed"][0]["reviewContent"]["content"],
            page_text
        );
        assert!(
            with_both_pages["completed"][1]
                .get("reviewContent")
                .is_none()
        );
        for index in 0..2 {
            let run = &with_both_pages["completed"][index]["run"];
            assert_eq!(run["candidateId"], format!("candidate-{index}"));
            assert_eq!(run["result"]["summary"], "candidate summary");
        }

        with_both_pages["completed"][1]["reviewContent"] = json!(pages["candidate-1"]);
        assert!(!pioneer_tools::thread_read_page_fits(&with_both_pages));
        assert_eq!(view_bytes(with_both_pages), limit);
    }

    #[test]
    fn task_result_requires_read_without_final_review_capability() {
        let observe_only = BTreeSet::from([AgentToolCapability::TaskObserve]);
        let result_only = BTreeSet::from([AgentToolCapability::ResultRead]);
        let reviewer = BTreeSet::from([
            AgentToolCapability::ResultRead,
            AgentToolCapability::TaskReview,
        ]);

        assert!(!agent_bound_task_tool_visible(
            TASK_RESULT_TOOL,
            &observe_only
        ));
        assert!(agent_bound_task_tool_visible(
            TASK_RESULT_TOOL,
            &result_only
        ));
        assert!(agent_bound_task_tool_visible(TASK_RESULT_TOOL, &reviewer));
        assert!(
            task_tool_specs()
                .iter()
                .any(|configured| configured.spec.name == TASK_RESULT_TOOL)
        );
    }

    #[test]
    fn task_accept_tool_input_accepts_review_candidate_id() {
        let candidate_id = "trc_TBsmD0lIlHbX5Nlhxfz0u_VaygfHZgOuehGCuL7yyow".to_owned();

        let params = TaskAcceptToolInput {
            task_id: "GHN2SSkCdoTJmqCwTTjyI".to_owned(),
            run_id: "TBsmD0lIlHbX5Nlhxfz0u".to_owned(),
            candidate_id: candidate_id.clone(),
            reason: Some("accepted".to_owned()),
            idempotency_key: None,
        }
        .into_params()
        .expect("review candidate ids returned by task_get or task_wait should be valid");

        assert_eq!(params.candidate_id, candidate_id);
    }

    #[test]
    fn task_revise_tool_input_accepts_review_candidate_id() {
        let candidate_id = "trc_M502Yo7M0fytkc5sFHMvJ_SyvPgFxzLtOtI9IVQ6eLG".to_owned();

        let params = TaskReviseToolInput {
            task_id: "mssjiLzl12AKQx3FnawmX".to_owned(),
            run_id: "M502Yo7M0fytkc5sFHMvJ".to_owned(),
            candidate_id: candidate_id.clone(),
            feedback: "Add missing details.".to_owned(),
            additional_instructions: Vec::new(),
            idempotency_key: None,
        }
        .into_params()
        .expect("review candidate ids returned by task_get or task_wait should be valid");

        assert_eq!(params.candidate_id, candidate_id);
    }

    #[test]
    fn task_accept_tool_output_returns_parent_loop_fields() {
        let result = TaskResult {
            summary: Some("accepted summary".to_owned()),
            data: Some(pioneer_protocol::TaskValue::String(
                "accepted data".to_owned(),
            )),
            artifacts: Vec::new(),
            completed_by_run_id: Some("run_12345678901234567".to_owned()),
        };
        let mut run = sample_run(TaskRunStatus::Succeeded);
        run.result = Some(result.clone());
        let mut candidate = sample_review_candidate(TaskResultCandidateStatus::Accepted, 2);
        candidate.result = Some(result.clone());
        candidate.final_review_event_id = Some("review_accept1234567".to_owned());
        candidate.resolved_at = Some(130);
        let response = TaskAcceptResponse {
            task: sample_task(TaskStatus::Completed),
            run,
            candidate,
            review_event: pioneer_protocol::TaskResultReviewEvent {
                id: "review_accept1234567".to_owned(),
                candidate_id: "candidate_123456789012".to_owned(),
                task_id: "task_1234567890123456".to_owned(),
                run_id: "run_12345678901234567".to_owned(),
                task_run_turn_id: "task_run_turn_123456".to_owned(),
                reviewer_kind: TaskResultReviewerKind::ParentAgent,
                reviewer: pioneer_protocol::TaskResultReviewerRef::AgentExecution(
                    pioneer_protocol::AgentExecutionId::new("R".repeat(21))
                        .expect("parent reviewer execution id"),
                ),
                reviewer_thread_id: Some("thread_parent1234567".to_owned()),
                reviewer_turn_id: Some("turn_parent12345678".to_owned()),
                reviewer_user_id: None,
                reviewer_agent_spec_id: None,
                event_kind: pioneer_protocol::TaskResultReviewEventKind::Decision,
                decision: pioneer_protocol::TaskResultReviewDecision::Accept,
                feedback_text: Some("good enough".to_owned()),
                feedback: None,
                confidence: None,
                supersedes_review_event_id: None,
                next_task_run_turn_id: None,
                created_at: 130,
            },
            result,
            accepted: true,
            already_accepted: false,
            status: TaskStatus::Completed,
            child_thread_id: Some("thread_child12345678".to_owned()),
            child_turn_id: Some("turn_child123456789".to_owned()),
        };

        let output = task_accept_tool_output(&response, true);
        assert_eq!(
            pioneer_agent::observed_terminal_task_outcomes_from_payload("task_accept", &output),
            BTreeSet::from([pioneer_agent::ObservedTaskOutcome::AcceptedCandidate {
                task_id: response.task.id.clone(),
                run_id: response.run.id.clone(),
                candidate_id: response.candidate.id.clone()
            }])
        );

        let observed =
            pioneer_agent::observed_terminal_task_outcomes_from_payload("task_accept", &output);
        let mut snapshot = TerminalTaskObservation {
            task_id: response.task.id.clone(),
            task_revision: response.task.revision,
            accepted_candidate_id: Some(response.candidate.id.clone()),
            run_id: Some(response.run.id.clone()),
            title: response.task.title.clone(),
            status: "completed".into(),
            summary: None,
            error_message: None,
            child_thread_id: None,
            child_turn_id: None,
        };
        assert!(snapshot.was_observed(&observed));
        snapshot.accepted_candidate_id = Some("different-candidate".into());
        assert!(
            !snapshot.was_observed(&observed),
            "accept cannot observe another candidate in the same run"
        );
        snapshot.accepted_candidate_id = Some(response.candidate.id.clone());
        snapshot.status = "blocked".into();
        assert!(
            !snapshot.was_observed(&observed),
            "an old accepted candidate cannot observe a blocked outcome"
        );
        let mut blocked_output = output.clone();
        blocked_output["status"] = json!("blocked");
        assert!(
            pioneer_agent::observed_terminal_task_outcomes_from_payload(
                "task_accept",
                &blocked_output
            )
            .is_empty(),
            "blocked acceptance cannot observe a future completion of that candidate after resume"
        );
        let mut incomplete = output.clone();
        incomplete.as_object_mut().unwrap().remove("candidateId");
        assert!(
            pioneer_agent::observed_terminal_task_outcomes_from_payload("task_accept", &incomplete)
                .is_empty()
        );

        assert_eq!(output["accepted"], true);
        assert_eq!(output["alreadyAccepted"], false);
        assert_eq!(output["taskId"], "task_1234567890123456");
        assert_eq!(output["runId"], "run_12345678901234567");
        assert_eq!(output["candidateId"], "candidate_123456789012");
        assert_eq!(output["status"], "completed");
        assert_eq!(output["runStatus"], "succeeded");
        assert_eq!(output["candidateStatus"], "accepted");
        assert_eq!(output["reviewerKind"], "parent_agent");
        assert_eq!(output["summary"], "accepted summary");
        assert_eq!(output["childThreadId"], "thread_child12345678");
        assert_eq!(output["childTurnId"], "turn_child123456789");
        assert_eq!(output["taskTerminal"], true);
        assert_eq!(output["finalAnswerAllowed"], true);
    }

    #[test]
    fn task_accept_tool_output_can_block_final_answer_when_other_tasks_pending() {
        let result = TaskResult {
            summary: Some("accepted summary".to_owned()),
            data: None,
            artifacts: Vec::new(),
            completed_by_run_id: Some("run_12345678901234567".to_owned()),
        };
        let mut run = sample_run(TaskRunStatus::Succeeded);
        run.result = Some(result.clone());
        let mut candidate = sample_review_candidate(TaskResultCandidateStatus::Accepted, 0);
        candidate.result = Some(result.clone());
        let response = TaskAcceptResponse {
            task: sample_task(TaskStatus::Completed),
            run,
            candidate,
            review_event: pioneer_protocol::TaskResultReviewEvent {
                id: "review_accept1234567".to_owned(),
                candidate_id: "candidate_123456789012".to_owned(),
                task_id: "task_1234567890123456".to_owned(),
                run_id: "run_12345678901234567".to_owned(),
                task_run_turn_id: "task_run_turn_123456".to_owned(),
                reviewer_kind: TaskResultReviewerKind::ParentAgent,
                reviewer: pioneer_protocol::TaskResultReviewerRef::AgentExecution(
                    pioneer_protocol::AgentExecutionId::new("R".repeat(21))
                        .expect("parent reviewer execution id"),
                ),
                reviewer_thread_id: Some("thread_parent1234567".to_owned()),
                reviewer_turn_id: Some("turn_parent12345678".to_owned()),
                reviewer_user_id: None,
                reviewer_agent_spec_id: None,
                event_kind: pioneer_protocol::TaskResultReviewEventKind::Decision,
                decision: pioneer_protocol::TaskResultReviewDecision::Accept,
                feedback_text: None,
                feedback: None,
                confidence: None,
                supersedes_review_event_id: None,
                next_task_run_turn_id: None,
                created_at: 130,
            },
            result,
            accepted: true,
            already_accepted: false,
            status: TaskStatus::Completed,
            child_thread_id: Some("thread_child12345678".to_owned()),
            child_turn_id: Some("turn_child123456789".to_owned()),
        };

        let output = task_accept_tool_output(&response, false);
        assert_eq!(
            pioneer_agent::observed_terminal_task_outcomes_from_payload("task_accept", &output),
            BTreeSet::from([pioneer_agent::ObservedTaskOutcome::AcceptedCandidate {
                task_id: response.task.id.clone(),
                run_id: response.run.id.clone(),
                candidate_id: response.candidate.id.clone()
            }])
        );

        assert_eq!(output["taskTerminal"], true);
        assert_eq!(output["finalAnswerAllowed"], false);
    }

    #[test]
    fn task_wait_tool_output_removes_revise_when_revision_limit_reached() {
        let response = sample_review_wait_response(
            vec![
                pioneer_protocol::TaskWaitReviewAction::TaskAccept,
                pioneer_protocol::TaskWaitReviewAction::TaskCancel,
            ],
            0,
            Some(pioneer_protocol::TaskWaitRevisionBlockedReason::MaxRevisionRoundsReached),
            TaskResultCandidateStatus::PendingReview,
        );
        let signature = TaskWaitSignature {
            task_ids: vec!["task_1234567890123456".to_owned()],
            run_ids: Vec::new(),
            mode: TaskWaitMode::AllTerminalOrReviewRequired,
        };

        let output = task_wait_tool_output(&response, &signature, &BTreeMap::new());
        let review = &output["reviewRequired"][0];

        assert_eq!(review["remainingRevisionRounds"], 0);
        assert_eq!(
            review["allowedActions"],
            json!(["task_accept", "task_cancel"])
        );
        assert_eq!(
            review["revisionBlockedReason"],
            "max_revision_rounds_reached"
        );
        assert!(review.get("recommendation").is_none());
    }

    fn sample_task_turn_item() -> TaskTurnItem {
        TaskTurnItem {
            execution_author: None,
            linked: None,
            id: "task_task_1234567890123456".to_owned(),
            task_id: "task_1234567890123456".to_owned(),
            created_by_turn_id: None,
            run_id: None,
            parent_task_id: None,
            root_task_id: None,
            title: "Daily Weather Forecast".to_owned(),
            status: TaskStatus::Scheduled,
            attachment: TaskAttachmentMode::Detached,
            trigger_kind: TaskTriggerKind::Cron,
            executor_kind: TaskExecutorKind::Agent,
            child_thread_id: None,
            child_turn_id: None,
            agent_role: None,
            depth: 1,
            max_depth: 3,
            next_fire_at: Some(1_000),
            progress_preview: None,
            result_preview: None,
            error_preview: None,
            started_at: None,
            created_at: 100,
            updated_at: 100,
        }
    }

    #[test]
    fn task_wait_tool_input_defaults_to_review_aware_mode() {
        let input: TaskWaitToolInput = serde_json::from_value(json!({
            "taskIds": ["task_1234567890123456"]
        }))
        .expect("task_wait input should decode");

        let params = input.into_params().expect("input should convert");

        assert_eq!(params.mode, TaskWaitMode::AnyTerminalOrReviewRequired);
    }

    #[test]
    fn scheduled_task_create_output_is_not_waitable_without_run() {
        let response = TaskCreateResponse {
            webhook_url: None,
            webhook_scope: None,
            task: sample_task(TaskStatus::Scheduled),
            trigger: sample_cron_trigger(Some(1_000)),
            run: None,
            agent_spec: None,
        };

        let output = task_create_tool_output(&response, &sample_task_turn_item());

        assert_eq!(output["waitable"], JsonValue::Bool(false));
        assert_eq!(output["runId"], JsonValue::Null);
        assert_eq!(
            output["waitRecommendation"],
            JsonValue::String("do_not_call_task_wait_confirm_schedule".to_owned())
        );
        assert_eq!(output["nextFireAt"], JsonValue::from(1_000));
        assert_eq!(output["trigger"]["kind"], "cron");
        assert_eq!(output["trigger"]["cronExpr"], "0 7 * * *");
        assert!(
            output["validationHints"]
                .as_array()
                .expect("validation hints should be an array")
                .iter()
                .any(|hint| hint == "do_not_call_task_wait_when_waitable_false")
        );
    }

    #[test]
    fn immediate_detached_task_create_output_is_background_and_not_waitable() {
        let mut task = sample_task(TaskStatus::Running);
        task.owner_kind = TaskOwnerKind::Thread;
        task.owner_id = Some("thread_12345678901234".to_owned());
        task.lifecycle_policy = Some(TaskLifecyclePolicy {
            attachment: TaskAttachmentMode::Detached,
            on_parent_cancel: TaskParentTerminalAction::KeepRunning,
            on_parent_failure: TaskParentTerminalAction::KeepRunning,
            completion: TaskCompletionBehavior::CompleteOnTerminalRun,
        });
        task.delivery_policy = Some(TaskDeliveryPolicy {
            mode: TaskDeliveryMode::Thread,
            thread_target: Some(pioneer_protocol::TaskDeliveryThreadTarget::OriginThread),
            thread_id: Some("thread_12345678901234".to_owned()),
            webhook_url: None,
            include_result: true,
            format: pioneer_protocol::TaskDeliveryFormat::Summary,
        });
        let mut response = TaskCreateResponse {
            webhook_url: None,
            webhook_scope: None,
            task,
            trigger: TaskTrigger {
                webhook_secret_ref: None,
                id: "trigger_1234567890123".to_owned(),
                task_id: "task_1234567890123456".to_owned(),
                status: pioneer_protocol::TaskTriggerStatus::Exhausted,
                spec: TaskTriggerSpec::Immediate,
                next_fire_at: None,
                last_fire_at: Some(100),
                created_at: 100,
                updated_at: 100,
            },
            run: Some(sample_run(TaskRunStatus::Running)),
            agent_spec: None,
        };
        let mut anchor = sample_task_turn_item();
        anchor.status = TaskStatus::Running;
        anchor.trigger_kind = TaskTriggerKind::Immediate;
        anchor.run_id = response.run.as_ref().map(|run| run.id.clone());

        let output = task_create_tool_output(&response, &anchor);

        assert_eq!(output["attachment"], "detached");
        assert_eq!(output["deliveryMode"], "thread");
        assert_eq!(output["deliveryThreadTarget"], "origin_thread");
        assert_eq!(output["waitable"], JsonValue::Bool(false));
        assert_eq!(
            output["waitRecommendation"],
            "do_not_call_task_wait_background_result_delivers_to_origin"
        );
        let hints = output["validationHints"]
            .as_array()
            .expect("validation hints should be an array");
        for expected in [
            "immediate_detached_task_runs_in_background",
            "do_not_call_task_wait_for_detached_task",
            "result_will_be_delivered_to_origin_thread",
        ] {
            assert!(
                hints.iter().any(|hint| hint == expected),
                "missing background hint `{expected}` in {hints:?}"
            );
        }
        for (mode, target, include_result) in [
            (TaskDeliveryMode::None, None, true),
            (
                TaskDeliveryMode::Thread,
                Some(pioneer_protocol::TaskDeliveryThreadTarget::CurrentThread),
                true,
            ),
            (
                TaskDeliveryMode::Thread,
                Some(pioneer_protocol::TaskDeliveryThreadTarget::OriginThread),
                false,
            ),
        ] {
            response.task.delivery_policy = Some(TaskDeliveryPolicy {
                mode,
                thread_target: target,
                thread_id: target.map(|_| "thread_12345678901234".to_owned()),
                webhook_url: None,
                include_result,
                format: pioneer_protocol::TaskDeliveryFormat::Summary,
            });
            let output = task_create_tool_output(&response, &anchor);
            assert_eq!(output["waitable"], false);
            assert_eq!(
                output["waitRecommendation"],
                "do_not_call_task_wait_observe_detached_task"
            );
            assert!(
                !output["validationHints"]
                    .as_array()
                    .unwrap()
                    .contains(&json!("result_will_be_delivered_to_origin_thread"))
            );
        }
    }

    #[test]
    fn immediate_attached_task_create_output_remains_waitable() {
        let mut task = sample_task(TaskStatus::Running);
        task.lifecycle_policy = Some(TaskLifecyclePolicy {
            attachment: TaskAttachmentMode::Attached,
            on_parent_cancel: TaskParentTerminalAction::Cancel,
            on_parent_failure: TaskParentTerminalAction::Cancel,
            completion: TaskCompletionBehavior::CompleteOnTerminalRun,
        });
        task.delivery_policy = Some(TaskDeliveryPolicy {
            mode: TaskDeliveryMode::None,
            thread_target: None,
            thread_id: None,
            webhook_url: None,
            include_result: true,
            format: pioneer_protocol::TaskDeliveryFormat::Summary,
        });
        let response = TaskCreateResponse {
            webhook_url: None,
            webhook_scope: None,
            task,
            trigger: TaskTrigger {
                webhook_secret_ref: None,
                id: "trigger_1234567890123".to_owned(),
                task_id: "task_1234567890123456".to_owned(),
                status: pioneer_protocol::TaskTriggerStatus::Exhausted,
                spec: TaskTriggerSpec::Immediate,
                next_fire_at: None,
                last_fire_at: Some(100),
                created_at: 100,
                updated_at: 100,
            },
            run: Some(sample_run(TaskRunStatus::Running)),
            agent_spec: None,
        };

        let output = task_create_tool_output(&response, &sample_task_turn_item());

        assert_eq!(output["attachment"], "attached");
        assert_eq!(output["deliveryMode"], "none");
        assert_eq!(output["waitable"], JsonValue::Bool(true));
        assert_eq!(
            output["waitRecommendation"],
            "call_task_wait_for_active_attached_work_before_final_answer"
        );
    }

    #[test]
    fn api_create_receipt_is_limited_to_implicit_attached_launches() {
        let ordinary = json!({"title": "Attached task", "goal": "Check the result"});
        let input: TaskCreateToolInput = serde_json::from_value(ordinary.clone()).unwrap();
        assert!(input.supports_api_create_receipt(TaskTriggerKind::Immediate));

        let cases = [
            ("trigger", json!({"kind": "immediate"}), true),
            ("requireReview", json!(true), true),
            ("targetOptionId", json!("explicit-target-option"), false),
            ("launch", json!({"useDefaultReasoning": true}), false),
            (
                "trigger",
                json!({"kind": "cron", "cronExpr": "0 9 * * *", "timezone": "UTC"}),
                false,
            ),
            ("background", json!(true), false),
            (
                "lifecyclePolicy",
                json!({
                    "attachment": "detached",
                    "onParentCancel": "keep_running",
                    "onParentFailure": "keep_running",
                    "completion": "complete_on_terminal_run",
                }),
                false,
            ),
            (
                "deliveryPolicy",
                json!({
                    "mode": "thread",
                    "threadTarget": "exact_thread",
                    "threadId": "explicit-thread",
                    "includeResult": true,
                    "format": "summary",
                }),
                false,
            ),
        ];
        for (field, value, expected) in cases {
            let mut arguments = ordinary.clone();
            arguments[field] = value;
            let input: TaskCreateToolInput = serde_json::from_value(arguments).unwrap();
            let trigger = input
                .trigger
                .as_ref()
                .map(TaskTriggerToolInput::kind)
                .unwrap_or(TaskTriggerKind::Immediate);
            assert_eq!(
                input.supports_api_create_receipt(trigger),
                expected,
                "{field}"
            );
        }
    }

    #[test]
    fn background_input_compiles_to_canonical_immediate_detached_lifecycle() {
        let policy = task_create_lifecycle_policy(true, TaskTriggerKind::Immediate, None)
            .expect("background lifecycle should normalize")
            .expect("background lifecycle should be explicit");

        assert_eq!(policy.attachment, TaskAttachmentMode::Detached);
        assert_eq!(
            policy.on_parent_cancel,
            TaskParentTerminalAction::KeepRunning
        );
        assert_eq!(
            policy.on_parent_failure,
            TaskParentTerminalAction::KeepRunning
        );
        assert_eq!(
            policy.completion,
            TaskCompletionBehavior::CompleteOnTerminalRun
        );
        assert!(
            task_create_lifecycle_policy(true, TaskTriggerKind::Cron, None).is_err(),
            "scheduled Tasks are already detached and must not combine with background=true"
        );
        assert!(
            task_create_delivery_policy(true, false, None)
                .expect("background delivery should use the service default")
                .is_none()
        );
        assert!(
            task_create_delivery_policy(
                true,
                false,
                Some(TaskDeliveryPolicy {
                    mode: TaskDeliveryMode::None,
                    thread_target: None,
                    thread_id: None,
                    webhook_url: None,
                    include_result: true,
                    format: pioneer_protocol::TaskDeliveryFormat::Summary,
                }),
            )
            .is_err(),
            "background=true must not silently discard parent result delivery"
        );
        let explicit_none = TaskDeliveryPolicy {
            mode: TaskDeliveryMode::None,
            thread_target: None,
            thread_id: None,
            webhook_url: None,
            include_result: false,
            format: pioneer_protocol::TaskDeliveryFormat::FullResult,
        };
        assert_eq!(
            task_create_delivery_policy(true, true, Some(explicit_none.clone())).unwrap(),
            Some(explicit_none)
        );
    }

    #[test]
    fn task_trigger_detail_output_keeps_model_facing_shape() {
        let trigger = sample_cron_trigger(Some(1_000));

        let output = task_trigger_detail_output(&trigger);

        assert_eq!(output["kind"], "cron");
        assert_eq!(output["cronExpr"], "0 7 * * *");
        assert_eq!(output["timezone"], "Europe/Moscow");
        assert_eq!(output["triggerId"], "trigger_1234567890123");
        assert_eq!(output["nextFireAt"], JsonValue::from(1_000));
        assert!(
            output.get("spec").is_none(),
            "model-facing trigger output must not expose internal trigger.spec"
        );
    }

    #[test]
    fn task_update_tool_output_uses_model_facing_trigger_shape() {
        let response = TaskUpdateResponse {
            task: sample_task(TaskStatus::Scheduled),
            trigger: Some(sample_cron_trigger(Some(1_000))),
            agent_spec: None,
            changed_fields: vec!["trigger".to_owned()],
        };

        let output = task_update_tool_output(&response);

        assert_eq!(output["trigger"]["kind"], "cron");
        assert_eq!(output["trigger"]["cronExpr"], "0 7 * * *");
        assert!(
            output["trigger"].get("spec").is_none(),
            "task_update output should not teach the model to use trigger.spec"
        );
    }

    fn task_tool_invocation(tool_name: &str, arguments: JsonValue) -> ToolInvocation {
        ToolInvocation {
            call_id: "call_test".to_owned(),
            tool_name: tool_name.to_owned(),
            source: pioneer_tools::ToolCallSource::Model,
            payload: ToolPayload::Function { arguments },
            workdir: PathBuf::new(),
            environment: Default::default(),
            attempt_id: 0,
            idempotency_key: None,
            recovery: ToolRecoveryMetadata::default(),
            permission_metadata: pioneer_tools::ToolPermissionMetadata::default(),
            execution_security_snapshot: None,
            apply_patch_preflight: None,
            cancellation: tokio_util::sync::CancellationToken::new(),
        }
    }

    #[test]
    fn task_list_owner_id_without_owner_kind_is_rejected() {
        let error = normalize_task_list_owner_id(
            None,
            Some("thread_current1234567".to_owned()),
            "thread_current1234567",
        )
        .expect_err("ownerId without ownerKind would be silently ignored by list_tasks");

        assert!(error.to_string().contains("`ownerId` requires `ownerKind`"));
    }

    #[test]
    fn task_tool_mutation_context_preserves_current_turn_identity() {
        let turn_context = TaskTurnContext {
            workspace_id: "workspace_12345678901".to_owned(),
            thread_id: "thread_12345678901234".to_owned(),
            turn_id: "turn_123456789012345".to_owned(),
        };
        let scope = TaskToolAuthorizationScope {
            granted_actions: task_tool_specs()
                .iter()
                .map(|spec| task_tool_resource_action(&spec.spec.name).unwrap())
                .collect(),
            principal: crate::auth::AuthenticatedSessionPrincipal {
                gateway_id: pioneer_protocol::GatewayId::new("G00000000000000000001")
                    .expect("gateway id"),
                principal_id: pioneer_protocol::PrincipalId::new("P0000000000000000000A")
                    .expect("principal id"),
                kind: PrincipalKind::User,
                role_key: Some(pioneer_protocol::RoleKey::member()),
                device_id: pioneer_protocol::DeviceId::new("D0000000000000000000A")
                    .expect("device id"),
                session_id: pioneer_protocol::AuthSessionId::new("S0000000000000000000A")
                    .expect("session id"),
                access_jti: "task-tool-test".to_owned(),
                access_expires_at_unix: u64::MAX,
            },
            workspace_id: turn_context.workspace_id.clone(),
            root_thread_id: turn_context.thread_id.clone(),
        };

        let context = scope.mutation_context(&turn_context);

        assert_eq!(context.thread_id, Some(turn_context.thread_id));
        assert_eq!(context.turn_id, Some(turn_context.turn_id));
    }

    #[test]
    fn task_list_hides_current_execution_wrapper_without_reducing_limit() {
        let mut current = sample_task(TaskStatus::Running);
        current.id = "task_current_execution".to_owned();
        let mut first = sample_task(TaskStatus::Scheduled);
        first.id = "task_visible_first".to_owned();
        let mut second = sample_task(TaskStatus::Scheduled);
        second.id = "task_visible_second".to_owned();

        let summaries =
            task_list_summaries(&[current, first, second], Some("task_current_execution"), 2);

        assert_eq!(summaries.len(), 2);
        assert_eq!(summaries[0]["id"], "task_visible_first");
        assert_eq!(summaries[1]["id"], "task_visible_second");
    }

    #[test]
    fn mutation_idempotency_key_falls_back_to_tool_and_item_id() {
        let key = mutation_idempotency_key_for_item(TASK_CREATE_TOOL, "call_123", &json!({}))
            .expect("mutation key should always be derivable for completed mutation items");

        assert_eq!(key, "task_create:call_123");
    }

    #[test]
    fn task_create_schema_exposes_model_facing_trigger_shape() {
        let schema = task_create_schema();
        let schema_text = schema.to_string();
        assert!(
            schema_text.contains("cronExpr"),
            "task_create schema should expose the model-facing cronExpr field"
        );
        assert!(
            !schema_text.contains("TaskTriggerInput"),
            "task_create schema must not expose the internal TaskTriggerInput wrapper"
        );
        assert!(
            schema_text.contains("executorKind") && schema_text.contains("agent"),
            "task_create schema should document the only model-facing executor kind"
        );
        assert!(
            !schema_text.contains("\"trigger\":{\"type\":\"string\""),
            "task_create trigger must not be described as a string: {schema_text}"
        );
        assert!(
            schema
                .pointer("/properties/trigger")
                .is_some_and(|trigger| trigger.is_object()),
            "task_create trigger should be an object-valued schema property"
        );
    }

    #[test]
    fn task_tool_schemas_include_model_guidance_hints() {
        let create_schema = task_create_schema().to_string();
        for expected in [
            "Do not pass runtime-owned fields",
            "background=true",
            "All tasks default to requireReview=false",
            "self-contained for future runs",
            "currently available tools/skills/MCP/built-ins",
            "Final result format and delivery contract",
            "do not wrap it in spec",
            "five-field cron expression",
            "Example value: 0 7 * * *",
            "Example value: Europe/Moscow",
            "Prefer inputText over input",
            "only. Omit this field unless explicitly setting",
        ] {
            assert!(
                create_schema.contains(expected),
                "task_create schema should include guidance `{expected}`, got: {create_schema}"
            );
        }

        let wait_schema = task_wait_schema().to_string();
        for expected in [
            "Use taskIds, not taskId",
            "exactly 21 characters",
            "do not use a single taskId field",
            "waitable=false",
            "confirm their schedule",
        ] {
            assert!(
                wait_schema.contains(expected),
                "task_wait schema should include guidance `{expected}`, got: {wait_schema}"
            );
        }

        let accept_schema_value = task_accept_schema();
        let accept_candidate_schema = accept_schema_value
            .pointer("/properties/candidateId")
            .expect("task_accept candidateId schema should exist");
        assert_eq!(
            accept_candidate_schema
                .get("maxLength")
                .and_then(JsonValue::as_u64),
            Some(128),
            "task_accept candidateId must accept review candidate ids, not only 21-char entity ids"
        );
        let accept_schema = accept_schema_value.to_string();
        for expected in [
            "candidate returned by task_get or task_wait reviewRequired",
            "taskId",
            "runId",
            "candidateId",
            "Use the exact candidateId",
            "Optional short reason",
        ] {
            assert!(
                accept_schema.contains(expected),
                "task_accept schema should include guidance `{expected}`, got: {accept_schema}"
            );
        }

        let revise_schema_value = task_revise_schema();
        let revise_candidate_schema = revise_schema_value
            .pointer("/properties/candidateId")
            .expect("task_revise candidateId schema should exist");
        assert_eq!(
            revise_candidate_schema
                .get("maxLength")
                .and_then(JsonValue::as_u64),
            Some(128),
            "task_revise candidateId must accept review candidate ids, not only 21-char entity ids"
        );

        let reschedule_schema = task_reschedule_schema().to_string();
        assert!(
            reschedule_schema.contains("do not wrap it in spec"),
            "task_reschedule schema should steer the model away from trigger.spec, got: {reschedule_schema}"
        );

        let update_schema = task_update_schema().to_string();
        for expected in [
            "Patch only the fields",
            "clear* flags",
            "self-contained executor instructions",
            "do not wrap it in spec",
        ] {
            assert!(
                update_schema.contains(expected),
                "task_update schema should include guidance `{expected}`, got: {update_schema}"
            );
        }
    }

    #[test]
    fn task_tool_hints_do_not_embed_json_object_examples() {
        for configured in task_tool_specs() {
            assert_no_json_object_example(
                configured.spec.description.as_str(),
                &format!("{} tool description", configured.spec.name),
            );
            assert_schema_descriptions_have_no_json_object_examples(
                &configured.spec.parameters,
                &configured.spec.name,
            );
            assert_no_json_object_example(
                task_tool_argument_hint(configured.spec.name.as_str()),
                &format!("{} validation hint", configured.spec.name),
            );
        }
    }

    fn assert_schema_descriptions_have_no_json_object_examples(value: &JsonValue, label: &str) {
        match value {
            JsonValue::Object(object) => {
                if let Some(description) = object.get("description").and_then(JsonValue::as_str) {
                    assert_no_json_object_example(description, label);
                }
                for value in object.values() {
                    assert_schema_descriptions_have_no_json_object_examples(value, label);
                }
            }
            JsonValue::Array(values) => {
                for value in values {
                    assert_schema_descriptions_have_no_json_object_examples(value, label);
                }
            }
            _ => {}
        }
    }

    fn assert_no_json_object_example(value: &str, label: &str) {
        assert!(
            !value.contains('{') && !value.contains('}'),
            "{label} should not include JSON object examples: {value}"
        );
    }

    #[test]
    fn task_create_tool_input_maps_flat_cron_trigger_to_protocol_trigger() {
        let input: TaskCreateToolInput = serde_json::from_value(json!({
            "title": "Daily Moscow weather",
            "goal": "Send the daily forecast at 07:00 Moscow time",
            "trigger": {
                "kind": "cron",
                "cronExpr": "0 7 * * *",
                "timezone": "Europe/Moscow"
            }
        }))
        .expect("model-facing task_create input should decode");
        let trigger = input
            .trigger
            .expect("trigger should exist")
            .into_trigger_input()
            .expect("trigger should map to protocol");
        assert_eq!(
            trigger.spec,
            TaskTriggerSpec::Cron {
                cron_expr: "0 7 * * *".to_owned(),
                timezone: "Europe/Moscow".to_owned(),
                catch_up_policy: None,
            }
        );
    }

    #[test]
    fn task_create_decode_error_points_model_away_from_internal_trigger_spec() {
        let error = decode_tool_args::<TaskCreateToolInput>(task_tool_invocation(
            TASK_CREATE_TOOL,
            json!({
                "title": "Daily Moscow weather",
                "goal": "Send the daily forecast at 07:00 Moscow time",
                "trigger": {
                    "spec": {
                        "kind": "cron",
                        "cronExpr": "0 7 * * *",
                        "timezone": "Europe/Moscow"
                    }
                }
            }),
        ))
        .expect_err("internal trigger spec wrapper should be rejected");
        let message = error.to_string();
        assert!(
            message.contains("Do not use trigger.spec"),
            "decode error should include the model-facing trigger contract, got: {message}"
        );
    }

    #[test]
    fn task_create_decode_normalizes_stringified_trigger_object() {
        let input = decode_tool_args::<TaskCreateToolInput>(task_tool_invocation(
            TASK_CREATE_TOOL,
            json!({
                "title": "Daily Moscow weather",
                "goal": "Send the daily forecast at 07:00 Moscow time",
                "trigger": "{\"kind\":\"cron\",\"cronExpr\":\"0 7 * * *\",\"timezone\":\"Europe/Moscow\"}",
                "instructions": ["Use a currently available weather capability."],
                "outputInstructions": "Return the forecast or a clear failure."
            }),
        ))
        .expect("stringified trigger object should normalize before decode");
        let trigger = input
            .trigger
            .expect("trigger should decode")
            .into_trigger_input()
            .expect("trigger should map to protocol");
        assert!(matches!(trigger.spec, TaskTriggerSpec::Cron { .. }));
    }

    #[test]
    fn task_create_decode_rejects_plain_trigger_string_with_shape_hint() {
        let error = decode_tool_args::<TaskCreateToolInput>(task_tool_invocation(
            TASK_CREATE_TOOL,
            json!({
                "title": "Daily Moscow weather",
                "goal": "Send the daily forecast at 07:00 Moscow time",
                "trigger": "every day at 07:00 Moscow",
            }),
        ))
        .expect_err("plain trigger string should be rejected");
        let message = error.to_string();
        assert!(message.contains("$.trigger"), "{message}");
        assert!(message.contains("must be a JSON object"), "{message}");
        assert!(message.contains("trigger.kind to cron"), "{message}");
        assert!(
            message.contains("trigger.cronExpr to 0 7 * * *"),
            "{message}"
        );
        assert!(
            message.contains("trigger.timezone to Europe/Moscow"),
            "{message}"
        );
    }

    #[test]
    fn task_update_decode_error_points_model_away_from_internal_trigger_spec() {
        let error = decode_tool_args::<TaskUpdateToolInput>(task_tool_invocation(
            TASK_UPDATE_TOOL,
            json!({
                "taskId": "123456789012345678901",
                "trigger": {
                    "spec": {
                        "kind": "cron",
                        "cronExpr": "0 7 * * *",
                        "timezone": "Europe/Moscow"
                    }
                }
            }),
        ))
        .expect_err("internal trigger spec wrapper should be rejected");
        let message = error.to_string();
        assert!(
            message.contains("Do not use trigger.spec"),
            "decode error should include the model-facing update trigger contract, got: {message}"
        );
    }

    #[test]
    fn review_budget_tool_inputs_distinguish_omitted_finite_and_unlimited() {
        for (cap, expected) in [
            (json!(0), Some(0)),
            (json!(200), Some(200)),
            (JsonValue::Null, None),
        ] {
            let parsed: TaskCreateToolInput = serde_json::from_value(json!({
                "title": "Reviewed task", "goal": "Check output",
                "requireReview": true, "maxRevisionRounds": cap
            }))
            .unwrap();
            assert_eq!(parsed.max_revision_rounds, Some(expected));
        }
        let parsed: TaskCreateToolInput = serde_json::from_value(json!({
            "title": "Reviewed task", "goal": "Check output", "requireReview": true,
        }))
        .unwrap();
        assert_eq!(parsed.max_revision_rounds, None);
        let parsed: TaskUpdateToolInput = serde_json::from_value(json!({
            "taskId": "task_1234567890123456",
            "revisionBudget": {"runId": "run_12345678901234567", "budget": {"maxRevisionRounds": null}}
        })).unwrap();
        assert!(parsed.has_patch_fields());
        assert!(!parsed.has_task_settings_patch());
        assert_eq!(
            parsed.revision_budget.unwrap().budget.max_revision_rounds,
            None
        );

        let schema = task_update_schema();
        assert_eq!(
            schema["$defs"]["TaskRevisionBudget"]["required"],
            json!(["maxRevisionRounds"])
        );
    }

    #[test]
    fn task_update_tool_input_requires_a_patch_field() {
        let input: TaskUpdateToolInput = serde_json::from_value(json!({
            "taskId": "123456789012345678901"
        }))
        .expect("task_update input should decode");
        assert!(!input.has_patch_fields());

        let input: TaskUpdateToolInput = serde_json::from_value(json!({
            "taskId": "123456789012345678901",
            "clearInput": true
        }))
        .expect("task_update clear patch should decode");
        assert!(input.has_patch_fields());
    }

    #[test]
    fn task_agent_input_merges_input_text_with_structured_input() {
        let merged = merge_task_agent_input(
            Some("city=Moscow".to_owned()),
            Some(TaskAgentInput {
                text: None,
                variables: vec![pioneer_protocol::TaskAgentInputVariable {
                    name: "units".to_owned(),
                    value: pioneer_protocol::TaskValue::String("metric".to_owned()),
                }],
                attachments: Vec::new(),
                references: Vec::new(),
            }),
        )
        .expect("inputText should fill missing input.text")
        .expect("merged input should exist");
        assert_eq!(merged.text.as_deref(), Some("city=Moscow"));
        assert_eq!(merged.variables.len(), 1);

        merge_task_agent_input(
            Some("city=Moscow".to_owned()),
            Some(TaskAgentInput {
                text: Some("city=Berlin".to_owned()),
                variables: Vec::new(),
                attachments: Vec::new(),
                references: Vec::new(),
            }),
        )
        .expect_err("conflicting inputText and input.text should be rejected");
    }

    #[test]
    fn model_visible_task_input_rejects_paths_and_urls() {
        let local_file = TaskAgentInput {
            text: None,
            variables: Vec::new(),
            attachments: vec![pioneer_protocol::TaskAgentInputAttachment {
                kind: pioneer_protocol::TaskAgentInputAttachmentKind::File,
                name: Some("notes".to_owned()),
                path: Some("/private/project/notes.txt".to_owned()),
                url: None,
                artifact_id: None,
                version_id: None,
                mime_type: None,
            }],
            references: Vec::new(),
        };
        merge_task_agent_input(None, Some(local_file))
            .expect_err("model-visible Task input must reject a local file path");

        let external_url = TaskAgentInput {
            text: None,
            variables: Vec::new(),
            attachments: vec![pioneer_protocol::TaskAgentInputAttachment {
                kind: pioneer_protocol::TaskAgentInputAttachmentKind::Url,
                name: None,
                path: None,
                url: Some("https://example.test/private".to_owned()),
                artifact_id: None,
                version_id: None,
                mime_type: None,
            }],
            references: Vec::new(),
        };
        merge_task_agent_input(None, Some(external_url))
            .expect_err("model-visible Task input must reject an external URL");
    }

    #[test]
    fn model_visible_task_input_accepts_only_exact_artifact_handles() {
        let input = TaskAgentInput {
            text: Some("review the attached report".to_owned()),
            variables: Vec::new(),
            attachments: vec![pioneer_protocol::TaskAgentInputAttachment {
                kind: pioneer_protocol::TaskAgentInputAttachmentKind::Artifact,
                name: Some("report".to_owned()),
                path: None,
                url: None,
                artifact_id: Some("artifact_123456789012".to_owned()),
                version_id: Some("version_1234567890123".to_owned()),
                mime_type: Some("text/markdown".to_owned()),
            }],
            references: vec![pioneer_protocol::TaskAgentInputReference {
                kind: pioneer_protocol::TaskAgentInputReferenceKind::Artifact,
                id: "artifact_123456789012".to_owned(),
                version_id: Some("version_1234567890123".to_owned()),
                label: Some("source".to_owned()),
            }],
        };

        merge_task_agent_input(None, Some(input.clone()))
            .expect("exact authorized artifact handles should be accepted");

        let mut missing_version = input;
        missing_version.attachments[0].version_id = None;
        merge_task_agent_input(None, Some(missing_version))
            .expect_err("mutable artifact references without an exact version must be rejected");
    }

    #[test]
    fn model_task_policy_rejects_raw_filesystem_configuration() {
        let policy = pioneer_protocol::TaskAgentToolPolicy {
            allowed_tools: Vec::new(),
            denied_tools: Vec::new(),
            write_mode: pioneer_protocol::TaskAgentWriteMode::ReadOnly,
            allowed_paths: vec!["/private/project".to_owned()],
            network_access: false,
        };
        validate_model_task_tool_policy(Some(&policy))
            .expect_err("raw filesystem paths must not cross the model tool boundary");
    }

    #[test]
    fn model_visible_custom_context_uses_the_same_artifact_boundary() {
        let policy = TaskAgentContextPolicy {
            mode: pioneer_protocol::TaskAgentContextMode::Custom,
            max_turns: None,
            include_parent_summary: false,
            include_artifacts: false,
            custom_context: Some(pioneer_protocol::TaskAgentContext {
                text: None,
                variables: Vec::new(),
                attachments: vec![pioneer_protocol::TaskAgentInputAttachment {
                    kind: pioneer_protocol::TaskAgentInputAttachmentKind::File,
                    name: None,
                    path: Some("/private/project/context.txt".to_owned()),
                    url: None,
                    artifact_id: None,
                    version_id: None,
                    mime_type: None,
                }],
                references: Vec::new(),
            }),
        };

        validate_model_visible_context_policy(Some(&policy))
            .expect_err("custom context must not bypass the model-visible artifact boundary");
    }

    #[test]
    fn task_wait_decode_error_points_to_task_ids_not_task_id() {
        let error = decode_tool_args::<TaskWaitToolInput>(task_tool_invocation(
            TASK_WAIT_TOOL,
            json!({
                "taskId": "123456789012345678901",
                "timeoutMs": 1000
            }),
        ))
        .expect_err("taskId should be rejected in favor of taskIds");
        let message = error.to_string();
        assert!(message.contains("Use taskIds or runIds"), "{message}");
        assert!(message.contains("not a single taskId"), "{message}");
    }

    #[test]
    fn scheduled_task_create_requires_existing_prompt_fields() {
        let instructions = normalize_task_instructions(Vec::new(), true)
            .expect_err("scheduled task should require instructions");
        assert!(instructions.to_string().contains("`instructions`"));

        let output = normalize_task_output_instructions(None, true)
            .expect_err("scheduled task should require output instructions");
        assert!(output.to_string().contains("`outputInstructions`"));
    }

    #[test]
    fn scheduled_task_create_compiles_runtime_capability_guidance() {
        let instructions = normalize_task_instructions(
            vec![
                "Use an available weather or forecast capability for the requested city."
                    .to_owned(),
                "If forecast data is unavailable, report a clear failure.".to_owned(),
            ],
            true,
        )
        .expect("scheduled task instructions should normalize");
        let rendered = instructions.join("\n");
        assert!(rendered.contains("durable task"));
        assert!(rendered.contains("currently available tools, skills, MCP servers"));
        assert!(rendered.contains("unavailable at run time"));
        assert!(rendered.contains("weather or forecast capability"));
    }

    #[test]
    fn immediate_task_create_can_omit_instructions_for_concise_default() {
        let instructions = normalize_task_instructions(Vec::new(), false)
            .expect("immediate task should keep concise default");
        assert_eq!(instructions, vec!["Return a concise final result."]);
        let output = normalize_task_output_instructions(None, false)
            .expect("immediate task should not require output instructions");
        assert_eq!(output, None);
    }

    #[test]
    fn task_wait_rejects_missing_targets_and_truncated_ids() {
        let empty: TaskWaitToolInput =
            serde_json::from_value(json!({})).expect("empty wait input should decode");
        let error = empty
            .into_params()
            .expect_err("wait requires at least one id");
        assert!(error.to_string().contains("taskIds"));

        let truncated: TaskWaitToolInput = serde_json::from_value(json!({
            "taskIds": ["tas"]
        }))
        .expect("truncated id wait input should decode");
        let error = truncated
            .into_params()
            .expect_err("truncated task id should be rejected");
        assert!(error.to_string().contains("exactly 21 characters"));
    }

    #[test]
    fn task_list_owner_id_success_normalization_matrix() {
        for (owner_kind, input_owner, current_thread, expect_message, expected_owner) in [
            (
                Some(TaskOwnerKind::Thread),
                None,
                "thread_12345678901234",
                "current thread owner id should be filled",
                Some("thread_12345678901234"),
            ),
            (
                Some(TaskOwnerKind::Thread),
                Some("thread_explicit123456"),
                "thread_current1234567",
                "explicit thread owner id should be preserved",
                Some("thread_explicit123456"),
            ),
            (
                Some(TaskOwnerKind::Workspace),
                None,
                "thread_current1234567",
                "workspace owner without owner id should stay unscoped",
                None,
            ),
        ] {
            let owner_id = normalize_task_list_owner_id(
                owner_kind,
                input_owner.map(str::to_owned),
                current_thread,
            )
            .expect(expect_message);

            assert_eq!(owner_id.as_deref(), expected_owner, "{expect_message}");
        }
    }
}

pub(crate) fn linked_history(
    messages: Vec<pioneer_provider::ChatMessage>,
) -> serde_json::Result<Vec<serde_json::Value>> {
    // Only carry the selected conversation text and tool exchanges. Runtime
    // replay state, inline files and app-specific context stay at the source.
    messages
        .into_iter()
        .map(|mut message| {
            message
                .content_parts
                .retain(|p| matches!(p, pioneer_provider::MessageContentPart::Text { .. }));
            message.provenance = None;
            message.application_context = None;
            message.provider_replay_state = None;
            message.reasoning_content = None;
            serde_json::to_value(message)
        })
        .collect::<serde_json::Result<Vec<_>>>()
}
