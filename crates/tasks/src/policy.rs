use pioneer_protocol::{
    AgentPresentationSnapshot, TaskAttachmentMode, TaskCompletionBehavior, TaskDeliveryFormat,
    TaskDeliveryMode, TaskDeliveryPolicy, TaskDeliveryThreadTarget, TaskLifecyclePolicy,
    TaskOwnerKind, TaskParentTerminalAction, TaskRetryBackoffKind, TaskRetryPolicy,
    TaskTriggerKind,
};
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskRunConversationSnapshotSeed {
    pub conversation_thread_id: String,
    pub source_turn_id: Option<String>,
    pub history_json: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskExecutionAdmissionSeed {
    pub workspace_id: String,
    pub root_thread_id: String,
    pub initiating_principal_id: String,
    pub authorization_context_json: String,
    pub role_key: String,
    pub policy_fingerprint: String,
    pub execution_resources: pioneer_crud::ExecutionAdmissionQuotaPolicy,
    pub task_resources: pioneer_protocol::TaskResourceBudget,
}

impl TaskExecutionAdmissionSeed {
    pub fn for_task(
        self,
        task: &pioneer_protocol::Task,
        triggers: &[pioneer_protocol::TaskTrigger],
    ) -> crate::TaskRuntimeResult<pioneer_crud::NewTaskExecutionAdmission> {
        let seed = self;
        if seed.workspace_id != task.workspace_id {
            anyhow::bail!("Task execution admission belongs to another workspace");
        }
        let scheduled = triggers.iter().any(|trigger| {
            matches!(
                trigger.kind(),
                TaskTriggerKind::ScheduledAt | TaskTriggerKind::Interval | TaskTriggerKind::Cron
            ) || is_webhook_spec(&trigger.spec)
                || trigger.spec.subscription().is_some()
        });
        Ok(pioneer_crud::NewTaskExecutionAdmission {
            task_id: task.id.clone(),
            workspace_id: seed.workspace_id,
            root_thread_id: seed.root_thread_id,
            initiating_principal_id: seed.initiating_principal_id.clone(),
            authorization_context_json: seed.authorization_context_json,
            created_at: chrono::Utc::now().fixed_offset(),
            execution_lease: Some(pioneer_crud::NewExecutionAdmissionLease {
                id: format!("quota:task:{}", task.id),
                subject_kind: "task".to_owned(),
                subject_id: task.id.clone(),
                operation_class: if scheduled {
                    pioneer_crud::ExecutionAdmissionClass::ScheduledTask
                } else {
                    pioneer_crud::ExecutionAdmissionClass::QueuedTask
                },
                principal_id: seed.initiating_principal_id,
                role_key: seed.role_key,
                workspace_id: task.workspace_id.clone(),
                policy_fingerprint: seed.policy_fingerprint,
                policy: seed.execution_resources,
            }),
        })
    }
}

/// Immutable Agent authorization ceiling captured together with a resolved
/// Task launch.  The Tasks layer persists this opaque security snapshot; only
/// Gateway derives or revalidates its fingerprint against the role registry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskAgentAuthorizationGrantSeed {
    pub role_key: String,
    pub policy_generation: u64,
    pub allowed_actions: Vec<String>,
    pub fingerprint: String,
    pub child_launch_grant: pioneer_protocol::ChildAgentLaunchGrantSet,
}

#[derive(Debug, Clone, Default)]
pub struct TaskCreateContext {
    /// Constructed by the authenticated peer handler only. The service binds
    /// the generated Task ID before committing the origin with TaskCreated.
    pub linked_origin: Option<pioneer_crud::LinkedTaskOrigin>,
    pub native_context: Option<pioneer_protocol::NativeContextBudget>,
    pub codex_model_options: Option<pioneer_protocol::CodexTurnModelOptions>,
    pub native_summary: Option<pioneer_protocol::NativeSummaryContext>,
    /// Provisioned by Gateway before task creation; never contains the secret.
    pub webhook_secret_ref: Option<String>,
    /// Capture handoff until the atomic Task/root commit; no database capacity.
    pub conversation_frozen_hold: Option<Arc<pioneer_crud::FrozenReadHold>>,
    pub actor_id: Option<String>,
    /// When an already-running agent creates a Task, this immutable snapshot
    /// is copied from its execution-bound action binding. Human/System task
    /// creation leaves it absent.
    pub creator_presentation_snapshot: Option<AgentPresentationSnapshot>,
    /// Server-resolved occurrence destination. These fields are populated
    /// only by the execution-bound Agent action adapter after composite route
    /// authorization; model-facing Task params cannot set them.
    pub execution_destination_thread_id: Option<String>,
    pub execution_route_id: Option<String>,
    pub execution_route_receipt_json: Option<String>,
    pub execution_route_expires_at_millis: Option<i64>,
    /// Optional reverse route used solely for result delivery. The ingress
    /// route never becomes an outgoing bearer grant for the child execution.
    pub delivery_route_id: Option<String>,
    pub delivery_route_receipt_json: Option<String>,
    pub delivery_route_expires_at_millis: Option<i64>,
    /// Immutable lineage of the Agent execution that authored the Task. This
    /// is persisted for audit even when a scheduled occurrence
    /// must allocate a fresh execution/resource root.
    pub creator_work_graph_root_execution_id: Option<String>,
    /// Execution/resource root inherited by an immediate Agent Task. A
    /// scheduled occurrence leaves this absent and materializes its own root
    /// only when that occurrence is admitted.
    pub work_graph_root_execution_id: Option<String>,
    pub launch_selection: Option<pioneer_protocol::AgentLaunchSelection>,
    /// Exact server-resolved catalog facts captured with an agent-authored
    /// create/schedule action. They are persisted in the Task actor contract
    /// so an occurrence never re-resolves a different identity/profile after
    /// configuration changes or restart.
    pub resolved_launch_identity: Option<pioneer_protocol::AgentIdentityProjection>,
    pub resolved_launch_profile: Option<pioneer_protocol::AgentExecutionProfileProjection>,
    pub agent_authorization_grant: Option<TaskAgentAuthorizationGrantSeed>,
    pub conversation_snapshot: Option<TaskRunConversationSnapshotSeed>,
    pub execution_admission: Option<TaskExecutionAdmissionSeed>,
    /// Canonical agent domain action write-set supplied by the execution-bound
    /// Gateway adapter. Task Service never derives or edits this actor-bound
    /// receipt; CRUD commits it with the Task aggregate.
    pub agent_action_commit: Option<pioneer_crud::AgentCommitInput>,
}

#[derive(Debug, Clone)]
pub struct LinkedReview {
    pub address: pioneer_protocol::linked_tasks::TaskAddress,
    pub reviewer: AgentPresentationSnapshot,
}

#[derive(Debug, Clone, Default)]
pub struct TaskMutationContext {
    /// The authenticated source Gateway has checked this exact reviewer against
    /// the collaboration. May only be used for the corresponding incoming Task.
    pub linked_review: Option<LinkedReview>,
    pub actor_id: Option<String>,
    pub thread_id: Option<String>,
    pub turn_id: Option<String>,
    /// Gateway-validated authority used only when explicitly reopening a
    /// blocked Agent Task. Ordinary mutations and non-Agent Tasks leave this
    /// empty.
    pub execution_admission: Option<TaskExecutionAdmissionSeed>,
    pub agent_action_commit: Option<pioneer_crud::AgentCommitInput>,
}

impl TaskMutationContext {
    pub fn parent_agent(thread_id: impl Into<String>, turn_id: impl Into<String>) -> Self {
        Self {
            linked_review: None,
            actor_id: None,
            thread_id: Some(thread_id.into()),
            turn_id: Some(turn_id.into()),
            execution_admission: None,
            agent_action_commit: None,
        }
    }

    pub fn user(actor_id: impl Into<String>) -> Self {
        Self {
            linked_review: None,
            actor_id: Some(actor_id.into()),
            thread_id: None,
            turn_id: None,
            execution_admission: None,
            agent_action_commit: None,
        }
    }
}

pub type TaskWaitActivityObserver = Arc<dyn Fn() + Send + Sync>;

#[derive(Clone, Default)]
pub struct TaskWaitContext {
    pub actor_id: Option<String>,
    pub task_resource_budget: Option<pioneer_protocol::TaskResourceBudget>,
    /// Called only when durable Task state or a live execution heartbeat
    /// proves that an observed target is still making progress.
    pub confirmed_activity: Option<TaskWaitActivityObserver>,
}

impl std::fmt::Debug for TaskWaitContext {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TaskWaitContext")
            .field("actor_id", &self.actor_id)
            .field("task_resource_budget", &self.task_resource_budget)
            .field("confirmed_activity", &self.confirmed_activity.is_some())
            .finish()
    }
}

pub fn default_lifecycle_policy(
    trigger_kind: TaskTriggerKind,
    created_by_turn: bool,
) -> TaskLifecyclePolicy {
    let attached = trigger_kind == TaskTriggerKind::Immediate && created_by_turn;
    TaskLifecyclePolicy {
        attachment: if attached {
            TaskAttachmentMode::Attached
        } else {
            TaskAttachmentMode::Detached
        },
        on_parent_cancel: if attached {
            TaskParentTerminalAction::Cancel
        } else {
            TaskParentTerminalAction::KeepRunning
        },
        on_parent_failure: if attached {
            TaskParentTerminalAction::Cancel
        } else {
            TaskParentTerminalAction::KeepRunning
        },
        completion: if matches!(
            trigger_kind,
            TaskTriggerKind::Interval | TaskTriggerKind::Cron
        ) {
            TaskCompletionBehavior::KeepActiveForRecurring
        } else {
            TaskCompletionBehavior::CompleteOnTerminalRun
        },
    }
}

/// Future-run defaults apply to the provisionable webhook spec, not to every
/// reserved external source. Existing kind-only callers retain their defaults.
/// Linked tasks have a foreign creator. Do not infer attachment from the
/// absence of local parent FKs on the execution side.
pub fn valid_linked_lifecycle(params: &pioneer_protocol::TaskCreateParams) -> bool {
    params.executor_kind == pioneer_protocol::TaskExecutorKind::Agent
        && params.lifecycle_policy.as_ref().is_some_and(|policy| {
            policy.attachment == TaskAttachmentMode::Detached
                || (params.trigger.spec.kind() == TaskTriggerKind::Immediate
                    && *policy == default_lifecycle_policy(TaskTriggerKind::Immediate, true))
        })
}

pub fn default_lifecycle_policy_for_trigger(
    trigger: &pioneer_protocol::TaskTriggerSpec,
    created_by_turn: bool,
) -> TaskLifecyclePolicy {
    let mut policy = default_lifecycle_policy(trigger.kind(), created_by_turn);
    if is_webhook_spec(trigger) || trigger.subscription().is_some() {
        policy.completion = TaskCompletionBehavior::KeepActiveForRecurring;
    }
    policy
}

pub(crate) fn is_webhook_spec(spec: &pioneer_protocol::TaskTriggerSpec) -> bool {
    matches!(spec, pioneer_protocol::TaskTriggerSpec::External { source, event_type: None, filter: None } if source == "webhook")
}

pub fn default_delivery_policy_for_trigger(
    trigger: &pioneer_protocol::TaskTriggerSpec,
    attachment: TaskAttachmentMode,
    owner_kind: TaskOwnerKind,
    owner_id: Option<&str>,
    created_by_thread_id: Option<&str>,
) -> TaskDeliveryPolicy {
    default_delivery_policy_with_webhook(
        trigger.kind(),
        is_webhook_spec(trigger) || trigger.subscription().is_some(),
        attachment,
        owner_kind,
        owner_id,
        created_by_thread_id,
    )
}

pub fn default_delivery_policy(
    trigger_kind: TaskTriggerKind,
    attachment: TaskAttachmentMode,
    owner_kind: TaskOwnerKind,
    owner_id: Option<&str>,
    created_by_thread_id: Option<&str>,
) -> TaskDeliveryPolicy {
    default_delivery_policy_with_webhook(
        trigger_kind,
        false,
        attachment,
        owner_kind,
        owner_id,
        created_by_thread_id,
    )
}

fn default_delivery_policy_with_webhook(
    trigger_kind: TaskTriggerKind,
    webhook: bool,
    attachment: TaskAttachmentMode,
    owner_kind: TaskOwnerKind,
    owner_id: Option<&str>,
    created_by_thread_id: Option<&str>,
) -> TaskDeliveryPolicy {
    let has_thread_target =
        owner_kind == TaskOwnerKind::Thread && owner_id.is_some() || created_by_thread_id.is_some();
    let is_scheduled = webhook
        || matches!(
            trigger_kind,
            TaskTriggerKind::ScheduledAt | TaskTriggerKind::Interval | TaskTriggerKind::Cron
        );
    let is_immediate_detached =
        trigger_kind == TaskTriggerKind::Immediate && attachment == TaskAttachmentMode::Detached;
    TaskDeliveryPolicy {
        mode: if (is_scheduled || is_immediate_detached) && has_thread_target {
            TaskDeliveryMode::Thread
        } else {
            TaskDeliveryMode::None
        },
        thread_target: ((is_scheduled || is_immediate_detached) && has_thread_target)
            .then_some(TaskDeliveryThreadTarget::OriginThread),
        thread_id: ((is_scheduled || is_immediate_detached) && has_thread_target)
            .then(|| {
                created_by_thread_id.map(str::to_owned).or_else(|| {
                    (owner_kind == TaskOwnerKind::Thread)
                        .then(|| owner_id.map(str::to_owned))
                        .flatten()
                })
            })
            .flatten(),
        webhook_url: None,
        include_result: true,
        format: TaskDeliveryFormat::Summary,
    }
}

pub fn default_retry_policy() -> TaskRetryPolicy {
    TaskRetryPolicy {
        max_attempts: 1,
        backoff: TaskRetryBackoffKind::None,
        initial_delay_seconds: None,
        max_delay_seconds: None,
        retry_on: Vec::new(),
    }
}
