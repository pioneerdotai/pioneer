use crate::{TurnStartParams, constants::events};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TaskResourceBudget {
    pub profile_version: u32,
    pub max_page_items: usize,
    pub max_page_bytes: usize,
    pub max_tree_nodes: usize,
    pub max_event_page_items: usize,
    pub max_wait_targets: usize,
    pub max_wait_duration_ms: u64,
    pub max_concurrent_waits: usize,
}

impl Default for TaskResourceBudget {
    fn default() -> Self {
        Self {
            profile_version: 5,
            max_page_items: 100,
            max_page_bytes: 1024 * 1024,
            max_tree_nodes: 128,
            max_event_page_items: 200,
            max_wait_targets: 64,
            max_wait_duration_ms: 60 * 60 * 1_000,
            max_concurrent_waits: 4,
        }
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum TaskValue {
    Null,
    Bool(bool),
    Integer(i64),
    Number(f64),
    String(String),
    List(Vec<TaskValue>),
    Object(BTreeMap<String, TaskValue>),
}

impl Default for TaskValue {
    fn default() -> Self {
        Self::Null
    }
}

impl From<bool> for TaskValue {
    fn from(value: bool) -> Self {
        Self::Bool(value)
    }
}

impl From<i64> for TaskValue {
    fn from(value: i64) -> Self {
        Self::Integer(value)
    }
}

impl From<f64> for TaskValue {
    fn from(value: f64) -> Self {
        Self::Number(value)
    }
}

impl From<String> for TaskValue {
    fn from(value: String) -> Self {
        Self::String(value)
    }
}

impl From<&str> for TaskValue {
    fn from(value: &str) -> Self {
        Self::String(value.to_owned())
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    Draft,
    Scheduled,
    Queued,
    Running,
    Waiting,
    WaitingReview,
    Completed,
    Failed,
    Blocked,
    Cancelled,
}

impl TaskStatus {
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Failed | Self::Blocked | Self::Cancelled
        )
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskTriggerKind {
    Immediate,
    ScheduledAt,
    Interval,
    Cron,
    Manual,
    External,
    Dependency,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskTriggerStatus {
    Active,
    Paused,
    Exhausted,
    Cancelled,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskManualActor {
    Owner,
    WorkspaceMember,
    System,
    Any,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskDependencyTriggerMode {
    AllSucceeded,
    AnySucceeded,
    AllTerminal,
    TaskEvents,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskTriggerCatchUpMode {
    RunOnceForLatestMissed,
    SkipMissed,
    RunAllMissed,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskTriggerCatchUpPolicy {
    pub mode: TaskTriggerCatchUpMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_count: Option<u32>,
}

impl TaskTriggerCatchUpPolicy {
    pub const fn run_once_for_latest_missed() -> Self {
        Self {
            mode: TaskTriggerCatchUpMode::RunOnceForLatestMissed,
            max_count: None,
        }
    }

    pub const fn skip_missed() -> Self {
        Self {
            mode: TaskTriggerCatchUpMode::SkipMissed,
            max_count: None,
        }
    }

    pub const fn run_all_missed(max_count: u32) -> Self {
        Self {
            mode: TaskTriggerCatchUpMode::RunAllMissed,
            max_count: Some(max_count),
        }
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskRescheduleReason {
    Unknown,
    UserRequested,
    TriggerFired,
    MissedFireSkipped,
    RunTerminalStatusRefresh,
    TaskCancelled,
}

impl Default for TaskRescheduleReason {
    fn default() -> Self {
        Self::Unknown
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskDependencyTriggerPolicy {
    pub mode: TaskDependencyTriggerMode,
    #[serde(default)]
    pub depends_on_task_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub events: Vec<TaskSubscriptionEvent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<TaskSubscriptionSchedule>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum TaskSubscriptionEvent {
    ReviewRequired,
    RunSucceeded,
    RunFailed,
    RunBlocked,
    RunCancelled,
}

impl TaskDependencyTriggerPolicy {
    pub fn source_events(&self) -> &[TaskSubscriptionEvent] {
        use TaskSubscriptionEvent::*;
        match self.mode {
            TaskDependencyTriggerMode::TaskEvents => &self.events,
            TaskDependencyTriggerMode::AllSucceeded | TaskDependencyTriggerMode::AnySucceeded => {
                &[RunSucceeded]
            }
            TaskDependencyTriggerMode::AllTerminal => {
                &[RunSucceeded, RunFailed, RunBlocked, RunCancelled]
            }
        }
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum TaskSubscriptionSchedule {
    Interval {
        interval_seconds: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        interval_anchor_at: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        catch_up_policy: Option<TaskTriggerCatchUpPolicy>,
    },
    Cron {
        cron_expr: String,
        timezone: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        catch_up_policy: Option<TaskTriggerCatchUpPolicy>,
    },
}

impl From<&TaskSubscriptionSchedule> for TaskTriggerSpec {
    fn from(schedule: &TaskSubscriptionSchedule) -> Self {
        match schedule {
            TaskSubscriptionSchedule::Interval {
                interval_seconds,
                interval_anchor_at,
                catch_up_policy,
            } => Self::Interval {
                interval_seconds: *interval_seconds,
                interval_anchor_at: *interval_anchor_at,
                catch_up_policy: *catch_up_policy,
            },
            TaskSubscriptionSchedule::Cron {
                cron_expr,
                timezone,
                catch_up_policy,
            } => Self::Cron {
                cron_expr: cron_expr.clone(),
                timezone: timezone.clone(),
                catch_up_policy: *catch_up_policy,
            },
        }
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskSubscriptionSource {
    pub task_id: String,
    pub run_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_id: Option<String>,
    pub event: TaskSubscriptionEvent,
    pub event_id: String,
}

impl TaskSubscriptionSource {
    pub fn occurrence_key(&self) -> String {
        format!("task_event:{}", self.event_id)
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskExternalTriggerFilter {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expression: Option<String>,
    #[serde(default)]
    pub fields: BTreeMap<String, TaskValue>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TaskTriggerSpec {
    Immediate,
    ScheduledAt {
        scheduled_at: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timezone: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        catch_up_policy: Option<TaskTriggerCatchUpPolicy>,
    },
    Interval {
        interval_seconds: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        interval_anchor_at: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        catch_up_policy: Option<TaskTriggerCatchUpPolicy>,
    },
    Cron {
        cron_expr: String,
        timezone: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        catch_up_policy: Option<TaskTriggerCatchUpPolicy>,
    },
    Manual {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        allowed_actor: Option<TaskManualActor>,
    },
    External {
        source: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        event_type: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<TaskExternalTriggerFilter>,
    },
    Dependency {
        policy: TaskDependencyTriggerPolicy,
    },
}

impl TaskTriggerSpec {
    /// Includes one-shot dependencies as well as recurring task-event subscriptions.
    pub fn dependency(&self) -> Option<&TaskDependencyTriggerPolicy> {
        match self {
            Self::Dependency { policy } if !policy.depends_on_task_ids.is_empty() => Some(policy),
            _ => None,
        }
    }

    pub fn subscription(&self) -> Option<&TaskDependencyTriggerPolicy> {
        match self {
            Self::Dependency { policy } if policy.mode == TaskDependencyTriggerMode::TaskEvents => {
                Some(policy)
            }
            _ => None,
        }
    }

    pub fn is_recurring(&self) -> bool {
        matches!(self, Self::Interval { .. } | Self::Cron { .. }) || self.subscription().is_some()
    }

    pub fn kind(&self) -> TaskTriggerKind {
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
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskExecutorKind {
    Agent,
    Tool,
    Workflow,
    Webhook,
    System,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskRunStatus {
    Queued,
    Starting,
    Running,
    Waiting,
    WaitingReview,
    Succeeded,
    Failed,
    Blocked,
    Cancelled,
    TimedOut,
}

impl TaskRunStatus {
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::Blocked | Self::Cancelled | Self::TimedOut
        )
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskRunExecutionStatus {
    Reserved,
    Starting,
    Running,
    WaitingReview,
    Succeeded,
    Failed,
    Blocked,
    Cancelled,
    TimedOut,
}

impl TaskRunExecutionStatus {
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::Blocked | Self::Cancelled | Self::TimedOut
        )
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskRunThreadBindingKind {
    PrimaryExecutor,
    Reviewer,
    Recovery,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskRunTurnKind {
    Initial,
    Revision,
    Recovery,
    Review,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskRunTurnStatus {
    InProgress,
    CandidateCreated,
    ReviewRecorded,
    Failed,
    Blocked,
    Interrupted,
    Cancelled,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskResultCandidateStatus {
    PendingReview,
    Accepted,
    Rejected,
    Superseded,
    ExtractionFailed,
    Cancelled,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskResultReviewerKind {
    RuntimeAuto,
    ParentAgent,
    ReviewAgent,
    User,
    System,
}

/// Exact actor recorded on a review event. The reviewer kind remains the
/// coarse presentation/classification value; this reference is the durable
/// identity used for authorization and audit.
#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case", tag = "kind", content = "id")]
pub enum TaskResultReviewerRef {
    Principal(crate::PrincipalId),
    AgentExecution(crate::AgentExecutionId),
    /// The reviewer's execution lives on the originating Gateway. Keep its
    /// immutable presentation for revision turns, including after recovery.
    LinkedAgentExecution(Box<crate::AgentPresentationSnapshot>),
    RuntimePolicy,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskResultReviewEventKind {
    Advisory,
    Decision,
    Override,
    SystemAuto,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskResultReviewDecision {
    Accept,
    RequestChanges,
    Reject,
    Abstain,
    Cancel,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskAgentReviewMode {
    None,
    ParentAgent,
    ParentAgentWithReviewers,
    UserApproval,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskResultReviewResolutionStrategy {
    ParentFinal,
    UserFinal,
    RequireAllRequiredReviewersThenParent,
    QuorumThenParent,
    AnyRequiredReviewerCanRequestChanges,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskResultReviewerSpec {
    pub reviewer_kind: TaskResultReviewerKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_nickname: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_role: Option<String>,
    pub required: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub weight: Option<f64>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskAgentReviewPolicy {
    pub mode: TaskAgentReviewMode,
    /// Configured cap for new occurrences. Unlimited uses u32::MAX for older clients.
    pub max_revision_rounds: u32,
    /// True when the configured cap is unlimited. A run override takes precedence.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unlimited_revision_rounds: bool,
    /// Server-owned override for this occurrence only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_revision_budget: Option<TaskRevisionBudget>,
    pub require_explicit_acceptance: bool,
    /// Mandatory-review marker: never resolve this policy through the legacy review timeout. Legacy records default to false.
    #[serde(default)]
    pub disable_timeout_acceptance: bool,
    #[serde(default)]
    pub reviewers: Vec<TaskResultReviewerSpec>,
    pub resolution_strategy: TaskResultReviewResolutionStrategy,
}

impl TaskAgentReviewPolicy {
    pub fn parent_agent_default(max_revision_rounds: u32) -> Self {
        Self::parent_agent_with_revision_limit(Some(max_revision_rounds))
    }

    pub fn parent_agent_with_revision_limit(max_revision_rounds: Option<u32>) -> Self {
        Self {
            mode: TaskAgentReviewMode::ParentAgent,
            max_revision_rounds: max_revision_rounds.unwrap_or(u32::MAX),
            unlimited_revision_rounds: max_revision_rounds.is_none(),
            run_revision_budget: None,
            require_explicit_acceptance: true,
            disable_timeout_acceptance: false,
            reviewers: Vec::new(),
            resolution_strategy: TaskResultReviewResolutionStrategy::ParentFinal,
        }
    }

    pub const fn is_enabled(&self) -> bool {
        !matches!(self.mode, TaskAgentReviewMode::None)
    }

    pub fn configured_max_revision_rounds(&self) -> Option<u32> {
        (!self.unlimited_revision_rounds).then_some(self.max_revision_rounds)
    }

    pub fn set_configured_max_revision_rounds(&mut self, max_revision_rounds: Option<u32>) {
        self.max_revision_rounds = max_revision_rounds.unwrap_or(u32::MAX);
        self.unlimited_revision_rounds = max_revision_rounds.is_none();
    }

    pub fn effective_max_revision_rounds(&self) -> Option<u32> {
        self.run_revision_budget.as_ref().map_or_else(
            || self.configured_max_revision_rounds(),
            |budget| budget.max_revision_rounds,
        )
    }

    pub fn allows_revision_after(&self, round: u32) -> bool {
        round < u32::MAX
            && self
                .effective_max_revision_rounds()
                .is_none_or(|max| round < max)
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TaskRevisionBudget {
    /// Required. A non-negative integer sets the cap. Null removes the cap.
    #[serde(deserialize_with = "deserialize_revision_limit")]
    #[schemars(schema_with = "explicit_revision_limit_schema")]
    pub max_revision_rounds: Option<u32>,
}

fn explicit_revision_limit_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
    generator.subschema_for::<Option<u32>>()
}

fn deserialize_revision_limit<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<u32>, D::Error> {
    Option::deserialize(deserializer)
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TaskRunRevisionBudgetPatch {
    pub run_id: String,
    pub budget: TaskRevisionBudget,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskOwnerKind {
    User,
    Thread,
    Workspace,
    System,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum TaskAttachmentMode {
    #[default]
    Attached,
    Detached,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskParentTerminalAction {
    Cancel,
    Detach,
    KeepRunning,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskCompletionBehavior {
    CompleteOnTerminalRun,
    KeepActiveForRecurring,
    Manual,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskLifecyclePolicy {
    pub attachment: TaskAttachmentMode,
    pub on_parent_cancel: TaskParentTerminalAction,
    pub on_parent_failure: TaskParentTerminalAction,
    pub completion: TaskCompletionBehavior,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskDeliveryMode {
    LinkedGateway,
    None,
    Thread,
    UserNotification,
    Webhook,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
/// Semantic thread target resolved and persisted by Gateway.
pub enum TaskDeliveryThreadTarget {
    OriginThread,
    CurrentThread,
    CollaborationRoot,
    ExactThread,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskDeliveryFormat {
    Summary,
    FullResult,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskDeliveryPolicy {
    pub mode: TaskDeliveryMode,
    /// Required for `Thread` delivery. Gateway resolves semantic targets to a
    /// canonical `thread_id` before persisting the Task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_target: Option<TaskDeliveryThreadTarget>,
    /// Canonical target persisted by Gateway. Callers provide this only for
    /// `ExactThread`; for semantic targets it is server-owned output.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub webhook_url: Option<String>,
    pub include_result: bool,
    pub format: TaskDeliveryFormat,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskDeliveryStatus {
    Pending,
    Delivering,
    Delivered,
    Failed,
    Cancelled,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskDeliveryAttemptStatus {
    Started,
    Delivered,
    Failed,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskDelivery {
    pub id: String,
    pub workspace_id: String,
    pub task_id: String,
    pub run_id: String,
    pub delivery_key: String,
    pub mode: TaskDeliveryMode,
    /// Immutable semantic target captured when a thread delivery is created.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_target: Option<TaskDeliveryThreadTarget>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_user_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub webhook_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub webhook_url_fingerprint: Option<String>,
    pub status: TaskDeliveryStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_attempt_at: Option<i64>,
    pub attempt_count: u32,
    pub max_attempts: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_snapshot: Option<TaskResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_snapshot: Option<TaskError>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivered_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivered_notification_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivered_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskDeliveryAttempt {
    pub id: String,
    pub delivery_id: String,
    pub attempt_number: u32,
    pub status: TaskDeliveryAttemptStatus,
    pub started_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http_status: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_fingerprint: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskRetryBackoffKind {
    None,
    Fixed,
    Exponential,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskErrorClass {
    Cancelled,
    Timeout,
    Provider,
    Tool,
    Validation,
    Dependency,
    Policy,
    Internal,
    Unknown,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskRetryPolicy {
    pub max_attempts: u32,
    pub backoff: TaskRetryBackoffKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_delay_seconds: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_delay_seconds: Option<i64>,
    #[serde(default)]
    pub retry_on: Vec<TaskErrorClass>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskTimeoutPolicy {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_timeout_seconds: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_timeout_seconds: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub heartbeat_timeout_seconds: Option<i64>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskConcurrencyConflictPolicy {
    Queue,
    Reject,
    CancelExisting,
    Allow,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskConcurrencyPolicy {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    pub max_parallel_runs: u32,
    pub on_conflict: TaskConcurrencyConflictPolicy,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskCancelScope {
    TaskOnly,
    AttachedSubtree,
    FullSubtree,
}

impl Default for TaskCancelScope {
    fn default() -> Self {
        Self::AttachedSubtree
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskWriteLockScopeKind {
    Workspace,
    Path,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskWriteLockStatus {
    Pending,
    Acquired,
    Released,
    Expired,
    Cancelled,
    Blocked,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskWriteLock {
    pub id: String,
    pub workspace_id: String,
    pub task_id: String,
    pub run_id: String,
    pub scope_kind: TaskWriteLockScopeKind,
    pub scope_path: String,
    pub status: TaskWriteLockStatus,
    pub acquired_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub released_at: Option<i64>,
    pub conflict_policy: TaskConcurrencyConflictPolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskWriteLockConflict {
    pub lock_id: String,
    pub task_id: String,
    pub run_id: String,
    pub scope_kind: TaskWriteLockScopeKind,
    pub scope_path: String,
}

pub const TASK_COMPOSER_WORK_VERSION: u32 = 1;
const TASK_DELIVERY_RESULT_ITEM_ID_PREFIX: &str = "task_delivery_result_";

pub fn task_delivery_result_item_id(delivery_id: &str) -> String {
    format!("{TASK_DELIVERY_RESULT_ITEM_ID_PREFIX}{delivery_id}")
}

pub fn task_delivery_id_from_result_item_id(item_id: &str) -> Option<&str> {
    let delivery_id = item_id.strip_prefix(TASK_DELIVERY_RESULT_ITEM_ID_PREFIX)?;
    (!delivery_id.is_empty()
        && delivery_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-')))
    .then_some(delivery_id)
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskComposerWork {
    pub version: u32,
    pub launch: TurnStartParams,
}

impl TaskComposerWork {
    pub fn v1(launch: TurnStartParams) -> Self {
        Self {
            version: TASK_COMPOSER_WORK_VERSION,
            launch,
        }
    }

    pub fn rebound_launch(
        &self,
        thread_id: impl Into<String>,
        turn_id: impl Into<String>,
    ) -> TurnStartParams {
        let mut launch = self.launch.clone();
        launch.thread_id = thread_id.into();
        launch.turn_id = turn_id.into();
        launch
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub struct TaskMetadata {
    /// Server-owned durable decision to stop future runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finish_request: Option<TaskFinishRequest>,
    #[serde(default)]
    pub labels: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<TaskValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub composer_work: Option<TaskComposerWork>,
}

/// A user-directed final soft stop; this is not evidence that the goal succeeded.
#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskFinishRequest {
    pub requested_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Earliest admitted run whose real outcome contributes to the final state.
    pub first_run_number: i64,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskArtifact {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<TaskValue>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<TaskValue>,
    #[serde(default)]
    pub artifacts: Vec<TaskArtifact>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_by_run_id: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskError {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovery_diagnostic: Option<crate::RecoveryDiagnostic>,
    pub code: String,
    pub message: String,
    pub class: TaskErrorClass,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<TaskValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failed_run_id: Option<String>,
}

impl TaskError {
    pub fn is_revision_retry_pending(&self) -> bool {
        self.code == TASK_REVISION_RETRY_PENDING
    }

    pub fn recovery_public_message(&self) -> Option<String> {
        self.recovery_diagnostic
            .as_ref()
            .filter(|value| value.stop_reason.is_some())
            .map(crate::RecoveryDiagnostic::public_message)
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Task {
    pub id: String,
    pub workspace_id: String,
    pub owner_kind: TaskOwnerKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by_thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_task_id: Option<String>,
    pub executor_kind: TaskExecutorKind,
    pub status: TaskStatus,
    pub title: String,
    pub goal: String,
    pub priority: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle_policy: Option<TaskLifecyclePolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_policy: Option<TaskDeliveryPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_policy: Option<TaskRetryPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_policy: Option<TaskTimeoutPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency_policy: Option<TaskConcurrencyPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<TaskMetadata>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<TaskResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<TaskError>,
    pub revision: i64,
    pub created_at: i64,
    pub updated_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<i64>,
}

impl Task {
    /// Logical task status while a blocked revision waits for another attempt.
    pub fn effective_status(&self) -> TaskStatus {
        if self.status == TaskStatus::Blocked
            && self.finish_request().is_none()
            && self
                .error
                .as_ref()
                .is_some_and(TaskError::is_revision_retry_pending)
        {
            TaskStatus::Waiting
        } else {
            self.status
        }
    }

    pub fn finish_request(&self) -> Option<&TaskFinishRequest> {
        self.metadata.as_ref()?.finish_request.as_ref()
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskTrigger {
    /// Opaque keystore reference; the bearer secret is never persisted here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub webhook_secret_ref: Option<String>,
    pub id: String,
    pub task_id: String,
    pub status: TaskTriggerStatus,
    pub spec: TaskTriggerSpec,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_fire_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_fire_at: Option<i64>,
    pub created_at: i64,
    pub updated_at: i64,
}

impl TaskTrigger {
    pub fn kind(&self) -> TaskTriggerKind {
        self.spec.kind()
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskAgentInputVariable {
    pub name: String,
    pub value: TaskValue,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskAgentInputAttachmentKind {
    File,
    Artifact,
    Url,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskAgentInputAttachment {
    pub kind: TaskAgentInputAttachmentKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskAgentInputReferenceKind {
    Thread,
    Turn,
    Task,
    TaskRun,
    Artifact,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskAgentInputReference {
    pub kind: TaskAgentInputReferenceKind,
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskAgentInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(default)]
    pub variables: Vec<TaskAgentInputVariable>,
    #[serde(default)]
    pub attachments: Vec<TaskAgentInputAttachment>,
    #[serde(default)]
    pub references: Vec<TaskAgentInputReference>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskAgentPrompt {
    pub goal: String,
    #[serde(default)]
    pub instructions: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<TaskAgentInput>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_instructions: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskAgentContextMode {
    InheritParent,
    LastNTurns,
    SummaryOnly,
    Empty,
    Custom,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskAgentContext {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(default)]
    pub variables: Vec<TaskAgentInputVariable>,
    #[serde(default)]
    pub attachments: Vec<TaskAgentInputAttachment>,
    #[serde(default)]
    pub references: Vec<TaskAgentInputReference>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskAgentContextPolicy {
    pub mode: TaskAgentContextMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_turns: Option<u32>,
    pub include_parent_summary: bool,
    pub include_artifacts: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custom_context: Option<TaskAgentContext>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskAgentWriteMode {
    ReadOnly,
    WorkspaceWrite,
    ScopedWrite,
    FullAccess,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskAgentToolPolicy {
    #[serde(default)]
    pub allowed_tools: Vec<String>,
    #[serde(default)]
    pub denied_tools: Vec<String>,
    pub write_mode: TaskAgentWriteMode,
    #[serde(default)]
    pub allowed_paths: Vec<String>,
    pub network_access: bool,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskAgentSecurityCap {
    pub max_permission_profile: crate::TurnPermissionProfileCap,
    /// Distinguishes a restricted cap with zero roots from an unrestricted
    /// cap, whose bounded-root list is also empty. Legacy records omit this
    /// field and are interpreted conservatively by the Gateway.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_filesystem_kind: Option<crate::TurnFilesystemSandboxKind>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub max_filesystem_entries: Vec<crate::TurnFilesystemSandboxEntry>,
    pub max_network_policy: crate::TurnNetworkPolicySnapshot,
    pub max_sandbox_mode: crate::TurnSandboxMode,
    pub max_process_policy: crate::TurnProcessPolicySnapshot,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskAgentResultFormat {
    Text,
    Markdown,
    Json,
    Artifact,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskSchema {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub schema: TaskValue,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskAgentResultContract {
    pub format: TaskAgentResultFormat,
    pub required: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<TaskSchema>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum TaskRunInputEncoding {
    Utf8,
    Base64,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskRunTriggerInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_event: Option<TaskSubscriptionSource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scheduled_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    pub encoding: TaskRunInputEncoding,
    pub body: String,
}

impl std::fmt::Debug for TaskRunTriggerInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TaskRunTriggerInput([redacted])")
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskRun {
    /// External data accepted for this occurrence, preserved across retries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger_input: Option<TaskRunTriggerInput>,
    pub id: String,
    pub task_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_run_id: Option<String>,
    pub run_group_id: String,
    pub attempt_number: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_of_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ready_at: Option<i64>,
    pub run_number: i64,
    pub status: TaskRunStatus,
    pub executor_kind: TaskExecutorKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub heartbeat_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub locked_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lock_expires_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<TaskResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<TaskError>,
    pub created_at: i64,
    pub updated_at: i64,
}

impl TaskRun {
    /// A blocked physical attempt can still have a pending logical retry.
    pub fn effective_status(&self, task: &Task) -> TaskRunStatus {
        if self.status == TaskRunStatus::Blocked
            && task.finish_request().is_none()
            && self
                .error
                .as_ref()
                .is_some_and(TaskError::is_revision_retry_pending)
        {
            TaskRunStatus::Waiting
        } else {
            self.status
        }
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskRunExecution {
    pub id: String,
    pub task_id: String,
    pub task_run_id: String,
    pub executor_kind: TaskExecutorKind,
    pub status: TaskRunExecutionStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_until: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub heartbeat_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<TaskResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<TaskError>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskRunThreadBinding {
    pub id: String,
    pub task_id: String,
    pub run_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_id: Option<String>,
    pub thread_id: String,
    pub binding_kind: TaskRunThreadBindingKind,
    pub created_at: i64,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskThreadLineage {
    pub child_thread_id: String,
    pub parent_thread_id: String,
    pub root_thread_id: String,
    pub depth: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by_thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by_turn_id: Option<String>,
    pub created_at: i64,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskRunTurn {
    pub id: String,
    pub task_id: String,
    pub run_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_id: Option<String>,
    pub thread_id: String,
    pub turn_id: String,
    pub kind: TaskRunTurnKind,
    pub round: u32,
    pub sequence: u32,
    pub status: TaskRunTurnStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reviews_candidate_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_by_candidate_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_by_review_event_id: Option<String>,
    pub created_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<i64>,
}

/// Automatic fresh executions allowed after one logical revision is blocked.
pub const TASK_REVISION_AUTOMATIC_RETRIES: u32 = 3;
pub const TASK_REVISION_RETRY_PENDING: &str = "task_revision_retry_pending";
pub const TASK_REVISION_RETRY_REQUIRED: &str = "task_revision_retry_required";
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskRevisionRetryBlocker {
    NewerRun,
    MissingBinding,
    MissingRevisionTurn,
    BindingScopeChanged,
    NativeExecutionRecorded,
    MissingExecutionOwner,
    MissingRecoveryJob,
    MissingTaskAdmission,
    TaskClosed,
}

impl TaskRevisionRetryBlocker {
    pub const fn code(self) -> &'static str {
        match self {
            Self::NewerRun => "task_revision_superseded",
            Self::MissingBinding => "task_revision_missing_cli_binding",
            Self::MissingRevisionTurn => "task_revision_missing_blocked_turn",
            Self::BindingScopeChanged => "task_revision_cli_scope_changed",
            Self::NativeExecutionRecorded => "task_revision_native_execution_recorded",
            Self::MissingExecutionOwner => "task_revision_missing_execution_owner",
            Self::MissingRecoveryJob => "task_revision_missing_recovery_job",
            Self::MissingTaskAdmission => "task_revision_missing_task_admission",
            Self::TaskClosed => "task_revision_task_closed",
        }
    }

    pub const fn message(self) -> &'static str {
        match self {
            Self::NewerRun => {
                "A newer run superseded this blocked revision. Its execution cannot be restarted."
            }
            Self::MissingBinding => {
                "The previous CLI binding is missing. Pioneer cannot confirm a safe restart."
            }
            Self::MissingRevisionTurn => {
                "The previous blocked CLI turn cannot be verified. Pioneer cannot confirm a safe restart."
            }
            Self::BindingScopeChanged => {
                "The previous CLI binding belongs to a different execution scope."
            }
            Self::NativeExecutionRecorded => {
                "The previous CLI binding records native execution or MCP activation. Pioneer cannot confirm a safe fresh restart."
            }
            Self::MissingExecutionOwner => {
                "The previous CLI or Task execution owner cannot be verified."
            }
            Self::MissingRecoveryJob => {
                "The blocked CLI recovery job is missing. Pioneer cannot confirm a safe restart."
            }
            Self::MissingTaskAdmission => {
                "The original Task execution authorization cannot be verified."
            }
            Self::TaskClosed => "The task is closed or has a permanent stop request.",
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        [
            Self::NewerRun,
            Self::MissingBinding,
            Self::MissingRevisionTurn,
            Self::BindingScopeChanged,
            Self::NativeExecutionRecorded,
            Self::MissingExecutionOwner,
            Self::MissingRecoveryJob,
            Self::MissingTaskAdmission,
            Self::TaskClosed,
        ]
        .into_iter()
        .find(|blocker| blocker.code() == code)
    }

    pub fn apply(self, error: &mut TaskError) {
        error.code = self.code().to_owned();
        error.message = self.message().to_owned();
        error.class = TaskErrorClass::Internal;
        error.recovery_diagnostic = None;
    }
}

impl std::fmt::Display for TaskRevisionRetryBlocker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.message())
    }
}

impl std::error::Error for TaskRevisionRetryBlocker {}

pub const CLI_MCP_ACTIVATION_CONTRACT_MISSING: &str =
    "CLI recovery has frozen MCP tools but no activated MCP session contract";

/// Exact persisted legacy message emitted by CLI recovery. Other invalid
/// bindings (including tool drift and authorization failures) stay blocked.
pub fn is_missing_cli_mcp_activation_block(reason: &str) -> bool {
    reason.strip_prefix(
        "CLI runtime recovery is blocked: frozen CLI runtime MCP projection is invalid: ",
    ) == Some(CLI_MCP_ACTIVATION_CONTRACT_MISSING)
}

impl TaskRunTurn {
    /// The link ID stays fixed for the entire review round. Each fresh
    /// execution has its own conversation Turn and frozen runtime contract.
    pub fn revision_execution_retry(&self, turn_id: &str) -> Option<u32> {
        if self.kind != TaskRunTurnKind::Revision {
            return None;
        }
        let initial = self.id.strip_prefix("trt_")?;
        if turn_id == initial {
            return Some(0);
        }
        parse_revision_retry(turn_id, initial).map(|(attempt, _)| attempt)
    }

    pub fn is_retried_revision_execution(&self) -> bool {
        self.revision_execution_retry(&self.turn_id)
            .is_some_and(|retry| retry > 0)
    }

    pub fn is_manual_revision_retry(&self) -> bool {
        self.kind == TaskRunTurnKind::Revision
            && self.id.strip_prefix("trt_").is_some_and(|initial| {
                parse_revision_retry(&self.turn_id, initial)
                    .is_some_and(|(_, automatic)| !automatic)
            })
    }

    pub fn revision_retry_turn_id(&self, retry: u32, automatic: bool) -> Option<String> {
        self.revision_execution_retry(&self.turn_id)?;
        let initial = self.id.strip_prefix("trt_")?;
        (retry > 0).then(|| stable_revision_retry_turn_id(initial, retry, automatic))
    }
}

fn stable_revision_retry_turn_id(initial: &str, retry: u32, automatic: bool) -> String {
    let mode = if automatic { 'a' } else { 'm' };
    let prefix = format!("rr1_{mode}_{retry:08x}_");
    crate::stable_derived_id(&prefix, &[initial])
}

fn parse_revision_retry(turn_id: &str, initial: &str) -> Option<(u32, bool)> {
    if let Some(rest) = turn_id.strip_prefix("rr1_") {
        let (mode, rest) = rest.split_once('_')?;
        let automatic = match mode {
            "a" => true,
            "m" => false,
            _ => return None,
        };
        let (attempt, _) = rest.split_once('_')?;
        let attempt = u32::from_str_radix(attempt, 16).ok()?;
        return (attempt > 0
            && stable_revision_retry_turn_id(initial, attempt, automatic) == turn_id)
            .then_some((attempt, automatic));
    }

    // Older retry IDs carry the original conversation Turn ID verbatim.
    let (rest, automatic) = if let Some(rest) = turn_id.strip_prefix("revision_retry_") {
        (rest, true)
    } else {
        (turn_id.strip_prefix("revision_manual_retry_")?, false)
    };
    let (attempt, source) = rest.split_once('_')?;
    let attempt = attempt.parse().ok()?;
    (source == initial && attempt > 0).then_some((attempt, automatic))
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskResultCandidate {
    pub id: String,
    pub task_id: String,
    pub run_id: String,
    pub task_run_turn_id: String,
    pub thread_id: String,
    pub turn_id: String,
    pub round: u32,
    pub status: TaskResultCandidateStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<TaskResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extraction_error: Option<TaskError>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default)]
    pub diagnostics: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub final_review_event_id: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_at: Option<i64>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskResultReviewEvent {
    pub id: String,
    pub candidate_id: String,
    pub task_id: String,
    pub run_id: String,
    pub task_run_turn_id: String,
    pub reviewer_kind: TaskResultReviewerKind,
    /// Exact durable reviewer used for authorization and audit.
    pub reviewer: TaskResultReviewerRef,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reviewer_thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reviewer_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reviewer_user_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reviewer_agent_spec_id: Option<String>,
    pub event_kind: TaskResultReviewEventKind,
    pub decision: TaskResultReviewDecision,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub feedback_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub feedback: Option<TaskValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confidence: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supersedes_review_event_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_task_run_turn_id: Option<String>,
    pub created_at: i64,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskAgentSpec {
    pub id: String,
    pub task_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_nickname: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_provider: Option<String>,
    pub prompt: TaskAgentPrompt,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_policy: Option<TaskAgentContextPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_policy: Option<TaskAgentToolPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_cap: Option<crate::TurnPermissionProfileCap>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub security_cap: Option<TaskAgentSecurityCap>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_contract: Option<TaskAgentResultContract>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_policy: Option<TaskAgentReviewPolicy>,
    pub depth: i64,
    pub max_depth: i64,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskDependencyCondition {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expression: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<TaskValue>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskDependency {
    pub id: String,
    pub task_id: String,
    pub depends_on_task_id: String,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub condition: Option<TaskDependencyCondition>,
    pub created_at: i64,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskEvent {
    pub id: String,
    pub task_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    pub sequence: i64,
    pub event_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    pub payload: TaskEventPayload,
    pub created_at: i64,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ThreadLineage {
    pub child_thread_id: String,
    pub child_turn_id: String,
    pub parent_thread_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_turn_id: Option<String>,
    pub task_id: String,
    pub task_run_id: String,
    pub root_thread_id: String,
    pub depth: i64,
    pub created_at: i64,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(tag = "kind", content = "payload", rename_all = "snake_case")]
pub enum TaskEventPayload {
    TaskCreated {
        task: Task,
    },
    TriggerCreated {
        trigger: TaskTrigger,
    },
    DependencyCreated {
        dependency: TaskDependency,
    },
    AgentSpecCreated {
        agent_spec: TaskAgentSpec,
    },
    TaskScheduled {
        task_id: String,
        trigger_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        next_fire_at: Option<i64>,
    },
    TaskQueued {
        task_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        run_id: Option<String>,
    },
    RunCreated {
        run: TaskRun,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent_spec: Option<TaskAgentSpec>,
    },
    /// Dispatch claim committed; execution may still be preparing.
    RunStarting {
        task_id: String,
        run_id: String,
        claimed_at: i64,
    },
    RunStarted {
        task_id: String,
        run_id: String,
        started_at: i64,
    },
    Progress {
        task_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        run_id: Option<String>,
        message: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        details: Option<TaskProgressDetails>,
    },
    RunCompleted {
        task_id: String,
        run_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        result: Option<TaskResult>,
        completed_at: i64,
    },
    RunFailed {
        task_id: String,
        run_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<TaskError>,
        completed_at: i64,
    },
    RunBlocked {
        task_id: String,
        run_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<TaskError>,
        blocked_at: i64,
    },
    RunRetryScheduled {
        task_id: String,
        failed_run_id: String,
        retry_run: TaskRun,
        next_attempt_at: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<TaskError>,
    },
    RunRetryExhausted {
        task_id: String,
        run_group_id: String,
        final_run_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<TaskError>,
        exhausted_at: i64,
    },
    RunCancelled {
        task_id: String,
        run_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        cancelled_at: i64,
    },
    TaskCompleted {
        task_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        result: Option<TaskResult>,
        completed_at: i64,
    },
    TaskFailed {
        task_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<TaskError>,
        completed_at: i64,
    },
    TaskBlocked {
        task_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<TaskError>,
        blocked_at: i64,
    },
    TaskCancelled {
        task_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        completed_at: i64,
    },
    TaskDetached {
        task: Task,
        detached_at: i64,
    },
    TaskUpdated {
        task: Task,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        trigger: Option<TaskTrigger>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent_spec: Option<TaskAgentSpec>,
        #[serde(default)]
        changed_fields: Vec<String>,
        updated_at: i64,
    },
    TaskRescheduled {
        task_id: String,
        trigger: TaskTrigger,
        rescheduled_at: i64,
        #[serde(default)]
        reason: TaskRescheduleReason,
    },
    TaskPaused {
        task: Task,
        #[serde(default)]
        triggers: Vec<TaskTrigger>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        paused_at: i64,
    },
    TaskResumed {
        task: Task,
        #[serde(default)]
        triggers: Vec<TaskTrigger>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        resumed_at: i64,
    },
    TaskRecovered {
        task_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        run_id: Option<String>,
        message: String,
        recovered_at: i64,
    },
    ChildThreadLinked {
        lineage: ThreadLineage,
    },
    TaskThreadLineageCreated {
        task_id: String,
        run_id: String,
        lineage: TaskThreadLineage,
    },
    TaskRunThreadBindingCreated {
        binding: TaskRunThreadBinding,
    },
    TaskRunTurnStarted {
        task_run_turn: TaskRunTurn,
    },
    TaskRunTurnCompleted {
        task_run_turn: TaskRunTurn,
    },
    TaskRunTurnFailed {
        task_run_turn: TaskRunTurn,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<TaskError>,
    },
    TaskRunTurnBlocked {
        task_run_turn: TaskRunTurn,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<TaskError>,
    },
    TaskResultCandidateCreated {
        candidate: TaskResultCandidate,
    },
    TaskResultReviewEventRecorded {
        review_event: TaskResultReviewEvent,
    },
    TaskResultCandidateAccepted {
        candidate: TaskResultCandidate,
        review_event_id: String,
    },
    TaskResultCandidateRejected {
        candidate: TaskResultCandidate,
        review_event_id: String,
    },
    TaskResultCandidateCancelled {
        candidate: TaskResultCandidate,
        review_event_id: String,
    },
    TaskRevisionRequested {
        task_id: String,
        run_id: String,
        previous_candidate_id: String,
        requested_by_review_event_id: String,
        task_run_turn_id: String,
        thread_id: String,
        turn_id: String,
        round: u32,
        feedback: String,
        requested_at: i64,
    },
    TaskRunRevisionBudgetUpdated {
        task_id: String,
        run_id: String,
        expected_task_revision: Option<i64>,
        expected_agent_spec_id: String,
        agent_spec: TaskAgentSpec,
        mutation_id: String,
    },
    TaskRunEnteredReview {
        task_id: String,
        run_id: String,
        candidate_id: String,
        entered_at: i64,
    },
    DepthLimitExceeded {
        task_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        run_id: Option<String>,
        depth: i64,
        max_depth: i64,
    },
    DeliveryQueued {
        delivery: TaskDelivery,
    },
    DeliveryStarted {
        delivery: TaskDelivery,
        attempt: TaskDeliveryAttempt,
    },
    DeliveryDelivered {
        delivery: TaskDelivery,
        attempt: TaskDeliveryAttempt,
    },
    DeliveryFailed {
        delivery: TaskDelivery,
        attempt: TaskDeliveryAttempt,
    },
    DeliveryCancelled {
        delivery: TaskDelivery,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        attempt: Option<TaskDeliveryAttempt>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    WriteLockAcquired {
        lock: TaskWriteLock,
    },
    WriteLockExtended {
        lock: TaskWriteLock,
        extended_at: i64,
    },
    WriteLockReleased {
        lock: TaskWriteLock,
        released_at: i64,
    },
    WriteLockBlocked {
        task_id: String,
        run_id: String,
        #[serde(default)]
        conflicts: Vec<TaskWriteLockConflict>,
        blocked_at: i64,
    },
    WriteLockExpired {
        lock: TaskWriteLock,
        expired_at: i64,
    },
}

impl TaskEventPayload {
    pub fn task_id(&self) -> &str {
        match self {
            Self::TaskCreated { task } => task.id.as_str(),
            Self::TriggerCreated { trigger } => trigger.task_id.as_str(),
            Self::DependencyCreated { dependency } => dependency.task_id.as_str(),
            Self::AgentSpecCreated { agent_spec } => agent_spec.task_id.as_str(),
            Self::TaskUpdated { task, .. } => task.id.as_str(),
            Self::TaskScheduled { task_id, .. }
            | Self::TaskQueued { task_id, .. }
            | Self::RunStarting { task_id, .. }
            | Self::RunStarted { task_id, .. }
            | Self::Progress { task_id, .. }
            | Self::RunCompleted { task_id, .. }
            | Self::RunFailed { task_id, .. }
            | Self::RunBlocked { task_id, .. }
            | Self::RunRetryScheduled { task_id, .. }
            | Self::RunRetryExhausted { task_id, .. }
            | Self::RunCancelled { task_id, .. }
            | Self::TaskCompleted { task_id, .. }
            | Self::TaskFailed { task_id, .. }
            | Self::TaskBlocked { task_id, .. }
            | Self::TaskCancelled { task_id, .. }
            | Self::TaskRescheduled { task_id, .. }
            | Self::TaskRecovered { task_id, .. }
            | Self::DepthLimitExceeded { task_id, .. }
            | Self::WriteLockBlocked { task_id, .. } => task_id.as_str(),
            Self::TaskPaused { task, .. } | Self::TaskResumed { task, .. } => task.id.as_str(),
            Self::DeliveryQueued { delivery }
            | Self::DeliveryStarted { delivery, .. }
            | Self::DeliveryDelivered { delivery, .. }
            | Self::DeliveryFailed { delivery, .. }
            | Self::DeliveryCancelled { delivery, .. } => delivery.task_id.as_str(),
            Self::WriteLockAcquired { lock }
            | Self::WriteLockExtended { lock, .. }
            | Self::WriteLockReleased { lock, .. }
            | Self::WriteLockExpired { lock, .. } => lock.task_id.as_str(),
            Self::RunCreated { run, .. } => run.task_id.as_str(),
            Self::TaskDetached { task, .. } => task.id.as_str(),
            Self::ChildThreadLinked { lineage } => lineage.task_id.as_str(),
            Self::TaskThreadLineageCreated { task_id, .. } => task_id.as_str(),
            Self::TaskRunThreadBindingCreated { binding } => binding.task_id.as_str(),
            Self::TaskRunTurnStarted { task_run_turn }
            | Self::TaskRunTurnCompleted { task_run_turn }
            | Self::TaskRunTurnFailed { task_run_turn, .. }
            | Self::TaskRunTurnBlocked { task_run_turn, .. } => task_run_turn.task_id.as_str(),
            Self::TaskResultCandidateCreated { candidate }
            | Self::TaskResultCandidateAccepted { candidate, .. }
            | Self::TaskResultCandidateRejected { candidate, .. }
            | Self::TaskResultCandidateCancelled { candidate, .. } => candidate.task_id.as_str(),
            Self::TaskResultReviewEventRecorded { review_event } => review_event.task_id.as_str(),
            Self::TaskRunRevisionBudgetUpdated { task_id, .. }
            | Self::TaskRevisionRequested { task_id, .. }
            | Self::TaskRunEnteredReview { task_id, .. } => task_id.as_str(),
        }
    }

    pub fn run_id(&self) -> Option<&str> {
        match self {
            Self::TaskCreated { .. }
            | Self::TriggerCreated { .. }
            | Self::DependencyCreated { .. }
            | Self::AgentSpecCreated { .. }
            | Self::TaskUpdated { .. }
            | Self::TaskScheduled { .. }
            | Self::TaskRescheduled { .. }
            | Self::TaskPaused { .. }
            | Self::TaskResumed { .. } => None,
            Self::TaskQueued { run_id, .. }
            | Self::Progress { run_id, .. }
            | Self::TaskRecovered { run_id, .. }
            | Self::DepthLimitExceeded { run_id, .. } => run_id.as_deref(),
            Self::RunCreated { run, .. } => Some(run.id.as_str()),
            Self::RunStarting { run_id, .. }
            | Self::RunStarted { run_id, .. }
            | Self::RunCompleted { run_id, .. }
            | Self::RunFailed { run_id, .. }
            | Self::RunBlocked { run_id, .. }
            | Self::RunCancelled { run_id, .. } => Some(run_id.as_str()),
            Self::RunRetryScheduled { retry_run, .. } => Some(retry_run.id.as_str()),
            Self::RunRetryExhausted { final_run_id, .. } => Some(final_run_id.as_str()),
            Self::TaskCompleted { .. }
            | Self::TaskFailed { .. }
            | Self::TaskBlocked { .. }
            | Self::TaskCancelled { .. }
            | Self::TaskDetached { .. } => None,
            Self::ChildThreadLinked { lineage } => Some(lineage.task_run_id.as_str()),
            Self::TaskThreadLineageCreated { run_id, .. } => Some(run_id.as_str()),
            Self::TaskRunThreadBindingCreated { binding } => Some(binding.run_id.as_str()),
            Self::TaskRunTurnStarted { task_run_turn }
            | Self::TaskRunTurnCompleted { task_run_turn }
            | Self::TaskRunTurnFailed { task_run_turn, .. }
            | Self::TaskRunTurnBlocked { task_run_turn, .. } => Some(task_run_turn.run_id.as_str()),
            Self::TaskResultCandidateCreated { candidate }
            | Self::TaskResultCandidateAccepted { candidate, .. }
            | Self::TaskResultCandidateRejected { candidate, .. }
            | Self::TaskResultCandidateCancelled { candidate, .. } => {
                Some(candidate.run_id.as_str())
            }
            Self::TaskResultReviewEventRecorded { review_event } => {
                Some(review_event.run_id.as_str())
            }
            Self::TaskRunRevisionBudgetUpdated { run_id, .. }
            | Self::TaskRevisionRequested { run_id, .. }
            | Self::TaskRunEnteredReview { run_id, .. } => Some(run_id.as_str()),
            Self::DeliveryQueued { delivery }
            | Self::DeliveryStarted { delivery, .. }
            | Self::DeliveryDelivered { delivery, .. }
            | Self::DeliveryFailed { delivery, .. }
            | Self::DeliveryCancelled { delivery, .. } => Some(delivery.run_id.as_str()),
            Self::WriteLockAcquired { lock }
            | Self::WriteLockExtended { lock, .. }
            | Self::WriteLockReleased { lock, .. }
            | Self::WriteLockExpired { lock, .. } => Some(lock.run_id.as_str()),
            Self::WriteLockBlocked { run_id, .. } => Some(run_id.as_str()),
        }
    }

    pub fn thread_id(&self) -> Option<&str> {
        match self {
            Self::ChildThreadLinked { lineage } => Some(lineage.child_thread_id.as_str()),
            Self::TaskThreadLineageCreated { lineage, .. } => {
                Some(lineage.child_thread_id.as_str())
            }
            Self::TaskRunThreadBindingCreated { binding } => Some(binding.thread_id.as_str()),
            Self::TaskRunTurnStarted { task_run_turn }
            | Self::TaskRunTurnCompleted { task_run_turn }
            | Self::TaskRunTurnFailed { task_run_turn, .. }
            | Self::TaskRunTurnBlocked { task_run_turn, .. } => {
                Some(task_run_turn.thread_id.as_str())
            }
            Self::TaskResultCandidateCreated { candidate }
            | Self::TaskResultCandidateAccepted { candidate, .. }
            | Self::TaskResultCandidateRejected { candidate, .. }
            | Self::TaskResultCandidateCancelled { candidate, .. } => {
                Some(candidate.thread_id.as_str())
            }
            Self::TaskResultReviewEventRecorded { review_event } => {
                review_event.reviewer_thread_id.as_deref()
            }
            Self::TaskRevisionRequested { thread_id, .. } => Some(thread_id.as_str()),
            Self::DeliveryQueued { delivery }
            | Self::DeliveryStarted { delivery, .. }
            | Self::DeliveryDelivered { delivery, .. }
            | Self::DeliveryFailed { delivery, .. }
            | Self::DeliveryCancelled { delivery, .. } => delivery.target_thread_id.as_deref(),
            _ => None,
        }
    }

    pub fn turn_id(&self) -> Option<&str> {
        match self {
            Self::ChildThreadLinked { lineage } => Some(lineage.child_turn_id.as_str()),
            Self::TaskRunTurnStarted { task_run_turn }
            | Self::TaskRunTurnCompleted { task_run_turn }
            | Self::TaskRunTurnFailed { task_run_turn, .. }
            | Self::TaskRunTurnBlocked { task_run_turn, .. } => {
                Some(task_run_turn.turn_id.as_str())
            }
            Self::TaskResultCandidateCreated { candidate }
            | Self::TaskResultCandidateAccepted { candidate, .. }
            | Self::TaskResultCandidateRejected { candidate, .. }
            | Self::TaskResultCandidateCancelled { candidate, .. } => {
                Some(candidate.turn_id.as_str())
            }
            Self::TaskResultReviewEventRecorded { review_event } => {
                review_event.reviewer_turn_id.as_deref()
            }
            Self::TaskRevisionRequested { turn_id, .. } => Some(turn_id.as_str()),
            _ => None,
        }
    }

    pub fn event_type(&self) -> &'static str {
        match self {
            Self::TaskCreated { .. } => events::TASK_CREATED,
            Self::TriggerCreated { trigger } => match trigger.kind() {
                TaskTriggerKind::Immediate => events::TASK_QUEUED,
                _ => events::TASK_SCHEDULED,
            },
            Self::DependencyCreated { .. } => events::TASK_TREE_CHANGED,
            Self::AgentSpecCreated { .. } => events::TASK_TREE_CHANGED,
            Self::TaskScheduled { .. } => events::TASK_SCHEDULED,
            Self::TaskQueued { .. } => events::TASK_QUEUED,
            Self::RunCreated { .. } => events::TASK_RUN_CREATED,
            Self::RunStarting { .. } => events::TASK_TREE_CHANGED,
            Self::RunStarted { .. } => events::TASK_RUN_STARTED,
            Self::Progress { .. } => events::TASK_PROGRESS,
            Self::RunCompleted { .. } => events::TASK_RUN_COMPLETED,
            Self::RunFailed { .. } => events::TASK_RUN_FAILED,
            Self::RunBlocked { .. } => events::TASK_RUN_BLOCKED,
            Self::RunRetryScheduled { .. } => events::TASK_RUN_RETRY_SCHEDULED,
            Self::RunRetryExhausted { .. } => events::TASK_RUN_RETRY_EXHAUSTED,
            Self::RunCancelled { .. } => events::TASK_RUN_CANCELLED,
            Self::TaskCompleted { .. } => events::TASK_COMPLETED,
            Self::TaskFailed { .. } => events::TASK_FAILED,
            Self::TaskBlocked { .. } => events::TASK_BLOCKED,
            Self::TaskCancelled { .. } => events::TASK_CANCELLED,
            Self::TaskDetached { .. } => events::TASK_DETACHED,
            Self::TaskUpdated { .. } => events::TASK_UPDATED,
            Self::TaskRescheduled { .. } => events::TASK_RESCHEDULED,
            Self::TaskPaused { .. } => events::TASK_PAUSED,
            Self::TaskResumed { .. } => events::TASK_RESUMED,
            Self::TaskRecovered { .. } => events::TASK_RECOVERED,
            Self::ChildThreadLinked { .. } => events::TASK_TREE_CHANGED,
            Self::TaskThreadLineageCreated { .. } => events::TASK_TREE_CHANGED,
            Self::TaskRunThreadBindingCreated { .. } => events::TASK_RUN_THREAD_BINDING_CREATED,
            Self::TaskRunTurnStarted { .. } => events::TASK_RUN_TURN_STARTED,
            Self::TaskRunTurnCompleted { .. } => events::TASK_RUN_TURN_COMPLETED,
            Self::TaskRunTurnFailed { .. } => events::TASK_RUN_TURN_FAILED,
            Self::TaskRunTurnBlocked { .. } => events::TASK_RUN_TURN_BLOCKED,
            Self::TaskResultCandidateCreated { .. } => events::TASK_RESULT_CANDIDATE_CREATED,
            Self::TaskResultReviewEventRecorded { .. } => events::TASK_RESULT_REVIEW_EVENT_RECORDED,
            Self::TaskResultCandidateAccepted { .. } => events::TASK_RESULT_CANDIDATE_ACCEPTED,
            Self::TaskResultCandidateRejected { .. } => events::TASK_RESULT_CANDIDATE_REJECTED,
            Self::TaskResultCandidateCancelled { .. } => events::TASK_RESULT_CANDIDATE_CANCELLED,
            Self::TaskRevisionRequested { .. } => events::TASK_REVISION_REQUESTED,
            Self::TaskRunRevisionBudgetUpdated { .. } => events::TASK_RUN_REVISION_BUDGET_UPDATED,
            Self::TaskRunEnteredReview { .. } => events::TASK_RUN_ENTERED_REVIEW,
            Self::DepthLimitExceeded { .. } => events::TASK_FAILED,
            Self::DeliveryQueued { .. } => events::TASK_DELIVERY_QUEUED,
            Self::DeliveryStarted { .. } => events::TASK_DELIVERY_STARTED,
            Self::DeliveryDelivered { .. } => events::TASK_DELIVERY_DELIVERED,
            Self::DeliveryFailed { .. } => events::TASK_DELIVERY_FAILED,
            Self::DeliveryCancelled { .. } => events::TASK_DELIVERY_CANCELLED,
            Self::WriteLockAcquired { .. } => events::TASK_WRITE_LOCK_ACQUIRED,
            Self::WriteLockExtended { .. } => events::TASK_WRITE_LOCK_EXTENDED,
            Self::WriteLockReleased { .. } => events::TASK_WRITE_LOCK_RELEASED,
            Self::WriteLockBlocked { .. } => events::TASK_WRITE_LOCK_BLOCKED,
            Self::WriteLockExpired { .. } => events::TASK_WRITE_LOCK_EXPIRED,
        }
    }

    pub fn idempotency_key(&self) -> Option<String> {
        match self {
            Self::TaskCreated { task } => Some(format!("task:{}:created", task.id)),
            Self::TriggerCreated { trigger } => Some(format!("trigger:{}:created", trigger.id)),
            Self::DependencyCreated { dependency } => {
                Some(format!("dependency:{}:created", dependency.id))
            }
            Self::AgentSpecCreated { agent_spec } => {
                Some(format!("agent_spec:{}:created", agent_spec.id))
            }
            Self::TaskScheduled {
                trigger_id,
                next_fire_at,
                ..
            } => Some(format!(
                "trigger:{trigger_id}:scheduled:{}",
                next_fire_at
                    .map(|value| value.to_string())
                    .unwrap_or_else(|| "none".to_owned())
            )),
            Self::TaskQueued { task_id, run_id } => run_id
                .as_deref()
                .map(|run_id| format!("task:{task_id}:run:{run_id}:queued")),
            Self::RunCreated { run, .. } => Some(
                run.trigger_input
                    .as_ref()
                    .and_then(|input| input.task_event.as_ref())
                    .filter(|_| run.attempt_number == 1)
                    .map_or_else(
                        || format!("run:{}:created", run.id),
                        TaskSubscriptionSource::occurrence_key,
                    ),
            ),
            Self::RunStarting { run_id, .. } => Some(format!("run:{run_id}:starting")),
            Self::RunStarted { run_id, .. } => Some(format!("run:{run_id}:started")),
            Self::RunCompleted { run_id, .. }
            | Self::RunFailed { run_id, .. }
            | Self::RunBlocked { run_id, .. }
            | Self::RunCancelled { run_id, .. } => Some(format!("run:{run_id}:terminal")),
            Self::RunRetryScheduled { retry_run, .. } => {
                Some(format!("run:{}:retry_created", retry_run.id))
            }
            Self::RunRetryExhausted {
                run_group_id,
                final_run_id,
                ..
            } => Some(format!(
                "run_group:{run_group_id}:retry_exhausted:{final_run_id}"
            )),
            Self::TaskCompleted { task_id, .. }
            | Self::TaskFailed { task_id, .. }
            | Self::TaskBlocked { task_id, .. } => Some(format!("task:{task_id}:terminal")),
            // `Blocked` ends execution but remains administrable. An explicit
            // cancellation is therefore a legitimate second terminal event.
            Self::TaskCancelled { task_id, .. } => Some(format!("task:{task_id}:cancelled")),
            Self::TaskDetached { task, detached_at } => Some(format!(
                "task:{}:detached:{}:{detached_at}",
                task.id, task.revision
            )),
            Self::TaskUpdated { .. } | Self::TaskPaused { .. } | Self::TaskResumed { .. } => None,
            // Explicit replacements are distinct assignments even with identical
            // timestamps. One-shot consumption is protected by the writer's
            // trigger snapshot CAS, not a historical cursor event key.
            Self::TaskRescheduled {
                reason: TaskRescheduleReason::UserRequested,
                ..
            } => None,
            Self::TaskRescheduled {
                trigger,
                reason: TaskRescheduleReason::TriggerFired | TaskRescheduleReason::MissedFireSkipped,
                ..
            } if matches!(
                trigger.spec,
                TaskTriggerSpec::Immediate | TaskTriggerSpec::ScheduledAt { .. }
            ) =>
            {
                None
            }
            // Terminal refreshes are deduplicated by their run's terminal batch.
            Self::TaskRescheduled {
                reason: TaskRescheduleReason::RunTerminalStatusRefresh,
                ..
            } => None,
            Self::TaskRescheduled {
                trigger,
                reason,
                rescheduled_at,
                ..
            } => Some(format!(
                "trigger:{}:rescheduled:{reason:?}:{:?}:{}:{}",
                trigger.id,
                trigger.status,
                trigger
                    .next_fire_at
                    .map(|value| value.to_string())
                    .unwrap_or_else(|| "none".to_owned()),
                trigger
                    .last_fire_at
                    .map(|value| value.to_string())
                    .unwrap_or_else(|| rescheduled_at.to_string())
            )),
            Self::TaskRecovered { .. } => None,
            Self::ChildThreadLinked { lineage } => {
                Some(format!("run:{}:child_thread_linked", lineage.task_run_id))
            }
            Self::TaskThreadLineageCreated {
                run_id, lineage, ..
            } => Some(format!(
                "run:{run_id}:thread:{}:lineage_created",
                lineage.child_thread_id
            )),
            Self::TaskRunThreadBindingCreated { binding } => Some(format!(
                "run:{}:thread:{}:binding:{}",
                binding.run_id,
                binding.thread_id,
                serde_json::to_value(binding.binding_kind)
                    .ok()
                    .and_then(|value| value.as_str().map(str::to_owned))
                    .unwrap_or_else(|| "unknown".to_owned())
            )),
            Self::TaskRunTurnStarted { task_run_turn } => Some(format!(
                "run:{}:turn:{}:started",
                task_run_turn.run_id, task_run_turn.turn_id
            )),
            Self::TaskRunTurnCompleted { task_run_turn } => Some(format!(
                "run:{}:turn:{}:completed",
                task_run_turn.run_id, task_run_turn.turn_id
            )),
            Self::TaskRunTurnFailed { task_run_turn, .. } => Some(format!(
                "run:{}:turn:{}:failed",
                task_run_turn.run_id, task_run_turn.turn_id
            )),
            Self::TaskRunTurnBlocked { task_run_turn, .. } => Some(format!(
                "run:{}:turn:{}:blocked",
                task_run_turn.run_id, task_run_turn.turn_id
            )),
            Self::TaskResultCandidateCreated { candidate } => Some(format!(
                "run:{}:candidate:{}:created",
                candidate.run_id, candidate.turn_id
            )),
            Self::TaskResultReviewEventRecorded { review_event } => Some(format!(
                "run:{}:candidate:{}:review:{}",
                review_event.run_id, review_event.candidate_id, review_event.id
            )),
            Self::TaskResultCandidateAccepted {
                candidate,
                review_event_id,
            } => Some(format!(
                "run:{}:candidate:{}:accepted:{review_event_id}",
                candidate.run_id, candidate.id
            )),
            Self::TaskResultCandidateRejected {
                candidate,
                review_event_id,
            } => Some(format!(
                "run:{}:candidate:{}:rejected:{review_event_id}",
                candidate.run_id, candidate.id
            )),
            Self::TaskResultCandidateCancelled {
                candidate,
                review_event_id,
            } => Some(format!(
                "run:{}:candidate:{}:cancelled:{review_event_id}",
                candidate.run_id, candidate.id
            )),
            Self::TaskRevisionRequested {
                run_id, turn_id, ..
            } => Some(format!("run:{run_id}:revision:{turn_id}:requested")),
            Self::TaskRunRevisionBudgetUpdated {
                run_id,
                mutation_id,
                ..
            } => Some(format!("run:{run_id}:revision_budget:{mutation_id}")),
            Self::TaskRunEnteredReview {
                run_id,
                candidate_id,
                ..
            } => Some(format!(
                "run:{run_id}:candidate:{candidate_id}:entered_review"
            )),
            Self::DepthLimitExceeded {
                task_id,
                run_id,
                depth,
                max_depth,
            } => Some(format!(
                "task:{task_id}:run:{}:depth_limit_exceeded:{depth}:{max_depth}",
                run_id.as_deref().unwrap_or("none")
            )),
            Self::DeliveryQueued { delivery } => Some(format!("delivery:{}:queued", delivery.id)),
            Self::DeliveryStarted { delivery, attempt } => Some(format!(
                "delivery:{}:attempt:{}:started",
                delivery.id, attempt.id
            )),
            Self::DeliveryDelivered { delivery, .. } => {
                Some(format!("delivery:{}:delivered", delivery.id))
            }
            Self::DeliveryFailed { delivery, attempt } => Some(format!(
                "delivery:{}:attempt:{}:failed",
                delivery.id, attempt.id
            )),
            Self::DeliveryCancelled { delivery, .. } => {
                Some(format!("delivery:{}:cancelled", delivery.id))
            }
            Self::WriteLockAcquired { lock } => Some(format!("write_lock:{}:acquired", lock.id)),
            Self::WriteLockExtended { lock, extended_at } => Some(format!(
                "write_lock:{}:extended:{extended_at}:{}",
                lock.id,
                lock.expires_at
                    .map(|value| value.to_string())
                    .unwrap_or_else(|| "none".to_owned())
            )),
            Self::WriteLockReleased { lock, released_at } => {
                Some(format!("write_lock:{}:released:{released_at}", lock.id))
            }
            Self::WriteLockBlocked { .. } => None,
            Self::WriteLockExpired { lock, expired_at } => {
                Some(format!("write_lock:{}:expired:{expired_at}", lock.id))
            }
            Self::Progress { .. } => None,
        }
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskTree {
    pub task: Task,
    #[serde(default)]
    pub triggers: Vec<TaskTrigger>,
    #[serde(default)]
    pub runs: Vec<TaskRun>,
    #[serde(default)]
    pub agent_specs: Vec<TaskAgentSpec>,
    #[serde(default)]
    pub dependencies: Vec<TaskDependency>,
    #[serde(default)]
    pub write_locks: Vec<TaskWriteLock>,
    #[serde(default)]
    pub children: Vec<TaskTree>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskTriggerInput {
    pub spec: TaskTriggerSpec,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskAgentSpecInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_nickname: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_provider: Option<String>,
    pub prompt: TaskAgentPrompt,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_policy: Option<TaskAgentContextPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_policy: Option<TaskAgentToolPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_cap: Option<crate::TurnPermissionProfileCap>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub security_cap: Option<TaskAgentSecurityCap>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_contract: Option<TaskAgentResultContract>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_policy: Option<TaskAgentReviewPolicy>,
    pub depth: i64,
    pub max_depth: i64,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskCreateParams {
    pub workspace_id: String,
    pub owner_kind: TaskOwnerKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by_thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_task_id: Option<String>,
    pub executor_kind: TaskExecutorKind,
    pub title: String,
    pub goal: String,
    #[serde(default)]
    pub priority: i64,
    pub trigger: TaskTriggerInput,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launch: Option<crate::AgentLaunchSelection>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_spec: Option<TaskAgentSpecInput>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle_policy: Option<TaskLifecyclePolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_policy: Option<TaskDeliveryPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_policy: Option<TaskRetryPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_policy: Option<TaskTimeoutPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency_policy: Option<TaskConcurrencyPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<TaskMetadata>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskWebhookScope {
    Public,
    Lan,
    Loopback,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskCreateResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub webhook_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub webhook_scope: Option<TaskWebhookScope>,
    pub task: Task,
    pub trigger: TaskTrigger,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<TaskRun>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_spec: Option<TaskAgentSpec>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub struct TaskUpdateParams {
    pub task_id: String,
    /// Target one existing reviewed run. Supply this as a standalone patch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision_budget: Option<TaskRunRevisionBudgetPatch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub goal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger: Option<TaskTriggerInput>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_nickname: Option<String>,
    #[serde(default)]
    pub instructions: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<TaskAgentInput>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_instructions: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_policy: Option<TaskAgentContextPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_policy: Option<TaskAgentToolPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_contract: Option<TaskAgentResultContract>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle_policy: Option<TaskLifecyclePolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_policy: Option<TaskDeliveryPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_policy: Option<TaskRetryPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_policy: Option<TaskTimeoutPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency_policy: Option<TaskConcurrencyPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<TaskMetadata>,
    #[serde(default)]
    pub clear_agent_role: bool,
    #[serde(default)]
    pub clear_agent_nickname: bool,
    #[serde(default)]
    pub clear_input: bool,
    #[serde(default)]
    pub clear_output_instructions: bool,
    #[serde(default)]
    pub clear_context_policy: bool,
    #[serde(default)]
    pub clear_tool_policy: bool,
    #[serde(default)]
    pub clear_result_contract: bool,
    #[serde(default)]
    pub clear_timeout_policy: bool,
    #[serde(default)]
    pub clear_concurrency_policy: bool,
    #[serde(default)]
    pub clear_metadata: bool,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskUpdateResponse {
    pub task: Task,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger: Option<TaskTrigger>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_spec: Option<TaskAgentSpec>,
    #[serde(default)]
    pub changed_fields: Vec<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct TaskGetParams {
    pub task_id: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskGetResponse {
    pub task: Task,
    #[serde(default)]
    pub triggers: Vec<TaskTrigger>,
    #[serde(default)]
    pub runs: Vec<TaskRun>,
    #[serde(default)]
    pub agent_specs: Vec<TaskAgentSpec>,
    #[serde(default)]
    pub dependencies: Vec<TaskDependency>,
    #[serde(default)]
    pub write_locks: Vec<TaskWriteLock>,
    #[serde(default)]
    pub thread_lineage: Vec<TaskThreadLineage>,
    #[serde(default)]
    pub task_run_thread_bindings: Vec<TaskRunThreadBinding>,
    #[serde(default)]
    pub task_run_turns: Vec<TaskRunTurn>,
    #[serde(default)]
    pub result_candidates: Vec<TaskResultCandidate>,
    #[serde(default)]
    pub result_review_events: Vec<TaskResultReviewEvent>,
}

impl TaskGetResponse {
    pub fn agent_spec_for_run(&self, run_id: &str) -> Option<&TaskAgentSpec> {
        self.agent_specs
            .iter()
            .rev()
            .find(|spec| spec.run_id.as_deref() == Some(run_id))
            .or_else(|| {
                self.agent_specs
                    .iter()
                    .rev()
                    .find(|spec| spec.run_id.is_none())
            })
    }

    pub fn review_policy_for_run(&self, run_id: &str) -> Option<&TaskAgentReviewPolicy> {
        self.agent_spec_for_run(run_id)
            .and_then(|spec| spec.review_policy.as_ref())
            .or_else(|| {
                self.agent_specs
                    .iter()
                    .rev()
                    .find(|spec| spec.run_id.is_none())
                    .and_then(|spec| spec.review_policy.as_ref())
            })
            .filter(|policy| policy.is_enabled())
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct TaskListParams {
    pub workspace_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_kind: Option<TaskOwnerKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<TaskStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<u64>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskListResponse {
    #[serde(default)]
    pub tasks: Vec<Task>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<u64>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct TaskTreeParams {
    pub task_id: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskTreeResponse {
    pub tree: TaskTree,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct TaskEventsParams {
    pub task_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_sequence: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskEventsResponse {
    pub task_id: String,
    #[serde(default)]
    pub events: Vec<TaskEvent>,
    pub last_sequence: i64,
    pub has_more: bool,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct TaskCancelParams {
    pub task_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default)]
    pub scope: TaskCancelScope,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskFinishParams {
    pub task_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskFinishResponse {
    pub task: Task,
    /// True only when the task was already terminal before this call.
    pub already_finished: bool,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskCancelResponse {
    pub task: Task,
    #[serde(default)]
    pub cancelled_tasks: Vec<Task>,
    #[serde(default)]
    pub detached_tasks: Vec<Task>,
    #[serde(default)]
    pub kept_tasks: Vec<Task>,
    #[serde(default)]
    pub cancelled_runs: Vec<TaskRun>,
    #[serde(default)]
    pub cancelled_deliveries: Vec<TaskDelivery>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskRescheduleParams {
    pub task_id: String,
    pub trigger: TaskTriggerInput,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskRescheduleResponse {
    pub task: Task,
    pub trigger: TaskTrigger,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskRunNowParams {
    pub task_id: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskRunNowResponse {
    pub task_id: String,
    pub run_id: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct TaskPauseParams {
    pub task_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum TaskPauseScheduleOutcome {
    Paused,
    NoFutureFirings,
    NotApplied,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskPauseResponse {
    pub task: Task,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule_outcome: Option<TaskPauseScheduleOutcome>,
    #[serde(default)]
    pub triggers: Vec<TaskTrigger>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct TaskResumeParams {
    pub task_id: String,
    /// Explicitly restart this exact blocked revision execution in a fresh Turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_revision_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskResumeResponse {
    pub task: Task,
    #[serde(default)]
    pub triggers: Vec<TaskTrigger>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct TaskDetachParams {
    pub task_id: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskDetachResponse {
    pub task: Task,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct TaskAcceptParams {
    pub task_id: String,
    pub run_id: String,
    pub candidate_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskAcceptResponse {
    pub task: Task,
    pub run: TaskRun,
    pub candidate: TaskResultCandidate,
    pub review_event: TaskResultReviewEvent,
    pub result: TaskResult,
    pub accepted: bool,
    pub already_accepted: bool,
    pub status: TaskStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_turn_id: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct TaskReviseParams {
    pub task_id: String,
    pub run_id: String,
    pub candidate_id: String,
    pub feedback: String,
    #[serde(default)]
    pub additional_instructions: Vec<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskReviseResponse {
    pub task: Task,
    pub run: TaskRun,
    pub candidate: TaskResultCandidate,
    pub review_event: TaskResultReviewEvent,
    pub task_run_turn: TaskRunTurn,
    pub requested: bool,
    pub already_requested: bool,
    pub status: TaskStatus,
    pub child_thread_id: String,
    pub child_turn_id: String,
    pub round: u32,
    pub feedback: String,
    #[serde(default)]
    pub additional_instructions: Vec<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct TaskWaitParams {
    #[serde(default)]
    pub task_ids: Vec<String>,
    #[serde(default)]
    pub run_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    #[serde(default)]
    pub mode: TaskWaitMode,
    #[serde(default)]
    pub return_completed: bool,
    #[serde(default)]
    pub return_pending: bool,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskWaitMode {
    AllTerminal,
    AnyTerminal,
    AllTerminalOrReviewRequired,
    AnyTerminalOrReviewRequired,
}

impl Default for TaskWaitMode {
    fn default() -> Self {
        Self::AllTerminal
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskWaitItem {
    /// Internal reference from the same snapshot as the completed run.
    #[serde(skip)]
    pub auto_accepted_candidate_id: Option<String>,
    pub task: Task,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<TaskRun>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_profile: Option<crate::TurnPermissionProfileSnapshot>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskWaitReviewAction {
    TaskAccept,
    TaskRevise,
    TaskCancel,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskWaitRevisionBlockedReason {
    ReviewNotAllowed,
    MaxRevisionRoundsReached,
    CandidateNotRevisable,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskWaitReviewItem {
    pub item: TaskWaitItem,
    pub candidate: TaskResultCandidate,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_policy: Option<TaskAgentReviewPolicy>,
    #[serde(default)]
    pub max_revision_rounds: u32,
    #[serde(default)]
    pub remaining_revision_rounds: u32,
    /// Authoritative unlimited indicator. Numeric counts remain available to older clients.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unlimited_revision_rounds: bool,
    #[serde(default)]
    pub allowed_actions: Vec<TaskWaitReviewAction>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision_blocked_reason: Option<TaskWaitRevisionBlockedReason>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskWaitNonWaitableReason {
    FutureScheduledTaskWithoutActiveRun,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskWaitNonWaitableItem {
    pub item: TaskWaitItem,
    pub reason: TaskWaitNonWaitableReason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_fire_at: Option<i64>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskWaitResponse {
    #[serde(default)]
    pub completed: Vec<TaskWaitItem>,
    #[serde(default)]
    pub failed: Vec<TaskWaitItem>,
    #[serde(default)]
    pub blocked: Vec<TaskWaitItem>,
    #[serde(default)]
    pub cancelled: Vec<TaskWaitItem>,
    #[serde(default)]
    pub review_required: Vec<TaskWaitReviewItem>,
    #[serde(default)]
    pub pending: Vec<TaskWaitItem>,
    #[serde(default)]
    pub non_waitable: Vec<TaskWaitNonWaitableItem>,
    pub timed_out: bool,
    pub total_count: u32,
    pub terminal_count: u32,
    pub pending_count: u32,
    #[serde(default)]
    pub review_required_count: u32,
    #[serde(default)]
    pub blocked_count: u32,
    #[serde(default)]
    pub non_waitable_count: u32,
    pub mode: TaskWaitMode,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct TaskAgendaParams {
    pub workspace_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_kind: Option<TaskOwnerKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to: Option<i64>,
    #[serde(default)]
    pub statuses: Vec<TaskStatus>,
    #[serde(default)]
    pub trigger_kinds: Vec<TaskTriggerKind>,
    #[serde(default)]
    pub include_paused: bool,
    #[serde(default)]
    pub include_completed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskAgendaItem {
    pub task: Task,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger: Option<TaskTrigger>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_run: Option<TaskRun>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_delivery: Option<TaskDelivery>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub goal_preview: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger_kind: Option<TaskTriggerKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger_status: Option<TaskTriggerStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_fire_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_fire_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,
    pub recurring: bool,
    pub delivery_mode: TaskDeliveryMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_preview: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_preview: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskAgendaResponse {
    #[serde(default)]
    pub items: Vec<TaskAgendaItem>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct TaskDeliveriesParams {
    pub workspace_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default)]
    pub statuses: Vec<TaskDeliveryStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskDeliveriesResponse {
    #[serde(default)]
    pub deliveries: Vec<TaskDelivery>,
    #[serde(default)]
    pub attempts: Vec<TaskDeliveryAttempt>,
}

// Public Task observation contracts. These intentionally do not reuse the
// persistence/domain structs above: collaborator reads must not acquire
// execution configuration, delivery secrets, host paths, or raw diagnostics.

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskArtifact {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default)]
    pub artifacts: Vec<PublicTaskArtifact>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskFailure {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovery_diagnostic: Option<crate::RecoveryDiagnostic>,
    pub class: TaskErrorClass,
    pub error: crate::PublicError,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTask {
    pub id: String,
    pub workspace_id: String,
    pub owner_kind: TaskOwnerKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by_thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_task_id: Option<String>,
    pub executor_kind: TaskExecutorKind,
    pub status: TaskStatus,
    pub title: String,
    pub goal: String,
    pub priority: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finish_request: Option<TaskFinishRequest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<PublicTaskResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<PublicTaskFailure>,
    pub revision: i64,
    pub created_at: i64,
    pub updated_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<i64>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskRun {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_event: Option<TaskSubscriptionSource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scheduled_at: Option<i64>,
    /// Present on task_get for reviewed runs. A null cap is unlimited.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_budget: Option<TaskRevisionBudget>,
    pub id: String,
    pub task_id: String,
    pub attempt_number: u32,
    pub run_number: i64,
    pub status: TaskRunStatus,
    pub executor_kind: TaskExecutorKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution: Option<PublicTaskRunExecutionObservation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<PublicTaskResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<PublicTaskFailure>,
    pub created_at: i64,
    pub updated_at: i64,
}

/// A read-only observation of the execution belonging to this run. Timestamps
/// are Unix seconds. A missing status means no execution row was observed.
#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskRunExecutionObservation {
    pub status: Option<TaskRunExecutionStatus>,
    pub heartbeat_at: Option<i64>,
    /// Confirmed task progress recorded for this execution attempt, if any.
    /// This is distinct from a periodic heartbeat and does not promise a result.
    pub last_activity_at: Option<i64>,
    pub observed_at: i64,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskTrigger {
    pub id: String,
    pub task_id: String,
    pub status: TaskTriggerStatus,
    pub kind: TaskTriggerKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_fire_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_fire_at: Option<i64>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskDependency {
    pub id: String,
    pub task_id: String,
    pub depends_on_task_id: String,
    pub kind: String,
    pub created_at: i64,
}

/// Safe, management-facing Task configuration. This is deliberately separate
/// from `TaskOperatorDetails`: it contains the durable settings an authorized
/// caller may need to inspect before updating a Task, without exposing raw
/// diagnostics, internal/input host paths, webhook URLs, or execution-security
/// snapshots. Executor instructions are returned exactly as authored.
#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskConfiguration {
    #[serde(default)]
    pub triggers: Vec<PublicTaskTriggerConfiguration>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<PublicTaskAgentConfiguration>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle_policy: Option<TaskLifecyclePolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_policy: Option<PublicTaskDeliveryPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_policy: Option<TaskRetryPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_policy: Option<TaskTimeoutPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency_policy: Option<TaskConcurrencyPolicy>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskDeliveryPolicy {
    pub mode: TaskDeliveryMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_target: Option<TaskDeliveryThreadTarget>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    pub webhook_configured: bool,
    pub include_result: bool,
    pub format: TaskDeliveryFormat,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskTriggerConfiguration {
    pub id: String,
    pub status: TaskTriggerStatus,
    pub kind: TaskTriggerKind,
    pub spec: PublicTaskTriggerSpec,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_fire_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_fire_at: Option<i64>,
}

/// Safe trigger configuration. Unlike `TaskTriggerSpec`, the external variant
/// cannot contain a filter expression or arbitrary filter fields.
#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum PublicTaskTriggerSpec {
    Immediate,
    ScheduledAt {
        scheduled_at: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timezone: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        catch_up_policy: Option<TaskTriggerCatchUpPolicy>,
    },
    Interval {
        interval_seconds: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        interval_anchor_at: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        catch_up_policy: Option<TaskTriggerCatchUpPolicy>,
    },
    Cron {
        cron_expr: String,
        timezone: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        catch_up_policy: Option<TaskTriggerCatchUpPolicy>,
    },
    Manual {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        allowed_actor: Option<TaskManualActor>,
    },
    External {
        source: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        event_type: Option<String>,
        filter_configured: bool,
    },
    Dependency {
        policy: TaskDependencyTriggerPolicy,
    },
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskAgentConfiguration {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_nickname: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_provider: Option<String>,
    #[serde(default)]
    pub instructions: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_instructions: Option<String>,
    pub input_configured: bool,
    pub context_policy_configured: bool,
    pub tool_policy_configured: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_contract: Option<PublicTaskResultContractConfiguration>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_policy: Option<TaskAgentReviewPolicy>,
    pub depth: i64,
    pub max_depth: i64,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskResultContractConfiguration {
    pub format: TaskAgentResultFormat,
    pub required: bool,
    pub schema_configured: bool,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskOperatorDetails {
    pub task: Task,
    #[serde(default)]
    pub agent_specs: Vec<TaskAgentSpec>,
    #[serde(default)]
    pub write_locks: Vec<TaskWriteLock>,
    #[serde(default)]
    pub thread_lineage: Vec<TaskThreadLineage>,
    #[serde(default)]
    pub task_run_thread_bindings: Vec<TaskRunThreadBinding>,
    #[serde(default)]
    pub task_run_turns: Vec<TaskRunTurn>,
    #[serde(default)]
    pub result_candidates: Vec<TaskResultCandidate>,
    #[serde(default)]
    pub result_review_events: Vec<TaskResultReviewEvent>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskGetResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub webhook_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub webhook_scope: Option<TaskWebhookScope>,
    /// Current review candidates only; full immutable content uses task_result.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub review_required: Vec<PublicTaskWaitReviewItem>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub revision_executions: Vec<PublicTaskRevisionExecution>,
    pub task: PublicTask,
    #[serde(default)]
    pub triggers: Vec<PublicTaskTrigger>,
    #[serde(default)]
    pub runs: Vec<PublicTaskRun>,
    #[serde(default)]
    pub dependencies: Vec<PublicTaskDependency>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub configuration: Option<PublicTaskConfiguration>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator: Option<TaskOperatorDetails>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskRevisionExecution {
    pub run_id: String,
    pub round: u32,
    pub turn_id: String,
    pub status: TaskRunTurnStatus,
    /// Zero identifies the initial execution of this revision.
    pub retry_number: u32,
    pub automatic_retry_limit: u32,
    pub automatic_retry_pending: bool,
    pub requires_intervention: bool,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskListResponse {
    #[serde(default)]
    pub tasks: Vec<PublicTask>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<u64>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskTree {
    pub task: PublicTask,
    #[serde(default)]
    pub triggers: Vec<PublicTaskTrigger>,
    #[serde(default)]
    pub runs: Vec<PublicTaskRun>,
    #[serde(default)]
    pub dependencies: Vec<PublicTaskDependency>,
    #[serde(default)]
    pub children: Vec<PublicTaskTree>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskTreeResponse {
    pub tree: PublicTaskTree,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator: Option<TaskTree>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskEvent {
    pub id: String,
    pub task_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    pub sequence: i64,
    pub event_type: String,
    pub created_at: i64,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskEventsResponse {
    pub task_id: String,
    #[serde(default)]
    pub events: Vec<PublicTaskEvent>,
    pub last_sequence: i64,
    pub has_more: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator_events: Option<Vec<TaskEvent>>,
    /// Full revision-budget events for operators. Merge by sequence with
    /// operatorEvents. Every event also appears in the common metadata page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator_revision_budget_events: Option<Vec<TaskEvent>>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskDelivery {
    pub id: String,
    pub task_id: String,
    pub run_id: String,
    pub mode: TaskDeliveryMode,
    pub status: TaskDeliveryStatus,
    pub attempt_count: u32,
    pub max_attempts: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<PublicTaskResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<PublicTaskFailure>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivered_at: Option<i64>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskDeliveryAttempt {
    pub id: String,
    pub delivery_id: String,
    pub attempt_number: u32,
    pub status: TaskDeliveryAttemptStatus,
    pub started_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<i64>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskOperatorDeliveries {
    #[serde(default)]
    pub deliveries: Vec<TaskDelivery>,
    #[serde(default)]
    pub attempts: Vec<TaskDeliveryAttempt>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskDeliveriesResponse {
    #[serde(default)]
    pub deliveries: Vec<PublicTaskDelivery>,
    #[serde(default)]
    pub attempts: Vec<PublicTaskDeliveryAttempt>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator: Option<TaskOperatorDeliveries>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskResultCandidate {
    pub id: String,
    pub task_id: String,
    pub run_id: String,
    pub round: u32,
    pub status: TaskResultCandidateStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<PublicTaskResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
}

/// Reviewer-facing content extracted from one immutable result candidate.
///
/// This is deliberately separate from `TaskResult::data`: the persisted value
/// may also contain extraction diagnostics and source-runtime identifiers that
/// are not part of the child-authored result.
#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PublicTaskReviewContentFormat {
    Text,
    Json,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskReviewContent {
    pub format: PublicTaskReviewContentFormat,
    pub content: String,
    pub total_bytes: u64,
    pub content_sha256: String,
    pub truncated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskResultReadResponse {
    pub candidate: PublicTaskResultCandidate,
    pub review_content: PublicTaskReviewContent,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskWaitItem {
    pub task: PublicTask,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<PublicTaskRun>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskWaitReviewItem {
    pub item: PublicTaskWaitItem,
    pub candidate: PublicTaskResultCandidate,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_content: Option<PublicTaskReviewContent>,
    #[serde(default)]
    pub max_revision_rounds: u32,
    #[serde(default)]
    pub remaining_revision_rounds: u32,
    /// Authoritative unlimited indicator. Numeric counts remain available to older clients.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unlimited_revision_rounds: bool,
    #[serde(default)]
    pub allowed_actions: Vec<TaskWaitReviewAction>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision_blocked_reason: Option<TaskWaitRevisionBlockedReason>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskWaitNonWaitableItem {
    pub item: PublicTaskWaitItem,
    pub reason: TaskWaitNonWaitableReason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_fire_at: Option<i64>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskWaitResponse {
    #[serde(default)]
    pub completed: Vec<PublicTaskWaitItem>,
    #[serde(default)]
    pub failed: Vec<PublicTaskWaitItem>,
    #[serde(default)]
    pub blocked: Vec<PublicTaskWaitItem>,
    #[serde(default)]
    pub cancelled: Vec<PublicTaskWaitItem>,
    #[serde(default)]
    pub review_required: Vec<PublicTaskWaitReviewItem>,
    #[serde(default)]
    pub pending: Vec<PublicTaskWaitItem>,
    #[serde(default)]
    pub non_waitable: Vec<PublicTaskWaitNonWaitableItem>,
    pub timed_out: bool,
    pub total_count: u32,
    pub terminal_count: u32,
    pub pending_count: u32,
    pub review_required_count: u32,
    pub blocked_count: u32,
    pub non_waitable_count: u32,
    pub mode: TaskWaitMode,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskAgendaItem {
    pub task: PublicTask,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger: Option<PublicTaskTrigger>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_run: Option<PublicTaskRun>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_delivery: Option<PublicTaskDelivery>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub goal_preview: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_preview: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTaskAgendaResponse {
    #[serde(default)]
    pub items: Vec<PublicTaskAgendaItem>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskNotificationContext {
    pub workspace_id: String,
    pub task_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    pub event_id: String,
    pub sequence: i64,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskProgressDetails {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub percent: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<TaskValue>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskCreatedNotification {
    pub context: TaskNotificationContext,
    pub task: Task,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskScheduledNotification {
    pub context: TaskNotificationContext,
    pub trigger: TaskTrigger,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskQueuedNotification {
    pub context: TaskNotificationContext,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<TaskRun>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskRunCreatedNotification {
    pub context: TaskNotificationContext,
    pub run: TaskRun,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskRunStartedNotification {
    pub context: TaskNotificationContext,
    pub run: TaskRun,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskProgressNotification {
    pub context: TaskNotificationContext,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<TaskProgressDetails>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskRunCompletedNotification {
    pub context: TaskNotificationContext,
    pub run: TaskRun,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskRunFailedNotification {
    pub context: TaskNotificationContext,
    pub run: TaskRun,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskCompletedNotification {
    pub context: TaskNotificationContext,
    pub task: Task,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskFailedNotification {
    pub context: TaskNotificationContext,
    pub task: Task,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskCancelledNotification {
    pub context: TaskNotificationContext,
    pub task: Task,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskDetachedNotification {
    pub context: TaskNotificationContext,
    pub task: Task,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskUpdatedNotification {
    pub context: TaskNotificationContext,
    pub task: Task,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger: Option<TaskTrigger>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_spec: Option<TaskAgentSpec>,
    #[serde(default)]
    pub changed_fields: Vec<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskRescheduledNotification {
    pub context: TaskNotificationContext,
    pub trigger: TaskTrigger,
    pub reason: TaskRescheduleReason,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskPausedNotification {
    pub context: TaskNotificationContext,
    pub task: Task,
    #[serde(default)]
    pub triggers: Vec<TaskTrigger>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskResumedNotification {
    pub context: TaskNotificationContext,
    pub task: Task,
    #[serde(default)]
    pub triggers: Vec<TaskTrigger>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskDeliveryQueuedNotification {
    pub context: TaskNotificationContext,
    pub delivery: TaskDelivery,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_preview: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskDeliveryStartedNotification {
    pub context: TaskNotificationContext,
    pub delivery: TaskDelivery,
    pub attempt: TaskDeliveryAttempt,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskDeliveryDeliveredNotification {
    pub context: TaskNotificationContext,
    pub delivery: TaskDelivery,
    pub attempt: TaskDeliveryAttempt,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskDeliveryFailedNotification {
    pub context: TaskNotificationContext,
    pub delivery: TaskDelivery,
    pub attempt: TaskDeliveryAttempt,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskDeliveryCancelledNotification {
    pub context: TaskNotificationContext,
    pub delivery: TaskDelivery,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskUserNotificationDeliveredNotification {
    pub notification_id: String,
    pub workspace_id: String,
    pub recipient_principal_id: String,
    pub task_id: String,
    pub run_id: String,
    pub delivery_id: String,
    /// Exact immutable author of an agent-produced result. Scheduler/system
    /// diagnostics leave this absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<crate::AgentPresentationSnapshot>,
    /// Canonical delivery receipt committed with the exact-recipient inbox
    /// row. It is opaque to clients but preserves reconnect-safe provenance.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_action_receipt_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<PublicTaskResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<PublicTaskFailure>,
    pub created_at: i64,
}

/// One saved terminal run in the current user's workspace inbox. Contains no
/// execution-thread identity, raw failure, HTML, or full result payload.
#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskCompletionInboxEntry {
    pub workspace_id: String,
    pub task_id: String,
    pub run_id: String,
    pub title: String,
    pub thread_id: String,
    pub thread_title: String,
    pub status: TaskRunStatus,
    pub completed_at: i64,
    /// Exact server keyset ordering key. Empty only for legacy servers.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub completed_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_at: Option<i64>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskCompletionInboxListParams {
    pub workspace_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskCompletionInboxListResponse {
    pub entries: Vec<TaskCompletionInboxEntry>,
    pub unread_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Exact visible semantic task rows and final result turns, bounded to one viewport.
#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskCompletionInboxViewedParams {
    pub workspace_id: String,
    pub thread_id: String,
    pub run_ids: Vec<String>,
    /// Terminal status rows only; final messages use their exact item identity.
    pub result_turn_ids: Vec<String>,
    #[serde(default)]
    pub result_items: Vec<TaskCompletionInboxViewedResult>,
}

/// A final visible message, distinguished from other messages in the same Turn.
#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskCompletionInboxViewedResult {
    pub turn_id: String,
    pub item_id: String,
}
impl TaskCompletionInboxViewedResult {
    pub fn proof_key(&self) -> String {
        format!("item:{}\0{}", self.turn_id, self.item_id)
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskCompletionInboxEntryParams {
    pub workspace_id: String,
    pub run_id: String,
}

/// An invalidation only: clients reload authoritative rows and count.
#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskCompletionInboxChangedNotification {
    pub workspace_id: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskCompletionInboxEntryResponse {
    pub entry: TaskCompletionInboxEntry,
    pub unread_count: u64,
}

/// Durable exact-recipient Task notification returned by the user inbox.
///
/// The websocket notification is only a live invalidation hint. This record is
/// the reconnect-safe source of truth and deliberately contains only the
/// collaborator-safe Task projection.
#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskUserNotification {
    pub notification_id: String,
    pub workspace_id: String,
    pub task_id: String,
    pub run_id: String,
    pub delivery_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<crate::AgentPresentationSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_action_receipt_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<PublicTaskResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<PublicTaskFailure>,
    pub created_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acknowledged_at: Option<i64>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskUserNotificationListParams {
    pub workspace_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskUserNotificationListResponse {
    #[serde(default)]
    pub notifications: Vec<TaskUserNotification>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskUserNotificationAcknowledgeParams {
    pub workspace_id: String,
    pub notification_id: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskUserNotificationAcknowledgeResponse {
    pub notification: TaskUserNotification,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskTreeChangedNotification {
    pub context: TaskNotificationContext,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskRecoveredNotification {
    pub context: TaskNotificationContext,
    pub recovered_at: i64,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskTurnItem {
    /// Presentation only. A linked child runs on a different Gateway, so the
    /// parent's actor and local provider catalog cannot identify its executor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_author: Option<crate::TurnAuthorSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub linked: Option<crate::linked_tasks::LinkedTaskView>,
    pub id: String,
    pub task_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_task_id: Option<String>,
    pub title: String,
    pub status: TaskStatus,
    #[serde(default)]
    pub attachment: TaskAttachmentMode,
    pub trigger_kind: TaskTriggerKind,
    pub executor_kind: TaskExecutorKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_role: Option<String>,
    pub depth: i64,
    pub max_depth: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_fire_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress_preview: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_preview: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_preview: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<i64>,
    pub created_at: i64,
    pub updated_at: i64,
}

impl TaskTurnItem {
    /// A direct human launch is the only linked root. Agent delegation always
    /// increments depth, so its cards remain in the delegating turn's Work.
    pub fn is_linked_composer_task(&self) -> bool {
        self.linked.is_some()
            && self.depth == 0
            && self.attachment == TaskAttachmentMode::Detached
            && self.trigger_kind == TaskTriggerKind::Immediate
    }
}

#[cfg(test)]
mod tests {
    use super::{
        TaskAgentSpec, TaskEventPayload, TaskExecutorKind, TaskGetResponse, TaskOwnerKind,
        TaskRescheduleReason, TaskResultReviewerKind, TaskResultReviewerRef,
        TaskRunExecutionStatus, TaskRunStatus, TaskStatus, TaskTriggerKind, TaskTriggerSpec,
        TaskTriggerStatus, TaskTurnItem, TaskWaitMode, TaskWaitResponse, TaskWaitReviewAction,
        TaskWaitRevisionBlockedReason,
    };
    use serde_json::json;

    fn task_security_cap_fixture() -> super::TaskAgentSecurityCap {
        super::TaskAgentSecurityCap {
            max_permission_profile: crate::task_permission_cap_for_mode(
                crate::TurnPermissionMode::AutoAcceptEdits,
            ),
            max_filesystem_kind: Some(crate::TurnFilesystemSandboxKind::Restricted),
            max_filesystem_entries: vec![crate::TurnFilesystemSandboxEntry::workspace_root(
                crate::TurnFilesystemAccess::Write,
                "/workspace",
            )],
            max_network_policy: crate::TurnNetworkPolicySnapshot::disabled(),
            max_sandbox_mode: crate::TurnSandboxMode::WorkspaceWrite,
            max_process_policy: crate::TurnProcessPolicySnapshot::restricted(),
        }
    }

    #[test]
    fn task_enums_serialize_as_snake_case() {
        assert_eq!(
            serde_json::to_value(TaskExecutorKind::Agent).expect("kind should encode"),
            json!("agent")
        );
        assert_eq!(
            serde_json::to_value(TaskTriggerKind::ScheduledAt).expect("kind should encode"),
            json!("scheduled_at")
        );
        assert_eq!(
            serde_json::to_value(TaskTriggerKind::Interval).expect("kind should encode"),
            json!("interval")
        );
    }

    #[test]
    fn composer_work_round_trips_exact_launch_and_rebinds_only_execution_ids() {
        let launch = crate::TurnStartParams {
            service_mode: None,
            context_authority: None,
            context_window: None,
            agent_delegation_routes: Vec::new(),
            thread_id: "thr_parent".to_owned(),
            turn_id: "turn_planned".to_owned(),
            input: vec![
                crate::UserInput::Text {
                    text: "Inspect this exact request".to_owned(),
                    text_elements: Vec::new(),
                },
                crate::UserInput::Image {
                    url: "https://example.test/reference.png".to_owned(),
                },
            ],
            capabilities: vec![crate::TurnCapability {
                id: "mcp-server:workspace:docs".to_owned(),
                kind: crate::TurnCapabilityKind::McpServer {
                    name: "docs".to_owned(),
                    scope_kind: crate::McpScopeKind::Workspace,
                },
                label: Some("Docs".to_owned()),
            }],
            model: Some("gpt-5.4".to_owned()),
            model_provider: Some("openai".to_owned()),
            sandbox_policy: None,
            mode: Some(crate::ThreadMode::Agent),
            agent_launch: None,
            reply_to_turn_id: None,
            mentioned_principal_ids: Vec::new(),
            execution_backend: Some(crate::AgentExecutionBackend::ApiProvider {
                provider: "openai".to_owned(),
            }),
            reasoning: Some(crate::TurnReasoningSelection {
                effort: "high".to_owned(),
            }),
            permission_profile: Some(crate::TurnPermissionProfileSelection {
                mode: crate::TurnPermissionMode::AutoAcceptEdits,
            }),
            cli_runtime_options: None,
        };
        let metadata = super::TaskMetadata {
            labels: vec!["composer".to_owned()],
            data: None,
            finish_request: None,
            composer_work: Some(super::TaskComposerWork::v1(launch.clone())),
        };

        let encoded = serde_json::to_value(&metadata).expect("metadata should encode");
        assert_eq!(encoded["composerWork"]["version"], json!(1));
        assert_eq!(
            encoded["composerWork"]["launch"]["turn_id"],
            json!("turn_planned")
        );
        let decoded: super::TaskMetadata =
            serde_json::from_value(encoded).expect("metadata should decode");
        assert_eq!(decoded, metadata);

        let rebound = decoded
            .composer_work
            .expect("composer work should exist")
            .rebound_launch("thr_child", "turn_child");
        assert_eq!(rebound.thread_id, "thr_child");
        assert_eq!(rebound.turn_id, "turn_child");
        assert_eq!(rebound.input, launch.input);
        assert_eq!(rebound.capabilities, launch.capabilities);
        assert_eq!(rebound.model, launch.model);
        assert_eq!(rebound.model_provider, launch.model_provider);
        assert_eq!(rebound.execution_backend, launch.execution_backend);
        assert_eq!(rebound.reasoning, launch.reasoning);
        assert_eq!(rebound.permission_profile, launch.permission_profile);
    }

    #[test]
    fn task_delivery_result_item_identity_round_trips() {
        let item_id = super::task_delivery_result_item_id("delivery_123");
        assert_eq!(item_id, "task_delivery_result_delivery_123");
        assert_eq!(
            super::task_delivery_id_from_result_item_id(item_id.as_str()),
            Some("delivery_123")
        );
        assert_eq!(
            super::task_delivery_id_from_result_item_id("task_delivery_result_"),
            None
        );
        assert_eq!(
            super::task_delivery_id_from_result_item_id("unrelated_item"),
            None
        );
    }

    #[test]
    fn task_trigger_spec_is_tagged_by_kind() {
        let spec = TaskTriggerSpec::ScheduledAt {
            scheduled_at: 1_700_000_000,
            timezone: Some("Europe/Moscow".to_owned()),
            catch_up_policy: None,
        };

        let encoded = serde_json::to_value(&spec).expect("trigger spec should encode");
        assert_eq!(encoded["kind"], json!("scheduled_at"));
        assert_eq!(encoded["scheduled_at"], json!(1_700_000_000));
        assert_eq!(spec.kind(), TaskTriggerKind::ScheduledAt);

        let decoded: TaskTriggerSpec =
            serde_json::from_value(encoded).expect("trigger spec should decode");
        assert_eq!(decoded, spec);
    }

    #[test]
    fn task_rescheduled_without_reason_decodes_as_unknown() {
        let decoded: TaskEventPayload = serde_json::from_value(json!({
            "kind": "task_rescheduled",
            "payload": {
                "task_id": "task_1",
                "trigger": {
                    "id": "trigger_1",
                    "taskId": "task_1",
                    "status": "active",
                    "spec": {
                        "kind": "cron",
                        "cron_expr": "0 7 * * *",
                        "timezone": "Europe/Moscow"
                    },
                    "nextFireAt": 1_700_000_000,
                    "lastFireAt": 1_699_913_600,
                    "createdAt": 1_699_900_000,
                    "updatedAt": 1_699_913_600
                },
                "rescheduled_at": 1_699_913_600
            }
        }))
        .expect("legacy task/rescheduled payload without reason should decode");

        let TaskEventPayload::TaskRescheduled { reason, .. } = decoded else {
            panic!("expected task rescheduled event");
        };
        assert_eq!(reason, TaskRescheduleReason::Unknown);
    }

    #[test]
    fn task_turn_item_round_trips_with_camel_case_fields() {
        let item = TaskTurnItem {
            execution_author: None,
            linked: None,
            id: "item_1".to_owned(),
            task_id: "task_1".to_owned(),
            created_by_turn_id: Some("turn_creator".to_owned()),
            run_id: Some("run_1".to_owned()),
            parent_task_id: None,
            root_task_id: Some("task_root".to_owned()),
            title: "Check weather".to_owned(),
            status: TaskStatus::Scheduled,
            attachment: super::TaskAttachmentMode::Detached,
            trigger_kind: TaskTriggerKind::ScheduledAt,
            executor_kind: TaskExecutorKind::Agent,
            child_thread_id: None,
            child_turn_id: None,
            agent_role: Some("worker".to_owned()),
            depth: 0,
            max_depth: 3,
            next_fire_at: Some(1_700_000_000),
            progress_preview: None,
            result_preview: None,
            error_preview: None,
            started_at: Some(1_700_000_001),
            created_at: 1_700_000_000,
            updated_at: 1_700_000_000,
        };

        let encoded = serde_json::to_value(&item).expect("item should encode");
        assert_eq!(encoded["taskId"], json!("task_1"));
        assert_eq!(encoded["createdByTurnId"], json!("turn_creator"));
        assert_eq!(encoded["attachment"], json!("detached"));
        assert_eq!(encoded["triggerKind"], json!("scheduled_at"));
        assert_eq!(encoded["startedAt"], json!(1_700_000_001));

        let decoded: TaskTurnItem = serde_json::from_value(encoded).expect("item should decode");
        assert_eq!(decoded, item);
    }

    #[test]
    fn task_trigger_status_round_trips() {
        let encoded =
            serde_json::to_value(TaskTriggerStatus::Active).expect("status should encode");
        assert_eq!(encoded, json!("active"));

        let decoded: TaskOwnerKind =
            serde_json::from_value(json!("workspace")).expect("owner should decode");
        assert_eq!(decoded, TaskOwnerKind::Workspace);
    }

    #[test]
    fn waiting_review_statuses_are_nonterminal() {
        assert!(!TaskStatus::WaitingReview.is_terminal());
        assert!(!TaskRunStatus::WaitingReview.is_terminal());
        assert!(!TaskRunExecutionStatus::WaitingReview.is_terminal());
    }

    #[test]
    fn legacy_task_wait_response_without_review_fields_decodes() {
        let decoded: TaskWaitResponse = serde_json::from_value(json!({
            "completed": [],
            "failed": [],
            "cancelled": [],
            "pending": [],
            "nonWaitable": [],
            "timedOut": false,
            "totalCount": 0,
            "terminalCount": 0,
            "pendingCount": 0,
            "mode": "all_terminal"
        }))
        .expect("legacy task wait response should decode");

        assert!(decoded.review_required.is_empty());
        assert_eq!(decoded.review_required_count, 0);
        assert_eq!(decoded.mode, TaskWaitMode::AllTerminal);
    }

    #[test]
    fn phase_12_task_wait_review_response_round_trips() {
        let decoded: TaskWaitResponse = serde_json::from_value(json!({
            "completed": [],
            "failed": [],
            "cancelled": [],
            "reviewRequired": [{
                "item": {
                    "task": {
                        "id": "task_review00000001",
                        "workspaceId": "workspace_default",
                        "ownerKind": "thread",
                        "ownerId": "thread_parent000001",
                        "executorKind": "agent",
                        "status": "waiting_review",
                        "title": "Review child work",
                        "goal": "Produce a result",
                        "priority": 0,
                        "revision": 1,
                        "createdAt": 10,
                        "updatedAt": 20
                    },
                    "childThreadId": "thread_child0000001",
                    "childTurnId": "turn_child000000001"
                },
                "candidate": {
                    "id": "candidate_review_0001",
                    "taskId": "task_review00000001",
                    "runId": "run_review000000001",
                    "taskRunTurnId": "task_run_turn_000001",
                    "threadId": "thread_child0000001",
                    "turnId": "turn_child000000001",
                    "round": 0,
                    "status": "pending_review",
                    "result": {
                        "summary": "done",
                        "data": {
                            "kind": "string",
                            "value": "result"
                        }
                    },
                    "summary": "done",
                    "diagnostics": [],
                    "createdAt": 30,
                    "updatedAt": 30
                },
                "maxRevisionRounds": 2,
                "remainingRevisionRounds": 1,
                "allowedActions": ["task_accept", "task_revise", "task_cancel"]
            }],
            "pending": [],
            "nonWaitable": [],
            "timedOut": false,
            "totalCount": 1,
            "terminalCount": 0,
            "pendingCount": 0,
            "reviewRequiredCount": 1,
            "nonWaitableCount": 0,
            "mode": "all_terminal_or_review_required"
        }))
        .expect("review task wait response should decode");

        assert_eq!(decoded.review_required_count, 1);
        assert_eq!(
            decoded.review_required[0].candidate.summary.as_deref(),
            Some("done")
        );
        assert_eq!(
            decoded.review_required[0].allowed_actions,
            vec![
                TaskWaitReviewAction::TaskAccept,
                TaskWaitReviewAction::TaskRevise,
                TaskWaitReviewAction::TaskCancel,
            ]
        );
        assert_eq!(decoded.mode, TaskWaitMode::AllTerminalOrReviewRequired);

        let encoded = serde_json::to_value(&decoded).expect("response should encode");
        assert_eq!(encoded["reviewRequiredCount"], json!(1));
        assert_eq!(
            encoded["reviewRequired"][0]["allowedActions"],
            json!(["task_accept", "task_revise", "task_cancel"])
        );
    }

    #[test]
    fn phase_12_task_get_response_decodes_candidate_and_review_history() {
        let task = json!({
            "id": "task_review00000001",
            "workspaceId": "workspace_default",
            "ownerKind": "thread",
            "ownerId": "thread_parent000001",
            "createdByThreadId": "thread_parent000001",
            "createdByTurnId": "turn_parent0000001",
            "executorKind": "agent",
            "status": "waiting_review",
            "title": "Review child work",
            "goal": "Produce a result",
            "priority": 0,
            "revision": 1,
            "createdAt": 10,
            "updatedAt": 20
        });
        let candidate = json!({
            "id": "candidate_review0001",
            "taskId": "task_review00000001",
            "runId": "run_review000000001",
            "taskRunTurnId": "run_turn_initial001",
            "threadId": "thread_child0000001",
            "turnId": "turn_child000000001",
            "round": 0,
            "status": "pending_review",
            "result": {
                "summary": "child result",
                "data": {
                    "kind": "string",
                    "value": "result body"
                }
            },
            "summary": "child result",
            "diagnostics": ["schema matched"],
            "createdAt": 20,
            "updatedAt": 20
        });

        let decoded: TaskGetResponse = serde_json::from_value(json!({
            "task": task,
            "triggers": [],
            "runs": [],
            "agentSpecs": [],
            "dependencies": [],
            "writeLocks": [],
            "threadLineage": [],
            "taskRunThreadBindings": [],
            "taskRunTurns": [{
                "id": "run_turn_initial001",
                "taskId": "task_review00000001",
                "runId": "run_review000000001",
                "executionId": null,
                "threadId": "thread_child0000001",
                "turnId": "turn_child000000001",
                "kind": "initial",
                "round": 0,
                "sequence": 0,
                "status": "candidate_created",
                "createdAt": 10,
                "startedAt": 11,
                "completedAt": 20
            }, {
                "id": "run_turn_revision01",
                "taskId": "task_review00000001",
                "runId": "run_review000000001",
                "executionId": null,
                "threadId": "thread_child0000001",
                "turnId": "turn_child000000002",
                "kind": "revision",
                "round": 1,
                "sequence": 1,
                "status": "in_progress",
                "requestedByCandidateId": "candidate_review0001",
                "requestedByReviewEventId": "review_event0000001",
                "createdAt": 21,
                "startedAt": 22
            }],
            "resultCandidates": [candidate],
            "resultReviewEvents": [{
                "id": "review_event0000001",
                "candidateId": "candidate_review0001",
                "taskId": "task_review00000001",
                "runId": "run_review000000001",
                "taskRunTurnId": "run_turn_initial001",
                "reviewerKind": "review_agent",
                "reviewer": {
                    "kind": "agent_execution",
                    "id": "R00000000000000000001"
                },
                "reviewerThreadId": "thread_reviewer0001",
                "reviewerTurnId": "turn_reviewer00001",
                "eventKind": "advisory",
                "decision": "request_changes",
                "feedbackText": "tighten the result",
                "nextTaskRunTurnId": "run_turn_revision01",
                "createdAt": 21
            }]
        }))
        .expect("task get response should decode candidate and review history");

        assert_eq!(decoded.task_run_turns.len(), 2);
        assert_eq!(decoded.result_candidates[0].id, "candidate_review0001");
        assert_eq!(
            decoded.result_review_events[0].reviewer_kind,
            TaskResultReviewerKind::ReviewAgent
        );
    }

    #[test]
    fn task_wait_review_blocked_reason_serializes_as_snake_case() {
        assert_eq!(
            serde_json::to_value(TaskWaitRevisionBlockedReason::MaxRevisionRoundsReached)
                .expect("blocked reason should encode"),
            json!("max_revision_rounds_reached")
        );
    }

    #[test]
    fn task_result_reviewer_ref_keeps_exact_agent_identity() {
        let reviewer = TaskResultReviewerRef::AgentExecution(
            crate::AgentExecutionId::new("R00000000000000000001")
                .expect("valid reviewer execution id"),
        );
        assert_eq!(
            serde_json::to_value(&reviewer).expect("reviewer ref should encode"),
            json!({
                "kind": "agent_execution",
                "id": "R00000000000000000001"
            })
        );
        assert!(
            serde_json::from_value::<TaskResultReviewerRef>(json!({
                "kind": "principal",
                "id": "alice"
            }))
            .is_err()
        );
    }

    #[test]
    fn task_security_cap_round_trips_in_agent_spec_event() {
        let security_cap = task_security_cap_fixture();
        let agent_spec = TaskAgentSpec {
            id: "agent_spec_security01".to_owned(),
            task_id: "task_security00001".to_owned(),
            run_id: Some("run_security000001".to_owned()),
            agent_role: Some("worker".to_owned()),
            agent_nickname: Some("Worker".to_owned()),
            model: Some("test-model".to_owned()),
            model_provider: Some("openai".to_owned()),
            prompt: super::TaskAgentPrompt {
                goal: "Do work".to_owned(),
                instructions: Vec::new(),
                input: None,
                output_instructions: None,
            },
            context_policy: None,
            tool_policy: None,
            permission_cap: Some(crate::task_permission_cap_for_mode(
                crate::TurnPermissionMode::AutoAcceptEdits,
            )),
            security_cap: Some(security_cap.clone()),
            result_contract: None,
            review_policy: None,
            depth: 1,
            max_depth: 3,
            created_at: 1,
            updated_at: 1,
        };
        let payload = TaskEventPayload::AgentSpecCreated {
            agent_spec: agent_spec.clone(),
        };

        let encoded = serde_json::to_value(&payload).expect("event should encode");
        assert_eq!(
            encoded["payload"]["agent_spec"]["securityCap"]["maxSandboxMode"],
            json!("workspace_write")
        );
        assert_eq!(
            encoded["payload"]["agent_spec"]["securityCap"]["maxNetworkPolicy"]["mode"],
            json!("disabled")
        );

        let decoded: TaskEventPayload =
            serde_json::from_value(encoded).expect("event should decode");
        let TaskEventPayload::AgentSpecCreated {
            agent_spec: decoded,
        } = decoded
        else {
            panic!("expected agent spec event");
        };
        assert_eq!(decoded.security_cap, Some(security_cap));
        assert_eq!(decoded, agent_spec);
    }

    #[test]
    fn revision_budget_fields_match_checked_in_schemas() {
        macro_rules! check_field {
            ($ty:ty, $file:literal, $field:literal) => {{
                let generated = serde_json::to_value(schemars::schema_for!($ty)).unwrap();
                let checked_in: serde_json::Value =
                    serde_json::from_str(include_str!(concat!("../../../schemas/", $file)))
                        .unwrap();
                let generated_field = &generated["properties"][$field];
                assert!(
                    generated_field.is_object(),
                    "missing exported field {}",
                    $field
                );
                assert_eq!(
                    generated_field, &checked_in["properties"][$field],
                    "{} in {} differs from the exported schema",
                    $field, $file,
                );
            }};
        }

        check_field!(
            super::TaskAgentReviewPolicy,
            "task_agent_review_policy.json",
            "unlimitedRevisionRounds"
        );
        check_field!(
            super::TaskWaitReviewItem,
            "task_wait_review_item.json",
            "unlimitedRevisionRounds"
        );
        check_field!(
            super::PublicTaskWaitReviewItem,
            "public_task_wait_review_item.json",
            "unlimitedRevisionRounds"
        );
        check_field!(
            super::PublicTaskEventsResponse,
            "public_task_events_response.json",
            "operatorRevisionBudgetEvents"
        );
    }

    #[test]
    fn revision_budget_preserves_legacy_finite_policies_and_requires_explicit_patch_value() {
        let legacy = json!({
            "mode": "parent_agent",
            "maxRevisionRounds": 5,
            "requireExplicitAcceptance": true,
            "resolutionStrategy": "parent_final"
        });
        let mut policy: super::TaskAgentReviewPolicy = serde_json::from_value(legacy).unwrap();
        assert_eq!(policy.effective_max_revision_rounds(), Some(5));
        assert!(!policy.allows_revision_after(5));
        assert!(policy.run_revision_budget.is_none());
        policy.run_revision_budget = Some(super::TaskRevisionBudget {
            max_revision_rounds: None,
        });
        let persisted = serde_json::to_value(&policy).unwrap();
        assert_eq!(persisted["maxRevisionRounds"], 5);
        assert_eq!(
            persisted["runRevisionBudget"],
            json!({"maxRevisionRounds": null})
        );
        let restored: super::TaskAgentReviewPolicy = serde_json::from_value(persisted).unwrap();
        assert_eq!(restored.effective_max_revision_rounds(), None);
        assert!(restored.allows_revision_after(200));
        assert!(restored.require_explicit_acceptance);
        assert!(
            serde_json::from_value::<super::TaskRunRevisionBudgetPatch>(
                json!({"runId": "run", "budget": {}})
            )
            .is_err()
        );
        assert!(
            serde_json::from_value::<super::TaskRunRevisionBudgetPatch>(
                json!({"runId": "run", "budget": {"maxRevisionRounds": null}})
            )
            .is_ok()
        );
    }

    #[test]
    fn legacy_task_agent_spec_without_review_policy_decodes() {
        let decoded: TaskAgentSpec = serde_json::from_value(json!({
            "id": "agent_spec_legacy01",
            "taskId": "task_legacy0000001",
            "runId": null,
            "agentRole": "worker",
            "agentNickname": "Worker",
            "model": "test-model",
            "modelProvider": "openai",
            "prompt": {
                "goal": "Do work",
                "instructions": [],
                "input": null,
                "outputInstructions": null
            },
            "contextPolicy": null,
            "toolPolicy": null,
            "resultContract": null,
            "depth": 1,
            "maxDepth": 3,
            "createdAt": 1,
            "updatedAt": 1
        }))
        .expect("legacy task agent spec should decode");

        assert!(decoded.review_policy.is_none());
        assert!(decoded.security_cap.is_none());
    }
}
