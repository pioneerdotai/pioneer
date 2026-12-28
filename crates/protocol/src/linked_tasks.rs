//! Private, operation-specific payloads on an authenticated Gateway link.
//! Neither peer's local pairing key, database credentials nor session cross it.
use crate::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LinkedTaskTarget {
    pub gateway_id: String,
    pub publication_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LinkedTaskView {
    pub reference_id: String,
    pub gateway_name: String,
    pub run_id: Option<String>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct RuntimeTools {
    pub skills: bool,
    pub mcp: bool,
}
/// A read of a single picker section. Installation IDs are meaningful only
/// in the workspace resolved from the authenticated publication.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ResourceSection {
    #[schemars(skip)]
    RuntimeSupport,
    Skills,
    Plugins,
    Apps,
    McpServers,
    McpTools {
        server_id: String,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ResourceRow {
    Runtime {
        id: String,
        skills: bool,
        mcp: bool,
    },
    Skill(Box<SkillListItem>),
    Pack(SkillPackInstallationItem),
    Package(Box<PluginItem>),
    Mcp {
        server_id: String,
        name: String,
        scope: McpScopeKind,
        label: String,
        tools_count: usize,
        tool: Option<String>,
        description: String,
    },
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ResourceRequest {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub selected: Vec<TurnCapability>,
    /// Canonical server key -> installation ID. A reinstall is a new selection.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub installations: std::collections::BTreeMap<String, String>,
}
impl ResourceRequest {
    pub fn is_empty(&self) -> bool {
        self.selected.is_empty() && self.installations.is_empty()
    }
}

/// Discovery is scoped to an authorized conversation, including an unmaterialized draft.
#[derive(Clone, Debug, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ComposerTargetsParams {
    pub thread_id: String,
    #[serde(default)]
    pub gateway_id: Option<String>,
    #[serde(default)]
    pub publication_id: Option<String>,
    /// Older clients decode model options strictly. Opt in only for the picker.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub model_presentation: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resources: Option<ResourceSection>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ComposerGateway {
    pub machine: gateway_links::Machine,
    pub status: gateway_links::Status,
    pub supported: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub resources: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ComposerExecutor {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_tools: Option<RuntimeTools>,
    pub identity: AgentIdentityId,
    pub name: String,
    pub executor: AgentToolExecutorModels,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ComposerTargets {
    pub gateways: Vec<ComposerGateway>,
    pub workspaces: Vec<gateway_links::Space>,
    pub executors: Vec<ComposerExecutor>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rows: Vec<ResourceRow>,
}

/// A distinct RPC method prevents legacy peers from ignoring the destination
/// and accidentally executing a request locally.
#[derive(Clone, Debug, Serialize, Deserialize, schemars::JsonSchema)]
pub struct LinkedComposerStart {
    #[serde(default, skip_serializing_if = "ResourceRequest::is_empty")]
    pub resources: ResourceRequest,
    pub target: LinkedTaskTarget,
    pub identity: AgentIdentityId,
    #[serde(flatten)]
    pub turn: TurnStartParams,
}

// The local link identity is supplied by the authenticated session. Request
// ids and consumer grants are only meaningful inside that particular link.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TaskAddress {
    pub request_id: String,
    pub grant_id: String,
    pub publication: String,
    pub scope_id: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskLaunch {
    #[serde(default, skip_serializing_if = "ResourceRequest::is_empty")]
    pub resources: ResourceRequest,
    pub initiator: PrincipalId,
    pub source_session: AuthSessionId,
    pub source_root: String,
    pub actions: Vec<String>,
    pub params: TaskCreateParams,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub creator: Option<AgentPresentationSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub composer: Option<ComposerSource>,
    /// Attribution on the source only. The destination admits a separate graph.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub creator_graph_root: Option<AgentExecutionId>,
    pub source_depth: i64,
    pub context: Vec<serde_json::Value>,
    pub source_permissions: TurnPermissionProfileSnapshot,
    pub backend: Option<AgentExecutionBackend>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ComposerSource {
    pub author: TurnAuthorSnapshot,
    pub mode: ThreadMode,
    pub input: Vec<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskRequest {
    pub address: TaskAddress,
    pub operation: TaskOperation,
}

#[derive(Serialize, Deserialize)]
#[serde(
    rename_all = "snake_case",
    tag = "kind",
    content = "payload",
    deny_unknown_fields
)]
pub enum TaskOperation {
    Foreground(Box<ForegroundOperation>),
    Create(Box<TaskLaunch>),
    State,
    /// Resolve an ambiguous dispatch and close admission if it never committed.
    ResolveAttached,
    Detach,
    CancelAttached,
    Terminal {
        delivery_id: String,
        state: Box<TaskState>,
    },
    RunNow {
        action_id: String,
    },
    Review {
        reviewer: Box<AgentPresentationSnapshot>,
        thread_id: String,
        turn_id: String,
        operation: Box<ReviewOperation>,
    },
    Cancel {
        run_id: Option<String>,
    },
    Revoke,
    Observe {
        run_id: String,
        subscribe: bool,
    },
    Pending {
        run_id: String,
    },
    Timeline {
        run_id: String,
        page: ThreadTimelinePageParams,
    },
    Work {
        run_id: String,
        page: TurnWorkPageParams,
    },
    Items {
        run_id: String,
        page: TurnWorkItemsGetParams,
    },
    Permission {
        actor: ReplyActor,
        run_id: String,
        response: TurnPermissionRequestRespondParams,
    },
    CliPermission {
        actor: ReplyActor,
        run_id: String,
        response: CLIRuntimeRequestRespondParams,
    },
    Update {
        run_id: String,
        update: Box<TaskUpdate>,
    },
    ReadTurn {
        run_id: String,
        turn_id: String,
    },
    StopTurn {
        run_id: String,
        turn_id: String,
    },
    Changed {
        run_id: Option<String>,
    },
    Deliver(Box<LinkedTaskResult>),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LinkedTaskResult {
    pub run_anchor: Option<TaskTurnItem>,
    pub delivery_id: String,
    pub run_id: String,
    pub result: Option<TaskResult>,
    pub error: Option<TaskError>,
}

/// The public projection of one immediate Task. Result bodies are read via
/// Review::Read. A review embeds its own item, never a second copy.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum AttachedObservation {
    Item {
        item: PublicTaskWaitItem,
        accepted: Option<String>,
    },
    Review(Box<PublicTaskWaitReviewItem>),
}

impl AttachedObservation {
    pub fn item(&self) -> &PublicTaskWaitItem {
        match self {
            Self::Item { item, .. } => item,
            Self::Review(review) => &review.item,
        }
    }
    pub fn candidate(&self) -> Option<&str> {
        match self {
            Self::Item { accepted, .. } => accepted.as_deref(),
            Self::Review(review) => Some(&review.candidate.id),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observation: Option<Box<AttachedObservation>>,
    pub run_status: Option<TaskStatus>,
    pub task_id: String,
    pub revision: i64,
    pub anchor: TaskTurnItem,
    pub webhook_url: Option<String>,
    pub candidate_id: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(
    rename_all = "snake_case",
    tag = "kind",
    content = "payload",
    deny_unknown_fields
)]
pub enum ReviewOperation {
    Read {
        candidate_id: String,
        cursor: Option<String>,
        max_bytes: usize,
    },
    Accept(TaskAcceptParams),
    Revise(TaskReviseParams),
}

#[derive(Serialize, Deserialize)]
#[serde(
    rename_all = "snake_case",
    tag = "kind",
    content = "payload",
    deny_unknown_fields
)]
pub enum TaskReply {
    Foreground(Box<ForegroundReceipt>),
    AdmissionClosed,
    Accepted(Box<TaskState>),
    State(Box<TaskState>),
    Open(Box<Thread>),
    Turn(Box<Turn>),
    Run(String),
    Candidate(Box<PublicTaskResultReadResponse>),
    Timeline(Box<ThreadTimelinePageResponse>),
    Work(Box<TurnWorkPageResponse>),
    Items(Box<TurnWorkItemsGetResponse>),
    Permission(Box<TurnPermissionRequestRespondResponse>),
    CliPermission(Box<CLIRuntimeRequestRespondResponse>),
    Pending {
        native: Vec<TurnPermissionRequestOpenedNotification>,
        cli: Vec<CLIRuntimeRequestOpenedNotification>,
    },
    Delivered(String),
    Ack,
}

#[derive(Serialize, Deserialize)]
#[serde(
    rename_all = "snake_case",
    tag = "kind",
    content = "payload",
    deny_unknown_fields
)]
pub enum TaskUpdate {
    Turn(Box<Turn>),
    NativeOpened(TurnPermissionRequestOpenedNotification),
    NativeClosed(TurnPermissionRequestResolvedNotification),
    CliOpened(CLIRuntimeRequestOpenedNotification),
    CliClosed(CLIRuntimeRequestResolvedNotification),
    Blocks(ThreadTimelineBlocksChangedNotification),
    Items(TurnWorkItemsChangedNotification),
    Work(TurnWorkStateChangedNotification),
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplyActor {
    pub principal_id: PrincipalId,
    pub session_id: AuthSessionId,
    pub request: RequestId,
}

impl TaskLaunch {
    /// A linked agent delegates under its exact execution. An interactive
    /// submission starts a fresh graph with the source principal as author.
    pub fn valid_source(&self) -> bool {
        match (&self.creator, &self.creator_graph_root, &self.composer) {
            (Some(_), Some(_), None) => self.source_depth >= 0,
            (None, None, Some(source)) => {
                self.source_depth == 0
                    && source.author.actor == PersistedActorRef::Principal(self.initiator.clone())
                    && source.author.agent.is_none()
                    && source.author.cli_runtime_kind.is_none()
                    && !source.author.display_name.trim().is_empty()
                    && source.mode.uses_text_model()
                    && source.input.iter().any(|text| !text.trim().is_empty())
                    && matches!(self.params.trigger.spec, TaskTriggerSpec::Immediate)
                    && self.params.lifecycle_policy.as_ref().is_some_and(|policy| {
                        policy.attachment == TaskAttachmentMode::Detached
                            && policy.completion == TaskCompletionBehavior::CompleteOnTerminalRun
                    })
                    && self.params.agent_spec.as_ref().is_some_and(|spec| {
                        spec.tool_policy.is_none()
                            && spec.review_policy.is_none()
                            && spec.prompt.input.is_none()
                            && spec.prompt.instructions.is_empty()
                    })
            }
            _ => false,
        }
    }

    pub fn creator_id(&self) -> String {
        self.creator
            .as_ref()
            .map(|c| c.agent_execution_id.to_string())
            .unwrap_or_else(|| self.initiator.to_string())
    }

    pub fn execution_depth(&self) -> Option<i64> {
        self.source_depth
            .checked_add(i64::from(self.composer.is_none()))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ForegroundLaunch {
    #[serde(default, skip_serializing_if = "ResourceRequest::is_empty")]
    pub resources: ResourceRequest,
    pub run_id: Option<String>,
    pub source_thread: String,
    pub source_root: String,
    pub author: TurnAuthorSnapshot,
    pub session: AuthSessionId,
    pub actions: Vec<String>,
    pub identity: Option<AgentIdentityId>,
    pub turn: TurnStartParams,
    pub permissions: TurnPermissionProfileSnapshot,
    pub security_cap: TaskAgentSecurityCap,
    pub context: Vec<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub source_skills: Vec<TurnSkillCapabilitySummary>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub source_packs: Vec<TurnSkillPackCapabilitySummary>,
    pub execute_at_source: bool,
}

#[derive(Serialize, Deserialize)]
pub enum ForegroundOperation {
    Revoke {
        turn_id: String,
    },
    Interaction {
        turn_id: String,
        update: Box<TaskUpdate>,
    },
    Reply {
        turn_id: String,
        actor: ReplyActor,
        answer: Box<ForegroundAnswer>,
    },
    Start(Box<ForegroundLaunch>),
    State {
        turn_id: String,
    },
    Stop {
        turn_id: String,
    },
    Progress(Box<ForegroundReceipt>),
    Acknowledge {
        turn_id: String,
    },
}

impl TurnAuthorSnapshot {
    /// A peer can supply presentation for its executor, never a user's identity.
    pub fn is_execution_author(&self) -> bool {
        !self.display_name.trim().is_empty()
            && match (&self.actor, &self.agent) {
                (PersistedActorRef::AgentExecution(id), Some(agent)) => {
                    id == &agent.agent_execution_id
                }
                (PersistedActorRef::System, None) => self.cli_runtime_kind.is_some(),
                _ => false,
            }
    }
}

#[derive(Serialize, Deserialize)]
pub struct ForegroundReceipt {
    /// The executor's timeline identity, distinct from the human turn author.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_author: Option<TurnAuthorSnapshot>,
    pub turn: Turn,
    pub context: Vec<serde_json::Value>,
    pub items: Vec<TurnItem>,
}

#[derive(Serialize, Deserialize)]
pub enum ForegroundAnswer {
    Native(TurnPermissionRequestRespondParams),
    Cli(CLIRuntimeRequestRespondParams),
}
