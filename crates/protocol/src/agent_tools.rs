//! Model-facing agent tools.
//!
//! The model selects admitted identities and either exact profiles or catalog
//! provider/model IDs. The server resolves those choices to immutable execution
//! facts. Credentials, host paths and runtime sessions never enter this surface.

use crate::{
    AgentAuthoredInput, AgentExecutionProfileBackend, AgentExecutionProfileId,
    AgentExecutionProfileSelection, AgentIdentityId, AgentIdentitySelection, AgentReviewDecision,
    AgentStartOptionsProjection, AgentTaskControl,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use std::collections::BTreeSet;

/// Names exposed to a model.  These are intentionally distinct from internal
/// service methods and contain no provider-specific tool names.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum AgentModelToolName {
    #[serde(rename = "threads_start_options", alias = "agent_start_options")]
    AgentStartOptions,
    #[serde(rename = "threads_identity_models_list")]
    IdentityModelsList,
    SendMessage,
    CreateThread,
    #[serde(rename = "threads_turn_start", alias = "start_agent")]
    StartAgent,
    CreateTask,
    ScheduleTask,
    ReviewTask,
    ControlTask,
    Wait,
    Result,
}

impl AgentModelToolName {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AgentStartOptions => "threads_start_options",
            Self::IdentityModelsList => "threads_identity_models_list",
            Self::SendMessage => "thread_message_send",
            Self::CreateThread => "thread_create",
            Self::StartAgent => "threads_turn_start",
            Self::CreateTask => "task_create",
            Self::ScheduleTask => "task_schedule",
            Self::ReviewTask => "task_review",
            Self::ControlTask => "task_control",
            Self::Wait => "task_wait",
            Self::Result => "task_result",
        }
    }
}

/// Capability gates are evaluated by the server before a tool is projected.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum AgentToolCapability {
    MessageCreate,
    ThreadCreate,
    ChildStart,
    TaskCreate,
    TaskSchedule,
    TaskReview,
    TaskControl,
    TaskObserve,
    ResultRead,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentToolIdentityOption {
    pub id: AgentIdentityId,
    pub display_name: String,
    pub nickname: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub avatar_revision: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role_label: Option<String>,
    pub source_kind: crate::AgentIdentitySourceKind,
}

/// Deliberately contains only a backend class.  Runtime instance IDs and
/// provider/model configuration remain server-side implementation details.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentToolBackendKind {
    Api,
    Cli,
    Acp,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentToolProfileOption {
    pub id: AgentExecutionProfileId,
    pub compatible_identity_ids: Vec<AgentIdentityId>,
    pub backend: AgentToolBackendKind,
    #[serde(default)]
    pub allowed_reasoning: Vec<crate::TurnReasoningSelection>,
    #[serde(default)]
    pub allowed_permission_profiles: Vec<crate::TurnPermissionMode>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentToolOptionsProjection {
    pub identities: Vec<AgentToolIdentityOption>,
    pub profiles: Vec<AgentToolProfileOption>,
    pub inherit_parent_identity_available: bool,
    pub default_pioneer_identity_available: bool,
    pub derived_ephemeral_identity_available: bool,
    pub inherit_parent_profile_available: bool,
    #[serde(default)]
    pub allowed_skill_ids: Vec<crate::SkillId>,
    #[serde(default)]
    pub allowed_mcp_server_ids: Vec<String>,
    pub max_permission_profile: crate::TurnPermissionProfileCap,
    #[serde(default)]
    pub thread_creation_options: Vec<AgentToolThreadCreationOption>,
    #[serde(default)]
    pub target_options: Vec<AgentToolTargetOption>,
    pub generation_fingerprint: String,
}

/// Read-only catalog pagination. Target and execution context are server-owned.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentStartOptionsToolInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gateway_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publication_id: Option<String>,
    #[serde(default = "default_catalog_page_limit")]
    #[schemars(range(min = 1, max = 100))]
    pub limit: u32,
    #[serde(default)]
    pub cursor: Option<String>,
}
fn default_catalog_page_limit() -> u32 {
    100
}
impl Default for AgentStartOptionsToolInput {
    fn default() -> Self {
        Self {
            gateway_id: None,
            publication_id: None,
            limit: default_catalog_page_limit(),
            cursor: None,
        }
    }
}

/// Model discovery is scoped to an identity already admitted to this execution.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentIdentityModelsToolInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gateway_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publication_id: Option<String>,
    pub identity_id: AgentIdentityId,
    #[serde(default = "default_catalog_page_limit")]
    #[schemars(range(min = 1, max = 100))]
    pub limit: u32,
    #[serde(default)]
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentIdentityModelsToolResult {
    pub identity_id: AgentIdentityId,
    /// Present on its catalog segment; oversized headers use fragments.
    pub identity: Option<AgentToolIdentityOption>,
    pub executors: Vec<AgentToolExecutorModels>,
    #[serde(default)]
    pub next_cursor: Option<String>,
    pub eof: bool,
    #[serde(default)]
    pub fragments: Vec<AgentCatalogFragment>,
}

/// Concatenate text in offset order and decode JSON to recover one catalog entry.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentCatalogFragment {
    pub collection: String,
    pub index: usize,
    pub model_index: usize,
    pub encoding: String,
    pub version: String,
    pub offset: usize,
    pub next_offset: usize,
    pub eof: bool,
    pub text: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentStartOptionsToolResult {
    pub identities: Vec<AgentToolIdentityOption>,
    pub profiles: Vec<AgentToolProfileOption>,
    pub inherit_parent_identity_available: bool,
    pub default_pioneer_identity_available: bool,
    pub derived_ephemeral_identity_available: bool,
    pub inherit_parent_profile_available: bool,
    #[serde(default)]
    pub allowed_skill_ids: Vec<crate::SkillId>,
    #[serde(default)]
    pub allowed_mcp_server_ids: Vec<String>,
    pub max_permission_profile: crate::TurnPermissionProfileCap,
    #[serde(default)]
    pub thread_creation_options: Vec<AgentToolThreadCreationOption>,
    #[serde(default)]
    pub target_options: Vec<AgentToolTargetOption>,
    pub generation_fingerprint: String,
    pub next_cursor: Option<String>,
    pub eof: bool,
    #[serde(default)]
    pub fragments: Vec<AgentCatalogFragment>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentToolExecutorModels {
    /// The providerId accepted by launch.profile.kind=model. For a CLI this
    /// identifies its configured instance, never a runtime session or secret.
    pub provider_id: String,
    pub display_name: String,
    pub backend: AgentToolBackendKind,
    pub models: Vec<AgentToolModelOption>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_model_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unavailable_reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentToolModelOption {
    pub id: String,
    pub display_name: String,
    /// Provider copy for the interactive picker. Omitted from tool results.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// None means unknown. An empty effort list does not prove lack of support.
    pub reasoning: Option<crate::ProviderModelReasoningCapabilities>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentToolThreadCreationOption {
    pub id: String,
    pub label: String,
}

/// Opaque action target projected by the server. Returned navigation IDs do
/// not replace this option or grant authority to write or launch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentToolTargetOption {
    pub id: String,
    pub label: String,
    /// Navigation identity for matching destinations, never an authorization token.
    pub thread_id: String,
    /// Current saved name; null means the thread has no name.
    pub title: Option<String>,
    /// Effective execution/route intersection, using the route action vocabulary.
    pub allowed_actions: Vec<crate::AgentRouteAction>,
}

impl AgentToolOptionsProjection {
    pub fn contains_identity(&self, id: &AgentIdentityId) -> bool {
        self.identities.iter().any(|candidate| &candidate.id == id)
    }

    pub fn contains_profile_for_identity(
        &self,
        profile_id: &AgentExecutionProfileId,
        identity_id: &AgentIdentityId,
    ) -> bool {
        self.profiles.iter().any(|profile| {
            &profile.id == profile_id
                && profile
                    .compatible_identity_ids
                    .iter()
                    .any(|candidate| candidate == identity_id)
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", tag = "kind", deny_unknown_fields)]
pub enum AgentToolIdentityChoice {
    InheritParent,
    DefaultPioneer,
    Exact {
        id: AgentIdentityId,
    },
    ServerDerivedEphemeral {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        display_name_hint: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        role_label: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", tag = "kind", deny_unknown_fields)]
pub enum AgentToolProfileChoice {
    InheritParent,
    Exact {
        id: AgentExecutionProfileId,
    },
    /// Direct, catalog-validated selection. Omitting providerId inherits the
    /// current executor when compatible; otherwise selection must be unique.
    Model {
        #[serde(rename = "modelId")]
        model_id: String,
        #[serde(
            default,
            rename = "providerId",
            skip_serializing_if = "Option::is_none"
        )]
        provider_id: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentToolLaunchSelection {
    #[serde(default)]
    pub identity: AgentToolIdentityChoice,
    #[serde(default)]
    pub profile: AgentToolProfileChoice,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<crate::TurnReasoningSelection>,
    /// Use the selected model's native default, without inheriting an effort.
    /// Mutually exclusive with reasoning. Omitted/false retains inheritance;
    /// legacy reasoning:null also retains inheritance.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub use_default_reasoning: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_profile: Option<crate::TurnPermissionProfileSelection>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skill_ids: Vec<crate::SkillId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mcp_server_ids: Vec<String>,
}

impl Default for AgentToolIdentityChoice {
    fn default() -> Self {
        Self::InheritParent
    }
}
impl Default for AgentToolProfileChoice {
    fn default() -> Self {
        Self::InheritParent
    }
}
impl Default for AgentToolLaunchSelection {
    fn default() -> Self {
        Self {
            identity: Default::default(),
            profile: Default::default(),
            reasoning: None,
            use_default_reasoning: false,
            permission_profile: None,
            skill_ids: Vec::new(),
            mcp_server_ids: Vec::new(),
        }
    }
}

impl AgentToolLaunchSelection {
    pub fn into_server_selection(self) -> crate::AgentLaunchSelection {
        crate::AgentLaunchSelection {
            agent: match self.identity {
                AgentToolIdentityChoice::InheritParent => AgentIdentitySelection::InheritParent,
                AgentToolIdentityChoice::DefaultPioneer => AgentIdentitySelection::DefaultPioneer,
                AgentToolIdentityChoice::Exact { id } => AgentIdentitySelection::Exact {
                    agent_identity_id: id,
                },
                AgentToolIdentityChoice::ServerDerivedEphemeral {
                    display_name_hint,
                    role_label,
                } => AgentIdentitySelection::ServerDerivedEphemeral {
                    display_name_hint,
                    role_label,
                },
            },
            execution: crate::AgentExecutionSelection {
                profile: match self.profile {
                    AgentToolProfileChoice::InheritParent => {
                        AgentExecutionProfileSelection::InheritParent
                    }
                    AgentToolProfileChoice::Exact { id } => {
                        AgentExecutionProfileSelection::Exact { profile_id: id }
                    }
                    AgentToolProfileChoice::Model {
                        provider_id,
                        model_id,
                    } => AgentExecutionProfileSelection::Model {
                        provider_id,
                        model_id,
                    },
                },
                // Tool defaults are resolved before admission. A native-default
                // choice persists as None alongside the exact chosen profile;
                // recovery must not interpret that None as inheritance again.
                reasoning: self.reasoning,
                permission_profile: self.permission_profile,
                skill_ids: self.skill_ids,
                mcp_server_ids: self.mcp_server_ids,
                selected_capabilities: Vec::new(),
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentSendMessageToolInput {
    pub target_option_id: String,
    pub input: AgentAuthoredInput,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentCreateThreadToolInput {
    pub option_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentStartToolInput {
    pub target_option_id: String,
    pub input: AgentAuthoredInput,
    /// Omission inherits the current execution without an options lookup.
    #[serde(default)]
    pub launch: AgentToolLaunchSelection,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentTaskToolInput {
    pub target_option_id: String,
    pub task_template_id: String,
    pub launch: AgentToolLaunchSelection,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentScheduleTaskToolInput {
    pub target_option_id: String,
    pub task_template_id: String,
    pub schedule_option_id: String,
    pub launch: AgentToolLaunchSelection,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentReviewTaskToolInput {
    pub task_id: String,
    pub decision: AgentReviewDecision,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentControlTaskToolInput {
    pub task_id: String,
    pub control: AgentTaskControl,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentWaitToolInput {
    #[schemars(length(min = 1, max = 64))]
    pub task_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 0, max = 30000))]
    pub timeout_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentResultToolInput {
    pub task_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentToolSafeResult {
    pub status: AgentToolResultStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<AgentPublicOutcome>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub receipt_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outbox_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub public_message: Option<String>,
    /// Durable references from a committed thread action. IDs do not grant access.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_result: Option<AgentThreadActionResult>,
    /// Refreshed opaque destinations after thread creation, including replay.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub target_options: Vec<AgentToolTargetOption>,
}

/// References fixed at the thread action commit, preserved on replay.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentThreadActionResult {
    pub workspace_id: String,
    /// Created conversation or the target conversation of send/start.
    pub thread_id: String,
    /// Saved message or admitted turn in threadId. For a detached launch this
    /// is the parent admission, never the executing child turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    /// Task atomically created by the shared detached launch mechanism.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    /// Execution committed for turnId in threadId by foreground admission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_id: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentToolResultStatus {
    Accepted,
    Queued,
    Completed,
    Denied,
    Failed,
}

/// Stable, non-disclosing public outcomes for agent domain operations.
/// Internal diagnostics may be more precise, but public adapters use only
/// these bounded codes and never turn target failures into an existence oracle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentPublicOutcome {
    AgentActorUnavailable,
    AgentIdentityUnavailable,
    AgentIdentityRevisionStale,
    AgentExecutionStale,
    AgentExecutionProfileUnavailable,
    AgentExecutionSelectionNotAllowed,
    AgentNicknameUnavailable,
    AgentActionNotAllowed,
    AgentRouteRequired,
    AgentRouteRevoked,
    AgentRouteExpired,
    AgentDestinationUnavailable,
    AgentContextExportDenied,
    AgentActionConflict,
    AgentActionAlreadyCommitted,
    AgentRecoveryQuarantined,
    AgentWorkQueued,
    AgentWorkQueueFull,
    AgentWorkGraphLimitExceeded,
    AgentActionPayloadLimitExceeded,
    AgentRuntimeIntegrityLost,
}

impl AgentPublicOutcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AgentActorUnavailable => "agent_actor_unavailable",
            Self::AgentIdentityUnavailable => "agent_identity_unavailable",
            Self::AgentIdentityRevisionStale => "agent_identity_revision_stale",
            Self::AgentExecutionStale => "agent_execution_stale",
            Self::AgentExecutionProfileUnavailable => "agent_execution_profile_unavailable",
            Self::AgentExecutionSelectionNotAllowed => "agent_execution_selection_not_allowed",
            Self::AgentNicknameUnavailable => "agent_nickname_unavailable",
            Self::AgentActionNotAllowed => "agent_action_not_allowed",
            Self::AgentRouteRequired => "agent_route_required",
            Self::AgentRouteRevoked => "agent_route_revoked",
            Self::AgentRouteExpired => "agent_route_expired",
            Self::AgentDestinationUnavailable => "agent_destination_unavailable",
            Self::AgentContextExportDenied => "agent_context_export_denied",
            Self::AgentActionConflict => "agent_action_conflict",
            Self::AgentActionAlreadyCommitted => "agent_action_already_committed",
            Self::AgentRecoveryQuarantined => "agent_recovery_quarantined",
            Self::AgentWorkQueued => "agent_work_queued",
            Self::AgentWorkQueueFull => "agent_work_queue_full",
            Self::AgentWorkGraphLimitExceeded => "agent_work_graph_limit_exceeded",
            Self::AgentActionPayloadLimitExceeded => "agent_action_payload_limit_exceeded",
            Self::AgentRuntimeIntegrityLost => "agent_runtime_integrity_lost",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentModelToolCatalogEntry {
    pub name: AgentModelToolName,
    pub description: String,
    pub parameters: JsonValue,
    pub capability: AgentToolCapability,
}

/// The shared options definition; callers still project its capability.
pub fn agent_start_options_catalog_entry() -> AgentModelToolCatalogEntry {
    AgentModelToolCatalogEntry {
        name: AgentModelToolName::AgentStartOptions,
        capability: AgentToolCapability::ChildStart,
        description: "For linked machines, read linkedGateways, then pass gatewayId to list shared workspaces, or gatewayId and publicationId for their agents. Use matching identity_models_list with both IDs and identityId. Only task_create can target a linked identity. Pass gatewayId and publicationId with its exact identity and model. Immediate linked work is attached to the current turn by default. Use background=true only for independent work. Use task_wait for attached work or task_detach to continue it in the background. Report unavailable catalogs separately. List permitted identity, execution profile, thread creation, and target options. Use these when explicitly selecting a task launch or a thread action; options do not grant permission to execute it. Follow nextCursor with the same limit until eof; arrays are page segments. Catalog changes require restarting. Oversized entries use fragments: concatenate text by offsets, then decode JSON.".to_owned(),
        parameters: schema::<AgentStartOptionsToolInput>(),
    }
}

pub fn agent_turn_start_catalog_entry() -> AgentModelToolCatalogEntry {
    AgentModelToolCatalogEntry {
        name: AgentModelToolName::StartAgent,
        capability: AgentToolCapability::ChildStart,
        description: "Start an Agent-turn in a permitted thread. Omit launch to inherit the current identity, executor, model and reasoning. For explicit models use threads_identity_models_list. Set launch.useDefaultReasoning=true to use the selected model's native default without inheriting effort; do not combine it with launch.reasoning. Use task_create for task delegation and attached subagents.".to_owned(),
        parameters: schema::<AgentStartToolInput>(),
    }
}

pub fn agent_identity_models_catalog_entry() -> AgentModelToolCatalogEntry {
    AgentModelToolCatalogEntry {
        name: AgentModelToolName::IdentityModelsList,
        capability: AgentToolCapability::ChildStart,
        description: "For a linked agent pass gatewayId and publicationId from start_options with its identityId. Use linked results only with task_create and the same gatewayId and publicationId. List the admitted executors and models for an available identity, with per-model reasoning metadata. Select a model with launch.profile={kind: model, providerId, modelId}; identity uses launch.identity={kind: exact, id}. Set launch.useDefaultReasoning=true to avoid inheriting an effort, including for models without reasoning controls. Catalogs do not grant launch authority. Follow nextCursor with the same identityId and limit until eof; an executor may continue its models across pages. identityId is stable; the identity header appears on its segment or through fragments. Catalog changes require restarting. Concatenate oversized entry fragments by offsets and decode JSON.".to_owned(),
        parameters: schema::<AgentIdentityModelsToolInput>(),
    }
}

/// Build the capability-filtered tool catalog. No entry is returned for a
/// missing capability; callers must not pretend an unavailable action succeeded.
pub fn project_agent_model_tool_catalog(
    capabilities: &BTreeSet<AgentToolCapability>,
    options: Option<&AgentToolOptionsProjection>,
) -> Vec<AgentModelToolCatalogEntry> {
    let mut entries = Vec::new();
    let mut push = |name: AgentModelToolName,
                    capability: AgentToolCapability,
                    description: &str,
                    parameters: JsonValue| {
        if capabilities.contains(&capability) {
            entries.push(AgentModelToolCatalogEntry {
                name,
                description: description.to_owned(),
                parameters,
                capability,
            });
        }
    };
    push(
        AgentModelToolName::SendMessage,
        AgentToolCapability::MessageCreate,
        "Post an agent-authored message to a permitted thread without starting a turn.",
        schema::<AgentSendMessageToolInput>(),
    );
    push(
        AgentModelToolName::CreateThread,
        AgentToolCapability::ThreadCreate,
        "Create a thread using a server-approved thread creation option. This does not start an Agent-turn.",
        schema::<AgentCreateThreadToolInput>(),
    );
    if options.is_some() {
        let models = agent_identity_models_catalog_entry();
        push(
            models.name,
            models.capability,
            &models.description,
            models.parameters,
        );
        let entry = agent_start_options_catalog_entry();
        push(
            entry.name,
            entry.capability,
            &entry.description,
            entry.parameters,
        );
    }
    if options.is_some() {
        let entry = agent_turn_start_catalog_entry();
        push(
            entry.name,
            entry.capability,
            &entry.description,
            entry.parameters,
        );
    }
    // Task operations are projected by the established TaskToolProvider.
    // That provider owns richer task_create/accept/revise/cancel/wait schemas
    // and now attaches the same execution-bound AgentAction transaction.
    // Projecting a second catalog here would create duplicate tool names and
    // two competing domain adapters.
    entries.sort_by_key(|entry| entry.name);
    entries
}

pub fn schema<T: JsonSchema>() -> JsonValue {
    serde_json::to_value(schemars::schema_for!(T)).expect("agent tool schema must serialize")
}

impl AgentStartOptionsProjection {
    /// Strip implementation details before the catalog is handed to a model.
    pub fn safe_tool_projection(&self) -> AgentToolOptionsProjection {
        let identities = self
            .agents
            .iter()
            .map(|identity| AgentToolIdentityOption {
                id: identity.id.clone(),
                display_name: identity.display_name.clone(),
                nickname: identity.nickname.clone(),
                avatar_revision: identity.avatar_revision.clone(),
                role_label: identity.role_label.clone(),
                source_kind: identity.source_kind,
            })
            .collect::<Vec<_>>();
        let visible_identity_ids = identities
            .iter()
            .map(|identity| identity.id.clone())
            .collect::<BTreeSet<_>>();
        let profiles = self
            .profiles
            .iter()
            .filter_map(|profile| {
                let compatible_identity_ids = profile
                    .compatible_agent_identity_ids
                    .iter()
                    .filter(|id| visible_identity_ids.contains(*id))
                    .cloned()
                    .collect::<Vec<_>>();
                (!compatible_identity_ids.is_empty()).then(|| AgentToolProfileOption {
                    id: profile.id.clone(),
                    compatible_identity_ids,
                    backend: backend_kind(profile.backend.clone()),
                    allowed_reasoning: profile.allowed_reasoning.clone(),
                    allowed_permission_profiles: profile
                        .allowed_permission_profiles
                        .iter()
                        .copied()
                        .filter(|mode| {
                            let selected = crate::task_permission_cap_snapshot(
                                &crate::task_permission_cap_for_mode(*mode),
                            );
                            let ceiling =
                                crate::task_permission_cap_snapshot(&self.max_permission_profile);
                            crate::intersect_turn_permission_profiles(
                                &selected,
                                &ceiling,
                                crate::TurnPermissionProfileSource::TaskPermissionCap,
                            ) == selected
                        })
                        .collect(),
                })
            })
            .collect::<Vec<_>>();
        AgentToolOptionsProjection {
            identities,
            profiles,
            inherit_parent_identity_available: self.inherit_parent_agent_available,
            default_pioneer_identity_available: self.agents.iter().any(|identity| {
                identity.source_kind == crate::AgentIdentitySourceKind::NativeAgent
                    && identity.nickname.eq_ignore_ascii_case("pioneer")
            }),
            derived_ephemeral_identity_available: self.derived_ephemeral_available,
            inherit_parent_profile_available: self.inherit_parent_profile_available,
            allowed_skill_ids: self.allowed_skill_ids.clone(),
            allowed_mcp_server_ids: self.allowed_mcp_server_ids.clone(),
            max_permission_profile: self.max_permission_profile.clone(),
            thread_creation_options: Vec::new(),
            target_options: Vec::new(),
            generation_fingerprint: self.generation_fingerprint.clone(),
        }
    }
}

fn backend_kind(backend: AgentExecutionProfileBackend) -> AgentToolBackendKind {
    match backend {
        AgentExecutionProfileBackend::ApiProvider => AgentToolBackendKind::Api,
        AgentExecutionProfileBackend::CliRuntime { .. } => AgentToolBackendKind::Cli,
        AgentExecutionProfileBackend::AcpAgentRuntime { .. } => AgentToolBackendKind::Acp,
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn model_authored_launch_cannot_request_a_financial_service_preset() {
        for field in ["service_mode", "serviceMode", "service_tier", "serviceTier"] {
            let mut input = serde_json::json!({});
            input[field] = serde_json::json!({"id":"pro","authority":"copied-public-proof"});
            assert!(serde_json::from_value::<AgentToolLaunchSelection>(input).is_err());
        }
    }
    use super::*;
    use crate::{
        AgentExecutionProfileBackend, AgentExecutionProfileId, AgentExecutionProfileProjection,
        AgentIdentityId, AgentIdentityProjection, AgentIdentitySourceKind,
        AgentStartOptionsProjection,
    };
    use serde_json::json;

    fn options() -> AgentToolOptionsProjection {
        AgentToolOptionsProjection {
            identities: vec![AgentToolIdentityOption {
                id: AgentIdentityId::new("A12345678901234567890").unwrap(),
                display_name: "A".to_owned(),
                nickname: "a".to_owned(),
                avatar_revision: None,
                role_label: None,
                source_kind: AgentIdentitySourceKind::NativeAgent,
            }],
            profiles: vec![AgentToolProfileOption {
                id: AgentExecutionProfileId::new("P12345678901234567890").unwrap(),
                compatible_identity_ids: vec![
                    AgentIdentityId::new("A12345678901234567890").unwrap(),
                ],
                backend: AgentToolBackendKind::Api,
                allowed_reasoning: Vec::new(),
                allowed_permission_profiles: Vec::new(),
            }],
            inherit_parent_identity_available: true,
            default_pioneer_identity_available: false,
            derived_ephemeral_identity_available: true,
            inherit_parent_profile_available: true,
            allowed_skill_ids: Vec::new(),
            allowed_mcp_server_ids: Vec::new(),
            max_permission_profile: crate::task_permission_cap_for_mode(
                crate::TurnPermissionMode::Supervised,
            ),
            thread_creation_options: Vec::new(),
            target_options: Vec::new(),
            generation_fingerprint: "generation".to_owned(),
        }
    }

    #[test]
    fn catalog_is_capability_filtered_and_missing_capability_is_not_simulated() {
        let mut capabilities = BTreeSet::new();
        capabilities.insert(AgentToolCapability::ChildStart);
        let catalog = project_agent_model_tool_catalog(&capabilities, Some(&options()));
        assert!(
            catalog
                .iter()
                .any(|entry| entry.name == AgentModelToolName::StartAgent)
        );
        assert!(
            !catalog
                .iter()
                .any(|entry| entry.name == AgentModelToolName::SendMessage)
        );
        let names = catalog
            .iter()
            .map(|entry| entry.name.as_str())
            .collect::<Vec<_>>();
        assert!(names.contains(&"threads_start_options"));
        assert!(names.contains(&"threads_turn_start"));
        assert_eq!(
            names
                .iter()
                .filter(|name| **name == "threads_start_options")
                .count(),
            1
        );
        assert!(!names.contains(&"agent_start_options"));
        assert!(!names.contains(&"agent_start"));
        assert_eq!(
            names
                .iter()
                .filter(|name| **name == "threads_identity_models_list")
                .count(),
            1
        );
        assert_eq!(
            serde_json::to_value(AgentModelToolName::IdentityModelsList).unwrap(),
            json!("threads_identity_models_list")
        );
        assert_eq!(
            serde_json::from_value::<AgentModelToolName>(json!("threads_identity_models_list"))
                .unwrap(),
            AgentModelToolName::IdentityModelsList
        );
        assert!(
            serde_json::from_value::<AgentModelToolName>(json!("threads_identity_odels_list"))
                .is_err()
        );
    }

    #[test]
    fn threads_start_options_accepts_no_model_controlled_selector() {
        let mut capabilities = BTreeSet::new();
        capabilities.insert(AgentToolCapability::ChildStart);
        let catalog = project_agent_model_tool_catalog(&capabilities, Some(&options()));
        let entry = catalog
            .iter()
            .find(|entry| entry.name == AgentModelToolName::AgentStartOptions)
            .expect("threads_start_options should be projected");
        assert_eq!(
            entry.parameters.get("additionalProperties"),
            Some(&json!(false))
        );
        let schema = entry.parameters.to_string();
        assert!(!schema.contains("generationFingerprint"));
        assert!(!schema.contains("identities"));
        assert!(!schema.contains("profiles"));
        assert!(
            serde_json::from_value::<AgentStartOptionsToolInput>(serde_json::json!({})).is_ok()
        );
        assert!(
            serde_json::from_value::<AgentStartOptionsToolInput>(serde_json::json!({
                "actor": "forged"
            }))
            .is_err()
        );
    }

    #[test]
    fn public_outcome_codes_are_stable_and_unique() {
        let outcomes = [
            AgentPublicOutcome::AgentActorUnavailable,
            AgentPublicOutcome::AgentIdentityUnavailable,
            AgentPublicOutcome::AgentIdentityRevisionStale,
            AgentPublicOutcome::AgentExecutionStale,
            AgentPublicOutcome::AgentExecutionProfileUnavailable,
            AgentPublicOutcome::AgentExecutionSelectionNotAllowed,
            AgentPublicOutcome::AgentNicknameUnavailable,
            AgentPublicOutcome::AgentActionNotAllowed,
            AgentPublicOutcome::AgentRouteRequired,
            AgentPublicOutcome::AgentRouteRevoked,
            AgentPublicOutcome::AgentRouteExpired,
            AgentPublicOutcome::AgentDestinationUnavailable,
            AgentPublicOutcome::AgentContextExportDenied,
            AgentPublicOutcome::AgentActionConflict,
            AgentPublicOutcome::AgentActionAlreadyCommitted,
            AgentPublicOutcome::AgentRecoveryQuarantined,
            AgentPublicOutcome::AgentWorkQueued,
            AgentPublicOutcome::AgentWorkQueueFull,
            AgentPublicOutcome::AgentWorkGraphLimitExceeded,
            AgentPublicOutcome::AgentActionPayloadLimitExceeded,
            AgentPublicOutcome::AgentRuntimeIntegrityLost,
        ];
        let codes = outcomes
            .iter()
            .map(|outcome| outcome.as_str())
            .collect::<BTreeSet<_>>();
        assert_eq!(codes.len(), outcomes.len());
        for outcome in outcomes {
            assert_eq!(
                serde_json::to_value(outcome).unwrap(),
                serde_json::Value::String(outcome.as_str().to_owned())
            );
        }
    }

    #[test]
    fn safe_options_strip_provider_model_runtime_and_credentials() {
        let identity = AgentIdentityProjection::new(
            AgentIdentityId::new("A12345678901234567890").unwrap(),
            AgentIdentitySourceKind::CliRuntimeInstance,
            "CLI",
            "cli",
            None,
            None,
            1,
            "runtime-secret-fingerprint",
        )
        .unwrap();
        let profile = AgentExecutionProfileProjection {
            id: AgentExecutionProfileId::new("P12345678901234567890").unwrap(),
            compatible_agent_identity_ids: vec![identity.id.clone()],
            backend: AgentExecutionProfileBackend::CliRuntime {
                runtime_instance_id: "runtime-secret".to_owned(),
            },
            provider_id: "provider-secret".to_owned(),
            model_id: "model-secret".to_owned(),
            provider_display_name: "Provider".to_owned(),
            model_display_name: "Model".to_owned(),
            allowed_reasoning: Vec::new(),
            allowed_permission_profiles: Vec::new(),
            catalog_generation: 1,
            policy_generation: 1,
            fingerprint: "profile-secret".to_owned(),
        };
        let source = AgentStartOptionsProjection {
            agents: vec![identity],
            inherit_parent_agent_available: true,
            derived_ephemeral_available: true,
            profiles: vec![profile],
            inherit_parent_profile_available: true,
            allowed_skill_ids: Vec::new(),
            allowed_mcp_server_ids: Vec::new(),
            max_permission_profile: crate::task_permission_cap_for_mode(
                crate::TurnPermissionMode::Supervised,
            ),
            generation_fingerprint: "options-secret".to_owned(),
        };
        let safe = source.safe_tool_projection();
        let encoded = serde_json::to_string(&safe).unwrap();
        for forbidden in [
            "provider-secret",
            "model-secret",
            "runtime-secret",
            "runtime-secret-fingerprint",
            "credentials",
            "session_id",
            "binary_path",
        ] {
            assert!(
                !encoded.contains(forbidden),
                "found forbidden field {forbidden}"
            );
        }
        assert_eq!(safe.profiles.len(), 1);
    }

    #[test]
    fn start_input_rejects_actor_and_raw_provider_fields() {
        let value = json!({
            "target": "current_thread",
            "input": [],
            "launch": {
                "identity": { "kind": "exact", "id": "A12345678901234567890" },
                "profile": { "kind": "exact", "id": "P12345678901234567890" },
                "actor": "forged",
                "provider": "openai",
                "model": "o4-mini"
            }
        });
        assert!(serde_json::from_value::<AgentStartToolInput>(value).is_err());

        let nested_profile_injection = json!({
            "targetOptionId": "current-thread",
            "input": [],
            "launch": {
                "identity": { "kind": "exact", "id": "A12345678901234567890" },
                "profile": {
                    "kind": "exact",
                    "id": "P12345678901234567890",
                    "provider": "openai"
                }
            }
        });
        assert!(serde_json::from_value::<AgentStartToolInput>(nested_profile_injection).is_err());
    }

    #[test]
    fn model_launch_tools_cannot_authorize_context_expansion() {
        for launch in [
            json!({"contextWindow": 1050000}),
            json!({"context_window": 1050000}),
            json!({"contextAuthority": "copied-picker-proof"}),
            json!({"profile": {"kind":"model", "providerId":"openai", "modelId":"model", "contextWindow":1050000}}),
            json!({"profile": {"kind":"exact", "id":"P12345678901234567890", "contextWindow":1050000}}),
        ] {
            assert!(
                serde_json::from_value::<AgentStartToolInput>(json!({
                    "targetOptionId":"current", "input":[], "launch":launch,
                }))
                .is_err()
            );
        }
    }

    #[test]
    fn omitted_launch_and_partial_launch_preserve_inheritance_and_direct_model_selection() {
        for launch in [
            None,
            Some(json!({})),
            Some(json!({"reasoning": null})),
            Some(json!({"reasoning": {"effort": "high"}})),
        ] {
            let mut input = json!({"targetOptionId": "current", "input": []});
            if let Some(launch) = launch {
                input["launch"] = launch;
            }
            let input: AgentStartToolInput = serde_json::from_value(input).unwrap();
            assert_eq!(
                input.launch.identity,
                AgentToolIdentityChoice::InheritParent
            );
            assert_eq!(input.launch.profile, AgentToolProfileChoice::InheritParent);
            assert!(!input.launch.use_default_reasoning);
        }
        let default: AgentToolLaunchSelection = serde_json::from_value(json!({
            "useDefaultReasoning": true
        }))
        .unwrap();
        assert!(default.use_default_reasoning);
        assert!(
            default
                .into_server_selection()
                .execution
                .reasoning
                .is_none()
        );
        let input: AgentStartToolInput = serde_json::from_value(json!({
            "targetOptionId": "current", "input": [],
            "launch": { "profile": {"kind": "model", "providerId": "openai", "modelId": "catalog-model"} }
        })).unwrap();
        assert_eq!(
            input.launch.into_server_selection().execution.profile,
            AgentExecutionProfileSelection::Model {
                provider_id: Some("openai".into()),
                model_id: "catalog-model".into()
            }
        );
        let legacy: AgentToolProfileChoice =
            serde_json::from_value(json!({"kind":"exact", "id":"P12345678901234567890"})).unwrap();
        assert_eq!(
            serde_json::to_value(legacy).unwrap(),
            json!({"kind":"exact", "id":"P12345678901234567890"})
        );
    }

    #[test]
    fn launch_choice_converts_only_to_inherit_or_exact_server_selection() {
        let selection = AgentToolLaunchSelection {
            identity: AgentToolIdentityChoice::Exact {
                id: AgentIdentityId::new("A12345678901234567890").unwrap(),
            },
            profile: AgentToolProfileChoice::InheritParent,
            reasoning: None,
            use_default_reasoning: false,
            permission_profile: None,
            skill_ids: Vec::new(),
            mcp_server_ids: Vec::new(),
        };
        let launch = selection.into_server_selection();
        assert!(matches!(launch.agent, AgentIdentitySelection::Exact { .. }));
        assert!(matches!(
            launch.execution.profile,
            AgentExecutionProfileSelection::InheritParent
        ));
    }

    #[test]
    fn thread_action_references_are_additive_and_preserve_wire_casing() {
        let legacy = json!({"status":"accepted","receiptId":"receipt","outboxId":"outbox"});
        let result: AgentToolSafeResult = serde_json::from_value(legacy.clone()).unwrap();
        assert!(result.thread_result.is_none());
        assert_eq!(serde_json::to_value(result).unwrap(), legacy);
        let wire = json!({
            "status":"accepted", "receiptId":"receipt", "outboxId":"outbox",
            "threadResult":{"workspaceId":"workspace","threadId":"thread","turnId":"admission","taskId":"task"}
        });
        let result: AgentToolSafeResult = serde_json::from_value(wire.clone()).unwrap();
        let references = result.thread_result.as_ref().unwrap();
        assert_eq!(references.workspace_id, "workspace");
        assert_eq!(references.thread_id, "thread");
        assert_eq!(references.turn_id.as_deref(), Some("admission"));
        assert_eq!(references.task_id.as_deref(), Some("task"));
        assert!(references.execution_id.is_none());
        assert_eq!(serde_json::to_value(result).unwrap(), wire);
    }
}
