pub(super) mod cli_launch;
pub(super) mod foreground_start;
use self::cli_launch::{CliTurnLaunch, cli_provider_instructions};
use super::agent_runtime::TurnFailureRecoveryKind;
use super::*;
use crate::authorization::{
    AuthorizationExternalError, AuthorizationService, AuthorizedTurn,
    ExecutionAuthorizationAdmission, RuntimeDraftCreator, RuntimeDraftMaterialization,
};
use crate::cli_runtime::manager::PendingCliSession;
use pioneer_observability::turn_startup::{Stage, scope_current_stage, stage_sync};
use pioneer_protocol::{
    AgentExecutionBackend, CLIAgentRuntimeKind, UserInput, VoiceError, VoiceErrorKind,
    VoiceSessionOutcome, VoiceSessionResultNotification,
};
use serde_json::json;

pub(super) fn startup_runtime(
    kind: CLIAgentRuntimeKind,
) -> pioneer_observability::turn_startup::Runtime {
    use pioneer_observability::turn_startup::Runtime;
    match kind {
        CLIAgentRuntimeKind::Codex => Runtime::Codex,
        CLIAgentRuntimeKind::Claude => Runtime::Claude,
        CLIAgentRuntimeKind::OpenCode => Runtime::OpenCode,
        CLIAgentRuntimeKind::Acp => Runtime::Acp,
    }
}

#[cfg(test)]
struct CliHistoryMonitorDrop(Arc<AtomicU64>);

#[cfg(test)]
impl Drop for CliHistoryMonitorDrop {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

pub(super) async fn load_workspace_skill_policies(
    processor: &MessageProcessor,
    workspace_id: &str,
) -> anyhow::Result<
    std::collections::HashMap<pioneer_skills::SkillPolicyKey, pioneer_agent::WorkspaceSkillPolicy>,
> {
    processor
        .crud_store
        .list_workspace_skill_policies(workspace_id)
        .await
        .with_context(|| {
            format!(
                "authoritative workspace skill policy projection is unavailable for \
                 `{workspace_id}`"
            )
        })
        .map(|records| {
            records
                .into_iter()
                .map(|record| {
                    (
                        pioneer_skills::SkillPolicyKey::new(record.skill_id),
                        pioneer_agent::WorkspaceSkillPolicy {
                            enabled: record.enabled,
                            allow_implicit_invocation: record.allow_implicit_invocation,
                        },
                    )
                })
                .collect()
        })
}

type SkillPolicies = HashMap<pioneer_skills::SkillPolicyKey, pioneer_agent::WorkspaceSkillPolicy>;

/// Inputs independent of the history revision. Keep these across projection retries.
pub(super) struct ProviderInputs {
    pub(super) policies: SkillPolicies,
    pub(super) artifacts: Vec<ResolvedArtifactInput>,
    pub(super) environment: HashMap<String, String>,
}

impl MessageProcessor {
    pub(super) fn prepare_provider_inputs<'a>(
        &'a self,
        outcome: &'a crate::thread::TurnStartOutcome,
        artifacts: Option<Vec<ResolvedArtifactInput>>,
    ) -> MessageFuture<'a, anyhow::Result<ProviderInputs>> {
        message_future(scope_current_stage(Stage::ProviderInputs, async move {
            let material = &outcome.materialization;
            let workspace = &material.thread.workspace_id;
            let turn = &material.turn.id;
            let tool_free = material.turn.mode.is_tool_free();
            let policies = async {
                if tool_free {
                    return Ok(HashMap::new());
                }
                scope_current_stage(
                    Stage::Skills,
                    load_workspace_skill_policies(self, workspace),
                )
                .await
            };
            let attachments = async {
                if let Some(resolved) = artifacts {
                    return Ok(resolved);
                }
                scope_current_stage(
                    Stage::Artifacts,
                    self.resolve_provider_artifact_inputs(workspace, &material.input),
                )
                .await
                .context("failed to resolve artifact input for provider")
            };
            let environment = async {
                if tool_free {
                    return Ok(HashMap::new());
                }
                scope_current_stage(
                    Stage::Environment,
                    self.create_artifact_output_environment(workspace, &material.thread.id, turn),
                )
                .await
                .context("failed to prepare artifact output directory")
                .map(|entries| entries.into_iter().collect())
            };
            let (policies, artifacts, environment) =
                tokio::try_join!(policies, attachments, environment)?;
            Ok(ProviderInputs {
                policies,
                artifacts,
                environment,
            })
        }))
    }
}

pub(super) struct PreparedApiProviderTurnStart {
    hook_context: pioneer_agent::AgentTurnHookRuntimeContext,
    outcome: crate::thread::TurnStartOutcome,
    user_message_capability_attachments: Vec<pioneer_protocol::UserMessageAttachment>,
    workspace_skill_policies:
        HashMap<pioneer_skills::SkillPolicyKey, pioneer_agent::WorkspaceSkillPolicy>,
    skill_catalog: pioneer_skills::SkillCatalogSnapshot,
    agent_skill_overlay: Vec<pioneer_skills::AgentSkillRuntimeEntry>,
    resolved_artifacts: Vec<ResolvedArtifactInput>,
    runtime_environment: HashMap<String, String>,
    history: Vec<ChatMessage>,
    effective_reasoning_effort: Option<String>,
    permission_profile: pioneer_protocol::TurnPermissionProfileSnapshot,
    execution_security_snapshot: pioneer_protocol::TurnExecutionSecuritySnapshot,
}

/// Dispatch failures remain failures even when recovery was successfully scheduled.
/// `Ok` only records actor acceptance followed by the running ownership update;
/// it is not an exact-generation receipt or evidence of successful execution.
/// Actor errors can include an indeterminate control outcome; an error is not
/// permission to dispatch again without the existing durable reconciliation.
#[derive(Debug)]
pub(super) enum ApiProviderTurnDispatchFailure {
    ActorStart(pioneer_agent::AgentStartError),
    PluginAdmissionChanged,
    RunningOwnershipNotConfirmed,
    OwnershipPersistence(anyhow::Error),
}

impl std::fmt::Display for ApiProviderTurnDispatchFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ActorStart(error) => write!(f, "actor start failed: {error}"),
            Self::PluginAdmissionChanged => {
                f.write_str("plugin admission changed; refresh the selection")
            }
            Self::RunningOwnershipNotConfirmed => {
                f.write_str("running execution ownership was not confirmed")
            }
            Self::OwnershipPersistence(error) => {
                write!(f, "execution ownership persistence failed: {error:#}")
            }
        }
    }
}

pub(super) enum ApiProviderTurnPreparation {
    AllowNew,
    ReplayOnly,
}

pub(super) enum ApiProviderTurnAdmission {
    New(PreparedApiProviderTurnStart),
    Replay(pioneer_protocol::TurnStartResponse),
}

#[derive(Debug)]
pub(crate) struct TurnStartFailure {
    public_code: pioneer_protocol::PublicErrorCode,
    diagnostic: String,
    expected_failure: Option<&'static str>,
    task_failure: Option<pioneer_tasks::TaskStartFailure>,
    task_operation: Option<&'static str>,
}

impl TurnStartFailure {
    fn new(public_code: pioneer_protocol::PublicErrorCode, diagnostic: impl Into<String>) -> Self {
        Self {
            public_code,
            diagnostic: diagnostic.into(),
            expected_failure: None,
            task_failure: None,
            task_operation: None,
        }
    }

    fn expected(mut self, failure_class: &'static str) -> Self {
        self.expected_failure = Some(failure_class);
        self
    }

    fn with_task_cause(mut self, cause: pioneer_tasks::TaskStartCause) -> Self {
        self.task_failure.get_or_insert_with(|| {
            pioneer_tasks::TaskStartFailure::new(pioneer_tasks::TaskStartStage::CliAdmission, cause)
        });
        self
    }

    fn with_task_error(
        mut self,
        stage: pioneer_tasks::TaskStartStage,
        error: anyhow::Error,
    ) -> Self {
        self.task_failure = Some(pioneer_tasks::TaskStartFailure::from_error(stage, error));
        self
    }

    // A diagnostic alone must not turn a public or durable Agent rejection
    // into a typed Task failure. Attach it only at the Task boundary.
    fn with_task_operation(mut self, operation: &'static str) -> Self {
        self.task_operation.get_or_insert(operation);
        self
    }

    fn with_task_reason(mut self, reason: pioneer_tasks::TaskStartReason) -> Self {
        let failure = self.task_failure.take().unwrap_or_else(|| {
            pioneer_tasks::TaskStartFailure::new(
                pioneer_tasks::TaskStartStage::CliAdmission,
                pioneer_tasks::TaskStartCause::Unclassified,
            )
        });
        self.task_failure = Some(failure.with_reason(reason));
        self
    }

    pub(super) fn internal_typed(
        stage: pioneer_tasks::TaskStartStage,
        error: anyhow::Error,
    ) -> Self {
        Self::internal(format!("{error:#}")).with_task_error(stage, error)
    }

    pub(super) fn into_task_capability_error(self) -> anyhow::Error {
        use pioneer_tasks::{
            TaskStartCause as Cause, TaskStartFailure, TaskStartReason as Reason, TaskStartStage,
        };
        let (cause, reason) = match self.public_code {
            pioneer_protocol::PublicErrorCode::InvalidInput => {
                (Cause::Validation, Reason::CapabilityProjectionInvalid)
            }
            _ => (Cause::Unclassified, Reason::CapabilityResolutionUncertain),
        };
        let public = crate::public_error::build_public_error(
            self.public_code,
            pioneer_protocol::PublicErrorStage::Admission,
        );
        self.task_failure
            .unwrap_or_else(|| TaskStartFailure::new(TaskStartStage::ExecutorStart, cause))
            .with_reason(reason)
            .with_public_error(public)
            .into()
    }

    fn into_task_failure(
        self,
    ) -> (
        pioneer_protocol::PublicError,
        pioneer_tasks::TaskStartFailure,
    ) {
        let public_error = self
            .task_failure
            .as_ref()
            .and_then(|failure| failure.public_error().cloned())
            .unwrap_or_else(|| {
                crate::public_error::build_public_error(
                    self.public_code,
                    pioneer_protocol::PublicErrorStage::Admission,
                )
            });
        let failure = self.task_failure.unwrap_or_else(|| {
            pioneer_tasks::TaskStartFailure::new(
                pioneer_tasks::TaskStartStage::CliAdmission,
                pioneer_tasks::TaskStartCause::Unclassified,
            )
        });
        let failure = match self.task_operation {
            Some(operation) => failure.with_operation(operation),
            None => failure,
        }
        .with_public_error(public_error.clone())
        .report();
        (
            failure
                .public_error()
                .expect("attached public error")
                .clone(),
            failure,
        )
    }

    fn cli_mcp_rejection(
        rejection: crate::cli_mcp_client_validation::CliMcpClientValidationRejection,
    ) -> Self {
        use crate::cli_mcp_client_validation::CliMcpClientValidationRejectionCode as Code;
        use pioneer_tasks::{TaskStartCause as Cause, TaskStartReason as Reason};
        let (cause, reason) = match rejection.code {
            Code::ProviderSwitchRace => (Cause::Refusal, Reason::ProviderAuthorityUnavailable),
            Code::StaleRuntimeSnapshot => (Cause::Refusal, Reason::RuntimeNotReady),
            Code::RuntimeMcpUnsupported => (Cause::Refusal, Reason::RuntimeNotReady),
            Code::CrossWorkspaceProjection => (Cause::Policy, Reason::CapabilityProjectionInvalid),
            Code::ExplicitCapabilityUnresolved => {
                (Cause::Validation, Reason::CapabilityProjectionInvalid)
            }
        };
        Self::internal(rejection.to_string())
            .with_task_cause(cause)
            .with_task_reason(reason)
    }

    fn cli_mcp_materialization(
        error: pioneer_agent::AgentMcpMaterializationError,
        code: &str,
    ) -> Self {
        use pioneer_agent::AgentMcpMaterializationFailureReason as Reason;
        use pioneer_tasks::{TaskStartCause as Cause, TaskStartReason as SafeReason};
        let (cause, reason) = match error.reason {
            Reason::ExplicitCapabilityRejected | Reason::ProjectionInvalid => {
                (Cause::Validation, SafeReason::CapabilityProjectionInvalid)
            }
            Reason::RequiredInstallationUnavailable => {
                (Cause::Refusal, SafeReason::LaunchSourceUnavailable)
            }
            Reason::ProviderUnavailable => {
                (Cause::Refusal, SafeReason::ProviderAuthorityUnavailable)
            }
            // This enum proves uncertainty, not its underlying root cause.
            Reason::ResolutionUncertain => (
                Cause::Unclassified,
                SafeReason::CapabilityResolutionUncertain,
            ),
        };
        Self::internal(format!(
            "{code}: combined MCP and skill preflight failed: {error}"
        ))
        .with_task_cause(cause)
        .with_task_reason(reason)
    }

    fn into_public_error(self) -> pioneer_protocol::PublicError {
        let public_error = crate::public_error::build_public_error(
            self.public_code,
            pioneer_protocol::PublicErrorStage::Admission,
        );
        match self.expected_failure {
            Some(failure_class) => crate::public_error::report_expected_failure(
                &public_error,
                "turn_start",
                failure_class,
            ),
            None => crate::public_error::report_agent_failure(&public_error, self.diagnostic),
        }
        public_error
    }

    fn invalid_input(diagnostic: impl Into<String>) -> Self {
        Self::new(pioneer_protocol::PublicErrorCode::InvalidInput, diagnostic)
    }

    pub(super) fn protocol_invalid_input(diagnostic: impl Into<String>) -> Self {
        Self::invalid_input(diagnostic)
            .expected("invalid_input")
            .with_task_cause(pioneer_tasks::TaskStartCause::Validation)
    }

    fn policy_denied(diagnostic: impl Into<String>) -> Self {
        Self::new(pioneer_protocol::PublicErrorCode::PolicyDenied, diagnostic)
    }

    fn unavailable(diagnostic: impl Into<String>) -> Self {
        Self::new(pioneer_protocol::PublicErrorCode::Unavailable, diagnostic)
    }

    fn conflict(diagnostic: impl Into<String>) -> Self {
        Self::new(pioneer_protocol::PublicErrorCode::Conflict, diagnostic)
            .expected("admission_conflict")
            .with_task_cause(pioneer_tasks::TaskStartCause::Refusal)
    }

    pub(super) fn internal(diagnostic: impl Into<String>) -> Self {
        Self::new(pioneer_protocol::PublicErrorCode::Internal, diagnostic)
    }

    #[cfg(test)]
    pub(super) const fn public_code(&self) -> pioneer_protocol::PublicErrorCode {
        self.public_code
    }

    pub(super) fn diagnostic(&self) -> &str {
        self.diagnostic.as_str()
    }
}

impl From<String> for TurnStartFailure {
    fn from(diagnostic: String) -> Self {
        Self::internal(diagnostic)
    }
}

impl From<&'static str> for TurnStartFailure {
    fn from(diagnostic: &'static str) -> Self {
        Self::internal(diagnostic)
    }
}

impl std::fmt::Display for TurnStartFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.diagnostic.as_str())
    }
}

/// Positive authority proof for every execution-capable Turn start.
///
/// Interactive and voice starts carry a fresh admission which is finalized at
/// the durable materialization boundary. Task continuations carry the already
/// persisted and revalidated parent context. Keeping these states in one
/// exhaustive enum makes the forbidden `None/None` and ambiguous `Some/Some`
/// combinations unrepresentable.
#[derive(Clone)]
pub(super) enum TurnExecutionAuthority {
    Fresh(ExecutionAuthorizationAdmission),
    Durable {
        context: crate::authorization::ExecutionAuthorizationContext,
        revalidation: std::sync::Arc<crate::authorization::RevalidatedExecutionAuthorization>,
    },
}

#[derive(Clone, Copy)]
enum ExecutionEnvelopeSource<'a> {
    Fresh(&'a ExecutionAuthorizationAdmission),
    Durable {
        context: &'a crate::authorization::ExecutionAuthorizationContext,
        revalidation: &'a crate::authorization::RevalidatedExecutionAuthorization,
    },
}

impl TurnExecutionAuthority {
    fn source(&self) -> ExecutionEnvelopeSource<'_> {
        match self {
            Self::Fresh(admission) => ExecutionEnvelopeSource::Fresh(admission),
            Self::Durable {
                context,
                revalidation,
            } => ExecutionEnvelopeSource::Durable {
                context,
                revalidation: revalidation.as_ref(),
            },
        }
    }
}

impl<'a> ExecutionEnvelopeSource<'a> {
    fn policy_revision(self) -> u64 {
        match self {
            Self::Fresh(admission) => admission.policy_provenance().1,
            Self::Durable { revalidation, .. } => revalidation.validated_policy_generation(),
        }
    }

    fn runtime_draft(self) -> Option<&'a RuntimeDraftMaterialization> {
        match self {
            Self::Fresh(admission) => admission.runtime_draft(),
            Self::Durable { .. } => None,
        }
    }

    fn effective_native_event_resource_budget(
        self,
    ) -> anyhow::Result<pioneer_cli_agent_runtime::NativeEventBudget> {
        match self {
            Self::Fresh(admission) => Ok(admission.native_event_resource_budget()),
            Self::Durable { context, .. } => context.effective_native_event_resource_budget(),
        }
    }
}

fn public_turn_start_error(
    request_id: RequestId,
    failure: impl Into<TurnStartFailure>,
) -> JsonRpcErrorResponse {
    let failure = failure.into();
    crate::public_error::rpc_error_from_public_error(
        Some(request_id),
        INVALID_REQUEST_CODE,
        failure.into_public_error(),
    )
}

/// Returns the largest sequence-preserving prefix that fits the response-page
/// target. A single event is always returned intact so pagination can never
/// make durable history unreadable.
fn fit_turn_items_page_to_budget(
    page: pioneer_protocol::TurnItemsResponse,
    requested_after_sequence: Option<i64>,
    max_items: usize,
    max_encoded_bytes: usize,
) -> Result<pioneer_protocol::TurnItemsResponse, String> {
    fn encoded_len(page: &pioneer_protocol::TurnItemsResponse) -> Result<usize, String> {
        serde_json::to_vec(page)
            .map(|encoded| encoded.len())
            .map_err(|_| "turn/items page could not be encoded".to_owned())
    }

    fn prefix(
        page: &pioneer_protocol::TurnItemsResponse,
        count: usize,
        requested_cursor: i64,
    ) -> Result<pioneer_protocol::TurnItemsResponse, String> {
        let mut candidate = page.clone();
        candidate.events.truncate(count);
        if count < page.events.len() {
            let cursor = candidate
                .events
                .last()
                .map(|event| event.sequence)
                .unwrap_or(requested_cursor);
            if cursor <= requested_cursor {
                return Err("turn/items page could not advance its cursor".to_owned());
            }
            candidate.last_sequence = cursor;
            candidate.has_more = true;
            candidate.next_cursor = Some(cursor);
        }
        Ok(candidate)
    }

    let max_items = max_items.max(1);
    let max_encoded_bytes = max_encoded_bytes.max(1);
    if page.events.len() <= max_items && encoded_len(&page)? <= max_encoded_bytes {
        return Ok(page);
    }

    let requested_cursor = requested_after_sequence.unwrap_or(0);
    let upper = page.events.len().min(max_items);
    if upper == 0 {
        return Ok(page);
    }

    let smallest = prefix(&page, 1, requested_cursor)?;
    if encoded_len(&smallest)? > max_encoded_bytes {
        return Ok(smallest);
    }

    let mut best = smallest;
    let mut low = 2usize;
    let mut high = upper;
    while low <= high {
        let middle = low + (high - low) / 2;
        let candidate = prefix(&page, middle, requested_cursor)?;
        if encoded_len(&candidate)? <= max_encoded_bytes {
            best = candidate;
            low = middle.saturating_add(1);
        } else {
            high = middle.saturating_sub(1);
        }
    }
    Ok(best)
}

fn public_turn_error(
    request_id: Option<RequestId>,
    jsonrpc_code: i64,
    stage: pioneer_protocol::PublicErrorStage,
    diagnostic: impl std::fmt::Display,
) -> JsonRpcErrorResponse {
    let public_code = if jsonrpc_code == INVALID_PARAMS_CODE {
        pioneer_protocol::PublicErrorCode::InvalidInput
    } else {
        pioneer_protocol::PublicErrorCode::Internal
    };
    crate::public_error::agent_rpc_error(request_id, jsonrpc_code, public_code, stage, diagnostic)
}

fn native_turn_admission_digest(
    actor: &pioneer_protocol::PersistedActorRef,
    params: &TurnStartParams,
) -> Result<String, String> {
    use sha2::{Digest, Sha256};

    let canonical = serde_json::to_vec(&(actor, params))
        .map_err(|error| format!("failed to encode native Turn admission identity: {error}"))?;
    Ok(hex::encode(Sha256::digest(canonical)))
}

fn cli_runtime_session_authorization_scope_fingerprint(
    context: &crate::authorization::ExecutionAuthorizationContext,
    security: &pioneer_protocol::TurnExecutionSecuritySnapshot,
) -> anyhow::Result<String> {
    use sha2::{Digest, Sha256};

    let authorization = context.cli_runtime_collaboration_scope_fingerprint()?;
    let canonical = serde_json::to_vec(&(
        authorization,
        &security.permission_profile,
        &security.authority_cap,
        &security.approval,
        &security.backend,
    ))
    .context("failed to encode CLI runtime session authorization scope")?;
    Ok(hex::encode(Sha256::digest(canonical)))
}

fn validate_root_agent_launch_matches_turn(
    params: &TurnStartParams,
) -> Result<(), TurnStartFailure> {
    let Some(launch) = params.agent_launch.as_ref() else {
        return Ok(());
    };
    if params.mode != Some(pioneer_protocol::ThreadMode::Agent) {
        return Err(TurnStartFailure::invalid_input(
            "agent_launch is valid only for an Agent Turn",
        ));
    }
    if launch.execution.reasoning != params.reasoning {
        return Err(TurnStartFailure::invalid_input(
            "root Agent launch reasoning differs from the Turn request",
        ));
    }
    if launch.execution.permission_profile.as_ref() != params.permission_profile.as_ref() {
        return Err(TurnStartFailure::invalid_input(
            "root Agent launch permission profile differs from the Turn request",
        ));
    }
    Ok(())
}

/// Compare a root launch with the already normalized execution capability
/// set. Skill packs have been expanded at this point and MCP tools are reduced
/// to their exact, scope-qualified server grant.
pub(super) fn validate_root_agent_launch_capabilities(
    params: &TurnStartParams,
) -> Result<(), TurnStartFailure> {
    let Some(launch) = params.agent_launch.as_ref() else {
        return Ok(());
    };
    let mut selected_skills = params
        .capabilities
        .iter()
        .filter_map(|capability| match &capability.kind {
            pioneer_protocol::TurnCapabilityKind::Skill { skill_id, .. } => Some(skill_id.clone()),
            _ => None,
        })
        .collect::<Vec<_>>();
    selected_skills.sort_by(|left, right| left.as_str().cmp(right.as_str()));
    selected_skills.dedup();
    let mut launch_skills = launch.execution.skill_ids.clone();
    launch_skills.sort_by(|left, right| left.as_str().cmp(right.as_str()));
    if launch_skills.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(TurnStartFailure::protocol_invalid_input(
            "root Agent launch contains duplicate Skills",
        ));
    }
    launch_skills.dedup();
    if selected_skills != launch_skills {
        return Err(TurnStartFailure::protocol_invalid_input(
            "root Agent launch Skills differ from the Turn capabilities",
        ));
    }
    let mut selected_mcp = params
        .capabilities
        .iter()
        .filter_map(|capability| match &capability.kind {
            pioneer_protocol::TurnCapabilityKind::McpServer { name, scope_kind } => Some(
                pioneer_protocol::mcp_server_capability_key(*scope_kind, name),
            ),
            pioneer_protocol::TurnCapabilityKind::McpTool {
                server_name,
                scope_kind,
                ..
            } => Some(pioneer_protocol::mcp_server_capability_key(
                *scope_kind,
                server_name,
            )),
            _ => None,
        })
        .collect::<Vec<_>>();
    selected_mcp.sort();
    selected_mcp.dedup();
    let mut launch_mcp = launch.execution.mcp_server_ids.clone();
    launch_mcp.sort();
    if launch_mcp.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(TurnStartFailure::protocol_invalid_input(
            "root Agent launch contains duplicate MCP servers",
        ));
    }
    launch_mcp.dedup();
    if selected_mcp != launch_mcp {
        return Err(TurnStartFailure::protocol_invalid_input(
            "root Agent launch MCP selection differs from the Turn capabilities",
        ));
    }
    Ok(())
}

/// Extend only the server-derived plugin portion of an explicit root launch.
/// Validate the client's standalone grants first, so fabricated child grants
/// cannot be adopted as a trusted expansion. The common admission still checks
/// permissions for the complete existing Skill/MCP leaves afterward.
fn project_plugin_root_launch(
    params: &mut TurnStartParams,
    plugin_keys: &HashSet<String>,
) -> Result<(), TurnStartFailure> {
    if params.agent_launch.is_none() || plugin_keys.is_empty() {
        return Ok(());
    }
    let mut standalone = params.clone();
    standalone
        .capabilities
        .retain(|c| !plugin_keys.contains(&c.id));
    validate_root_agent_launch_capabilities(&standalone)?;
    let launch = params.agent_launch.as_mut().expect("launch checked");
    for capability in params
        .capabilities
        .iter()
        .filter(|c| plugin_keys.contains(&c.id))
    {
        match &capability.kind {
            pioneer_protocol::TurnCapabilityKind::Skill { skill_id, .. } => {
                launch.execution.skill_ids.push(skill_id.clone())
            }
            pioneer_protocol::TurnCapabilityKind::McpServer { .. } => {
                launch.execution.mcp_server_ids.push(capability.id.clone())
            }
            _ => {
                return Err(TurnStartFailure::invalid_input(
                    "invalid plugin launch expansion",
                ));
            }
        }
    }
    Ok(())
}

async fn persist_admitted_turn_start(
    crud_store: &pioneer_crud::CrudStore,
    provider_registry: &pioneer_provider::ProviderRegistry,
    execution_owner_id: &str,
    params: &TurnStartParams,
    materialization: &crate::thread::TurnStartMaterialization,
    reasoning_effort: Option<&str>,
    work_owner: pioneer_crud::TurnWorkOwner,
    actor: pioneer_protocol::PersistedActorRef,
    audit_event: pioneer_protocol::TurnPermissionAuditEvent,
    execution_authority: ExecutionEnvelopeSource<'_>,
    request_digest: Option<String>,
    execution_security_snapshot: &pioneer_protocol::TurnExecutionSecuritySnapshot,
    security_audit_events: Vec<pioneer_protocol::TurnPermissionAuditEvent>,
    execution_graph: Option<pioneer_crud::AgentExecutionGraphCommitInput>,
    agent_turn_response: Option<pioneer_crud::AgentTurnResponseInput>,
) -> anyhow::Result<Option<pioneer_crud::AgentExecutionGraphCommitResult>> {
    let admission = match execution_authority {
        ExecutionEnvelopeSource::Fresh(admission) => {
            admission
                .validate_durable_start(crud_store, provider_registry)
                .await?;
            let (role_key, policy_generation, policy_fingerprint) = admission.policy_provenance();
            let request_digest = request_digest
                .map(Ok)
                .unwrap_or_else(|| native_turn_admission_digest(&actor, params))
                .map_err(anyhow::Error::msg)?;
            pioneer_crud::NewTurnAdmission {
                turn_id: materialization.turn.id.clone(),
                thread_id: materialization.thread.id.clone(),
                workspace_id: materialization.thread.workspace_id.clone(),
                request_digest,
                policy_generation: Some(policy_generation),
                role_key: Some(role_key.to_owned()),
                policy_fingerprint: Some(policy_fingerprint.to_owned()),
                // The root Turn owns the durable principal/workspace
                // admission lease.  Child Turns remain independently
                // authorized, but their resource coordination is recorded in
                // the root work graph rather than as another full quota lease.
                execution_lease: (materialization.thread.id == admission.root_thread_id())
                    .then(|| {
                        admission.execution_quota_lease("turn", materialization.turn.id.as_str())
                    })
                    .transpose()?,
            }
        }
        ExecutionEnvelopeSource::Durable {
            context,
            revalidation,
        } => {
            context.verify_current_provider_authority(provider_registry)?;
            context.durable_turn_admission_after_revalidation(
                materialization.thread.id.as_str(),
                materialization.turn.id.as_str(),
                params.execution_backend.as_ref(),
                revalidation,
            )?
        }
    };
    let authorization_context = match execution_authority {
        ExecutionEnvelopeSource::Durable { context, .. } => context.clone(),
        ExecutionEnvelopeSource::Fresh(admission) => admission.finalize(
            materialization.thread.workspace_id.as_str(),
            materialization.thread.id.as_str(),
            materialization.thread.model_provider.as_str(),
            materialization.thread.model.as_str(),
            params.execution_backend.as_ref(),
            materialization.capabilities.as_slice(),
            &execution_security_snapshot.permission_profile,
        )?,
    };
    if authorization_context.workspace_id() != materialization.thread.workspace_id {
        anyhow::bail!("execution authority envelope differs from materialized Turn workspace");
    }
    if authorization_context.linked_foreground().is_some() {
        authorization_context
            .verify_turn_scope(
                crud_store,
                &materialization.thread.workspace_id,
                &materialization.thread.id,
                &materialization.turn.id,
            )
            .await?;
    } else if let Some(task_id) = authorization_context.linked_task_id() {
        // The executor owns this TaskRunTurn. Its initiating thread lives on the peer.
        let binding = crud_store
            .get_task_run_turn_by_turn(&materialization.thread.id, &materialization.turn.id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing linked Task turn binding"))?;
        let response = agent_turn_response
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("missing linked Task response"))?;
        if binding.task_id != task_id
            || binding.execution_id.as_deref() != Some(response.execution_id.as_str())
            || response.turn_id != binding.turn_id
            || materialization.thread.origin_kind != pioneer_protocol::ThreadOriginKind::TaskRun
        {
            anyhow::bail!("linked Task turn differs from admitted execution");
        }
    } else if authorization_context.root_thread_id() != materialization.thread.id {
        let lineage = crud_store
            .get_task_thread_lineage(materialization.thread.id.as_str())
            .await?
            .ok_or_else(|| {
                anyhow::anyhow!("non-root execution Turn has no durable internal thread lineage")
            })?;
        if lineage.child_thread_id != materialization.thread.id
            || lineage.root_thread_id != authorization_context.root_thread_id()
            || lineage.root_thread_id == lineage.child_thread_id
        {
            anyhow::bail!("execution authority envelope differs from materialized Turn scope");
        }
    }
    let authority_envelope_json = authorization_context.to_persisted_json()?;
    let runtime_draft = execution_authority
        .runtime_draft()
        .map(RuntimeDraftMaterialization::creator)
        .map(|creator| match creator {
            RuntimeDraftCreator::ScopedPrincipal {
                gateway_id,
                principal_id,
                access_class,
            } => pioneer_crud::AuthorizedTurnRuntimeDraft::ScopedPrincipal {
                gateway_id: gateway_id.clone(),
                principal_id: principal_id.clone(),
                access_class: *access_class,
            },
            RuntimeDraftCreator::Absolute { access_class } => {
                pioneer_crud::AuthorizedTurnRuntimeDraft::Absolute {
                    access_class: *access_class,
                }
            }
        });
    let execution = new_turn_execution(
        execution_owner_id,
        params.execution_backend.as_ref(),
        materialization,
    )?;
    let original_execution = pioneer_crud::TurnExecutionRecord {
        turn_id: execution.turn_id.clone(),
        thread_id: execution.thread_id.clone(),
        workspace_id: execution.workspace_id.clone(),
        executor_kind: execution.executor_kind,
        executor_key: execution.executor_key.clone(),
        status: execution.status,
        owner_id: execution.owner_id.clone(),
        owner_generation: 1,
        lease_until: execution.lease_until,
        heartbeat_at: execution.created_at,
        started_at: None,
        completed_at: None,
        created_at: execution.created_at,
        updated_at: execution.created_at,
    };
    // The admitted Turn and its execution graph form one durable transaction,
    // but the transaction does not need to inherit the RPC dispatch poll stack.
    // Own its inputs and poll the complete commit from a fresh runtime task.
    let crud_store = crud_store.clone();
    let materialization = materialization.clone();
    let reasoning_effort = reasoning_effort.map(str::to_owned);
    let execution_security_snapshot = execution_security_snapshot.clone();
    let previous = super::mark_app_context_send_write_possible();
    let result = message_fresh_task(async move {
        pioneer_crud::observe_canonical_turn_write(
            crud_store
                .materialize_authorized_turn_start_with_reasoning_effort_and_permission_audit(
                    &materialization.thread,
                    materialization.sandbox_mode,
                    &materialization.turn,
                    &materialization.input,
                    reasoning_effort.as_deref(),
                    work_owner,
                    actor,
                    audit_event,
                    authority_envelope_json.as_str(),
                    runtime_draft,
                    Some(admission),
                    Some(execution),
                    &execution_security_snapshot,
                    security_audit_events,
                    execution_graph,
                    agent_turn_response,
                ),
        )
        .await
    })
    .await
    .map_err(|error| anyhow::anyhow!("admitted turn/start persistence task failed: {error}"))?;
    super::apply_app_context_send_write_result(previous, &result);
    if result.is_ok() {
        foreground_start::note_committed_start(original_execution);
    }
    result
}

pub(super) fn new_turn_execution(
    execution_owner_id: &str,
    backend: Option<&AgentExecutionBackend>,
    materialization: &crate::thread::TurnStartMaterialization,
) -> anyhow::Result<pioneer_crud::NewTurnExecution> {
    let created_at = chrono::Utc::now().fixed_offset();
    let (executor_kind, executor_key) = match backend {
        Some(AgentExecutionBackend::CLIAgentRuntime { .. })
            if materialization.turn.mode.is_tool_free() =>
        {
            (
                pioneer_crud::TurnExecutorKind::NativeAgent,
                Some(materialization.thread.model_provider.clone()),
            )
        }
        None => (
            pioneer_crud::TurnExecutorKind::NativeAgent,
            Some(materialization.thread.model_provider.clone()),
        ),
        Some(AgentExecutionBackend::ApiProvider { provider }) => (
            pioneer_crud::TurnExecutorKind::ApiProvider,
            Some(provider.clone()),
        ),
        Some(AgentExecutionBackend::CLIAgentRuntime { runtime_id, .. }) => (
            pioneer_crud::TurnExecutorKind::CliRuntime,
            Some(runtime_id.clone()),
        ),
        Some(AgentExecutionBackend::ACPAgentRuntime { runtime_id }) => (
            pioneer_crud::TurnExecutorKind::AcpRuntime,
            Some(runtime_id.clone()),
        ),
    };
    Ok(pioneer_crud::NewTurnExecution {
        turn_id: materialization.turn.id.clone(),
        thread_id: materialization.thread.id.clone(),
        workspace_id: materialization.thread.workspace_id.clone(),
        executor_kind,
        executor_key,
        status: pioneer_crud::TurnExecutionStatus::Starting,
        owner_id: execution_owner_id.to_owned(),
        lease_until: created_at
            + chrono::Duration::seconds(super::TURN_EXECUTION_OWNER_LEASE_SECONDS),
        created_at,
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct NormalizedTurnCapabilities {
    pub(crate) plugin_selection: Option<pioneer_protocol::PluginSelectionSnapshot>,
    pub(crate) plugin_capability_ids: HashSet<String>,
    pub(crate) presentation: Vec<pioneer_protocol::TurnCapability>,
    pub(crate) execution: Vec<pioneer_protocol::TurnCapability>,
    pub(super) pack_names: HashMap<pioneer_protocol::SkillPackId, String>,
}

impl NormalizedTurnCapabilities {
    /// Keep versioned package parents, but pin the exact selected skill pack
    /// members. Pack membership in the display projection is not a Task grant.
    pub(crate) fn task_selection(&self) -> Vec<pioneer_protocol::TurnCapability> {
        use pioneer_protocol::TurnCapabilityKind;
        self.presentation
            .iter()
            .filter(|cap| {
                matches!(
                    cap.kind,
                    TurnCapabilityKind::Plugin { .. } | TurnCapabilityKind::App { .. }
                )
            })
            .chain(
                self.execution
                    .iter()
                    .filter(|cap| !self.plugin_capability_ids.contains(&cap.id)),
            )
            .cloned()
            .collect()
    }
}

fn native_grant_capability_key(capability: &pioneer_protocol::TurnCapability) -> String {
    match &capability.kind {
        pioneer_protocol::TurnCapabilityKind::McpTool {
            server_name,
            scope_kind,
            ..
        } => pioneer_protocol::mcp_server_capability_key(*scope_kind, server_name),
        _ => capability.id.clone(),
    }
}

pub(super) struct PreparedCliRuntimeNativeTurnStart {
    pending_session: PendingCliSession,
    session_turn_lease: tokio::sync::OwnedMutexGuard<()>,
    session_handle: crate::cli_runtime::manager::CLIAgentRuntimeSessionHandle,
    pub(super) task_subscription_dispatch: Option<(String, String)>,
    plugin_launch_guards: Vec<tokio::sync::OwnedMutexGuard<()>>,
    outcome: crate::thread::TurnStartOutcome,
    pub(super) user_message_capability_attachments: Vec<pioneer_protocol::UserMessageAttachment>,
    session_instance: crate::cli_runtime::session_instance::CliSessionInstanceId,
    cli_session: std::sync::Arc<dyn crate::cli_runtime::manager::CLIAgentRuntimeSession>,
    native_thread_id: String,
    turn_start_params: crate::cli_runtime::manager::CLIAgentRuntimeTurnStartParams,
    request_timeout_ms: u64,
    continuation_head: Option<crate::cli_runtime::thread_binding::CliRuntimeDeliveredTurn>,
    fresh_history: Option<(
        crate::cli_runtime::thread_binding::CliRuntimeContextBasis,
        pioneer_crud::compaction::HistoryPublication,
        CliHistoryRebuild,
    )>,
}

fn publishes_user_message_on_start(outcome: &crate::thread::TurnStartOutcome) -> bool {
    // Detached Composer published this lifecycle before Task creation.
    !outcome
        .materialization
        .thread
        .origin_kind
        .composer_execution_mode()
        .is_detached_admission(&outcome.started_notification.turn)
}

struct CliHistoryRebuild {
    original_input: pioneer_cli_agent_runtime::input::CLIRuntimeTurnInputMapping,
    initiating_thread: String,
    skills: Vec<String>,
    projection: Option<crate::turn_mcp::ResolvedMcpTurnProjection>,
    runtime_kind: CLIAgentRuntimeKind,
    runtime_cwd: String,
    max_input_tokens: Option<u64>,
    deadline_ms: u64,
}

struct PreparedCliRuntimeCombinedPreflight {
    plan: crate::cli_runtime::skills::CliRuntimeCombinedPreflightPlan,
    codex_mcp_launch_projection:
        Option<crate::cli_runtime::codex_mcp::CodexMcpSessionLaunchProjection>,
    claude_mcp_launch_projection:
        Option<crate::cli_runtime::claude_mcp::ClaudeMcpSessionLaunchProjection>,
    opencode_mcp_launch_projection:
        Option<crate::cli_runtime::opencode_mcp::OpenCodeMcpSessionLaunchProjection>,
    acp_mcp_launch_projection: Option<crate::cli_runtime::acp_mcp::AcpMcpProjection>,
    max_input_tokens: Option<u64>,
}

struct PreparedCliRuntimeDelivery {
    prepared_history: Option<(
        crate::compaction::frozen::PreparedHistory,
        pioneer_crud::TaskReadAuthorityRevision,
    )>,
    frozen_hold: Option<pioneer_crud::FrozenReadHold>,
    plan: pioneer_promt::CompiledInstructionDeliveryPlan,
    sent_context_basis: Option<crate::cli_runtime::thread_binding::CliRuntimeSentContextBasis>,
}

struct CliRuntimeAdmissionPhase {
    ingress: Option<crate::cli_runtime::manager::StartingCliSession>,
    claude_proposal: uuid::Uuid,
    persisted_context_binding: Option<pioneer_crud::CliRuntimeThreadBindingRecord>,
    acp_native_session: Option<String>,
    plugin_selection: Option<pioneer_protocol::PluginSelectionSnapshot>,
    plugin_launch_guards: Vec<tokio::sync::OwnedMutexGuard<()>>,
    thread: pioneer_protocol::Thread,
    normalized_presentation_capabilities: Vec<pioneer_protocol::TurnCapability>,
    normalized_pack_names: HashMap<pioneer_protocol::SkillPackId, String>,
    manager: std::sync::Arc<crate::cli_runtime::manager::CLIAgentRuntimeManager>,
    continuation_thread_id: String,
    continuation_head: Option<crate::cli_runtime::thread_binding::CliRuntimeDeliveredTurn>,
    continuation_context_basis: Option<crate::cli_runtime::thread_binding::CliRuntimeContextBasis>,
    bootstrap_provider_context: bool,
    session_key: crate::cli_runtime::manager::CLIAgentRuntimeSessionKey,
    session_turn_lease: tokio::sync::OwnedMutexGuard<()>,
    combined_preflight: crate::cli_runtime::skills::CliRuntimeCombinedPreflightPlan,
    codex_mcp_launch_projection:
        Option<crate::cli_runtime::codex_mcp::CodexMcpSessionLaunchProjection>,
    claude_mcp_launch_projection:
        Option<crate::cli_runtime::claude_mcp::ClaudeMcpSessionLaunchProjection>,
    opencode_mcp_launch_projection:
        Option<crate::cli_runtime::opencode_mcp::OpenCodeMcpSessionLaunchProjection>,
    acp_mcp_launch_projection: Option<crate::cli_runtime::acp_mcp::AcpMcpProjection>,
    max_input_tokens: Option<u64>,
}

struct CliRuntimeStartedPhase {
    resolved_artifacts: Vec<ResolvedArtifactInput>,
    outcome: crate::thread::TurnStartOutcome,
    user_message_capability_attachments: Vec<pioneer_protocol::UserMessageAttachment>,
    proxy_url: Option<String>,
    input_mapping: pioneer_cli_agent_runtime::input::CLIRuntimeTurnInputMapping,
    effective_approval_policy: String,
    sandbox_policy_value: Option<JsonValue>,
    provider_permissions_id: Option<String>,
    effective_cli_runtime_effort: Option<String>,
    cli_runtime_personality: Option<String>,
    cli_runtime_summary: Option<String>,
    security_params: TurnStartParams,
}

struct CliRuntimeMaterializedPhase {
    security_snapshot: pioneer_protocol::TurnExecutionSecuritySnapshot,
    installed_skills: Vec<crate::cli_runtime::skills::CliRuntimeSkillInstallResult>,
    selected_skill_names: Vec<String>,
    native_event_budget: pioneer_cli_agent_runtime::NativeEventBudget,
}

pub(super) struct RestoredCliRuntimeLaunchSpec {
    pub(super) binding: pioneer_crud::CliRuntimeTurnBindingRecord,
    pub(super) runtime_kind: CLIAgentRuntimeKind,
    pub(super) runtime: pioneer_config::EffectiveGatewayCliAgentRuntimeInstanceConfig,
    pub(super) session_key: crate::cli_runtime::manager::CLIAgentRuntimeSessionKey,
    pub(super) launch_spec: crate::cli_runtime::continuation::CliSessionLaunchSpec,
    pub(super) native_cwd: String,
    pub(super) sandbox: Option<JsonValue>,
    pub(super) permissions: Option<String>,
    pub(super) elevated_instructions:
        pioneer_cli_agent_runtime::instructions::CLIRuntimeElevatedInstructions,
}

pub(super) enum CliRuntimeLaunchSpecRestore {
    Ready(RestoredCliRuntimeLaunchSpec),
    Unavailable { diagnostic: String },
    InvalidBinding { diagnostic: String },
}

pub(super) enum CliRuntimeRecoveryStartFailure {
    Unavailable { diagnostic: String },
    InvalidBinding { diagnostic: String },
}

impl From<anyhow::Error> for CliRuntimeRecoveryStartFailure {
    fn from(error: anyhow::Error) -> Self {
        Self::Unavailable {
            diagnostic: format!("{error:#}"),
        }
    }
}

const TASK_INITIAL_CLI_DISPATCH: &str = pioneer_crud::CrudStore::TASK_INITIAL_CLI_DISPATCH;
const TASK_INITIAL_CLI_ACCEPTED: &str = pioneer_crud::CrudStore::TASK_INITIAL_CLI_ACCEPTED;

pub(crate) struct TaskInitialCliStart<'a> {
    run_id: &'a str,
    worker_id: &'a str,
    deferred_turn_id: Option<String>,
    request: InitialCliRequest,
}

enum InitialCliRequest {
    Unsent,
    Uncertain,
    Accepted(String),
}

fn task_initial_cli_event(
    binding: &pioneer_crud::CliRuntimeTurnBindingRecord,
    attempt_id: &str,
    method: &str,
    native_turn_id: Option<String>,
) -> pioneer_crud::NewCliRuntimeNativeEvent {
    pioneer_crud::NewCliRuntimeNativeEvent {
        id: format!("{attempt_id}:{method}"),
        runtime_id: binding.runtime_id.clone(),
        runtime_kind: binding.runtime_kind.clone(),
        workspace_id: Some(binding.workspace_id.clone()),
        thread_id: Some(binding.thread_id.clone()),
        turn_id: Some(binding.turn_id.clone()),
        native_thread_id: Some(binding.native_thread_id.clone()),
        native_turn_id,
        native_method: method.to_owned(),
        payload_redacted_json: "{}".to_owned(),
        sequence: 0,
        created_at: chrono::Utc::now().fixed_offset(),
    }
}

/// Execution-bound facts already admitted by the canonical Threads adapter.
/// These never become model-facing payload or a broader principal admission.
pub(super) struct DetachedAgentThreadAdmission {
    pub author: pioneer_protocol::TurnAuthorSnapshot,
    pub security_snapshot: pioneer_protocol::TurnExecutionSecuritySnapshot,
    pub launch: pioneer_protocol::AgentLaunchSelection,
    pub identity: pioneer_protocol::AgentIdentityProjection,
    pub profile: pioneer_protocol::AgentExecutionProfileProjection,
    pub grant: pioneer_tasks::TaskAgentAuthorizationGrantSeed,
    pub creator_work_graph_root_execution_id: String,
    pub action: pioneer_crud::AgentCommitInput,
}

// The final serialized request is prepared and budget-checked before the parent
// is durable. Only the separate authorization context is built after admission.
struct ComposerDetachedTaskPlan {
    native_context: Option<pioneer_protocol::NativeContextBudget>,
    native_summary: Option<pioneer_protocol::NativeSummaryContext>,
    prepared: pioneer_tasks::PreparedComposerTask,
    resolved_launch: Option<(
        pioneer_protocol::AgentIdentityProjection,
        pioneer_protocol::AgentExecutionProfileProjection,
    )>,
}

fn task_creator_actor_id(actor: &pioneer_protocol::PersistedActorRef) -> Option<String> {
    match actor {
        pioneer_protocol::PersistedActorRef::Principal(principal_id) => {
            Some(principal_id.to_string())
        }
        pioneer_protocol::PersistedActorRef::AgentExecution(execution_id) => {
            Some(execution_id.to_string())
        }
        pioneer_protocol::PersistedActorRef::System => None,
    }
}

pub(super) type TaskHistory = super::AbortOnDropMessageTask<
    anyhow::Result<(
        pioneer_agent::AgentTurnHookRuntimeContext,
        Vec<pioneer_provider::ChatMessage>,
        Option<crate::compaction::frozen::PreparedHistory>,
    )>,
>;

pub(super) enum TurnStartSuccessResponse {
    TurnStart,
    VoiceSessionFinalizeAccepted {
        session_id: String,
    },
    Task {
        history_job: Option<TaskHistory>,
        permission_profile: pioneer_protocol::TurnPermissionProfileSnapshot,
        execution_security_snapshot: pioneer_protocol::TurnExecutionSecuritySnapshot,
        continuation_thread_id: String,
        context_thread_id: String,
        task_run_id: String,
        execution_id: String,
        agent_author: Option<pioneer_protocol::TurnAuthorSnapshot>,
        agent_turn_response: pioneer_crud::AgentTurnResponseInput,
        admitted_outcome: Option<Box<crate::thread::TurnStartOutcome>>,
        completion: std::sync::Arc<
            std::sync::Mutex<
                Option<
                    tokio::sync::oneshot::Sender<anyhow::Result<PreparedCliRuntimeNativeTurnStart>>,
                >,
            >,
        >,
    },
    DurableAgent {
        permission_profile: pioneer_protocol::TurnPermissionProfileSnapshot,
        execution_security_snapshot: pioneer_protocol::TurnExecutionSecuritySnapshot,
        continuation_thread_id: String,
        context_thread_id: String,
        agent_author: pioneer_protocol::TurnAuthorSnapshot,
        admitted_outcome: Option<Box<crate::thread::TurnStartOutcome>>,
        completion: std::sync::Arc<
            std::sync::Mutex<
                Option<
                    tokio::sync::oneshot::Sender<anyhow::Result<PreparedCliRuntimeNativeTurnStart>>,
                >,
            >,
        >,
    },
}

impl TurnStartSuccessResponse {
    fn continuation_thread_id<'a>(&'a self, execution_thread_id: &'a str) -> &'a str {
        match self {
            Self::Task {
                continuation_thread_id,
                ..
            }
            | Self::DurableAgent {
                continuation_thread_id,
                ..
            } => continuation_thread_id.as_str(),
            Self::TurnStart | Self::VoiceSessionFinalizeAccepted { .. } => execution_thread_id,
        }
    }

    fn context_thread_id<'a>(&'a self, execution_thread_id: &'a str) -> &'a str {
        match self {
            Self::Task {
                context_thread_id, ..
            }
            | Self::DurableAgent {
                context_thread_id, ..
            } => context_thread_id.as_str(),
            Self::TurnStart | Self::VoiceSessionFinalizeAccepted { .. } => execution_thread_id,
        }
    }

    fn is_task(&self) -> bool {
        matches!(self, Self::Task { .. })
    }

    fn task_permission_profile(&self) -> Option<pioneer_protocol::TurnPermissionProfileSnapshot> {
        match self {
            Self::Task {
                permission_profile, ..
            }
            | Self::DurableAgent {
                permission_profile, ..
            } => Some(permission_profile.clone()),
            Self::TurnStart | Self::VoiceSessionFinalizeAccepted { .. } => None,
        }
    }

    fn task_agent_author(&self) -> Option<pioneer_protocol::TurnAuthorSnapshot> {
        match self {
            Self::Task { agent_author, .. } => agent_author.clone(),
            Self::DurableAgent { agent_author, .. } => Some(agent_author.clone()),
            Self::TurnStart | Self::VoiceSessionFinalizeAccepted { .. } => None,
        }
    }

    fn agent_turn_response(&self) -> Option<pioneer_crud::AgentTurnResponseInput> {
        match self {
            Self::Task {
                agent_turn_response,
                ..
            } => Some(agent_turn_response.clone()),
            Self::TurnStart
            | Self::VoiceSessionFinalizeAccepted { .. }
            | Self::DurableAgent { .. } => None,
        }
    }

    fn task_execution_security_snapshot(
        &self,
    ) -> Option<pioneer_protocol::TurnExecutionSecuritySnapshot> {
        match self {
            Self::Task {
                execution_security_snapshot,
                ..
            }
            | Self::DurableAgent {
                execution_security_snapshot,
                ..
            } => Some(execution_security_snapshot.clone()),
            Self::TurnStart | Self::VoiceSessionFinalizeAccepted { .. } => None,
        }
    }

    fn task_queue_identity(&self) -> Option<(&str, &str)> {
        match self {
            Self::Task {
                task_run_id,
                execution_id,
                ..
            } => Some((task_run_id.as_str(), execution_id.as_str())),
            Self::TurnStart
            | Self::VoiceSessionFinalizeAccepted { .. }
            | Self::DurableAgent { .. } => None,
        }
    }

    fn complete_task(&self, result: anyhow::Result<PreparedCliRuntimeNativeTurnStart>) -> bool {
        let completion = match self {
            Self::Task { completion, .. } | Self::DurableAgent { completion, .. } => completion,
            Self::TurnStart | Self::VoiceSessionFinalizeAccepted { .. } => return false,
        };
        let sender = completion.lock().ok().and_then(|mut sender| sender.take());
        if let Some(sender) = sender {
            return sender.send(result).is_ok();
        }
        false
    }
}

fn cli_runtime_forbidden_input_kind(input: &UserInput) -> Option<&'static str> {
    match input {
        UserInput::SpeechVoice { .. } => Some("speech_voice"),
        UserInput::Text { .. } | UserInput::AppContext { .. } => None,
        UserInput::Image { .. }
        | UserInput::LocalImage { .. }
        | UserInput::File { .. }
        | UserInput::LocalFile { .. }
        | UserInput::Audio { .. }
        | UserInput::LocalAudio { .. }
        | UserInput::Video { .. }
        | UserInput::LocalVideo { .. }
        | UserInput::Artifact { .. } => None,
        UserInput::Mention { .. } => Some("mention"),
    }
}

fn cli_runtime_execution_disabled_message() -> String {
    "CLI agent runtime execution is disabled or no CLI runtimes are configured".to_owned()
}

fn execution_backend_allows_agent_skill_overlay(
    execution_backend: Option<&AgentExecutionBackend>,
) -> bool {
    matches!(
        execution_backend,
        None | Some(AgentExecutionBackend::ApiProvider { .. })
    )
}

// Recovery resumes the same Turn without taking its retained lease again.
// A separate, short-lived transition mutex in the same session ownership map
// therefore fences resume/native admission against background terminal effects.
#[derive(Default)]
pub(super) struct CliRuntimeSessionTurnLocks {
    lease: Arc<tokio::sync::Mutex<()>>,
    transition: Arc<tokio::sync::Mutex<()>>,
    terminal_phase: Option<(String, &'static str, std::time::Instant)>,
}

impl MessageProcessor {
    #[allow(clippy::too_many_arguments)]
    async fn admit_composite_execution_request(
        &self,
        admission: &mut ExecutionAuthorizationAdmission,
        entry_point: crate::authorization::ExecutionAdmissionEntryPoint,
        additional_required_actions: Vec<crate::authorization::ResourceAction>,
        workspace_id: &str,
        target_thread_id: &str,
        provider: &str,
        model: &str,
        params: &TurnStartParams,
        capabilities: &[pioneer_protocol::TurnCapability],
    ) -> Result<(), TurnStartFailure> {
        if admission.workspace_id() != workspace_id
            || admission.target_thread_id() != target_thread_id
            || params.thread_id.trim() != target_thread_id
        {
            return Err(TurnStartFailure::policy_denied(
                "execution target differs from the authorized thread".to_owned(),
            )
            .with_task_cause(pioneer_tasks::TaskStartCause::Policy));
        }
        let provider_authority_fingerprint = match params.execution_backend.as_ref() {
            Some(AgentExecutionBackend::CLIAgentRuntime { .. })
            | Some(AgentExecutionBackend::ACPAgentRuntime { .. }) => None,
            _ => Some(
                self.provider_registry
                    .authority_fingerprint_for_workspace(workspace_id, provider)
                    .map_err(|error| {
                        TurnStartFailure::unavailable(format!(
                            "provider authority could not be resolved: {error:#}"
                        ))
                    })?
                    .as_str()
                    .to_owned(),
            ),
        };
        let request = crate::authorization::ExecutionAdmissionRequest::for_turn(
            entry_point,
            crate::authorization::ResourceAction::AgentTurnStart,
            additional_required_actions,
            workspace_id,
            admission.root_thread_id(),
            provider,
            model,
            params,
            capabilities,
            provider_authority_fingerprint,
        )
        .map_err(|error| {
            TurnStartFailure::invalid_input(format!("invalid composite execution intent: {error}"))
        })?;
        admission
            .authorize_composite(self.crud_store.as_ref(), &request)
            .await
            .map_err(|error| {
                TurnStartFailure::policy_denied(format!("execution authorization denied: {error}"))
            })
    }

    pub(super) async fn enforce_scoped_skill_capability_projection(
        &self,
        workspace_id: &str,
        capabilities: &[pioneer_protocol::TurnCapability],
    ) -> Result<(), TurnStartFailure> {
        let context = self.skills_runtime_context(workspace_id).map_err(|error| {
            TurnStartFailure::unavailable(format!(
                "Member skill projection is unavailable: {error:#}"
            ))
        })?;
        let catalog = self
            .load_skills_catalog(workspace_id, &context)
            .await
            .map_err(|error| {
                TurnStartFailure::unavailable(format!(
                    "Member skill projection is unavailable: {error:#}"
                ))
            })?;
        let workspace_policies = self
            .crud_store
            .list_workspace_skill_policies(workspace_id)
            .await
            .map_err(|error| {
                TurnStartFailure::unavailable(format!(
                    "Member skill projection is unavailable: {error:#}"
                ))
            })?;
        let policy_set = self.build_policy_set(&catalog.skills, &workspace_policies, &context);
        let installations = self
            .crud_store
            .list_skill_installations()
            .await
            .map_err(|error| {
                TurnStartFailure::unavailable(format!(
                    "Member skill projection is unavailable: {error:#}"
                ))
            })?
            .into_iter()
            .map(|installation| (installation.skill_id.clone(), installation))
            .collect::<HashMap<_, _>>();

        for capability in capabilities {
            let pioneer_protocol::TurnCapabilityKind::Skill {
                skill_id,
                pack_id: None,
            } = &capability.kind
            else {
                continue;
            };
            if capability.id != pioneer_protocol::skill_capability_key(skill_id) {
                return Err(TurnStartFailure::invalid_input(format!(
                    "skill capability `{}` does not match its server identity",
                    capability.id
                )));
            }
            let skill = catalog
                .skills
                .iter()
                .find(|skill| &skill.identity.skill_id == skill_id)
                .ok_or_else(|| {
                    TurnStartFailure::invalid_input(format!("skill `{skill_id}` is not installed"))
                })?;
            if !skill.is_available() {
                return Err(TurnStartFailure::unavailable(format!(
                    "skill `{skill_id}` is unavailable"
                )));
            }
            if !pioneer_skills::effective_policy_for_skill(skill, &policy_set).enabled {
                return Err(TurnStartFailure::policy_denied(format!(
                    "skill `{skill_id}` is not enabled for workspace `{workspace_id}`"
                ))
                .with_task_cause(pioneer_tasks::TaskStartCause::Policy));
            }

            match skill.identity.source_kind {
                pioneer_skills::SkillSourceKind::System => {
                    if let Some(installation) = installations.get(skill_id)
                        && (installation.source_kind != "system"
                            || installation.fingerprint != skill.identity.fingerprint)
                    {
                        return Err(TurnStartFailure::invalid_input(format!(
                            "system skill `{skill_id}` does not match its installed identity"
                        )));
                    }
                }
                pioneer_skills::SkillSourceKind::User
                | pioneer_skills::SkillSourceKind::Registry => {
                    let installation = installations.get(skill_id).ok_or_else(|| {
                        TurnStartFailure::invalid_input(format!(
                            "skill `{skill_id}` is not installed"
                        ))
                    })?;
                    if installation.scope_key != workspace_id
                        || installation.source_kind != skill.identity.source_kind.as_db_value()
                        || installation.fingerprint != skill.identity.fingerprint
                        || installation.version != skill.identity.version_hint
                    {
                        return Err(TurnStartFailure::invalid_input(format!(
                            "skill `{skill_id}` does not match its active workspace installation"
                        )));
                    }
                }
            }
        }
        Ok(())
    }

    pub(super) async fn validate_mode_skill_capabilities(
        &self,
        mode: pioneer_protocol::ThreadMode,
        workspace_id: &str,
        capabilities: &[pioneer_protocol::TurnCapability],
    ) -> Result<pioneer_skills::SkillCatalogSnapshot, TurnStartFailure> {
        if mode.is_tool_free() {
            if !capabilities.is_empty() {
                return Err(TurnStartFailure::invalid_input(
                    "This mode cannot activate tools",
                ));
            }
            return Ok(pioneer_skills::SkillCatalogSnapshot {
                version: 0,
                generated_at_unix: 0,
                skills: Vec::new(),
            });
        }
        self.validate_turn_skill_capabilities(workspace_id, capabilities)
            .await
    }

    pub(crate) async fn validate_turn_skill_capabilities(
        &self,
        workspace_id: &str,
        capabilities: &[pioneer_protocol::TurnCapability],
    ) -> Result<pioneer_skills::SkillCatalogSnapshot, TurnStartFailure> {
        let selected = capabilities
            .iter()
            .filter_map(|capability| match &capability.kind {
                pioneer_protocol::TurnCapabilityKind::Skill { skill_id, pack_id } => {
                    if pack_id.is_some() {
                        return None;
                    }
                    Some((capability, skill_id))
                }
                pioneer_protocol::TurnCapabilityKind::Plugin { .. }
                | pioneer_protocol::TurnCapabilityKind::App { .. }
                | pioneer_protocol::TurnCapabilityKind::SkillPack { .. }
                | pioneer_protocol::TurnCapabilityKind::McpServer { .. }
                | pioneer_protocol::TurnCapabilityKind::McpTool { .. } => None,
            })
            .collect::<Vec<_>>();
        if capabilities.iter().any(|capability| {
            matches!(
                capability.kind,
                pioneer_protocol::TurnCapabilityKind::Skill {
                    pack_id: Some(_),
                    ..
                } | pioneer_protocol::TurnCapabilityKind::SkillPack { .. }
            )
        }) {
            return Err(TurnStartFailure::invalid_input(
                "skill pack metadata reached the ordinary skill validation boundary",
            ));
        }
        let context = self.skills_runtime_context(workspace_id).map_err(|error| {
            TurnStartFailure::unavailable(format!(
                "failed to resolve skills runtime context: {error:#}"
            ))
        })?;
        let catalog = self
            .load_skills_catalog(workspace_id, &context)
            .await
            .map_err(|error| {
                TurnStartFailure::unavailable(format!("failed to load skills catalog: {error:#}"))
            })?;

        for (capability, skill_id) in selected {
            let expected_capability_id = format!("skill:{skill_id}");
            if capability.id != expected_capability_id {
                return Err(TurnStartFailure::invalid_input(format!(
                    "skill capability `{}` must use exact ID `{expected_capability_id}`",
                    capability.id
                )));
            }
            let Some(skill) = catalog
                .skills
                .iter()
                .find(|skill| &skill.identity.skill_id == skill_id)
            else {
                return Err(TurnStartFailure::invalid_input(format!(
                    "skill `{skill_id}` was not found"
                )));
            };
            if !skill.is_available() {
                return Err(TurnStartFailure::unavailable(format!(
                    "skill `{skill_id}` is unavailable"
                )));
            }
        }
        Ok(catalog)
    }

    /// Public Task creation selects parents only. Freeze the server-derived
    /// native grants before the ordinary Task admission; execution later uses
    /// the durable ceiling and rechecks the pinned parent revision.
    pub(super) async fn normalize_new_task_launch_capabilities(
        &self,
        workspace: &str,
        launch: &mut pioneer_protocol::AgentLaunchSelection,
    ) -> anyhow::Result<NormalizedTurnCapabilities> {
        let requested =
            super::agent_action_tools::task_launch_selection_capabilities(&launch.execution)?;
        let normalized = self
            .normalize_turn_skill_capabilities(workspace, &requested)
            .await
            .map_err(|error| anyhow::anyhow!(error))?;
        if normalized.plugin_selection.is_some() {
            // Public native grant fields are not a trusted plugin expansion.
            // They may describe separately selected standalone components only.
            let supplied =
                super::agent_action_tools::launch_selection_capabilities(&launch.execution)?;
            anyhow::ensure!(
                supplied
                    .iter()
                    .all(|cap| normalized.execution.iter().any(|eligible| !normalized
                        .plugin_capability_ids
                        .contains(&eligible.id)
                        && native_grant_capability_key(eligible) == cap.id)),
                "Task native grants are outside its standalone selection"
            );
        }
        super::agent_action_tools::pin_launch_selection_capabilities(
            launch,
            &normalized.execution,
        )?;
        if normalized.plugin_selection.is_some() {
            launch.execution.selected_capabilities = normalized.task_selection();
        }
        Ok(normalized)
    }

    /// Durable Task grants remain native IDs, while their selection preserves
    /// parents. Reuse the public resolver, then cap its result by that exact
    /// server-persisted ceiling. A new parent revision never repairs an old Task.
    pub(crate) async fn normalize_task_launch_capabilities(
        &self,
        workspace: &str,
        selection: &pioneer_protocol::AgentExecutionSelection,
    ) -> anyhow::Result<NormalizedTurnCapabilities> {
        let requested = super::agent_action_tools::task_launch_selection_capabilities(selection)?;
        let mut normalized = self
            .normalize_selected_turn_capabilities(workspace, &requested)
            .await
            .map_err(TurnStartFailure::into_task_capability_error)?;
        if normalized.plugin_selection.is_some() {
            let granted = super::agent_action_tools::launch_selection_capabilities(selection)?;
            let snapshot = normalized
                .plugin_selection
                .as_ref()
                .expect("selection checked");
            for cap in &granted {
                if normalized
                    .execution
                    .iter()
                    .any(|eligible| native_grant_capability_key(eligible) == cap.id)
                {
                    continue;
                }
                let (kind, id) = match &cap.kind {
                    pioneer_protocol::TurnCapabilityKind::Skill { skill_id, .. } => {
                        ("skill", skill_id.to_string())
                    }
                    pioneer_protocol::TurnCapabilityKind::McpServer {
                        name,
                        scope_kind: pioneer_protocol::McpScopeKind::Workspace,
                    } => (
                        "mcp",
                        self.crud_store
                            .find_mcp_server_installation("workspace", workspace, name)
                            .await?
                            .and_then(|row| row.id)
                            .unwrap_or_default(),
                    ),
                    _ => anyhow::bail!("Task grant is outside its selected capabilities"),
                };
                anyhow::ensure!(
                    snapshot
                        .children
                        .iter()
                        .any(|child| child.kind == kind && child.id == id),
                    "Task grant is outside its selected plugin components"
                );
            }
            anyhow::ensure!(
                normalized
                    .execution
                    .iter()
                    .filter(|cap| !normalized.plugin_capability_ids.contains(&cap.id))
                    .all(|cap| granted
                        .iter()
                        .any(|grant| grant.id == native_grant_capability_key(cap))),
                "Task standalone selection differs from its grant"
            );
            let ceiling = granted
                .into_iter()
                .map(|cap| cap.id)
                .collect::<HashSet<_>>();
            normalized
                .execution
                .retain(|cap| ceiling.contains(&native_grant_capability_key(cap)));
            normalized
                .plugin_capability_ids
                .retain(|id| ceiling.contains(id));
        }
        Ok(normalized)
    }

    /// Restore parent presentation from a trusted ready Turn. This is used only
    /// for server-side inheritance, never for a public raw-child selection.
    pub(crate) async fn inherited_plugin_presentation(
        &self,
        workspace: &str,
        source_turn: &str,
        execution: &[pioneer_protocol::TurnCapability],
    ) -> anyhow::Result<Vec<pioneer_protocol::TurnCapability>> {
        let Some(snapshot) = super::packages::validate_cli_plugin_selection(
            self.crud_store.as_ref(),
            workspace,
            source_turn,
        )
        .await?
        else {
            return Ok(execution.to_vec());
        };
        self.plugin_presentation_from_selection(workspace, &snapshot, execution)
            .await
    }

    pub(super) async fn plugin_presentation_from_selection(
        &self,
        workspace: &str,
        snapshot: &pioneer_protocol::PluginSelectionSnapshot,
        execution: &[pioneer_protocol::TurnCapability],
    ) -> anyhow::Result<Vec<pioneer_protocol::TurnCapability>> {
        let mut presentation = Vec::new();
        for cap in execution {
            let id = match &cap.kind {
                pioneer_protocol::TurnCapabilityKind::Skill { skill_id, .. } => {
                    skill_id.to_string()
                }
                pioneer_protocol::TurnCapabilityKind::McpServer {
                    name,
                    scope_kind: pioneer_protocol::McpScopeKind::Workspace,
                }
                | pioneer_protocol::TurnCapabilityKind::McpTool {
                    server_name: name,
                    scope_kind: pioneer_protocol::McpScopeKind::Workspace,
                    ..
                } => self
                    .crud_store
                    .find_mcp_server_installation("workspace", workspace, name)
                    .await?
                    .and_then(|row| row.id)
                    .unwrap_or_else(|| cap.id.clone()),
                _ => cap.id.clone(),
            };
            if !snapshot.children.iter().any(|child| child.id == id) {
                presentation.push(cap.clone());
            }
        }
        for parent in &snapshot.parents {
            presentation.push(pioneer_protocol::package_capability(
                parent.kind,
                &parent.id,
                parent.revision,
            ));
        }
        Ok(presentation)
    }

    /// Include workspace opt-in plugins for new turns through the same native
    /// resolver, ownership snapshot and launch admission as explicit selection.
    pub(crate) async fn normalize_turn_skill_capabilities(
        &self,
        workspace_id: &str,
        capabilities: &[pioneer_protocol::TurnCapability],
    ) -> Result<NormalizedTurnCapabilities, TurnStartFailure> {
        let mut selected = capabilities.to_vec();
        for kind in [
            pioneer_protocol::PackageKind::Plugin,
            pioneer_protocol::PackageKind::App,
        ] {
            for parent in self
                .crud_store
                .list_package_installations(workspace_id, kind)
                .await
                .map_err(|_| TurnStartFailure::unavailable("package inventory unavailable"))?
            {
                let key = pioneer_protocol::package_capability(kind, &parent.id, parent.revision);
                if parent.enabled
                    && parent.allow_implicit_invocation
                    && parent.execution_committed()
                    && !selected.iter().any(|cap| cap.id == key.id)
                {
                    selected.push(key);
                }
            }
        }
        self.normalize_selected_turn_capabilities(workspace_id, &selected)
            .await
    }

    pub(crate) async fn normalize_selected_turn_capabilities(
        &self,
        workspace_id: &str,
        capabilities: &[pioneer_protocol::TurnCapability],
    ) -> Result<NormalizedTurnCapabilities, TurnStartFailure> {
        scope_current_stage(Stage::SkillsNormalize, async {
        use pioneer_protocol::{TurnCapability, TurnCapabilityKind};

        let _skills_guard = self.acquire_skills_write_lock().await;
        let mut presentation = Vec::with_capacity(capabilities.len());
        let mut full_pack_ids = HashSet::new();
        let mut pack_children = HashMap::new();
        let mut pack_names = HashMap::new();
        let mut plugin_leaves = HashMap::new();
        let mut plugin_capability_ids = HashSet::new();
        let mut plugin_selection = pioneer_protocol::PluginSelectionSnapshot {
            phase: "prepared".into(),
            ..Default::default()
        };
        // This is the native operational projection, not a second resolver.
        // Disabled/unavailable installed members are omitted from input leaves;
        // trust/security/dependencies are resolved with the real MCP projection
        // later, and only that resolver's bindings become the ready snapshot.
        let mut plugin_skill_projection=None;

        for capability in capabilities {
            match &capability.kind {
                TurnCapabilityKind::Plugin { plugin_id, expected_revision }
                | TurnCapabilityKind::App { app_id: plugin_id, expected_revision } => {
                    let owner_kind = if matches!(&capability.kind, TurnCapabilityKind::App { .. }) { pioneer_protocol::PackageKind::App } else { pioneer_protocol::PackageKind::Plugin };
                    if plugin_selection.parents.iter().any(|p| &p.id == plugin_id) {
                        return Err(TurnStartFailure::invalid_input(
                            "duplicate plugin selection",
                        ));
                    }
                    let parent = self
                        .crud_store
                        .find_package_installation(plugin_id)
                        .await
                        .map_err(|_| TurnStartFailure::unavailable("plugin inventory unavailable"))?
                        .filter(|p| {
                            p.kind == owner_kind
                                && p.workspace_id == workspace_id
                                && p.enabled
                                && p.execution_committed()
                                && p.revision == *expected_revision
                        })
                        .ok_or_else(|| {
                            TurnStartFailure::invalid_input(
                                "plugin unavailable or revision changed",
                            )
                        })?;
                    let components = self
                        .crud_store
                        .list_plugin_components(plugin_id)
                        .await
                        .map_err(|_| {
                            TurnStartFailure::unavailable("plugin components unavailable")
                        })?;
                    if plugin_skill_projection.is_none() && components.iter().any(|c|c.kind=="skill"&&c.status=="installed") {
                        plugin_skill_projection=Some({
            let context = self
                .skills_runtime_context(workspace_id)
                .map_err(|_| TurnStartFailure::unavailable("skill projection unavailable"))?;
            let catalog = self
                .load_skills_catalog(workspace_id, &context)
                .await
                .map_err(|_| TurnStartFailure::unavailable("skill projection unavailable"))?;
            let policies = self
                .crud_store
                .list_workspace_skill_policies(workspace_id)
                .await
                .map_err(|_| TurnStartFailure::unavailable("skill projection unavailable"))?;
            let policy_set = self.build_policy_set(&catalog.skills, &policies, &context);
            catalog
                .skills
                .iter()
                .map(|s| {
                    (
                        s.identity.skill_id.clone(),
                        super::skills::member_skill_is_operationally_visible(
                            s,
                            &pioneer_skills::effective_policy_for_skill(s, &policy_set),
                            true,
                        ),
                    )
                })
                .collect::<HashMap<_, _>>()
                        });
                    }
                    let mut leaves = Vec::new();
                    for component in components.iter().filter(|c| c.status == "installed") {
                        let (id, leaf, mcp_enabled) = match component.kind.as_str() {
                            "skill" => {
                                let skill_id = pioneer_protocol::SkillId::new(
                                    component.skill_id.clone().ok_or_else(|| {
                                        TurnStartFailure::invalid_input("plugin child missing")
                                    })?,
                                )
                                .map_err(|_| {
                                    TurnStartFailure::invalid_input("plugin child invalid")
                                })?;
                                if self
                                    .crud_store
                                    .find_skill_installation(&skill_id)
                                    .await
                                    .map_err(|_| {
                                        TurnStartFailure::unavailable("skill inventory unavailable")
                                    })?
                                    .is_none_or(|c| c.scope_key != workspace_id)
                                {
                                    return Err(TurnStartFailure::invalid_input(
                                        "plugin skill missing",
                                    ));
                                }
                                (
                                    skill_id.to_string(),
                                    TurnCapability {
                                        id: pioneer_protocol::skill_capability_key(&skill_id),
                                        label: None,
                                        kind: TurnCapabilityKind::Skill {
                                            skill_id,
                                            pack_id: None,
                                        },
                                    },
                                    true,
                                )
                            }
                            "mcp" => {
                                let rows = self
                                    .crud_store
                                    .list_mcp_server_installations("workspace", workspace_id)
                                    .await
                                    .map_err(|_| {
                                        TurnStartFailure::unavailable("MCP inventory unavailable")
                                    })?;
                                let row = rows
                                    .into_iter()
                                    .find(|r| r.id == component.mcp_installation_id)
                                    .ok_or_else(|| {
                                        TurnStartFailure::invalid_input("plugin MCP missing")
                                    })?;
                                (
                                    row.id.clone().unwrap(),
                                    TurnCapability {
                                        id: pioneer_protocol::mcp_server_capability_key(
                                            pioneer_protocol::McpScopeKind::Workspace,
                                            &row.name,
                                        ),
                                        label: None,
                                        kind: TurnCapabilityKind::McpServer {
                                            name: row.name,
                                            scope_kind: pioneer_protocol::McpScopeKind::Workspace,
                                        },
                                    },
                                    row.enabled,
                                )
                            }
                            _ => {
                                return Err(TurnStartFailure::invalid_input(
                                    "plugin component invalid",
                                ));
                            }
                        };
                        plugin_selection
                            .children
                            .push(pioneer_protocol::PluginSelectedChild {
                                kind: component.kind.clone(),
                                id,
                                parent_id: plugin_id.clone(),
                            });
                        let eligible = match &leaf.kind {
                            TurnCapabilityKind::Skill { skill_id, .. } => plugin_skill_projection.as_ref().and_then(|projection|projection.get(skill_id))
                                .copied()
                                .unwrap_or(false),
                            _ => mcp_enabled,
                        };
                        if eligible {
                            plugin_capability_ids.insert(leaf.id.clone());
                            leaves.push(leaf);
                        }
                    }
                    plugin_selection
                        .parents
                        .push(pioneer_protocol::PluginSelectedParent {
                            kind: parent.kind,
                            id: plugin_id.clone(),
                            revision: *expected_revision,
                        });
                    plugin_leaves.insert(plugin_id.clone(), leaves);
                    presentation.push(TurnCapability {
                        label: Some(if parent.kind==pioneer_protocol::PackageKind::App {
                            (||->anyhow::Result<String>{
                                let manifest=pioneer_apps::AppManifest::parse(parent.app_manifest_json.as_deref().context("App manifest missing")?.as_bytes())?;
                                let locales=manifest.validate_localizations_json(parent.app_localizations_json.as_deref().context("App localizations missing")?.as_bytes())?;
                                Ok(manifest.presentation("",&locales).name)
                            })().map_err(|_|TurnStartFailure::unavailable("App presentation unavailable"))?
                        }else{parent.name}),
                        ..capability.clone()
                    });
                }
                TurnCapabilityKind::Skill { skill_id, pack_id } => {
                    if self
                        .crud_store
                        .find_skill_plugin_owner(skill_id)
                        .await
                        .map_err(|_| TurnStartFailure::unavailable("skill ownership unavailable"))?
                        .is_some()
                    {
                        return Err(TurnStartFailure::invalid_input("select the parent plugin"));
                    }
                    let installation = self
                        .crud_store
                        .find_skill_installation(skill_id)
                        .await
                        .map_err(|error| {
                            TurnStartFailure::unavailable(format!(
                                "failed to load skill `{skill_id}` installation: {error:#}"
                            ))
                        })?;
                    let Some(installation) = installation else {
                        if let Some(requested_pack_id) = pack_id {
                            return Err(TurnStartFailure::invalid_input(format!(
                                "skill `{skill_id}` is not a member of pack `{requested_pack_id}`"
                            )));
                        }
                        presentation.push(TurnCapability {
                            id: capability.id.clone(),
                            label: capability.label.clone(),
                            kind: TurnCapabilityKind::Skill {
                                skill_id: skill_id.clone(),
                                pack_id: None,
                            },
                        });
                        continue;
                    };
                    if installation.source_kind != "system"
                        && installation.scope_key != workspace_id
                    {
                        return Err(TurnStartFailure::invalid_input(format!(
                            "skill `{skill_id}` is not installed in workspace `{workspace_id}`"
                        )));
                    }

                    let authoritative_pack_id = installation.pack_id.clone();
                    if let Some(requested_pack_id) = pack_id {
                        if authoritative_pack_id.as_ref() != Some(requested_pack_id) {
                            return Err(TurnStartFailure::invalid_input(format!(
                                "skill `{skill_id}` is not a member of pack `{requested_pack_id}`"
                            )));
                        }
                    }
                    if let Some(authoritative_pack_id) = authoritative_pack_id.as_ref() {
                        if installation.scope_key != workspace_id {
                            return Err(TurnStartFailure::invalid_input(format!(
                                "skill `{skill_id}` pack membership is outside workspace `{workspace_id}`"
                            )));
                        }
                        let parent = self
                            .crud_store
                            .find_skill_pack_installation(workspace_id, authoritative_pack_id)
                            .await
                            .map_err(|error| {
                                TurnStartFailure::unavailable(format!(
                                    "failed to load skill pack `{authoritative_pack_id}`: {error:#}"
                                ))
                            })?
                            .ok_or_else(|| {
                                TurnStartFailure::invalid_input(format!(
                                    "skill `{skill_id}` references missing pack `{authoritative_pack_id}`"
                                ))
                            })?;
                        pack_names.insert(authoritative_pack_id.clone(), parent.name);
                    }

                    presentation.push(TurnCapability {
                        id: capability.id.clone(),
                        label: capability.label.clone(),
                        kind: TurnCapabilityKind::Skill {
                            skill_id: skill_id.clone(),
                            pack_id: authoritative_pack_id,
                        },
                    });
                }
                TurnCapabilityKind::SkillPack { pack_id } => {
                    if !full_pack_ids.insert(pack_id.clone()) {
                        return Err(TurnStartFailure::invalid_input(format!(
                            "skill pack `{pack_id}` is selected more than once"
                        )));
                    }
                    let parent = self
                        .crud_store
                        .find_skill_pack_installation(workspace_id, pack_id)
                        .await
                        .map_err(|error| {
                            TurnStartFailure::unavailable(format!(
                                "failed to load skill pack `{pack_id}`: {error:#}"
                            ))
                        })?
                        .ok_or_else(|| {
                            TurnStartFailure::invalid_input(format!(
                                "skill pack `{pack_id}` was not found in workspace `{workspace_id}`"
                            ))
                        })?;
                    pack_names.insert(pack_id.clone(), parent.name);
                    let children = self
                        .crud_store
                        .list_skill_installations_for_pack(workspace_id, pack_id)
                        .await
                        .map_err(|error| {
                            TurnStartFailure::unavailable(format!(
                                "failed to load children for skill pack `{pack_id}`: {error:#}"
                            ))
                        })?;
                    if children.is_empty() {
                        return Err(TurnStartFailure::invalid_input(format!(
                            "skill pack `{pack_id}` is empty"
                        )));
                    }
                    if children.iter().any(|child| {
                        child.scope_key != workspace_id
                            || child.pack_id.as_ref() != Some(pack_id)
                            || child.pack_member_key.as_deref().is_none_or(str::is_empty)
                    }) {
                        return Err(TurnStartFailure::invalid_input(format!(
                            "skill pack `{pack_id}` has invalid authoritative membership"
                        )));
                    }
                    pack_children.insert(pack_id.clone(), children);
                    presentation.push(capability.clone());
                }
                TurnCapabilityKind::McpServer { .. } | TurnCapabilityKind::McpTool { .. } => {
                    let (name, scope) = match &capability.kind {
                        TurnCapabilityKind::McpServer { name, scope_kind } => (name, scope_kind),
                        TurnCapabilityKind::McpTool {
                            server_name,
                            scope_kind,
                            ..
                        } => (server_name, scope_kind),
                        _ => unreachable!(),
                    };
                    if let Some(row) = self
                        .crud_store
                        .find_mcp_server_installation(scope.as_str(), workspace_id, name)
                        .await
                        .map_err(|_| TurnStartFailure::unavailable("MCP inventory unavailable"))?
                    {
                        if let Some(id) = row.id
                            && self
                                .crud_store
                                .find_mcp_plugin_owner(&id)
                                .await
                                .map_err(|_| {
                                    TurnStartFailure::unavailable("MCP ownership unavailable")
                                })?
                                .is_some()
                        {
                            return Err(TurnStartFailure::invalid_input(
                                "select the parent plugin",
                            ));
                        }
                    }
                    presentation.push(capability.clone());
                }
            }
        }

        let mut execution = Vec::new();
        let mut seen_skill_ids = HashSet::new();
        for capability in &presentation {
            match &capability.kind {
                TurnCapabilityKind::Plugin { plugin_id, .. } | TurnCapabilityKind::App { app_id: plugin_id, .. } => {
                    execution.extend(plugin_leaves.remove(plugin_id).expect("validated plugin"));
                }
                TurnCapabilityKind::Skill { skill_id, pack_id } => {
                    if pack_id
                        .as_ref()
                        .is_some_and(|pack_id| full_pack_ids.contains(pack_id))
                    {
                        return Err(TurnStartFailure::invalid_input(format!(
                            "skill pack and child `{skill_id}` cannot be selected together"
                        )));
                    }
                    if !seen_skill_ids.insert(skill_id.clone()) {
                        return Err(TurnStartFailure::invalid_input(format!(
                            "skill `{skill_id}` is selected more than once"
                        )));
                    }
                    execution.push(TurnCapability {
                        id: pioneer_protocol::skill_capability_key(skill_id),
                        label: if pack_id.is_some() {
                            None
                        } else {
                            capability.label.clone()
                        },
                        kind: TurnCapabilityKind::Skill {
                            skill_id: skill_id.clone(),
                            pack_id: None,
                        },
                    });
                }
                TurnCapabilityKind::SkillPack { pack_id } => {
                    let children = pack_children
                        .get(pack_id)
                        .expect("validated skill pack children");
                    for child in children {
                        if !seen_skill_ids.insert(child.skill_id.clone()) {
                            return Err(TurnStartFailure::invalid_input(format!(
                                "skill `{}` is duplicated after pack expansion",
                                child.skill_id
                            )));
                        }
                        execution.push(TurnCapability {
                            id: pioneer_protocol::skill_capability_key(&child.skill_id),
                            label: None,
                            kind: TurnCapabilityKind::Skill {
                                skill_id: child.skill_id.clone(),
                                pack_id: None,
                            },
                        });
                    }
                }
                TurnCapabilityKind::McpServer { .. } | TurnCapabilityKind::McpTool { .. } => {
                    execution.push(capability.clone());
                }
            }
        }

        Ok(NormalizedTurnCapabilities {
            plugin_capability_ids,
            plugin_selection: (!plugin_selection.parents.is_empty()).then_some(plugin_selection),
            presentation,
            execution,
            pack_names,
        })
        }).await
    }

    pub(super) fn turn_start<'a>(
        &'a self,
        request_context: &'a RequestContext,
        execution_admission: ExecutionAuthorizationAdmission,
        request_id: RequestId,
        params: TurnStartParams,
    ) -> MessageFuture<'a, ()> {
        let connection_id = request_context.connection_id();
        let request_actor = request_context.persisted_actor();
        let scoped_principal_id = execution_admission
            .uses_scoped_collaboration_policy()
            .then(|| request_context.principal().principal_id.clone());
        message_future(async move {
            if execution_admission.target_thread_id() != params.thread_id.trim() {
                self.send_error(
                    connection_id,
                    AuthorizationExternalError::NotFound.response(request_id),
                )
                .await;
                return;
            }
            if params.thread_id.trim().is_empty() {
                self.send_error(
                    connection_id,
                    public_turn_error(
                        Some(request_id),
                        INVALID_PARAMS_CODE,
                        pioneer_protocol::PublicErrorStage::Admission,
                        format!(
                            "invalid params for `{}`: `thread_id` is required",
                            methods::TURN_START
                        ),
                    ),
                )
                .await;
                return;
            }

            if params.turn_id.trim().is_empty() {
                self.send_error(
                    connection_id,
                    public_turn_error(
                        Some(request_id),
                        INVALID_PARAMS_CODE,
                        pioneer_protocol::PublicErrorStage::Admission,
                        format!(
                            "invalid params for `{}`: `turn_id` is required",
                            methods::TURN_START
                        ),
                    ),
                )
                .await;
                return;
            }
            if let Err(failure) = validate_root_agent_launch_matches_turn(&params) {
                self.send_error(connection_id, public_turn_start_error(request_id, failure))
                    .await;
                return;
            }
            let thread = match self
                .thread_manager
                .thread_get(params.thread_id.trim())
                .await
            {
                Some(thread) => thread,
                None => {
                    self.send_error(
                        connection_id,
                        public_turn_error(
                            Some(request_id),
                            INVALID_REQUEST_CODE,
                            pioneer_protocol::PublicErrorStage::Admission,
                            format!("thread `{}` is not loaded", params.thread_id.trim()),
                        ),
                    )
                    .await;
                    return;
                }
            };
            if let Err(error) = execution_admission.validate_provider_request(
                thread.model_provider.as_str(),
                thread.model.as_str(),
                params.model_provider.as_deref(),
                params.model.as_deref(),
                params.execution_backend.as_ref(),
            ) {
                self.send_error(
                    connection_id,
                    public_turn_start_error(
                        request_id,
                        TurnStartFailure::policy_denied(error.to_string()),
                    ),
                )
                .await;
                return;
            }
            pioneer_observability::turn_startup::thread_role(
                &params.turn_id,
                thread.origin_kind == pioneer_protocol::ThreadOriginKind::TaskRun,
            );
            let mut ingress = self.begin_provider_preparation(
                &execution_admission,
                &thread,
                &params,
                crate::authorization::ExecutionAdmissionEntryPoint::InteractiveTurn,
            );
            if self
                .composer_detached_task_start(
                    &mut ingress,
                    connection_id,
                    request_id.clone(),
                    request_actor.clone(),
                    params.clone(),
                    thread.clone(),
                    execution_admission.clone(),
                    TurnStartSuccessResponse::TurnStart,
                )
                .await
            {
                return;
            }
            let requested_reasoning_effort = requested_reasoning_effort(&params);
            if let Some(effort) = requested_reasoning_effort.as_deref() {
                debug!(
                    effort,
                    turn_id = params.turn_id.as_str(),
                    thread_id = params.thread_id.as_str(),
                    "turn/start requested reasoning effort"
                );
            }
            if let Some(backend) = params.execution_backend.clone() {
                match backend {
                    AgentExecutionBackend::CLIAgentRuntime { .. }
                        if params.mode.unwrap_or(thread.mode).is_tool_free() => {}
                    AgentExecutionBackend::CLIAgentRuntime {
                        runtime_id,
                        runtime_kind,
                    } => {
                        self.turn_start_cli_runtime(
                            connection_id,
                            request_id,
                            request_actor,
                            params,
                            runtime_id,
                            runtime_kind,
                            TurnExecutionAuthority::Fresh(execution_admission),
                            TurnStartSuccessResponse::TurnStart,
                        )
                        .await;
                        return;
                    }
                    AgentExecutionBackend::ACPAgentRuntime { runtime_id } => {
                        self.send_error(
                            connection_id,
                            public_turn_error(
                                Some(request_id),
                                INVALID_REQUEST_CODE,
                                pioneer_protocol::PublicErrorStage::Admission,
                                format!("ACP agent runtime `{runtime_id}` is not supported"),
                            ),
                        )
                        .await;
                        return;
                    }
                    AgentExecutionBackend::ApiProvider { .. } => {}
                }
            }

            let acceptance = match self
                .accept_foreground_api_provider_start(
                    connection_id,
                    request_actor,
                    scoped_principal_id,
                    params,
                    requested_reasoning_effort,
                    execution_admission,
                    ingress,
                )
                .await
            {
                Ok(response) => response,
                Err(error) => {
                    self.send_error(connection_id, public_turn_start_error(request_id, error))
                        .await;
                    return;
                }
            };
            self.session_manager
                .set_connection_workspace(connection_id, Some(thread.workspace_id.clone()))
                .await;
            match JsonRpcResponse::from_result(request_id, &acceptance.response) {
                Ok(response) => {
                    if let Err(error) = self.send_json(connection_id, &response).await {
                        warn!(connection_id, error = %error, "failed to enqueue accepted turn/start response");
                    }
                }
                Err(error) => {
                    self.send_error(
                        connection_id,
                        public_turn_error(
                            None,
                            INVALID_REQUEST_CODE,
                            pioneer_protocol::PublicErrorStage::Delivery,
                            format!("failed to encode turn/start response: {error}"),
                        ),
                    )
                    .await;
                }
            }
            drop(acceptance);
        })
    }

    async fn complete_runtime_draft_materialization(
        &self,
        execution_authority: ExecutionEnvelopeSource<'_>,
    ) {
        let Some(runtime_draft) = execution_authority.runtime_draft() else {
            return;
        };
        self.complete_runtime_draft_materialization_record(runtime_draft)
            .await;
    }

    pub(super) async fn complete_runtime_draft_materialization_record(
        &self,
        runtime_draft: &RuntimeDraftMaterialization,
    ) {
        let access = runtime_draft.access();
        if !self.thread_manager.mark_runtime_draft_durable(access).await {
            warn!(
                workspace_id = access.workspace_id(),
                thread_id = access.thread_id(),
                "first turn committed but runtime draft lifecycle could not be promoted"
            );
        }
        if let RuntimeDraftCreator::ScopedPrincipal { principal_id, .. } = runtime_draft.creator() {
            self.publish_committed_authorization_invalidation(
                AccessChangeKind::ThreadCreated,
                Some(principal_id.clone()),
                access.workspace_id().to_owned(),
                Some(access.thread_id().to_owned()),
            )
            .await;
        }
        // Publish the newly durable row through the normal scoped delta. The
        // publisher separately checks whether it entered the capped tree.
        self.notify_thread_materialized(access.workspace_id(), access.thread_id())
            .await;
    }

    pub(super) fn composer_task_params(
        thread: &pioneer_protocol::Thread,
        launch: &TurnStartParams,
        model: &str,
        task_model_provider: &str,
        permission_profile: &pioneer_protocol::TurnPermissionProfileSnapshot,
        security_snapshot: &pioneer_protocol::TurnExecutionSecuritySnapshot,
    ) -> pioneer_protocol::TaskCreateParams {
        let first_text = first_user_text(launch.input.as_slice());
        let title = first_text
            .as_deref()
            .map(str::trim)
            .filter(|text| !text.is_empty())
            .unwrap_or("Composer task")
            .chars()
            .take(96)
            .collect::<String>();
        // Keep the full request only in Composer launch. The goals describe
        // the work; the child executes launch.input, including on recovery.
        pioneer_protocol::TaskCreateParams {
            workspace_id: thread.workspace_id.clone(),
            owner_kind: pioneer_protocol::TaskOwnerKind::Thread,
            owner_id: Some(thread.id.clone()),
            created_by_thread_id: Some(thread.id.clone()),
            created_by_turn_id: Some(launch.turn_id.clone()),
            parent_task_id: None,
            executor_kind: pioneer_protocol::TaskExecutorKind::Agent,
            title: title.clone(),
            goal: title.clone(),
            priority: 0,
            trigger: pioneer_protocol::TaskTriggerInput {
                spec: pioneer_protocol::TaskTriggerSpec::Immediate,
            },
            launch: None,
            agent_spec: Some(pioneer_protocol::TaskAgentSpecInput {
                agent_role: thread.agent_role.clone(),
                agent_nickname: thread.agent_nickname.clone(),
                model: Some(model.to_owned()),
                model_provider: Some(task_model_provider.to_owned()),
                prompt: pioneer_protocol::TaskAgentPrompt {
                    goal: title,
                    instructions: Vec::new(),
                    input: None,
                    output_instructions: None,
                },
                context_policy: None,
                tool_policy: None,
                permission_cap: Some(pioneer_protocol::task_permission_cap_from_snapshot(
                    permission_profile,
                )),
                security_cap: Some(crate::turn_security::task_security_cap_from_snapshot(
                    security_snapshot,
                )),
                result_contract: None,
                review_policy: None,
                depth: 0,
                max_depth: 3,
            }),
            lifecycle_policy: Some(pioneer_protocol::TaskLifecyclePolicy {
                attachment: pioneer_protocol::TaskAttachmentMode::Detached,
                on_parent_cancel: pioneer_protocol::TaskParentTerminalAction::KeepRunning,
                on_parent_failure: pioneer_protocol::TaskParentTerminalAction::KeepRunning,
                completion: pioneer_protocol::TaskCompletionBehavior::CompleteOnTerminalRun,
            }),
            delivery_policy: Some(pioneer_protocol::TaskDeliveryPolicy {
                mode: pioneer_protocol::TaskDeliveryMode::Thread,
                thread_target: Some(pioneer_protocol::TaskDeliveryThreadTarget::OriginThread),
                thread_id: Some(thread.id.clone()),
                webhook_url: None,
                include_result: true,
                format: pioneer_protocol::TaskDeliveryFormat::FullResult,
            }),
            retry_policy: None,
            timeout_policy: None,
            concurrency_policy: None,
            metadata: Some(pioneer_protocol::TaskMetadata {
                labels: vec!["composer".to_owned()],
                data: None,
                finish_request: None,
                composer_work: Some(pioneer_protocol::TaskComposerWork::v1(launch.clone())),
            }),
        }
    }

    fn prepare_composer_detached_task<'a>(
        &'a self,
        thread: &'a pioneer_protocol::Thread,
        launch: &'a TurnStartParams,
        outcome: &'a crate::thread::TurnStartOutcome,
        security_snapshot: &'a pioneer_protocol::TurnExecutionSecuritySnapshot,
        agent: Option<&'a DetachedAgentThreadAdmission>,
    ) -> MessageFuture<'a, Result<ComposerDetachedTaskPlan, TurnStartFailure>> {
        message_future(async move {
            let task_model_provider = outcome.materialization.thread.model_provider.clone();
            let mut task_params = Self::composer_task_params(
                thread,
                launch,
                &outcome.materialization.thread.model,
                &task_model_provider,
                &outcome.materialization.turn.permission_profile,
                security_snapshot,
            );
            let (mut canonical_launch, resolved_launch) = if let Some(agent) = agent {
                (
                    agent.launch.clone(),
                    Some((agent.identity.clone(), agent.profile.clone())),
                )
            } else {
                super::agent_action_tools::resolve_workspace_task_launch(
                    self,
                    thread.workspace_id.as_str(),
                    task_model_provider.as_str(),
                    outcome.materialization.thread.model.as_str(),
                    launch.agent_launch.as_ref(),
                    launch.execution_backend.as_ref(),
                    launch.turn_id.as_str(),
                )
                .await
                .map_err(|error| {
                    TurnStartFailure::unavailable(format!(
                        "failed to resolve Composer Task launch: {error:#}"
                    ))
                })?
            };
            if agent.is_none() {
                super::agent_action_tools::pin_launch_selection_capabilities(
                    &mut canonical_launch,
                    outcome.materialization.capabilities.as_slice(),
                )
                .map_err(|error| {
                    TurnStartFailure::protocol_invalid_input(format!(
                        "failed to freeze Composer Task capabilities: {error:#}"
                    ))
                })?;
            }
            if launch.capabilities.iter().any(|cap| {
                matches!(
                    cap.kind,
                    pioneer_protocol::TurnCapabilityKind::Plugin { .. }
                        | pioneer_protocol::TurnCapabilityKind::App { .. }
                )
            }) {
                canonical_launch.execution.selected_capabilities = launch.capabilities.clone();
            }
            task_params.launch = Some(canonical_launch);
            let prepared = self
                .task_runtime
                .service()
                .prepare_composer_task(task_params)
                .map_err(|error| {
                    TurnStartFailure::protocol_invalid_input(format!(
                        "invalid Composer Task request: {error:#}"
                    ))
                })?;
            let inherited_context = if launch.mode.is_some_and(|mode| mode.is_tool_free()) {
                security_snapshot.native_context.as_ref()
            } else {
                agent.and(security_snapshot.native_context.as_ref())
            };
            let native_context = if !outcome.materialization.turn.mode.uses_text_model() {
                None
            } else if let Some(budget) = inherited_context {
                Some(budget.clone())
            } else if security_snapshot.backend.execution_backend
                == pioneer_protocol::TurnSecurityExecutionBackendKind::Native
            {
                let provider = self
                    .provider_registry
                    .get_or_create_for_workspace(&thread.workspace_id, &task_model_provider)
                    .map_err(|e| TurnStartFailure::unavailable(e.to_string()))?;
                crate::compaction::native_budget::validate_manual_authority(
                    provider.as_ref(),
                    &outcome.materialization.thread.model,
                    launch.context_window,
                    launch.context_authority.as_deref(),
                )
                .map_err(|error| TurnStartFailure::policy_denied(error.to_string()))?;
                Some(
                    crate::compaction::native_budget::capture_with_mode(
                        provider.as_ref(),
                        &task_model_provider,
                        &outcome.materialization.thread.model,
                        launch.context_window,
                        launch.service_mode.as_ref(),
                    )
                    .await
                    .map_err(|e| TurnStartFailure::policy_denied(e.to_string()))?,
                )
            } else {
                None
            };
            let native_summary = if let Some(summary) = security_snapshot
                .native_summary
                .as_ref()
                .filter(|_| inherited_context.is_some())
            {
                Some(summary.clone())
            } else if let Some(budget) = &native_context {
                crate::compaction::native_budget::capture_summary(
                    self,
                    &thread.workspace_id,
                    budget,
                )
                .await
                .map_err(|e| TurnStartFailure::unavailable(e.to_string()))?
            } else {
                None
            };
            Ok(ComposerDetachedTaskPlan {
                native_context,
                native_summary,
                prepared,
                resolved_launch,
            })
        })
    }

    /// A lost response must not cause another hidden Task or another copy of
    /// the user's message. Check the immutable actor/request digest and Task
    /// acceptance after a collision, never just the client-generated ID.
    async fn replay_detached_tool_free_turn(
        &self,
        actor: &pioneer_protocol::PersistedActorRef,
        mut params: TurnStartParams,
        workspace: &str,
    ) -> Option<pioneer_protocol::TurnStartResponse> {
        super::message_turn::normalize_tool_free_turn_params(&mut params).ok()?;
        super::message_turn::normalize_turn_collaboration_params(&mut params).ok()?;
        let admission = self
            .crud_store
            .get_turn_admission(&params.turn_id)
            .await
            .ok()??;
        if admission.workspace_id != workspace
            || admission.thread_id != params.thread_id
            || admission.request_digest != native_turn_admission_digest(actor, &params).ok()?
        {
            return None;
        }
        let (ws, turn) = self
            .crud_store
            .get_turn(&params.thread_id, &params.turn_id)
            .await
            .ok()??;
        if ws != workspace
            || !turn.mode.is_tool_free()
            || params.mode != Some(turn.mode)
            || turn.work_owner != pioneer_protocol::TurnWorkOwner::DetachedTask
            || !turn.permission_profile.denies_all_actions()
            || self
                .crud_store
                .list_tasks_created_by_turn(workspace, &params.thread_id, &params.turn_id)
                .await
                .ok()?
                .is_empty()
        {
            return None;
        }
        Some(pioneer_protocol::TurnStartResponse { turn })
    }

    /// RPC/voice completion adapter. All detached admission and Task execution
    /// below is shared with execution-bound Threads actions.
    pub(super) fn composer_detached_task_start<'a>(
        &'a self,
        ingress: &'a mut Option<cli_launch::IngressGuard>,
        connection_id: ConnectionId,
        request_id: RequestId,
        request_actor: pioneer_protocol::PersistedActorRef,
        params: TurnStartParams,
        thread: pioneer_protocol::Thread,
        execution_admission: ExecutionAuthorizationAdmission,
        success_response: TurnStartSuccessResponse,
    ) -> MessageFuture<'a, bool> {
        message_future(async move {
            let thread_id = params.thread_id.clone();
            let turn_id = params.turn_id.clone();
            let retry = (params.mode.unwrap_or(thread.mode).is_tool_free()
                && thread.origin_kind.composer_execution_mode()
                    == pioneer_protocol::ThreadComposerExecutionMode::DetachedTask)
                .then(|| {
                    (
                        request_actor.clone(),
                        params.clone(),
                        thread.workspace_id.clone(),
                    )
                });
            match self
                .start_thread_turn(
                    Some(connection_id),
                    request_actor,
                    params,
                    thread,
                    TurnExecutionAuthority::Fresh(execution_admission),
                    None,
                )
                .await
            {
                Ok(Some((outcome, attachments))) => {
                    let sent = match &success_response {
                        TurnStartSuccessResponse::TurnStart => {
                            self.finish_turn_start_success(
                                connection_id,
                                request_id,
                                &outcome,
                                &attachments,
                            )
                            .await
                        }
                        TurnStartSuccessResponse::VoiceSessionFinalizeAccepted { session_id } => {
                            self.finish_voice_session_finalize_accepted_turn_start_success(
                                connection_id,
                                &outcome,
                                &attachments,
                                session_id,
                            )
                            .await
                        }
                        TurnStartSuccessResponse::Task { .. }
                        | TurnStartSuccessResponse::DurableAgent { .. } => false,
                    };
                    if !sent
                        || !self
                            .complete_detached_thread_admission(&thread_id, &turn_id)
                            .await
                    {
                        self.mark_turn_blocked(
                            thread_id.clone(),
                            turn_id.clone(),
                            "failed to complete thread admission after Task creation".to_owned(),
                        )
                        .await;
                    } else if let Some(launch) = ingress.take() {
                        launch.handoff(self.cli_history_shutdown.clone());
                    }
                }
                Ok(None) => return false,
                Err(error) => {
                    if let Some((actor, original, workspace)) = retry
                        && let Some(saved) = self
                            .replay_detached_tool_free_turn(&actor, original, &workspace)
                            .await
                    {
                        match &success_response {
                            TurnStartSuccessResponse::TurnStart => {
                                if let Ok(response) =
                                    JsonRpcResponse::from_result(request_id.clone(), &saved)
                                {
                                    let _ = self.send_json(connection_id, &response).await;
                                    return true;
                                }
                            }
                            TurnStartSuccessResponse::VoiceSessionFinalizeAccepted {
                                session_id,
                            } => {
                                self.send_voice_session_result_notification(
                                    connection_id,
                                    &thread_id,
                                    VoiceSessionResultNotification {
                                        session_id: session_id.clone(),
                                        outcome: VoiceSessionOutcome::TurnStarted,
                                        turn_id: Some(saved.turn.id),
                                        error: None,
                                    },
                                )
                                .await;
                                return true;
                            }
                            _ => {}
                        }
                    }
                    self.send_turn_start_failure(
                        connection_id,
                        request_id,
                        &success_response,
                        &thread_id,
                        &turn_id,
                        error,
                    )
                    .await;
                }
            }
            true
        })
    }

    /// Shared choice and execution boundary for RPC and Threads-tool launches.
    /// Foreground admission continues through the existing native/CLI adapters;
    /// detached admission always runs the same message/Task lifecycle below.
    pub(super) async fn start_thread_turn(
        &self,
        connection_id: Option<ConnectionId>,
        actor: pioneer_protocol::PersistedActorRef,
        params: TurnStartParams,
        thread: pioneer_protocol::Thread,
        authority: TurnExecutionAuthority,
        agent: Option<DetachedAgentThreadAdmission>,
    ) -> Result<
        Option<(
            crate::thread::TurnStartOutcome,
            Vec<pioneer_protocol::UserMessageAttachment>,
        )>,
        TurnStartFailure,
    > {
        match (&actor, &authority, &agent) {
            (
                pioneer_protocol::PersistedActorRef::AgentExecution(_),
                TurnExecutionAuthority::Durable { .. },
                Some(agent),
            ) if agent.author.actor == actor => {}
            (
                pioneer_protocol::PersistedActorRef::Principal(_)
                | pioneer_protocol::PersistedActorRef::System,
                TurnExecutionAuthority::Fresh(_),
                None,
            ) => {}
            _ => {
                return Err(TurnStartFailure::policy_denied(
                    "thread launch actor differs from its admission",
                ));
            }
        }
        if thread.origin_kind.composer_execution_mode()
            == pioneer_protocol::ThreadComposerExecutionMode::ForegroundTurn
        {
            return Ok(None);
        }
        message_future(self.start_detached_thread_turn(
            connection_id,
            actor,
            params,
            thread,
            authority,
            agent,
        ))
        .await
        .map(Some)
    }

    /// Common detached execution mechanism: admit the initiating message,
    /// freeze the launch/authority, create an ordinary detached Task, then let
    /// the existing Task runtime own execution, stop and result delivery.
    pub(super) async fn start_detached_thread_turn(
        &self,
        connection_id: Option<ConnectionId>,
        request_actor: pioneer_protocol::PersistedActorRef,
        mut params: TurnStartParams,
        thread: pioneer_protocol::Thread,
        mut authority: TurnExecutionAuthority,
        mut agent: Option<DetachedAgentThreadAdmission>,
    ) -> Result<
        (
            crate::thread::TurnStartOutcome,
            Vec<pioneer_protocol::UserMessageAttachment>,
        ),
        TurnStartFailure,
    > {
        params.mode = Some(super::message_turn::effective_turn_mode(
            params.mode,
            thread.mode,
        ));
        super::message_turn::normalize_tool_free_turn_params(&mut params)
            .map_err(TurnStartFailure::invalid_input)?;
        let turn_id = params.turn_id.clone();
        pioneer_observability::turn_startup::delegated(&turn_id);
        let normalized = self
            .normalize_turn_skill_capabilities(&thread.workspace_id, &params.capabilities)
            .await
            .map_err(TurnStartFailure::from)?;
        if let TurnExecutionAuthority::Fresh(admission) = &authority {
            if !params.mode.is_some_and(|mode| mode.is_tool_free())
                && admission.uses_scoped_collaboration_policy()
            {
                self.enforce_scoped_skill_capability_projection(
                    &thread.workspace_id,
                    &normalized.execution,
                )
                .await
                .map_err(TurnStartFailure::from)?;
                let requested = pioneer_protocol::resolve_turn_permission_profile(
                    params.permission_profile.as_ref(),
                );
                params.permission_profile =
                    Some(pioneer_protocol::TurnPermissionProfileSelection {
                        mode: admission.cap_permission_profile(&requested).mode,
                    });
            }
        }
        super::message_turn::normalize_turn_collaboration_params(&mut params)
            .map_err(|error| TurnStartFailure::invalid_input(error.to_string()))?;
        let launch = params.clone();
        params.capabilities = normalized.execution.clone();
        project_plugin_root_launch(&mut params, &normalized.plugin_capability_ids)?;
        validate_root_agent_launch_capabilities(&params)?;
        self.validate_turn_artifact_user_inputs(&thread.workspace_id, &thread.id, &params.input)
            .await
            .map_err(|error| {
                TurnStartFailure::invalid_input(format!("invalid artifact input: {error:#}"))
            })?;
        let catalog = self
            .validate_mode_skill_capabilities(
                params.mode.unwrap_or(thread.mode),
                &thread.workspace_id,
                &params.capabilities,
            )
            .await
            .map_err(TurnStartFailure::from)?;
        let attachments =
            super::agent_runtime::user_message_attachments_from_capabilities_and_catalog(
                &normalized.presentation,
                &catalog,
                &normalized.pack_names,
            )
            .map_err(|error| {
                TurnStartFailure::internal(format!("failed to snapshot capabilities: {error:#}"))
            })?;
        canonicalize_cli_runtime_model_provider(&mut params);
        let author = match agent.as_ref() {
            Some(agent) => Some(agent.author.clone()),
            None => super::message_turn::resolve_turn_author_snapshot(
                self.crud_store.as_ref(),
                &request_actor,
            )
            .await
            .map_err(|error| {
                TurnStartFailure::internal(format!("failed to resolve author: {error:#}"))
            })?,
        };
        let mentions = super::message_turn::resolve_turn_collaboration_metadata(
            self.crud_store.as_ref(),
            &request_actor,
            &params,
        )
        .await
        .map_err(|error| TurnStartFailure::invalid_input(error.to_string()))?;
        let profile = agent
            .as_ref()
            .map(|agent| agent.security_snapshot.permission_profile.clone())
            .or_else(|| {
                (params.mode.is_some_and(|mode| mode.is_tool_free()))
                    .then(pioneer_protocol::ask_turn_permission_profile)
            })
            .unwrap_or_else(|| {
                pioneer_protocol::resolve_turn_permission_profile(
                    params.permission_profile.as_ref(),
                )
            });
        // A process can die after parent materialization, before the atomic
        // Task/action commit. Reuse that exact admission rather than appending
        // a second message. Accepted actions are replayed before reaching here.
        let saved = if agent.is_some() {
            self.crud_store
                .get_turn(&thread.id, &turn_id)
                .await
                .map_err(|error| {
                    TurnStartFailure::internal(format!("failed to read admission: {error:#}"))
                })?
        } else {
            None
        };
        let replay = saved.is_some();
        let outcome = if let Some((_, saved)) = saved {
            let input = self
                .crud_store
                .get_turn_inputs(&turn_id)
                .await
                .map_err(|error| {
                    TurnStartFailure::internal(format!("failed to read admission input: {error:#}"))
                })?;
            if saved.work_owner != pioneer_protocol::TurnWorkOwner::DetachedTask
                || saved.author != author
                || input != params.input
            {
                return Err(TurnStartFailure::conflict(
                    "thread admission replay differs from persisted facts",
                ));
            }
            self.thread_manager
                .rehydrate_committed_agent_turn(&params, input)
                .await
        } else {
            let expansion = normalized
                .plugin_selection
                .as_ref()
                .map(|_| params.capabilities.clone());
            if expansion.is_some() {
                params.capabilities = normalized.presentation.clone();
            }
            self.thread_manager
                .detached_thread_turn_start(
                    connection_id,
                    params,
                    profile,
                    author,
                    mentions,
                    expansion,
                )
                .await
        }
        .map_err(|error| {
            TurnStartFailure::conflict(format!("failed to admit thread message: {error:#}"))
        })?;

        let mut parent_committed = replay;
        let materialized = message_future(async {
            if let TurnExecutionAuthority::Fresh(admission) = &mut authority {
                let overlay = if !launch.mode.is_some_and(|mode| mode.is_tool_free())
                    && !matches!(
                        launch.execution_backend.as_ref(),
                        Some(AgentExecutionBackend::CLIAgentRuntime { .. })
                            | Some(AgentExecutionBackend::ACPAgentRuntime { .. })
                    )
                    && self.native_api_provider_supports_agent_skill_overlay(
                        &thread.workspace_id,
                        &outcome.materialization.thread.model_provider,
                    ) {
                    if admission.uses_scoped_collaboration_policy() {
                        self.load_agent_skill_overlay_for_scoped_turn(
                            admission.initiating_principal_id(),
                            &thread.workspace_id,
                            &turn_id,
                        )
                        .await
                        .map_err(|error| {
                            TurnStartFailure::unavailable(format!(
                                "Agent skills unavailable: {error:#}"
                            ))
                        })?
                    } else {
                        self.load_agent_skill_overlay_for_new_native_turn(
                            &thread.workspace_id,
                            &turn_id,
                        )
                        .await
                    }
                } else {
                    Vec::new()
                };
                let capabilities =
                    crate::authorization::execution_grant_capabilities_with_agent_skills(
                        &outcome.materialization.capabilities,
                        overlay.into_iter().map(|entry| entry.skill_id),
                    );
                self.admit_composite_execution_request(
                    admission,
                    crate::authorization::ExecutionAdmissionEntryPoint::DetachedTask,
                    vec![crate::authorization::ResourceAction::TaskCreate],
                    &thread.workspace_id,
                    &thread.id,
                    &outcome.materialization.thread.model_provider,
                    &outcome.materialization.thread.model,
                    &launch,
                    &capabilities,
                )
                .await?;
            }
            let security_snapshot = match agent.as_ref() {
                Some(agent) => agent.security_snapshot.clone(),
                None => {
                    self.resolve_turn_execution_security_snapshot(
                        &launch,
                        &outcome,
                        None,
                        authority.source(),
                    )
                    .await?
                }
            };
            // Freeze and size-check the complete Task request before making the
            // parent durable. Creation still revalidates the live admission.
            let task_plan = self
                .prepare_composer_detached_task(
                    &thread,
                    &launch,
                    &outcome,
                    &security_snapshot,
                    agent.as_ref(),
                )
                .await?;
            if !replay {
                let audit = self
                    .turn_profile_selected_audit_event(&outcome)
                    .map_err(|error| {
                        TurnStartFailure::internal(format!(
                            "failed to resolve profile audit: {error:#}"
                        ))
                    })?;
                persist_admitted_turn_start(
                    self.crud_store.as_ref(),
                    self.provider_registry.as_ref(),
                    self.turn_execution_owner_id.as_ref(),
                    &launch,
                    &outcome.materialization,
                    requested_reasoning_effort(&launch).as_deref(),
                    pioneer_crud::TurnWorkOwner::DetachedTask,
                    request_actor.clone(),
                    audit,
                    authority.source(),
                    None,
                    &security_snapshot,
                    self.turn_security_audit_events_for_turn(
                        &thread.workspace_id,
                        &thread.id,
                        &turn_id,
                        &security_snapshot,
                    ),
                    None,
                    None,
                )
                .await
                .map_err(|error| {
                    TurnStartFailure::internal(format!(
                        "failed to persist thread admission: {error:#}"
                    ))
                })?;
                parent_committed = true;
                if let Some(selection) = &normalized.plugin_selection {
                    self.crud_store
                        .prepare_plugin_selection(&turn_id, selection)
                        .await
                        .map_err(|error| {
                            TurnStartFailure::unavailable(format!(
                                "plugin selection snapshot unavailable: {error:#}"
                            ))
                        })?;
                }
                self.complete_runtime_draft_materialization(authority.source())
                    .await;
            }
            if agent.is_none() {
                self.register_execution_lease(&turn_id)
                    .await
                    .map_err(|error| {
                        TurnStartFailure::internal(format!(
                            "failed to register admission: {error:#}"
                        ))
                    })?;
            }
            Ok::<_, TurnStartFailure>(task_plan)
        })
        .await;
        let task_plan = match materialized {
            Ok(plan) => plan,
            Err(error) => {
                if parent_committed {
                    self.mark_turn_blocked(thread.id.clone(), turn_id.clone(), error.to_string())
                        .await;
                } else {
                    self.thread_manager
                        .rollback_turn_start(outcome.rollback_context.clone())
                        .await;
                }
                return Err(error);
            }
        };
        // Release DB capacity before lifecycle publication and Task execution.
        if let Err(error) = self
            .emit_user_message_item_lifecycle_with_live_delivery(
                &thread.workspace_id,
                &thread.id,
                &turn_id,
                &outcome.materialization.input,
                &attachments,
                true,
            )
            .await
        {
            let failure =
                TurnStartFailure::internal(format!("failed to publish admission: {error:#}"));
            self.mark_turn_blocked(thread.id.clone(), turn_id.clone(), failure.to_string())
                .await;
            return Err(failure);
        }
        #[cfg(test)]
        self.completed_history_preparation_barrier
            .wait_if_armed(
                "__detached_composer_before_task_create__",
                &tokio_util::sync::CancellationToken::new(),
            )
            .await;
        let task_created = message_future(async {
            let ComposerDetachedTaskPlan {
                native_context,
                native_summary,
                prepared,
                resolved_launch,
            } = task_plan;
            let task_execution_context = match &authority {
                TurnExecutionAuthority::Durable { context, .. } => context.clone(),
                TurnExecutionAuthority::Fresh(_) => {
                    self.load_turn_execution_authorization_context(&turn_id)
                        .await?
                }
            };
            let authorization_context_json = task_execution_context.to_persisted_json()?;
            let (execution_resources, task_resources) =
                task_execution_context.admitted_resource_budgets()?;
            let mut create_context = if let Some(agent) = agent.take() {
                let mut action = agent.action;
                let mut payload: serde_json::Value =
                    serde_json::from_str(&action.outbox_payload_json)?;
                // The Task/action transaction fills task_id. There is deliberately
                // no direct execution/dispatch for the parent admission.
                payload["execution_mode"] = json!("detached_task");
                payload["thread_id"] = json!(thread.id);
                payload["turn_id"] = json!(turn_id);
                payload
                    .as_object_mut()
                    .context("invalid StartAgent outbox")?
                    .remove("spawned_execution_id");
                action.outbox_payload_json = payload.to_string();
                action.resource = None;
                super::agent_action_tools::record_thread_action_result(
                    &mut action,
                    &pioneer_protocol::AgentThreadActionResult {
                        workspace_id: thread.workspace_id.clone(),
                        thread_id: thread.id.clone(),
                        turn_id: Some(turn_id.clone()),
                        task_id: None,
                        execution_id: None,
                    },
                )?;
                pioneer_tasks::TaskCreateContext {
                    actor_id: task_creator_actor_id(&request_actor),
                    creator_presentation_snapshot: agent.author.agent.clone(),
                    creator_work_graph_root_execution_id: Some(
                        agent.creator_work_graph_root_execution_id,
                    ),
                    // Authorship records provenance; this independent destination
                    // does not inherit the source's resource root or cancellation.
                    launch_selection: prepared.params().launch.clone(),
                    resolved_launch_identity: Some(agent.identity),
                    resolved_launch_profile: Some(agent.profile),
                    agent_authorization_grant: Some(agent.grant),
                    agent_action_commit: Some(action),
                    ..Default::default()
                }
            } else {
                let (identity, profile) =
                    resolved_launch.context("detached launch has no resolved identity/profile")?;
                let skill_ids = task_execution_context
                    .granted_skill_ids()
                    .iter()
                    .map(|id| pioneer_protocol::SkillId::new(id.clone()))
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|error| anyhow::anyhow!("invalid granted Skill: {error:?}"))?;
                let ceiling = super::agent_action_tools::current_workspace_child_launch_ceiling(
                    self,
                    &thread.workspace_id,
                    &identity,
                    &profile,
                    &task_execution_context,
                    true,
                    skill_ids,
                    task_execution_context
                        .granted_mcp_server_capability_ids()
                        .to_vec(),
                    task_execution_context.permission_profile_cap().clone(),
                )
                .await?;
                let grant = crate::authorization::derive_task_agent_authorization_grant_seed(
                    identity.id.clone(),
                    task_execution_context.root_thread_id(),
                    "thread_agent",
                    task_execution_context.policy_revision(),
                    ceiling,
                )
                .map_err(|error| anyhow::anyhow!("invalid detached Agent grant: {error:?}"))?;
                pioneer_tasks::TaskCreateContext {
                    actor_id: task_creator_actor_id(&request_actor),
                    launch_selection: prepared.params().launch.clone(),
                    resolved_launch_identity: Some(identity),
                    resolved_launch_profile: Some(profile),
                    agent_authorization_grant: Some(grant),
                    ..Default::default()
                }
            };
            create_context.native_context = native_context;
            create_context.native_summary = native_summary;
            create_context.execution_admission = Some(pioneer_tasks::TaskExecutionAdmissionSeed {
                workspace_id: task_execution_context.workspace_id().to_owned(),
                root_thread_id: task_execution_context.root_thread_id().to_owned(),
                initiating_principal_id: task_execution_context
                    .initiating_principal_id()
                    .to_string(),
                authorization_context_json,
                role_key: task_execution_context.role_key().to_owned(),
                policy_fingerprint: task_execution_context.policy_fingerprint().to_owned(),
                execution_resources,
                task_resources,
            });
            self.validate_task_execution_admission_seed(
                create_context
                    .execution_admission
                    .as_ref()
                    .context("missing Task admission")?,
            )
            .await?;
            self.task_runtime
                .service()
                .create_prepared_composer_task(create_context, prepared)
                .await
                .map_err(anyhow::Error::from)
        })
        .await;
        if let Err(error) = task_created {
            // Task acceptance may precede a notification/executor wake failure.
            // The action outbox or orphan-admission recovery owns completion.
            let committed = !self
                .crud_store
                .list_tasks_created_by_turn(&thread.workspace_id, &thread.id, &turn_id)
                .await
                .map_err(|error| {
                    TurnStartFailure::internal(format!(
                        "failed to inspect accepted Task: {error:#}"
                    ))
                })?
                .is_empty();
            if !committed {
                self.mark_turn_blocked(
                    thread.id.clone(),
                    turn_id.clone(),
                    format!("failed to create detached Task: {error:#}"),
                )
                .await;
                return Err(TurnStartFailure::internal(format!(
                    "failed to create detached thread Task: {error:#}"
                )));
            }
        }
        #[cfg(test)]
        self.completed_history_preparation_barrier
            .wait_if_armed(
                "__detached_thread_after_task_commit__",
                &tokio_util::sync::CancellationToken::new(),
            )
            .await;
        // Fresh admission already registered its lease before Task acceptance.
        // Durable agent admission can only validate its binding after that commit.
        if matches!(&authority, TurnExecutionAuthority::Durable { .. }) {
            self.register_execution_lease(&turn_id)
                .await
                .map_err(|error| {
                    TurnStartFailure::internal(format!("failed to register admission: {error:#}"))
                })?;
        }
        Ok((outcome, attachments))
    }

    pub(super) async fn publish_detached_thread_admission(
        &self,
        outcome: &crate::thread::TurnStartOutcome,
        attachments: &[pioneer_protocol::UserMessageAttachment],
    ) -> bool {
        if !self.publish_turn_start_success(outcome, attachments).await {
            return false;
        }
        self.complete_detached_thread_admission(
            &outcome.started_notification.thread_id,
            &outcome.started_notification.turn.id,
        )
        .await
    }

    pub(super) async fn complete_detached_thread_admission(
        &self,
        thread_id: &str,
        turn_id: &str,
    ) -> bool {
        let current = match self.crud_store.get_turn(thread_id, turn_id).await {
            Ok(Some(current))
                if current.1.work_owner == pioneer_protocol::TurnWorkOwner::DetachedTask =>
            {
                current
            }
            _ => return false,
        };
        if current.1.status != TurnStatus::InProgress {
            // Stop/refusal may win after Task acceptance. Confirm that saved
            // outcome; completing admission must never overwrite it.
            return self
                .synchronize_projected_native_terminal_turn(&current.0, thread_id, turn_id)
                .await
                .unwrap_or(false);
        }
        // Reuse the ordinary owner CAS after Gateway replacement. Until the
        // old lease expires the existing outbox retains the admission obligation.
        let owner = match self.crud_store.get_turn_execution(turn_id).await {
            Ok(owner) => owner,
            Err(_) => return false,
        };
        if let Some(owner) = owner
            && owner.owner_id != self.turn_execution_owner_id.as_ref()
        {
            let now = now_timestamp_secs();
            if !matches!(
                self.crud_store
                    .claim_expired_turn_execution(
                        &owner,
                        self.turn_execution_owner_id.as_ref(),
                        now,
                        now.saturating_add(super::TURN_EXECUTION_OWNER_LEASE_SECONDS),
                    )
                    .await,
                Ok(Some(_))
            ) {
                return false;
            }
        }
        self.complete_turn_with_title_recovery(
            thread_id.to_owned(),
            turn_id.to_owned(),
            None,
            false,
        )
        .await
    }

    pub(super) async fn prepare_api_provider_turn_start(
        &self,
        connection_id: ConnectionId,
        request_actor: pioneer_protocol::PersistedActorRef,
        scoped_principal_id: Option<pioneer_protocol::PrincipalId>,
        mut params: TurnStartParams,
        requested_reasoning_effort: Option<&str>,
        entry_point: crate::authorization::ExecutionAdmissionEntryPoint,
        preparation: ApiProviderTurnPreparation,
        mut execution_admission: ExecutionAuthorizationAdmission,
    ) -> Result<ApiProviderTurnAdmission, TurnStartFailure> {
        pioneer_observability::turn_startup::set_runtime(
            &params.turn_id,
            match &params.execution_backend {
                Some(AgentExecutionBackend::CLIAgentRuntime { runtime_kind, .. }) => {
                    startup_runtime(*runtime_kind)
                }
                Some(AgentExecutionBackend::ACPAgentRuntime { .. }) => {
                    pioneer_observability::turn_startup::Runtime::Acp
                }
                _ => pioneer_observability::turn_startup::Runtime::Native,
            },
        );
        let _startup_stage = pioneer_observability::turn_startup::stage(
            &params.turn_id,
            pioneer_observability::turn_startup::Stage::NativePrepare,
        );
        let thread = self
            .thread_manager
            .thread_get(params.thread_id.trim())
            .await
            .ok_or_else(|| {
                TurnStartFailure::unavailable(format!(
                    "thread `{}` is not loaded",
                    params.thread_id.trim()
                ))
            })?;
        params.mode = Some(super::message_turn::effective_turn_mode(
            params.mode,
            thread.mode,
        ));
        super::message_turn::normalize_tool_free_turn_params(&mut params)
            .map_err(TurnStartFailure::invalid_input)?;
        if params.mode.is_some_and(|mode| mode.is_tool_free()) {
            canonicalize_cli_runtime_model_provider(&mut params);
        }
        let allow_agent_skill_overlay = !params.mode.is_some_and(|mode| mode.is_tool_free())
            && execution_backend_allows_agent_skill_overlay(params.execution_backend.as_ref());
        pioneer_protocol::validate_turn_execution_envelope(&params)
            .map_err(TurnStartFailure::invalid_input)?;
        let normalized_capabilities = {
            let _startup_part = pioneer_observability::turn_startup::stage(
                &params.turn_id,
                pioneer_observability::turn_startup::Stage::Skills,
            );
            self.normalize_turn_skill_capabilities(
                thread.workspace_id.as_str(),
                params.capabilities.as_slice(),
            )
            .await?
        };
        if params
            .capabilities
            .iter()
            .any(|c| matches!(c.kind, pioneer_protocol::TurnCapabilityKind::Plugin { .. }))
            || !normalized_capabilities.plugin_capability_ids.is_empty()
        {
            if !self.native_api_provider_supports_agent_skill_overlay(
                &thread.workspace_id,
                params
                    .model_provider
                    .as_deref()
                    .unwrap_or(&thread.model_provider),
            ) {
                return Err(TurnStartFailure::invalid_input(
                    "Packages with executable capabilities require a native provider with tool calling",
                ));
            }
        }
        if !params.mode.is_some_and(|mode| mode.is_tool_free())
            && execution_admission.uses_scoped_collaboration_policy()
        {
            self.enforce_scoped_skill_capability_projection(
                thread.workspace_id.as_str(),
                normalized_capabilities.execution.as_slice(),
            )
            .await?;
        }
        params.capabilities = normalized_capabilities.execution.clone();
        project_plugin_root_launch(&mut params, &normalized_capabilities.plugin_capability_ids)?;
        validate_root_agent_launch_capabilities(&params)?;
        super::message_turn::normalize_turn_collaboration_params(&mut params).map_err(|error| {
            TurnStartFailure::invalid_input(format!("invalid Turn collaboration metadata: {error}"))
        })?;
        let mut digest_params = params.clone();
        digest_params.capabilities = normalized_capabilities.presentation.clone();
        let request_digest = native_turn_admission_digest(&request_actor, &digest_params)
            .map_err(TurnStartFailure::invalid_input)?;
        let existing_admission = self
            .crud_store
            .get_turn_admission(params.turn_id.trim())
            .await
            .map_err(|error| {
                TurnStartFailure::internal(format!(
                    "failed to verify Turn admission request: {error:#}"
                ))
            })?;
        let existing_turn = self
            .crud_store
            .get_turn(params.thread_id.trim(), params.turn_id.trim())
            .await
            .map_err(|error| {
                TurnStartFailure::internal(format!(
                    "failed to verify Turn admission identity: {error:#}"
                ))
            })?;
        if let Some(admission) = existing_admission {
            if admission.workspace_id != thread.workspace_id
                || admission.thread_id != params.thread_id.trim()
                || admission.request_digest != request_digest
            {
                return Err(TurnStartFailure::conflict(format!(
                    "turn `{}` already has a conflicting durable admission request",
                    params.turn_id.trim()
                )));
            }
            let Some((workspace_id, existing)) = existing_turn else {
                return Err(TurnStartFailure::internal(format!(
                    "turn `{}` has durable admission state but no authoritative Turn",
                    params.turn_id.trim()
                )));
            };
            if workspace_id != thread.workspace_id {
                return Err(TurnStartFailure::internal(format!(
                    "turn `{}` admission workspace differs from its authoritative Turn",
                    params.turn_id.trim()
                )));
            }
            return Ok(ApiProviderTurnAdmission::Replay(
                pioneer_protocol::TurnStartResponse { turn: existing },
            ));
        }
        if let Some((_workspace_id, existing)) = existing_turn {
            return Err(TurnStartFailure::conflict(format!(
                "turn `{}` already exists in thread `{}` with status `{:?}` but has no durable native admission identity",
                params.turn_id.trim(),
                params.thread_id.trim(),
                existing.status
            )));
        }
        if matches!(preparation, ApiProviderTurnPreparation::ReplayOnly) {
            return Err(TurnStartFailure::conflict(
                "turn admission disappeared during replay",
            ));
        }
        self.validate_turn_artifact_user_inputs(
            thread.workspace_id.as_str(),
            thread.id.as_str(),
            params.input.as_slice(),
        )
        .await
        .map_err(|error| {
            TurnStartFailure::unavailable(format!("failed to validate artifact input: {error}"))
        })?;
        let resolved_permission_profile = if params.mode.is_some_and(|mode| mode.is_tool_free()) {
            Some(pioneer_protocol::ask_turn_permission_profile())
        } else {
            execution_admission
                .uses_scoped_collaboration_policy()
                .then(|| {
                    let requested = pioneer_protocol::resolve_turn_permission_profile(
                        params.permission_profile.as_ref(),
                    );
                    execution_admission.cap_permission_profile(&requested)
                })
        };
        if !params.mode.is_some_and(|mode| mode.is_tool_free())
            && let Some(profile) = resolved_permission_profile.as_ref()
        {
            params.permission_profile =
                Some(pioneer_protocol::TurnPermissionProfileSelection { mode: profile.mode });
        }
        let security_params = params.clone();
        let author = super::message_turn::resolve_turn_author_snapshot(
            self.crud_store.as_ref(),
            &request_actor,
        )
        .await
        .map_err(|error| {
            TurnStartFailure::internal(format!("failed to resolve Turn author: {error:#}"))
        })?;
        let mentions = super::message_turn::resolve_turn_collaboration_metadata(
            self.crud_store.as_ref(),
            &request_actor,
            &params,
        )
        .await
        .map_err(|error| {
            TurnStartFailure::invalid_input(format!("invalid Turn collaboration metadata: {error}"))
        })?;
        let startup_persist = pioneer_observability::turn_startup::current_stage(
            pioneer_observability::turn_startup::Stage::Persist,
        );
        let outcome_result = if normalized_capabilities.plugin_selection.is_some() {
            let mut public_envelope = params.clone();
            public_envelope.capabilities = normalized_capabilities.presentation.clone();
            self.thread_manager
                .turn_start_with_plugin_capabilities(
                    connection_id,
                    public_envelope,
                    normalized_capabilities.execution.clone(),
                    resolved_permission_profile,
                    author,
                    mentions,
                )
                .await
        } else {
            match resolved_permission_profile {
                Some(profile) => {
                    self.thread_manager
                        .turn_start_with_user_metadata_and_permission_profile(
                            connection_id,
                            params,
                            profile,
                            author,
                            mentions,
                        )
                        .await
                }
                None => {
                    self.thread_manager
                        .turn_start_with_user_metadata(connection_id, params, author, mentions)
                        .await
                }
            }
        };
        drop(startup_persist);
        let outcome = outcome_result.map_err(|error| {
            TurnStartFailure::internal(format!("failed to start turn: {error:#}"))
        })?;
        let effective_reasoning_effort = match self
            .resolve_turn_reasoning_effort(
                outcome.started_notification.workspace_id.as_str(),
                match &security_params.execution_backend {
                    Some(AgentExecutionBackend::CLIAgentRuntime {
                        runtime_id,
                        runtime_kind,
                    }) => ReasoningModelLookupBackend::CliRuntime {
                        runtime_id,
                        runtime_kind: *runtime_kind,
                    },
                    _ => ReasoningModelLookupBackend::ApiProvider {
                        provider: outcome.materialization.thread.model_provider.as_str(),
                    },
                },
                outcome.materialization.thread.model.as_str(),
                requested_reasoning_effort,
            )
            .await
        {
            Ok(effort) => effort,
            Err((_, message)) => {
                self.thread_manager
                    .rollback_turn_start(outcome.rollback_context.clone())
                    .await;
                return Err(TurnStartFailure::invalid_input(message));
            }
        };
        let skill_catalog = {
            let _startup_part = pioneer_observability::turn_startup::stage(
                &outcome.started_notification.turn.id,
                pioneer_observability::turn_startup::Stage::Skills,
            );
            match self
                .validate_mode_skill_capabilities(
                    outcome.materialization.turn.mode,
                    outcome.started_notification.workspace_id.as_str(),
                    outcome.materialization.capabilities.as_slice(),
                )
                .await
            {
                Ok(catalog) => catalog,
                Err(message) => {
                    self.thread_manager
                        .rollback_turn_start(outcome.rollback_context.clone())
                        .await;
                    return Err(message);
                }
            }
        };
        let mut agent_skill_overlay = if allow_agent_skill_overlay
            && self.native_api_provider_supports_agent_skill_overlay(
                outcome.started_notification.workspace_id.as_str(),
                outcome.materialization.thread.model_provider.as_str(),
            ) {
            if let Some(scoped_principal_id) = scoped_principal_id.as_ref() {
                match self
                    .load_agent_skill_overlay_for_scoped_turn(
                        scoped_principal_id,
                        outcome.started_notification.workspace_id.as_str(),
                        outcome.started_notification.turn.id.as_str(),
                    )
                    .await
                {
                    Ok(overlay) => overlay,
                    Err(error) => {
                        warn!(
                            workspace_id = outcome.started_notification.workspace_id,
                            turn_id = outcome.started_notification.turn.id,
                            error = %format!("{error:#}"),
                            "failed to resolve Member Agent skill projection"
                        );
                        self.thread_manager
                            .rollback_turn_start(outcome.rollback_context.clone())
                            .await;
                        return Err(TurnStartFailure::unavailable(
                            "Member Agent skill projection is unavailable",
                        ));
                    }
                }
            } else {
                self.load_agent_skill_overlay_for_new_native_turn(
                    outcome.started_notification.workspace_id.as_str(),
                    outcome.started_notification.turn.id.as_str(),
                )
                .await
            }
        } else {
            Vec::new()
        };
        let execution_grant_capabilities =
            crate::authorization::execution_grant_capabilities_with_agent_skills(
                outcome.materialization.capabilities.as_slice(),
                agent_skill_overlay
                    .iter()
                    .map(|entry| entry.skill_id.clone()),
            );
        if let Err(message) = self
            .admit_composite_execution_request(
                &mut execution_admission,
                entry_point,
                Vec::new(),
                outcome.started_notification.workspace_id.as_str(),
                outcome.started_notification.thread_id.as_str(),
                outcome.materialization.thread.model_provider.as_str(),
                outcome.materialization.thread.model.as_str(),
                &security_params,
                execution_grant_capabilities.as_slice(),
            )
            .await
        {
            self.thread_manager
                .rollback_turn_start(outcome.rollback_context.clone())
                .await;
            return Err(message);
        }
        let user_message_capability_attachments =
            match super::agent_runtime::user_message_attachments_from_capabilities_and_catalog(
                normalized_capabilities.presentation.as_slice(),
                &skill_catalog,
                &normalized_capabilities.pack_names,
            ) {
                Ok(attachments) => attachments,
                Err(error) => {
                    self.thread_manager
                        .rollback_turn_start(outcome.rollback_context.clone())
                        .await;
                    return Err(TurnStartFailure::internal(format!(
                        "failed to snapshot selected skill presentation: {error:#}"
                    )));
                }
            };
        let profile_selected_audit = match self.turn_profile_selected_audit_event(&outcome) {
            Ok(event) => event,
            Err(error) => {
                self.thread_manager
                    .rollback_turn_start(outcome.rollback_context.clone())
                    .await;
                return Err(TurnStartFailure::internal(format!(
                    "failed to resolve turn permission profile: {error:#}"
                )));
            }
        };
        let execution_security_snapshot = {
            let _startup_part = pioneer_observability::turn_startup::stage(
                &outcome.started_notification.turn.id,
                pioneer_observability::turn_startup::Stage::Security,
            );
            match self
                .resolve_turn_execution_security_snapshot(
                    &security_params,
                    &outcome,
                    None,
                    ExecutionEnvelopeSource::Fresh(&execution_admission),
                )
                .await
            {
                Ok(snapshot) => snapshot,
                Err(failure) => {
                    self.thread_manager
                        .rollback_turn_start(outcome.rollback_context.clone())
                        .await;
                    return Err(failure);
                }
            }
        };
        let security_audit_events = self.turn_security_audit_events_for_turn(
            outcome.started_notification.workspace_id.as_str(),
            outcome.started_notification.thread_id.as_str(),
            outcome.started_notification.turn.id.as_str(),
            &execution_security_snapshot,
        );
        let is_root_executable_turn = outcome.materialization.turn.mode
            != pioneer_protocol::ThreadMode::Message
            && outcome.materialization.thread.id == execution_admission.root_thread_id();
        let prepared_root_execution = if is_root_executable_turn {
            let authority = execution_admission
                .finalize(
                    outcome.materialization.thread.workspace_id.as_str(),
                    outcome.materialization.thread.id.as_str(),
                    outcome.materialization.thread.model_provider.as_str(),
                    outcome.materialization.thread.model.as_str(),
                    security_params.execution_backend.as_ref(),
                    outcome.materialization.capabilities.as_slice(),
                    &execution_security_snapshot.permission_profile,
                )
                .map_err(|error| {
                    TurnStartFailure::policy_denied(format!(
                        "failed to finalize root Agent authority: {error:#}"
                    ))
                })?;
            Some(
                super::agent_action_tools::prepare_root_agent_execution_admission(
                    self,
                    &pioneer_agent::TurnToolContext {
                        workspace_id: outcome.materialization.thread.workspace_id.clone(),
                        thread_id: outcome.materialization.thread.id.clone(),
                        turn_id: outcome.materialization.turn.id.clone(),
                    },
                    &outcome.materialization.thread,
                    &authority,
                    execution_admission
                        .runtime_draft()
                        .map(|draft| draft.access()),
                    security_params.agent_launch.as_ref(),
                    security_params.execution_backend.as_ref(),
                    None,
                    effective_reasoning_effort.as_deref(),
                )
                .await
                .map_err(|error| {
                    TurnStartFailure::policy_denied(format!(
                        "failed to admit root Agent execution: {error:#}"
                    ))
                })?,
            )
        } else {
            None
        };
        let persisted = message_future(persist_admitted_turn_start(
            self.crud_store.as_ref(),
            self.provider_registry.as_ref(),
            self.turn_execution_owner_id.as_ref(),
            &security_params,
            &outcome.materialization,
            effective_reasoning_effort.as_deref(),
            pioneer_crud::TurnWorkOwner::Turn,
            request_actor,
            profile_selected_audit,
            ExecutionEnvelopeSource::Fresh(&execution_admission),
            Some(request_digest),
            &execution_security_snapshot,
            security_audit_events,
            prepared_root_execution
                .as_ref()
                .map(|prepared| prepared.graph.clone()),
            None,
        ))
        .await;
        let graph_result = match persisted {
            Ok(result) => result,
            Err(error) => {
                self.thread_manager
                    .rollback_turn_start(outcome.rollback_context.clone())
                    .await;

                return Err(TurnStartFailure::internal(format!(
                    "failed to persist turn/start state and permission audit: {error:#}"
                )));
            }
        };
        if let Some(selection) = &normalized_capabilities.plugin_selection {
            if let Err(error) = self
                .crud_store
                .prepare_plugin_selection(&outcome.materialization.turn.id, selection)
                .await
            {
                self.mark_turn_blocked(
                    outcome.materialization.thread.id.clone(),
                    outcome.materialization.turn.id.clone(),
                    format!("plugin selection snapshot unavailable: {error:#}"),
                )
                .await;
                return Err(TurnStartFailure::unavailable(
                    "plugin selection snapshot unavailable",
                ));
            }
        }
        if graph_result.as_ref().is_some_and(|result| result.queued) {
            return Err(TurnStartFailure::internal(
                "root Agent execution was unexpectedly queued",
            ));
        }
        if outcome.materialization.turn.mode == pioneer_protocol::ThreadMode::Agent
            && let Some(prepared) = prepared_root_execution
        {
            if let Err(error) =
                super::agent_action_tools::register_prepared_root_agent_action_binding(
                    self,
                    &pioneer_agent::TurnToolContext {
                        workspace_id: outcome.materialization.thread.workspace_id.clone(),
                        thread_id: outcome.materialization.thread.id.clone(),
                        turn_id: outcome.materialization.turn.id.clone(),
                    },
                    prepared,
                )
                .await
            {
                let message = format!("failed to bind admitted root Agent execution: {error:#}");
                self.block_api_provider_preparation_failure(
                    outcome.materialization.thread.id.clone(),
                    outcome.materialization.turn.id.clone(),
                    message.clone(),
                )
                .await;
                return Err(TurnStartFailure::internal(message));
            }
        }
        self.complete_runtime_draft_materialization(ExecutionEnvelopeSource::Fresh(
            &execution_admission,
        ))
        .await;
        if let Err(error) = self
            .register_execution_lease(outcome.started_notification.turn.id.as_str())
            .await
        {
            let message = format!("failed to register execution lease: {error:#}");
            self.block_api_provider_preparation_failure(
                outcome.started_notification.thread_id.clone(),
                outcome.started_notification.turn.id.clone(),
                message.clone(),
            )
            .await;
            return Err(TurnStartFailure::internal(message));
        }

        let runtime = message_future(async {
            self.ensure_hook_runtime_with_run_store().await;
            if let Err(error) = self
                .agent_manager
                .ensure_thread(
                    outcome.started_notification.thread_id.as_str(),
                    outcome.started_notification.workspace_id.as_str(),
                )
                .await
            {
                self.block_api_provider_preparation_failure(
                    outcome.started_notification.thread_id.clone(),
                    outcome.started_notification.turn.id.clone(),
                    format!("failed to prepare agent thread runtime: {error}"),
                )
                .await;
                return Err(TurnStartFailure::unavailable(format!(
                    "failed to prepare agent thread runtime: {error}"
                )));
            }

            if let Some(generation) = self
                .agent_manager
                .thread_generation(&outcome.started_notification.thread_id)
                .await
            {
                foreground_start::note_start_actor(generation);
            }

            if let Err(error) = self
                .ensure_agent_listener_task(outcome.started_notification.thread_id.as_str())
                .await
            {
                let message = format!("failed to activate native durable listener: {error:#}");
                self.block_api_provider_preparation_failure(
                    outcome.started_notification.thread_id.clone(),
                    outcome.started_notification.turn.id.clone(),
                    message.clone(),
                )
                .await;
                return Err(TurnStartFailure::unavailable(message));
            }
            Ok::<_, TurnStartFailure>(())
        });
        let prepare_history = || async {
            pioneer_observability::turn_startup::scope_stage(
                Some(outcome.started_notification.turn.id.clone()),
                pioneer_observability::turn_startup::Stage::History,
                self.load_prepared_conversation_history_for_workspace(
                    outcome.started_notification.workspace_id.as_str(),
                    outcome.started_notification.thread_id.as_str(),
                    outcome.started_notification.turn.id.as_str(),
                ),
            )
            .await
        };
        let (ready, prepared_history, inputs) = tokio::join!(
            runtime,
            message_future(prepare_history()),
            self.prepare_provider_inputs(&outcome, None)
        );
        ready?;
        let prepared_history = match prepared_history {
            Err(error) if error.is::<pioneer_crud::compaction::HistoryPreparationChanged>() => {
                prepare_history().await
            }
            result => result,
        };
        let mut prepared_history = match prepared_history {
            Ok(history) => history,
            Err(_) => {
                let message =
                    "Conversation history is unavailable; turn preparation paused".to_owned();
                self.block_api_provider_preparation_failure(
                    outcome.started_notification.thread_id.clone(),
                    outcome.started_notification.turn.id.clone(),
                    message.clone(),
                )
                .await;
                return Err(TurnStartFailure::unavailable(message));
            }
        };
        let ProviderInputs {
            policies: workspace_skill_policies,
            artifacts: resolved_artifacts,
            environment: runtime_environment,
        } = match inputs {
            Ok(inputs) => inputs,
            Err(error) => {
                let message = if scoped_principal_id.is_some() {
                    "Member turn preparation is unavailable".to_owned()
                } else {
                    format!("failed to prepare provider inputs: {error:#}")
                };
                self.block_api_provider_preparation_failure(
                    outcome.started_notification.thread_id.clone(),
                    outcome.started_notification.turn.id.clone(),
                    message.clone(),
                )
                .await;
                return Err(TurnStartFailure::unavailable(message));
            }
        };
        let hook_runtime_context = scoped_principal_id.map_or_else(
            pioneer_agent::AgentTurnHookRuntimeContext::default,
            |principal_id| pioneer_agent::AgentTurnHookRuntimeContext {
                actor_kind: pioneer_hooks::HookActorKind::User,
                actor_id: Some(principal_id.to_string()),
                ..pioneer_agent::AgentTurnHookRuntimeContext::default()
            },
        );
        let mut retried = false;
        let snapshot_result = loop {
            let result = self
                .persist_turn_runtime_snapshot_with_optional_agent_overlay(
                    outcome.started_notification.thread_id.as_str(),
                    outcome.started_notification.workspace_id.as_str(),
                    outcome.started_notification.turn.id.as_str(),
                    outcome.materialization.turn.mode,
                    &hook_runtime_context,
                    &outcome.materialization.thread.model,
                    &outcome.materialization.thread.model_provider,
                    effective_reasoning_effort.as_deref(),
                    &workspace_skill_policies,
                    outcome.materialization.input.as_slice(),
                    outcome.materialization.capabilities.as_slice(),
                    resolved_artifacts.as_slice(),
                    &runtime_environment,
                    &prepared_history.messages,
                    &mut agent_skill_overlay,
                    Some(&prepared_history),
                )
                .await;
            if !retried
                && result
                    .as_ref()
                    .is_err_and(|e| e.is::<pioneer_crud::compaction::HistoryPreparationChanged>())
            {
                retried = true;
                match prepare_history().await {
                    Ok(current) => {
                        prepared_history = current;
                        continue;
                    }
                    Err(error) => break Err(error),
                }
            }
            break result;
        };
        let history = prepared_history.messages;
        if let Err(error) = snapshot_result {
            self.block_api_provider_preparation_failure(
                outcome.started_notification.thread_id.clone(),
                outcome.started_notification.turn.id.clone(),
                format!("failed to persist turn runtime snapshot: {error:#}"),
            )
            .await;
            return Err(TurnStartFailure::internal(format!(
                "failed to persist turn runtime snapshot: {error:#}"
            )));
        }
        let permission_profile =
            match self.materialized_turn_permission_profile(&outcome.materialization.turn) {
                Ok(permission_profile) => permission_profile,
                Err(error) => {
                    self.block_api_provider_preparation_failure(
                        outcome.started_notification.thread_id.clone(),
                        outcome.started_notification.turn.id.clone(),
                        format!("failed to resolve turn permission profile: {error:#}"),
                    )
                    .await;
                    return Err(TurnStartFailure::internal(format!(
                        "failed to resolve turn permission profile: {error:#}"
                    )));
                }
            };

        pioneer_observability::turn_startup::inputs_ready(&outcome.started_notification.turn.id);
        Ok(ApiProviderTurnAdmission::New(
            PreparedApiProviderTurnStart {
                hook_context: Default::default(),
                outcome,
                user_message_capability_attachments,
                workspace_skill_policies,
                skill_catalog,
                agent_skill_overlay,
                resolved_artifacts,
                runtime_environment,
                history,
                effective_reasoning_effort,
                permission_profile,
                execution_security_snapshot,
            },
        ))
    }

    pub(super) async fn finish_api_provider_turn_start_without_response(
        &self,
        connection_id: ConnectionId,
        prepared: &PreparedApiProviderTurnStart,
    ) -> bool {
        self.session_manager
            .set_connection_workspace(
                connection_id,
                Some(prepared.outcome.started_notification.workspace_id.clone()),
            )
            .await;
        message_future(self.publish_turn_start_success(
            &prepared.outcome,
            prepared.user_message_capability_attachments.as_slice(),
        ))
        .await
    }

    pub(super) async fn block_prepared_api_provider_turn_start(
        &self,
        prepared: &PreparedApiProviderTurnStart,
        reason: String,
    ) -> bool {
        self.block_api_provider_preparation_failure(
            prepared.outcome.started_notification.thread_id.clone(),
            prepared.outcome.started_notification.turn.id.clone(),
            reason,
        )
        .await
    }

    async fn block_api_provider_preparation_failure(
        &self,
        thread: String,
        turn: String,
        reason: String,
    ) -> bool {
        if foreground_start::preparing_foreground_start() {
            return false;
        }
        self.mark_turn_blocked(thread, turn, reason).await
    }

    pub(super) async fn dispatch_prepared_api_provider_turn_start(
        &self,
        prepared: PreparedApiProviderTurnStart,
    ) -> Result<(), ApiProviderTurnDispatchFailure> {
        self.dispatch_prepared_api_provider_turn_start_current(prepared, None)
            .await
            .map(|_| ())
    }

    async fn dispatch_prepared_api_provider_turn_start_current(
        &self,
        prepared: PreparedApiProviderTurnStart,
        source: Option<(&pioneer_crud::TurnExecutionRecord, u64)>,
    ) -> Result<Option<pioneer_agent::AgentStartReceipt>, ApiProviderTurnDispatchFailure> {
        let expected = source.map(|(execution, _)| execution);
        if let Some(expected) = expected {
            // Stop/fast terminal may have won before the actor was activated.
            if self
                .crud_store
                .native_turn_has_accepted_terminal(&expected.turn_id)
                .await
                .map_err(ApiProviderTurnDispatchFailure::OwnershipPersistence)?
            {
                return Ok(None);
            }
        }
        #[cfg(test)]
        if expected.is_some() {
            self.completed_history_preparation_barrier
                .wait_if_armed(
                    "__foreground_start_after_terminal_precheck__",
                    &tokio_util::sync::CancellationToken::new(),
                )
                .await;
        }
        let outcome = prepared.outcome;
        let plugin_launch = match self
            .acquire_plugin_launch_guards(
                &outcome.started_notification.workspace_id,
                &outcome.started_notification.turn.id,
            )
            .await
        {
            Ok(guards) => guards,
            Err(_) => {
                self.mark_turn_blocked(
                    outcome.started_notification.thread_id.clone(),
                    outcome.started_notification.turn.id.clone(),
                    "plugin admission changed; refresh the selection".into(),
                )
                .await;
                return Err(ApiProviderTurnDispatchFailure::PluginAdmissionChanged);
            }
        };
        let start_result = self
            .agent_manager
            .start_prepared_turn_with_hook_context(
                outcome.started_notification.thread_id.as_str(),
                outcome.started_notification.turn.id.as_str(),
                outcome.materialization.turn.mode,
                prepared.hook_context,
                &outcome.materialization.thread.model,
                &outcome.materialization.thread.model_provider,
                prepared.workspace_skill_policies,
                prepared.skill_catalog,
                prepared.agent_skill_overlay,
                outcome.materialization.input.clone(),
                outcome.materialization.capabilities.clone(),
                prepared.resolved_artifacts,
                prepared.runtime_environment,
                prepared.history,
                prepared.effective_reasoning_effort.as_deref(),
                prepared.permission_profile,
                prepared.execution_security_snapshot,
                source.map(|(_, generation)| generation),
            )
            .await;
        drop(plugin_launch);
        if let Err(error) = start_result {
            if let Some(expected) = expected {
                // Stop can retire the actor after our pre-dispatch check. Its
                // canonical terminal is still accepted intent, not a new start.
                if self
                    .crud_store
                    .native_turn_has_accepted_terminal(&expected.turn_id)
                    .await
                    .map_err(ApiProviderTurnDispatchFailure::OwnershipPersistence)?
                {
                    return Ok(None);
                }
                // The startup owner revalidates its exact durable generation
                // before recording recovery, including indeterminate actor ACKs.
                return Err(ApiProviderTurnDispatchFailure::ActorStart(error));
            }

            let reason = format!("failed to dispatch turn to agent runtime: {error}");
            if !self
                .report_turn_failure(
                    outcome.started_notification.thread_id.clone(),
                    outcome.started_notification.turn.id.clone(),
                    TurnFailureRecoveryKind::TurnDispatch,
                    reason.clone(),
                )
                .await
            {
                self.mark_turn_blocked(
                    outcome.started_notification.thread_id.clone(),
                    outcome.started_notification.turn.id.clone(),
                    reason,
                )
                .await;
            }
            return Err(ApiProviderTurnDispatchFailure::ActorStart(error));
        }

        let receipt = start_result.expect("successful actor start was checked above");
        #[cfg(test)]
        if expected.is_some() {
            self.completed_history_preparation_barrier
                .wait_if_armed(
                    "__foreground_start_after_actor_acceptance__",
                    &tokio_util::sync::CancellationToken::new(),
                )
                .await;
        }
        if let Some(expected) = expected {
            if !self
                .agent_manager
                .start_receipt_is_current(&outcome.started_notification.thread_id, &receipt)
                .await
                && !self
                    .crud_store
                    .native_turn_has_accepted_terminal(&expected.turn_id)
                    .await
                    .map_err(ApiProviderTurnDispatchFailure::OwnershipPersistence)?
            {
                return Err(ApiProviderTurnDispatchFailure::RunningOwnershipNotConfirmed);
            }
        }
        let now = now_timestamp_secs();
        let ownership_started = if let Some(expected) = expected {
            self.crud_store
                .mark_turn_execution_running_current(
                    expected,
                    super::TURN_EXECUTION_OWNER_LEASE_SECONDS,
                )
                .await
        } else {
            self.crud_store
                .mark_turn_execution_running_owned(
                    outcome.started_notification.turn.id.as_str(),
                    self.turn_execution_owner_id.as_ref(),
                    now,
                    now.saturating_add(super::TURN_EXECUTION_OWNER_LEASE_SECONDS),
                )
                .await
        };
        if !matches!(ownership_started, Ok(true)) {
            if let Some(expected) = expected {
                if matches!(ownership_started, Ok(false))
                    && self
                        .crud_store
                        .native_turn_has_accepted_terminal(&expected.turn_id)
                        .await
                        .map_err(ApiProviderTurnDispatchFailure::OwnershipPersistence)?
                {
                    return Ok(Some(receipt));
                }
                // A replacement must never be cancelled through its current
                // thread lookup, nor assigned failure by the previous owner.
                let _ = self
                    .agent_manager
                    .cancel_started_turn(
                        &outcome.started_notification.thread_id,
                        &receipt,
                        "initial startup ownership was not confirmed",
                        Some((&expected.owner_id, expected.owner_generation)),
                    )
                    .await;
                return Err(match ownership_started {
                    Err(error) => ApiProviderTurnDispatchFailure::OwnershipPersistence(error),
                    _ => ApiProviderTurnDispatchFailure::RunningOwnershipNotConfirmed,
                });
            }
            let (failure, reason) = match ownership_started {
                Ok(false) => (
                    ApiProviderTurnDispatchFailure::RunningOwnershipNotConfirmed,
                    "Turn execution ownership changed before native dispatch completed".to_owned(),
                ),
                Err(error) => {
                    let reason =
                        format!("failed to persist native Turn execution ownership: {error:#}");
                    (
                        ApiProviderTurnDispatchFailure::OwnershipPersistence(error),
                        reason,
                    )
                }
                Ok(true) => unreachable!(),
            };
            let _ = self
                .agent_manager
                .cancel_turn(
                    outcome.started_notification.thread_id.as_str(),
                    outcome.started_notification.turn.id.as_str(),
                    reason.as_str(),
                )
                .await;
            if !self
                .report_turn_failure(
                    outcome.started_notification.thread_id.clone(),
                    outcome.started_notification.turn.id.clone(),
                    TurnFailureRecoveryKind::TurnDispatch,
                    reason.clone(),
                )
                .await
            {
                self.mark_turn_blocked(
                    outcome.started_notification.thread_id.clone(),
                    outcome.started_notification.turn.id.clone(),
                    reason,
                )
                .await;
            }
            return Err(failure);
        }
        if let Some(expected) = expected {
            if !self
                .agent_manager
                .start_receipt_is_current(&outcome.started_notification.thread_id, &receipt)
                .await
                && !self
                    .crud_store
                    .native_turn_has_accepted_terminal(&expected.turn_id)
                    .await
                    .map_err(ApiProviderTurnDispatchFailure::OwnershipPersistence)?
            {
                return Err(ApiProviderTurnDispatchFailure::RunningOwnershipNotConfirmed);
            }
        }
        Ok(Some(receipt))
    }

    /// Builds the ordinary API-provider runtime payload for a agent domain
    /// child whose canonical Turn/action/execution graph is already durable.
    /// This is the post-commit half of native admission; it never rewrites the
    /// Turn or substitutes a session/principal actor.
    pub(super) async fn prepare_committed_agent_api_turn(
        &self,
        params: &TurnStartParams,
        outcome: crate::thread::TurnStartOutcome,
        authority: &crate::authorization::ExecutionAuthorizationContext,
    ) -> anyhow::Result<PreparedApiProviderTurnStart> {
        use pioneer_crud::AgentActionOutboxFailure as Failure;
        let lookup = match params.execution_backend.as_ref() {
            Some(AgentExecutionBackend::ApiProvider { .. }) => {
                ReasoningModelLookupBackend::ApiProvider {
                    provider: outcome.materialization.thread.model_provider.as_str(),
                }
            }
            Some(AgentExecutionBackend::CLIAgentRuntime {
                runtime_id,
                runtime_kind,
            }) if outcome.materialization.turn.mode.is_tool_free() => {
                ReasoningModelLookupBackend::CliRuntime {
                    runtime_id,
                    runtime_kind: *runtime_kind,
                }
            }
            _ => return Err(Failure::InvalidStart.into()),
        };
        let effective_reasoning_effort = self
            .resolve_turn_reasoning_effort(
                outcome.started_notification.workspace_id.as_str(),
                lookup,
                outcome.materialization.thread.model.as_str(),
                requested_reasoning_effort(params).as_deref(),
            )
            .await
            .map_err(|_| Failure::PreparationUnavailable)?;
        let skill_catalog = self
            .validate_turn_skill_capabilities(
                outcome.started_notification.workspace_id.as_str(),
                outcome.materialization.capabilities.as_slice(),
            )
            .await
            .map_err(|_| Failure::PreparationUnavailable)?;
        let execution_security_snapshot = self
            .crud_store
            .get_turn_execution_security_snapshot(outcome.started_notification.turn.id.as_str())
            .await?
            .ok_or(Failure::InvalidStart)?
            .snapshot;
        if execution_security_snapshot.permission_profile
            != outcome.materialization.turn.permission_profile
        {
            return Err(Failure::InvalidStart.into());
        }
        if authority.workspace_id() != outcome.started_notification.workspace_id {
            return Err(Failure::InvalidStart.into());
        }
        self.register_execution_lease(outcome.started_notification.turn.id.as_str())
            .await
            .map_err(|error| {
                super::agent_action_tools::agent_start_proof_error(error, Failure::AuthorityDenied)
            })?;

        let runtime = message_future(async {
            self.ensure_hook_runtime_with_run_store().await;
            self.agent_manager
                .ensure_thread(
                    outcome.started_notification.thread_id.as_str(),
                    outcome.started_notification.workspace_id.as_str(),
                )
                .await?;
            self.ensure_agent_listener_task(outcome.started_notification.thread_id.as_str())
                .await?;
            Ok::<_, anyhow::Error>(())
        });
        let prepare_history = || {
            self.load_prepared_conversation_history_for_workspace(
                outcome.started_notification.workspace_id.as_str(),
                outcome.started_notification.thread_id.as_str(),
                outcome.started_notification.turn.id.as_str(),
            )
        };
        let (ready, history, inputs) = tokio::join!(
            runtime,
            message_future(prepare_history()),
            self.prepare_provider_inputs(&outcome, None)
        );
        ready?;
        let mut prepared_history = match history {
            Err(error) if error.is::<pioneer_crud::compaction::HistoryPreparationChanged>() => {
                prepare_history().await
            }
            result => result,
        }
        .context("committed Agent conversation history is unavailable")?;
        let ProviderInputs {
            policies: workspace_skill_policies,
            artifacts: resolved_artifacts,
            environment: runtime_environment,
        } = inputs?;
        let hook_context = if authority.linked_foreground().is_some() {
            super::linked_foreground::continuation_hooks()
        } else {
            Default::default()
        };
        let mut agent_skill_overlay = Vec::new();
        let mut retried = false;
        loop {
            let result = self
                .persist_turn_runtime_snapshot_with_optional_agent_overlay(
                    outcome.started_notification.thread_id.as_str(),
                    outcome.started_notification.workspace_id.as_str(),
                    outcome.started_notification.turn.id.as_str(),
                    outcome.materialization.turn.mode,
                    &hook_context,
                    &outcome.materialization.thread.model,
                    &outcome.materialization.thread.model_provider,
                    effective_reasoning_effort.as_deref(),
                    &workspace_skill_policies,
                    outcome.materialization.input.as_slice(),
                    outcome.materialization.capabilities.as_slice(),
                    resolved_artifacts.as_slice(),
                    &runtime_environment,
                    &prepared_history.messages,
                    &mut agent_skill_overlay,
                    Some(&prepared_history),
                )
                .await;
            if !retried
                && result
                    .as_ref()
                    .is_err_and(|e| e.is::<pioneer_crud::compaction::HistoryPreparationChanged>())
            {
                retried = true;
                prepared_history = prepare_history().await?;
                continue;
            }
            result?;
            break;
        }
        let history = prepared_history.messages;
        let permission_profile = self
            .materialized_turn_permission_profile(&outcome.materialization.turn)
            .map_err(|_| Failure::InvalidStart)?;

        Ok(PreparedApiProviderTurnStart {
            hook_context,
            outcome,
            user_message_capability_attachments: Vec::new(),
            workspace_skill_policies,
            skill_catalog,
            agent_skill_overlay,
            resolved_artifacts,
            runtime_environment,
            history,
            effective_reasoning_effort,
            permission_profile,
            execution_security_snapshot,
        })
    }

    #[cfg(test)]
    pub(super) async fn send_turn_start_failure_for_test(
        &self,
        connection_id: ConnectionId,
        request_id: RequestId,
        success_response: &TurnStartSuccessResponse,
        thread_id: &str,
        turn_id: &str,
        failure: TurnStartFailure,
    ) {
        self.send_turn_start_failure(
            connection_id,
            request_id,
            success_response,
            thread_id,
            turn_id,
            failure,
        )
        .await;
    }

    async fn send_turn_start_failure(
        &self,
        connection_id: ConnectionId,
        request_id: RequestId,
        success_response: &TurnStartSuccessResponse,
        thread_id: &str,
        turn_id: &str,
        failure: impl Into<TurnStartFailure>,
    ) {
        let failure = failure.into();
        if matches!(
            success_response,
            TurnStartSuccessResponse::DurableAgent { .. }
        ) && failure.task_failure.is_some()
        {
            // This completion is internal to the committed outbox. Preserve the
            // typed infrastructure cause; public JSON is not an execution proof.
            success_response.complete_task(Err(anyhow::Error::new(failure.task_failure.unwrap())));
            return;
        }
        let (public_error, task_failure) = if success_response.is_task() {
            let (public_error, task_failure) = failure.into_task_failure();
            (public_error, Some(task_failure))
        } else {
            (failure.into_public_error(), None)
        };
        match success_response {
            TurnStartSuccessResponse::TurnStart => {
                self.send_error(
                    connection_id,
                    JsonRpcErrorResponse {
                        jsonrpc: pioneer_protocol::JSONRPC_VERSION.to_owned(),
                        id: Some(request_id),
                        error: pioneer_protocol::JsonRpcError {
                            code: INVALID_REQUEST_CODE,
                            message: public_error.message.clone(),
                            data: Some(json!({ "public_error": public_error })),
                        },
                    },
                )
                .await;
            }
            TurnStartSuccessResponse::VoiceSessionFinalizeAccepted { session_id } => {
                let error = VoiceError {
                    kind: VoiceErrorKind::Unknown,
                    message: public_error.message.clone(),
                    public_error: Some(public_error),
                };
                warn!(
                    connection_id,
                    session_id = %session_id,
                    turn_id,
                    error = %error.message,
                    "accepted voice finalize failed while admitting turn"
                );
                self.send_voice_session_result_notification(
                    connection_id,
                    thread_id,
                    VoiceSessionResultNotification {
                        session_id: session_id.clone(),
                        outcome: VoiceSessionOutcome::Failed,
                        turn_id: (!turn_id.trim().is_empty()).then(|| turn_id.to_owned()),
                        error: Some(error),
                    },
                )
                .await;
            }
            TurnStartSuccessResponse::Task { .. } => {
                success_response.complete_task(Err(anyhow::Error::new(
                    task_failure.expect("Task reporting produced a typed failure"),
                )));
            }
            TurnStartSuccessResponse::DurableAgent { .. } => {
                let encoded = serde_json::to_string(&public_error)
                    .unwrap_or_else(|_| public_error.correlation_id.clone());
                success_response.complete_task(Err(anyhow::anyhow!(encoded)));
            }
        }
    }

    async fn block_cli_start_failure(
        &self,
        connection_id: ConnectionId,
        request_id: RequestId,
        success_response: &TurnStartSuccessResponse,
        started: &pioneer_protocol::TurnStartedNotification,
        mut failure: TurnStartFailure,
        blocked_message: Option<String>,
    ) {
        if success_response.is_task() {
            // The Blocked transition may finish the Task before completion is
            // received. Give both paths the same descriptor and reporting owner.
            failure.task_failure.get_or_insert_with(|| {
                pioneer_tasks::TaskStartFailure::new(
                    pioneer_tasks::TaskStartStage::CliPreparation,
                    pioneer_tasks::TaskStartCause::Unclassified,
                )
            });
            let (_, failure) = failure.into_task_failure();
            self.mark_task_turn_blocked_on_start_failure(
                started.thread_id.clone(),
                started.turn.id.clone(),
                failure.descriptor(),
            )
            .await;
            success_response.complete_task(Err(anyhow::Error::new(failure)));
            return;
        }
        self.mark_turn_blocked(
            started.thread_id.clone(),
            started.turn.id.clone(),
            blocked_message.unwrap_or_else(|| failure.diagnostic.clone()),
        )
        .await;
        self.send_turn_start_failure(
            connection_id,
            request_id,
            success_response,
            &started.thread_id,
            &started.turn.id,
            failure,
        )
        .await;
    }

    pub(super) async fn prepare_task_cli_runtime_turn(
        &self,
        params: TurnStartParams,
        runtime_id: String,
        runtime_kind: CLIAgentRuntimeKind,
        permission_profile: pioneer_protocol::TurnPermissionProfileSnapshot,
        execution_security_snapshot: pioneer_protocol::TurnExecutionSecuritySnapshot,
        execution_authorization_context: crate::authorization::ExecutionAuthorizationContext,
        execution_authorization_revalidation: crate::authorization::RevalidatedExecutionAuthorization,
        continuation_thread_id: String,
        context_thread_id: String,
        task_run_id: String,
        execution_id: String,
        agent_author: pioneer_protocol::TurnAuthorSnapshot,
        agent_turn_response: pioneer_crud::AgentTurnResponseInput,
        admitted_outcome: Option<crate::thread::TurnStartOutcome>,
        history_job: Option<TaskHistory>,
    ) -> anyhow::Result<PreparedCliRuntimeNativeTurnStart> {
        scope_current_stage(Stage::TaskCliPrepare, async {
            #[cfg(test)]
            self.task_cli_preparation_attempts
                .fetch_add(1, Ordering::SeqCst);
            let (sender, receiver) = tokio::sync::oneshot::channel();
            let response = TurnStartSuccessResponse::Task {
                history_job,
                permission_profile,
                execution_security_snapshot,
                continuation_thread_id,
                context_thread_id,
                task_run_id,
                execution_id,
                agent_author: Some(agent_author),
                agent_turn_response,
                admitted_outcome: admitted_outcome.map(Box::new),
                completion: std::sync::Arc::new(std::sync::Mutex::new(Some(sender))),
            };
            self.turn_start_cli_runtime(
                0,
                RequestId::new(generate_id(pioneer_protocol::REQUEST_ID_LEN))
                    .expect("generated request id must have protocol length"),
                pioneer_protocol::PersistedActorRef::System,
                params,
                runtime_id,
                runtime_kind,
                TurnExecutionAuthority::Durable {
                    context: execution_authorization_context,
                    revalidation: std::sync::Arc::new(execution_authorization_revalidation),
                },
                response,
            )
            .await;
            receiver
                .await
                .context("task CLI runtime preparation ended without a result")?
        })
        .await
    }

    pub(super) async fn prepare_committed_agent_cli_runtime_turn(
        &self,
        params: TurnStartParams,
        admitted_outcome: crate::thread::TurnStartOutcome,
        runtime_id: String,
        runtime_kind: CLIAgentRuntimeKind,
        permission_profile: pioneer_protocol::TurnPermissionProfileSnapshot,
        execution_security_snapshot: pioneer_protocol::TurnExecutionSecuritySnapshot,
        execution_authorization_context: crate::authorization::ExecutionAuthorizationContext,
        continuation_thread_id: String,
        context_thread_id: String,
        agent_author: pioneer_protocol::TurnAuthorSnapshot,
    ) -> anyhow::Result<PreparedCliRuntimeNativeTurnStart> {
        let execution_authorization_revalidation = self
            .execution_leases
            .revalidate_for_turn(
                self.crud_store.as_ref(),
                &execution_authorization_context,
                execution_authorization_context.workspace_id(),
                params.thread_id.as_str(),
                params.turn_id.as_str(),
                crate::authorization::ResourceAction::AgentTurnStart,
                self.authorization_invalidation_hub
                    .current_revision()
                    .await
                    .context("committed Agent policy generation is unavailable")?,
            )
            .await
            .context("committed Agent authority no longer permits CLI activation")?;
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let response = TurnStartSuccessResponse::DurableAgent {
            permission_profile,
            execution_security_snapshot,
            continuation_thread_id,
            context_thread_id,
            agent_author,
            admitted_outcome: Some(Box::new(admitted_outcome)),
            completion: std::sync::Arc::new(std::sync::Mutex::new(Some(sender))),
        };
        self.turn_start_cli_runtime(
            0,
            RequestId::new(generate_id(pioneer_protocol::REQUEST_ID_LEN))
                .expect("generated request id must have protocol length"),
            pioneer_protocol::PersistedActorRef::System,
            params,
            runtime_id,
            runtime_kind,
            TurnExecutionAuthority::Durable {
                context: execution_authorization_context,
                revalidation: std::sync::Arc::new(execution_authorization_revalidation),
            },
            response,
        )
        .await;
        receiver
            .await
            .context("committed Agent CLI runtime preparation ended without a result")?
    }

    pub(super) async fn activate_prepared_committed_agent_cli_runtime_turn(
        &self,
        prepared: PreparedCliRuntimeNativeTurnStart,
    ) -> anyhow::Result<()> {
        let turn_id = prepared.outcome.started_notification.turn.id.clone();
        if !self
            .publish_turn_start_success(
                &prepared.outcome,
                prepared.user_message_capability_attachments.as_slice(),
            )
            .await
        {
            self.release_cli_runtime_session_turn_lease(turn_id.as_str())
                .await;
            anyhow::bail!("failed to publish committed Agent CLI runtime turn start");
        }
        self.spawn_prepared_cli_runtime_native_turn(prepared);
        Ok(())
    }

    pub(super) async fn activate_prepared_task_cli_runtime_turn(
        &self,
        prepared: PreparedCliRuntimeNativeTurnStart,
    ) -> anyhow::Result<()> {
        scope_current_stage(Stage::ChildActivate, async {
            let turn_id = prepared.outcome.started_notification.turn.id.clone();
            if !self
                .publish_turn_start_success(
                    &prepared.outcome,
                    prepared.user_message_capability_attachments.as_slice(),
                )
                .await
            {
                self.release_cli_runtime_session_turn_lease(turn_id.as_str())
                    .await;
                let thread_id = prepared.outcome.started_notification.thread_id.clone();
                let reason = "failed to publish task CLI runtime turn start".to_owned();
                if !self
                    .report_turn_failure(
                        thread_id.clone(),
                        turn_id.clone(),
                        TurnFailureRecoveryKind::TaskDispatch,
                        reason.clone(),
                    )
                    .await
                {
                    self.mark_turn_blocked(thread_id, turn_id, reason).await;
                }
                anyhow::bail!("failed to publish task CLI runtime turn start");
            }
            self.spawn_prepared_cli_runtime_native_turn(prepared);
            Ok(())
        })
        .await
    }

    pub(super) async fn abort_prepared_task_cli_runtime_turn(
        &self,
        prepared: PreparedCliRuntimeNativeTurnStart,
        reason: String,
    ) {
        let thread_id = prepared.outcome.started_notification.thread_id.clone();
        let turn_id = prepared.outcome.started_notification.turn.id.clone();
        if !self
            .mark_turn_blocked(thread_id.clone(), turn_id.clone(), reason.clone())
            .await
        {
            warn!(
                thread_id,
                turn_id,
                reason,
                "failed to durably close an aborted prepared task CLI runtime turn"
            );
        }
        self.release_cli_runtime_session_turn_lease(turn_id.as_str())
            .await;
    }

    // Only the final dispatch proof crosses publish_turn_start_success. A fresh
    // user_message is inserted in_progress, then updated to completed. The
    // compaction_item_epoch_update trigger counts that transition once even
    // though this turn is excluded from the completed history. Predict exactly
    // that increment, never replace the fence with a later observed version.
    // Replayed items and detached starts have no such guaranteed transition.
    async fn expect_cli_start_publication(
        &self,
        outcome: &crate::thread::TurnStartOutcome,
        proof: &mut pioneer_crud::compaction::HistoryPublication,
    ) {
        let start = &outcome.started_notification;
        if !publishes_user_message_on_start(outcome)
            || proof.lanes.iter().any(|lane| {
                lane.thread == start.thread_id
                    && lane.excluded.as_deref() != Some(start.turn.id.as_str())
            })
        {
            return;
        }
        let Some(epoch) = proof.dispatch_epochs.get_mut(&start.thread_id) else {
            return;
        };
        // If absence cannot be established, retain the original proof and
        // let the normal dispatch check refresh or reject it.
        if matches!(
            self.crud_store
                .get_turn_item_type(&start.turn.id, &user_message_item_id(&start.turn.id))
                .await,
            Ok(None)
        ) {
            *epoch = epoch.saturating_add(1);
        }
    }

    async fn cli_history_is_current(
        &self,
        workspace: &str,
        basis: &crate::cli_runtime::thread_binding::CliRuntimeContextBasis,
        publication: Option<&pioneer_crud::compaction::HistoryPublication>,
    ) -> anyhow::Result<bool> {
        if let Some(proof) = publication {
            match self
                .crud_store
                .verify_history_for_dispatch(workspace, proof)
                .await
            {
                Err(error) if error.is::<pioneer_crud::compaction::HistoryPreparationChanged>() => {
                    return Ok(false);
                }
                result => result?,
            }
        }
        crate::cli_runtime::thread_binding::completed_context_basis_is_current(
            self.crud_store.as_ref(),
            workspace,
            basis,
        )
        .await
    }

    // Task creation inherits the exact normalized selection from the existing
    // runtime snapshot. CLI turns need that same durable input before any tool
    // call; reconstructing it from grants could widen a selected MCP tool into
    // its entire server. Keep history, artifacts and scope in the shared format.
    async fn persist_cli_task_runtime_snapshot(
        &self,
        inputs: &ProviderInputs,
        linked_continuation: bool,
        outcome: &crate::thread::TurnStartOutcome,
        reasoning_effort: Option<&str>,
        context_thread_id: &str,
        task_history: Option<(String, crate::compaction::frozen::PreparedHistory)>,
        prepared_history: Option<(
            crate::compaction::frozen::PreparedHistory,
            pioneer_crud::TaskReadAuthorityRevision,
        )>,
    ) -> anyhow::Result<()> {
        let materialization = &outcome.materialization;
        let workspace_id = materialization.thread.workspace_id.as_str();
        let thread_id = materialization.thread.id.as_str();
        let turn_id = materialization.turn.id.as_str();
        let processor =
            self.scoped_with_crud_store(Arc::new(ordinary_history_store(self.crud_store.as_ref())));
        let (prepared_history, read_authority) = prepared_history.unzip();
        let prepared = match prepared_history {
            Some(prepared) => prepared,
            None if task_history.is_some() => {
                processor
                    .capture_context_basis_prepared(
                        processor.crud_store.as_ref(),
                        workspace_id,
                        thread_id,
                        turn_id,
                        Some(turn_id),
                        true,
                        task_history.map(super::agent_runtime::TaskHistorySeed::Continuation),
                    )
                    .await?
            }
            None => {
                processor
                    .load_prepared_conversation_history_for_workspace(
                        workspace_id,
                        thread_id,
                        turn_id,
                    )
                    .await?
            }
        };
        let mut hook_context = if linked_continuation {
            super::linked_foreground::continuation_hooks()
        } else {
            pioneer_agent::AgentTurnHookRuntimeContext::default()
        };
        if let Some(run_turn) = processor
            .crud_store
            .get_task_run_turn_by_turn(thread_id, turn_id)
            .await?
        {
            let task = processor
                .crud_store
                .get_task_record(&run_turn.task_id)
                .await?
                .context("CLI Task runtime snapshot has no Task")?;
            hook_context = pioneer_agent::AgentTurnHookRuntimeContext::for_task_turn(
                &task.id,
                task.lifecycle_policy
                    .as_ref()
                    .map(|policy| policy.attachment)
                    .unwrap_or(pioneer_protocol::TaskAttachmentMode::Detached),
                run_turn.kind,
                context_thread_id,
            );
        }
        if let Some(authority) = read_authority {
            let current = pioneer_crud::task_read_authority_revision(
                &processor.crud_store.database_connection(),
                false,
            )
            .await?;
            anyhow::ensure!(
                current == authority,
                pioneer_crud::compaction::HistoryPreparationChanged(
                    "CLI authority changed before runtime snapshot publication"
                )
            );
        }
        processor
            .persist_turn_runtime_snapshot(
                thread_id,
                workspace_id,
                turn_id,
                materialization.turn.mode,
                &hook_context,
                &materialization.thread.model,
                &materialization.thread.model_provider,
                reasoning_effort,
                &inputs.policies,
                &materialization.input,
                &materialization.capabilities,
                &inputs.artifacts,
                &inputs.environment,
                &prepared.messages,
                &[],
                Some(&prepared),
            )
            .await
    }

    async fn cli_native_tool_definitions(
        &self,
        authority: &TurnExecutionAuthority,
        params: &TurnStartParams,
        mode: pioneer_protocol::ThreadMode,
    ) -> anyhow::Result<
        Vec<(
            crate::turn_mcp::native_tools::NativeToolFamily,
            pioneer_tools::ConfiguredToolSpec,
        )>,
    > {
        use crate::turn_mcp::native_tools::NativeToolFamily;
        let mut definitions = NativeToolFamily::Html
            .definitions()
            .into_iter()
            .map(|spec| (NativeToolFamily::Html, spec))
            .collect::<Vec<_>>();
        if mode == pioneer_protocol::ThreadMode::Message {
            return Ok(definitions);
        }
        let binding = self.agent_action_binding(&params.turn_id).await;
        let permission_cap = match authority {
            TurnExecutionAuthority::Fresh(admission) => admission.permission_profile_cap(),
            TurnExecutionAuthority::Durable { context, .. } => context.permission_profile_cap(),
        };
        let permission = pioneer_protocol::task_permission_cap_snapshot(permission_cap);

        // Freeze the same passive CUA catalog that native/provider tools use.
        // Runtime ComputerUse approval still evaluates every complete call.
        #[cfg(feature = "computer-use")]
        if permission.effective_policy.computer_use != pioneer_protocol::PermissionBehavior::Deny {
            let allowed = match authority {
                TurnExecutionAuthority::Fresh(admission) => {
                    admission
                        .project_root_action(
                            self.crud_store.as_ref(),
                            crate::authorization::ResourceAction::McpUse,
                        )
                        .await?
                }
                TurnExecutionAuthority::Durable { context, .. } => {
                    !context.is_linked()
                        && context.grants_action(crate::authorization::ResourceAction::McpUse)
                }
            };
            if allowed {
                definitions.extend(
                    NativeToolFamily::ComputerUse
                        .definitions()
                        .into_iter()
                        .filter(|spec| {
                            (!(permission.effective_policy.allowed_tools_restricted
                                || !permission.effective_policy.allowed_tools.is_empty())
                                || permission
                                    .effective_policy
                                    .allowed_tools
                                    .contains(&spec.spec.name))
                                && !permission
                                    .effective_policy
                                    .denied_tools
                                    .contains(&spec.spec.name)
                        })
                        .map(|spec| (NativeToolFamily::ComputerUse, spec)),
                );
            }
        }

        // A family can expose many operations under one authorization action.
        // Never repeat the same policy lookup inside one catalog projection.
        // The remaining tool families require a collaboration on this Gateway.
        if matches!(authority, TurnExecutionAuthority::Durable { context, .. } if context.is_linked())
        {
            return Ok(definitions);
        }
        let apps_selected = params.capabilities.iter().any(|cap| {
            matches!(&cap.kind, pioneer_protocol::TurnCapabilityKind::Skill { skill_id, pack_id: None }
                if skill_id.as_str() == super::apps::tools::SKILL_ID)
        }) && match binding.as_ref() {
            Some(binding) => super::apps::tools::agent_allowed(binding).await,
            None => true,
        };
        // Apply the same workspace disclosure gate before advertising reads
        // and when executing them, including resumed collaborative turns.
        let mut apps_manage = false;
        let mut dev_local = false;
        let apps_selected = if apps_selected {
            let (workspace, principal) = match authority {
                TurnExecutionAuthority::Fresh(admission) => (
                    admission.workspace_id(),
                    admission.initiating_principal(&self.crud_store).await?,
                ),
                TurnExecutionAuthority::Durable {
                    context,
                    revalidation,
                } => (
                    context.workspace_id(),
                    revalidation.initiating_principal(&self.crud_store).await?,
                ),
            };
            dev_local = principal.kind == pioneer_protocol::PrincipalKind::Superuser
                && permission.mode == pioneer_protocol::TurnPermissionMode::FullAccess
                && ["read_file", "apply_patch", "exec_command"]
                    .iter()
                    .all(|op| {
                        pioneer_tools::policy_denies_tool_name(&permission.effective_policy, op)
                            .is_none()
                    });
            apps_manage = self
                .admit_app_management(&principal, workspace)
                .await
                .is_ok()
                && match binding.as_ref() {
                    Some(binding) => super::apps::tools::agent_can_install(binding).await,
                    None => true,
                };
            self.admit_package_discovery(&principal, workspace)
                .await
                .is_ok()
        } else {
            false
        };
        let mut actions = std::collections::HashMap::new();
        for (family, spec) in [
            NativeToolFamily::Tasks,
            NativeToolFamily::Threads,
            NativeToolFamily::Workflows,
        ]
        .into_iter()
        .chain(apps_selected.then_some(NativeToolFamily::Apps))
        .flat_map(|family| {
            family
                .definitions()
                .into_iter()
                .map(move |spec| (family, spec))
        }) {
            if (spec.spec.name.starts_with("apps_dev_")
                || spec.spec.name.starts_with("apps_env_")
                || spec.spec.name.starts_with("apps_test_"))
                && !(dev_local && apps_manage)
            {
                continue;
            }
            if !apps_manage
                && matches!(
                    spec.spec.name.as_str(),
                    "apps_install" | "apps_update" | "apps_update_resume" | "apps_start"
                )
            {
                continue;
            }
            let thread_reader = family.is_thread_reader(&spec.spec.name);
            if (matches!(
                family,
                NativeToolFamily::Threads | NativeToolFamily::Workflows | NativeToolFamily::Apps
            ) || family.is_launch_catalog(&spec.spec.name))
                && pioneer_tools::policy_denies_tool_name(
                    &permission.effective_policy,
                    &spec.spec.name,
                )
                .is_some()
            {
                continue;
            }
            let mut allowed = false;
            for action in family.actions(&spec.spec.name)? {
                allowed |= match authority {
                    TurnExecutionAuthority::Fresh(admission) => match actions.entry(action) {
                        std::collections::hash_map::Entry::Occupied(entry) => *entry.get(),
                        std::collections::hash_map::Entry::Vacant(slot) => {
                            let allowed = admission
                                .project_root_action(self.crud_store.as_ref(), action)
                                .await?;
                            slot.insert(allowed);
                            allowed
                        }
                    },
                    TurnExecutionAuthority::Durable { context, .. } => {
                        context.grants_action(action)
                    }
                };
            }
            if !allowed {
                continue;
            }
            if let Some(binding) = binding.as_ref() {
                let visible = if thread_reader || family == NativeToolFamily::Apps {
                    true
                } else if family.is_launch_catalog(&spec.spec.name)
                    || spec.spec.name == "threads_turn_start"
                {
                    binding
                        .capabilities
                        .contains(&pioneer_protocol::AgentToolCapability::ChildStart)
                } else if family == NativeToolFamily::Workflows {
                    crate::task_tools::workflows::visible(&spec.spec.name, &binding.capabilities)
                } else if spec.spec.name == "thread_create" {
                    binding
                        .capabilities
                        .contains(&pioneer_protocol::AgentToolCapability::ThreadCreate)
                } else if spec.spec.name == "thread_message_send" {
                    binding
                        .capabilities
                        .contains(&pioneer_protocol::AgentToolCapability::MessageCreate)
                } else {
                    crate::task_tools::agent_bound_task_tool_visible(
                        &spec.spec.name,
                        &binding.capabilities,
                    )
                };
                if !visible {
                    continue;
                }
            }
            definitions.push((family, spec));
        }
        Ok(definitions)
    }

    async fn finalize_cli_native_tool_projection(
        &self,
        context: pioneer_agent::TurnToolContext,
        kind: CLIAgentRuntimeKind,
        plan: &mut crate::cli_runtime::skills::CliRuntimeCombinedPreflightPlan,
        codex: &mut Option<crate::cli_runtime::codex_mcp::CodexMcpSessionLaunchProjection>,
        claude: &mut Option<crate::cli_runtime::claude_mcp::ClaudeMcpSessionLaunchProjection>,
        opencode: &mut Option<crate::cli_runtime::opencode_mcp::OpenCodeMcpSessionLaunchProjection>,
        acp: &mut Option<crate::cli_runtime::acp_mcp::AcpMcpProjection>,
        committed_agent: bool,
    ) -> anyhow::Result<()> {
        use crate::turn_mcp::native_tools::NativeToolFamily;
        if plan.mcp_projection.as_ref().is_some_and(|projection| {
            projection
                .tools
                .iter()
                .any(|tool| tool.server_installation_id == NativeToolFamily::Apps.server_id())
        }) {
            anyhow::ensure!(
                super::apps::tools::selected(&plan.skill_bindings),
                "Apps requires the explicitly selected system skill"
            );
        }
        // Reconcile the preliminary catalog against the exact admitted identity
        // before freezing it. Registration does not widen Agent capabilities.
        if let Some(projection) = plan.mcp_projection.as_mut()
            && projection.tools.iter().any(|tool| {
                NativeToolFamily::from_server_id(&tool.server_installation_id).is_some_and(
                    |family| {
                        matches!(
                            family,
                            NativeToolFamily::Tasks
                                | NativeToolFamily::Threads
                                | NativeToolFamily::Workflows
                        ) && !family.is_thread_reader(&tool.raw_tool_name)
                    },
                )
            })
        {
            let permitted = if committed_agent {
                crate::turn_mcp::native_tools::materialize_task_tools_with_proof(
                    Arc::new(self.clone()),
                    context,
                )
                .await?
            } else {
                crate::turn_mcp::native_tools::materialize_task_tools(
                    Arc::new(self.clone()),
                    context,
                )
                .await
                .map_err(anyhow::Error::msg)?
            }
            .into_iter()
            .flat_map(|bundle| bundle.specs.into_iter().map(|spec| spec.spec.name))
            .collect::<std::collections::HashSet<_>>();
            let previous_hash = projection.manifest_hash.clone();
            projection.tools.retain(|tool| {
                !NativeToolFamily::from_server_id(&tool.server_installation_id).is_some_and(
                    |family| {
                        matches!(
                            family,
                            NativeToolFamily::Tasks
                                | NativeToolFamily::Threads
                                | NativeToolFamily::Workflows
                        ) && !family.is_thread_reader(&tool.raw_tool_name)
                    },
                ) || permitted.contains(&tool.raw_tool_name)
            });
            let (max_tools, max_total_schema_bytes) = self.mcp_service.projection_limit_values();
            let mut limits = crate::turn_mcp::McpProjectionLimits {
                max_tools,
                max_total_schema_bytes,
                ..Default::default()
            };
            if kind == CLIAgentRuntimeKind::OpenCode {
                limits = crate::cli_runtime::opencode_mcp::projection_limits(limits);
            } else if kind == CLIAgentRuntimeKind::Acp {
                limits = crate::cli_runtime::acp_mcp::projection_limits(
                    limits,
                    crate::cli_runtime::acp_provider::MCP_TOOL_PREFIX,
                );
            }
            projection.finalize_identity(crate::turn_mcp::native_tools::projection_allowance(
                &projection.tools,
                limits,
            ))?;
            if projection.manifest_hash != previous_hash {
                if let Some(launch) = codex.as_ref() {
                    *codex = Some(
                        crate::cli_runtime::codex_mcp::build_codex_mcp_session_launch_projection(
                            projection.clone(),
                            launch.preflight.provider_contract_fingerprint.clone(),
                        )?,
                    );
                }
                if let Some(launch) = claude.as_ref() {
                    *claude = Some(
                        crate::cli_runtime::claude_mcp::build_claude_mcp_session_launch_projection(
                            projection.clone(),
                            launch.preflight.provider_contract_fingerprint.clone(),
                        )?,
                    );
                }
                if let Some(launch) = acp.as_ref() {
                    *acp = if projection.tools.is_empty() {
                        None
                    } else {
                        Some(crate::cli_runtime::acp_mcp::AcpMcpProjection::new(
                            projection.clone(),
                            launch.contract.clone(),
                            launch.tool_prefix,
                        )?)
                    };
                }
                if let Some(launch) = opencode.as_ref() {
                    *opencode = Some(crate::cli_runtime::opencode_mcp::build_opencode_mcp_session_launch_projection(projection.clone(), launch.provider_contract_fingerprint.clone())?);
                }
            }
        }
        crate::cli_runtime::skills::reconcile_implicit_orchestration_skills(plan);
        Ok(())
    }

    fn prepare_cli_runtime_combined_preflight<'a>(
        &'a self,
        workspace_id: &'a str,
        default_model: &'a str,
        params: &'a TurnStartParams,
        runtime_id: &'a str,
        runtime_kind: CLIAgentRuntimeKind,
        runtime_config: &'a pioneer_config::EffectiveGatewayCliAgentRuntimeInstanceConfig,
        capability_partition: crate::cli_runtime::skills::CliRuntimeCapabilityPartition,
        native_definitions: Vec<(
            crate::turn_mcp::native_tools::NativeToolFamily,
            pioneer_tools::ConfiguredToolSpec,
        )>,
        requested_mcp: bool,
        provider_claim_matches: bool,
        deferred: Option<&'a mut Option<cli_launch::PendingAudit>>,
    ) -> MessageFuture<'a, Result<PreparedCliRuntimeCombinedPreflight, TurnStartFailure>> {
        message_future(scope_current_stage(Stage::CliPreflight, async move {
            #[cfg(test)]
            if let Some(failure) = self.task_cli_admission_failure.lock().unwrap().take() {
                return Err(failure);
            }
            let readiness_snapshot = {
                let _startup_part = pioneer_observability::turn_startup::stage(
                    &params.turn_id,
                    pioneer_observability::turn_startup::Stage::ReadinessWait,
                );
                let readiness = self
                    .cli_runtime_probe_snapshot(workspace_id, runtime_id)
                    .await;
                #[cfg(test)]
                let readiness = {
                    let injected = self.task_cli_readiness_failure.lock().unwrap().take();
                    injected.map_or(readiness, Err)
                };
                readiness.map_err(|error| {
                    TurnStartFailure::internal_typed(
                        pioneer_tasks::TaskStartStage::CliAdmission,
                        error.context("failed to load CLI runtime readiness snapshot"),
                    )
                    .with_task_operation("load_runtime_readiness")
                })?
            };
            // Discovery metadata is optional and never grants execution rights.
            // Admission uses the configured backend and current authorization;
            // technical MCP evidence is acquired below for this launch.
            let max_input_tokens = readiness_snapshot
                .as_ref()
                .filter(|snapshot| snapshot.summary.kind == runtime_kind)
                .and_then(|snapshot| snapshot.models.as_ref())
                .and_then(|snapshot| {
                    let selected_model = params.model.as_deref().unwrap_or(default_model);
                    snapshot
                        .result
                        .models
                        .iter()
                        .find(|model| model.id == selected_model)
                        .and_then(|model| model.max_input_tokens)
                });

            let (max_tools, max_total_schema_bytes) = self.mcp_service.projection_limit_values();
            let mut projection_limits = crate::turn_mcp::McpProjectionLimits {
                max_tools,
                max_total_schema_bytes,
                ..crate::turn_mcp::McpProjectionLimits::default()
            };
            if runtime_kind == CLIAgentRuntimeKind::OpenCode {
                projection_limits =
                    crate::cli_runtime::opencode_mcp::projection_limits(projection_limits);
            } else if runtime_kind == CLIAgentRuntimeKind::Acp {
                projection_limits = crate::cli_runtime::acp_mcp::projection_limits(
                    projection_limits,
                    crate::cli_runtime::acp_provider::MCP_TOOL_PREFIX,
                );
            }
            let mcp_projection = match scope_current_stage(
                Stage::CliMcpResolve,
                self.mcp_service.resolve_mcp_turn_projection(
                    &pioneer_agent::AgentMcpMaterializationRequest {
                        workspace_id: workspace_id.to_owned(),
                        turn_id: params.turn_id.clone(),
                        explicit_servers: capability_partition.mcp_servers.clone(),
                        explicit_tools: capability_partition.mcp_tools.clone(),
                    },
                ),
            )
            .await
            {
                Ok(projection) => Some(
                    projection
                        .with_native_tools(native_definitions, projection_limits)
                        .map_err(|error| {
                            TurnStartFailure::internal_typed(
                                pioneer_tasks::TaskStartStage::CliAdmission,
                                error.into(),
                            )
                            .with_task_reason(
                                pioneer_tasks::TaskStartReason::CapabilityProjectionInvalid,
                            )
                        })?,
                ),
                Err(error) => {
                    let code = match error.reason {
                        pioneer_agent::AgentMcpMaterializationFailureReason::ExplicitCapabilityRejected => {
                            crate::cli_mcp_client_validation::CliMcpClientValidationRejectionCode::ExplicitCapabilityUnresolved.as_str()
                        }
                        pioneer_agent::AgentMcpMaterializationFailureReason::RequiredInstallationUnavailable => {
                            "cli_runtime.mcp.required_installation_unavailable"
                        }
                        pioneer_agent::AgentMcpMaterializationFailureReason::ResolutionUncertain => {
                            "cli_runtime.mcp.resolution_uncertain"
                        }
                        pioneer_agent::AgentMcpMaterializationFailureReason::ProjectionInvalid => {
                            "cli_runtime.mcp.projection_invalid"
                        }
                        pioneer_agent::AgentMcpMaterializationFailureReason::ProviderUnavailable => {
                            "cli_runtime.mcp.provider_unavailable"
                        }
                    };
                    let audit = cli_launch::PendingAudit::Resolution(
                        code,
                        error.rejected_capabilities.clone(),
                    );
                    if let Some(deferred) = deferred {
                        *deferred = Some(audit);
                    } else {
                        audit
                            .publish(
                                &self.crud_store,
                                workspace_id,
                                params,
                                runtime_id,
                                runtime_kind,
                            )
                            .await;
                    }
                    return Err(TurnStartFailure::cli_mcp_materialization(error, code)
                        .with_task_operation("materialize_mcp"));
                }
            };
            let combined_preflight_input =
                crate::cli_runtime::skills::CliRuntimeCombinedPreflightInput {
                    capabilities: capability_partition,
                    mcp_projection,
                };
            let projected_mcp_availability = combined_preflight_input.exact_mcp_availability();
            let attachments = combined_preflight_input.capabilities.skills.as_slice();
            let required = crate::cli_runtime::skills::implicit_orchestration_skills(
                combined_preflight_input.mcp_projection.as_ref(),
            );
            let (skill_install_plans, resolved_skill_bindings) = if attachments.is_empty()
                && required.is_empty()
            {
                (Vec::new(), Vec::new())
            } else {
                let preflight_started = std::time::Instant::now();
                let resolved = match scope_current_stage(
                    Stage::CliSkillsPlan,
                    self.resolve_cli_runtime_skill_attachments(
                        workspace_id,
                        attachments,
                        &projected_mcp_availability,
                        &required,
                    ),
                )
                .await
                {
                    Ok(resolved) => resolved,
                    Err(error) => {
                        let failure_reason =
                            format!("failed to resolve CLI runtime skills: {error:#}");
                        for attachment in attachments {
                            warn!(
                                event = "cli_runtime_skill_preflight",
                                runtime_id,
                                runtime_kind = ?runtime_kind,
                                skill_id = %attachment.skill_id,
                                capability_id = attachment.capability_id.as_str(),
                                result = "failed",
                                failure_reason = failure_reason.as_str(),
                                elapsed_ms = preflight_started.elapsed().as_millis(),
                                "CLI runtime skill preflight failed"
                            );
                        }
                        return Err(TurnStartFailure::policy_denied(failure_reason)
                            .with_task_error(
                                pioneer_tasks::TaskStartStage::CliAdmission,
                                error.context("failed to resolve CLI runtime skills"),
                            )
                            .with_task_operation("resolve_runtime_skills"));
                    }
                };
                if let Err(error) =
                    crate::cli_runtime::skills::ensure_cli_runtime_skills_exportable(&resolved)
                {
                    warn!(
                        event = "cli_runtime_skill_preflight",
                        runtime_id,
                        runtime_kind = ?runtime_kind,
                        skill_slug = error.skill_slug.as_str(),
                        source_kind = "system",
                        result = "failed",
                        failure_reason = crate::cli_runtime::skills::CLI_RUNTIME_SYSTEM_SKILL_NOT_EXPORTABLE,
                        elapsed_ms = preflight_started.elapsed().as_millis(),
                        "CLI runtime skill preflight rejected Pioneer-only required system skill"
                    );
                    return Err(TurnStartFailure::invalid_input(error.to_string())
                        .with_task_cause(pioneer_tasks::TaskStartCause::Validation)
                        .with_task_reason(
                            pioneer_tasks::TaskStartReason::CapabilityProjectionInvalid,
                        ));
                }
                if let Err(error) =
                    crate::cli_runtime::skills::ensure_cli_runtime_skill_invocation_eligible(
                        runtime_kind,
                        &runtime_config.display_name,
                        &resolved,
                    )
                {
                    if let Some(skill) = resolved
                        .iter()
                        .find(|skill| skill.definition.runtime.disable_model_invocation)
                    {
                        warn!(
                            event = "cli_runtime_skill_preflight",
                            runtime_id,
                            runtime_kind = ?runtime_kind,
                            skill_slug = skill.slug.as_str(),
                            source_kind = skill.definition.identity.source_kind.as_db_value(),
                            result = "failed",
                            failure_reason = crate::cli_runtime::skills::CLI_RUNTIME_CLAUDE_SKILL_NOT_MODEL_INVOCABLE,
                            elapsed_ms = preflight_started.elapsed().as_millis(),
                            "CLI runtime skill preflight rejected unsupported native invocation"
                        );
                    }
                    return Err(TurnStartFailure::internal(error.to_string())
                        .with_task_cause(pioneer_tasks::TaskStartCause::Refusal)
                        .with_task_reason(
                            pioneer_tasks::TaskStartReason::CapabilityProjectionInvalid,
                        ));
                }
                let resolved_skill_bindings =
                    crate::cli_runtime::skills::cli_runtime_turn_skill_bindings(&resolved);
                let receipt_path = self
                    .artifact_runtime_home
                    .join(pioneer_skills::EXTERNAL_RUNTIME_RECEIPT_FILE_NAME);
                let plans =
                    match crate::cli_runtime::skills::build_cli_runtime_owned_skill_install_plans(
                        self.crud_store.as_ref(),
                        workspace_id,
                        runtime_config,
                        runtime_kind,
                        &resolved,
                        &receipt_path,
                    )
                    .await
                    {
                        Ok(plans) => plans,
                        Err(error) => {
                            let failure_reason =
                                format!("failed to plan CLI runtime skills: {error:#}");
                            for skill in &resolved {
                                warn!(
                                    event = "cli_runtime_skill_preflight",
                                    runtime_id,
                                    runtime_kind = ?runtime_kind,
                                    skill_slug = skill.slug.as_str(),
                                    source_kind = skill.definition.identity.source_kind.as_db_value(),
                                    install_name = pioneer_skills::sanitize_name(
                                        &skill.definition.identity.name
                                    ),
                                    result = "failed",
                                    failure_reason = failure_reason.as_str(),
                                    elapsed_ms = preflight_started.elapsed().as_millis(),
                                    "CLI runtime skill preflight planning failed"
                                );
                            }
                            return Err(TurnStartFailure::internal_typed(
                                pioneer_tasks::TaskStartStage::CliAdmission,
                                error.context("failed to plan CLI runtime skills"),
                            )
                            .with_task_operation("plan_runtime_skills"));
                        }
                    };
                (plans, resolved_skill_bindings)
            };
            let plan = crate::cli_runtime::skills::CliRuntimeCombinedPreflightPlan {
                mcp_projection: combined_preflight_input.mcp_projection,
                skill_install_plans,
                skill_bindings: resolved_skill_bindings,
            };
            let mut codex_mcp_launch_projection = None;
            let mut claude_mcp_launch_projection = None;
            let mut opencode_mcp_launch_projection = None;
            let mut acp_mcp_launch_projection = None;
            if let Some(projection) = plan.mcp_projection.as_ref() {
                // Managed Claude always receives the reserved first-party
                // filesystem facade, even when the user selected no external
                // MCP server.  Codex keeps its provider-owned aggregate path
                // and therefore retains the old requested/selected gate.
                let has_mcp_projection = requested_mcp
                    || !projection.tools.is_empty()
                    || runtime_kind == CLIAgentRuntimeKind::Claude;
                if has_mcp_projection {
                    let proxy_url = self
                        .prepare_cli_runtime_proxy_url(workspace_id, runtime_id)
                        .await
                        .map_err(|error| {
                            TurnStartFailure::internal(format!(
                                "failed to load CLI runtime proxy configuration: {error:#}"
                            ))
                            .with_task_operation("load_preflight_proxy")
                        })?;
                    let readiness = self
                        .cli_runtime_mcp_readiness_for_instance(
                            runtime_config,
                            readiness_snapshot
                                .as_ref()
                                .and_then(|snapshot| snapshot.summary.version.as_deref()),
                            proxy_url.as_deref(),
                        )
                        .await;
                    let runtime_snapshot_current = self
                        .load_cli_runtime_instances()
                        .map_err(|error| {
                            TurnStartFailure::internal_typed(
                                pioneer_tasks::TaskStartStage::CliAdmission,
                                error.context("failed to revalidate CLI runtime configuration"),
                            )
                            .with_task_operation("revalidate_runtime_config")
                        })?
                        .iter()
                        .any(|current| current == runtime_config);
                    let evidence =
                        crate::cli_mcp_client_validation::CliMcpClientValidationEvidence {
                            target: cli_mcp_client_target(runtime_kind),
                            has_mcp_projection,
                            provider_claim_matches,
                            runtime_snapshot_current,
                            runtime_supports_mcp_tools: readiness.supported,
                            projection_workspace_matches: projection.workspace_id == workspace_id,
                            explicit_capabilities_resolved:
                                cli_mcp_projection_resolves_all_explicit_capabilities(
                                    &combined_preflight_input.capabilities,
                                    projection,
                                ),
                        };
                    if let Err(rejection) =
                        crate::cli_mcp_client_validation::validate_cli_mcp_client_request(evidence)
                    {
                        let audit = cli_launch::PendingAudit::Client(evidence);
                        if let Some(deferred) = deferred {
                            *deferred = Some(audit);
                        } else {
                            audit
                                .publish(
                                    &self.crud_store,
                                    workspace_id,
                                    params,
                                    runtime_id,
                                    runtime_kind,
                                )
                                .await;
                        }
                        let diagnostic = readiness.diagnostics.iter().find(|diagnostic| {
                            !readiness.supported
                                && diagnostic.code.starts_with("cli_runtime.mcp.")
                                && diagnostic.code != "cli_runtime.mcp.ready"
                        });
                        let code = diagnostic
                            .map(|diagnostic| diagnostic.code.as_str())
                            .unwrap_or_else(|| rejection.code.as_str());
                        warn!(
                            event = "combined_cli_preflight",
                            runtime_id,
                            runtime_kind = ?runtime_kind,
                            manifest_hash = projection.manifest_hash.as_str(),
                            diagnostic_code = code,
                            rejection_reason = ?rejection.reason,
                            "combined MCP and skill preflight rejected the client MCP claim"
                        );
                        return Err(TurnStartFailure::cli_mcp_rejection(rejection)
                            .with_task_operation("validate_mcp_readiness"));
                    }
                    if !readiness.supported {
                        let diagnostic = readiness
                            .diagnostics
                            .iter()
                            .find(|diagnostic| diagnostic.code.starts_with("cli_runtime.mcp."));
                        return Err(TurnStartFailure::unavailable(format!(
                            "{}: {}",
                            diagnostic
                                .map(|diagnostic| diagnostic.code.as_str())
                                .unwrap_or("cli_runtime.mcp.readiness_unavailable"),
                            diagnostic
                                .map(|diagnostic| diagnostic.message.as_str())
                                .unwrap_or("MCP tool readiness is not available")
                        ))
                        .with_task_operation("check_mcp_readiness"));
                    }
                    if runtime_kind == CLIAgentRuntimeKind::Codex {
                        codex_mcp_launch_projection = Some(
                            crate::cli_runtime::codex_mcp::build_codex_mcp_session_launch_projection(
                                projection.clone(),
                                readiness.contract_fingerprint,
                            )
                            .map_err(|error| {
                                TurnStartFailure::internal(format!(
                                    "failed to prepare Codex MCP schema projection: {error}"
                                )).with_task_operation("project_codex_mcp")
                            })?,
                        );
                    } else if runtime_kind == CLIAgentRuntimeKind::Claude {
                        claude_mcp_launch_projection = Some(
                            crate::cli_runtime::claude_mcp::build_claude_mcp_session_launch_projection(
                                projection.clone(),
                                readiness.contract_fingerprint,
                            )
                            .map_err(|error| {
                                TurnStartFailure::internal(format!(
                                    "failed to prepare Claude MCP schema projection: {error}"
                                )).with_task_operation("project_claude_mcp")
                            })?,
                        );
                    } else if runtime_kind == CLIAgentRuntimeKind::Acp
                        && !projection.tools.is_empty()
                    {
                        acp_mcp_launch_projection = Some(
                            crate::cli_runtime::acp_mcp::AcpMcpProjection::new(
                                projection.clone(),
                                readiness.contract_fingerprint,
                                crate::cli_runtime::acp_provider::mcp_tool_prefix(runtime_config)
                                    .map_err(|e| {
                                    TurnStartFailure::internal(e.to_string())
                                        .with_task_operation("resolve_acp_mcp_prefix")
                                })?,
                            )
                            .map_err(|error| {
                                TurnStartFailure::internal(format!(
                                    "failed to prepare ACP MCP projection: {error}"
                                ))
                                .with_task_operation("project_acp_mcp")
                            })?,
                        );
                    } else if runtime_kind == CLIAgentRuntimeKind::OpenCode {
                        opencode_mcp_launch_projection = Some(
                            crate::cli_runtime::opencode_mcp::build_opencode_mcp_session_launch_projection(
                                projection.clone(),
                                readiness.contract_fingerprint,
                            )
                            .map_err(|error| {
                                TurnStartFailure::internal(format!(
                                    "failed to prepare OpenCode MCP schema projection: {error}"
                                )).with_task_operation("project_opencode_mcp")
                            })?,
                        );
                    }
                }
            }
            if !self
                .load_cli_runtime_instances()
                .map_err(|error| {
                    TurnStartFailure::internal_typed(
                        pioneer_tasks::TaskStartStage::CliAdmission,
                        error.context("failed to revalidate CLI runtime configuration"),
                    )
                    .with_task_operation("revalidate_runtime_config")
                })?
                .iter()
                .any(|current| current == runtime_config)
            {
                return Err(TurnStartFailure::invalid_input(
                    "CLI runtime configuration changed during preparation; submit again",
                )
                .with_task_cause(pioneer_tasks::TaskStartCause::Refusal)
                .with_task_reason(pioneer_tasks::TaskStartReason::RuntimeNotReady)
                .with_task_operation("runtime_config_changed"));
            }
            Ok(PreparedCliRuntimeCombinedPreflight {
                plan,
                codex_mcp_launch_projection,
                claude_mcp_launch_projection,
                opencode_mcp_launch_projection,
                acp_mcp_launch_projection,
                max_input_tokens,
            })
        }))
    }

    pub(super) fn turn_start_cli_runtime<'a>(
        &'a self,
        connection_id: ConnectionId,
        request_id: RequestId,
        request_actor: pioneer_protocol::PersistedActorRef,
        mut params: TurnStartParams,
        runtime_id: String,
        runtime_kind: CLIAgentRuntimeKind,
        mut execution_authority: TurnExecutionAuthority,
        mut success_response: TurnStartSuccessResponse,
    ) -> MessageFuture<'a, ()> {
        message_future(scope_current_stage(Stage::CliPrepare, async move {
            // A hidden Task CLI turn is still authored by the admitted agent.
            // The transport request itself is System-owned, so prefer the
            // immutable author snapshot carried by the Task response before
            // resolving any conversation metadata or persisted turn author.
            let request_actor = success_response
                .task_agent_author()
                .map(|author| author.actor)
                .unwrap_or(request_actor);
            let admission_entry_point = match &success_response {
                TurnStartSuccessResponse::TurnStart => {
                    crate::authorization::ExecutionAdmissionEntryPoint::CliRuntime
                }
                TurnStartSuccessResponse::VoiceSessionFinalizeAccepted { .. } => {
                    crate::authorization::ExecutionAdmissionEntryPoint::VoiceTurn
                }
                TurnStartSuccessResponse::Task { .. } => {
                    crate::authorization::ExecutionAdmissionEntryPoint::Task
                }
                TurnStartSuccessResponse::DurableAgent { .. } => {
                    crate::authorization::ExecutionAdmissionEntryPoint::AgentTurnStart
                }
            };
            let response_turn_id = params.turn_id.clone();
            pioneer_observability::turn_startup::set_runtime(
                &response_turn_id,
                startup_runtime(runtime_kind),
            );
            let response_thread_id = params.thread_id.clone();
            let submitted_model_provider = params.model_provider.clone();
            // Persist only the operation identifier, never a formatted CLI diagnostic.
            macro_rules! send_turn_start_failure {
                ($operation:ident, $message:expr $(, $reason:expr)?) => {{
                    pioneer_observability::turn_startup::failure_operation(&response_turn_id, stringify!($operation));
                    let failure: TurnStartFailure = ($message).into();
                    let failure = failure.with_task_operation(stringify!($operation));
                    $(let failure = if success_response.is_task() {
                        failure.with_task_reason($reason)
                    } else {
                        failure
                    };)?
                    self.send_turn_start_failure(
                        connection_id,
                        request_id.clone(),
                        &success_response,
                        response_thread_id.as_str(),
                        response_turn_id.as_str(),
                        failure,
                    )
                    .await;
                }};
            }

            if params.mode.is_some_and(|mode| mode.is_tool_free()) {
                send_turn_start_failure!(
                    ask_requires_isolation,
                    TurnStartFailure::policy_denied("This mode cannot use an agent CLI session")
                );
                return;
            }

            if matches!(
                &success_response,
                TurnStartSuccessResponse::DurableAgent {
                    admitted_outcome: None,
                    ..
                }
            ) {
                send_turn_start_failure!(
                    missing_admitted_outcome,
                    TurnStartFailure::internal(
                        "committed Agent CLI preparation requires its admitted outcome",
                    )
                );
                return;
            }
            let already_materialized = matches!(
                &success_response,
                TurnStartSuccessResponse::Task {
                    admitted_outcome: Some(_),
                    ..
                } | TurnStartSuccessResponse::DurableAgent { .. }
            );

            let authority_matches_response = matches!(
                (&success_response, &execution_authority),
                (
                    TurnStartSuccessResponse::Task { .. },
                    TurnExecutionAuthority::Durable { .. }
                ) | (
                    TurnStartSuccessResponse::DurableAgent { .. },
                    TurnExecutionAuthority::Durable { .. }
                ) | (
                    TurnStartSuccessResponse::TurnStart
                        | TurnStartSuccessResponse::VoiceSessionFinalizeAccepted { .. },
                    TurnExecutionAuthority::Fresh(_)
                )
            );
            if !authority_matches_response {
                send_turn_start_failure!(
                    check_execution_authority,
                    TurnStartFailure::internal(
                        "CLI runtime response and execution authority variants differ",
                    )
                );
                return;
            }

            let Some(runtime_config) = self
                .validate_cli_runtime_turn_start_backend(
                    connection_id,
                    request_id.clone(),
                    runtime_id.as_str(),
                    runtime_kind,
                    &success_response,
                    response_thread_id.as_str(),
                    response_turn_id.as_str(),
                )
                .await
            else {
                return;
            };
            params.model_provider = Some(cli_runtime_provider_key(runtime_id.as_str()));
            let cli_prepare_deadline = tokio::time::Instant::now()
                + std::time::Duration::from_millis(runtime_config.request_timeout_ms);

            // Keep backend discovery, admission/preflight, and durable launch in
            // separate heap-backed futures. Combining this entire lifecycle in one
            // async state machine creates a poll frame large enough to exhaust a
            // standard Tokio worker stack before ordinary callees can run.
            let linked_continuation = matches!(&execution_authority,
                TurnExecutionAuthority::Durable { context, .. } if context.linked_foreground().is_some());
            let admission_phase = message_future(scope_current_stage(Stage::CliAdmission, async {

            let Some(thread) = self
                .thread_manager
                .thread_get(params.thread_id.trim())
                .await
            else {
                send_turn_start_failure!(thread_not_loaded, format!(
                    "thread `{}` is not loaded",
                    params.thread_id.trim()
                ));
                return None;
            };
            if matches!(&execution_authority, TurnExecutionAuthority::Durable { .. })
                && !params.capabilities.iter().any(|cap| matches!(cap.kind, pioneer_protocol::TurnCapabilityKind::Plugin { .. } | pioneer_protocol::TurnCapabilityKind::App { .. })) {
                match self.crud_store.get_plugin_selection(params.turn_id.as_str()).await {
                    Ok(Some(snapshot)) => match self.plugin_presentation_from_selection(&thread.workspace_id, &snapshot, &params.capabilities).await {
                        Ok(presentation) => params.capabilities = presentation,
                        Err(error) => { send_turn_start_failure!(project_plugin_selection, format!("durable plugin selection unavailable: {error:#}")); return None; }
                    },
                    Ok(None) => {},
                    Err(error) => { send_turn_start_failure!(load_plugin_selection, format!("durable plugin selection unavailable: {error:#}")); return None; }
                }
            }
            // Durable launches already carry the admitted package parents and exact
            // leaf ceiling. Only a fresh turn may pick up new implicit installations.
            let normalized = match &execution_authority {
                TurnExecutionAuthority::Fresh(_) => self
                    .normalize_turn_skill_capabilities(&thread.workspace_id, &params.capabilities)
                    .await,
                TurnExecutionAuthority::Durable { .. } => self
                    .normalize_selected_turn_capabilities(&thread.workspace_id, &params.capabilities)
                    .await,
            };
            let mut normalized_capabilities = match normalized {
                Ok(normalized) => normalized,
                Err(message) => {
                    send_turn_start_failure!(normalize_skills, message);
                    return None;
                }
            };
            if normalized_capabilities.plugin_selection.is_some()
                && let TurnExecutionAuthority::Durable { context, .. } = &execution_authority {
                normalized_capabilities.execution.retain(|cap| {
                    if !normalized_capabilities.plugin_capability_ids.contains(&cap.id) { return true; }
                    match &cap.kind {
                        pioneer_protocol::TurnCapabilityKind::Skill { skill_id, .. } => context.granted_skill_ids().contains(&skill_id.to_string()),
                        pioneer_protocol::TurnCapabilityKind::McpServer { .. } => context.granted_mcp_server_capability_ids().contains(&cap.id),
                        _ => false,
                    }
                });
            }
            if matches!(
                &execution_authority,
                TurnExecutionAuthority::Fresh(admission)
                    if admission.uses_scoped_collaboration_policy()
            )
                && let Err(message) = self
                    .enforce_scoped_skill_capability_projection(
                        thread.workspace_id.as_str(),
                        normalized_capabilities.execution.as_slice(),
                    )
                    .await
            {
                send_turn_start_failure!(enforce_skill_projection, message);
                return None;
            }
            let plugin_selection = normalized_capabilities.plugin_selection;
            let mut ingress_job = self.turn_preparation.take_target(
                &thread.workspace_id, &thread.id, &params.turn_id,
            );
            // Plugin mutation gates use try_lock. Transfer the exact frozen
            // parent guards before attempting normal admission to avoid
            // competing with our own speculative job.
            let mut early = if plugin_selection.is_some() {
                cli_launch::finish_agent_preparation(ingress_job.take()).await
            } else { None };
            let plugin_launch_guards = if let Some(snapshot) = &plugin_selection {
                if let Some(guards) = early.as_mut().and_then(|p| p.take_plugin_guards(&thread.workspace_id, snapshot)) {
                    guards
                } else {
                    drop(early.take());
                    let admission = match &execution_authority {
                        TurnExecutionAuthority::Fresh(_) => super::packages::PluginAdmission::Immediate,
                        TurnExecutionAuthority::Durable { .. } => super::packages::PluginAdmission::Task,
                    };
                    match super::packages::lock_plugin_selection(
                        self.crud_store.as_ref(), &self.plugin_mutation_locks, &thread.workspace_id, snapshot, admission,
                    ).await {
                        Ok(guards) => guards,
                        Err(error) => { send_turn_start_failure!(acquire_plugin_admission, format!("plugin admission changed; refresh selection: {error}")); return None; }
                    }
                }
            } else { Vec::new() };
            let normalized_presentation_capabilities = normalized_capabilities.presentation;
            let normalized_pack_names = normalized_capabilities.pack_names;
            params.capabilities = normalized_capabilities.execution;
            if matches!(&execution_authority, TurnExecutionAuthority::Durable { .. })
                && let Some(launch) = params.agent_launch.as_mut() {
                // A durable Task/Agent may already contain server-pinned plugin
                // grants. Re-project just this trusted portion idempotently;
                // fresh public launches retain the strict standalone check.
                launch.execution.skill_ids.retain(|id| !normalized_capabilities.plugin_capability_ids.contains(&pioneer_protocol::skill_capability_key(id)));
                launch.execution.mcp_server_ids.retain(|id| !normalized_capabilities.plugin_capability_ids.contains(id));
            }
            if let Err(failure) = project_plugin_root_launch(&mut params, &normalized_capabilities.plugin_capability_ids) {
                send_turn_start_failure!(project_plugin_launch, failure);
                return None;
            }
            if let Err(failure) = validate_root_agent_launch_capabilities(&params) {
                send_turn_start_failure!(validate_launch_capabilities, failure);
                return None;
            }

            // Validate the semantic catalog projection before any provider-specific
            // preflight. This keeps malformed/missing capabilities in the typed
            // InvalidInput lane while storage/catalog failures remain Unavailable.
            if let Err(failure) = self
                .validate_turn_skill_capabilities(
                    thread.workspace_id.as_str(),
                    params.capabilities.as_slice(),
                )
                .await
            {
                send_turn_start_failure!(validate_skills, failure);
                return None;
            }

            let capability_partition =
                match crate::cli_runtime::skills::partition_cli_runtime_capabilities(
                    &params.capabilities,
                ) {
                    Ok(partition) => partition,
                    Err(message) => {
                        send_turn_start_failure!(partition_capabilities, message);
                        return None;
                    }
                };
            let requested_mcp = capability_partition.has_mcp();
            let provider_claim_matches = submitted_model_provider
                .as_deref()
                .map(str::trim)
                .filter(|provider| !provider.is_empty())
                .is_none_or(|provider| provider == cli_runtime_provider_key(runtime_id.as_str()));
            if let Err(rejection) =
                crate::cli_mcp_client_validation::validate_cli_mcp_client_request_durably(
                    &self.crud_store,
                    crate::cli_mcp_client_validation::CliMcpClientValidationAuditContext {
                        workspace_id: None,
                        thread_id: params.thread_id.as_str(),
                        turn_id: params.turn_id.as_str(),
                        runtime_id: runtime_id.as_str(),
                    },
                    crate::cli_mcp_client_validation::CliMcpClientValidationEvidence {
                        target: cli_mcp_client_target(runtime_kind),
                        has_mcp_projection: requested_mcp,
                        provider_claim_matches,
                        runtime_snapshot_current: true,
                        runtime_supports_mcp_tools: true,
                        projection_workspace_matches: true,
                        explicit_capabilities_resolved: true,
                    },
                )
                .await
            {
                send_turn_start_failure!(validate_mcp_client, TurnStartFailure::cli_mcp_rejection(rejection));
                return None;
            }
            if let Some(input_kind) = params
                .input
                .iter()
                .find_map(cli_runtime_forbidden_input_kind)
            {
                send_turn_start_failure!(unsupported_input, format!(
                    "CLI runtime providers only support text and attachment inputs; `{input_kind}` input is not supported"
                ));
                return None;
            }

            let Some(manager) = self.cli_runtime_manager.clone() else {
                send_turn_start_failure!(runtime_manager_unavailable,
                    "CLI runtime manager is not available for turn start".to_owned()
                );
                return None;
            };
            let continuation_thread_id = success_response
                .continuation_thread_id(thread.id.as_str())
                .to_owned();
            let session_key = match crate::cli_runtime::manager::CLIAgentRuntimeSessionKey::new(
                thread.workspace_id.as_str(),
                runtime_id.as_str(),
                continuation_thread_id.as_str(),
            ) {
                Ok(session_key) => session_key,
                Err(error) => {
                    send_turn_start_failure!(build_session_key, format!("invalid CLI runtime session key: {error:#}"));
                    return None;
                }
            };
            let session_turn_mutex = self.cli_runtime_session_turn_mutex(&session_key).await;
            let session_turn_lease = { let _startup_part = pioneer_observability::turn_startup::stage(&response_turn_id, pioneer_observability::turn_startup::Stage::CliSessionWait); if success_response.is_task() {
                let lock = session_turn_mutex.lock_owned();
                tokio::pin!(lock);
                let mut heartbeat = tokio::time::interval(std::time::Duration::from_secs(5));
                loop {
                    tokio::select! {
                        lease = &mut lock => break lease,
                        _ = heartbeat.tick() => {
                            let Some((task_run_id, execution_id)) =
                                success_response.task_queue_identity()
                            else {
                                unreachable!("task response must have a queue identity");
                            };
                            match self
                                .keep_task_cli_runtime_queue_alive(task_run_id, execution_id)
                                .await
                            {
                                Ok(true) => {}
                                Ok(false) => {
                                    self.report_cli_admission_wait_owner(&session_key, &response_turn_id).await;
                                    send_turn_start_failure!(run_ended_waiting_for_lease,
                                        "task run ended while waiting for its CLI runtime continuation"
                                            .to_owned()
                                    );
                                    return None;
                                }
                                Err(error) => {
                                    send_turn_start_failure!(renew_lease_wait, format!(
                                        "failed to maintain queued task CLI runtime execution: {error:#}"
                                    ));
                                    return None;
                                }
                            }
                        }
                    }
                }
            } else {
                match session_turn_mutex.try_lock_owned() {
                    Ok(lease) => lease,
                    Err(_) => {
                        send_turn_start_failure!(continuation_busy, format!(
                            "CLI runtime continuation `{}` already has an active turn",
                            session_key.thread_id
                        ));
                        return None;
                    }
                }
            } };
            let mut blocker_poll_count = 0_u32;
            loop {
                match self
                    .cli_runtime_turn_start_blocker_for_thread(&session_key)
                    .await
                {
                    Ok(Some(_)) if success_response.is_task() => {
                        blocker_poll_count = blocker_poll_count.saturating_add(1);
                        if blocker_poll_count.is_multiple_of(50) {
                            let Some((task_run_id, execution_id)) =
                                success_response.task_queue_identity()
                            else {
                                unreachable!("task response must have a queue identity");
                            };
                            match self
                                .keep_task_cli_runtime_queue_alive(task_run_id, execution_id)
                                .await
                            {
                                Ok(true) => {}
                                Ok(false) => {
                                    self.report_cli_admission_wait_owner(&session_key, &response_turn_id).await;
                                    send_turn_start_failure!(run_ended_waiting_for_turn,
                                        "task run ended while waiting for its CLI runtime continuation"
                                            .to_owned()
                                    );
                                    return None;
                                }
                                Err(error) => {
                                    send_turn_start_failure!(renew_turn_wait, format!(
                                        "failed to maintain queued task CLI runtime execution: {error:#}"
                                    ));
                                    return None;
                                }
                            }
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    }
                    Ok(Some(message)) => {
                        send_turn_start_failure!(active_turn_blocker, message);
                        return None;
                    }
                    Ok(None) => break,
                    Err(error) => {
                        send_turn_start_failure!(check_active_turns, format!(
                            "failed to check active CLI runtime turns: {error:#}"
                        ));
                        return None;
                    }
                }
            }
            if let Some((task_run_id, execution_id)) = success_response.task_queue_identity() {
                match self
                    .keep_task_cli_runtime_queue_alive(task_run_id, execution_id)
                    .await
                {
                    Ok(true) => {}
                    Ok(false) => {
                        send_turn_start_failure!(run_ended_before_start,
                            "task run ended before its CLI runtime turn started".to_owned()
                        );
                        return None;
                    }
                    Err(error) => {
                        send_turn_start_failure!(validate_task_execution, format!(
                            "failed to validate task CLI runtime execution: {error:#}"
                        ));
                        return None;
                    }
                }
            }
            #[cfg(test)]
            self.completed_history_preparation_barrier.wait_if_armed(
                "__cli_before_transition__", &self.cli_history_shutdown,
            ).await;
            let transition_mutex = self.cli_runtime_session_transition_mutex(&session_key).await;
            let _transition = scope_current_stage(Stage::CliTransitionWait, transition_mutex.lock()).await;
            // Session ownership serializes both provider use and continuity
            // decisions. Re-read the durable binding and persisted thread head
            // after waiting: an in-memory Thread snapshot can be empty after a
            // cold seed or stale after another owner completed while we waited.
            let fresh_revision_execution = if success_response.is_task() {
                match self.crud_store.get_task_run_turn_by_turn(&thread.id, &response_turn_id).await {
                    Ok(link) => link.as_ref().is_some_and(pioneer_protocol::TaskRunTurn::is_retried_revision_execution),
                    Err(error) => {
                        send_turn_start_failure!(identify_task_revision, format!("failed to identify CLI Task revision execution: {error:#}"));
                        return None;
                    }
                }
            } else { false };
            let mut persisted_context_binding = if fresh_revision_execution {
                None
            } else {
                match self
                    .crud_store
                    .get_cli_runtime_thread_binding(continuation_thread_id.as_str())
                    .await
                {
                    Ok(binding) => binding,
                    Err(error) => {
                        send_turn_start_failure!(inspect_continuity, format!(
                            "failed to inspect CLI runtime context continuity: {error:#}"
                        ));
                        return None;
                    }
                }
            };
            if let Some(pending) = persisted_context_binding.as_ref()
                && pending.status == "fork_pending"
            {
                let recovered: anyhow::Result<Option<pioneer_crud::CliRuntimeThreadBindingRecord>> = async {
                    anyhow::ensure!(pending.runtime_id == runtime_id
                        && pending.runtime_kind == cli_runtime_protocol_kind_label(runtime_kind)
                        && pending.workspace_id == thread.workspace_id,
                        "pending CLI fork belongs to a different runtime or workspace");
                    let intent = crate::cli_runtime::thread_binding::pending_codex_fork_intent(pending)?
                        .context("pending Codex fork has no recoverable marker")?;
                    let source = self.crud_store.get_cli_runtime_turn_binding_control(intent.source_turn_id.as_str()).await?
                        .context("pending Codex fork source turn is missing")?;
                    anyhow::ensure!(source.status == "completed"
                        && source.native_thread_id == pending.native_thread_id
                        && source.native_turn_id.as_deref() == Some(intent.boundary_turn_id.as_str())
                        && source.native_thread_id == pending.native_root_thread_id.as_deref().unwrap_or_default()
                        && source.thread_id == pending.thread_id
                        && source.continuation_thread_id != source.thread_id,
                        "pending Codex fork source or boundary changed");
                    // Closing the old management process is the fence after an
                    // RPC timeout: it can no longer commit a late fork while
                    // the fresh process enumerates durable provider threads.
                    manager.close_session(&session_key).await?;
                    let proxy_url = self.cli_runtime_proxy_url(thread.workspace_id.as_str(), runtime_id.as_str()).await;
                    let management = manager.existing_or_start_management(
                        session_key.clone(),
                        crate::cli_runtime::continuation::CliSessionLaunchSpec::management(crate::cli_runtime::manager::CLIAgentRuntimeSessionStartOptions {
                            cwd: Some(std::path::PathBuf::from(source.cwd.as_deref()
                                .context("Codex fork source has no authorized working directory")?)),
                            env: crate::cli_runtime::config::proxy_env(proxy_url.as_deref()),
                            ..Default::default()
                        }, runtime_kind, source.native_thread_id.clone())?,
                    ).await?;
                    let found = management.session().find_marked_fork(
                        pending.native_thread_id.as_str(),
                        intent.boundary_turn_id.as_str(),
                        intent.marker.as_str(),
                    ).await?;
                    if let Some(fork) = found {
                        anyhow::ensure!(fork.native_thread_id != pending.native_thread_id,
                            "reconciled Codex fork returned its source thread");
                        let cursor = crate::cli_runtime::thread_binding::confirmed_codex_fork_cursor(
                            pending, fork.native_thread_id.as_str(),
                        )?;
                        return self.crud_store.confirm_marked_cli_fork_intent(
                            pending, fork.native_thread_id.as_str(),
                            fork.native_cwd.or_else(|| pending.native_cwd.clone()),
                            fork.native_model.or_else(|| pending.native_model.clone()),
                            cursor, chrono::Utc::now().fixed_offset(),
                        ).await.map(Some);
                    }
                    anyhow::ensure!(self.crud_store.discard_rejected_cli_fork_intent(
                        pending.thread_id.as_str(), pending.runtime_id.as_str(),
                        pending.native_thread_id.as_str(), pending.resume_cursor_json.as_str(),
                    ).await?, "pending Codex fork changed during reconciliation");
                    Ok(None)
                }.await;
                match recovered {
                    Ok(binding) => persisted_context_binding = binding,
                    Err(error) => {
                        send_turn_start_failure!(reconcile_codex_fork, format!("failed to reconcile pending Codex fork: {error:#}"));
                        return None;
                    }
                }
            }
            // A Composer Task answers the already admitted parent input from
            // its service child. By this point the parent's Composer Turn and
            // TaskRun occurrence are durable, but neither is a *prior*
            // conversation turn. Compare the provider frontier with the head
            // immediately before that launch. Reject any intervening parent
            // work rather than silently resuming past a Native answer.
            let composer_launch_id = if continuation_thread_id != thread.id {
                match success_response.task_queue_identity() {
                    Some((run_id, _)) => {
                        let run = match self.crud_store.get_task_run(run_id).await {
                            Ok(Some(run)) => run,
                            Ok(None) => {
                                send_turn_start_failure!(composer_run_missing, "Composer TaskRun is missing".to_owned());
                                return None;
                            }
                            Err(error) => {
                                send_turn_start_failure!(load_composer_run, format!("failed to load Composer TaskRun: {error:#}"));
                                return None;
                            }
                        };
                        match self.crud_store.get_task_record(run.task_id.as_str()).await {
                            Ok(Some(task)) => task.metadata.as_ref()
                                .and_then(|metadata| metadata.composer_work.as_ref())
                                .map(|work| (work.launch.turn_id.clone(), run_id.to_owned())),
                            Ok(None) => {
                                send_turn_start_failure!(composer_task_missing, "Composer Task is missing".to_owned());
                                return None;
                            }
                            Err(error) => {
                                send_turn_start_failure!(load_composer_task, format!("failed to load Composer Task: {error:#}"));
                                return None;
                            }
                        }
                    }
                    None => None,
                }
            } else {
                None
            };
            // An early-materialized independent child must not treat its own
            // queued input as already delivered conversation history.
            let latest_parent_turn = if already_materialized && continuation_thread_id == thread.id {
                self.crud_store.turn_before_launch_and_intervening_by_creation_order(
                    continuation_thread_id.as_str(), &response_turn_id, &response_turn_id,
                ).await.and_then(|position| match position {
                    Some((previous, false)) => Ok(previous),
                    _ => anyhow::bail!("queued child conversation changed before CLI preparation"),
                })
            } else {
                self.crud_store.latest_turn_id_by_creation_order(continuation_thread_id.as_str()).await
            };
            let latest_parent_turn_id = match latest_parent_turn {
                Ok(id) => id,
                Err(error) => {
                    send_turn_start_failure!(order_continuation_turns, format!("failed to order CLI continuation turns: {error:#}"));
                    return None;
                }
            };
            let previous_parent_id = if let Some((launch_id, run_id)) = composer_launch_id.as_ref() {
                match self.crud_store.turn_before_launch_and_intervening_by_creation_order(
                    continuation_thread_id.as_str(), launch_id, run_id,
                ).await {
                    Ok(Some((previous, false))) => previous,
                    Ok(Some((_, true))) => {
                        send_turn_start_failure!(composer_parent_changed, "parent conversation changed after Composer launch".to_owned());
                        return None;
                    }
                    Ok(None) => {
                        send_turn_start_failure!(composer_launch_missing, "Composer launch is missing from parent history".to_owned());
                        return None;
                    }
                    Err(error) => {
                        send_turn_start_failure!(order_composer_continuation, format!("failed to order Composer continuation: {error:#}"));
                        return None;
                    }
                }
            } else { latest_parent_turn_id.clone() };
            let previous_parent_id = match crate::cli_runtime::thread_binding::previous_delivered_parent_turn(
                self.crud_store.as_ref(), continuation_thread_id.as_str(), previous_parent_id,
            ).await {
                Ok(previous) => previous,
                Err(error) => {
                    send_turn_start_failure!(resolve_undispatched_continuation, format!("failed to resolve CLI continuation before undispatched attempts: {error:#}"));
                    return None;
                }
            };
            let previous_parent_turn = match previous_parent_id.as_deref() {
                Some(id) => match self.crud_store.get_turn(continuation_thread_id.as_str(), id).await {
                    Ok(Some((_, turn))) => Some(turn),
                    Ok(None) => {
                        send_turn_start_failure!(continuation_turn_missing, "ordered CLI continuation turn is missing".to_owned());
                        return None;
                    }
                    Err(error) => {
                        send_turn_start_failure!(load_continuation_turn, format!("failed to load CLI continuation turn: {error:#}"));
                        return None;
                    }
                },
                None => None,
            };
            let previous_turn = previous_parent_turn
                .as_ref()
                .map(|turn| {
                    (
                        turn.id.as_str(),
                        turn.message_revision,
                        turn.message_deleted,
                    )
                });
            let mut previous_cli_turn_binding = match previous_turn {
                Some((turn_id, _, _)) => match self
                    .crud_store
                    .get_cli_runtime_turn_binding(turn_id)
                    .await
                {
                    Ok(binding) => binding,
                    Err(error) => {
                        send_turn_start_failure!(inspect_prior_turn, format!(
                            "failed to inspect prior CLI turn: {error:#}"
                        ));
                        return None;
                    }
                },
                None => None,
            };
            let mut previous_composer_source = false;
            if previous_cli_turn_binding.is_none()
                && let Some(parent_turn) = previous_parent_turn.as_ref()
                && parent_turn.turn_kind == pioneer_protocol::TurnKind::TaskRun
                && parent_turn.status == TurnStatus::Completed
                && let Some(run) = match self.crud_store.get_task_run(parent_turn.id.as_str()).await {
                    Ok(run) => run,
                    Err(error) => {
                        send_turn_start_failure!(inspect_composer_run, format!("failed to inspect previous Composer run: {error:#}"));
                        return None;
                    }
                }
            {
                let task = match self.crud_store.get_task_record(run.task_id.as_str()).await {
                    Ok(task) => task,
                    Err(error) => {
                        send_turn_start_failure!(inspect_composer_task, format!("failed to inspect previous Composer task: {error:#}"));
                        return None;
                    }
                };
                if task.as_ref().and_then(|task| task.metadata.as_ref())
                    .and_then(|metadata| metadata.composer_work.as_ref()).is_some()
                {
                    let anchor = match self.crud_store.get_task_run_child_anchor(run.id.as_str()).await {
                        Ok(anchor) => anchor,
                        Err(error) => {
                            send_turn_start_failure!(inspect_composer_answer, format!("failed to inspect previous Composer answer: {error:#}"));
                            return None;
                        }
                    };
                    if let Some(child_turn_id) = anchor.child_turn_id {
                        previous_cli_turn_binding = match self.crud_store
                            .get_cli_runtime_turn_binding(child_turn_id.as_str()).await {
                            Ok(binding) => binding,
                            Err(error) => {
                                send_turn_start_failure!(inspect_composer_cli_answer, format!("failed to inspect previous Composer CLI answer: {error:#}"));
                                return None;
                            }
                        };
                        previous_composer_source = previous_cli_turn_binding.as_ref().is_some_and(|source| {
                            source.continuation_thread_id == continuation_thread_id
                                && source.thread_id == anchor.child_thread_id.as_deref().unwrap_or_default()
                                && source.status == "completed"
                        });
                    }
                }
            }
            if let Some(binding) = persisted_context_binding.as_ref()
                && binding.status == "active"
            {
                let source = match crate::cli_runtime::thread_binding::prepared_child_fork_source(binding) {
                    Ok(source) => source,
                    Err(error) => {
                        send_turn_start_failure!(inspect_fork_boundary, format!("failed to inspect confirmed fork boundary: {error:#}"));
                        return None;
                    }
                };
                if let Some((source_turn_id, _)) = source
                {
                let source_exists = match self.crud_store.get_turn(continuation_thread_id.as_str(), source_turn_id.as_str()).await {
                    Ok(source) => source.is_some(),
                    Err(error) => {
                        send_turn_start_failure!(load_confirmed_fork_source, format!("failed to load confirmed fork source: {error:#}"));
                        return None;
                    }
                };
                if source_exists {
                // A confirmed fork can survive an error after Pioneer has
                // materialized a new child Turn but before provider start.
                // Only blocked CLI attempts with no provider turn may be
                // skipped. In particular, a completed Native turn must force
                // a fresh history bridge instead of reopening the old fork.
                let attempt_ids = match self.crud_store.turn_ids_after_by_creation_order(
                    continuation_thread_id.as_str(), source_turn_id.as_str(),
                ).await {
                    Ok(ids) => ids,
                    Err(error) => {
                        send_turn_start_failure!(inspect_fork_retry_order, format!("failed to inspect CLI fork retry order: {error:#}"));
                        return None;
                    }
                };
                let mut undelivered_cli_attempts = true;
                for attempt_id in &attempt_ids {
                    let Some((_, attempt)) = (match self.crud_store.get_turn(continuation_thread_id.as_str(), attempt_id.as_str()).await {
                        Ok(turn) => turn,
                        Err(error) => {
                            send_turn_start_failure!(load_prepared_fork_attempt, format!("failed to load prepared fork attempt: {error:#}"));
                            return None;
                        }
                    }) else {
                        undelivered_cli_attempts = false;
                        break;
                    };
                    if attempt.status != TurnStatus::Blocked {
                        undelivered_cli_attempts = false;
                        break;
                    }
                    let execution = match self.crud_store.get_turn_execution(attempt.id.as_str()).await {
                        Ok(execution) => execution,
                        Err(error) => {
                            send_turn_start_failure!(inspect_prepared_fork_retry, format!("failed to inspect prepared fork retry: {error:#}"));
                            return None;
                        }
                    };
                    let turn_binding = match self.crud_store.get_cli_runtime_turn_binding_control(attempt.id.as_str()).await {
                        Ok(binding) => binding,
                        Err(error) => {
                            send_turn_start_failure!(inspect_prepared_fork_attempt, format!("failed to inspect prepared fork attempt: {error:#}"));
                            return None;
                        }
                    };
                    if !execution.is_some_and(|execution| execution.executor_kind == pioneer_crud::TurnExecutorKind::CliRuntime)
                        || turn_binding.as_ref().is_some_and(|attempt_binding| {
                            attempt_binding.native_turn_id.is_some()
                                || attempt_binding.native_thread_id != binding.native_thread_id
                        })
                    {
                        undelivered_cli_attempts = false;
                        break;
                    }
                }
                if undelivered_cli_attempts {
                    previous_cli_turn_binding = match self.crud_store
                        .get_cli_runtime_turn_binding(source_turn_id.as_str()).await {
                        Ok(source) => source,
                        Err(error) => {
                            send_turn_start_failure!(recover_fork_source, format!("failed to recover confirmed fork source: {error:#}"));
                            return None;
                        }
                    };
                }
                }
                }
            }
            let failed_resume_basis = if previous_parent_turn.as_ref().is_some_and(|turn| {
                matches!(turn.status, TurnStatus::Blocked | TurnStatus::Failed | TurnStatus::Interrupted)
            })
                && let Some(binding) = persisted_context_binding.as_ref()
                && binding.runtime_id == runtime_id
                && binding.runtime_kind == cli_runtime_protocol_kind_label(runtime_kind)
            {
                match crate::cli_runtime::thread_binding::failed_context_basis_from_binding(
                    self.crud_store.as_ref(), binding, previous_turn,
                ).await {
                    Ok(basis) => basis,
                    Err(error) => {
                        send_turn_start_failure!(validate_prior_attempt, format!("failed to validate prior CLI attempt: {error:#}"));
                        return None;
                    }
                }
            } else { None };
            let failed_resume = failed_resume_basis.is_some();
            let modern_service_basis = if previous_composer_source
                && let Some(binding) = persisted_context_binding.as_ref()
                && binding.status == "active"
                && binding.runtime_id == runtime_id
                && binding.runtime_kind == cli_runtime_protocol_kind_label(runtime_kind)
            {
                match crate::cli_runtime::thread_binding::service_child_context_basis_from_binding(
                    self.crud_store.as_ref(), binding, previous_turn,
                ).await {
                    Ok(basis) => basis,
                    Err(error) => {
                        send_turn_start_failure!(validate_service_continuity, format!("failed to validate service child CLI continuity: {error:#}"));
                        return None;
                    }
                }
            } else { None };
            let modern_service_receipt = modern_service_basis.is_some();
            let modern_own_basis = if modern_service_receipt { None } else if let Some(binding) = persisted_context_binding.as_ref()
                && binding.status == "active"
                && binding.runtime_id == runtime_id
                && binding.runtime_kind == cli_runtime_protocol_kind_label(runtime_kind)
            {
                match crate::cli_runtime::thread_binding::current_context_basis_from_binding(
                    self.crud_store.as_ref(), binding, thread.workspace_id.as_str(),
                    continuation_thread_id.as_str(), previous_turn,
                ).await {
                    Ok(basis) => basis,
                    Err(error) => {
                        send_turn_start_failure!(validate_context_continuity, format!("failed to validate CLI runtime context continuity: {error:#}"));
                        return None;
                    }
                }
            } else { None };
            let current_receipt = modern_own_basis.is_some();
            let continuation_context_basis = if let Some(basis) = failed_resume_basis.or(modern_service_basis).or(modern_own_basis) {
                Some(basis)
            } else if let (Some(binding), Some(source)) = (
                persisted_context_binding.as_ref(), previous_cli_turn_binding.as_ref(),
            ) {
                if binding.runtime_id == runtime_id
                    && binding.runtime_kind == cli_runtime_protocol_kind_label(runtime_kind)
                    && binding.native_thread_id == source.native_thread_id
                    && source.continuation_thread_id == continuation_thread_id
                    && source.status == "completed"
                    && (previous_composer_source || source.thread_id == continuation_thread_id)
                {
                    match crate::cli_runtime::thread_binding::completed_context_basis_from_turn_binding(
                        self.crud_store.as_ref(), source,
                    ).await {
                        Ok(Some(basis)) => match crate::cli_runtime::thread_binding::completed_context_basis_is_current(
                            self.crud_store.as_ref(), thread.workspace_id.as_str(), &basis,
                        ).await {
                            Ok(true) => Some(basis),
                            Ok(false) => None,
                            Err(error) => {
                                send_turn_start_failure!(validate_legacy_context, format!("failed to validate legacy CLI context: {error:#}"));
                                return None;
                            }
                        },
                        Ok(None) => None,
                        Err(error) => {
                            send_turn_start_failure!(recover_legacy_context, format!("failed to recover legacy CLI context: {error:#}"));
                            return None;
                        }
                    }
                } else { None }
            } else { None };
            if persisted_context_binding.is_none()
                && previous_cli_turn_binding.is_none()
                && let Some((turn_id, _, _)) = previous_turn
            {
                let prior_execution = match self.crud_store.get_turn_execution(turn_id).await {
                    Ok(execution) => execution,
                    Err(error) => {
                        send_turn_start_failure!(inspect_prior_runtime, format!(
                            "failed to inspect prior runtime: {error:#}"
                        ));
                        return None;
                    }
                };
                if prior_execution.is_some_and(|execution| {
                    execution.executor_kind == pioneer_crud::TurnExecutorKind::CliRuntime
                }) && !previous_parent_turn.as_ref().is_some_and(|turn| {
                    matches!(turn.status, TurnStatus::Blocked | TurnStatus::Interrupted)
                }) {
                    // A completed CLI answer without its provider binding has
                    // no provable continuation. A terminal failed attempt has
                    // no accepted provider answer: bridge the accepted Pioneer
                    // history into a fresh session on the next start.
                    send_turn_start_failure!(provider_binding_missing,
                        "existing CLI conversation has no recoverable provider binding or fork boundary"
                            .to_owned()
                    );
                    return None;
                }
            }
            // Resolve all deterministic launch constraints before creating a
            // provider fork. A failed skill/MCP preflight must not strand a
            // durable but unused branch.
            let native_definitions = match self.cli_native_tool_definitions(&execution_authority, &params, params.mode.unwrap_or(thread.mode)).await {
                Ok(definitions) => definitions,
                Err(error) => {
                    send_turn_start_failure!(project_task_permissions, format!("failed to project native CLI task permissions: {error:#}"));
                    return None;
                }
            };
            let reuse = if provider_claim_matches {
                let ready = match early {
                    Some(prepared) => Some(prepared),
                    None => cli_launch::finish_agent_preparation(ingress_job).await,
                };
                ready.and_then(|prepared| prepared.accept(
                    &execution_authority, &runtime_config, &capability_partition, plugin_selection.as_ref(), &native_definitions,
                    params.model.as_deref().unwrap_or(&thread.model), &params.thread_id, &params.turn_id,
                ))
            } else { None };
            let (prepared, ingress, claude_proposal) = if let Some((prepared, starting, id, audit)) = reuse {
                if let Some(audit) = audit {
                    audit.publish(&self.crud_store, &thread.workspace_id, &params, &runtime_id, runtime_kind).await;
                }
                (prepared, starting, id)
            } else {
                let ready = self
                    .prepare_cli_runtime_combined_preflight(
                        &thread.workspace_id, &thread.model,
                        &params,
                        runtime_id.as_str(),
                        runtime_kind,
                        &runtime_config,
                        capability_partition,
                        native_definitions,
                        requested_mcp,
                        provider_claim_matches,
                        None,
                    )
                    .await;
                (ready, None, uuid::Uuid::new_v4())
            };
            let prepared = match prepared {
                Ok(prepared) => prepared,
                Err(message) => {
                    send_turn_start_failure!(prepare_mcp_and_skills, message);
                    return None;
                }
            };
            let PreparedCliRuntimeCombinedPreflight {
                plan: combined_preflight,
                codex_mcp_launch_projection,
                claude_mcp_launch_projection,
                opencode_mcp_launch_projection,
                acp_mcp_launch_projection,
                max_input_tokens,
            } = prepared;
            let mut forked_child = false;
            // A direct turn in a Composer child can refer to a completed
            // parent-owned session. Without a native fork, bootstrap the
            // child's accepted history instead of calling management RPCs.
            let fork_source_basis_current = if cli_launch::supports_child_fork(runtime_kind)
                && let Some(source) = previous_cli_turn_binding.as_ref()
                && source.thread_id == continuation_thread_id
                && source.continuation_thread_id != continuation_thread_id
                && source.runtime_id == runtime_id
                && source.runtime_kind == cli_runtime_protocol_kind_label(runtime_kind)
            {
                match crate::cli_runtime::thread_binding::completed_context_basis_from_turn_binding(
                    self.crud_store.as_ref(), source,
                ).await {
                    Ok(Some(basis)) => match crate::cli_runtime::thread_binding::completed_context_basis_is_current(
                        self.crud_store.as_ref(), thread.workspace_id.as_str(), &basis,
                    ).await {
                        Ok(current) => current,
                        Err(error) => {
                            send_turn_start_failure!(validate_fork_source, format!("failed to validate CLI fork source: {error:#}"));
                            return None;
                        }
                    },
                    Ok(None) => false,
                    Err(error) => {
                        send_turn_start_failure!(reconstruct_fork_source, format!("failed to reconstruct CLI fork source: {error:#}"));
                        return None;
                    }
                }
            } else { false };
            let claude_fork_boundary = if fork_source_basis_current
                && runtime_kind == CLIAgentRuntimeKind::Claude
            {
                match crate::cli_runtime::thread_binding::claude_assistant_record_boundary(
                    self.crud_store.as_ref(), previous_cli_turn_binding.as_ref().expect("checked fork source"),
                ).await {
                    Ok(boundary) => boundary,
                    Err(error) => {
                        send_turn_start_failure!(inspect_claude_fork, format!("failed to inspect Claude fork boundary: {error:#}"));
                        return None;
                    }
                }
            } else { None };
            let bounded_fork_available = fork_source_basis_current
                && (runtime_kind != CLIAgentRuntimeKind::Claude
                    || (claude_fork_boundary.is_some()
                        && previous_cli_turn_binding
                            .as_ref()
                            .is_some_and(|source| source.cwd.is_some())));
            if persisted_context_binding.is_none()
                && bounded_fork_available
                && matches!(
                    success_response,
                    TurnStartSuccessResponse::TurnStart
                        | TurnStartSuccessResponse::VoiceSessionFinalizeAccepted { .. }
                )
                && let Some(source) = previous_cli_turn_binding.as_ref()
                && source.thread_id == continuation_thread_id
                && source.continuation_thread_id != continuation_thread_id
                && source.runtime_id == runtime_id
                && source.runtime_kind == cli_runtime_protocol_kind_label(runtime_kind)
            {
                let fork_result: anyhow::Result<()> = scope_current_stage(Stage::CliFork, async {
                    let lineage = self
                        .crud_store
                        .get_task_thread_lineage(continuation_thread_id.as_str())
                        .await?
                        .context("CLI child has no durable parent lineage")?;
                    anyhow::ensure!(
                        lineage.parent_thread_id == source.continuation_thread_id,
                        "CLI child provider source does not match its durable parent"
                    );
                    anyhow::ensure!(
                        source.status == "completed"
                            && source.workspace_id == thread.workspace_id
                            && source.runtime_id == runtime_id
                            && source.runtime_kind == cli_runtime_protocol_kind_label(runtime_kind),
                        "CLI child source is not a completed turn in the selected provider"
                    );
                    let boundary = source.native_turn_id.as_deref().context(
                        "CLI child source has no durable provider turn boundary",
                    )?;
                    if runtime_kind == CLIAgentRuntimeKind::Claude {
                        let boundary_message_uuid = claude_fork_boundary
                            .context("Claude bounded fork has no verified transcript UUID")?;
                        let source_session_id = uuid::Uuid::parse_str(source.native_thread_id.as_str())
                            .context("Claude child source session ID is invalid")?;
                        let prepared = crate::cli_runtime::thread_binding::prepare_claude_provider_session(
                            self.crud_store.as_ref(),
                            crate::cli_runtime::thread_binding::ClaudeProviderSessionPrepareRequest {
                                proposed_id: uuid::Uuid::new_v4(),
                                workspace_id: thread.workspace_id.clone(),
                                thread_id: continuation_thread_id.clone(),
                                runtime_id: runtime_id.clone(),
                                cwd: source.cwd.clone().context("Claude fork source has no working directory")?,
                                model: Some(thread.model.clone()),
                                force_new: false,
                                fork: Some(crate::cli_runtime::thread_binding::ClaudeProviderForkSource {
                                    source_session_id,
                                    source_turn_id: source.turn_id.clone(),
                                    boundary_message_uuid,
                                }),
                                prepared_at: chrono::Utc::now().fixed_offset(),
                            },
                        ).await?;
                        anyhow::ensure!(matches!(prepared, crate::cli_runtime::continuation::CliProviderContinuation::ClaudeFork { .. }),
                            "Claude child fork preparation did not retain its source boundary");
                        return Ok(());
                    }
                    let proxy_url = self
                        .cli_runtime_proxy_url(thread.workspace_id.as_str(), runtime_id.as_str())
                        .await;
                    let management = manager
                        .existing_or_start_management(
                            session_key.clone(),
                            crate::cli_runtime::continuation::CliSessionLaunchSpec::management(crate::cli_runtime::manager::CLIAgentRuntimeSessionStartOptions {
                                cwd: Some(std::path::PathBuf::from(source.cwd.as_deref()
                                    .context("Codex fork source has no authorized working directory")?)),
                                env: crate::cli_runtime::config::proxy_env(proxy_url.as_deref()),
                                ..Default::default()
                            }, runtime_kind, source.native_thread_id.clone())?,
                        )
                        .await?;
                    let now = chrono::Utc::now().fixed_offset();
                    let fork_marker = format!("pioneer-cli-fork:{}", uuid::Uuid::new_v4());
                    // The pending row is a durable fence. If the process stops
                    // after the provider creates its fork but before we save
                    // its ID, a retry fails visibly instead of creating an
                    // unrelated second fork or starting an empty session.
                    let pending = pioneer_crud::NewCliRuntimeThreadBinding {
                        thread_id: continuation_thread_id.clone(),
                        workspace_id: thread.workspace_id.clone(),
                        runtime_id: runtime_id.clone(),
                        runtime_kind: cli_runtime_protocol_kind_label(runtime_kind).to_owned(),
                        native_thread_id: source.native_thread_id.clone(),
                        native_session_id: None,
                        native_root_thread_id: Some(source.native_thread_id.clone()),
                        native_cwd: source.cwd.clone(),
                        native_model: source.model.clone(),
                        resume_cursor_json: pioneer_crud::serialize_cli_runtime_json(
                            &serde_json::json!({
                                "forkSourceTurnId": source.turn_id,
                                "forkBoundaryTurnId": boundary,
                                "forkMarker": fork_marker,
                            }),
                        )?,
                        status: "fork_pending".to_owned(),
                        created_at: now,
                        updated_at: now,
                    };
                    anyhow::ensure!(self.crud_store
                        .insert_cli_fork_intent_if_absent(pending.clone())
                        .await?, "another CLI fork binding won the durable intent race");
                    let fork = match management
                        .session()
                        .fork_thread(crate::cli_runtime::manager::CLIAgentRuntimeThreadForkRequest {
                            source_logical_thread_id: source.continuation_thread_id.clone(),
                            native_thread_id: source.native_thread_id.clone(),
                            last_turn_id: Some(boundary.to_owned()),
                            thread_source: Some(fork_marker.clone()),
                        })
                        .await {
                        Ok(fork) => fork,
                        Err(error) => {
                            let proven_rejection = error.chain().any(|cause| {
                                cause.downcast_ref::<pioneer_cli_agent_runtime::codex::CodexJsonlRpcClientError>()
                                    .is_some_and(|rpc| rpc.proves_fork_not_created())
                            });
                            if proven_rejection {
                                anyhow::ensure!(
                                    self.crud_store.discard_rejected_cli_fork_intent(
                                        continuation_thread_id.as_str(),
                                        runtime_id.as_str(),
                                        source.native_thread_id.as_str(),
                                        pending.resume_cursor_json.as_str(),
                                    ).await?,
                                    "rejected CLI fork intent changed before cleanup"
                                );
                                anyhow::bail!("Codex rejected the bounded child fork before creating a branch: {error:#}");
                            }
                            anyhow::bail!("Codex fork outcome is unknown; the durable intent is preserved for verified resolution: {error:#}");
                        }
                    };
                    anyhow::ensure!(
                        fork.native_thread_id != source.native_thread_id,
                        "CLI fork returned the source provider conversation"
                    );
                    let durable_pending = self.crud_store
                        .get_cli_runtime_thread_binding(continuation_thread_id.as_str()).await?
                        .context("Codex fork intent vanished before commit")?;
                    anyhow::ensure!(durable_pending.resume_cursor_json == pending.resume_cursor_json,
                        "Codex fork intent changed before provider result commit");
                    self.crud_store.confirm_marked_cli_fork_intent(
                        &durable_pending,
                        fork.native_thread_id.as_str(),
                        fork.native_cwd.or(pending.native_cwd),
                        fork.native_model.or(pending.native_model),
                        crate::cli_runtime::thread_binding::confirmed_codex_fork_cursor(
                            &durable_pending, fork.native_thread_id.as_str(),
                        )?,
                        chrono::Utc::now().fixed_offset(),
                    ).await?;
                    Ok(())
                })
                .await;
                if let Err(error) = fork_result {
                    send_turn_start_failure!(prepare_child_fork, format!(
                        "failed to prepare bounded CLI child fork: {error:#}"
                    ));
                    return None;
                }
                forked_child = true;
            }
            let prepared_child_fork = bounded_fork_available && match (
                persisted_context_binding.as_ref(),
                previous_cli_turn_binding.as_ref(),
            ) {
                (Some(binding), Some(source)) => match async {
                    if runtime_kind == CLIAgentRuntimeKind::Claude {
                        crate::cli_runtime::thread_binding::binding_has_prepared_claude_fork(
                            self.crud_store.as_ref(), binding, source,
                        ).await
                    } else {
                        crate::cli_runtime::thread_binding::binding_has_prepared_child_fork(binding, source)
                    }
                }.await {
                    Ok(prepared) => prepared,
                    Err(error) => {
                        send_turn_start_failure!(inspect_prepared_fork, format!("failed to inspect prepared CLI fork: {error:#}"));
                        return None;
                    }
                },
                _ => false,
            };
            let (receipt_conflicts_with_head, receipt_covers_head) = match persisted_context_binding.as_ref() {
                Some(binding) => match crate::cli_runtime::thread_binding::provider_receipt_head_state(binding, previous_turn) {
                    Ok(state) => state,
                    Err(error) => {
                        send_turn_start_failure!(inspect_provider_receipt, format!(
                            "failed to inspect CLI provider receipt: {error:#}"
                        ));
                        return None;
                    }
                },
                None => (false, false),
            };
            let service_child_continuation = modern_service_receipt;
            let bootstrap_provider_context = match persisted_context_binding.as_ref() {
                _ if forked_child || prepared_child_fork => false,
                _ if service_child_continuation || failed_resume => false,
                Some(binding) if previous_composer_source
                    && continuation_context_basis.is_some()
                    && binding.status == "active" => false,
                Some(binding) if !receipt_conflicts_with_head && !receipt_covers_head
                    && binding.status == "active"
                    && binding.workspace_id == thread.workspace_id
                    && binding.thread_id == continuation_thread_id
                    && binding.runtime_id == runtime_id
                    && binding.runtime_kind == cli_runtime_protocol_kind_label(runtime_kind)
                    && previous_cli_turn_binding.as_ref().is_some_and(|source| {
                        source.status == "completed"
                            && source.native_thread_id == binding.native_thread_id
                            && source.native_turn_id.is_some()
                            && source.continuation_thread_id == continuation_thread_id
                    })
                    && continuation_context_basis.is_some() => false,
                Some(binding) if binding.runtime_id == runtime_id
                    && binding.runtime_kind == cli_runtime_protocol_kind_label(runtime_kind) => !current_receipt,
                Some(_) => true,
                None => true,
            };
            let acp_native_session = persisted_context_binding.as_ref()
                .filter(|binding| runtime_kind == CLIAgentRuntimeKind::Acp
                    && binding.status == "active" && binding.runtime_id == runtime_id
                    && binding.workspace_id == thread.workspace_id
                    && binding.thread_id == continuation_thread_id
                    && binding.runtime_kind == "acp")
                .map(|binding| binding.native_thread_id.clone());
            let fresh_acp_connection = runtime_kind == CLIAgentRuntimeKind::Acp
                && (acp_native_session.is_none() || acp_mcp_launch_projection.is_some()
                    || manager.existing_session(&session_key).await.is_none_or(|handle| !handle.session().is_usable()));
            // A linked child may have advanced on a different executor since
            // this CLI session last ran. Rebuild from its authorized owner.
            let bootstrap_provider_context = bootstrap_provider_context || fresh_revision_execution || fresh_acp_connection || linked_continuation;
            let continuation_context_basis = if fresh_revision_execution || fresh_acp_connection {
                None
            } else {
                continuation_context_basis
            };
            let continuation_head = match latest_parent_turn_id.as_deref() {
                Some(id) => match self.crud_store.get_turn(continuation_thread_id.as_str(), id).await {
                    Ok(Some((_, turn))) => Some(crate::cli_runtime::thread_binding::CliRuntimeDeliveredTurn {
                        turn_id: turn.id,
                        thread_id: None,
                        message_revision: turn.message_revision,
                        message_deleted: turn.message_deleted,
                    }),
                    Ok(None) => {
                        send_turn_start_failure!(continuation_head_missing, "ordered CLI continuation head is missing".to_owned());
                        return None;
                    }
                    Err(error) => {
                        send_turn_start_failure!(load_continuation_head, format!("failed to load CLI continuation head: {error:#}"));
                        return None;
                    }
                },
                None => None,
            };
            Some(CliRuntimeAdmissionPhase {
                ingress,
                claude_proposal,
                persisted_context_binding,
                acp_native_session,
                plugin_selection,
                plugin_launch_guards,
                thread,
                normalized_presentation_capabilities,
                normalized_pack_names,
                manager,
                continuation_thread_id,
                continuation_head,
                continuation_context_basis,
                bootstrap_provider_context,
                session_key,
                session_turn_lease,
                combined_preflight,
                codex_mcp_launch_projection,
                claude_mcp_launch_projection,
                opencode_mcp_launch_projection,
                acp_mcp_launch_projection,
                max_input_tokens,
            })
            }))
            .await;
            let Some(CliRuntimeAdmissionPhase {
                ingress,
                claude_proposal,
                persisted_context_binding,
                acp_native_session,
                plugin_selection,
                plugin_launch_guards,
                thread,
                normalized_presentation_capabilities,
                normalized_pack_names,
                manager,
                continuation_thread_id,
                continuation_head,
                continuation_context_basis,
                bootstrap_provider_context,
                session_key,
                session_turn_lease,
                mut combined_preflight,
                mut codex_mcp_launch_projection,
                mut claude_mcp_launch_projection,
                mut opencode_mcp_launch_projection,
                mut acp_mcp_launch_projection,
                max_input_tokens,
            }) = admission_phase
            else {
                return;
            };
            let started_phase = message_future(scope_current_stage(Stage::CliTurnPrepare, async {
            let proxy_url = match self
                .prepare_cli_runtime_proxy_url(thread.workspace_id.as_str(), runtime_id.as_str())
                .await
            {
                Ok(proxy_url) => proxy_url,
                Err(error) => {
                    send_turn_start_failure!(prepare_runtime_proxy, format!(
                        "failed to prepare CLI runtime proxy settings: {error:#}"
                    ));
                    return None;
                }
            };
            // Detached Task execution prepares its hidden child before that
            // child is materialized in the durable thread table. Validate
            // user artifacts against the already-authorized context root in
            // that narrow preparation window; ordinary CLI turns validate
            // against their own thread. Once materialized, internal child
            // threads resolve to the same authorization root through durable
            // lineage.
            let artifact_authorization_thread_id =
                success_response.context_thread_id(thread.id.as_str());
            if let Err(error) = self
                .validate_turn_artifact_user_inputs(
                    thread.workspace_id.as_str(),
                    artifact_authorization_thread_id,
                    params.input.as_slice(),
                )
                .await
            {
                send_turn_start_failure!(validate_artifact_input, format!(
                    "failed to validate CLI runtime artifact input: {error:#}"
                ));
                return None;
            }
            let resolved_artifacts = { let _startup_part = pioneer_observability::turn_startup::stage(&response_turn_id, pioneer_observability::turn_startup::Stage::Artifacts); match self
                .resolve_provider_artifact_inputs(
                    thread.workspace_id.as_str(),
                    params.input.as_slice(),
                )
                .await
            {
                Ok(resolved_artifacts) => resolved_artifacts,
                Err(error) => {
                    send_turn_start_failure!(materialize_artifact_input, format!(
                        "failed to materialize CLI runtime artifact input: {error:#}"
                    ));
                    return None;
                }
            } };
            let input_mapping = match match runtime_kind {
                CLIAgentRuntimeKind::Codex => {
                    crate::cli_runtime::input_mapping::map_codex_turn_input_from_pioneer(
                        params.input.as_slice(),
                        resolved_artifacts.as_slice(),
                    ).map_err(anyhow::Error::from)
                }
                CLIAgentRuntimeKind::Claude => {
                    crate::cli_runtime::input_mapping::map_claude_turn_input_from_pioneer(
                        params.input.as_slice(),
                        resolved_artifacts.as_slice(),
                    ).map_err(anyhow::Error::from)
                }
                CLIAgentRuntimeKind::Acp => {
                    crate::cli_runtime::input_mapping::map_acp_turn_input_from_pioneer(
                        params.input.as_slice(), resolved_artifacts.as_slice(),
                    )
                }
                CLIAgentRuntimeKind::OpenCode => {
                    crate::cli_runtime::input_mapping::map_opencode_turn_input_from_pioneer(
                        params.input.as_slice(),
                        resolved_artifacts.as_slice(),
                    ).map_err(anyhow::Error::from)
                }
            } {
                Ok(input_mapping) => input_mapping,
                Err(error) => {
                    send_turn_start_failure!(map_turn_input, format!("{error}"));
                    return None;
                }
            };
            let task_permission_selection =
                success_response.task_permission_profile().map(|profile| {
                    pioneer_protocol::TurnPermissionProfileSelection { mode: profile.mode }
                });
            if let Err(error) =
                super::message_turn::normalize_turn_collaboration_params(&mut params)
            {
                send_turn_start_failure!(validate_collaboration, format!("invalid Turn collaboration metadata: {error}"));
                return None;
            }
            let resolved_permission_profile = match &execution_authority {
                TurnExecutionAuthority::Fresh(admission)
                    if admission.uses_scoped_collaboration_policy() =>
                {
                    let requested = pioneer_protocol::resolve_turn_permission_profile(
                        params.permission_profile.as_ref(),
                    );
                    Some(admission.cap_permission_profile(&requested))
                }
                TurnExecutionAuthority::Fresh(_) | TurnExecutionAuthority::Durable { .. } => None,
            };
            if let Some(profile) = resolved_permission_profile.as_ref() {
                params.permission_profile =
                    Some(pioneer_protocol::TurnPermissionProfileSelection { mode: profile.mode });
            }
            let permission_adapter =
                crate::cli_runtime::permissions::adapt_cli_runtime_permissions_for_turn(
                    runtime_kind,
                    task_permission_selection
                        .as_ref()
                        .or(params.permission_profile.as_ref()),
                    params.cli_runtime_options.take(),
                );
            debug!(
                runtime_id = runtime_id.as_str(),
                runtime_kind = cli_runtime_protocol_kind_label(runtime_kind),
                pioneer_permission_mode = permission_adapter.output.profile.mode.as_str(),
                provider_permission_mode = permission_adapter.output.provider_mode_label.as_str(),
                mapping_quality = ?permission_adapter.output.mapping_quality,
                notes = ?permission_adapter.output.notes,
                "adapted Pioneer turn permission profile for CLI runtime"
            );
            params.cli_runtime_options = Some(permission_adapter.options.clone());
            let effective_approval_policy = permission_adapter.output.approval_policy.clone();
            let sandbox_policy_value: Option<JsonValue> = None;
            let provider_permissions_id: Option<String> = None;
            let requested_reasoning_effort = requested_reasoning_effort(&params);
            let cli_runtime_effort = cli_runtime_effort(&params);
            // Transition rule: CLI turns may carry the legacy runtime effort, the
            // top-level reasoning effort, or both when they agree. New clients use
            // the top-level field; the native runtime still receives one value.
            let effective_cli_runtime_effort = match effective_cli_runtime_effort(
                requested_reasoning_effort.as_deref(),
                cli_runtime_effort.as_deref(),
            ) {
                Ok(effort) => effort,
                Err(message) => {
                    send_turn_start_failure!(reconcile_reasoning_effort, message);
                    return None;
                }
            };
            let cli_runtime_personality = params
                .cli_runtime_options
                .as_ref()
                .and_then(|options| options.personality.clone());
            let cli_runtime_summary = params
                .cli_runtime_options
                .as_ref()
                .and_then(|options| options.summary.clone());

            let security_params = params.clone();
            #[cfg(test)]
            self.cli_runtime_skill_preflight_test_events
                .lock()
                .await
                .push("thread_manager_turn_start".to_owned());
            // Task admission already bound the author's immutable presentation.
            // A linked principal belongs to the source gateway's namespace.
            let author = match success_response.task_agent_author() {
                Some(snapshot) => Some(snapshot),
                None => match super::message_turn::resolve_turn_author_snapshot(
                    self.crud_store.as_ref(),
                    &request_actor,
                ).await {
                    Ok(author) => author,
                    Err(error) => {
                        send_turn_start_failure!(resolve_author, format!("failed to resolve Turn author: {error:#}"));
                        return None;
                    }
                },
            };
            let mentions = match super::message_turn::resolve_turn_collaboration_metadata(
                self.crud_store.as_ref(),
                &request_actor,
                &params,
            )
            .await
            {
                Ok(mentions) => mentions,
                Err(error) => {
                    send_turn_start_failure!(resolve_collaboration, format!(
                        "invalid Turn collaboration metadata: {error}"
                    ));
                    return None;
                }
            };
            let admitted_outcome = match &mut success_response {
                TurnStartSuccessResponse::Task { admitted_outcome, .. }
                | TurnStartSuccessResponse::DurableAgent { admitted_outcome, .. } => admitted_outcome.take(),
                _ => None,
            };
            let outcome_result = if let Some(outcome) = admitted_outcome {
                Ok(*outcome)
            } else if plugin_selection.is_some() {
                let mut public_envelope = params.clone();
                public_envelope.capabilities = normalized_presentation_capabilities.clone();
                if let (Some(profile), Some(agent_author)) = (success_response.task_permission_profile(), success_response.task_agent_author()) {
                    self.thread_manager.agent_turn_start_with_plugin_capabilities(public_envelope, params.capabilities.clone(), profile, agent_author, false).await
                } else {
                    self.thread_manager.turn_start_with_plugin_capabilities(
                        connection_id, public_envelope, params.capabilities.clone(), resolved_permission_profile.clone(), author, mentions,
                    ).await
                }
            } else if let Some(permission_profile) =
                success_response.task_permission_profile()
            {
                if let Some(agent_author) = success_response.task_agent_author() {
                    self.thread_manager
                        .agent_turn_start_with_permission_profile(
                            params,
                            permission_profile,
                            agent_author,
                        )
                        .await
                } else {
                    self.thread_manager
                        .system_turn_start_with_permission_profile(params, permission_profile)
                        .await
                }
            } else if let Some(permission_profile) = resolved_permission_profile {
                self.thread_manager
                    .turn_start_with_user_metadata_and_permission_profile(
                        connection_id,
                        params,
                        permission_profile,
                        author,
                        mentions,
                    )
                    .await
            } else {
                self.thread_manager
                    .turn_start_with_user_metadata(connection_id, params, author, mentions)
                    .await
            };
            let outcome = match outcome_result {
                Ok(outcome) => outcome,
                Err(error) => {
                    send_turn_start_failure!(start_runtime_turn, format!(
                        "failed to start CLI runtime turn: {error:#}"
                    ));
                    return None;
                }
            };
            if let Err(message) = self
                .validate_turn_skill_capabilities(
                    outcome.started_notification.workspace_id.as_str(),
                    outcome.materialization.capabilities.as_slice(),
                )
                .await
            {
                if !already_materialized {
                    self.thread_manager
                        .rollback_turn_start(outcome.rollback_context.clone())
                        .await;
                }
                send_turn_start_failure!(validate_materialized_skills, message);
                return None;
            }
            let user_message_capability_attachments =
                match super::agent_runtime::user_message_attachments_from_capabilities_and_bindings(
                    normalized_presentation_capabilities.as_slice(),
                    combined_preflight.skill_bindings.as_slice(),
                    &normalized_pack_names,
                ) {
                    Ok(attachments) => attachments,
                    Err(error) => {
                        if !already_materialized {
                            self.thread_manager
                                .rollback_turn_start(outcome.rollback_context.clone())
                                .await;
                        }
                        send_turn_start_failure!(snapshot_skill_presentation, format!(
                            "failed to snapshot selected skill presentation: {error:#}"
                        ));
                        return None;
                    }
                };
            let effective_cli_runtime_effort = match self
                .resolve_turn_reasoning_effort(
                    outcome.started_notification.workspace_id.as_str(),
                    ReasoningModelLookupBackend::CliRuntime {
                        runtime_id: runtime_id.as_str(),
                        runtime_kind,
                    },
                    outcome.materialization.thread.model.as_str(),
                    effective_cli_runtime_effort.as_deref(),
                )
                .await
            {
                Ok(effort) => effort,
                Err((reason, message)) => {
                    if !already_materialized {
                        self.thread_manager
                            .rollback_turn_start(outcome.rollback_context.clone())
                            .await;
                    }
                    send_turn_start_failure!(resolve_reasoning_effort, message, reason);
                    return None;
                }
            };
            Some(CliRuntimeStartedPhase {
                resolved_artifacts,
                outcome,
                user_message_capability_attachments,
                proxy_url,
                input_mapping,
                effective_approval_policy,
                sandbox_policy_value,
                provider_permissions_id,
                effective_cli_runtime_effort,
                cli_runtime_personality,
                cli_runtime_summary,
                security_params,
            })
            }))
            .await;
            let Some(CliRuntimeStartedPhase {
                resolved_artifacts,
                outcome,
                user_message_capability_attachments,
                proxy_url,
                mut input_mapping,
                effective_approval_policy,
                sandbox_policy_value,
                mut provider_permissions_id,
                effective_cli_runtime_effort,
                cli_runtime_personality,
                cli_runtime_summary,
                security_params,
            }) = started_phase
            else {
                return;
            };
            macro_rules! block_cli_start_failure {
                ($operation:ident, $message:expr) => {
                    block_cli_start_failure!($operation, $message, None)
                };
                ($operation:ident, $message:expr, $blocked_message:expr) => {{
                    pioneer_observability::turn_startup::failure_operation(
                        &response_turn_id,
                        stringify!($operation),
                    );
                    let failure: TurnStartFailure = ($message).into();
                    message_future(self.block_cli_start_failure(
                        connection_id,
                        request_id.clone(),
                        &success_response,
                        &outcome.started_notification,
                        failure.with_task_operation(stringify!($operation)),
                        $blocked_message,
                    ))
                    .await;
                }};
            }
            let materialized_phase = message_future(scope_current_stage(Stage::CliMaterialize, async {
            let mut installed_skills =
                Vec::with_capacity(combined_preflight.skill_install_plans.len());
            if let TurnExecutionAuthority::Fresh(admission) = &mut execution_authority
                && let Err(message) = self
                    .admit_composite_execution_request(
                        admission,
                        admission_entry_point,
                        Vec::new(),
                        outcome.started_notification.workspace_id.as_str(),
                        outcome.started_notification.thread_id.as_str(),
                        outcome.materialization.thread.model_provider.as_str(),
                        outcome.materialization.thread.model.as_str(),
                        &security_params,
                        outcome.materialization.capabilities.as_slice(),
                    )
                    .await
            {
                if !already_materialized {
                    self.thread_manager
                        .rollback_turn_start(outcome.rollback_context.clone())
                        .await;
                }
                send_turn_start_failure!(admit_execution, message);
                return None;
            }
            let profile_selected_audit = match self.turn_profile_selected_audit_event(&outcome) {
                Ok(event) => event,
                Err(error) => {
                    if !already_materialized {
                        self.thread_manager
                            .rollback_turn_start(outcome.rollback_context.clone())
                            .await;
                    }
                    send_turn_start_failure!(resolve_permission_profile, format!(
                        "failed to resolve turn permission profile: {error:#}"
                    ));
                    return None;
                }
            };
            let security_snapshot = match scope_current_stage(Stage::CliSecurity,
                self.resolve_turn_execution_security_snapshot(
                    &security_params,
                    &outcome,
                    success_response.task_execution_security_snapshot(),
                    execution_authority.source(),
                ))
                .await
            {
                Ok(snapshot) => snapshot,
                Err(failure) => {
                    if !already_materialized {
                        self.thread_manager
                            .rollback_turn_start(outcome.rollback_context.clone())
                            .await;
                    }
                    send_turn_start_failure!(resolve_execution_security, failure);
                    return None;
                }
            };
            let security_audit_events = self.turn_security_audit_events_for_turn(
                outcome.started_notification.workspace_id.as_str(),
                outcome.started_notification.thread_id.as_str(),
                outcome.started_notification.turn.id.as_str(),
                &security_snapshot,
            );
            let root_agent_admission = match &execution_authority {
                TurnExecutionAuthority::Fresh(admission)
                    if outcome.materialization.turn.mode
                        != pioneer_protocol::ThreadMode::Message =>
                {
                    // A user-started CLI turn in an internal child thread also
                    // owns a fresh responding execution within the existing
                    // capsule. Admit its selected backend/identity now, before
                    // tool materialization can synthesize a default binding.
                    Some(admission)
                }
                _ => None,
            };
            let prepared_root_execution = match root_agent_admission {
                Some(admission) => {
                    let authority = match admission.finalize(
                        outcome.materialization.thread.workspace_id.as_str(),
                        outcome.materialization.thread.id.as_str(),
                        outcome.materialization.thread.model_provider.as_str(),
                        outcome.materialization.thread.model.as_str(),
                        security_params.execution_backend.as_ref(),
                        outcome.materialization.capabilities.as_slice(),
                        &security_snapshot.permission_profile,
                    ) {
                        Ok(authority) => authority,
                        Err(error) => {
                            if !already_materialized {
                                self.thread_manager
                                    .rollback_turn_start(outcome.rollback_context.clone())
                                    .await;
                            }
                            send_turn_start_failure!(finalize_agent_authority, format!(
                                "failed to finalize root CLI Agent authority: {error:#}"
                            ));
                            return None;
                        }
                    };
                    match super::agent_action_tools::prepare_root_agent_execution_admission(
                        self,
                        &pioneer_agent::TurnToolContext {
                            workspace_id: outcome.materialization.thread.workspace_id.clone(),
                            thread_id: outcome.materialization.thread.id.clone(),
                            turn_id: outcome.materialization.turn.id.clone(),
                        },
                        &outcome.materialization.thread,
                        &authority,
                        admission.runtime_draft().map(|draft| draft.access()),
                        security_params.agent_launch.as_ref(),
                        security_params.execution_backend.as_ref(),
                        None,
                        effective_cli_runtime_effort.as_deref(),
                    )
                    .await
                    {
                        Ok(prepared) => Some(prepared),
                        Err(error) => {
                            if !already_materialized {
                                self.thread_manager
                                    .rollback_turn_start(outcome.rollback_context.clone())
                                    .await;
                            }
                            send_turn_start_failure!(admit_agent_execution, format!(
                                "failed to admit root CLI Agent execution: {error:#}"
                            ));
                            return None;
                        }
                    }
                }
                _ => None,
            };
            let materialization_authority = execution_authority.clone();
            let materialization_params = security_params.clone();
            let materialization_security_snapshot = security_snapshot.clone();
            let agent_turn_response = success_response.agent_turn_response();
            let execution_graph = prepared_root_execution
                .as_ref()
                .map(|prepared| prepared.graph.clone());
            let materialization_result = if already_materialized {
                let _ = super::mark_app_context_send_write_possible();
                // Canonical admission already committed input, authority,
                // security and execution atomically before exposing the child.
                Ok(Ok(None))
            } else {
                let crud_store = self.crud_store.clone();
                let provider_registry = self.provider_registry.clone();
                let execution_owner_id = self.turn_execution_owner_id.clone();
                let materialization = outcome.materialization.clone();
                let effective_reasoning_effort = effective_cli_runtime_effort.clone();
                let workflow = message_future(async move {
                    scope_current_stage(Stage::CliPersist, persist_admitted_turn_start(
                        crud_store.as_ref(),
                        provider_registry.as_ref(),
                        execution_owner_id.as_ref(),
                        &materialization_params,
                        &materialization,
                        effective_reasoning_effort.as_deref(),
                        pioneer_crud::TurnWorkOwner::Turn,
                        request_actor,
                        profile_selected_audit,
                        materialization_authority.source(),
                        None,
                        &materialization_security_snapshot,
                        security_audit_events,
                        execution_graph,
                        agent_turn_response,
                    ))
                    .await
                });
                let attempt = super::APP_CONTEXT_SEND.try_with(Clone::clone).ok();
                message_fresh_task(async move {
                    match attempt {
                        Some(attempt) => super::APP_CONTEXT_SEND.scope(attempt, workflow).await,
                        None => workflow.await,
                    }
                }).await
            };
            let materialization_result = match materialization_result {
                Ok(result) => result,
                Err(error) => {
                    let _ = super::mark_app_context_send_write_possible();
                    Err(anyhow::anyhow!("CLI runtime turn/start materialization task failed: {error}"))
                }
            };
            let graph_result = match materialization_result {
                Ok(result) => result,
                Err(error) => {
                    if !already_materialized {
                        self.thread_manager
                            .rollback_turn_start(outcome.rollback_context.clone())
                            .await;
                    }

                    send_turn_start_failure!(persist_turn_start, format!(
                        "failed to persist CLI runtime turn/start state and permission audit: {error:#}"
                    ));
                    return None;
                }
            };
            if let Some(snapshot) = &plugin_selection {
                if let Err(error) = self.crud_store.prepare_plugin_selection(&outcome.materialization.turn.id, snapshot).await {
                    block_cli_start_failure!(
                        commit_plugin_selection,
                        format!("plugin selection could not be prepared: {error:#}")
                    );
                    return None;
                }
            }
            if graph_result.as_ref().is_some_and(|result| result.queued) {
                send_turn_start_failure!(unexpected_agent_queue, "root CLI Agent execution was unexpectedly queued");
                return None;
            }
            if let Some(prepared) = prepared_root_execution {
                if let Err(error) =
                    super::agent_action_tools::register_prepared_root_agent_action_binding(
                        self,
                        &pioneer_agent::TurnToolContext {
                            workspace_id: outcome.materialization.thread.workspace_id.clone(),
                            thread_id: outcome.materialization.thread.id.clone(),
                            turn_id: outcome.materialization.turn.id.clone(),
                        },
                        prepared,
                    )
                    .await
                {
                    block_cli_start_failure!(
                        bind_agent_execution,
                        format!("failed to bind admitted root CLI Agent execution: {error:#}")
                    );
                    return None;
                }
            }
            self.complete_runtime_draft_materialization(execution_authority.source())
                .await;
            #[cfg(test)]
            if matches!(&success_response, TurnStartSuccessResponse::DurableAgent { .. }) {
                self.completed_history_preparation_barrier.wait_if_armed(
                    "__cli_agent_before_lease_proof__", &tokio_util::sync::CancellationToken::new(),
                ).await;
            }
            if let Err(error) = self
                .register_execution_lease(outcome.started_notification.turn.id.as_str())
                .await
            {
                if matches!(&success_response, TurnStartSuccessResponse::DurableAgent { .. })
                    && super::agent_action_tools::agent_start_has_storage_failure(&error) {
                    send_turn_start_failure!(register_execution_lease, TurnStartFailure::internal_typed(
                        pioneer_tasks::TaskStartStage::CliPreparation, error,
                    ));
                    return None;
                }
                let message = format!("failed to register execution lease: {error:#}");
                block_cli_start_failure!(register_execution_lease, message);
                return None;
            }
            if success_response.is_task() {
                let processor = Arc::new(self.clone());
                let prepared_binding = async {
                    let binding = self.agent_action_binding(&outcome.materialization.turn.id).await
                        .context("admitted CLI Task has no child action binding")?;
                    processor.prepare_agent_action_binding(outcome.materialization.turn.id.clone(), binding).await
                }.await;
                match prepared_binding {
                    Ok(binding) => self.register_agent_action_binding(outcome.materialization.turn.id.clone(), binding).await,
                    Err(error) => {
                        let message = format!("failed to prepare CLI Task launch options: {error:#}");
                        block_cli_start_failure!(prepare_action_binding, message);
                        return None;
                    }
                }
            }
            let native_event_budget = match execution_authority
                .source()
                .effective_native_event_resource_budget()
            {
                Ok(budget) => budget,
                Err(error) => {
                    let message = format!(
                        "failed to resolve CLI native event resource policy: {error:#}"
                    );
                    block_cli_start_failure!(resolve_native_event_policy, message);
                    return None;
                }
            };
            if let Err(error) = self.finalize_cli_native_tool_projection(
                pioneer_agent::TurnToolContext {
                    workspace_id: outcome.started_notification.workspace_id.clone(),
                    thread_id: outcome.started_notification.thread_id.clone(), turn_id: outcome.started_notification.turn.id.clone(),
                }, runtime_kind, &mut combined_preflight, &mut codex_mcp_launch_projection,
                &mut claude_mcp_launch_projection, &mut opencode_mcp_launch_projection,
                &mut acp_mcp_launch_projection,
                matches!(&success_response, TurnStartSuccessResponse::DurableAgent { .. }),
            ).await {
                #[cfg(test)]
                self.completed_history_preparation_barrier.wait_if_armed(
                    "__cli_agent_catalog_proof_failed__", &tokio_util::sync::CancellationToken::new(),
                ).await;
                if matches!(&success_response, TurnStartSuccessResponse::DurableAgent { .. })
                    && super::agent_action_tools::agent_start_has_storage_failure(&error) {
                    send_turn_start_failure!(finalize_native_tools, TurnStartFailure::internal_typed(
                        pioneer_tasks::TaskStartStage::CliPreparation, error,
                    ));
                    return None;
                }
                let message = format!("failed to finalize native CLI tool projection: {error:#}");
                block_cli_start_failure!(finalize_native_tools, message);
                return None;
            }
            if let Some(projection) = combined_preflight.mcp_projection.as_ref() {
                let provider_bindings = codex_mcp_launch_projection
                    .as_ref()
                    .map(|launch| {
                        launch
                            .preflight
                            .tools
                            .iter()
                            .map(|tool| {
                                crate::turn_mcp::persistence::TurnMcpProviderBindingIdentity {
                                    canonical_callable_name: tool.canonical_callable_name.clone(),
                                    provider_callable_name: format!(
                                        "mcp__pioneer__{}",
                                        tool.canonical_callable_name
                                    ),
                                    provider_schema_fingerprint: tool
                                        .transformed_schema_fingerprint
                                        .clone(),
                                }
                            })
                            .collect::<Vec<_>>()
                    })
                    .or_else(|| {
                        claude_mcp_launch_projection.as_ref().map(|launch| {
                            launch
                                .preflight
                                .tools
                                .iter()
                                .map(|tool| {
                                    crate::turn_mcp::persistence::TurnMcpProviderBindingIdentity {
                                        canonical_callable_name: tool
                                            .canonical_callable_name
                                            .clone(),
                                        provider_callable_name: format!(
                                            "mcp__pioneer__{}",
                                            tool.canonical_callable_name
                                        ),
                                        provider_schema_fingerprint: tool
                                            .transformed_schema_fingerprint
                                            .clone(),
                                    }
                                })
                                .collect::<Vec<_>>()
                        })
                    })
                    .or_else(|| {
                        opencode_mcp_launch_projection.as_ref().map(|launch| {
                            launch
                                .canonical_projection
                                .tools
                                .iter()
                                .map(|tool| {
                                    crate::turn_mcp::persistence::TurnMcpProviderBindingIdentity {
                                        canonical_callable_name: tool
                                            .canonical_callable_name
                                            .clone(),
                                        provider_callable_name: format!(
                                            "pioneer_{}",
                                            tool.canonical_callable_name
                                        ),
                                        provider_schema_fingerprint: tool
                                            .schema_fingerprint
                                            .clone(),
                                    }
                                })
                                .collect::<Vec<_>>()
                        })
                    })
                    .or_else(|| acp_mcp_launch_projection.as_ref().map(|launch| {
                        launch.canonical.tools.iter().map(|tool|
                            crate::turn_mcp::persistence::TurnMcpProviderBindingIdentity {
                                canonical_callable_name: tool.canonical_callable_name.clone(),
                                provider_callable_name: format!("{}{}", launch.tool_prefix, tool.canonical_callable_name),
                                provider_schema_fingerprint: tool.schema_fingerprint.clone(),
                            }
                        ).collect::<Vec<_>>()
                    }))
                    .unwrap_or_default();
                let persisted = match self
                    .mcp_service
                    .persist_cli_resolved_mcp_turn_projection(projection, &provider_bindings)
                    .await
                {
                    Ok(persisted) => persisted,
                    Err(error) => {
                        block_cli_start_failure!(
                            persist_mcp_projection,
                            format!("failed to persist resolved MCP projection: {error}"),
                            Some(format!("failed to persist resolved MCP projection before CLI provider start: {error}"))
                        );
                        return None;
                    }
                };
                if persisted.turn_id != outcome.started_notification.turn.id
                    || persisted.manifest_hash != projection.manifest_hash
                    || persisted.tool_count != provider_bindings.len().max(projection.tools.len())
                {
                    block_cli_start_failure!(
                        verify_mcp_projection,
                        "persisted MCP projection acknowledgement did not match CLI preflight"
                    );
                    return None;
                }

                let event = AgentDurableEvent::TurnCapabilitiesResolved {
                    thread_id: outcome.started_notification.thread_id.clone(),
                    turn_id: outcome.started_notification.turn.id.clone(),
                    accepted: projection.accepted_capabilities.clone(),
                    rejected: projection.rejected_capabilities.clone(),
                    mcp_bindings: projection
                        .tools
                        .iter()
                        .map(|tool| pioneer_protocol::McpTurnBindingSummary {
                            server_installation_id: tool.server_installation_id.clone(),
                            server_name: tool.server_name.clone(),
                            raw_tool_name: tool.raw_tool_name.clone(),
                            callable_name: tool.canonical_callable_name.clone(),
                            catalog_version: tool.catalog_version.clone(),
                            fingerprint: tool.installation_fingerprint.clone(),
                            selection_reason: tool
                                .selection_reason
                                .legacy_binding_value()
                                .to_owned(),
                            capability_id: tool.capability_id.clone(),
                        })
                        .collect(),
                };
                if !self.handle_durable_agent_event(event).await {
                    block_cli_start_failure!(emit_mcp_result, "failed to emit durable CLI MCP capability result");
                    return None;
                }
            }
            for plan in &combined_preflight.skill_install_plans {
                let before_replace = async {
                    if let Some(plugin) = &plan.plugin_id {
                        for owner in manager.plugin_stop_inventory(&thread.workspace_id, plugin) {
                            manager.stop_and_wait(&owner, cli_prepare_deadline).await?;
                        }
                        anyhow::ensure!(manager.plugin_stop_inventory(&thread.workspace_id, plugin).is_empty(),
                            "owned skill projection publication changed during refresh");
                    }
                    anyhow::Ok(())
                };
                let install_started = std::time::Instant::now();
                match scope_current_stage(Stage::CliSkillsInstall, self.install_one_cli_runtime_skill(plan, before_replace)).await {
                    Ok(result) => {
                        let result_name = match result.status {
                            crate::cli_runtime::skills::CliRuntimeSkillInstallStatus::Current => {
                                "current"
                            }
                            crate::cli_runtime::skills::CliRuntimeSkillInstallStatus::Installed => {
                                "installed"
                            }
                            crate::cli_runtime::skills::CliRuntimeSkillInstallStatus::Updated => {
                                "updated"
                            }
                        };
                        let source_hash_prefix =
                            &result.source_folder_hash[..result.source_folder_hash.len().min(12)];
                        info!(
                            event = "cli_runtime_skill_preflight",
                            runtime_id = plan.runtime_id.as_str(),
                            runtime_kind = plan.runtime_kind.as_str(),
                            skill_slug = plan.skill_slug.as_str(),
                            source_kind = plan.source_kind.as_str(),
                            install_name = plan.install_name.as_str(),
                            destination = %plan.destination.display(),
                            result = result_name,
                            source_hash_prefix,
                            elapsed_ms = install_started.elapsed().as_millis(),
                            "CLI runtime skill preflight completed after MCP projection persistence"
                        );
                        installed_skills.push(result);
                    }
                    Err(error) => {
                        let failure_reason = format!(
                            "failed to prepare CLI runtime skill `{}`: {error:#}",
                            plan.skill_slug
                        );
                        warn!(
                            event = "cli_runtime_skill_preflight",
                            runtime_id = plan.runtime_id.as_str(),
                            runtime_kind = plan.runtime_kind.as_str(),
                            skill_slug = plan.skill_slug.as_str(),
                            source_kind = plan.source_kind.as_str(),
                            install_name = plan.install_name.as_str(),
                            destination = %plan.destination.display(),
                            result = "failed",
                            failure_reason = failure_reason.as_str(),
                            elapsed_ms = install_started.elapsed().as_millis(),
                            "CLI runtime skill preflight failed"
                        );
                        block_cli_start_failure!(install_skill, failure_reason);
                        return None;
                    }
                }
            }
            let event = AgentDurableEvent::TurnSkillsResolved {
                thread_id: outcome.started_notification.thread_id.clone(),
                turn_id: outcome.started_notification.turn.id.clone(),
                bindings: combined_preflight.skill_bindings.clone(),
            };
            if !self.handle_durable_agent_event(event).await {
                block_cli_start_failure!(commit_skill_bindings, "failed to commit CLI runtime turn skill bindings");
                return None;
            }

            #[cfg(test)]
            self.cli_runtime_skill_preflight_test_events
                .lock()
                .await
                .push("preflight_complete".to_owned());
            // Use the same explicit selection in Composer order for session
            // freshness and native delivery. Installation also includes guides.
            let selected_skill_names = crate::cli_runtime::context::explicit_cli_skill_names(
                &outcome.materialization.capabilities,
                &combined_preflight.skill_install_plans,
            );
            if let Some(cutoff_ms) = crate::cli_runtime::skills::skill_session_refresh_cutoff(
                runtime_kind, &installed_skills, &selected_skill_names,
            ) && let Err(error) = manager
                    .close_session_if_started_at_or_before(&session_key, cutoff_ms)
                    .await
            {
                block_cli_start_failure!(
                    refresh_skill_session,
                    format!("failed to refresh CLI runtime session for selected skills: {error:#}")
                );
                return None;
            }
            Some(CliRuntimeMaterializedPhase {
                security_snapshot,
                installed_skills,
                selected_skill_names,
                native_event_budget,
            })
            }))
            .await;
            let Some(CliRuntimeMaterializedPhase {
                security_snapshot,
                installed_skills,
                selected_skill_names,
                native_event_budget,
            }) = materialized_phase
            else {
                return;
            };
            message_future(async move {
            if matches!(
                runtime_kind,
                CLIAgentRuntimeKind::Codex | CLIAgentRuntimeKind::OpenCode | CLIAgentRuntimeKind::Acp
            ) {
                crate::cli_runtime::skills::prepend_cli_skill_delivery(
                    &installed_skills,
                    &selected_skill_names,
                    &mut input_mapping,
                );
            }
            if runtime_kind == CLIAgentRuntimeKind::Codex {
                provider_permissions_id = Some(
                    crate::cli_runtime::permissions::codex_permissions_profile_for_security_snapshot(
                        &security_snapshot,
                    )
                    .to_owned(),
                );
            }
            let sandbox_json = match sandbox_policy_value.as_ref() {
                Some(sandbox_policy) => {
                    match pioneer_crud::serialize_cli_runtime_json(sandbox_policy) {
                        Ok(sandbox_json) => Some(sandbox_json),
                        Err(error) => {
                            let message = format!(
                                "failed to serialize CLI runtime sandbox policy: {error:#}"
                            );
                            block_cli_start_failure!(serialize_sandbox_policy, message);
                            return;
                        }
                    }
                }
                None => None,
            };
            self.ensure_hook_runtime_with_run_store().await;
            crate::cli_runtime::context::prepend_cli_environment_input(
                &mut input_mapping,
                &security_snapshot,
            );
            #[cfg(test)]
            if matches!(&success_response, TurnStartSuccessResponse::DurableAgent { .. }) {
                self.completed_history_preparation_barrier.wait_if_armed(
                    "__cli_agent_before_context_proof__", &tokio_util::sync::CancellationToken::new(),
                ).await;
            }
            let execution_authorization_context = match self
                .load_turn_execution_authorization_context(
                    outcome.started_notification.turn.id.as_str(),
                )
                .await
            {
                Ok(context) => context,
                Err(error) => {
                    if matches!(&success_response, TurnStartSuccessResponse::DurableAgent { .. })
                        && super::agent_action_tools::agent_start_has_storage_failure(&error) {
                        send_turn_start_failure!(load_authorization_context, TurnStartFailure::internal_typed(
                            pioneer_tasks::TaskStartStage::CliPreparation, error,
                        ));
                        return;
                    }

                    block_cli_start_failure!(
                        bind_authorization_scope,
                        format!("failed to bind CLI runtime session authorization scope: {error:#}")
                    );
                    return;
                }
            };
            let authorization_scope_fingerprint =
                match cli_runtime_session_authorization_scope_fingerprint(
                    &execution_authorization_context,
                    &security_snapshot,
                ) {
                    Ok(fingerprint) => fingerprint,
                    Err(error) => {
                        block_cli_start_failure!(
                            fingerprint_authorization_scope,
                            format!("failed to fingerprint CLI runtime session authorization scope: {error:#}")
                        );
                        return;
                    }
                };
            let native_cwd = security_snapshot.sandbox.cwd.clone();
            let proxy_env = crate::cli_runtime::config::proxy_env(proxy_url.as_deref());
            let committed_plugin_selection = match super::packages::validate_cli_plugin_selection(
                self.crud_store.as_ref(),
                outcome.started_notification.workspace_id.as_str(),
                outcome.started_notification.turn.id.as_str(),
            ).await {
                Ok(selection) => selection,
                Err(error) => {
                    block_cli_start_failure!(
                        validate_plugin_selection,
                        format!("CLI plugin selection is not ready: {error:#}")
                    );
                    return;
                }
            };
            let mut session_options = crate::cli_runtime::manager::CLIAgentRuntimeSessionStartOptions {
                plugin_selection: committed_plugin_selection.clone(),
                cwd: Some(std::path::PathBuf::from(native_cwd.as_str())),
                approval_policy: Some(effective_approval_policy.clone()),
                authorization_scope_fingerprint: Some(authorization_scope_fingerprint),
                env: proxy_env,
                selected_skills: if matches!(runtime_kind, CLIAgentRuntimeKind::Claude) || committed_plugin_selection.is_some() {
                    match crate::cli_runtime::skills::normalize_cli_runtime_selected_skills(
                        installed_skills.iter().map(crate::cli_runtime::skills::CliRuntimeSelectedSkill::from),
                    ) {
                        Ok(selected) => selected,
                        Err(error) => {
                            let message = format!("failed to build CLI runtime skill projection: {error:#}");
                            block_cli_start_failure!(normalize_selected_skills, message);
                            return;
                        }
                    }
                } else {
                    Vec::new()
                },
                ..Default::default()
            };
            let mut bootstrap_provider_context = bootstrap_provider_context;
            // A fresh CLI frame can be rebuilt once from the admitted input. A
            // continuation still follows its provider's native context contract.
            let mut can_rebuild = bootstrap_provider_context;
            let history_deadline_ms = u64::try_from(chrono::Utc::now().timestamp_millis()).unwrap_or(0)
                .saturating_add(pioneer_compaction::OPERATION_MILLIS);
            let frame = CliHistoryRebuild {
                original_input: input_mapping.clone(),
                initiating_thread: match &execution_authority {
                    TurnExecutionAuthority::Fresh(admission) => admission.root_thread_id(),
                    TurnExecutionAuthority::Durable { context, .. } => context.root_thread_id(),
                }.to_owned(),
                skills: selected_skill_names.to_vec(),
                projection: combined_preflight.mcp_projection.clone(),
                runtime_kind,
                runtime_cwd: security_snapshot.sandbox.cwd.clone(),
                max_input_tokens,
                deadline_ms: history_deadline_ms,
            };
            use crate::cli_runtime::continuation::CliMcpSessionLaunch;
            let launch_mcp = match runtime_kind {
                CLIAgentRuntimeKind::Codex => codex_mcp_launch_projection.map(CliMcpSessionLaunch::Codex),
                CLIAgentRuntimeKind::Claude => claude_mcp_launch_projection.map(CliMcpSessionLaunch::Claude),
                CLIAgentRuntimeKind::OpenCode => opencode_mcp_launch_projection.map(CliMcpSessionLaunch::OpenCode),
                CLIAgentRuntimeKind::Acp => acp_mcp_launch_projection.map(CliMcpSessionLaunch::Acp),
            }.unwrap_or(CliMcpSessionLaunch::Disabled);
            let launch = CliTurnLaunch {
                mcp: launch_mcp,
                budget: native_event_budget,
                model: &outcome.materialization.thread.model,
                kind: runtime_kind,
            };
            // Only initialize the transport. Thread creation, context, MCP grants
            // and user input remain behind the normal durable publication checks.
            let mut starting = ingress;
            if starting.is_none() && !manager.has_session_owner(&session_key) {
                let _prestart = pioneer_observability::turn_startup::stage(&response_turn_id, Stage::CliPrestart);
                let binding = persisted_context_binding.as_ref();
                let mut options = session_options.clone();
                if matches!(runtime_kind, CLIAgentRuntimeKind::Claude | CLIAgentRuntimeKind::Acp) {
                    let cwd = binding.and_then(|b| b.native_cwd.as_deref()).unwrap_or(&frame.runtime_cwd);
                    let instructions = self.materialized_turn_permission_profile(&outcome.materialization.turn)
                        .and_then(|profile| frame.compile_plan(
                            self.artifact_runtime_home.as_path(), &outcome, &runtime_id,
                            Some(cwd), profile, None,
                        ))
                        .and_then(|plan| cli_provider_instructions(&plan));
                    match instructions {
                        Ok(instructions) => options.elevated_instructions = Some(instructions),
                        Err(error) => {
                            block_cli_start_failure!(project_elevated_instructions,
                                format!("failed to prepare CLI launch instructions: {error:#}"));
                            return;
                        }
                    }
                }
                if let Some(spec) = launch.early_spec(
                    options, binding, bootstrap_provider_context, claude_proposal, &session_key,
                ) {
                    starting = match manager.begin_turn_session(&session_key, spec).await {
                        Ok(starting) => starting,
                        Err(error) => {
                            block_cli_start_failure!(start_runtime_session,
                                format!("failed to start CLI runtime session: {error:#}"));
                            return;
                        }
                    };
                }
            }
            let task_snapshot = frame.projection.as_ref().is_some_and(|projection|
                projection.tools.iter().any(|tool| crate::turn_mcp::native_tools::is_task_operation(tool)
                    && tool.raw_tool_name == "task_create"));
            let history = async {
                if let TurnStartSuccessResponse::Task { task_run_id, history_job, .. } = &mut success_response
                    && let Some(mut history) = history_job.take()
                {
                    let (_, messages, prepared) = history.join().await.context("task CLI history worker failed")??;
                    return Ok::<_, anyhow::Error>(prepared.map(|mut p| {
                        p.messages = messages;
                        (task_run_id.clone(), p)
                    }));
                }
                Ok(None)
            };
            let inputs = async {
                if !task_snapshot { return Ok(None); }
                self.prepare_provider_inputs(&outcome, Some(resolved_artifacts)).await.map(Some)
            };
            let (history, inputs) = tokio::join!(history, inputs);
            let mut task_history = match history {
                Ok(history) => history,
                Err(error) => { success_response.complete_task(Err(error)); return; }
            };
            let snapshot_inputs = match inputs {
                Ok(inputs) => inputs,
                Err(error) => {
                    block_cli_start_failure!(prepare_task_runtime_inputs, format!("failed to prepare task runtime inputs: {error:#}"));
                    return;
                }
            };
            let (PreparedCliRuntimeDelivery {
                prepared_history: _,
                frozen_hold: mut cli_basis_hold,
                plan: mut delivery_plan,
                mut sent_context_basis,
            }, mut publication, elevated_instructions, reusable_acp) = loop {
                let mut delivery = match self
                    .compile_cli_runtime_delivery_plan_for_turn(
                        &frame, &runtime_id, &outcome, &continuation_thread_id, bootstrap_provider_context,
                        if bootstrap_provider_context { None } else { continuation_context_basis.as_ref() },
                        &mut input_mapping, if bootstrap_provider_context { task_history.take() } else { None }, false, 3,
                    )
                    .await
                {
                    Ok(delivery_plan) => delivery_plan,
                    Err(error) if error.is::<pioneer_crud::compaction::HistoryPreparationChanged>() && std::mem::take(&mut can_rebuild) => {
                        input_mapping.clone_from(&frame.original_input);
                        continue;
                    }
                    Err(error) => {
                        block_cli_start_failure!(
                            compile_delivery_plan,
                            format!("failed to compile CLI runtime delivery plan: {error:#}")
                        );
                        return;
                    }
                };
                let elevated_instructions = match cli_provider_instructions(&delivery.plan) {
                    Ok(instructions) => instructions,
                    Err(error) => {
                        block_cli_start_failure!(
                            project_elevated_instructions,
                            format!("failed to project CLI elevated instructions: {error:#}")
                        );
                        return;
                    }
                };
                if matches!(runtime_kind, CLIAgentRuntimeKind::Claude | CLIAgentRuntimeKind::Acp) {
                    session_options.elevated_instructions = Some(elevated_instructions.clone());
                }
                let reusable_acp = if runtime_kind == CLIAgentRuntimeKind::Acp && !bootstrap_provider_context {
                    // A native ACP ID is owned by the open connection. Pin that exact
                    // process before admitting a delivery which omits Pioneer history.
                    let launch = launch.rpc_spec(session_options.clone(), acp_native_session.clone());
                    let Some(handle) = manager.reusable_acp_session(&session_key, &launch).await else {
                        input_mapping.clone_from(&frame.original_input);
                        bootstrap_provider_context = true;
                        can_rebuild = true;
                        continue;
                    };
                    Some(handle)
                } else {
                    None
                };
                if let Some(sent) = delivery.sent_context_basis.as_ref() {
                    let revalidation = scope_current_stage(Stage::CliContextRevalidate, self.cli_history_is_current(
                        outcome.started_notification.workspace_id.as_str(),
                        &sent.completed,
                        delivery.prepared_history.as_ref().map(|(prepared, _)| &prepared.publication),
                    )).await;
                    #[cfg(test)]
                    let revalidation = {
                        let injected = self.task_cli_history_revalidation_failure.lock().unwrap().take();
                        injected.map_or(revalidation, Err)
                    };
                    match revalidation {
                        Ok(true) => {}
                        Ok(false) => {
                            if std::mem::take(&mut can_rebuild) {
                                input_mapping.clone_from(&frame.original_input);
                                continue;
                            }
                            block_cli_start_failure!(
                                accepted_history_changed,
                                "CLI accepted history changed before provider start; retry will rebuild its context".to_owned(),
                                Some("CLI accepted history changed before provider start".to_owned())
                            );
                            return;
                        }
                        Err(error) => {
                            block_cli_start_failure!(
                                revalidate_accepted_history,
                                TurnStartFailure::internal_typed(
                                    pioneer_tasks::TaskStartStage::CliPreparation,
                                    error.context("failed to revalidate CLI accepted history"),
                                )
                            );
                            return;
                        }
                    }
                }
                let publication = delivery.prepared_history.as_ref().map(|(prepared, _)| prepared.publication.clone());
                if let Some(inputs) = snapshot_inputs.as_ref() {
                    if let Err(error) = self.persist_cli_task_runtime_snapshot(
                        inputs, linked_continuation, &outcome,
                        effective_cli_runtime_effort.as_deref(),
                        success_response.context_thread_id(outcome.materialization.thread.id.as_str()),
                        task_history.take(),
                        delivery.prepared_history.take(),
                    ).await {
                        if error.is::<pioneer_crud::compaction::HistoryPreparationChanged>() && std::mem::take(&mut can_rebuild) {
                            input_mapping.clone_from(&frame.original_input);
                            continue;
                        }
                        let message = format!("failed to persist CLI task runtime snapshot: {error:#}");
                        block_cli_start_failure!(persist_task_runtime_snapshot, message);
                        return;
                    }
                }
                break (delivery, publication, elevated_instructions, reusable_acp);
            };
            if let Err(error) =
                crate::cli_runtime::instruction_projection::persist_cli_runtime_instruction_projection(
                    self.crud_store.as_ref(),
                    outcome.started_notification.turn.id.as_str(),
                    runtime_kind,
                    &delivery_plan,
                    &elevated_instructions,
                )
                .await
            {
                block_cli_start_failure!(
                    persist_elevated_instructions,
                    format!("failed to persist CLI elevated instructions: {error:#}")
                );
                return;
            }
            pioneer_observability::turn_startup::inputs_ready(&response_turn_id);
            if bootstrap_provider_context && starting.is_none()
                && let Err(error) = manager.close_session(&session_key).await
            {
                block_cli_start_failure!(
                    close_stale_session,
                    format!("failed to close stale CLI provider session: {error:#}")
                );
                return;
            }
            let session_result = {
                let _acquire = pioneer_observability::turn_startup::stage(&response_turn_id, Stage::CliAcquire);
                if let Some(handle) = reusable_acp {
                    pioneer_observability::turn_startup::session_state(pioneer_observability::turn_startup::SessionState::Reused);
                    Ok((handle, PendingCliSession::reused()))
                } else {
                    let spec = match runtime_kind {
                        CLIAgentRuntimeKind::Codex | CLIAgentRuntimeKind::OpenCode | CLIAgentRuntimeKind::Acp => {
                            let persisted_binding = match self
                                .crud_store
                                .get_cli_runtime_thread_binding(continuation_thread_id.as_str())
                                .await
                            {
                                Ok(binding) => binding,
                                Err(error) => {
                                    block_cli_start_failure!(
                                        load_continuation_binding,
                                        format!("failed to load CLI continuation binding: {error:#}")
                                    );
                                    return;
                                }
                            };
                            let native_thread_id = match persisted_binding {
                                Some(binding)
                                    if binding.workspace_id == outcome.started_notification.workspace_id
                                        && binding.runtime_id == runtime_id
                                        && binding.runtime_kind
                                            == cli_runtime_protocol_kind_label(runtime_kind) =>
                                {
                                    (!bootstrap_provider_context).then_some(binding.native_thread_id)
                                }
                                Some(binding)
                                    if bootstrap_provider_context
                                        && binding.workspace_id == outcome.started_notification.workspace_id
                                        && binding.status == "active" => None,
                                Some(_) => {
                                    block_cli_start_failure!(
                                        continuation_binding_mismatch,
                                        "persisted CLI continuation binding does not match the requested runtime"
                                    );
                                    return;
                                }
                                None => None,
                            };
                            launch.rpc_spec(session_options, native_thread_id)
                        }
                        CLIAgentRuntimeKind::Claude => {
                            let continuation =
                                match crate::cli_runtime::thread_binding::prepare_claude_provider_session(
                                    self.crud_store.as_ref(),
                                    crate::cli_runtime::thread_binding::ClaudeProviderSessionPrepareRequest {
                                        proposed_id: claude_proposal,
                                        workspace_id: outcome.started_notification.workspace_id.clone(),
                                        thread_id: continuation_thread_id.clone(),
                                        runtime_id: runtime_id.clone(),
                                        cwd: native_cwd.clone(),
                                        model: Some(outcome.materialization.thread.model.clone()),
                                        force_new: bootstrap_provider_context,
                                        fork: None,
                                        prepared_at: chrono::Utc::now().fixed_offset(),
                                    },
                                )
                                .await
                                {
                                    Ok(continuation) => continuation,
                                    Err(error) => {
                                        block_cli_start_failure!(
                                            prepare_claude_session,
                                            format!("failed to prepare Claude provider session: {error:#}")
                                        );
                                        return;
                                    }
                                };
                            launch.claude_spec(session_options, continuation)
                        }
                    };
                    manager.acquire_turn_session(session_key.clone(), spec, starting).await
                }
            };
            let (session_handle, pending_session) = match session_result {
                Ok(handle) => handle,
                Err(error) => {
                    block_cli_start_failure!(
                        start_runtime_session,
                        format!("failed to start CLI runtime session: {error:#}")
                    );
                    return;
                }
            };
            if let Err(error) = manager.admit_turn_owner(session_handle.instance(), &outcome.started_notification.turn.id) {
                block_cli_start_failure!(acquire_turn_ownership, format!("CLI actual turn ownership unavailable: {error:#}"));
                return;
            }
            let cli_session = session_handle.session();
            self.ensure_cli_runtime_session_event_pumps(
                session_handle.instance(),
                cli_session.clone(),
                runtime_config.debug_native_events,
            )
            .await;
            let thread_sandbox_label = sandbox_policy_value.as_ref().map(|sandbox_policy| {
                serde_json::json!(cli_runtime_thread_sandbox_label(sandbox_policy))
            });
            let native_thread =
                { match scope_current_stage(Stage::CliThread, crate::cli_runtime::thread_binding::open_cli_runtime_thread_binding(
                    self.crud_store.as_ref(),
                    &cli_session,
                    crate::cli_runtime::thread_binding::CLIAgentRuntimeThreadBindingOpenRequest {
                        workspace_id: outcome.started_notification.workspace_id.clone(),
                        thread_id: continuation_thread_id.clone(),
                        runtime_id: runtime_id.clone(),
                        runtime_kind: cli_runtime_protocol_kind_label(runtime_kind).to_owned(),
                        cwd: native_cwd,
                        model: Some(outcome.materialization.thread.model.clone()),
                        approval_policy: Some(effective_approval_policy.clone()),
                        sandbox: thread_sandbox_label,
                        permissions: provider_permissions_id.clone(),
                        service_tier: None,
                        resume_existing: !bootstrap_provider_context
                            && cli_runtime_supports_durable_thread_resume(runtime_kind),
                        request_timeout: std::time::Duration::from_millis(
                            runtime_config.request_timeout_ms,
                        ),
                        opened_at: chrono::Utc::now().fixed_offset(),
                    },
                ))
                .await
                {
                    Ok(opened) => opened,
                    Err(error) => {
                        block_cli_start_failure!(
                            open_runtime_thread,
                            format!("failed to open CLI runtime thread: {error:#}")
                        );
                        return;
                    }
                } };
            if let Some(name) = native_thread.name.as_ref() {
                self.handle_cli_runtime_event(
                    session_handle.instance(),
                    pioneer_cli_agent_runtime::event::RuntimeEvent::ThreadNameUpdated(
                        pioneer_cli_agent_runtime::event::RuntimeThreadNameUpdated {
                            native_thread_id: native_thread.binding.native_thread_id.clone(),
                            name: name.clone(),
                        },
                    ),
                ).await;
            }
            #[cfg(test)]
            self.completed_history_preparation_barrier.wait_if_armed(
                "__cli_before_initial_binding__", &tokio_util::sync::CancellationToken::new()).await;
            loop {
                let input_mapping_json = match Self::cli_start_mapping(
                    &input_mapping, &delivery_plan, sent_context_basis.as_ref(), runtime_kind,
                    effective_cli_runtime_effort.as_deref(), cli_runtime_personality.as_deref(),
                    cli_runtime_summary.as_deref(), continuation_head.as_ref().filter(|_| success_response.is_task()),
                )
                {
                    Ok(input_mapping_json) => input_mapping_json,
                    Err(error) => {
                        block_cli_start_failure!(
                            serialize_input_mapping,
                            format!("failed to serialize CLI runtime input mapping: {error:#}")
                        );
                        return;
                    }
                };
                if let Err(error) = self
                    .persist_cli_runtime_input_mapping_if_thread_bound(
                        runtime_id.as_str(),
                        runtime_kind,
                        continuation_thread_id.as_str(),
                        input_mapping_json,
                        sandbox_json.clone(),
                        Some(effective_approval_policy.clone()),
                        &outcome,
                        publication.as_ref(),
                    )
                    .await
                {
                    if error.is::<pioneer_crud::compaction::HistoryPreparationChanged>() && std::mem::take(&mut can_rebuild) {
                        input_mapping.clone_from(&frame.original_input);
                        let refreshed = async {
                            let mut delivery = self.compile_cli_runtime_delivery_plan_for_turn(
                                &frame, &runtime_id, &outcome, &continuation_thread_id, bootstrap_provider_context,
                                if bootstrap_provider_context { None } else { continuation_context_basis.as_ref() },
                                &mut input_mapping, None,
                                publication.as_ref().is_some_and(|p| !p.lanes.is_empty()), 3,
                            ).await?;
                            crate::cli_runtime::instruction_projection::persist_cli_runtime_instruction_projection(
                                self.crud_store.as_ref(), &outcome.materialization.turn.id, runtime_kind, &delivery.plan, &elevated_instructions,
                            ).await?;
                            let proof = delivery.prepared_history.as_ref().map(|(p, _)| p.publication.clone());
                            if let Some(inputs) = snapshot_inputs.as_ref() {
                                self.persist_cli_task_runtime_snapshot(inputs, linked_continuation, &outcome, effective_cli_runtime_effort.as_deref(),
                                    success_response.context_thread_id(&outcome.materialization.thread.id),
                                    None,
                                    delivery.prepared_history.take(),
                                ).await?;
                            }
                            Ok::<_, anyhow::Error>((delivery, proof))
                        }.await;
                        match refreshed {
                            Ok((delivery, proof)) => {
                                delivery_plan = delivery.plan;
                                sent_context_basis = delivery.sent_context_basis;
                                cli_basis_hold = delivery.frozen_hold;
                                publication = proof;
                                continue;
                            }
                            Err(cause) => {
                                let message = format!("failed to refresh initial CLI frame: {cause:#}");
                                block_cli_start_failure!(refresh_initial_frame, message);
                                return;
                            }
                        }
                    }
                    block_cli_start_failure!(
                        persist_input_mapping,
                        format!("failed to persist CLI runtime input mapping: {error:#}")
                    );
                    return;
                }
                break;
            }
            #[cfg(test)]
            self.completed_history_preparation_barrier.wait_if_armed(
                "__cli_after_initial_binding__", &tokio_util::sync::CancellationToken::new()).await;
            // Sent mapping is now the durable root; provider awaits need no temporary pin.
            drop(cli_basis_hold);
            let native_turn_input = match serde_json::to_value(&input_mapping.input) {
                Ok(input) => input,
                Err(error) => {
                    block_cli_start_failure!(
                        encode_turn_input,
                        format!("failed to encode CLI runtime turn input: {error:#}")
                    );
                    return;
                }
            };
            if let Err(error) = self
                .persist_cli_runtime_prompt_manifest(
                    outcome.started_notification.thread_id.as_str(),
                    outcome.started_notification.turn.id.as_str(),
                    &delivery_plan,
                )
                .await
            {
                block_cli_start_failure!(
                    persist_prompt_manifest,
                    format!("failed to persist CLI runtime prompt manifest: {error:#}")
                );
                return;
            }
            let native_thread_id = native_thread.binding.native_thread_id;
            if matches!(runtime_kind, CLIAgentRuntimeKind::Codex)
                && let Err(error) = cli_session
                    .reset_native_thread_goal(native_thread_id.as_str())
                    .await
            {
                block_cli_start_failure!(
                    reset_codex_goal,
                    format!("failed to reset Codex Goal before turn start: {error:#}")
                );
                return;
            }
            let native_turn_start_params =
                crate::cli_runtime::manager::CLIAgentRuntimeTurnStartParams {
                    native_thread_id: native_thread_id.clone(),
                    input: native_turn_input,
                    cwd: native_thread.binding.native_cwd,
                    approval_policy: Some(effective_approval_policy),
                    sandbox: sandbox_policy_value,
                    permissions: provider_permissions_id,
                    model: Some(outcome.materialization.thread.model.clone()),
                    effort: effective_cli_runtime_effort,
                    personality: cli_runtime_personality,
                    summary: cli_runtime_summary,
                    elevated_instructions,
                };
            if let Some(proof) = publication.as_mut() {
                self.expect_cli_start_publication(&outcome, proof).await;
            }
            let native_turn_start = PreparedCliRuntimeNativeTurnStart {
                pending_session,
                session_turn_lease,
                session_handle: session_handle.clone(),
                task_subscription_dispatch: None,
                plugin_launch_guards,
                outcome,
                user_message_capability_attachments,
                session_instance: session_handle.instance().clone(),
                cli_session,
                native_thread_id,
                turn_start_params: native_turn_start_params,
                fresh_history: sent_context_basis.map(|sent| sent.completed).zip(publication)
                    .map(|(basis, proof)| (basis, proof, frame)),
                request_timeout_ms: runtime_config.request_timeout_ms,
                continuation_head,
            };

            let success_sent = match &success_response {
                TurnStartSuccessResponse::TurnStart => {
                    message_future(
                        self.finish_turn_start_success(
                            connection_id,
                            request_id.clone(),
                            &native_turn_start.outcome,
                            native_turn_start
                                .user_message_capability_attachments
                                .as_slice(),
                        ),
                    )
                    .await
                }
                TurnStartSuccessResponse::VoiceSessionFinalizeAccepted { session_id } => {
                    message_future(
                        self.finish_voice_session_finalize_accepted_turn_start_success(
                            connection_id,
                            &native_turn_start.outcome,
                            native_turn_start
                                .user_message_capability_attachments
                                .as_slice(),
                            session_id,
                        ),
                    )
                    .await
                }
                TurnStartSuccessResponse::Task { .. }
                | TurnStartSuccessResponse::DurableAgent { .. } => true,
            };
            if !success_sent {
                self.mark_turn_blocked(
                    native_turn_start
                        .outcome
                        .started_notification
                        .thread_id
                        .clone(),
                    native_turn_start
                        .outcome
                        .started_notification
                        .turn
                        .id
                        .clone(),
                    "failed to commit CLI runtime turn start lifecycle".to_owned(),
                )
                .await;
                success_response.complete_task(Err(anyhow::anyhow!(
                    "failed to publish task CLI runtime turn start"
                )));
                return;
            }
            if matches!(
                success_response,
                TurnStartSuccessResponse::Task { .. }
                    | TurnStartSuccessResponse::DurableAgent { .. }
            ) {
                success_response.complete_task(Ok(native_turn_start));
            } else {
                self.spawn_prepared_cli_runtime_native_turn(native_turn_start);
            }
            })
            .await;
        }))
    }

    pub(super) fn spawn_prepared_cli_runtime_native_turn(
        &self,
        prepared: PreparedCliRuntimeNativeTurnStart,
    ) {
        let processor = self.clone();
        let startup_key = Some(prepared.outcome.started_notification.turn.id.clone());
        let _handle = tokio::spawn(pioneer_observability::turn_startup::scope(
            startup_key,
            async move {
                processor
                    .start_prepared_cli_runtime_native_turn(prepared)
                    .await;
            },
        ));
    }

    async fn start_prepared_cli_runtime_native_turn(
        &self,
        prepared: PreparedCliRuntimeNativeTurnStart,
    ) {
        let PreparedCliRuntimeNativeTurnStart {
            mut pending_session,
            session_turn_lease,
            session_handle,
            task_subscription_dispatch,
            plugin_launch_guards,
            outcome,
            user_message_capability_attachments: _,
            session_instance,
            cli_session,
            native_thread_id,
            mut turn_start_params,
            request_timeout_ms,
            continuation_head,
            fresh_history,
        } = prepared;
        let pioneer_turn_id = outcome.started_notification.turn.id.clone();
        let transition_mutex = self
            .cli_runtime_session_transition_mutex(session_instance.key())
            .await;
        let transition = Arc::new(transition_mutex.lock_owned().await);
        self.retain_cli_runtime_session_turn_lease(
            &pioneer_turn_id,
            session_turn_lease,
            session_handle,
        )
        .await;
        let mcp_metadata = {
            let _startup_part = pioneer_observability::turn_startup::stage(
                &pioneer_turn_id,
                pioneer_observability::turn_startup::Stage::CliMcp,
            );
            match cli_session
                .prepare_mcp_turn(
                    outcome.started_notification.thread_id.as_str(),
                    pioneer_turn_id.as_str(),
                )
                .await
            {
                Ok(metadata) => metadata,
                Err(error) => {
                    self.mark_turn_blocked_with_transition(
                        outcome.started_notification.thread_id.clone(),
                        pioneer_turn_id.clone(),
                        format!("failed to reserve CLI MCP turn lease: {error:#}"),
                        Some(transition.clone()),
                    )
                    .await;
                    self.release_cli_runtime_session_turn_lease(pioneer_turn_id.as_str())
                        .await;
                    return;
                }
            }
        };
        if let Some(metadata) = mcp_metadata {
            let session_generation = match i64::try_from(metadata.session_generation) {
                Ok(generation) => generation,
                Err(_) => {
                    let _ = cli_session
                        .terminal_mcp_turn(pioneer_turn_id.as_str())
                        .await;
                    self.mark_turn_blocked_with_transition(
                        outcome.started_notification.thread_id.clone(),
                        pioneer_turn_id.clone(),
                        "CLI MCP session generation exceeds durable range".to_owned(),
                        Some(transition.clone()),
                    )
                    .await;
                    self.release_cli_runtime_session_turn_lease(pioneer_turn_id.as_str())
                        .await;
                    return;
                }
            };
            let projection_activation_generation =
                match i64::try_from(metadata.projection_activation_generation) {
                    Ok(generation) => generation,
                    Err(_) => {
                        let _ = cli_session
                            .terminal_mcp_turn(pioneer_turn_id.as_str())
                            .await;
                        self.mark_turn_blocked_with_transition(
                            outcome.started_notification.thread_id.clone(),
                            pioneer_turn_id.clone(),
                            "CLI MCP activation generation exceeds durable range".to_owned(),
                            Some(transition.clone()),
                        )
                        .await;
                        self.release_cli_runtime_session_turn_lease(pioneer_turn_id.as_str())
                            .await;
                        return;
                    }
                };
            if let Err(error) = self
                .crud_store
                .bind_cli_runtime_turn_mcp_activation(
                    pioneer_turn_id.as_str(),
                    pioneer_crud::CliRuntimeTurnMcpMetadata {
                        adapter_kind: metadata.adapter_kind,
                        manifest_hash: metadata.manifest_hash,
                        projection_fingerprint: metadata.projection_fingerprint,
                        provider_contract_fingerprint: metadata.provider_contract_fingerprint,
                        isolation_contract_fingerprint: metadata.isolation_contract_fingerprint,
                        session_generation,
                        projection_activation_generation,
                    },
                )
                .await
            {
                let _ = cli_session
                    .terminal_mcp_turn(pioneer_turn_id.as_str())
                    .await;
                self.mark_turn_blocked_with_transition(
                    outcome.started_notification.thread_id.clone(),
                    pioneer_turn_id.clone(),
                    format!("failed to persist CLI MCP turn lease: {error:#}"),
                    Some(transition.clone()),
                )
                .await;
                self.release_cli_runtime_session_turn_lease(pioneer_turn_id.as_str())
                    .await;
                return;
            }
        }
        #[cfg(test)]
        self.completed_history_preparation_barrier
            .wait_if_armed(
                "__cli_predispatch__",
                &tokio_util::sync::CancellationToken::new(),
            )
            .await;
        #[cfg(test)]
        let injected_read_failure = self
            .predispatch_cli_turn_read_failures
            .lock()
            .await
            .remove(pioneer_turn_id.as_str());
        let turn_state = {
            #[cfg(test)]
            if injected_read_failure {
                Err(anyhow::anyhow!("injected predispatch turn read failure"))
            } else {
                self.crud_store
                    .get_turn(
                        outcome.started_notification.thread_id.as_str(),
                        pioneer_turn_id.as_str(),
                    )
                    .await
            }
            #[cfg(not(test))]
            {
                self.crud_store
                    .get_turn(
                        outcome.started_notification.thread_id.as_str(),
                        pioneer_turn_id.as_str(),
                    )
                    .await
            }
        };
        let cancellation_requested = self.user_turn_cancel_intents.lock().await.contains_key(&(
            outcome.started_notification.thread_id.clone(),
            pioneer_turn_id.clone(),
        ));
        let predispatch_failure = match &turn_state {
            Err(error) => Some(format!(
                "failed to recheck CLI turn before dispatch: {error:#}"
            )),
            Ok(None) => Some("CLI turn disappeared before provider dispatch".to_owned()),
            Ok(Some((_, turn)))
                if turn.status == TurnStatus::InProgress
                    && self.cli_history_shutdown.is_cancelled() =>
            {
                Some("CLI runtime shut down before provider dispatch".to_owned())
            }
            Ok(Some((_, turn)))
                if turn.status == TurnStatus::InProgress && !cancellation_requested =>
            {
                if let Some((basis, authority, rebuild)) = fresh_history {
                    match self
                        .cli_history_is_current(
                            &outcome.started_notification.workspace_id,
                            &basis,
                            Some(&authority),
                        )
                        .await
                    {
                        Ok(true) => None,
                        Ok(false) => self
                            .refresh_cli_history_before_dispatch(
                                &outcome,
                                &basis,
                                &authority,
                                &rebuild,
                                &mut turn_start_params,
                                continuation_head.as_ref(),
                            )
                            .await
                            .err()
                            .map(|error| {
                                format!("failed to refresh CLI history before dispatch: {error:#}")
                            }),
                        Err(error) => Some(format!(
                            "failed to recheck CLI history before dispatch: {error:#}"
                        )),
                    }
                } else {
                    None
                }
            }
            _ => None,
        };
        if predispatch_failure.is_some()
            || !matches!(&turn_state, Ok(Some((_, turn))) if turn.status == TurnStatus::InProgress)
            || cancellation_requested
        {
            let _ = cli_session
                .terminal_mcp_turn(pioneer_turn_id.as_str())
                .await;
            if let Some(reason) = predispatch_failure {
                self.fail_initial_cli_runtime_turn_attempt(
                    pioneer_turn_id.as_str(),
                    reason.clone(),
                )
                .await;
                if turn_state.is_err()
                    || matches!(&turn_state, Ok(Some((_, turn))) if turn.status == TurnStatus::InProgress)
                {
                    // The failed read is not evidence that the canonical Turn
                    // is terminal. The conditional finish path rechecks its
                    // state and preserves a concurrent cancel/completion.
                    self.mark_turn_blocked_with_transition(
                        outcome.started_notification.thread_id.clone(),
                        pioneer_turn_id.clone(),
                        reason.clone(),
                        Some(transition.clone()),
                    )
                    .await;
                } else {
                    warn!(
                        turn_id = pioneer_turn_id.as_str(),
                        reason, "CLI dispatch rejected before provider start"
                    );
                }
            }
            self.release_cli_runtime_session_turn_lease(pioneer_turn_id.as_str())
                .await;
            return;
        }
        if let Some((run_id, worker_id)) = task_subscription_dispatch.as_ref() {
            use super::task_agent_executor::SubscriptionDispatch;
            let admission =
                Box::pin(self.admit_task_subscription_for_dispatch(run_id, Some(worker_id))).await;
            let reason = match admission {
                Ok(SubscriptionDispatch::Admitted) => None,
                Ok(SubscriptionDispatch::Paused) => {
                    let _ = cli_session.terminal_mcp_turn(&pioneer_turn_id).await;
                    self.release_cli_runtime_session_turn_lease(&pioneer_turn_id)
                        .await;
                    drop(transition);
                    drop(plugin_launch_guards);
                    if let Err(error) = self.park_subscription_dispatch(run_id, worker_id).await {
                        warn!(error = %error, "could not yield paused task execution lease");
                    }
                    return;
                }
                Ok(SubscriptionDispatch::Superseded) => {
                    let _ = cli_session.terminal_mcp_turn(&pioneer_turn_id).await;
                    self.release_cli_runtime_session_turn_lease(&pioneer_turn_id)
                        .await;
                    return;
                }
                Ok(SubscriptionDispatch::Rejected) => {
                    Some("task subscription is no longer eligible".to_owned())
                }
                Err(error) => Some(format!("task subscription admission failed: {error:#}")),
            };
            if let Some(reason) = reason {
                let _ = cli_session.terminal_mcp_turn(&pioneer_turn_id).await;
                self.fail_initial_cli_runtime_turn_attempt(&pioneer_turn_id, reason.clone())
                    .await;
                self.mark_turn_blocked_with_transition(
                    outcome.started_notification.thread_id.clone(),
                    pioneer_turn_id.clone(),
                    reason,
                    Some(transition.clone()),
                )
                .await;
                self.release_cli_runtime_session_turn_lease(&pioneer_turn_id)
                    .await;
                return;
            }
        }
        let _startup_dispatch = pioneer_observability::turn_startup::stage(
            &pioneer_turn_id,
            pioneer_observability::turn_startup::Stage::CliDispatch,
        );
        let guarded_deferred =
            task_subscription_dispatch.is_some() && cli_session.defers_turn_until_mcp_activation();
        let native_turn_result = if task_subscription_dispatch.is_some() {
            self.dispatch_initial_task_cli_turn(
                &*cli_session,
                &mut pending_session,
                &pioneer_turn_id,
                turn_start_params,
                std::time::Duration::from_millis(request_timeout_ms),
            )
            .await
        } else {
            cli_session
                .start_turn(
                    turn_start_params,
                    std::time::Duration::from_millis(request_timeout_ms),
                )
                .await
                .map(Some)
        };
        let deferred_launch_guards = if guarded_deferred {
            Some(plugin_launch_guards)
        } else {
            drop(plugin_launch_guards);
            None
        };
        drop(_startup_dispatch);
        let native_turn = match native_turn_result {
            Ok(Some(native_turn)) => native_turn,
            Ok(None) => {
                let _ = cli_session.terminal_mcp_turn(&pioneer_turn_id).await;
                self.release_cli_runtime_session_turn_lease(&pioneer_turn_id)
                    .await;
                return;
            }
            Err(error) => {
                if task_subscription_dispatch.is_some() {
                    warn!(%error, "initial Task CLI request requires recovery");
                    self.release_cli_runtime_session_turn_lease(&pioneer_turn_id)
                        .await;
                    return;
                }
                let _ = cli_session
                    .terminal_mcp_turn(pioneer_turn_id.as_str())
                    .await;
                self.fail_initial_cli_runtime_turn_attempt(
                    outcome.started_notification.turn.id.as_str(),
                    format!("failed to start native CLI runtime turn: {error:#}"),
                )
                .await;
                self.mark_turn_blocked_with_transition(
                    outcome.started_notification.thread_id.clone(),
                    pioneer_turn_id,
                    format!("failed to start CLI runtime turn: {error:#}"),
                    Some(transition.clone()),
                )
                .await;
                return;
            }
        };
        if !cli_session.defers_turn_until_mcp_activation() {
            pending_session.dispatched();
        }
        let native_turn_id = native_turn.native_turn_id.clone();
        let turn_binding = match
            crate::cli_runtime::turn_binding::persist_cli_runtime_turn_binding_after_native_start_owned(
                self.crud_store.as_ref(),
                crate::cli_runtime::turn_binding::CLIAgentRuntimeNativeTurnStarted {
                    turn_id: outcome.started_notification.turn.id.clone(),
                    native_turn_id: native_turn_id.clone(),
                    request_id: None,
                    started_at: chrono::Utc::now().fixed_offset(),
                },
                self.turn_execution_owner_id.as_ref(),
            )
            .await
        {
            Ok(binding) => binding,
            Err(error) => {
                if task_subscription_dispatch.is_some() {
                    // The initial receipt or runtime history can recover the
                    // accepted request after the Task ownership lease expires.
                    warn!(%error, "could not confirm initial Task CLI activation; leaving it to Task recovery");
                    self.release_cli_runtime_session_turn_lease(&pioneer_turn_id)
                        .await;
                    return;
                }
                let _ = cli_session
                    .terminal_mcp_turn(pioneer_turn_id.as_str())
                    .await;
                self.fail_initial_cli_runtime_turn_attempt(
                    outcome.started_notification.turn.id.as_str(),
                    format!("failed to persist native CLI runtime owner: {error:#}"),
                )
                .await;
                self.mark_turn_blocked_with_transition(
                    outcome.started_notification.thread_id.clone(),
                    outcome.started_notification.turn.id.clone(),
                    format!("failed to persist CLI runtime native turn id: {error:#}"),
                    Some(transition.clone()),
                )
                .await;
                let _ = cli_session
                    .interrupt_turn(Some(native_thread_id.as_str()), Some(native_turn_id.as_str()))
                    .await;
                return;
            }
        };
        // A provider context is resumable only after start_turn returned a
        // native turn and that exact ownership was made durable. Persisting
        // earlier could suppress bootstrap after cancellation or transport
        // failure; persisting later would resend the accepted user input after
        // a Gateway restart.
        if let Err(error) = crate::cli_runtime::thread_binding::record_cli_runtime_context_receipt(
            self.crud_store.as_ref(),
            turn_binding.continuation_thread_id.as_str(),
            native_thread_id.as_str(),
            outcome.started_notification.turn.id.as_str(),
            outcome.started_notification.turn.message_revision,
            outcome.started_notification.turn.message_deleted,
            (turn_binding.thread_id != turn_binding.continuation_thread_id)
                .then_some(continuation_head)
                .flatten(),
            chrono::Utc::now().fixed_offset(),
        )
        .await
        {
            if guarded_deferred {
                warn!(%error, "deferred Task CLI preparation requires recovery");
                self.release_cli_runtime_session_turn_lease(&pioneer_turn_id)
                    .await;
                return;
            }
            let _ = cli_session
                .terminal_mcp_turn(pioneer_turn_id.as_str())
                .await;
            self.fail_initial_cli_runtime_turn_attempt(
                turn_binding.turn_id.as_str(),
                format!("failed to confirm CLI context delivery: {error:#}"),
            )
            .await;
            self.mark_turn_blocked_with_transition(
                outcome.started_notification.thread_id.clone(),
                outcome.started_notification.turn.id.clone(),
                format!("failed to confirm CLI runtime context delivery: {error:#}"),
                Some(transition.clone()),
            )
            .await;
            let _ = cli_session
                .interrupt_turn(
                    Some(native_thread_id.as_str()),
                    Some(native_turn_id.as_str()),
                )
                .await;
            return;
        }
        self.notify_semantic_timeline_turn_state_changed(
            turn_binding.workspace_id.as_str(),
            turn_binding.thread_id.as_str(),
            turn_binding.turn_id.as_str(),
        )
        .await;
        let attempt = match self
            .crud_store
            .latest_cli_runtime_turn_attempt(outcome.started_notification.turn.id.as_str())
            .await
        {
            Ok(Some(attempt)) => attempt,
            Ok(None) => {
                let _ = cli_session
                    .terminal_mcp_turn(pioneer_turn_id.as_str())
                    .await;
                self.mark_turn_blocked_with_transition(
                    outcome.started_notification.thread_id.clone(),
                    outcome.started_notification.turn.id.clone(),
                    "CLI runtime native turn started without a durable attempt".to_owned(),
                    Some(transition.clone()),
                )
                .await;
                let _ = cli_session
                    .interrupt_turn(
                        Some(native_thread_id.as_str()),
                        Some(native_turn_id.as_str()),
                    )
                    .await;
                return;
            }
            Err(error) => {
                let _ = cli_session
                    .terminal_mcp_turn(pioneer_turn_id.as_str())
                    .await;
                self.mark_turn_blocked_with_transition(
                    outcome.started_notification.thread_id.clone(),
                    outcome.started_notification.turn.id.clone(),
                    format!("failed to load CLI runtime attempt after native start: {error:#}"),
                    Some(transition.clone()),
                )
                .await;
                let _ = cli_session
                    .interrupt_turn(
                        Some(native_thread_id.as_str()),
                        Some(native_turn_id.as_str()),
                    )
                    .await;
                return;
            }
        };
        if let Err(error) = self
            .publish_cli_runtime_attempt_window_started(&session_instance, &turn_binding, &attempt)
            .await
        {
            if guarded_deferred {
                warn!(%error, "deferred Task CLI window requires recovery");
                self.release_cli_runtime_session_turn_lease(&pioneer_turn_id)
                    .await;
                return;
            }
            let _ = cli_session
                .terminal_mcp_turn(pioneer_turn_id.as_str())
                .await;
            self.fail_cli_runtime_turn_attempt(
                attempt.id.as_str(),
                format!("failed to open CLI runtime execution window: {error:#}"),
            )
            .await;
            self.mark_turn_blocked_with_transition(
                outcome.started_notification.thread_id.clone(),
                outcome.started_notification.turn.id.clone(),
                format!("failed to open CLI runtime execution window: {error:#}"),
                Some(transition.clone()),
            )
            .await;
            let _ = cli_session
                .interrupt_turn(
                    Some(native_thread_id.as_str()),
                    Some(native_turn_id.as_str()),
                )
                .await;
            return;
        }
        if guarded_deferred {
            match self
                .send_initial_deferred_cli_prompt(
                    &*cli_session,
                    &mut pending_session,
                    &turn_binding,
                    &attempt.id,
                    &native_turn_id,
                )
                .await
            {
                Ok(true) => {}
                result => {
                    if let Err(error) = result {
                        warn!(%error, "deferred Task CLI dispatch requires recovery");
                    }
                    let _ = cli_session.terminal_mcp_turn(&pioneer_turn_id).await;
                    self.release_cli_runtime_session_turn_lease(&pioneer_turn_id)
                        .await;
                    return;
                }
            }
        } else if let Err(error) = cli_session
            .activate_mcp_turn(
                pioneer_turn_id.as_str(),
                native_thread_id.as_str(),
                native_turn_id.as_str(),
            )
            .await
        {
            let _ = cli_session
                .terminal_mcp_turn(pioneer_turn_id.as_str())
                .await;
            self.fail_cli_runtime_turn_attempt(
                attempt.id.as_str(),
                format!("failed to activate CLI MCP turn lease: {error:#}"),
            )
            .await;
            let _ = cli_session
                .interrupt_turn(
                    Some(native_thread_id.as_str()),
                    Some(native_turn_id.as_str()),
                )
                .await;
            self.mark_turn_blocked_with_transition(
                outcome.started_notification.thread_id.clone(),
                pioneer_turn_id,
                format!("failed to activate CLI MCP turn lease: {error:#}"),
                Some(transition.clone()),
            )
            .await;
            return;
        }
        pending_session.dispatched();
        // Native admission and MCP activation are complete. Buffered events
        // enter through the ordinary consumer, which owns its terminal transition.
        drop(deferred_launch_guards);
        drop(transition);
        if let Some((run_id, _)) = task_subscription_dispatch {
            self.heartbeat_admitted_subscription_cli(
                &run_id,
                &outcome.started_notification.thread_id,
                &pioneer_turn_id,
            )
            .await;
        }
        if turn_binding.runtime_kind == "codex" {
            self.bind_buffered_codex_root_execution_segments(
                &session_instance,
                native_thread_id.as_str(),
            )
            .await;
        }
        self.flush_cli_runtime_events_for_native_turn(
            &session_instance,
            native_thread_id.as_str(),
            native_turn_id.as_str(),
        )
        .await;
    }

    async fn publish_cli_runtime_attempt_window_started(
        &self,
        session_instance: &crate::cli_runtime::session_instance::CliSessionInstanceId,
        binding: &pioneer_crud::CliRuntimeTurnBindingRecord,
        attempt: &pioneer_crud::CliRuntimeTurnAttemptRecord,
    ) -> anyhow::Result<()> {
        let window_index = attempt
            .execution_window_index
            .context("CLI runtime attempt has no execution window index")?;
        let mut latest = self
            .crud_store
            .latest_turn_execution_window(binding.turn_id.as_str())
            .await?;
        if let Some(previous) = latest.as_ref()
            && previous.window_index.checked_add(1) == Some(window_index)
            && previous.status == pioneer_protocol::ExecutionWindowStatus::Checkpointed
        {
            let checkpoint = self
                .crud_store
                .latest_turn_execution_checkpoint_for_turn(binding.turn_id.as_str())
                .await?
                .context("CLI runtime recovery has no durable execution checkpoint")?;
            if checkpoint.window_id != previous.id {
                anyhow::bail!(
                    "CLI runtime recovery checkpoint `{}` does not belong to the latest execution window `{}`",
                    checkpoint.id,
                    previous.id
                );
            }
            let previous_runtime_window_id = previous
                .metadata_json
                .get("runtimeWindowId")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned)
                .unwrap_or_else(|| format!("{}:window:{}", binding.turn_id, previous.window_index));
            let continued_at_unix_ms = chrono::Utc::now()
                .timestamp_millis()
                .max(
                    previous
                        .completed_at
                        .unwrap_or(previous.updated_at)
                        .timestamp_millis(),
                )
                .max(checkpoint.created_at.timestamp_millis());
            self.publish_cli_runtime_durable_and_wait(
                session_instance,
                AgentDurableEvent::TurnExecutionWindowContinued {
                    notification: pioneer_protocol::TurnExecutionWindowContinuedNotification {
                        workspace_id: binding.workspace_id.clone(),
                        thread_id: binding.thread_id.clone(),
                        turn_id: binding.turn_id.clone(),
                        window_id: attempt.id.clone(),
                        window_index,
                        status: pioneer_protocol::ExecutionWindowStatus::Continued,
                        previous_window_id: previous_runtime_window_id,
                        previous_window_index: previous.window_index,
                        checkpoint_id: checkpoint.id,
                        continued_at_unix_ms,
                    },
                },
            )
            .await
            .map_err(|error| anyhow::anyhow!("failed to continue execution window: {error}"))?;
            latest = self
                .crud_store
                .latest_turn_execution_window(binding.turn_id.as_str())
                .await?;
        }
        if let Some(latest) = latest.as_ref() {
            if latest.window_index == window_index {
                let owns_window = latest.status == pioneer_protocol::ExecutionWindowStatus::Running
                    && latest
                        .metadata_json
                        .get("runtimeWindowId")
                        .and_then(serde_json::Value::as_str)
                        == Some(attempt.id.as_str());
                let was_continued = latest
                    .metadata_json
                    .get("createdByContinuationCheckpointId")
                    .and_then(serde_json::Value::as_str)
                    .is_some();
                if owns_window && !was_continued {
                    return Ok(());
                }
                if !owns_window {
                    anyhow::bail!(
                        "CLI runtime attempt window {window_index} is already owned by another execution"
                    );
                }
            }
            if latest.window_index >= window_index {
                let owns_continued_window = latest.window_index == window_index
                    && latest.status == pioneer_protocol::ExecutionWindowStatus::Running
                    && latest
                        .metadata_json
                        .get("runtimeWindowId")
                        .and_then(serde_json::Value::as_str)
                        == Some(attempt.id.as_str())
                    && latest
                        .metadata_json
                        .get("createdByContinuationCheckpointId")
                        .and_then(serde_json::Value::as_str)
                        .is_some();
                if !owns_continued_window {
                    anyhow::bail!(
                        "CLI runtime attempt window {window_index} is behind stored window {}",
                        latest.window_index
                    );
                }
            }
        }
        let started_at = latest
            .as_ref()
            .filter(|window| window.window_index == window_index)
            .map(|window| window.started_at.timestamp_millis())
            .unwrap_or_else(|| {
                attempt
                    .started_at
                    .unwrap_or(attempt.created_at)
                    .timestamp_millis()
            });
        self.publish_cli_runtime_durable_and_wait(
            session_instance,
            AgentDurableEvent::TurnExecutionWindowStarted {
                notification: pioneer_protocol::TurnExecutionWindowStartedNotification {
                    workspace_id: binding.workspace_id.clone(),
                    thread_id: binding.thread_id.clone(),
                    turn_id: binding.turn_id.clone(),
                    window_id: attempt.id.clone(),
                    window_index,
                    status: pioneer_protocol::ExecutionWindowStatus::Running,
                    started_at_unix_ms: started_at,
                },
            },
        )
        .await
        .map_err(|error| anyhow::anyhow!("failed to commit execution window: {error}"))
    }

    async fn fail_initial_cli_runtime_turn_attempt(&self, turn_id: &str, reason: String) {
        match self
            .crud_store
            .latest_cli_runtime_turn_attempt(turn_id)
            .await
        {
            Ok(Some(attempt))
                if attempt.status.is_active() && attempt.recovery_attempt_id.is_none() =>
            {
                self.fail_cli_runtime_turn_attempt(attempt.id.as_str(), reason)
                    .await;
            }
            Ok(_) => {}
            Err(error) => {
                warn!(
                    turn_id,
                    error = %format!("{error:#}"),
                    "failed to load CLI runtime attempt while recording start failure"
                );
            }
        }
    }

    pub(super) async fn fail_cli_runtime_turn_attempt(&self, attempt_id: &str, reason: String) {
        match self
            .crud_store
            .mark_cli_runtime_turn_attempt_terminal(
                attempt_id,
                pioneer_crud::CliRuntimeTurnAttemptStatus::Failed,
                Some(reason),
                chrono::Utc::now().fixed_offset(),
            )
            .await
        {
            Ok(true) | Ok(false) => {}
            Err(error) => {
                warn!(
                    attempt_id,
                    error = %format!("{error:#}"),
                    "failed to terminalize CLI runtime attempt after start failure"
                );
            }
        }
    }

    /// Reconstructs the exact durable process contract for every CLI runtime
    /// continuation. No caller may substitute process cwd, Gateway cwd, `/`,
    /// current MCP selection, or default session options.
    pub(super) async fn restore_cli_runtime_launch_spec(
        &self,
        requested_binding: &pioneer_crud::CliRuntimeTurnBindingRecord,
    ) -> CliRuntimeLaunchSpecRestore {
        let binding = match self
            .crud_store
            .get_cli_runtime_turn_binding(requested_binding.turn_id.as_str())
            .await
        {
            Ok(Some(binding)) => binding,
            Ok(None) => {
                return CliRuntimeLaunchSpecRestore::InvalidBinding {
                    diagnostic: format!(
                        "CLI runtime turn `{}` has no durable launch binding",
                        requested_binding.turn_id
                    ),
                };
            }
            Err(error) => {
                return CliRuntimeLaunchSpecRestore::Unavailable {
                    diagnostic: format!("failed to load durable CLI runtime binding: {error:#}"),
                };
            }
        };
        if binding.thread_id != requested_binding.thread_id
            || binding.continuation_thread_id != requested_binding.continuation_thread_id
            || binding.workspace_id != requested_binding.workspace_id
            || binding.runtime_id != requested_binding.runtime_id
            || binding.runtime_kind != requested_binding.runtime_kind
            || binding.native_thread_id != requested_binding.native_thread_id
        {
            return CliRuntimeLaunchSpecRestore::InvalidBinding {
                diagnostic: format!(
                    "CLI runtime turn binding `{}` changed execution identity",
                    binding.turn_id
                ),
            };
        }

        let encoded_authority = match self
            .crud_store
            .get_turn_execution_authorization_context(binding.turn_id.as_str())
            .await
        {
            Ok(Some(encoded)) => encoded,
            Ok(None) => {
                return CliRuntimeLaunchSpecRestore::InvalidBinding {
                    diagnostic: format!(
                        "CLI runtime turn `{}` has no durable authorization context",
                        binding.turn_id
                    ),
                };
            }
            Err(error) => {
                return CliRuntimeLaunchSpecRestore::Unavailable {
                    diagnostic: format!(
                        "failed to load CLI runtime authorization context: {error:#}"
                    ),
                };
            }
        };
        let authorization_context =
            match crate::authorization::ExecutionAuthorizationContext::from_persisted_json(
                encoded_authority.as_str(),
            ) {
                Ok(context) => context,
                Err(error) => {
                    return CliRuntimeLaunchSpecRestore::InvalidBinding {
                        diagnostic: format!(
                            "CLI runtime turn `{}` has an invalid durable authorization context: {error:#}",
                            binding.turn_id
                        ),
                    };
                }
            };
        let policy_revision = match self.current_authorization_revision().await {
            Ok(revision) => revision,
            Err(error) => {
                return CliRuntimeLaunchSpecRestore::Unavailable {
                    diagnostic: format!(
                        "CLI runtime continuation policy generation is unavailable: {error:#}"
                    ),
                };
            }
        };
        if let Err(error) = self
            .execution_leases
            .revalidate_for_turn(
                self.crud_store.as_ref(),
                &authorization_context,
                binding.workspace_id.as_str(),
                binding.thread_id.as_str(),
                binding.turn_id.as_str(),
                crate::authorization::ResourceAction::CliRuntimeUse,
                policy_revision,
            )
            .await
        {
            return CliRuntimeLaunchSpecRestore::InvalidBinding {
                diagnostic: format!(
                    "CLI runtime continuation authority is no longer active: {error:#}"
                ),
            };
        }

        let runtime_kind = match binding.runtime_kind.as_str() {
            "codex" => CLIAgentRuntimeKind::Codex,
            "claude" => CLIAgentRuntimeKind::Claude,
            "opencode" => CLIAgentRuntimeKind::OpenCode,
            "acp" => CLIAgentRuntimeKind::Acp,
            other => {
                return CliRuntimeLaunchSpecRestore::InvalidBinding {
                    diagnostic: format!("unsupported durable CLI runtime kind `{other}`"),
                };
            }
        };
        if let Err(error) = authorization_context.verify_cli_runtime_projection(
            binding.workspace_id.as_str(),
            binding.runtime_id.as_str(),
            runtime_kind,
        ) {
            return CliRuntimeLaunchSpecRestore::InvalidBinding {
                diagnostic: format!(
                    "CLI runtime identity differs from its immutable authorization projection: {error:#}"
                ),
            };
        }
        let native_event_budget =
            match authorization_context.effective_native_event_resource_budget() {
                Ok(budget) => budget,
                Err(error) => {
                    return CliRuntimeLaunchSpecRestore::InvalidBinding {
                        diagnostic: format!(
                            "CLI runtime native-event contract cannot be restored: {error:#}"
                        ),
                    };
                }
            };

        let security_snapshot = match self
            .crud_store
            .get_turn_execution_security_snapshot(binding.turn_id.as_str())
            .await
        {
            Ok(Some(record)) => record.snapshot,
            Ok(None) => {
                return CliRuntimeLaunchSpecRestore::InvalidBinding {
                    diagnostic: format!(
                        "CLI runtime turn `{}` has no durable execution security snapshot",
                        binding.turn_id
                    ),
                };
            }
            Err(error) => {
                return CliRuntimeLaunchSpecRestore::Unavailable {
                    diagnostic: format!(
                        "failed to load CLI runtime execution security snapshot: {error:#}"
                    ),
                };
            }
        };
        if security_snapshot.schema_version
            != pioneer_protocol::TURN_EXECUTION_SECURITY_SNAPSHOT_SCHEMA_VERSION
            || security_snapshot.version == 0
        {
            return CliRuntimeLaunchSpecRestore::InvalidBinding {
                diagnostic: "CLI runtime execution security snapshot has an unsupported identity"
                    .to_owned(),
            };
        }
        let native_cwd = security_snapshot.sandbox.cwd.trim().to_owned();
        if native_cwd.is_empty() || !std::path::Path::new(native_cwd.as_str()).is_absolute() {
            return CliRuntimeLaunchSpecRestore::InvalidBinding {
                diagnostic:
                    "CLI runtime execution security snapshot has no absolute working directory"
                        .to_owned(),
            };
        }
        if binding.cwd.as_deref() != Some(native_cwd.as_str()) {
            return CliRuntimeLaunchSpecRestore::InvalidBinding {
                diagnostic: format!(
                    "CLI runtime turn `{}` working directory differs from its immutable security snapshot",
                    binding.turn_id
                ),
            };
        }

        let sandbox = match binding
            .sandbox_json
            .as_deref()
            .map(pioneer_crud::deserialize_cli_runtime_json)
            .transpose()
        {
            Ok(sandbox) => sandbox,
            Err(error) => {
                return CliRuntimeLaunchSpecRestore::InvalidBinding {
                    diagnostic: format!("durable CLI runtime sandbox is invalid: {error:#}"),
                };
            }
        };
        let permissions = matches!(runtime_kind, CLIAgentRuntimeKind::Codex).then(|| {
            crate::cli_runtime::permissions::codex_permissions_profile_for_security_snapshot(
                &security_snapshot,
            )
            .to_owned()
        });

        let skill_bindings = match self
            .crud_store
            .find_turn_skill_bindings(binding.turn_id.as_str())
            .await
        {
            Ok(bindings) => bindings,
            Err(error) => {
                return CliRuntimeLaunchSpecRestore::Unavailable {
                    diagnostic: format!(
                        "failed to load frozen CLI runtime skill projection: {error:#}"
                    ),
                };
            }
        };
        if !skill_bindings.is_empty()
            && let Err(error) = self
                .revalidate_persisted_turn_skill_projection(
                    binding.thread_id.as_str(),
                    binding.turn_id.as_str(),
                )
                .await
        {
            return CliRuntimeLaunchSpecRestore::InvalidBinding {
                diagnostic: format!(
                    "CLI runtime skill projection is no longer authorized: {error:#}"
                ),
            };
        }

        let projection_exists = match self
            .crud_store
            .get_cli_runtime_instruction_projection(binding.turn_id.as_str())
            .await
        {
            Ok(Some(_)) => true,
            Ok(None) => false,
            Err(error) => {
                return CliRuntimeLaunchSpecRestore::Unavailable {
                    diagnostic: format!(
                        "failed to load frozen CLI runtime instruction projection: {error:#}"
                    ),
                };
            }
        };
        if !projection_exists {
            return CliRuntimeLaunchSpecRestore::InvalidBinding {
                diagnostic: format!(
                    "CLI runtime turn `{}` has no frozen instruction projection",
                    binding.turn_id
                ),
            };
        }
        let elevated_instructions = match crate::cli_runtime::instruction_projection::load_cli_runtime_instruction_projection(
            self.crud_store.as_ref(),
            binding.turn_id.as_str(),
            runtime_kind,
        )
        .await
        {
            Ok(projection) => projection,
            Err(error) => {
                return CliRuntimeLaunchSpecRestore::InvalidBinding {
                    diagnostic: format!(
                        "CLI runtime frozen instruction projection is invalid: {error:#}"
                    ),
                };
            }
        };

        let runtime = match self.load_cli_runtime_instances() {
            Ok(runtimes) => match runtimes
                .into_iter()
                .find(|runtime| runtime.id == binding.runtime_id)
            {
                Some(runtime) => runtime,
                None => {
                    return CliRuntimeLaunchSpecRestore::InvalidBinding {
                        diagnostic: format!(
                            "configured CLI runtime `{}` for continuation is missing",
                            binding.runtime_id
                        ),
                    };
                }
            },
            Err(error) => {
                return CliRuntimeLaunchSpecRestore::Unavailable {
                    diagnostic: format!("CLI runtime configuration is unavailable: {error:#}"),
                };
            }
        };
        if !runtime.enabled {
            return CliRuntimeLaunchSpecRestore::InvalidBinding {
                diagnostic: format!("CLI runtime `{}` is disabled", runtime.id),
            };
        }
        if !cli_runtime_kind_matches_config(runtime_kind, runtime.kind) {
            return CliRuntimeLaunchSpecRestore::InvalidBinding {
                diagnostic: format!(
                    "CLI runtime `{}` kind differs from its durable turn binding",
                    runtime.id
                ),
            };
        }

        let proxy_url = match self
            .prepare_cli_runtime_proxy_url(
                binding.workspace_id.as_str(),
                binding.runtime_id.as_str(),
            )
            .await
        {
            Ok(proxy_url) => proxy_url,
            Err(error) => {
                return CliRuntimeLaunchSpecRestore::Unavailable {
                    diagnostic: format!(
                        "CLI runtime proxy environment cannot be reconstructed: {error:#}"
                    ),
                };
            }
        };
        let authorization_scope_fingerprint =
            match cli_runtime_session_authorization_scope_fingerprint(
                &authorization_context,
                &security_snapshot,
            ) {
                Ok(fingerprint) => fingerprint,
                Err(error) => {
                    return CliRuntimeLaunchSpecRestore::InvalidBinding {
                        diagnostic: format!(
                            "CLI runtime continuation authorization scope is invalid: {error:#}"
                        ),
                    };
                }
            };
        let plugin_selection = match super::packages::validate_cli_plugin_selection(
            self.crud_store.as_ref(),
            binding.workspace_id.as_str(),
            binding.turn_id.as_str(),
        )
        .await
        {
            Ok(selection) => selection,
            Err(error) => {
                return CliRuntimeLaunchSpecRestore::InvalidBinding {
                    diagnostic: format!("CLI plugin continuation authority is invalid: {error:#}"),
                };
            }
        };
        let needs_skill_launch_options =
            runtime_kind == CLIAgentRuntimeKind::Claude || plugin_selection.is_some();
        let selected_skills =
            if needs_skill_launch_options || runtime_kind == CLIAgentRuntimeKind::Acp {
                let frozen_bindings = skill_bindings
                    .iter()
                    .map(|binding| pioneer_protocol::TurnSkillBinding {
                        skill_id: binding.skill_id.clone(),
                        skill_owner: binding.skill_owner.clone(),
                        skill_slug: binding.skill_slug.clone(),
                        skill_version: binding.skill_version.clone(),
                        fingerprint: binding.fingerprint.clone(),
                        source_kind: binding.source_kind.clone(),
                        resolved_reason: binding.resolved_reason.clone(),
                    })
                    .collect::<Vec<_>>();
                let receipt_path = self
                    .artifact_runtime_home
                    .join(pioneer_skills::EXTERNAL_RUNTIME_RECEIPT_FILE_NAME);
                match crate::cli_runtime::skills::restore_cli_runtime_selected_skills(
                    &runtime,
                    runtime_kind,
                    frozen_bindings.as_slice(),
                    receipt_path.as_path(),
                    plugin_selection.as_ref(),
                ) {
                    Ok(selected) if needs_skill_launch_options => selected,
                    Ok(_) => Vec::new(),
                    Err(error) => {
                        return CliRuntimeLaunchSpecRestore::InvalidBinding {
                            diagnostic: format!(
                                "failed to restore exact CLI skill projection: {error:#}"
                            ),
                        };
                    }
                }
            } else {
                Vec::new()
            };
        let session_options = crate::cli_runtime::manager::CLIAgentRuntimeSessionStartOptions {
            plugin_selection,
            cwd: Some(std::path::PathBuf::from(native_cwd.as_str())),
            approval_policy: binding.approval_policy.clone(),
            authorization_scope_fingerprint: Some(authorization_scope_fingerprint),
            env: crate::cli_runtime::config::proxy_env(proxy_url.as_deref()),
            selected_skills,
            elevated_instructions: matches!(
                runtime_kind,
                CLIAgentRuntimeKind::Claude | CLIAgentRuntimeKind::Acp
            )
            .then_some(elevated_instructions.clone()),
            ..Default::default()
        };
        let (max_tools, max_total_schema_bytes) = self.mcp_service.projection_limit_values();
        let mcp = match crate::cli_runtime::mcp::recovery::restore_cli_mcp_session_launch(
            self.crud_store.as_ref(),
            self.mcp_service.as_ref(),
            &binding,
            runtime_kind,
            crate::turn_mcp::McpProjectionLimits {
                max_tools,
                max_total_schema_bytes,
                ..crate::turn_mcp::McpProjectionLimits::default()
            },
        )
        .await
        {
            Ok(mcp) => mcp,
            Err(
                crate::cli_runtime::mcp::recovery::CliMcpSessionLaunchRestoreError::Unavailable(
                    error,
                ),
            ) => {
                return CliRuntimeLaunchSpecRestore::Unavailable {
                    diagnostic: format!(
                        "frozen CLI runtime MCP projection is temporarily unavailable: {error:#}"
                    ),
                };
            }
            Err(crate::cli_runtime::mcp::recovery::CliMcpSessionLaunchRestoreError::Invalid(
                error,
            )) => {
                return CliRuntimeLaunchSpecRestore::InvalidBinding {
                    diagnostic: format!("frozen CLI runtime MCP projection is invalid: {error:#}"),
                };
            }
        };
        let launch_spec = match runtime_kind {
            CLIAgentRuntimeKind::Codex => {
                crate::cli_runtime::continuation::CliSessionLaunchSpec::codex(
                    session_options,
                    mcp,
                    Some(binding.native_thread_id.clone()),
                )
                .with_native_event_budget(native_event_budget)
            }
            CLIAgentRuntimeKind::Claude => {
                let provider_session_id =
                    match uuid::Uuid::parse_str(binding.native_thread_id.as_str()) {
                        Ok(provider_session_id) if !provider_session_id.is_nil() => {
                            provider_session_id
                        }
                        _ => {
                            return CliRuntimeLaunchSpecRestore::InvalidBinding {
                                diagnostic:
                                    "durable Claude continuation identity is not a non-nil UUID"
                                        .to_owned(),
                            };
                        }
                    };
                crate::cli_runtime::continuation::CliSessionLaunchSpec::claude_resume(
                    session_options,
                    mcp,
                    provider_session_id,
                )
                .with_native_event_budget(native_event_budget)
            }
            CLIAgentRuntimeKind::Acp => {
                crate::cli_runtime::continuation::CliSessionLaunchSpec::acp(
                    session_options,
                    mcp,
                    Some(binding.native_thread_id.clone()),
                    binding.model.as_deref(),
                )
                .with_native_event_budget(native_event_budget)
            }
            CLIAgentRuntimeKind::OpenCode => {
                crate::cli_runtime::continuation::CliSessionLaunchSpec::opencode(
                    session_options,
                    mcp,
                    Some(binding.native_thread_id.clone()),
                )
                .with_native_event_budget(native_event_budget)
            }
        };
        let session_key = match crate::cli_runtime::manager::CLIAgentRuntimeSessionKey::new(
            binding.workspace_id.as_str(),
            binding.runtime_id.as_str(),
            binding.continuation_thread_id.as_str(),
        ) {
            Ok(key) => key,
            Err(error) => {
                return CliRuntimeLaunchSpecRestore::InvalidBinding {
                    diagnostic: format!(
                        "durable CLI runtime session identity is invalid: {error:#}"
                    ),
                };
            }
        };

        CliRuntimeLaunchSpecRestore::Ready(RestoredCliRuntimeLaunchSpec {
            binding,
            runtime_kind,
            runtime,
            session_key,
            launch_spec,
            native_cwd,
            sandbox,
            permissions,
            elevated_instructions,
        })
    }

    // Both recovery paths must restore control before reporting success or
    // taking an idempotent running-attempt exit. Database reads inherit the
    // caller's reconciliation scope and finish before notification fanout.
    pub(super) async fn restore_cli_runtime_recovery_turn_snapshot(
        &self,
        binding: &pioneer_crud::CliRuntimeTurnBindingRecord,
    ) -> Result<(), CliRuntimeRecoveryStartFailure> {
        let Some((workspace_id, turn)) = self
            .crud_store
            .get_turn(binding.thread_id.as_str(), binding.turn_id.as_str())
            .await?
        else {
            return Err(CliRuntimeRecoveryStartFailure::InvalidBinding {
                diagnostic: format!("Pioneer turn `{}` is missing", binding.turn_id),
            });
        };
        if workspace_id != binding.workspace_id {
            return Err(CliRuntimeRecoveryStartFailure::InvalidBinding {
                diagnostic: "saved Pioneer turn belongs to a different workspace".into(),
            });
        }
        if turn.status != TurnStatus::InProgress {
            return Err(CliRuntimeRecoveryStartFailure::InvalidBinding {
                diagnostic: format!(
                    "Pioneer turn `{}` is `{}` and cannot restore CLI recovery",
                    binding.turn_id,
                    format!("{:?}", turn.status).to_ascii_lowercase()
                ),
            });
        }
        // Recovery continues the original Pioneer Turn, but after a Gateway
        // restart thread/start may have loaded only an idle, turnless seed.
        // The caller holds the CLI session transition gate shared with
        // cancellation and terminal delivery. Existing subscribers need
        // a domain snapshot; execution-window/native events cannot restore it.
        self.ensure_runtime_turn_loaded_for_lifecycle(
            binding.workspace_id.as_str(),
            binding.thread_id.as_str(),
            &turn,
        )
        .await?;
        let thread = self
            .thread_manager
            .thread_get(binding.thread_id.as_str())
            .await
            .context("recovered Pioneer thread is not loaded")?;
        if thread.workspace_id != binding.workspace_id {
            return Err(CliRuntimeRecoveryStartFailure::InvalidBinding {
                diagnostic: "recovered Pioneer thread belongs to a different workspace".into(),
            });
        }
        let current_turn = thread
            .turns
            .iter()
            .find(|turn| turn.id == binding.turn_id)
            .context("recovered Pioneer turn is not loaded")?;
        let current_status = current_turn.status;
        // Publish the current merged runtime state, never the saved running
        // seed: restoration deliberately preserves a turn already finalized
        // in memory, along with other turns and authenticated subscribers.
        self.send_notification_to_thread_subscribers(
            binding.thread_id.as_str(),
            events::THREAD_UPDATED,
            &ThreadUpdatedNotification {
                thread,
                placement: None,
            },
        )
        .await;
        if current_status != TurnStatus::InProgress {
            return Err(CliRuntimeRecoveryStartFailure::InvalidBinding {
                diagnostic: format!(
                    "Pioneer turn `{}` is no longer running in memory",
                    binding.turn_id
                ),
            });
        }
        Ok(())
    }

    async fn dispatch_initial_task_cli_turn(
        &self,
        session: &dyn crate::cli_runtime::manager::CLIAgentRuntimeSession,
        pending_session: &mut PendingCliSession,
        turn_id: &str,
        params: crate::cli_runtime::manager::CLIAgentRuntimeTurnStartParams,
        timeout: std::time::Duration,
    ) -> anyhow::Result<Option<crate::cli_runtime::manager::CLIAgentRuntimeTurnStartSnapshot>> {
        #[cfg(test)]
        if self
            .completed_history_preparation_barrier
            .cut_if_armed("__task_initial_cli_after_run_started__")
            .await
        {
            return Ok(None);
        }

        let binding = self
            .crud_store
            .get_cli_runtime_turn_binding_control(turn_id)
            .await?
            .context("initial CLI binding disappeared before dispatch")?;
        let attempt = self
            .crud_store
            .latest_cli_runtime_turn_attempt(turn_id)
            .await?
            .context("initial CLI attempt disappeared before dispatch")?;
        anyhow::ensure!(
            params.native_thread_id == binding.native_thread_id,
            "initial CLI dispatch has a different native thread"
        );

        let deferred_turn_id = self
            .crud_store
            .task_initial_cli_deferred_turn(&attempt.id)
            .await?;
        if session.defers_turn_until_mcp_activation() {
            anyhow::ensure!(
                pioneer_crud::CrudStore::supports_task_initial_cli_deferred(&binding.runtime_kind),
                "unexpected deferred Task CLI runtime"
            );
            let native_turn_id = match deferred_turn_id {
                Some(id) => id,
                None => {
                    let id = format!("msg_{}", uuid::Uuid::new_v4().simple());
                    let event = task_initial_cli_event(
                        &binding,
                        &attempt.id,
                        pioneer_crud::CrudStore::TASK_INITIAL_CLI_DEFERRED,
                        Some(id.clone()),
                    );
                    self.crud_store
                        .append_cli_runtime_native_event_if_absent(event)
                        .await?;
                    id
                }
            };
            anyhow::ensure!(
                binding
                    .native_turn_id
                    .as_ref()
                    .is_none_or(|bound| bound == &native_turn_id),
                "deferred Task CLI preparation has a different native ID"
            );
            let prepared = session
                .prepare_deferred_turn(params, timeout, &native_turn_id)
                .await?;
            anyhow::ensure!(
                prepared.native_thread_id == binding.native_thread_id
                    && prepared.native_turn_id == native_turn_id,
                "deferred Task CLI preparation returned a different native owner"
            );
            #[cfg(test)]
            if self
                .completed_history_preparation_barrier
                .cut_if_armed("__task_initial_cli_deferred_before_binding__")
                .await
            {
                return Ok(None);
            }
            return Ok(Some(prepared));
        }
        anyhow::ensure!(
            deferred_turn_id.is_none(),
            "deferred Task CLI preparation is unavailable"
        );
        let event = task_initial_cli_event(&binding, &attempt.id, TASK_INITIAL_CLI_DISPATCH, None);
        if !self
            .crud_store
            .reserve_task_initial_cli_dispatch(
                &attempt.id,
                self.turn_execution_owner_id.as_ref(),
                event,
            )
            .await?
        {
            return Ok(None);
        }
        // The durable intent prevents replay on uncertain outcomes. Retain
        // cleanup ownership until the provider confirms the handoff.
        let native = session
            .start_turn(params, timeout)
            .await
            .context("initial CLI request outcome could not be confirmed")?;
        pending_session.dispatched();
        anyhow::ensure!(
            native.native_thread_id == binding.native_thread_id
                && !native.native_turn_id.is_empty()
                && native
                    .raw
                    .get("deferredForMcpActivation")
                    .and_then(JsonValue::as_bool)
                    != Some(true),
            "initial CLI response does not confirm the expected immediate handoff"
        );
        #[cfg(test)]
        if self
            .completed_history_preparation_barrier
            .cut_if_armed("__task_initial_cli_before_native_receipt__")
            .await
        {
            return Ok(None);
        }
        let event = task_initial_cli_event(
            &binding,
            &attempt.id,
            TASK_INITIAL_CLI_ACCEPTED,
            Some(native.native_turn_id.clone()),
        );
        if let Err(error) = self
            .crud_store
            .append_cli_runtime_native_event_if_absent(event)
            .await
        {
            warn!(%error, "could not journal initial Task CLI response before activation");
            // Finish the normal binding using the response we still own.
        }
        #[cfg(test)]
        if self
            .completed_history_preparation_barrier
            .cut_if_armed("__task_initial_cli_after_native_receipt__")
            .await
        {
            return Ok(None);
        }
        Ok(Some(native))
    }

    async fn send_initial_deferred_cli_prompt(
        &self,
        session: &dyn crate::cli_runtime::manager::CLIAgentRuntimeSession,
        pending_session: &mut PendingCliSession,
        binding: &pioneer_crud::CliRuntimeTurnBindingRecord,
        attempt_id: &str,
        native_turn_id: &str,
    ) -> anyhow::Result<bool> {
        let intent = task_initial_cli_event(
            binding,
            attempt_id,
            TASK_INITIAL_CLI_DISPATCH,
            Some(native_turn_id.to_owned()),
        );
        let before_send = Box::pin(async {
            #[cfg(test)]
            if self
                .completed_history_preparation_barrier
                .cut_if_armed("__task_initial_cli_deferred_after_binding__")
                .await
            {
                return Ok(false);
            }
            let reserved = self
                .crud_store
                .reserve_task_initial_cli_dispatch(
                    attempt_id,
                    self.turn_execution_owner_id.as_ref(),
                    intent,
                )
                .await?;
            Ok(reserved)
        });
        if !session
            .activate_deferred_turn(
                &binding.turn_id,
                &binding.native_thread_id,
                native_turn_id,
                before_send,
            )
            .await?
        {
            return Ok(false);
        }
        pending_session.dispatched();
        #[cfg(test)]
        if self
            .completed_history_preparation_barrier
            .cut_if_armed("__task_initial_cli_deferred_after_send__")
            .await
        {
            return Ok(false);
        }
        let receipt = task_initial_cli_event(
            binding,
            attempt_id,
            TASK_INITIAL_CLI_ACCEPTED,
            Some(native_turn_id.to_owned()),
        );
        self.crud_store
            .append_cli_runtime_native_event_if_absent(receipt)
            .await?;
        Ok(true)
    }

    pub(super) async fn recover_task_initial_cli_handoff(
        &self,
        binding: &pioneer_crud::CliRuntimeTurnBindingRecord,
        run_id: &str,
        worker_id: &str,
    ) -> Result<bool, CliRuntimeRecoveryStartFailure> {
        let _launch = self
            .acquire_plugin_launch_guards(&binding.workspace_id, &binding.turn_id)
            .await?;
        let session_key = crate::cli_runtime::manager::CLIAgentRuntimeSessionKey::new(
            &binding.workspace_id,
            &binding.runtime_id,
            &binding.continuation_thread_id,
        )?;
        let transition = Arc::new(
            self.cli_runtime_session_transition_mutex(&session_key)
                .await
                .lock_owned()
                .await,
        );
        let full = self
            .crud_store
            .get_cli_runtime_turn_binding(&binding.turn_id)
            .await?
            .context("initial CLI mapping disappeared")?;
        let attempt = self
            .crud_store
            .latest_cli_runtime_turn_attempt(&binding.turn_id)
            .await?
            .context("initial CLI attempt disappeared")?;
        use pioneer_crud::CliRuntimeTurnAttemptStatus::{Running, Starting};
        let deferred_turn_id = self
            .crud_store
            .task_initial_cli_deferred_turn(&attempt.id)
            .await?;
        let prepared = match (&full.native_turn_id, attempt.status) {
            (None, Starting) => attempt.native_turn_id.is_none(),
            (Some(id), Running) => {
                pioneer_crud::CrudStore::supports_task_initial_cli_deferred(&full.runtime_kind)
                    && deferred_turn_id.as_ref() == Some(id)
                    && attempt.native_turn_id.as_ref() == Some(id)
            }
            _ => false,
        };
        if !prepared {
            return Ok(false);
        }
        if full.native_thread_id != binding.native_thread_id
            || full.runtime_id != binding.runtime_id
            || full.runtime_kind != binding.runtime_kind
            || full.workspace_id != binding.workspace_id
            || full.thread_id != binding.thread_id
            || full.continuation_thread_id != binding.continuation_thread_id
            || attempt.attempt_index != 1
            || attempt.recovery_attempt_id.is_some()
        {
            return Err(CliRuntimeRecoveryStartFailure::InvalidBinding {
                diagnostic: "initial CLI attempt changed".to_owned(),
            });
        }
        let accepted = task_initial_cli_event(&full, &attempt.id, TASK_INITIAL_CLI_ACCEPTED, None);
        let intent = task_initial_cli_event(&full, &attempt.id, TASK_INITIAL_CLI_DISPATCH, None);
        let request = if let Some(receipt) = self
            .crud_store
            .get_cli_runtime_native_event(&accepted.id)
            .await?
        {
            let Some(native_turn_id) = receipt.native_turn_id.filter(|id| !id.is_empty()) else {
                return Err(CliRuntimeRecoveryStartFailure::InvalidBinding {
                    diagnostic: "initial CLI acceptance is missing its native ID".into(),
                });
            };
            if receipt.turn_id != accepted.turn_id
                || receipt.thread_id != accepted.thread_id
                || receipt.workspace_id != accepted.workspace_id
                || receipt.runtime_id != accepted.runtime_id
                || receipt.runtime_kind != accepted.runtime_kind
                || receipt.native_thread_id != accepted.native_thread_id
                || receipt.native_method != accepted.native_method
            {
                return Err(CliRuntimeRecoveryStartFailure::InvalidBinding {
                    diagnostic: "initial CLI acceptance does not match the saved attempt".into(),
                });
            }
            if full.native_turn_id.is_some()
                && full.native_turn_id.as_ref() != Some(&native_turn_id)
            {
                return Err(CliRuntimeRecoveryStartFailure::InvalidBinding {
                    diagnostic: "deferred CLI acceptance conflicts with the native binding".into(),
                });
            }
            InitialCliRequest::Accepted(native_turn_id)
        } else if let Some(sent) = self
            .crud_store
            .get_cli_runtime_native_event(&intent.id)
            .await?
        {
            if sent.turn_id != intent.turn_id
                || sent.thread_id != intent.thread_id
                || sent.workspace_id != intent.workspace_id
                || sent.native_thread_id != intent.native_thread_id
                || sent.runtime_id != intent.runtime_id
                || sent.runtime_kind != intent.runtime_kind
                || sent.native_method != intent.native_method
                || sent.native_turn_id != deferred_turn_id
                || (deferred_turn_id.is_some() && deferred_turn_id != full.native_turn_id)
            {
                return Err(CliRuntimeRecoveryStartFailure::InvalidBinding {
                    diagnostic: "initial CLI send intent differs from the native binding".into(),
                });
            }
            InitialCliRequest::Uncertain
        } else {
            InitialCliRequest::Unsent
        };
        if full.runtime_kind == "acp" && !matches!(&request, InitialCliRequest::Unsent) {
            // ACP v1 has no durable prompt identity to look up after reconnect.
            // Adopt only exact evidence from the current generation.
            use crate::cli_runtime::manager::{
                CLIAgentRuntimeObservedTurnStatus, CLIAgentRuntimeTurnLivenessProbe,
            };
            if let Some(manager) = &self.cli_runtime_manager
                && let Some(handle) = manager.existing_session(&session_key).await
                && let Some(native_turn_id) = full.native_turn_id.as_deref()
            {
                let observed = handle
                    .session()
                    .probe_turn_liveness(&full.native_thread_id, native_turn_id)
                    .await;
                let running = matches!(
                    observed,
                    Ok(CLIAgentRuntimeTurnLivenessProbe::ConfirmedActive)
                );
                let terminal = matches!(
                    observed,
                    Ok(CLIAgentRuntimeTurnLivenessProbe::SnapshotRequired)
                ) && handle
                    .session()
                    .load_turn_snapshot(&full.native_thread_id, native_turn_id)
                    .await?
                    .is_some_and(|snapshot| {
                        snapshot.status != CLIAgentRuntimeObservedTurnStatus::InProgress
                    });
                if running || terminal {
                    // An exact active owner or terminal snapshot proves the
                    // prompt was dispatched. Make the receipt durable before
                    // handing terminal delivery to ordinary observation.
                    if matches!(&request, InitialCliRequest::Uncertain) {
                        self.crud_store
                            .append_cli_runtime_native_event_if_absent(task_initial_cli_event(
                                &full,
                                &attempt.id,
                                TASK_INITIAL_CLI_ACCEPTED,
                                Some(native_turn_id.to_owned()),
                            ))
                            .await?;
                    }
                    drop(transition);
                    self.heartbeat_admitted_subscription_cli(
                        run_id,
                        &full.thread_id,
                        &full.turn_id,
                    )
                    .await;
                    if terminal
                        && let Some((workspace, turn)) = self
                            .crud_store
                            .get_turn(&full.thread_id, &full.turn_id)
                            .await?
                        && turn.status == TurnStatus::InProgress
                        && let Err(error) = Box::pin(
                            self.reconcile_cli_runtime_turn_from_runtime(&full, &workspace, &turn),
                        )
                        .await
                    {
                        warn!(%error, "initial ACP Task terminal observation deferred");
                    }
                    return Ok(true);
                }
            }
            let reason = "initial ACP prompt outcome is unknown; saved input was not sent again";
            return if self
                .mark_turn_blocked_with_transition(
                    full.thread_id.clone(),
                    full.turn_id.clone(),
                    reason.to_owned(),
                    Some(transition),
                )
                .await
            {
                Ok(false)
            } else {
                Err(CliRuntimeRecoveryStartFailure::Unavailable {
                    diagnostic: reason.to_owned(),
                })
            };
        }
        let restored = match self.restore_cli_runtime_launch_spec(binding).await {
            CliRuntimeLaunchSpecRestore::Ready(restored) => restored,
            CliRuntimeLaunchSpecRestore::Unavailable { diagnostic } => {
                return Err(CliRuntimeRecoveryStartFailure::Unavailable { diagnostic });
            }
            CliRuntimeLaunchSpecRestore::InvalidBinding { diagnostic } => {
                return Err(CliRuntimeRecoveryStartFailure::InvalidBinding { diagnostic });
            }
        };
        self.restore_cli_runtime_recovery_turn_snapshot(&full)
            .await?;
        // The prepared provider input already contains the attachment chosen
        // for each ACP input. Read those descriptors without a new lookup.
        let mapping: JsonValue =
            serde_json::from_str(&full.input_mapping_json).map_err(anyhow::Error::from)?;
        let input = mapping
            .get("input")
            .cloned()
            .context("initial CLI mapping has no provider input")?;
        let possibly_already_running = !matches!(&request, InitialCliRequest::Unsent);
        let result = self
            .start_prepared_cli_runtime_attempt(
                restored,
                full.clone(),
                attempt,
                input,
                transition,
                None,
                Some(TaskInitialCliStart {
                    run_id,
                    worker_id,
                    deferred_turn_id,
                    request,
                }),
            )
            .await;
        if matches!(result, Ok(true)) {
            self.heartbeat_admitted_subscription_cli(run_id, &full.thread_id, &full.turn_id)
                .await;
            if possibly_already_running
                && let Some(binding) = self
                    .crud_store
                    .get_cli_runtime_turn_binding_control(&full.turn_id)
                    .await?
                && let Some((workspace, turn)) = self
                    .crud_store
                    .get_turn(&full.thread_id, &full.turn_id)
                    .await?
                && turn.status == TurnStatus::InProgress
                && let Err(error) = Box::pin(
                    self.reconcile_cli_runtime_turn_from_runtime(&binding, &workspace, &turn),
                )
                .await
            {
                warn!(%error, "initial Task CLI binding restored; native observation deferred");
            }
        }
        result
    }

    pub(super) async fn start_cli_runtime_recovery_attempt(
        &self,
        request: crate::resilience::CliRuntimeRecoveryAttemptRequest,
    ) -> Result<bool, CliRuntimeRecoveryStartFailure> {
        if self
            .crud_store
            .task_owns_initial_cli_recovery(&request.binding.thread_id, &request.binding.turn_id)
            .await?
        {
            return Err(CliRuntimeRecoveryStartFailure::Unavailable {
                diagnostic: "first dispatch belongs to the Task occurrence".to_owned(),
            });
        }
        if request.binding.runtime_kind == "acp" {
            return Err(CliRuntimeRecoveryStartFailure::InvalidBinding {
                diagnostic: "ACP cannot prove the outcome of an interrupted prompt; start a new turn to continue the session".into(),
            });
        }
        let _plugin_launch = self
            .acquire_plugin_launch_guards(
                request.binding.workspace_id.as_str(),
                request.binding.turn_id.as_str(),
            )
            .await
            .map_err(|error| CliRuntimeRecoveryStartFailure::InvalidBinding {
                diagnostic: format!("CLI recovery plugin admission failed: {error:#}"),
            })?;
        let restored = match self.restore_cli_runtime_launch_spec(&request.binding).await {
            CliRuntimeLaunchSpecRestore::Ready(restored) => restored,
            CliRuntimeLaunchSpecRestore::Unavailable { diagnostic } => {
                return Err(CliRuntimeRecoveryStartFailure::Unavailable { diagnostic });
            }
            CliRuntimeLaunchSpecRestore::InvalidBinding { diagnostic } => {
                return Err(CliRuntimeRecoveryStartFailure::InvalidBinding { diagnostic });
            }
        };
        let transition_mutex = self
            .cli_runtime_session_transition_mutex(&restored.session_key)
            .await;
        let transition = Arc::new(transition_mutex.lock_owned().await);
        let binding = restored.binding.clone();
        self.restore_cli_runtime_recovery_turn_snapshot(&binding)
            .await?;
        if let Some(existing) = self
            .crud_store
            .get_cli_runtime_turn_attempt_by_recovery_attempt(request.recovery_attempt_id.as_str())
            .await?
        {
            if existing.turn_id != request.turn_id
                || existing.recovery_job_id.as_deref() != Some(request.job_id.as_str())
                || existing.execution_window_index != Some(request.execution_window_index)
                || existing.runtime_id != binding.runtime_id
                || existing.runtime_kind != binding.runtime_kind
                || existing.native_thread_id != binding.native_thread_id
            {
                return Err(CliRuntimeRecoveryStartFailure::InvalidBinding {
                    diagnostic: format!(
                        "recovery attempt `{}` is owned by a different CLI runtime recovery",
                        request.recovery_attempt_id
                    ),
                });
            }
            match existing.status {
                pioneer_crud::CliRuntimeTurnAttemptStatus::Running
                    if existing.native_turn_id.is_some()
                        && existing.native_turn_id == binding.native_turn_id
                        && binding.status
                            == crate::cli_runtime::turn_binding::CLI_RUNTIME_TURN_STATUS_RUNNING =>
                {
                    return Ok(false);
                }
                pioneer_crud::CliRuntimeTurnAttemptStatus::Starting => {}
                status => {
                    return Err(CliRuntimeRecoveryStartFailure::InvalidBinding {
                        diagnostic: format!(
                            "CLI runtime recovery attempt `{}` is `{}` and cannot start",
                            existing.id,
                            status.as_str()
                        ),
                    });
                }
            }
        }
        if self
            .crud_store
            .has_pending_cli_runtime_terminal_event(&binding.turn_id)
            .await?
        {
            return Err(CliRuntimeRecoveryStartFailure::Unavailable {
                diagnostic: "accepted native outcome awaits delivery".into(),
            });
        }
        let terminal_source = self
            .crud_store
            .cli_runtime_turn_terminal_control_guard_by_id(&binding.turn_id)
            .await?
            .and_then(|snapshot| snapshot.terminal_event_source())
            .map(|source| {
                let id = source.terminal_delivery_id();
                (source, id, self.turn_execution_owner_id.to_string())
            });
        let recovery_authority = self
            .load_turn_execution_authorization_context(&binding.turn_id)
            .await?;
        let prepared_at = chrono::Utc::now().fixed_offset();
        let (prepared_binding, attempt) = self
            .crud_store
            .prepare_cli_runtime_recovery_turn_attempt(
                binding.turn_id.as_str(),
                pioneer_protocol::generate_id(21),
                request.job_id.clone(),
                request.recovery_attempt_id.clone(),
                request.execution_window_index,
                request.previous_failure_reason.clone(),
                prepared_at,
                terminal_source,
            )
            .await?;
        match attempt.status {
            pioneer_crud::CliRuntimeTurnAttemptStatus::Running
                if attempt.native_turn_id.is_some() =>
            {
                return Ok(false);
            }
            pioneer_crud::CliRuntimeTurnAttemptStatus::Starting => {}
            status => {
                return Err(CliRuntimeRecoveryStartFailure::InvalidBinding {
                    diagnostic: format!(
                        "CLI runtime recovery attempt `{}` is `{}` and cannot start",
                        attempt.id,
                        status.as_str()
                    ),
                });
            }
        }
        let input = crate::cli_runtime::turn_recovery::cli_runtime_recovery_turn_input(
            recovery_authority.root_thread_id(),
            &prepared_binding.thread_id,
        );
        self.start_prepared_cli_runtime_attempt(
            restored,
            prepared_binding,
            attempt,
            input,
            transition,
            None,
            None,
        )
        .await
    }

    pub(super) async fn start_prepared_cli_runtime_attempt(
        &self,
        restored: RestoredCliRuntimeLaunchSpec,
        prepared_binding: pioneer_crud::CliRuntimeTurnBindingRecord,
        attempt: pioneer_crud::CliRuntimeTurnAttemptRecord,
        mut input: JsonValue,
        transition: Arc<tokio::sync::OwnedMutexGuard<()>>,
        task_continuation_outcomes: Option<
            std::collections::BTreeSet<pioneer_agent::ObservedTaskOutcome>,
        >,
        mut initial_subscription: Option<TaskInitialCliStart<'_>>,
    ) -> Result<bool, CliRuntimeRecoveryStartFailure> {
        let model_options =
            crate::cli_runtime::turn_binding::cli_model_options_from_binding(&restored.binding)
                .map_err(|error| CliRuntimeRecoveryStartFailure::InvalidBinding {
                    diagnostic: format!("Cannot restore CLI model options: {error:#}"),
                })?;
        let (personality, summary) = model_options
            .codex
            .map(|options| (options.personality, options.summary))
            .unwrap_or_default();
        let task_continuation = task_continuation_outcomes.is_some();
        // Ordinary recovery holds its caller's plugin admission guards. The
        // attached-task continuation enters here directly and must pin the
        // same parent revisions before restoring state or starting native work.
        let _task_plugin_launch = if task_continuation {
            self.acquire_plugin_launch_guards(
                &prepared_binding.workspace_id,
                &prepared_binding.turn_id,
            )
            .await
            .map_err(|error| CliRuntimeRecoveryStartFailure::InvalidBinding {
                diagnostic: format!("CLI continuation plugin admission failed: {error:#}"),
            })?
        } else {
            Vec::new()
        };
        if task_continuation {
            self.restore_cli_runtime_recovery_turn_snapshot(&prepared_binding)
                .await?;
            let current = self
                .crud_store
                .latest_cli_runtime_turn_attempt(&prepared_binding.turn_id)
                .await?
                .context("task continuation attempt disappeared")?;
            if current.id != attempt.id
                || current.status != pioneer_crud::CliRuntimeTurnAttemptStatus::Starting
            {
                return Ok(false);
            }
        }
        // Task continuations already carry their persisted snapshot. A marker
        // can precede provider start: retain the saved terminal facts even when
        // they are now observed. Ordinary recovery constructs a new input and
        // still needs exactly one snapshot here.
        let mut recovery_outcomes = task_continuation_outcomes.unwrap_or_default();
        if !task_continuation && initial_subscription.is_none() {
            let saved = self
                .crud_store
                .latest_cli_runtime_native_event(pioneer_crud::CliRuntimeNativeEventListFilter {
                    turn_id: Some(prepared_binding.turn_id.clone()),
                    native_method: Some("gateway/task_continuation".to_owned()),
                    ..Default::default()
                })
                .await?;
            let payload = if let Some(receipt) = saved {
                // Replay the exact saved block even if its marker already exists.
                serde_json::from_str::<JsonValue>(&receipt.payload_redacted_json)
                    .map_err(anyhow::Error::from)?
            } else {
                let task_state = self.cli_task_finalization_state(&prepared_binding).await?;
                if task_state.snapshot.pending.is_empty()
                    && task_state.snapshot.review_required.is_empty()
                    && task_state.snapshot.terminal.is_empty()
                {
                    json!({"input":[]})
                } else {
                    let task_input = serde_json::to_value(vec![
                        pioneer_cli_agent_runtime::input::CLIRuntimeTurnInputItem::Text {
                            text: task_state.continuation_text(),
                        },
                    ])
                    .map_err(anyhow::Error::from)?;
                    let payload = json!({"input":task_input, "terminalObservations":task_state.continuation_outcomes()});
                    // A fresh recovery also owes this exact block if it crashes
                    // after its marker. Use the existing input receipt lane;
                    // do not include anti-dup facts or the generic recovery text.
                    // No terminalTools/taskRevision counters: this is not an
                    // empty native completion and must not spend/reset its budget.
                    let now = chrono::Utc::now().fixed_offset();
                    let receipt = self
                        .crud_store
                        .append_cli_runtime_native_event_if_absent(
                            pioneer_crud::NewCliRuntimeNativeEvent {
                                id: format!("{}:task-recovery-input", attempt.id),
                                runtime_id: prepared_binding.runtime_id.clone(),
                                runtime_kind: prepared_binding.runtime_kind.clone(),
                                workspace_id: Some(prepared_binding.workspace_id.clone()),
                                thread_id: Some(prepared_binding.thread_id.clone()),
                                turn_id: Some(prepared_binding.turn_id.clone()),
                                native_thread_id: Some(prepared_binding.native_thread_id.clone()),
                                native_turn_id: None,
                                native_method: "gateway/task_continuation".to_owned(),
                                payload_redacted_json: serde_json::to_string(&payload)
                                    .map_err(anyhow::Error::from)?,
                                sequence: now.timestamp_millis(),
                                created_at: now,
                            },
                        )
                        .await?;
                    serde_json::from_str::<JsonValue>(&receipt.payload_redacted_json)
                        .map_err(anyhow::Error::from)?
                }
            };
            recovery_outcomes = payload
                .get("terminalObservations")
                .cloned()
                .map(serde_json::from_value)
                .transpose()
                .map_err(anyhow::Error::from)?
                .unwrap_or_default();
            let mut items: Vec<pioneer_cli_agent_runtime::input::CLIRuntimeTurnInputItem> =
                serde_json::from_value(input).map_err(anyhow::Error::from)?;
            let saved: Vec<pioneer_cli_agent_runtime::input::CLIRuntimeTurnInputItem> =
                serde_json::from_value(
                    payload
                        .get("input")
                        .cloned()
                        .context("task continuation receipt has no input")?,
                )
                .map_err(anyhow::Error::from)?;
            items.extend(saved);
            input = serde_json::to_value(items).map_err(anyhow::Error::from)?;
        }
        if initial_subscription.is_none()
            && let created = self
                .crud_store
                .list_tasks_created_by_turn(
                    &prepared_binding.workspace_id,
                    &prepared_binding.thread_id,
                    &prepared_binding.turn_id,
                )
                .await?
            && !created.is_empty()
        {
            let facts = created
                .iter()
                .take(64)
                .map(|task| json!({"taskId": task.id}))
                .collect::<Vec<_>>();
            let mut items: Vec<pioneer_cli_agent_runtime::input::CLIRuntimeTurnInputItem> =
                serde_json::from_value(input).map_err(anyhow::Error::from)?;
            items.push(pioneer_cli_agent_runtime::input::CLIRuntimeTurnInputItem::Text {
                text: format!("These durable Tasks were already created successfully by this logical turn, including scheduled or detached work (a bounded batch; task_list may contain more existing work): {}. A missing tool response does not mean creation failed. Do not recreate them. Reconcile their state with task_get/task_list when those operations are authorized before making further changes.", serde_json::to_string(&facts).map_err(anyhow::Error::from)?),
            });
            input = serde_json::to_value(items).map_err(anyhow::Error::from)?;
        }
        let manager = self
            .cli_runtime_manager
            .as_ref()
            .context("CLI runtime manager is unavailable")?;
        let opencode = restored.runtime_kind == CLIAgentRuntimeKind::OpenCode;
        let task_projection = self
            .crud_store
            .list_turn_mcp_bindings(&prepared_binding.turn_id)
            .await?
            .iter()
            .any(|tool| {
                crate::turn_mcp::native_tools::NativeToolFamily::from_server_id(
                    &tool.server_installation_id,
                ) == Some(crate::turn_mcp::native_tools::NativeToolFamily::Tasks)
                    && !crate::turn_mcp::native_tools::NativeToolFamily::Tasks
                        .is_launch_catalog(&tool.raw_tool_name)
            });
        let renew_mcp =
            initial_subscription.is_some() || task_continuation || task_projection || opencode;
        if renew_mcp && !opencode {
            if let Some(handle) = manager.existing_session(&restored.session_key).await {
                // End only the old native attempt's lease. Codex/Claude can
                // retain their exact provider conversation and process; any
                // necessary replacement still uses the manager's checkpoint.
                handle
                    .session()
                    .terminal_mcp_turn(&prepared_binding.turn_id)
                    .await?;
            }
        }
        if opencode {
            // OpenCode recovery already requires a new managed server lease.
            manager.close_session(&restored.session_key).await?;
        }
        let session_handle = manager
            .get_or_start_with_launch_spec(
                restored.session_key.clone(),
                restored.launch_spec.clone(),
            )
            .await?;
        manager.admit_turn_owner(session_handle.instance(), &prepared_binding.turn_id)?;
        self.publish_cli_task_observations(
            session_handle.instance(),
            &prepared_binding,
            &recovery_outcomes,
            Some(&transition),
        )
        .await?;
        let cli_session = session_handle.session();
        self.ensure_cli_runtime_session_event_pumps(
            session_handle.instance(),
            cli_session.clone(),
            restored.runtime.debug_native_events,
        )
        .await;
        let protected_deferred_turn = initial_subscription.as_ref().and_then(|initial| {
            if matches!(initial.request, InitialCliRequest::Unsent) {
                None
            } else {
                initial.deferred_turn_id.clone()
            }
        });
        let thread_params = crate::cli_runtime::manager::CLIAgentRuntimeThreadOpenParams {
            cwd: restored.native_cwd.clone(),
            model: prepared_binding.model.clone(),
            approval_policy: prepared_binding.approval_policy.clone(),
            sandbox: restored.sandbox.clone(),
            permissions: restored.permissions.clone(),
            service_tier: None,
        };
        let timeout = std::time::Duration::from_millis(restored.runtime.request_timeout_ms);
        let resumed = if let Some(native_turn_id) = protected_deferred_turn.as_deref() {
            cli_session
                .resume_thread_preserving_deferred_turn(
                    &prepared_binding.native_thread_id,
                    thread_params,
                    timeout,
                    native_turn_id,
                )
                .await?
        } else {
            cli_session
                .resume_thread(&prepared_binding.native_thread_id, thread_params, timeout)
                .await?
        };
        if resumed.native_thread_id != prepared_binding.native_thread_id {
            return Err(CliRuntimeRecoveryStartFailure::InvalidBinding {
                diagnostic: format!(
                    "CLI runtime resumed native thread `{}` instead of `{}`",
                    resumed.native_thread_id, prepared_binding.native_thread_id
                ),
            });
        }
        if let Some(initial) = initial_subscription.as_mut()
            && matches!(initial.request, InitialCliRequest::Uncertain)
        {
            let native_turn_id = if let Some(native_turn_id) = protected_deferred_turn.as_ref() {
                let accepted = cli_session
                    .has_deferred_turn_submission(
                        &prepared_binding.native_thread_id,
                        native_turn_id,
                    )
                    .await?;
                accepted.then(|| native_turn_id.clone())
            } else {
                match cli_session
                    .find_initial_task_native_turn(
                        &prepared_binding.native_thread_id,
                        initial.run_id,
                        &input,
                    )
                    .await
                {
                    Ok(native_turn_id) => native_turn_id,
                    Err(error) => {
                        warn!(%error, "could not confirm uncertain initial Task CLI request from native history");
                        None
                    }
                }
            };
            if let Some(native_turn_id) = native_turn_id {
                let receipt = task_initial_cli_event(
                    &prepared_binding,
                    &attempt.id,
                    TASK_INITIAL_CLI_ACCEPTED,
                    Some(native_turn_id.clone()),
                );
                self.crud_store
                    .append_cli_runtime_native_event_if_absent(receipt)
                    .await?;
                initial.request = InitialCliRequest::Accepted(native_turn_id);
            } else {
                // A missing result can include a request still in flight, or
                // a backend without durable history for the interrupted call.
                let reason =
                    "initial CLI request outcome is unknown; saved input was not sent again";
                let blocked = self
                    .mark_turn_blocked_with_transition(
                        prepared_binding.thread_id.clone(),
                        prepared_binding.turn_id.clone(),
                        reason.to_owned(),
                        Some(transition),
                    )
                    .await;
                return if blocked {
                    Ok(false)
                } else {
                    Err(CliRuntimeRecoveryStartFailure::Unavailable {
                        diagnostic: reason.to_owned(),
                    })
                };
            }
        }
        let accepted_native_turn_id =
            initial_subscription
                .as_ref()
                .and_then(|initial| match &initial.request {
                    InitialCliRequest::Accepted(id) => Some(id.as_str()),
                    _ => None,
                });
        if matches!(restored.runtime_kind, CLIAgentRuntimeKind::Codex)
            && accepted_native_turn_id.is_none()
        {
            cli_session
                .reset_native_thread_goal(prepared_binding.native_thread_id.as_str())
                .await
                .context("failed to reset Codex Goal before recovery")?;
        }

        if !task_continuation && initial_subscription.is_none() {
            if let Err(error) = self
                .publish_cli_runtime_attempt_window_started(
                    session_handle.instance(),
                    &prepared_binding,
                    &attempt,
                )
                .await
            {
                self.fail_cli_runtime_turn_attempt(
                    attempt.id.as_str(),
                    format!("failed to open CLI runtime recovery execution window: {error:#}"),
                )
                .await;
                return Err(error.into());
            }
        }
        if renew_mcp {
            let reservation: anyhow::Result<()> = async {
                if let Some(metadata) = cli_session
                    .prepare_mcp_turn(&prepared_binding.thread_id, &prepared_binding.turn_id)
                    .await?
                {
                    self.crud_store
                        .bind_cli_runtime_turn_mcp_activation(
                            &prepared_binding.turn_id,
                            pioneer_crud::CliRuntimeTurnMcpMetadata {
                                adapter_kind: metadata.adapter_kind,
                                manifest_hash: metadata.manifest_hash,
                                projection_fingerprint: metadata.projection_fingerprint,
                                provider_contract_fingerprint: metadata
                                    .provider_contract_fingerprint,
                                isolation_contract_fingerprint: metadata
                                    .isolation_contract_fingerprint,
                                session_generation: i64::try_from(metadata.session_generation)?,
                                projection_activation_generation: i64::try_from(
                                    metadata.projection_activation_generation,
                                )?,
                            },
                        )
                        .await?;
                }
                Ok(())
            }
            .await;
            if let Err(error) = reservation {
                let _ = cli_session
                    .terminal_mcp_turn(&prepared_binding.turn_id)
                    .await;
                if initial_subscription.is_some() {
                    return Err(error.into());
                }
                self.fail_cli_runtime_turn_attempt(
                    &attempt.id,
                    format!("failed to reserve recovery MCP lease: {error:#}"),
                )
                .await;
                return Err(error.into());
            }
        }

        if let Some(TaskInitialCliStart {
            run_id, worker_id, ..
        }) = initial_subscription.as_ref()
        {
            use super::task_agent_executor::SubscriptionDispatch;
            match Box::pin(self.admit_task_subscription_for_dispatch(run_id, Some(*worker_id)))
                .await?
            {
                SubscriptionDispatch::Admitted => {}
                SubscriptionDispatch::Paused => {
                    let _ = cli_session
                        .terminal_mcp_turn(&prepared_binding.turn_id)
                        .await;
                    self.release_cli_runtime_session_turn_lease(&prepared_binding.turn_id)
                        .await;
                    drop(transition);
                    self.park_subscription_dispatch(run_id, worker_id).await?;
                    return Ok(false);
                }
                SubscriptionDispatch::Superseded => {
                    let _ = cli_session
                        .terminal_mcp_turn(&prepared_binding.turn_id)
                        .await;
                    self.release_cli_runtime_session_turn_lease(&prepared_binding.turn_id)
                        .await;
                    return Ok(false);
                }
                SubscriptionDispatch::Rejected => {
                    let _ = cli_session
                        .terminal_mcp_turn(&prepared_binding.turn_id)
                        .await;
                    self.release_cli_runtime_session_turn_lease(&prepared_binding.turn_id)
                        .await;
                    self.mark_turn_blocked_with_transition(
                        prepared_binding.thread_id.clone(),
                        prepared_binding.turn_id.clone(),
                        "task subscription is no longer eligible".to_owned(),
                        Some(transition.clone()),
                    )
                    .await;
                    return Ok(false);
                }
            }
        }
        if initial_subscription.is_none()
            && self
                .crud_store
                .task_owns_initial_cli_recovery(
                    &prepared_binding.thread_id,
                    &prepared_binding.turn_id,
                )
                .await?
        {
            if renew_mcp {
                let _ = cli_session
                    .terminal_mcp_turn(&prepared_binding.turn_id)
                    .await;
            }
            return Err(CliRuntimeRecoveryStartFailure::Unavailable {
                diagnostic: "first dispatch belongs to the Task occurrence".to_owned(),
            });
        }
        let timeout = std::time::Duration::from_millis(restored.runtime.request_timeout_ms);
        let params = crate::cli_runtime::manager::CLIAgentRuntimeTurnStartParams {
            native_thread_id: prepared_binding.native_thread_id.clone(),
            input,
            cwd: Some(restored.native_cwd.clone()),
            model: prepared_binding.model.clone(),
            approval_policy: prepared_binding.approval_policy.clone(),
            sandbox: restored.sandbox.clone(),
            permissions: restored.permissions.clone(),
            effort: model_options.effort,
            personality,
            summary,
            elevated_instructions: restored.elevated_instructions.clone(),
        };
        let guarded_deferred = initial_subscription.is_some()
            && accepted_native_turn_id.is_none()
            && cli_session.defers_turn_until_mcp_activation();
        let native = if initial_subscription.is_some() {
            if let Some(native_turn_id) = accepted_native_turn_id {
                Ok(Some(
                    crate::cli_runtime::manager::CLIAgentRuntimeTurnStartSnapshot {
                        native_thread_id: prepared_binding.native_thread_id.clone(),
                        native_turn_id: native_turn_id.to_owned(),
                        raw: JsonValue::Null,
                    },
                ))
            } else {
                self.dispatch_initial_task_cli_turn(
                    &*cli_session,
                    &mut PendingCliSession::reused(),
                    &prepared_binding.turn_id,
                    params,
                    timeout,
                )
                .await
            }
        } else {
            cli_session.start_turn(params, timeout).await.map(Some)
        };
        let native_turn = match native {
            Ok(Some(native_turn)) => native_turn,
            Ok(None) => {
                if renew_mcp {
                    let _ = cli_session
                        .terminal_mcp_turn(&prepared_binding.turn_id)
                        .await;
                }
                return Ok(false);
            }
            Err(error) => {
                if initial_subscription.is_some() {
                    return Err(error.into());
                }
                if renew_mcp {
                    let _ = cli_session
                        .terminal_mcp_turn(&prepared_binding.turn_id)
                        .await;
                }
                self.fail_cli_runtime_turn_attempt(
                    attempt.id.as_str(),
                    format!("failed to start native CLI recovery turn: {error:#}"),
                )
                .await;
                return Err(error.into());
            }
        };
        let native_turn_id = native_turn.native_turn_id.clone();
        if let Err(error) = self
            .crud_store
            .activate_cli_runtime_turn_attempt_owned(
                prepared_binding.turn_id.as_str(),
                attempt.id.as_str(),
                native_turn_id.as_str(),
                None,
                chrono::Utc::now().fixed_offset(),
                self.turn_execution_owner_id.as_ref(),
                chrono::Utc::now().fixed_offset()
                    + chrono::Duration::seconds(super::TURN_EXECUTION_OWNER_LEASE_SECONDS),
            )
            .await
        {
            if initial_subscription.is_some() {
                return Err(error.into());
            }
            let _ = cli_session
                .interrupt_turn(
                    Some(prepared_binding.native_thread_id.as_str()),
                    Some(native_turn_id.as_str()),
                )
                .await;
            if renew_mcp {
                let _ = cli_session
                    .terminal_mcp_turn(&prepared_binding.turn_id)
                    .await;
            }
            self.fail_cli_runtime_turn_attempt(
                attempt.id.as_str(),
                format!("failed to persist native recovery owner: {error:#}"),
            )
            .await;
            return Err(error.into());
        }
        if initial_subscription.is_some() {
            let committed = async {
                let (_, turn) = self
                    .crud_store
                    .get_turn(&prepared_binding.thread_id, &prepared_binding.turn_id)
                    .await?
                    .context("restored CLI task turn disappeared after startup")?;
                let mapping: JsonValue =
                    serde_json::from_str(&prepared_binding.input_mapping_json)?;
                let head = mapping
                    .get("taskInitialContinuationHead")
                    .cloned()
                    .map(serde_json::from_value)
                    .transpose()?;
                crate::cli_runtime::thread_binding::record_cli_runtime_context_receipt(
                    self.crud_store.as_ref(),
                    &prepared_binding.continuation_thread_id,
                    &prepared_binding.native_thread_id,
                    &prepared_binding.turn_id,
                    turn.message_revision,
                    turn.message_deleted,
                    head,
                    chrono::Utc::now().fixed_offset(),
                )
                .await?;
                let (binding, attempt) = (
                    self.crud_store
                        .get_cli_runtime_turn_binding_control(&prepared_binding.turn_id)
                        .await?
                        .context("CLI subscription binding disappeared after startup")?,
                    self.crud_store
                        .latest_cli_runtime_turn_attempt(&prepared_binding.turn_id)
                        .await?
                        .context("CLI subscription attempt disappeared after startup")?,
                );
                self.publish_cli_runtime_attempt_window_started(
                    session_handle.instance(),
                    &binding,
                    &attempt,
                )
                .await
            }
            .await;
            if let Err(error) = committed {
                if guarded_deferred || protected_deferred_turn.is_some() {
                    return Err(error.into());
                }
                let _ = cli_session
                    .terminal_mcp_turn(&prepared_binding.turn_id)
                    .await;
                self.fail_cli_runtime_turn_attempt(
                    &attempt.id,
                    format!("failed to confirm initial subscription dispatch: {error:#}"),
                )
                .await;
                let _ = cli_session
                    .interrupt_turn(
                        Some(&prepared_binding.native_thread_id),
                        Some(&native_turn_id),
                    )
                    .await;
                return Err(error.into());
            }
        }
        if guarded_deferred {
            if !self
                .send_initial_deferred_cli_prompt(
                    &*cli_session,
                    &mut PendingCliSession::reused(),
                    &prepared_binding,
                    &attempt.id,
                    &native_turn_id,
                )
                .await?
            {
                let _ = cli_session
                    .terminal_mcp_turn(&prepared_binding.turn_id)
                    .await;
                return Ok(false);
            }
        } else if renew_mcp {
            if let Err(error) = cli_session
                .activate_mcp_turn(
                    &prepared_binding.turn_id,
                    &prepared_binding.native_thread_id,
                    &native_turn_id,
                )
                .await
            {
                if protected_deferred_turn.is_some() {
                    // Acceptance is durable. Let the Task retry attachment
                    // without interrupting the native input it already submitted.
                    return Err(error
                        .context("failed to reattach MCP for accepted deferred CLI turn")
                        .into());
                }
                let _ = cli_session
                    .interrupt_turn(
                        Some(&prepared_binding.native_thread_id),
                        Some(&native_turn_id),
                    )
                    .await;
                let _ = cli_session
                    .terminal_mcp_turn(&prepared_binding.turn_id)
                    .await;
                self.fail_cli_runtime_turn_attempt(
                    &attempt.id,
                    format!("failed to activate recovery MCP lease: {error:#}"),
                )
                .await;
                return Err(error.into());
            }
        }
        drop(transition);
        if prepared_binding.runtime_kind == "codex" {
            self.bind_buffered_codex_root_execution_segments(
                session_handle.instance(),
                prepared_binding.native_thread_id.as_str(),
            )
            .await;
        }
        self.flush_cli_runtime_events_for_native_turn(
            session_handle.instance(),
            prepared_binding.native_thread_id.as_str(),
            native_turn_id.as_str(),
        )
        .await;
        Ok(true)
    }

    async fn validate_cli_runtime_turn_start_backend(
        &self,
        connection_id: ConnectionId,
        request_id: RequestId,
        runtime_id: &str,
        runtime_kind: CLIAgentRuntimeKind,
        success_response: &TurnStartSuccessResponse,
        thread_id: &str,
        turn_id: &str,
    ) -> Option<pioneer_config::EffectiveGatewayCliAgentRuntimeInstanceConfig> {
        if self.cli_runtime_manager.is_none() {
            self.send_turn_start_failure(
                connection_id,
                request_id,
                success_response,
                thread_id,
                turn_id,
                TurnStartFailure::internal(cli_runtime_execution_disabled_message())
                    .with_task_cause(pioneer_tasks::TaskStartCause::Refusal)
                    .with_task_reason(pioneer_tasks::TaskStartReason::LaunchSourceUnavailable)
                    .with_task_operation("runtime_manager_unavailable"),
            )
            .await;
            return None;
        }

        let runtimes = match self.load_cli_runtime_instances() {
            Ok(runtimes) => runtimes,
            Err(error) => {
                self.send_turn_start_failure(
                    connection_id,
                    request_id,
                    success_response,
                    thread_id,
                    turn_id,
                    TurnStartFailure::internal_typed(
                        pioneer_tasks::TaskStartStage::CliAdmission,
                        error.context("failed to load CLI runtime config"),
                    )
                    .with_task_operation("load_runtime_config"),
                )
                .await;
                return None;
            }
        };
        if runtimes.is_empty() {
            self.send_turn_start_failure(
                connection_id,
                request_id,
                success_response,
                thread_id,
                turn_id,
                TurnStartFailure::internal(cli_runtime_execution_disabled_message())
                    .with_task_cause(pioneer_tasks::TaskStartCause::Refusal)
                    .with_task_reason(pioneer_tasks::TaskStartReason::LaunchSourceUnavailable)
                    .with_task_operation("runtime_config_empty"),
            )
            .await;
            return None;
        }

        let Some(runtime) = runtimes
            .into_iter()
            .find(|runtime| runtime.id == runtime_id)
        else {
            self.send_turn_start_failure(
                connection_id,
                request_id,
                success_response,
                thread_id,
                turn_id,
                TurnStartFailure::internal(format!("unknown CLI runtime `{runtime_id}`"))
                    .with_task_cause(pioneer_tasks::TaskStartCause::Refusal)
                    .with_task_reason(pioneer_tasks::TaskStartReason::LaunchSourceUnavailable)
                    .with_task_operation("runtime_not_found"),
            )
            .await;
            return None;
        };
        if !runtime.enabled {
            self.send_turn_start_failure(
                connection_id,
                request_id,
                success_response,
                thread_id,
                turn_id,
                TurnStartFailure::internal(format!("CLI runtime `{runtime_id}` is disabled"))
                    .with_task_cause(pioneer_tasks::TaskStartCause::Refusal)
                    .with_task_reason(pioneer_tasks::TaskStartReason::RuntimeNotReady)
                    .with_task_operation("runtime_disabled"),
            )
            .await;
            return None;
        }
        if !cli_runtime_kind_matches_config(runtime_kind, runtime.kind) {
            self.send_turn_start_failure(
                connection_id,
                request_id,
                success_response,
                thread_id,
                turn_id,
                TurnStartFailure::internal(format!(
                    "CLI runtime `{runtime_id}` is configured as `{}` but request asked for `{}`",
                    cli_runtime_config_kind_label(runtime.kind),
                    cli_runtime_protocol_kind_label(runtime_kind)
                ))
                .with_task_cause(pioneer_tasks::TaskStartCause::Validation)
                .with_task_reason(pioneer_tasks::TaskStartReason::CapabilityProjectionInvalid)
                .with_task_operation("runtime_kind_mismatch"),
            )
            .await;
            return None;
        }

        Some(runtime)
    }

    pub(super) async fn cli_runtime_turn_start_blocker_for_thread(
        &self,
        key: &crate::cli_runtime::manager::CLIAgentRuntimeSessionKey,
    ) -> anyhow::Result<Option<String>> {
        let bindings = self
            .crud_store
            .list_cli_runtime_turn_binding_controls(pioneer_crud::CliRuntimeTurnBindingListFilter {
                workspace_id: Some(key.workspace_id.clone()),
                runtime_id: Some(key.runtime_id.clone()),
                continuation_thread_id: Some(key.thread_id.clone()),
                ..Default::default()
            })
            .await?;
        for binding in bindings.into_iter().rev() {
            if binding.workspace_id != key.workspace_id || binding.runtime_id != key.runtime_id {
                continue;
            }
            if binding.status != crate::cli_runtime::turn_binding::CLI_RUNTIME_TURN_STATUS_STARTING
                && binding.status
                    != crate::cli_runtime::turn_binding::CLI_RUNTIME_TURN_STATUS_RUNNING
            {
                continue;
            }

            let turn_status = if let Some((_workspace_id, turn)) = self
                .thread_manager
                .turn_get(binding.thread_id.as_str(), binding.turn_id.as_str())
                .await
            {
                Some(turn.status)
            } else {
                self.crud_store
                    .get_turn(binding.thread_id.as_str(), binding.turn_id.as_str())
                    .await?
                    .map(|(_workspace_id, turn)| turn.status)
            };
            let Some(turn_status) = turn_status else {
                continue;
            };
            if turn_status != TurnStatus::InProgress {
                self.cleanup_cli_runtime_terminal_turn_status(
                    &binding,
                    turn_status,
                    "CLI runtime turn start blocker",
                )
                .await;
                continue;
            }

            return Ok(Some(format!(
                "CLI runtime thread `{}` already has active turn `{}`; wait for it to finish or cancel it before starting another CLI runtime turn",
                key.thread_id, binding.turn_id
            )));
        }

        let mut pending_native_turn_ids = self
            .cli_runtime_pending_turn_events
            .lock()
            .await
            .keys()
            .filter(|pending| {
                pending.workspace_id == key.workspace_id
                    && pending.runtime_id == key.runtime_id
                    && pending.thread_id == key.thread_id
            })
            .map(|pending| pending.native_turn_id.clone())
            .collect::<Vec<_>>();
        pending_native_turn_ids.extend(
            self.cli_runtime_pending_turn_server_requests
                .lock()
                .await
                .keys()
                .filter(|pending| {
                    pending.workspace_id == key.workspace_id
                        && pending.runtime_id == key.runtime_id
                        && pending.thread_id == key.thread_id
                })
                .map(|pending| pending.native_turn_id.clone()),
        );
        pending_native_turn_ids.sort();
        pending_native_turn_ids.dedup();
        pending_native_turn_ids.truncate(3);
        if !pending_native_turn_ids.is_empty() {
            return Ok(Some(format!(
                "CLI runtime thread `{}` has unbound native turn activity for `{}`; wait for the native turn to finish before starting another CLI runtime turn",
                key.thread_id,
                pending_native_turn_ids.join(", ")
            )));
        }

        Ok(None)
    }

    async fn cli_runtime_session_turn_mutex(
        &self,
        key: &crate::cli_runtime::manager::CLIAgentRuntimeSessionKey,
    ) -> Arc<tokio::sync::Mutex<()>> {
        let mut mutexes = self.cli_runtime_session_turn_mutexes.lock().await;
        mutexes.entry(key.clone()).or_default().lease.clone()
    }

    pub(crate) fn spawn_cli_runtime_idle_cleanup(
        &self,
        scope: &crate::post_startup::PostStartupScope,
    ) {
        self.spawn_cli_runtime_idle_cleanup_with_period(scope, std::time::Duration::from_secs(60));
    }

    pub(super) fn spawn_cli_runtime_idle_cleanup_with_period(
        &self,
        scope: &crate::post_startup::PostStartupScope,
        period: std::time::Duration,
    ) {
        if self.cli_runtime_manager.is_none() {
            return;
        }
        let processor = self.clone();
        let cancellation = scope.cancellation();
        scope.spawn(async move {
            let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => return,
                    _ = ticks.tick() => {}
                }
                // Deliberately outside select: shutdown joins a close already
                // in progress, including its bridge/generation cleanup.
                processor
                    .close_idle_cli_runtime_sessions(&cancellation)
                    .await;
            }
        });
    }

    pub(super) async fn close_idle_cli_runtime_sessions(
        &self,
        cancellation: &tokio_util::sync::CancellationToken,
    ) -> usize {
        let Some(manager) = self.cli_runtime_manager.as_ref() else {
            return 0;
        };
        let store = self.crud_store.with_maintenance_access();
        let mut closed = 0;
        let mut activity_lookup_failures = 0;
        let mut close_failures = 0;
        for instance in manager.idle_codex_sessions().await {
            if cancellation.is_cancelled() {
                break;
            }
            let key = instance.key();
            // Admission takes this gate before selecting/using a process and
            // holds it through preparation/start; recovery/terminal effects
            // share it. Do not take the Turn lease here: ordinary admission
            // uses try_lock and would mistake cleanup for an active Turn.
            // Its retained handle plus the durable check protect silent Turns
            // between transitions. A new admission waits at this gate and then
            // resolves its continuation through the normal acquisition path.
            let transition = self.cli_runtime_session_transition_mutex(key).await;
            let Ok(_transition) = transition.try_lock() else {
                continue;
            };
            // A recovered execution may have no in-memory retained lease.
            // Starting/running is conservatively busy even if its last event
            // is old or its native turn ID has not been assigned yet. This is
            // a bounded read; no DB capacity survives into process I/O.
            let activity = tokio::select! {
                biased;
                _ = cancellation.cancelled() => break,
                result = store.list_cli_runtime_turn_binding_controls(pioneer_crud::CliRuntimeTurnBindingListFilter {
                    workspace_id: Some(key.workspace_id.clone()),
                    runtime_id: Some(key.runtime_id.clone()),
                    continuation_thread_id: Some(key.thread_id.clone()),
                    statuses: vec![
                        crate::cli_runtime::turn_binding::CLI_RUNTIME_TURN_STATUS_STARTING
                            .to_owned(),
                        crate::cli_runtime::turn_binding::CLI_RUNTIME_TURN_STATUS_RUNNING
                            .to_owned(),
                    ],
                    limit: Some(1),
                    ..Default::default()
                }) => result,
            };
            match activity {
                Ok(active) if active.is_empty() => {}
                Ok(_) => continue,
                Err(_) => {
                    activity_lookup_failures += 1;
                    continue;
                }
            }
            // Unbound native activity and outstanding response lanes are also
            // uncertainty, never evidence of idle. Match the continuation key,
            // not a hidden execution thread or a native turn ID.
            let pending_key_matches = |pending: &super::CLIRuntimePendingTurnEventKey| {
                pending.workspace_id == key.workspace_id
                    && pending.runtime_id == key.runtime_id
                    && pending.thread_id == key.thread_id
            };
            let pending_events = self
                .cli_runtime_pending_turn_events
                .lock()
                .await
                .keys()
                .any(pending_key_matches);
            if pending_events {
                continue;
            }
            let pending_requests = self
                .cli_runtime_pending_turn_server_requests
                .lock()
                .await
                .keys()
                .any(pending_key_matches);
            if pending_requests {
                continue;
            }
            let response_lanes = self
                .cli_runtime_machine_requests
                .lock()
                .await
                .by_lane
                .keys()
                .any(|lane| lane.instance.key() == key);
            if response_lanes {
                continue;
            }
            if cancellation.is_cancelled() {
                break;
            }
            match manager.close_idle_codex_session(&instance).await {
                Ok(true) => closed += 1,
                Ok(false) => {}
                Err(_) => close_failures += 1,
            }
        }
        if activity_lookup_failures > 0 {
            warn!(
                activity_lookup_failures,
                "Codex idle cleanup skipped candidates with unknown activity"
            );
        }
        if close_failures > 0 {
            warn!(close_failures, "failed to close idle Codex sessions");
        }
        closed
    }

    // Unlike the retained Turn lease, this gate covers one transition, including
    // its external terminal effects. Recovery of the same Turn uses it too.
    pub(super) async fn cli_runtime_session_transition_mutex(
        &self,
        key: &crate::cli_runtime::manager::CLIAgentRuntimeSessionKey,
    ) -> Arc<tokio::sync::Mutex<()>> {
        let mut mutexes = self.cli_runtime_session_turn_mutexes.lock().await;
        mutexes.entry(key.clone()).or_default().transition.clone()
    }

    pub(super) async fn cli_runtime_turn_resume_transition(
        &self,
        turn_id: &str,
    ) -> anyhow::Result<Option<tokio::sync::OwnedMutexGuard<()>>> {
        let Some(binding) = self
            .crud_store
            .get_cli_runtime_turn_binding_control(turn_id)
            .await?
        else {
            return Ok(None);
        };
        let key = crate::cli_runtime::manager::CLIAgentRuntimeSessionKey::new(
            binding.workspace_id,
            binding.runtime_id,
            binding.continuation_thread_id,
        )?;
        Ok(Some(
            self.cli_runtime_session_transition_mutex(&key)
                .await
                .lock_owned()
                .await,
        ))
    }

    async fn keep_task_cli_runtime_queue_alive(
        &self,
        task_run_id: &str,
        execution_id: &str,
    ) -> anyhow::Result<bool> {
        let Some(run) = self.crud_store.get_task_run(task_run_id).await? else {
            return Ok(false);
        };
        if run.status.is_terminal() {
            return Ok(false);
        }
        let Some(execution) = self.crud_store.load_execution_for_run(task_run_id).await? else {
            return Ok(false);
        };
        if execution.id != execution_id || execution.status.is_terminal() {
            return Ok(false);
        }
        let Some(resource_state) = pioneer_crud::load_agent_execution_resource_state(
            &self.crud_store.database_connection(),
            execution_id,
        )
        .await?
        else {
            return Ok(false);
        };
        let now = now_timestamp_secs();
        let heartbeat = self
            .crud_store
            .heartbeat_execution_for_agent_attempt(
                execution_id,
                resource_state.attempt_generation,
                now,
                Some(now.saturating_add(pioneer_tasks::TASK_EXECUTION_LEASE_SECONDS)),
            )
            .await?;
        Ok(heartbeat.is_some())
    }

    async fn retain_cli_runtime_session_turn_lease(
        &self,
        turn_id: &str,
        lease: tokio::sync::OwnedMutexGuard<()>,
        session: crate::cli_runtime::manager::CLIAgentRuntimeSessionHandle,
    ) {
        self.cli_runtime_session_turn_leases
            .lock()
            .await
            .insert(turn_id.to_owned(), (lease, session));
    }

    // Advisory phase state lives in the existing session gate, not a new
    // worker/map. Never hold the lease registry while awaiting the gate registry.
    pub(crate) async fn observe_cli_terminal_phase(&self, turn_id: &str, phase: &'static str) {
        let key = {
            let leases = self.cli_runtime_session_turn_leases.lock().await;
            leases
                .get(turn_id)
                .map(|(_, session)| session.instance().key().clone())
        };
        if let Some(key) = key {
            let mut gates = self.cli_runtime_session_turn_mutexes.lock().await;
            if let Some(gate) = gates.get_mut(&key) {
                gate.terminal_phase = Some((turn_id.to_owned(), phase, std::time::Instant::now()));
            }
        }
    }

    async fn report_cli_admission_wait_owner(
        &self,
        key: &crate::cli_runtime::manager::CLIAgentRuntimeSessionKey,
        waiting_turn_id: &str,
    ) {
        let owner = {
            let leases = self.cli_runtime_session_turn_leases.lock().await;
            leases
                .iter()
                .find(|(_, (_, session))| session.instance().key() == key)
                .map(|(turn, (_, session))| (turn.clone(), session.instance().generation()))
        };
        if let Some((blocking_turn_id, session_generation)) = owner {
            let progress = {
                let gates = self.cli_runtime_session_turn_mutexes.lock().await;
                gates
                    .get(key)
                    .and_then(|g| g.terminal_phase.as_ref())
                    .filter(|(turn, _, _)| turn == &blocking_turn_id)
                    .map(|(_, phase, since)| (*phase, since.elapsed().as_millis() as u64))
            };
            let (last_phase, phase_elapsed_ms) = progress.unwrap_or(("native_turn", 0));
            warn!(
                waiting_turn_id,
                blocking_turn_id,
                session_generation,
                last_phase,
                phase_elapsed_ms,
                "CLI admission stopped while waiting for retained turn ownership"
            );
        } else {
            warn!(
                waiting_turn_id,
                last_phase = "owner_not_retained",
                "CLI admission stopped without a retained turn owner"
            );
        }
    }

    pub(crate) async fn release_cli_runtime_session_turn_lease(&self, turn_id: &str) {
        self.cli_runtime_session_turn_leases
            .lock()
            .await
            .remove(turn_id);
    }

    pub(super) fn materialized_turn_permission_profile(
        &self,
        turn: &pioneer_protocol::Turn,
    ) -> anyhow::Result<pioneer_protocol::TurnPermissionProfileSnapshot> {
        Ok(turn.permission_profile.clone())
    }

    pub(super) fn initial_turn_security(
        params: &TurnStartParams,
        workspace_id: String,
        provider: String,
        permission_profile: pioneer_protocol::TurnPermissionProfileSnapshot,
    ) -> Result<pioneer_protocol::TurnExecutionSecuritySnapshot, TurnStartFailure> {
        let cwd = std::env::current_dir().map_err(|error| {
            TurnStartFailure::internal(format!("failed to resolve turn cwd: {error}"))
        })?;
        let input_context = crate::turn_security::TurnSecurityResolverInputContext {
            workspace_id: workspace_id.clone(),
            cwd: Some(cwd),
            project_roots: Vec::new(),
            app_read_roots: Vec::new(),
            effective_model_provider: provider,
            resolved_permission_profile: permission_profile,
            parent_cap: None,
            managed_policy: crate::turn_security::TurnSecurityManagedPolicyInput::default(),
            created_at_unix_ms: now_timestamp_secs().saturating_mul(1000),
        };
        let resolver_input =
            crate::turn_security::TurnSecurityResolverInput::from_turn_start_params(
                params,
                input_context,
            )
            .map_err(|error| {
                TurnStartFailure::internal(format!(
                    "failed to build turn execution security resolver input: {error:#}"
                ))
            })?;
        crate::turn_security::resolve_turn_execution_security(&resolver_input).map_err(|error| {
            TurnStartFailure::internal(format!(
                "failed to resolve turn execution security snapshot: {error:#}"
            ))
        })
    }

    // Tool-free CLI turns run through the provider adapter and need the
    // same frozen budget as native turns, including on the executing peer.
    pub(super) async fn pin_turn_provider_context(
        &self,
        snapshot: &mut pioneer_protocol::TurnExecutionSecuritySnapshot,
        params: &TurnStartParams,
        mode: pioneer_protocol::ThreadMode,
        workspace_id: &str,
        model_provider: &str,
        model: &str,
    ) -> Result<(), TurnStartFailure> {
        let tool_free = mode.is_tool_free();
        let native = snapshot.backend.execution_backend
            == pioneer_protocol::TurnSecurityExecutionBackendKind::Native;
        if tool_free && !snapshot.permission_profile.denies_all_actions() {
            return Err(TurnStartFailure::policy_denied(
                "This mode requires a no-action policy",
            ));
        }
        if mode.uses_text_model() && (native || tool_free) && snapshot.native_context.is_none() {
            let provider = if native {
                self.provider_registry
                    .get_or_create_for_workspace(workspace_id, model_provider)
            } else {
                self.agent_manager
                    .ask_cli_provider(workspace_id, model_provider, &snapshot.backend)
            }
            .map_err(|e| {
                TurnStartFailure::unavailable(format!("Context provider unavailable: {e:#}"))
            })?;
            crate::compaction::native_budget::validate_manual_authority(
                provider.as_ref(),
                model,
                params.context_window,
                params.context_authority.as_deref(),
            )
            .map_err(|error| TurnStartFailure::policy_denied(error.to_string()))?;
            snapshot.native_context = Some(
                crate::compaction::native_budget::capture_with_mode(
                    provider.as_ref(),
                    model_provider,
                    model,
                    params.context_window,
                    params.service_mode.as_ref(),
                )
                .await
                .map_err(|e| {
                    TurnStartFailure::policy_denied(format!("Native context selection: {e:#}"))
                })?,
            );
        }
        if let Some(working) = &snapshot.native_context {
            if snapshot.native_summary.is_none() {
                snapshot.native_summary =
                    crate::compaction::native_budget::capture_summary(self, workspace_id, working)
                        .await
                        .map_err(|e| {
                            TurnStartFailure::unavailable(format!("Native summary context: {e:#}"))
                        })?;
            }
        }
        Ok(())
    }

    /// Resolve and validate the exact security envelope before any durable
    /// Turn/AgentExecution write. An unavailable backend therefore leaves no
    /// visible Turn, admission lease, action, or execution-graph ghost.
    async fn resolve_turn_execution_security_snapshot(
        &self,
        params: &TurnStartParams,
        outcome: &crate::thread::TurnStartOutcome,
        resolved_override: Option<pioneer_protocol::TurnExecutionSecuritySnapshot>,
        execution_authority: ExecutionEnvelopeSource<'_>,
    ) -> Result<pioneer_protocol::TurnExecutionSecuritySnapshot, TurnStartFailure> {
        scope_current_stage(Stage::SecurityResolve, async {
            let permission_profile = self
                .materialized_turn_permission_profile(&outcome.materialization.turn)
                .map_err(|error| {
                    TurnStartFailure::internal(format!(
                        "failed to resolve turn permission profile for security snapshot: {error:#}"
                    ))
                })?;
            let mut snapshot = if let Some(snapshot) = resolved_override {
                snapshot
            } else {
                Self::initial_turn_security(
                    params,
                    outcome.started_notification.workspace_id.clone(),
                    outcome.materialization.thread.model_provider.clone(),
                    permission_profile,
                )?
            };
            let thread = &outcome.materialization.thread;
            self.pin_turn_provider_context(
                &mut snapshot,
                params,
                outcome.materialization.turn.mode,
                &thread.workspace_id,
                &thread.model_provider,
                &thread.model,
            )
            .await?;
            snapshot.authority_cap.resource_binding_revision =
                execution_authority.policy_revision();
            self.add_native_turn_runtime_sandbox_roots(
                &mut snapshot,
                outcome.started_notification.workspace_id.as_str(),
                outcome.started_notification.thread_id.as_str(),
                outcome.started_notification.turn.id.as_str(),
            )
            .map_err(|error| {
                TurnStartFailure::internal(format!(
                    "failed to resolve native runtime sandbox roots: {error:#}"
                ))
            })?;
            self.log_turn_security_snapshot(
                outcome.started_notification.workspace_id.as_str(),
                outcome.started_notification.thread_id.as_str(),
                outcome.started_notification.turn.id.as_str(),
                &snapshot,
            );
            if let pioneer_protocol::TurnSecurityEnforcementStatus::Unavailable { reason } =
                &snapshot.enforcement
            {
                return Err(TurnStartFailure::unavailable(format!(
                    "turn execution security unavailable: {reason}"
                )));
            }
            Ok(snapshot)
        })
        .await
    }

    pub(crate) fn add_native_turn_runtime_sandbox_roots(
        &self,
        snapshot: &mut pioneer_protocol::TurnExecutionSecuritySnapshot,
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
    ) -> anyhow::Result<()> {
        if snapshot.backend.execution_backend
            != pioneer_protocol::TurnSecurityExecutionBackendKind::Native
            || snapshot.sandbox.filesystem.kind
                == pioneer_protocol::TurnFilesystemSandboxKind::Unrestricted
        {
            return Ok(());
        }

        if snapshot.permission_profile.denies_all_actions() {
            return Ok(());
        }
        for root in self.turn_security_app_read_roots(workspace_id)? {
            crate::turn_security::add_native_runtime_read_root(snapshot, root.as_path());
        }
        let artifact_output_root = pioneer_artifacts::artifact_output_dir_path(
            self.artifact_runtime_home.join("artifacts").as_path(),
            workspace_id,
            thread_id,
            turn_id,
        )?;
        crate::turn_security::add_native_runtime_write_root(
            snapshot,
            artifact_output_root.as_path(),
        );
        Ok(())
    }
    pub(super) async fn resume_blocked_turn_control(
        &self,
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
        recovery_job_id: Option<&str>,
        now_unix: i64,
    ) -> anyhow::Result<Option<pioneer_crud::RecoveryJobRecord>> {
        self.thread_manager
            .resume_blocked_turn_with_projection(workspace_id, thread_id, turn_id, async {
                let resumed = self
                    .recovery_coordinator
                    .resume_blocked_turn(thread_id, turn_id, recovery_job_id, now_unix)
                    .await?;
                if let Some(workspace) = resumed
                    .as_ref()
                    .and_then(|r| r.recent_workspace_id.as_deref())
                {
                    self.dirty_recent_resume(workspace, thread_id);
                }
                let turn = if resumed.is_some() {
                    let (workspace, turn) = self
                        .crud_store
                        .get_turn(thread_id, turn_id)
                        .await?
                        .context("resumed Turn is missing")?;
                    anyhow::ensure!(workspace == workspace_id, "resumed Turn workspace changed");
                    Some(turn)
                } else {
                    None
                };
                Ok((resumed.map(|result| result.job), turn))
            })
            .await
    }

    pub(crate) async fn load_turn_execution_authorization_context(
        &self,
        turn_id: &str,
    ) -> anyhow::Result<crate::authorization::ExecutionAuthorizationContext> {
        crate::authorization::ExecutionAuthorizationContext::load_for_turn(
            self.crud_store.as_ref(),
            turn_id,
        )
        .await
    }

    fn log_turn_security_snapshot(
        &self,
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
        snapshot: &pioneer_protocol::TurnExecutionSecuritySnapshot,
    ) {
        let diagnostic = crate::turn_security::turn_security_diagnostic_summary(snapshot);
        let security_snapshot_id = snapshot.audit_id(turn_id);
        match &snapshot.enforcement {
            pioneer_protocol::TurnSecurityEnforcementStatus::Active => {
                info!(
                    target: "pioneer.security",
                    workspace_id,
                    thread_id,
                    turn_id,
                    security_snapshot_id = security_snapshot_id.as_str(),
                    security_snapshot_version = snapshot.version,
                    security_backend = ?snapshot.backend.execution_backend,
                    sandbox_backend = ?snapshot.backend.sandbox_backend,
                    enforcement_status = diagnostic.enforcement_status,
                    security_diagnostic_code = diagnostic.diagnostic_code,
                    degraded_capabilities = ?diagnostic.degraded_capabilities,
                    "turn execution security snapshot resolved"
                );
            }
            pioneer_protocol::TurnSecurityEnforcementStatus::PartiallyActive { .. }
            | pioneer_protocol::TurnSecurityEnforcementStatus::Unavailable { .. } => {
                warn!(
                    target: "pioneer.security",
                    workspace_id,
                    thread_id,
                    turn_id,
                    security_snapshot_id = security_snapshot_id.as_str(),
                    security_snapshot_version = snapshot.version,
                    security_backend = ?snapshot.backend.execution_backend,
                    sandbox_backend = ?snapshot.backend.sandbox_backend,
                    enforcement_status = diagnostic.enforcement_status,
                    security_diagnostic_code = diagnostic.diagnostic_code,
                    degraded_capabilities = ?diagnostic.degraded_capabilities,
                    "turn execution security snapshot degraded or unavailable"
                );
            }
        }
    }

    pub(super) fn turn_security_audit_events_for_turn(
        &self,
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
        snapshot: &pioneer_protocol::TurnExecutionSecuritySnapshot,
    ) -> Vec<pioneer_protocol::TurnPermissionAuditEvent> {
        let mut events = vec![self.turn_security_audit_event_for_turn(
            workspace_id,
            thread_id,
            turn_id,
            snapshot,
            pioneer_protocol::TurnPermissionAuditEventKind::SecuritySnapshotResolved,
            Some("snapshot_resolved"),
            None,
        )];

        match &snapshot.enforcement {
            pioneer_protocol::TurnSecurityEnforcementStatus::Active => {}
            pioneer_protocol::TurnSecurityEnforcementStatus::PartiallyActive { degraded } => {
                events.extend(degraded.iter().map(|degradation| {
                    self.turn_security_audit_event_for_turn(
                        workspace_id,
                        thread_id,
                        turn_id,
                        snapshot,
                        pioneer_protocol::TurnPermissionAuditEventKind::SecuritySandboxDegraded,
                        Some("sandbox_degraded"),
                        Some(degradation.capability),
                    )
                }));
            }
            pioneer_protocol::TurnSecurityEnforcementStatus::Unavailable { .. } => {
                events.push(self.turn_security_audit_event_for_turn(
                    workspace_id,
                    thread_id,
                    turn_id,
                    snapshot,
                    pioneer_protocol::TurnPermissionAuditEventKind::SecuritySandboxUnavailable,
                    Some("sandbox_unavailable"),
                    None,
                ));
            }
        }

        events
    }

    fn turn_security_audit_event_for_turn(
        &self,
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
        snapshot: &pioneer_protocol::TurnExecutionSecuritySnapshot,
        event_kind: pioneer_protocol::TurnPermissionAuditEventKind,
        security_reason_code: Option<&str>,
        security_capability: Option<pioneer_protocol::TurnSecurityCapabilityKind>,
    ) -> pioneer_protocol::TurnPermissionAuditEvent {
        pioneer_protocol::TurnPermissionAuditEvent {
            workspace_id: workspace_id.to_owned(),
            thread_id: thread_id.to_owned(),
            turn_id: turn_id.to_owned(),
            event_kind,
            profile_mode: snapshot.permission_profile.mode,
            profile_source: snapshot.permission_profile.source,
            security_snapshot_id: Some(snapshot.audit_id(turn_id)),
            security_snapshot_version: Some(snapshot.version),
            security_reason_code: security_reason_code.map(str::to_owned),
            security_capability,
            item_id: None,
            tool_call_id: None,
            tool_name: None,
            action_kind: None,
            request_key: None,
            decision: None,
            reason: None,
            cached: false,
        }
    }

    pub(super) fn turn_profile_selected_audit_event(
        &self,
        outcome: &crate::thread::TurnStartOutcome,
    ) -> anyhow::Result<pioneer_protocol::TurnPermissionAuditEvent> {
        let permission_profile =
            self.materialized_turn_permission_profile(&outcome.materialization.turn)?;
        Ok(self.turn_profile_selected_audit_event_for_turn(
            outcome.started_notification.workspace_id.as_str(),
            outcome.started_notification.thread_id.as_str(),
            outcome.started_notification.turn.id.as_str(),
            permission_profile,
        ))
    }

    pub(super) fn turn_profile_selected_audit_event_for_turn(
        &self,
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
        permission_profile: pioneer_protocol::TurnPermissionProfileSnapshot,
    ) -> pioneer_protocol::TurnPermissionAuditEvent {
        pioneer_protocol::TurnPermissionAuditEvent {
            workspace_id: workspace_id.to_owned(),
            thread_id: thread_id.to_owned(),
            turn_id: turn_id.to_owned(),
            event_kind: pioneer_protocol::TurnPermissionAuditEventKind::ProfileSelected,
            profile_mode: permission_profile.mode,
            profile_source: permission_profile.source,
            security_snapshot_id: None,
            security_snapshot_version: None,
            security_reason_code: None,
            security_capability: None,
            item_id: None,
            tool_call_id: None,
            tool_name: None,
            action_kind: None,
            request_key: None,
            decision: None,
            reason: None,
            cached: false,
        }
    }

    /// Publish a normal Pioneer checkpoint before a provider switch needs to
    /// serialize a large historical projection. The active input remains out
    /// of the completed-history selection; a single oversized input is never
    /// summarized or silently trimmed.
    async fn monitor_cli_history_turn(
        &self,
        thread_id: &str,
        active_turn_id: &str,
    ) -> anyhow::Result<()> {
        loop {
            let live = self.crud_store.get_turn(thread_id, active_turn_id);
            tokio::pin!(live);
            loop {
                // Waiting for database capacity must not block Stop/shutdown.
                // Poll the existing intent while retaining just one read;
                // returning drops its owned future before runner cleanup.
                let requested = self
                    .user_turn_cancel_intents
                    .lock()
                    .await
                    .contains_key(&(thread_id.to_owned(), active_turn_id.to_owned()));
                if requested {
                    anyhow::bail!("CLI history preparation was cancelled with its turn");
                }
                tokio::select! { biased;
                    _ = self.cli_history_shutdown.cancelled() => {
                        anyhow::bail!("CLI history preparation was cancelled with its turn");
                    },
                    result = &mut live => {
                        if !result?.is_some_and(|(_, turn)| turn.status == TurnStatus::InProgress) {
                            anyhow::bail!("CLI history preparation was cancelled with its turn");
                        }
                        break;
                    },
                    _ = tokio::time::sleep(std::time::Duration::from_millis(50)) => {},
                }
            }
            tokio::select! {
                _ = self.cli_history_shutdown.cancelled() => {
                    anyhow::bail!("CLI history preparation was cancelled with its turn");
                },
                _ = tokio::time::sleep(std::time::Duration::from_millis(50)) => {},
            }
        }
    }

    #[cfg(test)]
    pub(super) async fn capture_cli_transfer_projection(
        &self,
        workspace_id: &str,
        thread_id: &str,
        active_turn_id: &str,
        deadline_ms: u64,
    ) -> anyhow::Result<crate::compaction::frozen::PreparedHistory> {
        self.capture_cli_transfer_with_task_history(
            workspace_id,
            thread_id,
            active_turn_id,
            deadline_ms,
            None,
            false,
        )
        .await
    }

    async fn capture_cli_transfer_with_task_history(
        &self,
        workspace_id: &str,
        thread_id: &str,
        active_turn_id: &str,
        deadline_ms: u64,
        task_history: Option<(String, crate::compaction::frozen::PreparedHistory)>,
        refresh_live: bool,
    ) -> anyhow::Result<crate::compaction::frozen::PreparedHistory> {
        scope_current_stage(Stage::CliHistory, async {
            let history_store = ordinary_history_store(self.crud_store.as_ref());
            #[cfg(test)]
            self.cli_transfer_capture_count
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let remaining_ms = deadline_ms.saturating_sub(
                u64::try_from(chrono::Utc::now().timestamp_millis()).unwrap_or(u64::MAX),
            );
            let deadline = tokio::time::sleep(std::time::Duration::from_millis(remaining_ms));
            tokio::pin!(deadline);
            let cancelled = self.monitor_cli_history_turn(thread_id, active_turn_id);
            tokio::pin!(cancelled);
            #[cfg(test)]
            tokio::select! { biased;
                result = &mut cancelled => return Err(result.err().unwrap_or_else(|| anyhow::anyhow!("CLI history monitor ended unexpectedly"))),
                _ = &mut deadline => anyhow::bail!("CLI history preparation exceeded the turn deadline"),
                _ = self.completed_history_preparation_barrier.wait_if_armed(
                    "__cli_before_accepted_capture__", &self.cli_history_shutdown,
                ) => {},
            }
            tokio::select! { biased;
                result = &mut cancelled => Err(result.err().unwrap_or_else(|| anyhow::anyhow!("CLI history monitor ended unexpectedly"))),
                _ = &mut deadline => anyhow::bail!("CLI history preparation exceeded the turn deadline"),
                prepared = async {
                    let _conversation_lease = self.acquire_composer_history_priority(
                        &history_store, workspace_id, thread_id, active_turn_id, &self.cli_history_shutdown,
                    ).await?;
                    let mut prepared = self.capture_context_basis_prepared(
                        &history_store, workspace_id, thread_id, active_turn_id, Some(active_turn_id),
                        !refresh_live, task_history.map(super::agent_runtime::TaskHistorySeed::Bootstrap),
                    ).await?;
                    // Use the shared projector before sizing or sending CLI history.
                    // The frozen descriptor remains the accepted authority boundary.
                    prepared.project_accepted_checkpoints(&history_store, workspace_id, thread_id).await?;
                    prepared.freeze_cli_projection(&history_store, workspace_id, thread_id, active_turn_id).await?;
                    Ok(prepared)
                } => prepared,
            }
        })
        .await
    }

    pub(super) async fn compact_cli_transfer_history(
        &self,
        workspace_id: &str,
        thread_id: &str,
        active_turn_id: &str,
        runtime_id: &str,
        runtime_kind: CLIAgentRuntimeKind,
        model: &str,
        max_input_tokens: Option<u64>,
        attempt: u32,
        deadline_ms: u64,
        codex_history_budget: Option<crate::cli_runtime::context::CodexTransferHistoryBudget>,
        accepted: crate::compaction::frozen::PreparedHistory,
        cli_cwd: Option<&str>,
    ) -> anyhow::Result<()> {
        scope_current_stage(Stage::CliCompaction, async {
            let cancellation = tokio_util::sync::CancellationToken::new();
            let _cancel_on_drop = cancellation.clone().drop_guard();
            let remaining_ms = deadline_ms.saturating_sub(
                u64::try_from(chrono::Utc::now().timestamp_millis()).unwrap_or(u64::MAX),
            );
            #[cfg(not(test))]
            let deadline = tokio::time::sleep(std::time::Duration::from_millis(remaining_ms));
            #[cfg(test)]
            let deadline = async {
                tokio::select! {
                    _ = tokio::time::sleep(std::time::Duration::from_millis(remaining_ms)) => {},
                    _ = self.cli_transfer_test_deadline.notified() => {},
                }
            };
            tokio::pin!(deadline);
            #[cfg(test)]
            let monitor = {
                let marker = CliHistoryMonitorDrop(self.cli_history_monitor_drops.clone());
                async move {
                    let _marker = marker;
                    self.monitor_cli_history_turn(thread_id, active_turn_id)
                        .await
                }
            };
            #[cfg(not(test))]
            let monitor = self.monitor_cli_history_turn(thread_id, active_turn_id);
            let mut monitor = Box::pin(monitor);
            #[cfg(test)]
            tokio::select! { biased;
                cancelled = &mut monitor => return Err(cancelled.err().unwrap_or_else(|| anyhow::anyhow!("CLI history monitor ended unexpectedly"))),
                _ = &mut deadline => anyhow::bail!("CLI history preparation exceeded the turn deadline"),
                _ = self.completed_history_preparation_barrier.wait_if_armed(
                    "__cli_accepted_transfer__", &cancellation,
                ) => {},
            }
            // The caller passes the exact accepted execution projection used for
            // its provider frame. Re-capturing here could revive an older revision
            // or a different checkpoint between admission and publication.
            let transport = match runtime_kind {
                CLIAgentRuntimeKind::Codex => pioneer_compaction::Transport::Codex,
                CLIAgentRuntimeKind::Claude => pioneer_compaction::Transport::Claude,
                CLIAgentRuntimeKind::OpenCode => pioneer_compaction::Transport::OpenCode,
                CLIAgentRuntimeKind::Acp => pioneer_compaction::Transport::Acp,
            };
            let current = pioneer_compaction::ModelSelection {
                context_window: None,
                service_mode: None,
                context_authority: None,
                transport,
                instance: runtime_id.to_owned(),
                model: model.to_owned(),
                effort: None,
            };
            let settings = self.compaction_settings_for_workspace(workspace_id)?;
            let cli_override = self
                .workspace_compaction_settings
                .read()
                .map_err(|_| anyhow::anyhow!("workspace compaction settings unavailable"))?
                .get(workspace_id)
                .and_then(|workspace| workspace.cli_overrides.get(runtime_id).cloned());
            let transfer_budget = crate::cli_runtime::context::CliTransferHistoryBudget {
                max_input_tokens,
                attempt,
                codex: codex_history_budget,
            };
            let transfer_store = ordinary_history_store(self.crud_store.as_ref());
            let owner = std::sync::Arc::new(self.clone());
            let hub = std::sync::Arc::new(pioneer_runtime_events::ExecutionEventHub::new());
            let mut progress = hub.subscribe_live();
            let observer = std::sync::Arc::new(crate::compaction::HubCompactionObserver {
                hub: hub.clone(),
                processor: std::sync::Arc::downgrade(&owner),
                lifecycle_store: transfer_store.clone(),
                workspace: workspace_id.to_owned(),
                thread: thread_id.to_owned(),
                turn: active_turn_id.to_owned(),
            });
            let mut diagnostic = pioneer_crud::compaction::HistoryCheckDiagnostic::default();
            // This transfer blocks the current turn. Its history registration and
            // checkpoint writes use the request's ordinary class even when a Task
            // correctness transition gave this processor Critical writes.
            let outcome = {
                let work = crate::compaction::prepare_completed_history_owned(
                    self,
                    &transfer_store,
                    workspace_id,
                    thread_id,
                    active_turn_id,
                    &current,
                    &settings,
                    cli_override.as_ref(),
                    observer,
                    cancellation.clone(),
                    crate::compaction::ContextWorkPriority::Foreground,
                    Some(deadline_ms),
                    None,
                    0,
                    Some(transfer_budget),
                    std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
                    Some(accepted),
                    cli_cwd,
                    None,
                    &mut diagnostic,
                );
                tokio::pin!(work);
                #[cfg(test)]
                let mut observed_progress = false;
                'work: loop {
                    #[cfg(test)]
                    if observed_progress {
                        self.completed_history_preparation_barrier
                            .wait_if_armed("__cli_before_outer_poll__", &cancellation)
                            .await;
                    }
                    tokio::select! { biased;
                        cancelled = &mut monitor => {
                            drop(monitor);
                            #[cfg(test)]
                            self.cli_history_monitor_cleanup_drops.store(
                                self.cli_history_monitor_drops.load(Ordering::SeqCst),
                                Ordering::SeqCst,
                            );
                            cancellation.cancel();
                            let _ = work.await;
                            break 'work Err(cancelled.err().unwrap_or_else(|| anyhow::anyhow!("CLI history monitor ended unexpectedly")));
                        },
                        _ = &mut deadline => {
                            drop(monitor);
                            #[cfg(test)]
                            self.cli_history_monitor_cleanup_drops.store(
                                self.cli_history_monitor_drops.load(Ordering::SeqCst),
                                Ordering::SeqCst,
                            );
                            cancellation.cancel();
                            let _ = work.await;
                            break 'work Err(anyhow::anyhow!("CLI history preparation exceeded the turn deadline"));
                        },
                        event = progress.recv() => if let Ok(event) = event {
                            #[cfg(test)]
                            if matches!(&event, pioneer_protocol::AgentProgressEvent::ItemHeartbeat { .. }) {
                                self.completed_history_preparation_barrier
                                    .wait_if_armed("__cli_before_progress_update__", &cancellation)
                                    .await;
                            }
                            enum ProgressRace<T> {
                                Updated,
                                Finished(T),
                                Stopped(anyhow::Error),
                            }
                            let mut update = Box::pin(self.handle_progress_agent_event(event));
                            let race =
                                tokio::select! { biased;
                                    cancelled = &mut monitor => {
                                        ProgressRace::Stopped(cancelled.err().unwrap_or_else(|| anyhow::anyhow!("CLI history monitor ended unexpectedly")))
                                    },
                                    _ = &mut deadline => {
                                        ProgressRace::Stopped(anyhow::anyhow!("CLI history preparation exceeded the turn deadline"))
                                    },
                                    outcome = &mut work => ProgressRace::Finished(outcome),
                                    _ = &mut update => ProgressRace::Updated,
                                };
                            // This is the owned future. Dropping only a Pin<&mut _>
                            // would leave a writer reservation alive while the
                            // cancelled runner needs that writer for cleanup.
                            drop(update);
                            match race {
                                ProgressRace::Updated => {
                                    #[cfg(test)]
                                    { observed_progress = true; }
                                },
                                ProgressRace::Finished(outcome) => {
                                    drop(monitor);
                                    break 'work outcome;
                                },
                                ProgressRace::Stopped(error) => {
                                    drop(monitor);
                                    #[cfg(test)]
                                    self.cli_history_monitor_cleanup_drops.store(
                                        self.cli_history_monitor_drops.load(Ordering::SeqCst),
                                        Ordering::SeqCst,
                                    );
                                    cancellation.cancel();
                                    let _ = work.await;
                                    break 'work Err(error);
                                }
                            }
                        },
                        outcome = &mut work => {
                            drop(monitor);
                            break 'work outcome;
                        },
                    }
                }
            };
            hub.shutdown_progress().await;
            let outcome = outcome?;
            anyhow::ensure!(
                matches!(
                    outcome,
                    pioneer_crud::compaction::HistoryCheckOutcome::Compacted
                        | pioneer_crud::compaction::HistoryCheckOutcome::Fits
                ),
                "CLI history preparation could not publish a usable checkpoint: {} ({})",
                outcome.as_str(),
                diagnostic.code,
            );
            Ok(())
        })
        .await
    }

    async fn compile_cli_runtime_delivery_plan_for_turn(
        &self,
        frame: &CliHistoryRebuild,
        runtime_id: &str,
        outcome: &crate::thread::TurnStartOutcome,
        continuation_thread_id: &str,
        bootstrap_provider_context: bool,
        continuation_context_basis: Option<
            &crate::cli_runtime::thread_binding::CliRuntimeContextBasis,
        >,
        input_mapping: &mut pioneer_cli_agent_runtime::input::CLIRuntimeTurnInputMapping,
        task_history: Option<(String, crate::compaction::frozen::PreparedHistory)>,
        refresh_live: bool,
        remaining_compactions: u32,
    ) -> anyhow::Result<PreparedCliRuntimeDelivery> {
        let runtime_kind = frame.runtime_kind;
        let runtime_cwd = frame.runtime_cwd.as_str();
        let max_input_tokens = frame.max_input_tokens;
        let history_deadline_ms = frame.deadline_ms;
        let original_input = &frame.original_input;
        scope_current_stage(Stage::CliDeliveryPlan, async {
            let permission_profile =
                self.materialized_turn_permission_profile(&outcome.materialization.turn)?;
            let capture = async {
                if bootstrap_provider_context {
                    let authority = pioneer_crud::task_read_authority_revision(
                        &self.crud_store.database_connection(), false,
                    ).await?;
                    self.capture_cli_transfer_with_task_history(
                        outcome.started_notification.workspace_id.as_str(),
                        outcome.started_notification.thread_id.as_str(),
                        outcome.started_notification.turn.id.as_str(),
                        history_deadline_ms,
                        task_history, refresh_live,
                    )
                    .await
                    .map(|prepared| Some((prepared, authority)))
                } else {
                    Ok(None)
                }
            };
            let (persisted_binding, transfer) = tokio::try_join!(
                self.crud_store.get_cli_runtime_thread_binding(continuation_thread_id),
                capture,
            )?;
            let native_cwd = persisted_binding
                .as_ref()
                .and_then(|binding| binding.native_cwd.clone())
                .or_else(|| Some(runtime_cwd.to_owned()));
            let pending_turn = crate::cli_runtime::thread_binding::CliRuntimeDeliveredTurn {
                turn_id: outcome.started_notification.turn.id.clone(),
                thread_id: Some(outcome.started_notification.thread_id.clone()),
                message_revision: outcome.started_notification.turn.message_revision,
                message_deleted: outcome.started_notification.turn.message_deleted,
            };
            let (transfer, read_authority) = transfer.unzip();
            let (history, mut sent_context_basis, mut accepted_projection) =
                if let Some(mut accepted) = transfer {
                    anyhow::ensure!(
                        accepted.publication.authority.is_none() || accepted.publication.authority == read_authority,
                        pioneer_crud::compaction::HistoryPreparationChanged("CLI authority changed during capture")
                    );
                    accepted.publication.authority = read_authority;
                    accepted.publication.dispatch_epochs.clone_from(&accepted.source_epochs);
                    // One authoritative preparation supplies the bytes sent to the
                    // provider, their exact direct sources, and the separately
                    // accepted authority boundary. Keeping those together prevents an
                    // edit between preparation and completion from being mistaken for
                    // delivered context without reviving covered raw leaves.
                    let direct_sources = crate::compaction::frozen::frozen_history_projection_sources(
                        self.crud_store.as_ref(),
                        outcome.started_notification.workspace_id.as_str(),
                        &accepted.descriptor,
                        Some(&accepted.messages),
                    )
                    .await?;
                    let mut history = self
                        .materialize_historical_artifacts(
                            outcome.started_notification.workspace_id.as_str(),
                            accepted.messages.clone(),
                        )
                        .await?;
                    if let Some(reference) = accepted.linked_context.clone() {
                        history.insert(0, reference);
                    }
                    let completed = crate::cli_runtime::thread_binding::cli_runtime_context_basis(
                        outcome.started_notification.thread_id.as_str(),
                        &self.crud_store.compaction_frozen_history_owner(&outcome.started_notification.workspace_id, &accepted.descriptor).await?.context("CLI history owner disappeared")?,
                        serde_json::to_string(&accepted.descriptor)?,
                        &direct_sources,
                    );
                    (
                        Some(history),
                        Some(
                            crate::cli_runtime::thread_binding::CliRuntimeSentContextBasis {
                                completed,
                                pending_turn: pending_turn.clone(),
                            },
                        ),
                        Some(accepted),
                    )
                } else {
                    // A completed provider turn can outlive the separate receipt
                    // update. Its durable sent mapping is newer than a start-only
                    // cursor carrying the previous completed basis.
                    let mut completed = continuation_context_basis.cloned();
                    if completed.is_none() {
                        completed = persisted_binding
                        .as_ref()
                        .map(crate::cli_runtime::thread_binding::completed_context_basis_from_binding)
                        .transpose()?
                        .flatten();
                    }
                    if completed.is_none()
                        && let Some(binding) = persisted_binding.as_ref()
                        && let Some((source_turn_id, boundary)) =
                            crate::cli_runtime::thread_binding::prepared_child_fork_source(binding)?
                    {
                        let source = self
                            .crud_store
                            .get_cli_runtime_turn_binding(source_turn_id.as_str())
                            .await?
                            .context("prepared CLI fork source turn is missing")?;
                        let verified_fork = if runtime_kind == CLIAgentRuntimeKind::Claude {
                            crate::cli_runtime::thread_binding::binding_has_prepared_claude_fork(
                                self.crud_store.as_ref(),
                                binding,
                                &source,
                            )
                            .await?
                        } else {
                            crate::cli_runtime::thread_binding::binding_has_prepared_child_fork(
                                binding, &source,
                            )?
                        };
                        anyhow::ensure!(
                            verified_fork
                                && (runtime_kind == CLIAgentRuntimeKind::Claude
                                    || source.native_turn_id.as_deref() == Some(boundary.as_str())),
                            "prepared CLI fork source or boundary changed"
                        );
                        completed =
                        crate::cli_runtime::thread_binding::completed_context_basis_from_turn_binding(
                            self.crud_store.as_ref(),
                            &source,
                        )
                        .await?;
                    }
                    let basis = completed.map(|completed| {
                        crate::cli_runtime::thread_binding::CliRuntimeSentContextBasis {
                            completed,
                            pending_turn,
                        }
                    });
                    (None, basis, None)
                };
            let continuity_hold = if accepted_projection.is_none() {
                if let Some(sent) = &sent_context_basis {
                    crate::compaction::frozen::acquire_history_json(self.crud_store.as_ref(),
                        outcome.started_notification.workspace_id.as_str(), &sent.completed.history_json).await?
                } else { None }
            } else { None };
            if continuation_thread_id != outcome.started_notification.thread_id
                && let Some(sent) = sent_context_basis.as_mut()
            {
                // A Composer service child sends the parent launch's current
                // input. Record both the launch and its occurrence in the same
                // inherited guard; later edits of either cannot be hidden by a
                // successful newer provider turn.
                if let Some(run_turn) = self
                    .crud_store
                    .get_task_run_turn_by_turn(
                        outcome.started_notification.thread_id.as_str(),
                        outcome.started_notification.turn.id.as_str(),
                    )
                    .await?
                    && let Some(run) = self
                        .crud_store
                        .get_task_run(run_turn.run_id.as_str())
                        .await?
                    && let Some(task) = self
                        .crud_store
                        .get_task_record(run.task_id.as_str())
                        .await?
                    && let Some(work) = task
                        .metadata
                        .as_ref()
                        .and_then(|metadata| metadata.composer_work.as_ref())
                {
                    let (_, launch) = self
                        .crud_store
                        .get_turn(continuation_thread_id, work.launch.turn_id.as_str())
                        .await?
                        .context("Composer launch is missing from continuation parent")?;
                    let (_, occurrence) = self
                        .crud_store
                        .get_turn(continuation_thread_id, run.id.as_str())
                        .await?
                        .context("Composer occurrence is missing from continuation parent")?;
                    anyhow::ensure!(
                        occurrence.turn_kind == pioneer_protocol::TurnKind::TaskRun,
                        "Composer occurrence is not a TaskRun turn"
                    );
                    for turn in [&launch, &occurrence] {
                        if sent.completed.delivered_turns.iter().all(|delivered| {
                            delivered.turn_id != turn.id
                                || delivered.thread_id.as_deref() != Some(continuation_thread_id)
                        }) {
                            sent.completed.delivered_turns.push(
                                crate::cli_runtime::thread_binding::CliRuntimeDeliveredTurn {
                                    turn_id: turn.id.clone(),
                                    thread_id: Some(continuation_thread_id.to_owned()),
                                    message_revision: turn.message_revision,
                                    message_deleted: turn.message_deleted,
                                },
                            );
                        }
                    }
                }
            }
            // Compare against a completed turn in this exact native conversation.
            // This is delivery evidence, not proof of native context retention:
            // apply_inventory_mapping conservatively retains unchanged baselines.
            // Bootstrap/fork/unknown continuity receives a bounded baseline.
            let mut inventory_mapping = None;
            if !bootstrap_provider_context
                && continuation_thread_id == outcome.started_notification.thread_id
                && let (Some(binding), Some(sent)) = (persisted_binding.as_ref(), sent_context_basis.as_ref())
                && sent.completed.execution_thread_id == continuation_thread_id
                && let Some(last) = sent.completed.delivered_turns.last()
                && let Some(source) = self.crud_store.get_cli_runtime_turn_binding(&last.turn_id).await?
                && source.status == "completed"
                && source.native_turn_id.as_deref().is_some_and(|id| !id.is_empty())
                && source.native_thread_id == binding.native_thread_id
                && source.thread_id == continuation_thread_id
                && source.workspace_id == outcome.started_notification.workspace_id
                && source.runtime_id == runtime_id
                && source.runtime_kind == cli_runtime_protocol_kind_label(runtime_kind)
                && source.continuation_thread_id == continuation_thread_id
                && last.thread_id.as_deref().unwrap_or(&sent.completed.execution_thread_id) == continuation_thread_id
            {
                inventory_mapping = Some(source.input_mapping_json.clone());
            }
            let mut plan = frame.compile_plan(
                self.artifact_runtime_home.as_path(), outcome, runtime_id,
                native_cwd.as_deref(), permission_profile.clone(), history.as_deref(),
            )?;
            crate::cli_runtime::context::apply_inventory_mapping(&mut plan, inventory_mapping.as_deref())?;
            crate::cli_runtime::context::prepend_cli_turn_context_and_history_input(
                input_mapping,
                &plan,
                history.as_deref(),
                outcome.started_notification.workspace_id.as_str(),
                native_cwd.as_deref(),
                cli_runtime_context_label(runtime_kind),
            )?;
            // The adapter serializes the complete frame. On a provider switch,
            // publish a canonical whole-round checkpoint and recapture its
            // projection before trying again. Never reduce the current input.
            let validation = stage_sync(Stage::CliContextValidate, || crate::cli_runtime::context::validate_cli_runtime_turn_input_frame(
                input_mapping,
                &plan,
                max_input_tokens,
                runtime_kind,
            ));
            if let Err(error) = validation {
                if bootstrap_provider_context && remaining_compactions > 0 {
                    let current_plan = frame.compile_plan(
                        self.artifact_runtime_home.as_path(), outcome, runtime_id,
                        native_cwd.as_deref(), permission_profile, None,
                    )?;
                    let mut current_only = original_input.clone();
                    crate::cli_runtime::context::prepend_cli_turn_context_input(
                        &mut current_only,
                        &current_plan,
                        cli_runtime_context_label(runtime_kind),
                    );
                    stage_sync(Stage::CliContextValidate, || crate::cli_runtime::context::validate_cli_runtime_turn_input_frame(
                        &current_only,
                        &current_plan,
                        max_input_tokens,
                        runtime_kind,
                    ))
                    .context("current CLI input, attachment, or launch instructions cannot fit in one request")?;
                    let codex_history_budget = if runtime_kind == CLIAgentRuntimeKind::Codex {
                        crate::cli_runtime::context::CodexTransferHistoryBudget::from_prepared_input(
                            input_mapping,
                            &current_only,
                        )
                    } else {
                        None
                    };
                    let compaction_thread_id = outcome.started_notification.thread_id.as_str();
                    self.compact_cli_transfer_history(
                        outcome.started_notification.workspace_id.as_str(),
                        compaction_thread_id,
                        outcome.started_notification.turn.id.as_str(),
                        runtime_id,
                        runtime_kind,
                        outcome.materialization.thread.model.as_str(),
                        max_input_tokens,
                        3 - remaining_compactions,
                        history_deadline_ms,
                        codex_history_budget,
                        accepted_projection
                            .take()
                            .context("CLI transfer projection was lost")?,
                        native_cwd.as_deref(),
                    )
                    .await?;
                    // Fits can reuse an existing summary without publishing a new one.
                    // Rebuild and validate the actual CLI frame; the bounded retry
                    // budget still applies if its wire format needs more compression.
                    input_mapping.clone_from(original_input);
                    return Box::pin(self.compile_cli_runtime_delivery_plan_for_turn(
                        frame, runtime_id, outcome, continuation_thread_id, bootstrap_provider_context,
                        continuation_context_basis, input_mapping, None, refresh_live, remaining_compactions - 1,
                    ))
                    .await;
                }
                return Err(error);
            }
            Ok(PreparedCliRuntimeDelivery {
                frozen_hold: accepted_projection.as_mut().and_then(|prepared| prepared.frozen_hold.take()).or(continuity_hold),
                prepared_history: accepted_projection.zip(read_authority),
                plan,
                sent_context_basis,
            })
        })
        .await
    }

    pub(crate) async fn materialize_historical_artifacts(
        &self,
        workspace_id: &str,
        mut history: Vec<ChatMessage>,
    ) -> anyhow::Result<Vec<ChatMessage>> {
        scope_current_stage(Stage::HistoryArtifacts, async {
            for (message_index, message) in history.iter_mut().enumerate() {
                for (part_index, part) in message.content_parts.iter_mut().enumerate() {
                    let (attachment, expected_image) = match part {
                        pioneer_provider::MessageContentPart::Image { image } => (image, true),
                        pioneer_provider::MessageContentPart::File { file } => (file, false),
                        pioneer_provider::MessageContentPart::Text { .. }
                        | pioneer_provider::MessageContentPart::Audio { .. }
                        | pioneer_provider::MessageContentPart::Video { .. } => continue,
                    };
                    let Some(artifact) = attachment.artifact.as_ref() else {
                        continue;
                    };
                    // Prepared input history may already contain resolved bytes or a
                    // path. The accepted artifact identity still requires a fresh
                    // availability check before another provider delivery.
                    anyhow::ensure!(
                        artifact.workspace_id.is_empty() || artifact.workspace_id == workspace_id,
                        "historical attachment {message_index}:{part_index} belongs to another workspace"
                    );
                    let version_id = artifact.artifact_version_id.as_deref().ok_or_else(|| {
                        anyhow::anyhow!(
                            "historical attachment {message_index}:{part_index} has no accepted artifact version"
                        )
                    })?;
                    let resolved = self
                        .artifact_service
                        .resolve_provider_attachment(
                            workspace_id,
                            artifact.artifact_id.as_str(),
                            Some(version_id),
                        )
                        .await
                        .with_context(|| {
                            format!(
                                "failed to materialize accepted historical artifact `{}` version `{version_id}`",
                                artifact.artifact_id
                            )
                        })?;
                    anyhow::ensure!(
                        resolved.version_id.as_deref() == Some(version_id),
                        "historical artifact resolver changed the accepted version"
                    );
                    let resolved_is_image = match resolved.content_type {
                        pioneer_provider::InputContentType::Image => true,
                        pioneer_provider::InputContentType::File
                        | pioneer_provider::InputContentType::Text => false,
                        pioneer_provider::InputContentType::Audio
                        | pioneer_provider::InputContentType::Video => anyhow::bail!(
                            "historical artifact {message_index}:{part_index} has unsupported content type {:?}",
                            resolved.content_type
                        ),
                    };
                    anyhow::ensure!(
                        resolved_is_image == expected_image,
                        "historical attachment kind changed after accepted capture"
                    );
                    // Validate availability even for saved materialized bytes, but
                    // preserve their accepted representation on subsequent requests.
                    if matches!(attachment.source, pioneer_provider::AttachmentDataSource::Reference { .. }) {
                        *attachment = resolved.attachment;
                    }
                }
            }
            Ok(history)
        })
        .await
    }

    async fn persist_cli_runtime_prompt_manifest(
        &self,
        thread_id: &str,
        turn_id: &str,
        plan: &pioneer_promt::CompiledInstructionDeliveryPlan,
    ) -> anyhow::Result<()> {
        let manifest = crate::cli_runtime::context::cli_runtime_prompt_manifest_from_plan(plan);
        self.thread_manager
            .set_turn_prompt_manifest(thread_id, turn_id, manifest.clone())
            .await;
        self.crud_store
            .update_turn_prompt_manifest(thread_id, turn_id, &manifest, now_timestamp_secs())
            .await
            .with_context(|| {
                format!("failed to update prompt manifest for CLI runtime turn `{turn_id}`")
            })?;
        Ok(())
    }

    async fn refresh_cli_history_before_dispatch(
        &self,
        outcome: &crate::thread::TurnStartOutcome,
        old_basis: &crate::cli_runtime::thread_binding::CliRuntimeContextBasis,
        old_proof: &pioneer_crud::compaction::HistoryPublication,
        rebuild: &CliHistoryRebuild,
        params: &mut crate::cli_runtime::manager::CLIAgentRuntimeTurnStartParams,
        head: Option<&crate::cli_runtime::thread_binding::CliRuntimeDeliveredTurn>,
    ) -> anyhow::Result<()> {
        let turn = &outcome.materialization.turn.id;
        let workspace = &outcome.materialization.thread.workspace_id;
        let thread = &outcome.materialization.thread.id;
        let binding = self
            .crud_store
            .get_cli_runtime_turn_binding(turn)
            .await?
            .context("initial CLI binding disappeared")?;
        anyhow::ensure!(
            binding.thread_id == *thread
                && binding.workspace_id == *workspace
                && binding.native_thread_id == params.native_thread_id
                && binding.status == "starting"
                && binding.native_turn_id.is_none(),
            "CLI dispatch ownership changed"
        );
        let prior: JsonValue = serde_json::from_str(&binding.input_mapping_json)?;
        let accepted = crate::cli_runtime::thread_binding::sent_context_basis_from_input_mapping(
            &binding.input_mapping_json,
        )?;
        anyhow::ensure!(
            accepted
                .as_ref()
                .is_some_and(|sent| &sent.completed == old_basis),
            "CLI accepted frame changed"
        );
        let mut mapping = rebuild.original_input.clone();
        let delivery = self
            .compile_cli_runtime_delivery_plan_for_turn(
                rebuild,
                &binding.runtime_id,
                outcome,
                &binding.continuation_thread_id,
                true,
                None,
                &mut mapping,
                None,
                !old_proof.lanes.is_empty(),
                3,
            )
            .await?;
        let (prepared, _) = delivery
            .prepared_history
            .context("fresh CLI preparation is missing")?;
        let sent = delivery
            .sent_context_basis
            .context("fresh CLI receipt is missing")?;
        anyhow::ensure!(
            self.cli_history_is_current(workspace, &sent.completed, Some(&prepared.publication))
                .await?,
            "history changed again during CLI refresh"
        );
        // An open session already has its governing instructions. Verify the
        // refreshed plan against that same immutable provider projection.
        crate::cli_runtime::instruction_projection::persist_cli_runtime_instruction_projection(
            self.crud_store.as_ref(),
            turn,
            rebuild.runtime_kind,
            &delivery.plan,
            &params.elevated_instructions,
        )
        .await?;
        let encoded = Self::cli_start_mapping(
            &mapping,
            &delivery.plan,
            Some(&sent),
            rebuild.runtime_kind,
            params.effort.as_deref(),
            params.personality.as_deref(),
            params.summary.as_deref(),
            head.filter(|_| prior.get("taskInitialContinuationHead").is_some()),
        )?;
        let input = serde_json::to_value(&mapping.input)?;
        self.crud_store
            .refresh_cli_start_history(
                &binding,
                encoded,
                &sent.completed.history_json,
                &prepared.publication,
            )
            .await?;
        self.persist_cli_runtime_prompt_manifest(thread, turn, &delivery.plan)
            .await?;
        anyhow::ensure!(
            !self
                .user_turn_cancel_intents
                .lock()
                .await
                .contains_key(&(thread.clone(), turn.clone()))
                && !self.cli_history_shutdown.is_cancelled(),
            "CLI refresh cancelled"
        );
        anyhow::ensure!(
            self.cli_history_is_current(workspace, &sent.completed, Some(&prepared.publication))
                .await?,
            "history changed again before refreshed CLI dispatch"
        );
        anyhow::ensure!(
            self.crud_store
                .get_turn(thread, turn)
                .await?
                .is_some_and(|(_, t)| t.status == TurnStatus::InProgress),
            "CLI turn ended before refreshed dispatch"
        );
        params.input = input;
        Ok(())
    }

    fn cli_start_mapping(
        input_mapping: &pioneer_cli_agent_runtime::input::CLIRuntimeTurnInputMapping,
        plan: &pioneer_promt::CompiledInstructionDeliveryPlan,
        sent: Option<&crate::cli_runtime::thread_binding::CliRuntimeSentContextBasis>,
        runtime_kind: CLIAgentRuntimeKind,
        effort: Option<&str>,
        personality: Option<&str>,
        summary: Option<&str>,
        task_head: Option<&crate::cli_runtime::thread_binding::CliRuntimeDeliveredTurn>,
    ) -> anyhow::Result<String> {
        pioneer_crud::serialize_cli_runtime_json(input_mapping)
            .and_then(|json| {
                let Some(head) = task_head else {
                    return Ok(json);
                };
                let mut mapping: JsonValue = serde_json::from_str(&json)?;
                mapping
                    .as_object_mut()
                    .context("CLI input mapping must be an object")?
                    .insert(
                        "taskInitialContinuationHead".to_owned(),
                        serde_json::to_value(head)?,
                    );
                pioneer_crud::serialize_cli_runtime_json(&mapping)
            })
            .and_then(|json| crate::cli_runtime::context::persist_inventory_mapping(&json, plan))
            .and_then(|json| match sent {
                Some(basis) => {
                    crate::cli_runtime::thread_binding::persist_sent_context_basis_in_input_mapping(
                        json.as_str(),
                        basis,
                    )
                }
                None => Ok(json),
            })
            .and_then(|json| {
                crate::cli_runtime::turn_binding::persist_cli_model_options(
                    json,
                    runtime_kind,
                    effort,
                    personality,
                    summary,
                )
            })
    }

    async fn persist_cli_runtime_input_mapping_if_thread_bound(
        &self,
        runtime_id: &str,
        runtime_kind: CLIAgentRuntimeKind,
        continuation_thread_id: &str,
        input_mapping_json: String,
        sandbox_json: Option<String>,
        approval_policy: Option<String>,
        outcome: &crate::thread::TurnStartOutcome,
        proof: Option<&pioneer_crud::compaction::HistoryPublication>,
    ) -> anyhow::Result<()> {
        let Some(thread_binding) = self
            .crud_store
            .get_cli_runtime_thread_binding(continuation_thread_id)
            .await?
        else {
            return Ok(());
        };
        let created_at = cli_runtime_binding_timestamp();

        crate::cli_runtime::turn_binding::persist_cli_runtime_binding_with_history(
            self.crud_store.as_ref(),
            crate::cli_runtime::turn_binding::CLIAgentRuntimeTurnBindingStartRequest {
                workspace_id: outcome.started_notification.workspace_id.clone(),
                thread_id: outcome.started_notification.thread_id.clone(),
                continuation_thread_id: continuation_thread_id.to_owned(),
                turn_id: outcome.started_notification.turn.id.clone(),
                runtime_id: runtime_id.to_owned(),
                runtime_kind: cli_runtime_protocol_kind_label(runtime_kind).to_owned(),
                native_thread_id: thread_binding.native_thread_id,
                request_id: None,
                model: Some(outcome.materialization.thread.model.clone()),
                cwd: thread_binding.native_cwd,
                sandbox_json,
                approval_policy,
                input_mapping_json,
                created_at,
            },
            proof,
        )
        .await?;
        Ok(())
    }

    async fn finish_turn_start_success(
        &self,
        connection_id: ConnectionId,
        request_id: RequestId,
        outcome: &crate::thread::TurnStartOutcome,
        user_message_capability_attachments: &[pioneer_protocol::UserMessageAttachment],
    ) -> bool {
        self.session_manager
            .set_connection_workspace(
                connection_id,
                Some(outcome.started_notification.workspace_id.clone()),
            )
            .await;
        if !message_future(
            self.publish_turn_start_success(outcome, user_message_capability_attachments),
        )
        .await
        {
            self.send_error(
                connection_id,
                public_turn_error(
                    Some(request_id),
                    INVALID_REQUEST_CODE,
                    pioneer_protocol::PublicErrorStage::Persistence,
                    "failed to commit native turn start lifecycle".to_owned(),
                ),
            )
            .await;
            return false;
        }
        let response = match JsonRpcResponse::from_result(request_id, &outcome.response) {
            Ok(response) => response,
            Err(error) => {
                self.send_error(
                    connection_id,
                    public_turn_error(
                        None,
                        INVALID_REQUEST_CODE,
                        pioneer_protocol::PublicErrorStage::Delivery,
                        format!("failed to encode response: {error}"),
                    ),
                )
                .await;
                return true;
            }
        };
        if let Err(error) = self.send_json(connection_id, &response).await {
            warn!(
                connection_id,
                error = %format!("{error:#}"),
                "failed to send turn/start response"
            );
            return true;
        }
        true
    }

    async fn finish_voice_session_finalize_accepted_turn_start_success(
        &self,
        connection_id: ConnectionId,
        outcome: &crate::thread::TurnStartOutcome,
        user_message_capability_attachments: &[pioneer_protocol::UserMessageAttachment],
        session_id: &str,
    ) -> bool {
        self.session_manager
            .set_connection_workspace(
                connection_id,
                Some(outcome.started_notification.workspace_id.clone()),
            )
            .await;
        if !message_future(
            self.publish_turn_start_success(outcome, user_message_capability_attachments),
        )
        .await
        {
            self.send_voice_session_result_notification(
                connection_id,
                outcome.started_notification.thread_id.as_str(),
                VoiceSessionResultNotification {
                    session_id: session_id.to_owned(),
                    outcome: VoiceSessionOutcome::Failed,
                    turn_id: Some(outcome.started_notification.turn.id.clone()),
                    error: Some(VoiceError {
                        kind: VoiceErrorKind::Unknown,
                        message: "failed to publish CLI runtime turn start".to_owned(),
                        public_error: None,
                    }),
                },
            )
            .await;
            return false;
        }
        self.send_voice_session_result_notification(
            connection_id,
            outcome.started_notification.thread_id.as_str(),
            VoiceSessionResultNotification {
                session_id: session_id.to_owned(),
                outcome: VoiceSessionOutcome::TurnStarted,
                turn_id: Some(outcome.started_notification.turn.id.clone()),
                error: None,
            },
        )
        .await;
        true
    }

    pub(super) async fn publish_turn_start_success(
        &self,
        outcome: &crate::thread::TurnStartOutcome,
        user_message_capability_attachments: &[pioneer_protocol::UserMessageAttachment],
    ) -> bool {
        self.publish_materialized_turn_start(outcome, Some(user_message_capability_attachments))
            .await
    }

    /// A linked projection may already have committed the typed user message
    /// atomically with TurnStarted. Never replace it with a second lifecycle.
    pub(super) async fn publish_materialized_turn_start(
        &self,
        outcome: &crate::thread::TurnStartOutcome,
        pending_input: Option<&[pioneer_protocol::UserMessageAttachment]>,
    ) -> bool {
        // Use the committed/materialized visibility before adding dirty IDs:
        // hidden execution children are not members of the canonical sidebar.
        // Their timeline still publishes below; Run lifecycle owns root activity.
        let sidebar_visible = outcome.materialization.thread.sidebar_visibility
            == pioneer_protocol::ThreadSidebarVisibility::Visible;
        if sidebar_visible {
            self.dirty_push(
                &outcome.started_notification.workspace_id,
                Some(&outcome.started_notification.thread_id),
                None,
                None,
                false,
                None,
            );
        }
        if let Some(user_message_capability_attachments) = pending_input
            && publishes_user_message_on_start(outcome)
            && let Err(error) = message_future(self.emit_user_message_item_lifecycle(
                outcome.started_notification.workspace_id.as_str(),
                outcome.started_notification.thread_id.as_str(),
                outcome.started_notification.turn.id.as_str(),
                outcome.materialization.input.as_slice(),
                user_message_capability_attachments,
            ))
            .await
        {
            warn!(
                thread_id = outcome.started_notification.thread_id,
                turn_id = outcome.started_notification.turn.id,
                error = %format!("{error:#}"),
                "failed to commit native turn start item lifecycle"
            );
            return false;
        }
        self.send_notification_to_authorized_thread_connections(
            outcome.started_notification.thread_id.as_str(),
            events::TURN_STARTED,
            &outcome.started_notification,
            outcome.started_notification_connection_ids.clone(),
        )
        .await;
        if sidebar_visible {
            self.notify_thread_unread_legacy(
                &outcome.started_notification.workspace_id,
                &outcome.started_notification.thread_id,
            )
            .await;
        }

        // Spawn background title generation on first turn (fire-and-forget) only for user-origin threads.
        if outcome.materialization.thread.name.is_none()
            && matches!(
                outcome.materialization.thread.origin_kind,
                pioneer_protocol::ThreadOriginKind::User
                    | pioneer_protocol::ThreadOriginKind::Collaborative
                    | pioneer_protocol::ThreadOriginKind::DirectMessage
            )
        {
            self.spawn_initial_thread_title_task(
                outcome.started_notification.thread_id.clone(),
                first_user_text(outcome.materialization.input.as_slice()),
            );
        }

        true
    }

    pub(super) async fn turn_cancel(
        &self,
        request_context: &RequestContext,
        authorization: &AuthorizedTurn,
        request_id: RequestId,
        params: TurnCancelParams,
    ) {
        let connection_id = request_context.connection_id();
        if authorization.thread_id() != params.thread_id.trim()
            || authorization.turn_id() != params.turn_id.trim()
        {
            self.send_error(
                connection_id,
                AuthorizationExternalError::NotFound.response(request_id),
            )
            .await;
            return;
        }
        if params.thread_id.trim().is_empty() || params.turn_id.trim().is_empty() {
            self.send_error(
                connection_id,
                public_turn_error(
                    Some(request_id),
                    INVALID_PARAMS_CODE,
                    pioneer_protocol::PublicErrorStage::Execution,
                    format!(
                        "invalid params for `{}`: `thread_id` and `turn_id` are required",
                        methods::TURN_CANCEL
                    ),
                ),
            )
            .await;
            return;
        }

        let thread_id = params.thread_id.trim().to_owned();
        let turn_id = params.turn_id.trim().to_owned();
        let reason = params
            .reason
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .unwrap_or("turn cancelled by user")
            .to_owned();

        let Some((workspace_id, turn)) = self
            .thread_manager
            .turn_get(thread_id.as_str(), turn_id.as_str())
            .await
        else {
            self.send_error(
                connection_id,
                public_turn_error(
                    Some(request_id),
                    INVALID_REQUEST_CODE,
                    pioneer_protocol::PublicErrorStage::Execution,
                    format!("turn `{turn_id}` not found in thread `{thread_id}`"),
                ),
            )
            .await;
            return;
        };
        if workspace_id != authorization.workspace_id() {
            self.send_error(
                connection_id,
                AuthorizationExternalError::NotFound.response(request_id),
            )
            .await;
            return;
        }

        if let Ok(Some(b)) = self.crud_store.linked_turn_binding(&turn_id).await
            && b.thread_id == thread_id
            && b.history_owner
            && !b.executor
        {
            if self.stop_foreground(&b).await.is_ok()
                && let Ok(Some((workspace_id, turn))) =
                    self.crud_store.get_turn(&thread_id, &turn_id).await
            {
                self.send_turn_cancel_response(
                    connection_id,
                    request_id,
                    TurnCancelResponse {
                        thread_id,
                        workspace_id,
                        turn,
                    },
                )
                .await;
            } else {
                self.send_error(
                    connection_id,
                    AuthorizationExternalError::Unavailable.response(request_id),
                )
                .await;
            }
            return;
        }

        if turn.status == TurnStatus::Completed && self.agent_manager.has_context_controller().await
        {
            // Completed user work remains completed. Stop applies to its owned
            // context preparation, including an operation recovered after loss
            // of the in-memory worker. Persist the fence before acknowledging.
            let stopped = async {
                self.crud_store
                    .compaction_stop_execution(
                        &workspace_id,
                        &thread_id,
                        &crate::compaction::native_owner(&workspace_id, &thread_id),
                        &turn_id,
                    )
                    .await?;
                self.stop_completed_history_check(&workspace_id, &thread_id, &turn_id)
                    .await;
                match self
                    .agent_manager
                    .cancel_turn(&thread_id, &turn_id, &reason)
                    .await
                {
                    Ok(())
                    | Err(
                        pioneer_agent::AgentControlError::ThreadNotFound
                        | pioneer_agent::AgentControlError::NoActiveTurn
                        | pioneer_agent::AgentControlError::TurnMismatch,
                    ) => Ok::<_, anyhow::Error>(()),
                    Err(error) => Err(anyhow::anyhow!(
                        "context cancellation was not acknowledged: {error:?}"
                    )),
                }
            }
            .await;
            if stopped.is_err() {
                self.send_error(
                    connection_id,
                    public_turn_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        pioneer_protocol::PublicErrorStage::Persistence,
                        "failed to stop completed-turn context preparation".to_owned(),
                    ),
                )
                .await;
                return;
            }
        }

        if turn.status != TurnStatus::InProgress {
            if turn.status == TurnStatus::Interrupted
                && !self
                    .mark_turn_interrupted(
                        thread_id.clone(),
                        turn_id.clone(),
                        turn.error.clone().unwrap_or_else(|| reason.clone()),
                    )
                    .await
            {
                self.send_error(
                    connection_id,
                    public_turn_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        pioneer_protocol::PublicErrorStage::Persistence,
                        format!(
                            "failed to reconcile interrupted turn `{turn_id}` in thread `{thread_id}`"
                        ),
                    ),
                )
                .await;
                return;
            }
            self.send_turn_cancel_response(
                connection_id,
                request_id,
                TurnCancelResponse {
                    thread_id,
                    workspace_id,
                    turn,
                },
            )
            .await;
            return;
        }

        let cancel_owner = match self.crud_store.get_turn_execution(&turn_id).await {
            Ok(owner) => owner,
            Err(error) => {
                self.send_error(
                    connection_id,
                    public_turn_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        pioneer_protocol::PublicErrorStage::Persistence,
                        format!("failed to read cancellation ownership: {error:#}"),
                    ),
                )
                .await;
                return;
            }
        };
        let cancel_intent_key = (thread_id.clone(), turn_id.clone());
        let reason = self
            .user_turn_cancel_intents
            .lock()
            .await
            .entry(cancel_intent_key.clone())
            .and_modify(|intent| intent.pending_requests += 1)
            .or_insert_with(|| super::UserTurnCancellationIntent {
                pending_requests: 1,
                reason: reason.clone(),
                actor_id: Some(request_context.principal().principal_id.to_string()),
            })
            .reason
            .clone();

        if let Err(error) = self
            .cancel_root_agent_work_graph_for_turn(thread_id.as_str(), &turn, reason.as_str())
            .await
        {
            self.release_user_turn_cancel_intent(&cancel_intent_key)
                .await;
            warn!(
                thread_id,
                turn_id,
                error = %format!("{error:#}"),
                failure_class = "root_agent_work_graph_fence_failed",
                "failed to fence cancelled root Agent work graph"
            );
            self.send_error(
                connection_id,
                public_turn_error(
                    Some(request_id),
                    INVALID_REQUEST_CODE,
                    pioneer_protocol::PublicErrorStage::Persistence,
                    "failed to cancel the root Agent work graph".to_owned(),
                ),
            )
            .await;
            return;
        }

        let cli_transition = match self.cli_runtime_turn_resume_transition(&turn_id).await {
            Ok(transition) => transition.map(Arc::new),
            Err(error) => {
                self.release_user_turn_cancel_intent(&cancel_intent_key)
                    .await;
                self.send_error(
                    connection_id,
                    public_turn_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        pioneer_protocol::PublicErrorStage::Persistence,
                        format!("failed to acquire CLI cancellation ownership: {error:#}"),
                    ),
                )
                .await;
                return;
            }
        };
        self.mcp_service
            .cancel_turn_mcp_invocations(turn_id.as_str());

        let cli_turn_binding = match self
            .crud_store
            .get_cli_runtime_turn_binding_control(turn_id.as_str())
            .await
        {
            Ok(binding) => binding,
            Err(error) => {
                self.release_user_turn_cancel_intent(&cancel_intent_key)
                    .await;
                self.send_error(
                    connection_id,
                    public_turn_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        pioneer_protocol::PublicErrorStage::Persistence,
                        format!("failed to load CLI runtime turn binding: {error:#}"),
                    ),
                )
                .await;
                return;
            }
        };
        if let Some(cli_turn_binding) =
            cli_turn_binding.filter(|binding| binding.thread_id == thread_id)
        {
            if !self
                .mark_turn_interrupted(thread_id.clone(), turn_id.clone(), reason.clone())
                .await
            {
                if let Some((workspace_id, turn)) = self
                    .projected_terminal_cancel_outcome(
                        thread_id.as_str(),
                        turn_id.as_str(),
                        cancel_owner.as_ref(),
                    )
                    .await
                    .ok()
                    .flatten()
                {
                    self.release_user_turn_cancel_intent(&cancel_intent_key)
                        .await;
                    self.send_turn_cancel_response(
                        connection_id,
                        request_id,
                        TurnCancelResponse {
                            thread_id,
                            workspace_id,
                            turn,
                        },
                    )
                    .await;
                    return;
                }
                self.release_user_turn_cancel_intent(&cancel_intent_key)
                    .await;
                self.send_error(
                    connection_id,
                    public_turn_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        pioneer_protocol::PublicErrorStage::Persistence,
                        format!("failed to interrupt turn `{turn_id}` in thread `{thread_id}`"),
                    ),
                )
                .await;
                return;
            }
            self.cleanup_cli_runtime_terminal_turn_status_with_transition(
                &cli_turn_binding,
                TurnStatus::Interrupted,
                &reason,
                cli_transition.as_ref(),
            )
            .await;
            self.release_user_turn_cancel_intent(&cancel_intent_key)
                .await;

            let Some((workspace_id, turn)) = self
                .thread_manager
                .turn_get(thread_id.as_str(), turn_id.as_str())
                .await
            else {
                self.send_error(
                    connection_id,
                    public_turn_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        pioneer_protocol::PublicErrorStage::Observation,
                        format!("turn `{turn_id}` disappeared after cancellation"),
                    ),
                )
                .await;
                return;
            };

            self.send_turn_cancel_response(
                connection_id,
                request_id,
                TurnCancelResponse {
                    thread_id,
                    workspace_id,
                    turn,
                },
            )
            .await;
            return;
        }

        let interrupted = self
            .mark_turn_interrupted(thread_id.clone(), turn_id.clone(), reason.clone())
            .await;
        if !interrupted {
            self.release_user_turn_cancel_intent(&cancel_intent_key)
                .await;
            // Cancellation races with fail-closed admission/runtime paths.
            // A competing projected terminal outcome can settle this request.
            // Interrupted still requires the cancellation completion checks;
            // its provisional memory state alone cannot acknowledge Stop.
            if let Some((workspace_id, turn)) = self
                .projected_terminal_cancel_outcome(
                    thread_id.as_str(),
                    turn_id.as_str(),
                    cancel_owner.as_ref(),
                )
                .await
                .ok()
                .flatten()
            {
                self.send_turn_cancel_response(
                    connection_id,
                    request_id,
                    TurnCancelResponse {
                        thread_id,
                        workspace_id,
                        turn,
                    },
                )
                .await;
                return;
            }
            self.send_error(
                connection_id,
                public_turn_error(
                    Some(request_id),
                    INVALID_REQUEST_CODE,
                    pioneer_protocol::PublicErrorStage::Persistence,
                    format!("failed to interrupt turn `{turn_id}` in thread `{thread_id}`"),
                ),
            )
            .await;
            return;
        }

        // The durable lifecycle transition is the cancellation commit point.
        // Runtime signalling is deliberately downstream and best-effort: a
        // provider actor that is blocked while publishing data-plane events
        // cannot make the control-plane request fail or hang.
        match self
            .agent_manager
            .cancel_turn(thread_id.as_str(), turn_id.as_str(), reason.as_str())
            .await
        {
            Ok(()) => {}
            Err(pioneer_agent::AgentControlError::ThreadNotFound)
            | Err(pioneer_agent::AgentControlError::NoActiveTurn) => {
                debug!(
                    thread_id,
                    turn_id, "agent runtime had no active owner after durable cancellation"
                );
            }
            Err(error) => warn!(
                thread_id,
                turn_id,
                error = %error,
                "durable cancellation committed but runtime signalling failed"
            ),
        }
        self.release_user_turn_cancel_intent(&cancel_intent_key)
            .await;

        let Some((workspace_id, turn)) = self
            .thread_manager
            .turn_get(thread_id.as_str(), turn_id.as_str())
            .await
        else {
            self.send_error(
                connection_id,
                public_turn_error(
                    Some(request_id),
                    INVALID_REQUEST_CODE,
                    pioneer_protocol::PublicErrorStage::Observation,
                    format!("turn `{turn_id}` disappeared after cancellation"),
                ),
            )
            .await;
            return;
        };

        self.send_turn_cancel_response(
            connection_id,
            request_id,
            TurnCancelResponse {
                thread_id,
                workspace_id,
                turn,
            },
        )
        .await;
    }

    pub(super) async fn cancel_task_cli_runtime_turn(
        &self,
        thread_id: &str,
        turn_id: &str,
        reason: &str,
    ) -> anyhow::Result<bool> {
        let Some(binding) = self
            .crud_store
            .get_cli_runtime_turn_binding_control(turn_id)
            .await?
        else {
            return Ok(false);
        };
        if binding.thread_id != thread_id {
            anyhow::bail!(
                "CLI runtime turn binding `{turn_id}` belongs to thread `{}`, not `{thread_id}`",
                binding.thread_id
            );
        }
        let expected = self
            .crud_store
            .cli_runtime_turn_terminal_control_guard(&binding)
            .await?;
        let transition = self
            .try_cli_runtime_turn_transition(&binding)
            .await?
            .context("CLI session cancellation is deferred while its transition is owned")?;
        anyhow::ensure!(
            expected.is_some()
                && self
                    .crud_store
                    .cli_runtime_turn_terminal_control_guard(&binding)
                    .await?
                    == expected,
            "CLI cancellation source changed"
        );
        self.mcp_service.cancel_turn_mcp_invocations(turn_id);
        if !self
            .mark_turn_interrupted(thread_id.to_owned(), turn_id.to_owned(), reason.to_owned())
            .await
        {
            anyhow::bail!("failed to interrupt CLI runtime turn `{turn_id}`");
        }
        self.cleanup_cli_runtime_terminal_turn_status_with_transition(
            &binding,
            TurnStatus::Interrupted,
            reason,
            Some(&transition),
        )
        .await;
        Ok(true)
    }

    async fn send_turn_cancel_response(
        &self,
        connection_id: ConnectionId,
        request_id: RequestId,
        response_payload: TurnCancelResponse,
    ) {
        self.foreground_starts
            .before_turn_snapshot(&response_payload.thread_id, &response_payload.turn.id)
            .await;
        let response = match JsonRpcResponse::from_result(request_id, &response_payload) {
            Ok(response) => response,
            Err(error) => {
                self.send_error(
                    connection_id,
                    public_turn_error(
                        None,
                        INVALID_REQUEST_CODE,
                        pioneer_protocol::PublicErrorStage::Delivery,
                        format!("failed to encode response: {error}"),
                    ),
                )
                .await;
                return;
            }
        };

        if let Err(error) = self.send_json(connection_id, &response).await {
            warn!(
                connection_id,
                error = %format!("{error:#}"),
                "failed to send turn/cancel response"
            );
        }
    }

    pub(super) async fn turn_resume(
        &self,
        request_context: &RequestContext,
        authorization: &AuthorizedTurn,
        request_id: RequestId,
        params: TurnResumeParams,
    ) {
        let connection_id = request_context.connection_id();
        if authorization.thread_id() != params.thread_id.trim()
            || authorization.turn_id() != params.turn_id.trim()
        {
            self.send_error(
                connection_id,
                AuthorizationExternalError::NotFound.response(request_id),
            )
            .await;
            return;
        }
        if params.thread_id.trim().is_empty() || params.turn_id.trim().is_empty() {
            self.send_error(
                connection_id,
                public_turn_error(
                    Some(request_id),
                    INVALID_PARAMS_CODE,
                    pioneer_protocol::PublicErrorStage::Execution,
                    format!(
                        "invalid params for `{}`: `thread_id` and `turn_id` are required",
                        methods::TURN_RESUME
                    ),
                ),
            )
            .await;
            return;
        }

        let thread_id = params.thread_id.trim().to_owned();
        let turn_id = params.turn_id.trim().to_owned();
        let recovery_job_id = params
            .recovery_job_id
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned);

        let Some((workspace_id, turn)) = (match self
            .crud_store
            .get_turn(thread_id.as_str(), turn_id.as_str())
            .await
        {
            Ok(value) => value,
            Err(error) => {
                self.send_error(
                    connection_id,
                    public_turn_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        pioneer_protocol::PublicErrorStage::Observation,
                        format!("failed to fetch turn before resume: {error:#}"),
                    ),
                )
                .await;
                return;
            }
        }) else {
            self.send_error(
                connection_id,
                public_turn_error(
                    Some(request_id),
                    INVALID_REQUEST_CODE,
                    pioneer_protocol::PublicErrorStage::Observation,
                    format!("turn `{turn_id}` not found in thread `{thread_id}`"),
                ),
            )
            .await;
            return;
        };
        if workspace_id != authorization.workspace_id() {
            self.send_error(
                connection_id,
                AuthorizationExternalError::NotFound.response(request_id),
            )
            .await;
            return;
        }

        if turn.status != TurnStatus::Blocked {
            self.send_error(
                connection_id,
                public_turn_error(
                    Some(request_id),
                    INVALID_REQUEST_CODE,
                    pioneer_protocol::PublicErrorStage::Execution,
                    format!("turn `{turn_id}` is not blocked and cannot be resumed"),
                ),
            )
            .await;
            return;
        }

        let now_unix = now_timestamp_secs();
        // Task-owned child Turns have a second durable owner (TaskRun).  Let
        // the task executor reopen that aggregate and dispatch through the
        // native executor; generic recovery would otherwise revive only the
        // Turn and bypass task locks/execution leases.
        let task_owned_resume = match self
            .task_agent_executor
            .resume_blocked_child_turn(
                thread_id.as_str(),
                turn_id.as_str(),
                recovery_job_id.as_deref(),
                now_unix,
            )
            .await
        {
            Ok(value) => value,
            Err(error) => {
                self.send_error(
                    connection_id,
                    public_turn_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        pioneer_protocol::PublicErrorStage::Execution,
                        format!("failed to resume task-owned turn `{turn_id}`: {error:#}"),
                    ),
                )
                .await;
                return;
            }
        };

        let resumed_job_id = match task_owned_resume {
            Some(task_agent_executor::TaskChildResumeOutcome::Resumed { recovery_job_id }) => {
                recovery_job_id
            }
            Some(task_agent_executor::TaskChildResumeOutcome::MissingRuntimeSnapshot {
                recovery_job_id,
            }) => {
                self.send_error(
                    connection_id,
                    public_turn_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        pioneer_protocol::PublicErrorStage::Execution,
                        format!(
                            "task-owned turn `{turn_id}` cannot resume: durable runtime snapshot `{recovery_job_id}` is missing"
                        ),
                    ),
                )
                .await;
                return;
            }
            Some(task_agent_executor::TaskChildResumeOutcome::Conflict { reason }) => {
                self.send_error(
                    connection_id,
                    JsonRpcErrorResponse::new(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        format!("task-owned turn `{turn_id}` resume blocked by aggregate conflict: {reason}"),
                    ),
                )
                .await;
                return;
            }
            Some(task_agent_executor::TaskChildResumeOutcome::NotFound) => {
                self.send_error(
                    connection_id,
                    JsonRpcErrorResponse::new(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        format!(
                            "task-owned turn `{turn_id}` has no resumable blocked TaskRun aggregate"
                        ),
                    ),
                )
                .await;
                return;
            }
            None => {
                let transition = match self.cli_runtime_turn_resume_transition(&turn_id).await {
                    Ok(transition) => transition,
                    Err(error) => {
                        self.send_error(
                            connection_id,
                            JsonRpcErrorResponse::new(
                                Some(request_id),
                                INVALID_REQUEST_CODE,
                                format!("failed to acquire CLI resume ownership: {error:#}"),
                            ),
                        )
                        .await;
                        return;
                    }
                };
                let resumed_job = match self
                    .resume_blocked_turn_control(
                        &workspace_id,
                        thread_id.as_str(),
                        turn_id.as_str(),
                        recovery_job_id.as_deref(),
                        now_unix,
                    )
                    .await
                {
                    Ok(Some(job)) => job,
                    Ok(None) => {
                        self.send_error(
                            connection_id,
                            JsonRpcErrorResponse::new(
                                Some(request_id),
                                INVALID_REQUEST_CODE,
                                format!("turn `{turn_id}` has no blocked recovery job to resume"),
                            ),
                        )
                        .await;
                        return;
                    }
                    Err(error) => {
                        self.send_error(
                            connection_id,
                            JsonRpcErrorResponse::new(
                                Some(request_id),
                                INVALID_REQUEST_CODE,
                                format!("failed to resume turn `{turn_id}`: {error:#}"),
                            ),
                        )
                        .await;
                        return;
                    }
                };

                drop(transition);
                match self.recovery_coordinator.run_due_jobs(now_unix, 16).await {
                    Ok(events) => {
                        for event in events {
                            self.handle_recovery_event(event, now_unix).await;
                        }
                    }
                    Err(error) => {
                        self.send_error(
                            connection_id,
                            JsonRpcErrorResponse::new(
                                Some(request_id),
                                INVALID_REQUEST_CODE,
                                format!(
                                    "turn `{turn_id}` was resumed but recovery start failed: {error:#}"
                                ),
                            ),
                        )
                        .await;
                        return;
                    }
                }
                resumed_job.id
            }
        };

        let turn = match self
            .crud_store
            .get_turn(thread_id.as_str(), turn_id.as_str())
            .await
        {
            Ok(Some((_workspace_id, turn))) => turn,
            Ok(None) => {
                self.send_error(
                    connection_id,
                    public_turn_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        pioneer_protocol::PublicErrorStage::Observation,
                        format!("turn `{turn_id}` disappeared after resume"),
                    ),
                )
                .await;
                return;
            }
            Err(error) => {
                self.send_error(
                    connection_id,
                    public_turn_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        pioneer_protocol::PublicErrorStage::Observation,
                        format!("failed to fetch turn after resume: {error:#}"),
                    ),
                )
                .await;
                return;
            }
        };

        self.foreground_starts
            .before_turn_snapshot(&thread_id, &turn_id)
            .await;
        let response = match JsonRpcResponse::from_result(
            request_id,
            &TurnResumeResponse {
                thread_id,
                workspace_id,
                turn,
                recovery_job_id: resumed_job_id,
            },
        ) {
            Ok(response) => response,
            Err(error) => {
                self.send_error(
                    connection_id,
                    public_turn_error(
                        None,
                        INVALID_REQUEST_CODE,
                        pioneer_protocol::PublicErrorStage::Delivery,
                        format!("failed to encode response: {error}"),
                    ),
                )
                .await;
                return;
            }
        };

        if let Err(error) = self.send_json(connection_id, &response).await {
            warn!(
                connection_id,
                error = %format!("{error:#}"),
                "failed to send turn/resume response"
            );
        }
    }

    pub(super) async fn turn_get(
        &self,
        request_context: &RequestContext,
        authorization: &AuthorizedTurn,
        request_id: RequestId,
        params: TurnGetParams,
    ) {
        let connection_id = request_context.connection_id();
        if authorization.thread_id() != params.thread_id.trim()
            || authorization.turn_id() != params.turn_id.trim()
        {
            self.send_error(
                connection_id,
                AuthorizationExternalError::NotFound.response(request_id),
            )
            .await;
            return;
        }
        if params.thread_id.trim().is_empty() || params.turn_id.trim().is_empty() {
            self.send_error(
                connection_id,
                public_turn_error(
                    Some(request_id),
                    INVALID_PARAMS_CODE,
                    pioneer_protocol::PublicErrorStage::Observation,
                    format!(
                        "invalid params for `{}`: `thread_id` and `turn_id` are required",
                        methods::TURN_GET
                    ),
                ),
            )
            .await;
            return;
        }

        let result = if let Some((workspace_id, turn)) = self
            .thread_manager
            .turn_get(params.thread_id.as_str(), params.turn_id.as_str())
            .await
        {
            Some(TurnGetResponse {
                thread_id: params.thread_id.clone(),
                workspace_id,
                turn,
            })
        } else {
            match self
                .crud_store
                .get_turn(params.thread_id.as_str(), params.turn_id.as_str())
                .await
            {
                Ok(Some((workspace_id, turn))) => Some(TurnGetResponse {
                    thread_id: params.thread_id.clone(),
                    workspace_id,
                    turn,
                }),
                Ok(None) => None,
                Err(error) => {
                    self.send_error(
                        connection_id,
                        public_turn_error(
                            Some(request_id),
                            INVALID_REQUEST_CODE,
                            pioneer_protocol::PublicErrorStage::Observation,
                            format!("failed to fetch turn: {error:#}"),
                        ),
                    )
                    .await;
                    return;
                }
            }
        };

        let Some(result) = result else {
            self.send_error(
                connection_id,
                public_turn_error(
                    Some(request_id),
                    INVALID_REQUEST_CODE,
                    pioneer_protocol::PublicErrorStage::Observation,
                    format!(
                        "turn `{}` in thread `{}` was not found",
                        params.turn_id, params.thread_id
                    ),
                ),
            )
            .await;
            return;
        };
        if result.workspace_id != authorization.workspace_id() {
            self.send_error(
                connection_id,
                AuthorizationExternalError::NotFound.response(request_id),
            )
            .await;
            return;
        }

        self.session_manager
            .set_connection_workspace(connection_id, Some(result.workspace_id.clone()))
            .await;

        self.foreground_starts
            .before_turn_snapshot(&params.thread_id, &params.turn_id)
            .await;
        let response = match JsonRpcResponse::from_result(request_id, &result) {
            Ok(response) => response,
            Err(error) => {
                self.send_error(
                    connection_id,
                    public_turn_error(
                        None,
                        INVALID_REQUEST_CODE,
                        pioneer_protocol::PublicErrorStage::Delivery,
                        format!("failed to encode response: {error}"),
                    ),
                )
                .await;
                return;
            }
        };

        if let Err(error) = self.send_json(connection_id, &response).await {
            warn!(
                connection_id,
                error = %format!("{error:#}"),
                "failed to send turn/get response"
            );
        }
    }

    pub(super) async fn turn_items_page(
        &self,
        request_context: &RequestContext,
        authorization: &AuthorizedTurn,
        request_id: RequestId,
        params: TurnItemsParams,
    ) {
        let connection_id = request_context.connection_id();
        if authorization.thread_id() != params.thread_id.trim()
            || authorization.turn_id() != params.turn_id.trim()
        {
            self.send_error(
                connection_id,
                AuthorizationExternalError::NotFound.response(request_id),
            )
            .await;
            return;
        }
        if params.thread_id.trim().is_empty() || params.turn_id.trim().is_empty() {
            self.send_error(
                connection_id,
                public_turn_error(
                    Some(request_id),
                    INVALID_PARAMS_CODE,
                    pioneer_protocol::PublicErrorStage::Observation,
                    format!(
                        "invalid params for `{}`: `thread_id` and `turn_id` are required",
                        methods::TURN_ITEMS_PAGE
                    ),
                ),
            )
            .await;
            return;
        }

        if params.after_sequence.is_some_and(|cursor| cursor < 0) {
            self.send_error(
                connection_id,
                public_turn_error(
                    Some(request_id),
                    INVALID_PARAMS_CODE,
                    pioneer_protocol::PublicErrorStage::Observation,
                    "turn/items/page cursor must be non-negative".to_owned(),
                ),
            )
            .await;
            return;
        }

        let principal = request_context.principal();
        let policy_service = AuthorizationService::new();
        let Some(role_key) =
            policy_service.resolved_role_key(principal.kind, principal.role_key.as_ref())
        else {
            self.send_error(
                connection_id,
                AuthorizationExternalError::Unavailable.response(request_id),
            )
            .await;
            return;
        };
        let Some(observation_policy) =
            policy_service.observation_resource_policy(principal.kind, principal.role_key.as_ref())
        else {
            self.send_error(
                connection_id,
                AuthorizationExternalError::Unavailable.response(request_id),
            )
            .await;
            return;
        };
        let _observation_permit = match self
            .observation_governor
            .acquire_page(
                principal.principal_id.as_str(),
                role_key,
                authorization.workspace_id(),
                observation_policy,
            )
            .await
        {
            Ok(permit) => permit,
            Err(error) => {
                warn!(
                    principal_id = %principal.principal_id,
                    workspace_id = authorization.workspace_id(),
                    error = %format!("{error:#}"),
                    "turn observation page rejected by resource governor"
                );
                self.send_error(
                    connection_id,
                    AuthorizationExternalError::Unavailable.response(request_id),
                )
                .await;
                return;
            }
        };
        let max_page_items = (observation_policy.max_turn_page_items as usize).max(1);
        let max_page_bytes = observation_policy.max_turn_page_bytes.max(1);
        let limit = params
            .limit
            .map(|limit| limit as usize)
            .unwrap_or(max_page_items)
            .min(max_page_items)
            .max(1);
        let result = match self
            .crud_store
            .get_turn_item_events_page(
                params.thread_id.as_str(),
                params.turn_id.as_str(),
                params.after_sequence,
                limit,
            )
            .await
        {
            Ok(Some(value)) => value,
            Ok(None) => {
                self.send_error(
                    connection_id,
                    public_turn_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        pioneer_protocol::PublicErrorStage::Observation,
                        format!(
                            "turn `{}` in thread `{}` was not found",
                            params.turn_id, params.thread_id
                        ),
                    ),
                )
                .await;
                return;
            }
            Err(error) => {
                self.send_error(
                    connection_id,
                    public_turn_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        pioneer_protocol::PublicErrorStage::Observation,
                        format!("failed to fetch turn items: {error:#}"),
                    ),
                )
                .await;
                return;
            }
        };
        if result.workspace_id != authorization.workspace_id() {
            self.send_error(
                connection_id,
                AuthorizationExternalError::NotFound.response(request_id),
            )
            .await;
            return;
        }

        let mut result = result;
        Self::enrich_turn_item_events_markdown(result.events.as_mut_slice());
        let result = match fit_turn_items_page_to_budget(
            result,
            params.after_sequence,
            max_page_items,
            max_page_bytes,
        ) {
            Ok(result) => result,
            Err(error) => {
                self.send_error(
                    connection_id,
                    public_turn_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        pioneer_protocol::PublicErrorStage::Observation,
                        error,
                    ),
                )
                .await;
                return;
            }
        };

        self.session_manager
            .set_connection_workspace(connection_id, Some(result.workspace_id.clone()))
            .await;

        self.foreground_starts
            .before_turn_snapshot(&params.thread_id, &params.turn_id)
            .await;
        let response = match JsonRpcResponse::from_result(request_id, &result) {
            Ok(response) => response,
            Err(error) => {
                self.send_error(
                    connection_id,
                    public_turn_error(
                        None,
                        INVALID_REQUEST_CODE,
                        pioneer_protocol::PublicErrorStage::Delivery,
                        format!("failed to encode response: {error}"),
                    ),
                )
                .await;
                return;
            }
        };

        if let Err(error) = self.send_json(connection_id, &response).await {
            warn!(
                connection_id,
                error = %format!("{error:#}"),
                "failed to send turn/items response"
            );
        }
    }

    async fn lookup_reasoning_model_capabilities(
        &self,
        workspace_id: &str,
        backend: ReasoningModelLookupBackend<'_>,
        model_id: &str,
    ) -> Result<ProviderModelInfo, pioneer_tasks::TaskStartReason> {
        let model_id = model_id.trim();
        if model_id.is_empty() {
            debug!(
                workspace_id,
                "skipping reasoning model capability lookup because model id is empty"
            );
            return Err(pioneer_tasks::TaskStartReason::ModelIdMissing);
        }

        let model = match backend {
            ReasoningModelLookupBackend::ApiProvider { provider } => self
                .lookup_api_provider_model_for_reasoning(workspace_id, provider, model_id)
                .await
                .ok_or(pioneer_tasks::TaskStartReason::ModelNotFound),
            ReasoningModelLookupBackend::CliRuntime {
                runtime_id,
                runtime_kind,
            } => {
                self.lookup_cli_runtime_model_for_reasoning(
                    workspace_id,
                    runtime_id,
                    runtime_kind,
                    model_id,
                )
                .await
            }
        };

        match model
            .as_ref()
            .ok()
            .and_then(|model| model.capabilities.reasoning.as_ref())
        {
            Some(reasoning) => {
                debug!(
                    workspace_id,
                    model_id,
                    supported = ?reasoning.supported,
                    efforts = ?reasoning.effort_options,
                    source = reasoning_capability_source_label(reasoning.source),
                    "resolved reasoning model capability metadata"
                );
            }
            None if model.is_ok() => {
                debug!(
                    workspace_id,
                    model_id,
                    source = reasoning_capability_source_label(None),
                    "resolved model but reasoning capability metadata is missing"
                );
            }
            None => {
                debug!(
                    workspace_id,
                    model_id,
                    source = reasoning_capability_source_label(None),
                    "reasoning model capability metadata is unavailable"
                );
            }
        }

        model
    }

    async fn resolve_turn_reasoning_effort(
        &self,
        workspace_id: &str,
        backend: ReasoningModelLookupBackend<'_>,
        model_id: &str,
        effort: Option<&str>,
    ) -> Result<Option<String>, (pioneer_tasks::TaskStartReason, String)> {
        let Some(effort) = effort.map(str::trim).filter(|effort| !effort.is_empty()) else {
            return Ok(None);
        };
        let backend_label = reasoning_model_lookup_backend_label(backend);
        let validation_policy = backend.reasoning_effort_validation_policy();
        let model = self
            .lookup_reasoning_model_capabilities(workspace_id, backend, model_id)
            .await;

        let result = resolve_reasoning_effort_for_model(
            validation_policy,
            backend_label.as_str(),
            model_id,
            effort,
            model.as_ref().map_err(|reason| *reason),
        )
        .map(Some);
        let capability_source = reasoning_capability_source_for_model(model.as_ref().ok());
        let supported_efforts = reasoning_effort_options_for_model(model.as_ref().ok());
        match &result {
            Ok(_) => {
                debug!(
                    workspace_id,
                    backend = backend_label.as_str(),
                    model_id,
                    effort,
                    capability_source,
                    supported_efforts = ?supported_efforts,
                    "accepted reasoning effort selection"
                );
            }
            Err((reason, _)) => {
                debug!(
                    workspace_id,
                    backend = backend_label.as_str(),
                    model_id,
                    effort,
                    capability_source,
                    supported_efforts = ?supported_efforts,
                    reason = reason.label(),
                    "rejected reasoning effort selection"
                );
            }
        }
        result
    }

    async fn lookup_api_provider_model_for_reasoning(
        &self,
        workspace_id: &str,
        provider_id: &str,
        model_id: &str,
    ) -> Option<ProviderModelInfo> {
        let provider = match self
            .provider_registry
            .get_or_create_for_workspace(workspace_id, provider_id)
        {
            Ok(provider) => provider,
            Err(error) => {
                debug!(
                    workspace_id,
                    provider = provider_id,
                    model_id,
                    error = %format!("{error:#}"),
                    "failed to create provider for reasoning capability lookup"
                );
                return None;
            }
        };

        match provider.list_models().await {
            Ok(models) => models
                .into_iter()
                .find(|model| model.id == model_id)
                .or_else(|| {
                    debug!(
                        workspace_id,
                        provider = provider_id,
                        model_id,
                        "provider model list did not contain selected model for reasoning lookup"
                    );
                    None
                }),
            Err(error) => {
                debug!(
                    workspace_id,
                    provider = provider_id,
                    model_id,
                    error = %format!("{error:#}"),
                    "failed to list provider models for reasoning capability lookup"
                );
                None
            }
        }
    }

    async fn lookup_cli_runtime_model_for_reasoning(
        &self,
        workspace_id: &str,
        runtime_id: &str,
        runtime_kind: CLIAgentRuntimeKind,
        model_id: &str,
    ) -> Result<ProviderModelInfo, pioneer_tasks::TaskStartReason> {
        use pioneer_tasks::TaskStartReason as Reason;
        let runtime_snapshot = match self
            .cli_selected_model_snapshot_with_reason(workspace_id, runtime_id, model_id)
            .await
        {
            Ok(Some(snapshot)) => snapshot,
            Ok(None) => {
                debug!(
                    workspace_id,
                    runtime_id, model_id, "CLI runtime readiness is absent for reasoning lookup"
                );
                return Err(Reason::ReadinessSnapshotMissing);
            }
            Err((reason, _)) => {
                debug!(
                    ?reason,
                    "failed to read CLI runtime readiness for reasoning lookup"
                );
                return Err(reason);
            }
        };
        if runtime_snapshot.summary.kind != runtime_kind || !runtime_snapshot.summary.enabled {
            debug!(
                workspace_id,
                runtime_id,
                requested_kind = cli_runtime_protocol_kind_label(runtime_kind),
                cached_kind = cli_runtime_protocol_kind_label(runtime_snapshot.summary.kind),
                model_id,
                "CLI runtime readiness does not permit reasoning metadata lookup"
            );
            return Err(if runtime_snapshot.summary.kind != runtime_kind {
                Reason::RuntimeKindMismatch
            } else {
                Reason::RuntimeDisabled
            });
        }

        let Some(model_snapshot) = runtime_snapshot.models else {
            debug!(
                workspace_id,
                runtime_id, model_id, "Gateway CLI model cache is unavailable for reasoning lookup"
            );
            return Err(Reason::ModelCatalogMissing);
        };

        model_snapshot
            .result
            .models
            .into_iter()
            .find(|model| model.id == model_id)
            .map(|model| {
                provider_model_from_runtime_model_for_reasoning_lookup(
                    cli_runtime_provider_key(runtime_id).as_str(),
                    model,
                )
            })
            .ok_or_else(|| {
                debug!(
                    workspace_id,
                    runtime_id,
                    model_id,
                    "CLI runtime model list did not contain selected model for reasoning lookup"
                );
                Reason::ModelNotFound
            })
    }
}

#[derive(Clone, Copy)]
enum ReasoningModelLookupBackend<'a> {
    ApiProvider {
        provider: &'a str,
    },
    CliRuntime {
        runtime_id: &'a str,
        runtime_kind: CLIAgentRuntimeKind,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReasoningEffortValidationPolicy {
    // API adapters consume the typed Pioneer ReasoningEffort enum.
    KnownOnly,
    // CLI runtimes consume the exact values advertised by their model metadata.
    MetadataDefined,
}

impl ReasoningModelLookupBackend<'_> {
    fn reasoning_effort_validation_policy(self) -> ReasoningEffortValidationPolicy {
        match self {
            Self::ApiProvider { .. } => ReasoningEffortValidationPolicy::KnownOnly,
            Self::CliRuntime { .. } => ReasoningEffortValidationPolicy::MetadataDefined,
        }
    }
}

fn reasoning_model_lookup_backend_label(backend: ReasoningModelLookupBackend<'_>) -> String {
    match backend {
        ReasoningModelLookupBackend::ApiProvider { provider } => {
            format!("provider `{provider}`")
        }
        ReasoningModelLookupBackend::CliRuntime { runtime_id, .. } => {
            format!("CLI runtime `{runtime_id}`")
        }
    }
}

fn reasoning_capability_source_label(source: Option<ReasoningCapabilitySource>) -> &'static str {
    match source {
        Some(ReasoningCapabilitySource::ProviderMetadata) => "provider_metadata",
        Some(ReasoningCapabilitySource::CliMetadata) => "cli_metadata",
        Some(ReasoningCapabilitySource::ConfigOverride) => "config_override",
        Some(ReasoningCapabilitySource::Unknown) | None => "unknown",
    }
}

fn reasoning_capability_source_for_model(model: Option<&ProviderModelInfo>) -> &'static str {
    reasoning_capability_source_label(
        model
            .and_then(|model| model.capabilities.reasoning.as_ref())
            .and_then(|reasoning| reasoning.source),
    )
}

fn reasoning_effort_options_for_model(model: Option<&ProviderModelInfo>) -> Option<&[String]> {
    model
        .and_then(|model| model.capabilities.reasoning.as_ref())
        .map(|reasoning| reasoning.effort_options.as_slice())
}

fn normalized_reasoning_effort_for_policy(
    policy: ReasoningEffortValidationPolicy,
    value: &str,
) -> Option<String> {
    match policy {
        ReasoningEffortValidationPolicy::KnownOnly => {
            pioneer_protocol::ReasoningEffort::canonical_value(value).map(str::to_owned)
        }
        ReasoningEffortValidationPolicy::MetadataDefined => {
            pioneer_protocol::normalize_metadata_reasoning_effort(value)
        }
    }
}

fn reasoning_effort_comparison_key(value: &str) -> String {
    pioneer_protocol::reasoning_effort_comparison_key(value).unwrap_or_default()
}

fn supported_efforts_for_error(
    reasoning: &ProviderModelReasoningCapabilities,
    policy: ReasoningEffortValidationPolicy,
) -> String {
    let mut effort_options = Vec::new();
    for effort in &reasoning.effort_options {
        let Some(effort) = normalized_reasoning_effort_for_policy(policy, effort.as_str()) else {
            continue;
        };
        if reasoning.mandatory == Some(true)
            && reasoning_effort_comparison_key(effort.as_str()) == "none"
        {
            continue;
        }
        if !effort_options.contains(&effort) {
            effort_options.push(effort);
        }
    }

    if effort_options.is_empty() {
        "unknown".to_owned()
    } else {
        effort_options.join(", ")
    }
}

fn resolve_reasoning_effort_for_model(
    policy: ReasoningEffortValidationPolicy,
    backend_label: &str,
    model_id: &str,
    effort: &str,
    model: Result<&ProviderModelInfo, pioneer_tasks::TaskStartReason>,
) -> Result<String, (pioneer_tasks::TaskStartReason, String)> {
    use pioneer_tasks::TaskStartReason as Reason;
    let normalized_effort = normalized_reasoning_effort_for_policy(policy, effort).ok_or_else(|| {
        (Reason::ReasoningEffortUnrecognized, format!(
            "reasoning effort `{effort}` is not recognized by Pioneer for {backend_label} model `{model_id}`"
        ))
    })?;
    let normalized_effort_key = reasoning_effort_comparison_key(normalized_effort.as_str());
    let model = model.map_err(|reason| (reason, format!(
            "reasoning effort `{effort}` cannot be used with {backend_label} model `{model_id}` because model capability metadata is unavailable; capability source: unknown"
        )))?;

    let Some(reasoning) = model.capabilities.reasoning.as_ref() else {
        return Err((
            Reason::ReasoningMetadataMissing,
            format!(
                "reasoning effort `{effort}` cannot be used with {backend_label} model `{model_id}` because reasoning capability metadata is missing; capability source: unknown"
            ),
        ));
    };
    let capability_source = reasoning_capability_source_label(reasoning.source);

    if reasoning.supported == Some(false) {
        return Err((
            Reason::ReasoningUnsupported,
            format!(
                "reasoning effort `{effort}` is not supported by {backend_label} model `{model_id}`; supported efforts: {}; capability source: {capability_source}",
                supported_efforts_for_error(reasoning, policy)
            ),
        ));
    }

    if reasoning.supported.is_none() || reasoning.effort_options.is_empty() {
        return Err((
            Reason::ReasoningEffortsUnknown,
            format!(
                "reasoning effort `{effort}` cannot be used with {backend_label} model `{model_id}` because supported reasoning efforts are unknown; capability source: {capability_source}"
            ),
        ));
    }

    if reasoning.mandatory == Some(true) && normalized_effort_key == "none" {
        return Err((
            Reason::ReasoningEffortRequired,
            format!(
                "reasoning effort `{effort}` is not supported by {backend_label} model `{model_id}`; supported efforts: {}; capability source: {capability_source}",
                supported_efforts_for_error(reasoning, policy)
            ),
        ));
    }

    let matched_effort = reasoning
        .effort_options
        .iter()
        .filter_map(|supported_effort| {
            let supported_effort =
                normalized_reasoning_effort_for_policy(policy, supported_effort.as_str())?;
            if reasoning.mandatory == Some(true)
                && reasoning_effort_comparison_key(supported_effort.as_str()) == "none"
            {
                return None;
            }
            Some(supported_effort)
        })
        .find(|supported_effort| {
            reasoning_effort_comparison_key(supported_effort.as_str()) == normalized_effort_key
        });
    let Some(matched_effort) = matched_effort else {
        return Err((
            Reason::ReasoningEffortUnsupported,
            format!(
                "reasoning effort `{effort}` is not supported by {backend_label} model `{model_id}`; supported efforts: {}; capability source: {capability_source}",
                supported_efforts_for_error(reasoning, policy)
            ),
        ));
    };

    Ok(matched_effort)
}

#[cfg(test)]
fn validate_reasoning_effort_for_model(
    backend_label: &str,
    model_id: &str,
    effort: &str,
    model: Option<&ProviderModelInfo>,
) -> Result<(), String> {
    resolve_reasoning_effort_for_model(
        ReasoningEffortValidationPolicy::KnownOnly,
        backend_label,
        model_id,
        effort,
        model.ok_or(pioneer_tasks::TaskStartReason::ModelNotFound),
    )
    .map(|_| ())
    .map_err(|(_, message)| message)
}

fn effective_cli_runtime_effort(
    requested_reasoning_effort: Option<&str>,
    cli_runtime_effort: Option<&str>,
) -> Result<Option<String>, String> {
    let requested_reasoning_effort =
        requested_reasoning_effort.map(normalized_reasoning_effort_for_comparison);
    let cli_runtime_effort = cli_runtime_effort.map(normalized_reasoning_effort_for_comparison);

    match (
        requested_reasoning_effort.as_deref(),
        cli_runtime_effort.as_deref(),
    ) {
        (Some(requested), Some(cli)) if requested != cli => Err(format!(
            "CLI runtime reasoning effort conflict: top-level reasoning effort `{requested}` does not match cli_runtime_options effort `{cli}`"
        )),
        (Some(requested), _) => Ok(Some(requested.to_owned())),
        (None, Some(cli)) => Ok(Some(cli.to_owned())),
        (None, None) => Ok(None),
    }
}

fn normalized_reasoning_effort_for_comparison(value: &str) -> String {
    reasoning_effort_comparison_key(value)
}

pub(super) fn provider_model_from_runtime_model_for_reasoning_lookup(
    provider_key: &str,
    model: RuntimeModelInfo,
) -> ProviderModelInfo {
    let supports_reasoning = model
        .supports_reasoning
        .or_else(|| (!model.effort_options.is_empty()).then_some(true));
    let reasoning = supports_reasoning.map(|supported| ProviderModelReasoningCapabilities {
        native: Default::default(),
        supported: Some(supported),
        effort_options: model.effort_options.clone(),
        default_effort: None,
        mandatory: None,
        supports_token_budget: None,
        source: Some(ReasoningCapabilitySource::CliMetadata),
    });

    ProviderModelInfo {
        service_modes: None,
        context_authority: None,
        context_tiers: None,
        id: model.id,
        name: model.name,
        description: model.description,
        created: None,
        provider: provider_key.to_owned(),
        owned_by: None,
        limits: ProviderModelLimits {
            max_input_tokens: model.max_input_tokens,
            max_output_tokens: model.max_output_tokens,
            context_window: model.max_input_tokens,
        },
        capabilities: ProviderModelCapabilities {
            chat: None,
            chat_operation: None,
            native_decision: None,
            vision: model.supports_vision,
            tool_calling: None,
            json_output: None,
            streaming: Some(true),
            decision: None,
            question_types: None,
            probability_distribution: None,
            embeddings: None,
            transcription: None,
            thinking: supports_reasoning,
            reasoning,
            fine_tuning: None,
            input_modalities: (!model.input_modalities.is_empty())
                .then_some(model.input_modalities),
            min_input_images: None,
            max_input_images: None,
            video_first_frame: None,
            speech_voices: vec![],
            speech_format: None,
            output_modalities: (!model.output_modalities.is_empty())
                .then_some(model.output_modalities),
        },
        transcription: None,
        pricing: None,
        active: model.active,
        family: model.family,
        lifecycle_status: None,
    }
}

pub(super) fn requested_reasoning_effort(params: &TurnStartParams) -> Option<String> {
    params
        .reasoning
        .as_ref()
        .map(|reasoning| reasoning.effort.clone())
}

fn cli_runtime_effort(params: &TurnStartParams) -> Option<String> {
    params
        .cli_runtime_options
        .as_ref()
        .and_then(|options| options.effort.clone())
}

fn cli_runtime_thread_sandbox_label(sandbox_policy: &JsonValue) -> String {
    let raw = sandbox_policy
        .as_str()
        .or_else(|| sandbox_policy.get("type").and_then(JsonValue::as_str))
        .unwrap_or("workspace-write");
    match normalize_cli_runtime_sandbox_label(raw).as_str() {
        "dangerfullaccess" | "fullaccess" | "dangerfull" => "danger-full-access".to_owned(),
        "readonly" | "read" => "read-only".to_owned(),
        "workspacewrite" | "workspace" | "write" => "workspace-write".to_owned(),
        _ => raw.trim().to_owned(),
    }
}

fn normalize_cli_runtime_sandbox_label(value: &str) -> String {
    value
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect()
}

pub(super) fn cli_runtime_provider_key(runtime_id: &str) -> String {
    format!("cli_runtime:{}", runtime_id.trim())
}

fn canonicalize_cli_runtime_model_provider(params: &mut TurnStartParams) {
    if let Some(AgentExecutionBackend::CLIAgentRuntime { runtime_id, .. }) =
        params.execution_backend.as_ref()
    {
        params.model_provider = Some(cli_runtime_provider_key(runtime_id));
    }
}

fn cli_mcp_client_target(
    runtime_kind: CLIAgentRuntimeKind,
) -> crate::cli_mcp_client_validation::CliMcpClientTarget {
    match runtime_kind {
        CLIAgentRuntimeKind::Codex => crate::cli_mcp_client_validation::CliMcpClientTarget::Codex,
        CLIAgentRuntimeKind::Claude => crate::cli_mcp_client_validation::CliMcpClientTarget::Claude,
        CLIAgentRuntimeKind::Acp => crate::cli_mcp_client_validation::CliMcpClientTarget::Acp,
        CLIAgentRuntimeKind::OpenCode => {
            crate::cli_mcp_client_validation::CliMcpClientTarget::OpenCode
        }
    }
}

fn cli_mcp_projection_resolves_all_explicit_capabilities(
    capabilities: &crate::cli_runtime::skills::CliRuntimeCapabilityPartition,
    projection: &crate::turn_mcp::ResolvedMcpTurnProjection,
) -> bool {
    let requested = capabilities
        .mcp_servers
        .iter()
        .map(|capability| capability.capability_id.as_str())
        .chain(
            capabilities
                .mcp_tools
                .iter()
                .map(|capability| capability.capability_id.as_str()),
        )
        .collect::<std::collections::HashSet<_>>();
    let accepted = projection
        .accepted_capabilities
        .iter()
        .map(|capability| capability.id.as_str())
        .collect::<std::collections::HashSet<_>>();

    projection.rejected_capabilities.is_empty() && requested == accepted
}

fn cli_runtime_kind_matches_config(
    protocol_kind: CLIAgentRuntimeKind,
    config_kind: pioneer_config::GatewayCliAgentRuntimeKindConfig,
) -> bool {
    matches!(
        (protocol_kind, config_kind),
        (
            CLIAgentRuntimeKind::Codex,
            pioneer_config::GatewayCliAgentRuntimeKindConfig::Codex
        ) | (
            CLIAgentRuntimeKind::Claude,
            pioneer_config::GatewayCliAgentRuntimeKindConfig::Claude
        ) | (
            CLIAgentRuntimeKind::OpenCode,
            pioneer_config::GatewayCliAgentRuntimeKindConfig::OpenCode
        ) | (
            CLIAgentRuntimeKind::Acp,
            pioneer_config::GatewayCliAgentRuntimeKindConfig::Acp
        )
    )
}

fn cli_runtime_protocol_kind_label(kind: CLIAgentRuntimeKind) -> &'static str {
    match kind {
        CLIAgentRuntimeKind::Codex => "codex",
        CLIAgentRuntimeKind::Claude => "claude",
        CLIAgentRuntimeKind::OpenCode => "opencode",
        CLIAgentRuntimeKind::Acp => "acp",
    }
}

fn cli_runtime_context_label(kind: CLIAgentRuntimeKind) -> &'static str {
    match kind {
        CLIAgentRuntimeKind::Codex => "Codex CLI",
        CLIAgentRuntimeKind::Claude => "Claude CLI",
        CLIAgentRuntimeKind::OpenCode => "OpenCode CLI",
        CLIAgentRuntimeKind::Acp => "ACP CLI",
    }
}

fn cli_runtime_supports_durable_thread_resume(kind: CLIAgentRuntimeKind) -> bool {
    match kind {
        CLIAgentRuntimeKind::Codex => true,
        CLIAgentRuntimeKind::Claude => false,
        CLIAgentRuntimeKind::OpenCode => true,
        CLIAgentRuntimeKind::Acp => true,
    }
}

fn cli_runtime_config_kind_label(
    kind: pioneer_config::GatewayCliAgentRuntimeKindConfig,
) -> &'static str {
    match kind {
        pioneer_config::GatewayCliAgentRuntimeKindConfig::Codex => "codex",
        pioneer_config::GatewayCliAgentRuntimeKindConfig::Claude => "claude",
        pioneer_config::GatewayCliAgentRuntimeKindConfig::OpenCode => "opencode",
        pioneer_config::GatewayCliAgentRuntimeKindConfig::Acp => "acp",
    }
}

fn cli_runtime_binding_timestamp() -> sea_orm::entity::prelude::DateTimeWithTimeZone {
    use chrono::{FixedOffset, TimeZone};

    FixedOffset::east_opt(0)
        .expect("UTC offset should exist")
        .timestamp_opt(now_timestamp_secs(), 0)
        .single()
        .expect("current timestamp should be valid")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backend_and_changed_config_refusals_reach_task_completion_without_dispatch() {
        use super::super::tests::{
            cli_runtime_turn_start_request_with_capabilities,
            seed_cli_runtime_skill_preflight_thread, setup_cli_runtime_skill_preflight_harness,
        };
        use pioneer_tasks::{
            TaskStartCause, TaskStartFailure, TaskStartReason, TaskStartReporting, TaskStartStage,
        };
        for case in [
            "manager",
            "missing",
            "disabled",
            "kind",
            "changed",
            "config_error",
        ] {
            let (_, events) = crate::public_error::test_support::capture_events(|| {
                tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
                     pioneer_postgres_test::with_test_databases(async {
                        let mut harness = setup_cli_runtime_skill_preflight_harness(CLIAgentRuntimeKind::Codex, false).await;
                        let thread_id = "backend-admission-thread";
                        let turn_id = "backend-admission-turn";
                        seed_cli_runtime_skill_preflight_thread(&harness, thread_id).await;
                        let security = pioneer_protocol::TurnExecutionSecuritySnapshot::unrestricted_full_access("/tmp", 1);
                        let (sender, receiver) = tokio::sync::oneshot::channel();
                        let response = TurnStartSuccessResponse::Task {
                            history_job: None,
                            permission_profile: security.permission_profile.clone(), execution_security_snapshot: security,
                            continuation_thread_id: thread_id.to_owned(), context_thread_id: thread_id.to_owned(),
                            task_run_id: "backend-admission-run".to_owned(), execution_id: "backend-admission-execution".to_owned(),
                            agent_author: None, agent_turn_response: pioneer_crud::AgentTurnResponseInput {
                                turn_id: turn_id.to_owned(), execution_id: "backend-admission-execution".to_owned(),
                                presentation_snapshot_id: "backend-admission-presentation".to_owned(), now: pioneer_crud::utc_now(),
                            }, admitted_outcome: None,
                            completion: Arc::new(std::sync::Mutex::new(Some(sender))),
                        };
                        let request_id = RequestId::new("B".repeat(21)).unwrap();
                        let config = crate::isolated_test_app_config().unwrap();
                        let settings_name = crate::settings::normalize_settings_file_name(&config.gateway.settings_file_name).unwrap();
                        let settings_path = harness.runtime_home.join(&settings_name);
                        let mut settings = crate::settings::load_or_create_gateway_settings(&settings_path, config.gateway.settings_version, &settings_name).unwrap();
                        let mut runtimes = settings.effective_cli_runtime_settings(&config.gateway);
                        let expected_reason = match case {
                            "manager" => { harness.processor.cli_runtime_manager = None; Some(TaskStartReason::LaunchSourceUnavailable) }
                            "missing" => Some(TaskStartReason::LaunchSourceUnavailable),
                            "disabled" => {
                                runtimes.instances.iter_mut().find(|runtime| runtime.id == harness.runtime_id).unwrap().enabled = false;
                                settings.set_cli_runtime_settings_for_tests(runtimes.clone()).unwrap();
                                crate::settings::save_gateway_settings(&settings_path, &settings).unwrap();
                                Some(TaskStartReason::RuntimeNotReady)
                            }
                            "kind" => Some(TaskStartReason::CapabilityProjectionInvalid),
                            "changed" => Some(TaskStartReason::RuntimeNotReady),
                            "config_error" => {
                                std::fs::write(&settings_path, b"{ invalid PRIVATE config payload").unwrap(); None
                            }
                            _ => unreachable!(),
                        };
                        let runtime_id = if case == "missing" { "absent-runtime" } else { &harness.runtime_id };
                        let runtime_kind = if case == "kind" { CLIAgentRuntimeKind::Claude } else { CLIAgentRuntimeKind::Codex };
                        let backend = harness.processor.validate_cli_runtime_turn_start_backend(
                            harness.connection_id, request_id.clone(), runtime_id, runtime_kind, &response, thread_id, turn_id,
                        ).await;
                        if case == "changed" {
                            // Capture the accepted backend, then change its config
                            // before the remaining preparation phase revalidates it.
                            let backend = backend.expect("initial backend admission");
                            runtimes.instances.iter_mut().find(|runtime| runtime.id == harness.runtime_id).unwrap().display_name.push_str(" changed");
                            settings.set_cli_runtime_settings_for_tests(runtimes).unwrap();
                            crate::settings::save_gateway_settings(&settings_path, &settings).unwrap();
                            let request: serde_json::Value = serde_json::from_str(&cli_runtime_turn_start_request_with_capabilities(
                                request_id.as_str(), thread_id, turn_id, &harness.runtime_id, CLIAgentRuntimeKind::Codex, Vec::new(),
                            )).unwrap();
                            let params: TurnStartParams = serde_json::from_value(request["params"].clone()).unwrap();
                            let thread = harness.processor.thread_manager.thread_get(thread_id).await.unwrap();
                            let failure = harness.processor.prepare_cli_runtime_combined_preflight(
                                &thread.workspace_id, &thread.model, &params, &harness.runtime_id, CLIAgentRuntimeKind::Codex, &backend,
                                crate::cli_runtime::skills::partition_cli_runtime_capabilities(&[]).unwrap(), Vec::new(), false, true, None,
                            ).await.err().expect("changed config must refuse preparation");
                            harness.processor.send_turn_start_failure(harness.connection_id, request_id, &response, thread_id, turn_id, failure).await;
                        } else {
                            assert!(backend.is_none(), "{case}");
                        }
                        let mut error = receiver.await.unwrap().err().unwrap();
                        let failure = error.downcast_ref::<TaskStartFailure>().unwrap();
                        assert_eq!(failure.reporting(), TaskStartReporting::Reported);
                        assert_eq!(failure.descriptor().stage, TaskStartStage::CliAdmission);
                        assert_eq!(failure.descriptor().reason, expected_reason);
                        assert_eq!(failure.descriptor().cause, match case {
                            "kind" => TaskStartCause::Validation, "config_error" => TaskStartCause::Unclassified, _ => TaskStartCause::Refusal,
                        });
                        let public = failure.public_error().unwrap().clone();
                        assert_eq!(public.code, if case == "changed" { pioneer_protocol::PublicErrorCode::InvalidInput } else { pioneer_protocol::PublicErrorCode::Internal });
                        assert_eq!(failure.descriptor().correlation_id.as_deref(), Some(public.correlation_id.as_str()));
                        let descriptor = TaskStartFailure::report_for_scheduler(&mut error);
                        assert_eq!(TaskStartFailure::report_for_scheduler(&mut error), descriptor);
                        let saved = descriptor.task_error(Some("backend-admission-run".to_owned()));
                        let Some(pioneer_protocol::TaskValue::Object(details)) = &saved.details else { panic!("durable safe details"); };
                        assert_eq!(details.get("stage"), Some(&pioneer_protocol::TaskValue::from("cli_admission")));
                        assert_eq!(details.get("cause"), Some(&pioneer_protocol::TaskValue::from(match case {
                            "kind" => "validation", "config_error" => "unclassified", _ => "refusal",
                        })));
                        let reason = match case {
                            "manager" | "missing" => Some("launch_source_unavailable"),
                            "disabled" | "changed" => Some("runtime_not_ready"),
                            "kind" => Some("capability_projection_invalid"), _ => None,
                        };
                        assert_eq!(details.get("reason"), reason.map(pioneer_protocol::TaskValue::from).as_ref());
                        let encoded = serde_json::to_string(&saved).unwrap();
                        assert!(encoded.contains(&public.correlation_id));
                        assert!(!encoded.contains("PRIVATE"));
                        assert!(harness.cli_session.turn_starts.lock().await.is_empty());
                        assert!(harness.crud_store.get_turn(thread_id, turn_id).await.unwrap().is_none());
                        if case != "config_error" {
                            // Flush refusal breadcrumbs; this is a test checkpoint,
                            // not an additional report for the refused launch.
                            tracing::error!("backend refusal breadcrumb checkpoint");
                        }
                     })
                     .await
                     .expect("close isolated PostgreSQL test databases")
                 });
            });
            assert_eq!(events.len(), 1, "{case}");
            if case != "config_error" {
                assert_eq!(
                    events[0]
                        .breadcrumbs
                        .values
                        .iter()
                        .filter(|breadcrumb| breadcrumb.message.as_deref()
                            == Some("Task preparation or launch refused"))
                        .count(),
                    1,
                    "{case}"
                );
            }
            assert!(!serde_json::to_string(&events).unwrap().contains("PRIVATE"));
        }
    }

    #[tokio::test]
    async fn acp_admission_projects_implicit_tools_and_skills_without_explicit_refs() {
        use super::super::tests::{
            cli_runtime_turn_start_request_with_capabilities,
            seed_cli_runtime_skill_preflight_thread,
            setup_postgres_cli_runtime_skill_preflight_harness,
        };
        use crate::turn_mcp::native_tools::NativeToolFamily;

        pioneer_postgres_test::with_database(async |fixture| {
            let kind = CLIAgentRuntimeKind::Acp;
            let harness =
                setup_postgres_cli_runtime_skill_preflight_harness(fixture, kind, false).await;
            let thread_id = "acp-implicit-mcp-thread";
            seed_cli_runtime_skill_preflight_thread(&harness, thread_id).await;
            let thread = harness
                .crud_store
                .get_thread_model(thread_id)
                .await?
                .unwrap();
            let runtime_config = harness
                .processor
                .load_cli_runtime_instances()?
                .into_iter()
                .find(|instance| instance.id == harness.runtime_id)
                .unwrap();
            let request: JsonValue =
                serde_json::from_str(&cli_runtime_turn_start_request_with_capabilities(
                    "A".repeat(21).as_str(),
                    thread_id,
                    "acp-implicit-mcp-turn",
                    &harness.runtime_id,
                    kind,
                    Vec::new(),
                ))?;
            let params: TurnStartParams = serde_json::from_value(request["params"].clone())?;
            let prepare = || {
                harness.processor.prepare_cli_runtime_combined_preflight(
                    &thread.workspace_id,
                    &thread.model,
                    &params,
                    &harness.runtime_id,
                    kind,
                    &runtime_config,
                    crate::cli_runtime::skills::partition_cli_runtime_capabilities(&[]).unwrap(),
                    [
                        NativeToolFamily::Html,
                        NativeToolFamily::Tasks,
                        NativeToolFamily::Threads,
                        NativeToolFamily::Workflows,
                        NativeToolFamily::ComputerUse,
                    ]
                    .into_iter()
                    .flat_map(|family| {
                        family
                            .definitions()
                            .into_iter()
                            .map(move |spec| (family, spec))
                    })
                    .collect(),
                    false,
                    true,
                    None,
                )
            };
            let prepared = prepare()
                .await
                .unwrap_or_else(|failure| panic!("{}", failure.diagnostic()));
            let launch = prepared.acp_mcp_launch_projection.unwrap();
            assert_eq!(
                launch.tool_prefix,
                crate::cli_runtime::acp_provider::GROK_MCP_PREFIX
            );
            for name in [
                "html_render",
                "task_get",
                "threads_list",
                "workflow_validate",
                "workflow_start_options",
                "workflow_identity_models_list",
            ] {
                assert!(
                    launch
                        .canonical
                        .tools
                        .iter()
                        .any(|tool| tool.canonical_callable_name == name)
                );
            }
            assert_eq!(
                launch
                    .canonical
                    .tools
                    .iter()
                    .any(|tool| tool.canonical_callable_name == "cua_click"),
                cfg!(feature = "computer-use"),
            );
            for slug in [
                "tasks",
                "subagents",
                "threads",
                "html",
                "workflows",
                "secrets",
            ] {
                assert!(
                    prepared
                        .plan
                        .skill_bindings
                        .iter()
                        .any(|binding| binding.skill_slug == slug
                            && binding.resolved_reason == "implicit")
                );
                assert!(
                    prepared
                        .plan
                        .skill_install_plans
                        .iter()
                        .any(|plan| plan.install_name == format!("pioneer-system-{slug}"))
                );
            }

            let installation = pioneer_crud::McpServerInstallationRecord {
                id: None,
                scope_kind: "workspace".into(),
                scope_key: thread.workspace_id.clone(),
                name: "required-offline".into(),
                display_name: None,
                source_kind: "config".into(),
                source_ref: "{}".into(),
                transport_kind: "stdio".into(),
                transport_json: serde_json::to_string(&pioneer_mcp::McpTransportConfig::Stdio {
                    command: "unused-fixture-command".into(),
                    args: Vec::new(),
                    cwd: None,
                    env: Default::default(),
                    startup_timeout_ms: 5000,
                    tool_timeout_ms: 5000,
                })?,
                auth_json: serde_json::to_string(&pioneer_mcp::McpAuthConfig::default())?,
                secret_refs_json: "[]".into(),
                enabled: false,
                allow_implicit_invocation: true,
                required: true,
                fingerprint: "required-offline-fingerprint".into(),
                updated_at_unix: 1,
            };
            harness
                .crud_store
                .upsert_mcp_server_installation(&installation, 1)
                .await?;
            let Err(failure) = prepare().await else {
                panic!("unavailable required workspace installation must block ACP admission");
            };
            assert!(
                failure
                    .diagnostic()
                    .starts_with("cli_runtime.mcp.required_installation_unavailable:")
            );
            Ok(())
        })
        .await
        .unwrap();
    }

    #[test]
    fn authoritative_mcp_rejection_retains_the_branch_in_task_error() {
        use crate::cli_mcp_client_validation::{
            CliMcpClientTarget, CliMcpClientValidationEvidence, validate_cli_mcp_client_request,
        };
        let rejection = validate_cli_mcp_client_request(CliMcpClientValidationEvidence {
            target: CliMcpClientTarget::Codex,
            has_mcp_projection: true,
            provider_claim_matches: true,
            runtime_snapshot_current: true,
            runtime_supports_mcp_tools: true,
            projection_workspace_matches: false,
            explicit_capabilities_resolved: true,
        })
        .unwrap_err();
        let (_, failure) = TurnStartFailure::cli_mcp_rejection(rejection).into_task_failure();
        let error = failure.descriptor().task_error(Some("run".to_owned()));
        assert_eq!(error.class, pioneer_protocol::TaskErrorClass::Policy);
        let Some(pioneer_protocol::TaskValue::Object(details)) = error.details else {
            panic!("safe descriptor");
        };
        assert_eq!(
            details.get("stage"),
            Some(&pioneer_protocol::TaskValue::from("cli_admission"))
        );
        assert_eq!(
            details.get("cause"),
            Some(&pioneer_protocol::TaskValue::from("policy"))
        );
        assert_eq!(
            details.get("reason"),
            Some(&pioneer_protocol::TaskValue::from(
                "capability_projection_invalid"
            ))
        );
    }

    #[test]
    fn task_admission_reason_survives_public_projection_without_raw_diagnostic() {
        let failure = TurnStartFailure::cli_mcp_materialization(
            pioneer_agent::AgentMcpMaterializationError {
                reason: pioneer_agent::AgentMcpMaterializationFailureReason::ResolutionUncertain,
                message: "PRIVATE runtime routing payload".to_owned(),
                diagnostics: Vec::new(),
                accepted_capabilities: Vec::new(),
                rejected_capabilities: Vec::new(),
            },
            "cli_runtime.mcp.resolution_uncertain",
        );
        let ((public, failure), events) =
            crate::public_error::test_support::capture_events(|| failure.into_task_failure());
        assert_eq!(
            failure.descriptor().reason,
            Some(pioneer_tasks::TaskStartReason::CapabilityResolutionUncertain)
        );
        assert_eq!(
            failure.descriptor().cause,
            pioneer_tasks::TaskStartCause::Unclassified
        );
        let encoded = serde_json::to_string(&failure.descriptor().task_error(None)).unwrap();
        assert!(encoded.contains("capability_resolution_uncertain"));
        assert!(encoded.contains(&public.correlation_id));
        assert!(!encoded.contains("PRIVATE"));
        assert!(!serde_json::to_string(&events).unwrap().contains("PRIVATE"));
    }

    #[test]
    fn task_model_lookup_failure_survives_admission_and_scheduler_reporting() {
        use pioneer_protocol::TaskValue;
        use pioneer_tasks::{AcpProbeStep, TaskStartFailure, TaskStartReason};

        for (reason, label) in [
            (
                TaskStartReason::AcpModelCatalogChanged,
                "acp_model_catalog_changed",
            ),
            (
                TaskStartReason::AcpRuntimeIdentityChanged,
                "acp_runtime_identity_changed",
            ),
            (
                TaskStartReason::AcpProbeFailed {
                    step: AcpProbeStep::NewSession,
                    rpc_code: Some(-32603),
                    timed_out: false,
                },
                "acp_probe_new_session_failed",
            ),
            (
                TaskStartReason::AcpProbeFailed {
                    step: AcpProbeStep::SelectModel,
                    rpc_code: None,
                    timed_out: true,
                },
                "acp_probe_select_model_failed",
            ),
        ] {
            let (reason, message) = resolve_reasoning_effort_for_model(
                ReasoningEffortValidationPolicy::MetadataDefined,
                "PRIVATE backend",
                "PRIVATE model",
                "medium",
                Err(reason),
            )
            .unwrap_err();
            assert!(message.contains("PRIVATE"));
            let ((public, saved), events) =
                crate::public_error::test_support::capture_events(|| {
                    let (public, failure) = TurnStartFailure::internal(message)
                        .with_task_operation("resolve_reasoning_effort")
                        .with_task_reason(reason)
                        .into_task_failure();
                    let mut source = anyhow::Error::new(failure).context("PRIVATE context");
                    let descriptor = TaskStartFailure::report_for_scheduler(&mut source);
                    (public, descriptor.task_error(None))
                });
            assert_eq!(events.len(), 1);
            let sentry::protocol::Context::Other(fields) =
                &events[0].contexts["Rust Tracing Fields"]
            else {
                panic!("missing diagnostic");
            };
            let Some(TaskValue::Object(details)) = &saved.details else {
                panic!("missing task details");
            };
            assert_eq!(saved.code, "task_cli_admission_unclassified_failed");
            assert_eq!(
                details["operation"],
                TaskValue::from("resolve_reasoning_effort")
            );
            assert_eq!(details["reason"], TaskValue::from(label));
            assert_eq!(
                details["correlation_id"],
                TaskValue::from(public.correlation_id.clone())
            );
            assert_eq!(fields["operation"], "resolve_reasoning_effort");
            assert_eq!(fields["reason"], label);
            assert_eq!(fields["correlation_id"], public.correlation_id.as_str());
            if let TaskStartReason::AcpProbeFailed {
                rpc_code,
                timed_out,
                ..
            } = reason
            {
                assert_eq!(details["acp_timed_out"], TaskValue::from(timed_out));
                assert_eq!(
                    details.get("acp_rpc_code"),
                    rpc_code.map(TaskValue::from).as_ref()
                );
            } else {
                assert!(!details.contains_key("acp_timed_out"));
                assert!(!details.contains_key("acp_rpc_code"));
            }
            assert!(
                !serde_json::to_string(&(public, saved, events))
                    .unwrap()
                    .contains("PRIVATE")
            );
        }
    }

    #[test]
    fn unsupported_reasoning_effort_is_distinct_from_missing_metadata() {
        use pioneer_tasks::TaskStartReason;
        for (model, expected) in [
            (
                reasoning_test_model(None),
                TaskStartReason::ReasoningMetadataMissing,
            ),
            (
                reasoning_test_model(Some(reasoning_capabilities(Some(true), &["high"]))),
                TaskStartReason::ReasoningEffortUnsupported,
            ),
        ] {
            let (reason, _) = resolve_reasoning_effort_for_model(
                ReasoningEffortValidationPolicy::MetadataDefined,
                "CLI runtime",
                "model",
                "medium",
                Ok(&model),
            )
            .unwrap_err();
            assert_eq!(reason, expected);
        }
    }

    #[test]
    fn task_expected_causes_are_explicit_and_public_admission_does_not_imply_policy() {
        use crate::public_error::test_support::capture_events;
        use pioneer_tasks::{TaskStartCause, TaskStartReporting};
        let (_, events) = capture_events(|| {
            for (failure, cause, class) in [
                (
                    TurnStartFailure::protocol_invalid_input("private validation"),
                    TaskStartCause::Validation,
                    pioneer_protocol::TaskErrorClass::Validation,
                ),
                (
                    TurnStartFailure::policy_denied("private policy")
                        .with_task_cause(TaskStartCause::Policy),
                    TaskStartCause::Policy,
                    pioneer_protocol::TaskErrorClass::Policy,
                ),
                (
                    TurnStartFailure::conflict("private conflict"),
                    TaskStartCause::Refusal,
                    pioneer_protocol::TaskErrorClass::Internal,
                ),
            ] {
                let (public, failure) = failure.into_task_failure();
                assert_eq!(failure.reporting(), TaskStartReporting::Reported);
                assert_eq!(failure.descriptor().cause, cause);
                assert_eq!(failure.descriptor().task_error(None).class, class);
                assert_eq!(
                    failure.descriptor().correlation_id.as_deref(),
                    Some(public.correlation_id.as_str())
                );
            }
            // Flush local breadcrumbs into an event to check their safe fields.
            tracing::error!("task refusal breadcrumb checkpoint");
        });
        assert_eq!(events.len(), 1, "only the test checkpoint creates an event");
        assert!(!serde_json::to_string(&events).unwrap().contains("private"));
        for failure in [
            TurnStartFailure::internal("private internal"),
            TurnStartFailure::policy_denied("private unclassified policy"),
            TurnStartFailure::invalid_input("private unclassified validation"),
        ] {
            let ((_, failure), events) = capture_events(|| failure.into_task_failure());
            assert_eq!(events.len(), 1);
            assert_eq!(failure.descriptor().cause, TaskStartCause::Unclassified);
            assert_eq!(
                failure.descriptor().task_error(None).class,
                pioneer_protocol::TaskErrorClass::Internal
            );
            assert!(!serde_json::to_string(&events).unwrap().contains("private"));
        }
    }

    #[test]
    fn typed_admission_refusals_are_silent_but_unclassified_and_unavailable_failures_are_errors() {
        use crate::public_error::test_support::*;
        let request_id = RequestId::new("R".repeat(21)).unwrap();
        let (_, events) = capture_events(|| {
            for failure in [
                TurnStartFailure::protocol_invalid_input("bearer-token /private/path"),
                TurnStartFailure::conflict("bearer-token /private/path"),
            ] {
                let expected_code = failure.public_code;
                let response = public_turn_start_error(request_id.clone(), failure);
                assert_eq!(response.error.code, INVALID_REQUEST_CODE);
                let public: pioneer_protocol::PublicError =
                    serde_json::from_value(response.error.data.unwrap()["public_error"].clone())
                        .unwrap();
                assert_eq!(public.code, expected_code);
                assert_eq!(public.stage, pioneer_protocol::PublicErrorStage::Admission);
                assert!(!public.message.contains("bearer-token"));
                assert!(!public.message.contains("/private/path"));
            }
        });
        assert!(events.is_empty());
        for failure in [
            TurnStartFailure::invalid_input("unclassified validation cause"),
            TurnStartFailure::policy_denied("unclassified policy cause"),
            TurnStartFailure::internal("cancelled"),
            TurnStartFailure::unavailable("unknown session"),
            TurnStartFailure::new(pioneer_protocol::PublicErrorCode::Conflict, "unclassified"),
            TurnStartFailure::from("unclassified failure".to_owned()),
        ] {
            let (public, events) = capture_events(|| failure.into_public_error());
            assert_eq!(events.len(), 1);
            assert_correlated(&events[0], &public);
        }
    }

    #[test]
    fn detached_task_creator_keeps_the_exact_request_actor() {
        let principal = pioneer_protocol::PersistedActorRef::Principal(
            pioneer_protocol::PrincipalId::new("P00000000000000000001").unwrap(),
        );
        let execution = pioneer_protocol::PersistedActorRef::AgentExecution(
            pioneer_protocol::AgentExecutionId::new("E00000000000000000001").unwrap(),
        );

        assert_eq!(
            task_creator_actor_id(&principal).as_deref(),
            Some("P00000000000000000001")
        );
        assert_eq!(
            task_creator_actor_id(&execution).as_deref(),
            Some("E00000000000000000001")
        );
        assert_eq!(
            task_creator_actor_id(&pioneer_protocol::PersistedActorRef::System),
            None
        );
    }

    #[test]
    fn root_agent_launch_matches_normalized_skill_and_scope_qualified_mcp_authority() {
        let skill_id = pioneer_protocol::SkillId::new("K12345678901234567890").unwrap();
        let scope = pioneer_protocol::McpScopeKind::Workspace;
        let server_id = pioneer_protocol::mcp_server_capability_key(scope, "github");
        let mut params = root_agent_launch_params(
            vec![
                pioneer_protocol::TurnCapability {
                    id: pioneer_protocol::skill_capability_key(&skill_id),
                    label: None,
                    kind: pioneer_protocol::TurnCapabilityKind::Skill {
                        skill_id: skill_id.clone(),
                        pack_id: None,
                    },
                },
                pioneer_protocol::TurnCapability {
                    id: pioneer_protocol::mcp_tool_capability_key(scope, "github", "issues"),
                    label: None,
                    kind: pioneer_protocol::TurnCapabilityKind::McpTool {
                        server_name: "github".to_owned(),
                        raw_tool_name: "issues".to_owned(),
                        scope_kind: scope,
                    },
                },
            ],
            vec![skill_id],
            vec![server_id],
        );

        validate_root_agent_launch_matches_turn(&params).unwrap();
        validate_root_agent_launch_capabilities(&params).unwrap();

        params
            .agent_launch
            .as_mut()
            .unwrap()
            .execution
            .mcp_server_ids = vec![pioneer_protocol::mcp_tool_capability_key(
            scope, "github", "issues",
        )];
        assert!(validate_root_agent_launch_capabilities(&params).is_err());
    }

    #[test]
    fn root_agent_launch_rejects_non_agent_mode_and_duplicate_capability_grants() {
        let server_id = pioneer_protocol::mcp_server_capability_key(
            pioneer_protocol::McpScopeKind::User,
            "github",
        );
        let mut params = root_agent_launch_params(Vec::new(), Vec::new(), Vec::new());
        params.mode = Some(pioneer_protocol::ThreadMode::Message);
        assert!(validate_root_agent_launch_matches_turn(&params).is_err());

        params.mode = Some(pioneer_protocol::ThreadMode::Agent);
        params
            .agent_launch
            .as_mut()
            .unwrap()
            .execution
            .mcp_server_ids = vec![server_id.clone(), server_id];
        assert!(validate_root_agent_launch_capabilities(&params).is_err());
    }

    #[test]
    fn plugin_root_launch_accepts_only_server_derived_grants() {
        let skill_id = pioneer_protocol::SkillId::new("S".repeat(21)).unwrap();
        let leaf = pioneer_protocol::TurnCapability {
            id: pioneer_protocol::skill_capability_key(&skill_id),
            label: None,
            kind: pioneer_protocol::TurnCapabilityKind::Skill {
                skill_id: skill_id.clone(),
                pack_id: None,
            },
        };
        let keys = HashSet::from([leaf.id.clone()]);
        let mut params = root_agent_launch_params(vec![leaf.clone()], vec![], vec![]);
        project_plugin_root_launch(&mut params, &keys).unwrap();
        validate_root_agent_launch_capabilities(&params).unwrap();
        assert_eq!(
            params.agent_launch.as_ref().unwrap().execution.skill_ids,
            vec![skill_id.clone()]
        );
        let mut forged = root_agent_launch_params(vec![leaf], vec![skill_id], vec![]);
        assert!(project_plugin_root_launch(&mut forged, &keys).is_err());
    }

    #[test]
    fn root_launch_accepts_more_than_64_skills_within_the_request_byte_budget() {
        let skill_ids = (0..65)
            .map(|i| pioneer_protocol::SkillId::new(format!("S{i:020}")).unwrap())
            .collect::<Vec<_>>();
        let capabilities = skill_ids
            .iter()
            .map(|skill_id| pioneer_protocol::TurnCapability {
                id: pioneer_protocol::skill_capability_key(skill_id),
                label: None,
                kind: pioneer_protocol::TurnCapabilityKind::Skill {
                    skill_id: skill_id.clone(),
                    pack_id: None,
                },
            })
            .collect();
        let mut params = root_agent_launch_params(capabilities, skill_ids, vec![]);
        pioneer_protocol::validate_turn_execution_envelope(&params).unwrap();
        validate_root_agent_launch_capabilities(&params).unwrap();

        params.capabilities[0].label =
            Some("x".repeat(pioneer_protocol::TURN_EXECUTION_REQUEST_MAX_BYTES));
        assert_eq!(
            pioneer_protocol::validate_turn_execution_envelope(&params),
            Err("Turn request exceeds the byte limit")
        );
    }

    fn root_agent_launch_params(
        capabilities: Vec<pioneer_protocol::TurnCapability>,
        skill_ids: Vec<pioneer_protocol::SkillId>,
        mcp_server_ids: Vec<String>,
    ) -> TurnStartParams {
        let reasoning = pioneer_protocol::TurnReasoningSelection {
            effort: "medium".to_owned(),
        };
        let permission_profile = pioneer_protocol::TurnPermissionProfileSelection {
            mode: pioneer_protocol::TurnPermissionMode::Supervised,
        };
        TurnStartParams {
            service_mode: None,
            context_authority: None,
            context_window: None,
            agent_delegation_routes: Vec::new(),
            thread_id: "thread-root".to_owned(),
            turn_id: "turn-root".to_owned(),
            input: Vec::new(),
            capabilities,
            model: None,
            model_provider: None,
            sandbox_policy: None,
            mode: Some(pioneer_protocol::ThreadMode::Agent),
            agent_launch: Some(pioneer_protocol::AgentLaunchSelection {
                agent: pioneer_protocol::AgentIdentitySelection::DefaultPioneer,
                execution: pioneer_protocol::AgentExecutionSelection {
                    profile: pioneer_protocol::AgentExecutionProfileSelection::Exact {
                        profile_id: pioneer_protocol::AgentExecutionProfileId::new(
                            "P12345678901234567890",
                        )
                        .unwrap(),
                    },
                    reasoning: Some(reasoning.clone()),
                    permission_profile: Some(permission_profile.clone()),
                    skill_ids,
                    mcp_server_ids,
                    selected_capabilities: Vec::new(),
                },
            }),
            reply_to_turn_id: None,
            mentioned_principal_ids: Vec::new(),
            execution_backend: None,
            reasoning: Some(reasoning),
            permission_profile: Some(permission_profile),
            cli_runtime_options: None,
        }
    }

    fn observation_event(sequence: i64, message_bytes: usize) -> pioneer_protocol::TurnItemEvent {
        pioneer_protocol::TurnItemEvent {
            sequence,
            created_at: sequence,
            payload: pioneer_protocol::TurnItemEventPayload::ItemCompleted {
                workspace_id: "workspace-a".to_owned(),
                thread_id: "thread-a".to_owned(),
                turn_id: "turn-a".to_owned(),
                item: pioneer_protocol::TurnItem::SystemEvent {
                    id: format!("item-{sequence}"),
                    level: pioneer_protocol::SystemEventLevel::Info,
                    message: "x".repeat(message_bytes),
                    code: None,
                    details: None,
                },
            },
        }
    }

    fn observation_page(
        event_count: i64,
        message_bytes: usize,
    ) -> pioneer_protocol::TurnItemsResponse {
        pioneer_protocol::TurnItemsResponse {
            thread_id: "thread-a".to_owned(),
            workspace_id: "workspace-a".to_owned(),
            turn_id: "turn-a".to_owned(),
            events: (1..=event_count)
                .map(|sequence| observation_event(sequence, message_bytes))
                .collect(),
            last_sequence: event_count,
            has_more: false,
            next_cursor: None,
        }
    }

    #[test]
    fn turn_items_page_budget_preserves_progress_and_never_truncates_an_event() {
        let page = observation_page(3, 128);
        let mut two_event_prefix = page.clone();
        two_event_prefix.events.truncate(2);
        two_event_prefix.last_sequence = 2;
        two_event_prefix.has_more = true;
        two_event_prefix.next_cursor = Some(2);
        let budget = serde_json::to_vec(&two_event_prefix).unwrap().len();

        let fitted = fit_turn_items_page_to_budget(page, None, 200, budget)
            .expect("two-event prefix should fit exactly");
        assert_eq!(fitted.events.len(), 2);
        assert_eq!(fitted.next_cursor, Some(2));

        let oversized = fit_turn_items_page_to_budget(observation_page(2, 4_096), None, 200, 256)
            .expect("one oversized event must remain readable");
        assert_eq!(oversized.events.len(), 1);
        assert_eq!(oversized.next_cursor, Some(1));
        assert_eq!(
            oversized.events[0].payload,
            observation_event(1, 4_096).payload
        );
    }

    #[test]
    fn agent_skill_overlay_is_native_api_only() {
        assert!(execution_backend_allows_agent_skill_overlay(None));
        assert!(execution_backend_allows_agent_skill_overlay(Some(
            &AgentExecutionBackend::ApiProvider {
                provider: "openai".to_owned(),
            },
        )));
        assert!(!execution_backend_allows_agent_skill_overlay(Some(
            &AgentExecutionBackend::CLIAgentRuntime {
                runtime_id: "codex".to_owned(),
                runtime_kind: CLIAgentRuntimeKind::Codex,
            },
        )));
        assert!(!execution_backend_allows_agent_skill_overlay(Some(
            &AgentExecutionBackend::ACPAgentRuntime {
                runtime_id: "acp".to_owned(),
            },
        )));
    }

    fn reasoning_test_model(
        reasoning: Option<ProviderModelReasoningCapabilities>,
    ) -> ProviderModelInfo {
        ProviderModelInfo {
            service_modes: None,
            context_authority: None,
            context_tiers: None,
            id: "model-a".to_owned(),
            name: None,
            description: None,
            created: None,
            provider: "provider-a".to_owned(),
            owned_by: None,
            limits: ProviderModelLimits {
                max_input_tokens: None,
                max_output_tokens: None,
                context_window: None,
            },
            capabilities: ProviderModelCapabilities {
                chat: None,
                chat_operation: None,
                native_decision: None,
                vision: None,
                tool_calling: None,
                json_output: None,
                streaming: None,
                decision: None,
                question_types: None,
                probability_distribution: None,
                embeddings: None,
                thinking: None,
                reasoning,
                fine_tuning: None,
                input_modalities: None,
                min_input_images: None,
                max_input_images: None,
                video_first_frame: None,
                speech_voices: vec![],
                speech_format: None,
                output_modalities: None,
                transcription: None,
            },
            pricing: None,
            active: None,
            family: None,
            lifecycle_status: None,
            transcription: None,
        }
    }

    #[test]
    fn catalog_reasoning_choices_survive_wire_selector_and_admission() {
        use pioneer_provider::catalog::ModelCatalog;

        // An arbitrary ID exercises data-driven support without a model-family rule.
        let id = "aurora-unlisted-927";
        let catalog = ModelCatalog::parse(
            &serde_json::json!({"openai":{(id):{
                "id":id, "name":"Aurora", "provider":"openai",
                "api":"openai-responses", "baseUrl":"https://api.openai.com/v1",
                "contextWindow":32000, "maxTokens":4000, "reasoning":true,
                "input":["text"], "cost":{"input":2.0,"output":8.0},
                "thinkingLevelMap":{"low":"low","high":"high"}
            }}}).to_string(),
            &serde_json::json!({"openai":{(id):{
                "contextWindow":{"kind":"source","expression":"provider context"},
                "maxTokens":{"kind":"source","expression":"provider output"},
                "inputLimit":{"value":24000,"origin":{"kind":"source","expression":"provider input"}}
            }}}).to_string(),
        ).unwrap();

        for (case, model_id, native, expected) in [
            ("catalog fallback", id, None, vec!["low", "high"]),
            (
                "provider enum wins",
                id,
                Some(reasoning_capabilities(Some(true), &["medium"])),
                vec!["medium"],
            ),
            (
                "provider denial wins",
                id,
                Some(reasoning_capabilities(Some(false), &["high"])),
                vec![],
            ),
            ("unknown model", "another-unlisted-928", None, vec![]),
        ] {
            let mut discovered = reasoning_test_model(native);
            discovered.id = model_id.into();
            discovered.provider = "openai".into();
            catalog.enrich("openai", std::slice::from_mut(&mut discovered));
            // UI and admission must agree on the serialized public facts, without
            // depending on discovery-only native metadata or a source registry.
            let model: ProviderModelInfo =
                serde_json::from_value(serde_json::to_value(discovered).unwrap()).unwrap();
            let rows = pioneer_client::providers::presentation::reasoning_effort_rows_for_model(
                &model,
                Some("high"),
            );
            assert_eq!(
                rows.iter()
                    .map(|row| row.effort.as_str())
                    .collect::<Vec<_>>(),
                expected,
                "{case}"
            );
            for effort in ["none", "low", "medium", "high"] {
                let accepted = resolve_reasoning_effort_for_model(
                    ReasoningEffortValidationPolicy::KnownOnly,
                    "provider `openai`",
                    model_id,
                    effort,
                    Ok(&model),
                );
                assert_eq!(
                    accepted.is_ok(),
                    expected.contains(&effort),
                    "{case}/{effort}"
                );
                if expected.contains(&effort) {
                    assert_eq!(accepted.unwrap(), effort, "{case}");
                }
            }
        }
    }

    fn reasoning_capabilities(
        supported: Option<bool>,
        effort_options: &[&str],
    ) -> ProviderModelReasoningCapabilities {
        ProviderModelReasoningCapabilities {
            native: Default::default(),
            supported,
            effort_options: effort_options
                .iter()
                .map(|value| (*value).to_owned())
                .collect(),
            default_effort: None,
            mandatory: None,
            supports_token_budget: None,
            source: Some(ReasoningCapabilitySource::ProviderMetadata),
        }
    }

    #[test]
    fn cli_reasoning_effort_validation_accepts_metadata_defined_values() {
        let mut model = reasoning_test_model(Some(reasoning_capabilities(
            Some(true),
            &["low", "high", "xhigh", "max", "ultra"],
        )));
        model
            .capabilities
            .reasoning
            .as_mut()
            .expect("reasoning capabilities")
            .source = Some(ReasoningCapabilitySource::CliMetadata);

        let resolved = resolve_reasoning_effort_for_model(
            ReasoningEffortValidationPolicy::MetadataDefined,
            "CLI runtime `codex`",
            "gpt-5.6-sol",
            "Ultra",
            Ok(&model),
        )
        .expect("runtime-defined effort should pass validation");

        assert_eq!(resolved, "ultra");
    }

    #[test]
    fn api_reasoning_effort_validation_keeps_closed_provider_contract() {
        let model =
            reasoning_test_model(Some(reasoning_capabilities(Some(true), &["low", "ultra"])));

        let (_, error) = resolve_reasoning_effort_for_model(
            ReasoningEffortValidationPolicy::KnownOnly,
            "provider `openai`",
            "gpt-future",
            "ultra",
            Ok(&model),
        )
        .expect_err("API providers require an implemented Pioneer effort mapping");

        assert!(error.contains("is not recognized by Pioneer"));
    }

    #[test]
    fn effective_cli_runtime_effort_accepts_legacy_top_level_or_matching_values() {
        assert_eq!(
            effective_cli_runtime_effort(None, Some("high")).expect("legacy effort"),
            Some("high".to_owned())
        );
        assert_eq!(
            effective_cli_runtime_effort(Some("medium"), None).expect("top-level effort"),
            Some("medium".to_owned())
        );
        assert_eq!(
            effective_cli_runtime_effort(Some("low"), Some("low")).expect("matching efforts"),
            Some("low".to_owned())
        );
        assert_eq!(
            effective_cli_runtime_effort(Some("Extra High"), Some("xhigh"))
                .expect("matching alias efforts"),
            Some("xhigh".to_owned())
        );
        assert_eq!(
            effective_cli_runtime_effort(None, None).expect("no effort"),
            None
        );
        assert_eq!(
            effective_cli_runtime_effort(Some("Ultra"), Some("ultra"))
                .expect("runtime-defined efforts compare case-insensitively"),
            Some("ultra".to_owned())
        );
    }

    #[test]
    fn effective_cli_runtime_effort_rejects_conflicting_values() {
        let error = effective_cli_runtime_effort(Some("high"), Some("low"))
            .expect_err("conflicting CLI efforts should reject");
        assert!(error.contains("top-level reasoning effort `high`"));
        assert!(error.contains("cli_runtime_options effort `low`"));
    }

    #[test]
    fn runtime_model_reasoning_lookup_infers_legacy_thinking_from_efforts() {
        let model = provider_model_from_runtime_model_for_reasoning_lookup(
            "cli_runtime:codex",
            RuntimeModelInfo {
                id: "gpt-5".to_owned(),
                name: Some("GPT 5".to_owned()),
                description: None,
                family: None,
                is_custom: false,
                active: Some(true),
                effort_options: vec!["low".to_owned(), "high".to_owned()],
                input_modalities: Vec::new(),
                output_modalities: Vec::new(),
                supports_reasoning: None,
                supports_vision: None,
                max_input_tokens: None,
                max_output_tokens: None,
            },
        );

        assert_eq!(model.capabilities.thinking, Some(true));
        assert_eq!(
            model
                .capabilities
                .reasoning
                .as_ref()
                .and_then(|reasoning| reasoning.supported),
            Some(true)
        );
    }

    #[test]
    fn reasoning_validation_reports_missing_unsupported_and_mandatory_metadata() {
        let mut mandatory = reasoning_test_model(Some(reasoning_capabilities(
            Some(true),
            &["none", "low", "medium"],
        )));
        mandatory
            .capabilities
            .reasoning
            .as_mut()
            .expect("reasoning capabilities")
            .mandatory = Some(true);
        for (backend, model_id, effort, model, message, expected) in [
            (
                "provider `openai`",
                "unknown-model",
                "high",
                None,
                "missing model metadata should reject selected effort",
                "metadata is unavailable",
            ),
            (
                "provider `openai`",
                "model-a",
                "high",
                Some(reasoning_test_model(None)),
                "missing reasoning capability should reject selected effort",
                "reasoning capability metadata is missing",
            ),
            (
                "provider `openai`",
                "model-a",
                "high",
                Some(reasoning_test_model(Some(reasoning_capabilities(
                    Some(true),
                    &[],
                )))),
                "empty effort list should reject selected effort",
                "supported reasoning efforts are unknown",
            ),
            (
                "provider `openai`",
                "model-a",
                "high",
                Some(reasoning_test_model(Some(reasoning_capabilities(
                    None,
                    &["high"],
                )))),
                "unconfirmed support should reject an advertised effort",
                "supported reasoning efforts are unknown",
            ),
            (
                "provider `openai`",
                "model-a",
                "high",
                Some(reasoning_test_model(Some(reasoning_capabilities(
                    Some(false),
                    &["low", "high"],
                )))),
                "unsupported model should reject selected effort",
                "is not supported",
            ),
            (
                "provider `openai`",
                "model-a",
                "high",
                Some(reasoning_test_model(Some(reasoning_capabilities(
                    Some(true),
                    &["low", "medium"],
                )))),
                "unsupported value should reject selected effort",
                "supported efforts: low, medium",
            ),
            (
                "provider `openrouter`",
                "model-a",
                "none",
                Some(mandatory),
                "mandatory reasoning should reject none",
                "supported efforts: low, medium",
            ),
        ] {
            let error =
                validate_reasoning_effort_for_model(backend, model_id, effort, model.as_ref())
                    .expect_err(message);
            assert!(error.contains(expected));
        }
    }

    #[test]
    fn reasoning_validation_keeps_exact_context_and_unknown_effort_errors() {
        let model = reasoning_test_model(Some(reasoning_capabilities(
            Some(true),
            &["low", "turbo-high"],
        )));
        validate_reasoning_effort_for_model("provider `openai`", "model-a", "low", Some(&model))
            .expect("known effort should pass validation");
        for (model, effort, message, expected) in [
            (
                reasoning_test_model(Some(reasoning_capabilities(Some(true), &["low", "medium"]))),
                "high",
                "unsupported value should reject selected effort",
                "reasoning effort `high` is not supported by provider `openai` model `model-a`; supported efforts: low, medium; capability source: provider_metadata",
            ),
            (
                model,
                "turbo-high",
                "unknown effort should be rejected even if metadata reports it",
                "reasoning effort `turbo-high` is not recognized by Pioneer for provider `openai` model `model-a`",
            ),
        ] {
            let error = validate_reasoning_effort_for_model(
                "provider `openai`",
                "model-a",
                effort,
                Some(&model),
            )
            .expect_err(message);
            assert_eq!(error, expected);
        }
    }

    #[test]
    fn reasoning_validation_accepts_known_efforts_and_provider_aliases() {
        for (options, effort, message) in [
            (
                &["low", "medium", "high"][..],
                "medium",
                "known effort should pass validation",
            ),
            (
                &["low", "extra-high", "maximum"][..],
                "xhigh",
                "canonical effort should match provider alias",
            ),
            (
                &["low", "extra-high", "maximum"][..],
                "max",
                "canonical max should match provider alias",
            ),
        ] {
            let model = reasoning_test_model(Some(reasoning_capabilities(Some(true), options)));
            validate_reasoning_effort_for_model(
                "provider `openai`",
                "model-a",
                effort,
                Some(&model),
            )
            .expect(message);
        }
    }
}

impl MessageProcessor {
    pub(super) async fn persist_linked_executor(
        &self,
        params: &TurnStartParams,
        outcome: &crate::thread::TurnStartOutcome,
        authority: &crate::authorization::ExecutionAuthorizationContext,
        actor: pioneer_protocol::PersistedActorRef,
        selection: Option<&pioneer_protocol::AgentLaunchSelection>,
    ) -> anyhow::Result<(
        pioneer_protocol::TurnExecutionSecuritySnapshot,
        Option<(
            pioneer_agent::TurnToolContext,
            super::agent_action_tools::PreparedRootAgentExecutionAdmission,
        )>,
    )> {
        let generation = self.current_authorization_revision().await?;
        let revalidated = authority
            .revalidate_linked(
                &self.crud_store,
                crate::authorization::ResourceAction::AgentTurnStart,
                generation,
            )
            .await?;
        let source = ExecutionEnvelopeSource::Durable {
            context: authority,
            revalidation: &revalidated,
        };
        let snapshot = self
            .resolve_turn_execution_security_snapshot(params, outcome, None, source)
            .await
            .map_err(|e| anyhow::anyhow!("{}", e.diagnostic))?;
        let audit = self.turn_profile_selected_audit_event_for_turn(
            authority.workspace_id(),
            &params.thread_id,
            &params.turn_id,
            snapshot.permission_profile.clone(),
        );
        let effort = requested_reasoning_effort(params);
        // Bind the chosen Native identity and its response in the same commit
        // as the Turn. Lazy tool materialization must not pick a local default.
        let prepared_agent = if matches!(
            params.execution_backend.as_ref(),
            Some(AgentExecutionBackend::ApiProvider { .. })
        ) && outcome.materialization.turn.mode
            == pioneer_protocol::ThreadMode::Agent
        {
            let context = pioneer_agent::TurnToolContext {
                workspace_id: authority.workspace_id().to_owned(),
                thread_id: params.thread_id.clone(),
                turn_id: params.turn_id.clone(),
            };
            let prepared = Box::pin(
                super::agent_action_tools::prepare_root_agent_execution_admission(
                    self,
                    &context,
                    &outcome.materialization.thread,
                    authority,
                    None,
                    selection,
                    params.execution_backend.as_ref(),
                    None,
                    effort.as_deref(),
                ),
            )
            .await?;
            Some((context, prepared))
        } else {
            None
        };
        let committed = persist_admitted_turn_start(
            &self.crud_store,
            &self.provider_registry,
            &self.turn_execution_owner_id,
            params,
            &outcome.materialization,
            effort.as_deref(),
            pioneer_crud::TurnWorkOwner::Turn,
            actor,
            audit,
            source,
            None,
            &snapshot,
            vec![],
            prepared_agent
                .as_ref()
                .map(|(_, prepared)| prepared.graph.clone()),
            None,
        )
        .await?;
        if committed.is_some_and(|result| result.queued) {
            anyhow::bail!("linked foreground execution was unexpectedly queued");
        }
        Ok((snapshot, prepared_agent))
    }
}
