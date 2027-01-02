mod provider;
pub(crate) use provider::observe_operation;
mod skill_tools;
mod skills;
mod tool_recovery_policy;
mod tool_retry_lifecycle;
mod tooling;
mod validator;

pub(crate) use provider::classify_provider_failure_message;

use self::tool_retry_lifecycle::{
    ToolRetryLifecycleTracker, emit_tool_loop_budget_exceeded, emit_tool_retry_drafts,
    turn_item_type_code,
};
use self::validator::no_tool_final_answer_rejection;
use crate::compaction::thread_pages;
use crate::hooks::{
    AgentToolBundleArtifactStore, AgentTurnHookContext, AgentTurnPostTurnHookDispatch,
    AgentTurnPostTurnSummary, EffectiveTurnPolicySet, EffectiveTurnPromptContextSet,
    EffectiveTurnPromptManifestHookContributionKind, EffectiveTurnPromptManifestHookDiagnosticCode,
    EffectiveTurnPromptManifestHookMetadata, EffectiveTurnPromptManifestHookSource,
    EffectiveTurnPromptSectionSet, run_agent_turn_policy_hook_phase,
    run_agent_turn_prompt_compile_hook_phase, run_agent_turn_prompt_context_hook_phase,
    run_agent_turn_tool_materialization_hook_phase, run_noop_agent_turn_hook_phase,
    tool_bundle_contributions_from_bundles,
};
use crate::{
    AgentEventHub, AgentEventHubError, AgentMcpAvailability, AgentMcpMaterialization,
    AgentMcpMaterializationError, AgentMcpMaterializationFailureReason,
    AgentMcpMaterializationRequest, AgentMcpResolutionDiagnostic, AgentMcpServerRef,
    AgentMcpToolProvider, AgentMcpToolRef, AgentTurnHookRuntimeContext, ExecutionCheckpointContext,
    ExecutionWindowContinuation, PendingAttachedTask, ResolvedArtifactInput,
    RetainedProviderHistoryMessage, ReviewRequiredTaskObservation,
    SkillContinuationAuthorizationContext, TaskFinalizationSnapshot, TaskToolMaterialization,
    TaskToolProvider, TaskTurnContext, TerminalTaskObservation, ToolLoopConfig,
    TurnExecutionControl, TurnFinalizationContext, TurnFinalizationDecision,
    TurnFinalizationProvider, TurnToolContext, TurnToolMaterialization, TurnToolProvider,
};
use chrono::Local;
use futures_util::{StreamExt, stream};
use pioneer_hooks::{
    HookPhase, HookRuntime, HookToolName, TurnPostTurnDomain, TurnPostTurnDomainEventSummary,
    TurnPostTurnToolEventSummary, TurnPostTurnToolStatus, TurnPrePolicyHookInput,
    TurnPrePromptCompileHookInput, TurnPrePromptContextHookInput,
};
use pioneer_promt::{
    CompiledInstructionDeliveryPlan, CompiledPromptBundle, ExecutionContinuationRuntimeFactsInput,
    FILESYSTEM_CAPABILITY_RUNTIME_SECTION_ID, PromptCompileInput, PromptDiagnosticCode,
    PromptDynamicSectionId, PromptLimits, PromptProfile, PromptRuntimeBuiltInSectionId,
    PromptRuntimeSectionId, PromptRuntimeSectionInput, ToolRetryInstructionKind,
    compile_instruction_delivery_plan, compile_prompt, current_permission_guidance,
    execution_continuation_section_with_runtime_facts, render_tool_retry_instruction,
    runtime_sections_with_request_tools_catalog, tool_loop_final_answer_instruction,
};
use pioneer_protocol::{
    AgentDurableEvent, AgentProgressEvent, EXECUTION_CHECKPOINT_DEFAULT_TOOL_DETAIL_LIMIT,
    ExecutionCheckpointProviderBudgetInput, ExecutionCheckpointProviderBudgetSummary,
    ExecutionCheckpointToolNoProgressState, ExecutionCheckpointToolSummary,
    ExecutionCheckpointWindowSummary, ExecutionWindowExhaustionReason, ExecutionWindowStatus,
    ItemCompletedNotification, ItemDeltaNotification, ItemStartedNotification, PromptManifest,
    PromptManifestDiagnostic, PromptManifestDiagnosticCode, PromptManifestHookContributionKind,
    PromptManifestHookPhase, PromptManifestHookSource, PromptManifestHookSourceEntry,
    PromptManifestHookTruncation, PromptManifestProfile, ProviderFailureDetails,
    ProviderFailureStage, ProviderTransportKind, RecoveryAttemptContext, ThreadMode,
    ToolRecoveryPolicySnapshot, TurnAcceptedCapability, TurnCapability,
    TurnCapabilityAcceptedReason, TurnCapabilityKind, TurnCapabilityRejectedReason,
    TurnExecutionSecuritySnapshot, TurnExecutionWindowCheckpointedNotification,
    TurnExecutionWindowExhaustedNotification, TurnExecutionWindowStartedNotification, TurnItem,
    TurnItemExecutionClass, TurnItemType, TurnPermissionProfileSnapshot, TurnRejectedCapability,
    UserInput, build_execution_checkpoint_original_request_summary,
    build_execution_checkpoint_payload, build_execution_checkpoint_provider_budget_summary,
    generate_id,
};
use pioneer_provider::{
    AttachmentDataSource, CanonicalProviderRoundEnvelope, ChatMessage, ChatRequest,
    CompiledPromptPayload, InputContentType, MessageAttachment, MessageContentPart,
    NativeFileToolCapability, NativePatchWireShape, Provider, ProviderCallIdentity,
    ProviderTimeoutPolicy, ProviderToolCall, ReasoningConfig, ToolDefinition,
    infer_mime_from_reference,
};
use pioneer_runtime_events::DurableCommitRejection;
use pioneer_skills::{
    ExcludedSkill, ResolvedSkill, SkillExcludedReason, SkillExplicitRef, SkillPolicyKey,
    SkillResolvedReason,
};
use pioneer_tools::{
    FilePolicyChecker, FilePolicyOperation, PermissionApprovalBroker, PermissionEvaluationContext,
    REQUEST_TOOLS_TOOL_NAME, RawToolCall, RequestToolsResult, ToolErrorClass, ToolEventPayload,
    ToolLoopBudgetExceeded, ToolLoopBudgetReason, ToolLoopGuard, ToolLoopGuardDecision,
    ToolLoopRoundAction, ToolNoProgressGuard, ToolNoProgressGuardConfig,
    ToolNoProgressPreflightDecision, ToolOutcome, ToolRecoveryView, ToolResultEnvelope,
    ToolResultView, ToolRetryController, ToolRetryDecision, ToolRetryObservation,
    build_builtin_tools_with_security_snapshot, build_tools_with_environment_and_security_snapshot,
    classify_tool_error,
};
use serde_json::{Value as JsonValue, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio::time::{Duration, sleep};
use tokio_util::sync::CancellationToken;
use tracing::{error, warn};

const TURN_ITEM_ID_LEN: usize = 21;
pub(super) use crate::execution::TURN_FINALIZATION_GENERATION;

use crate::execution::deterministic_final_message_item_id;

fn deterministic_tool_item_id(
    turn_id: &str,
    round_id: &str,
    ordinal: u32,
    provider_call_id: &str,
) -> String {
    let digest = Sha256::digest(
        format!("native-provider-call:{turn_id}:{round_id}:{ordinal}:{provider_call_id}")
            .as_bytes(),
    );
    hex::encode(digest)[..TURN_ITEM_ID_LEN].to_owned()
}
const MAX_REVIEW_REQUIRED_TASK_OBSERVATIONS: usize = 20;
const MAX_TERMINAL_TASK_OBSERVATIONS: usize = 20;
const SKILL_TOOL_BUNDLE_PRIORITY: i32 = 400;
const MCP_TOOL_BUNDLE_PRIORITY: i32 = 300;
const TURN_TOOL_BUNDLE_PRIORITY: i32 = 250;
const TASK_TOOL_BUNDLE_PRIORITY: i32 = 200;
const MAX_CONSECUTIVE_REJECTED_NO_TOOL_ROUNDS: usize = 3;
const ATTACHED_TASK_FINALIZATION_WAIT_MS: u64 = 5_000;

fn readable_agent_skill_overlay(
    agent_skill_overlay: &[pioneer_skills::AgentSkillRuntimeEntry],
    provider_tool_calling: bool,
) -> &[pioneer_skills::AgentSkillRuntimeEntry] {
    if provider_tool_calling {
        agent_skill_overlay
    } else {
        &[]
    }
}

fn agent_skill_cards_have_read_path(
    agent_skill_overlay: &[pioneer_skills::AgentSkillRuntimeEntry],
    read_skill_materialized: bool,
) -> bool {
    agent_skill_overlay.is_empty() || read_skill_materialized
}

async fn finish_tool_event_forwarder(
    forwarder: JoinHandle<Result<(), AgentEventHubError>>,
) -> Result<(), ChatTurnError> {
    match forwarder.await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(agent_event_error(error)),
        Err(error) => Err(ChatTurnError::Terminal(format!(
            "tool event forwarder failed before its durable lifecycle queue drained: {error}"
        ))),
    }
}

#[derive(Debug, Default, Clone)]
struct PendingToolUiState {
    tool_name: String,
    arguments: String,
    recovery_policy: Option<ToolRecoveryPolicySnapshot>,
    turn_item_execution_class: TurnItemExecutionClass,
    output_policy: Option<pioneer_protocol::ToolOutputPolicySnapshot>,
    latest_observation: Option<pioneer_protocol::ToolObservation>,
    started_sent: bool,
}

#[derive(Debug, Clone, Copy)]
struct TurnCapabilityResolutionInput<'a> {
    capabilities: &'a [TurnCapability],
}

#[derive(Debug, Default)]
struct TurnCapabilityResolutionOutput {
    skill_refs: Vec<SkillExplicitRef>,
    mcp_server_refs: Vec<AgentMcpServerRef>,
    mcp_tool_refs: Vec<AgentMcpToolRef>,
    rejected: Vec<TurnRejectedCapability>,
}

#[derive(Debug, Default, Clone)]
struct TurnCapabilityResolutionSummary {
    accepted: Vec<TurnAcceptedCapability>,
    rejected: Vec<TurnRejectedCapability>,
}

#[derive(Debug)]
struct AgentRoundResponse {
    observed_attempt_operation_id: Option<String>,
    round_id: String,
    messages: Vec<pioneer_provider::ProviderMessage>,
    ui_copies: Vec<pioneer_provider::ProviderRoundUiCopy>,
    usage: Option<pioneer_provider::TokenUsage>,
    text: String,
    reasoning: String,
    tool_calls: Vec<ProviderToolCall>,
    provider_replay_state: Option<pioneer_provider::ProviderReplayState>,
    provider_token_count: Option<u64>,
    termination: pioneer_provider::ProviderTermination,
}

// Owned only by an actual CUA result, through native exact-history delivery.
// Neither the receipt nor its cancellation authority is serialized.
struct NativeToolDelivery {
    receipt: Arc<dyn pioneer_tools::ToolDeliveryReceipt>,
    cancellation: CancellationToken,
}
impl std::fmt::Debug for NativeToolDelivery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeToolDelivery").finish_non_exhaustive()
    }
}

#[derive(Debug)]
struct ExecutedToolResult {
    tool_correlation: pioneer_observability::scenario::Correlation,
    item_id: String,
    provider_call_id: String,
    ordinal: u32,
    item_type: TurnItemType,
    attempt_number: u32,
    tool_name: String,
    arguments: String,
    model_visible_text: String,
    success: bool,
    outcome: ToolOutcome,
    recovery_view: Option<ToolRecoveryView>,
    retained_llm_context: Option<(ToolResultView, pioneer_protocol::ToolOutputPolicySnapshot)>,
    request_tools_result: Option<RequestToolsResult>,
    full_message: Option<ChatMessage>,
    full_source_in_item: bool,
    shell_model_projection: Option<pioneer_protocol::ToolOutputPolicySnapshot>,
    delivery: Option<NativeToolDelivery>,
    message: ChatMessage,
}

struct SpawnedToolTask {
    item_id: String,
    provider_call_id: String,
    ordinal: u32,
    tool_name: String,
    arguments: String,
    handle: AbortOnDropJoinHandle<Result<ExecutedToolResult, ChatTurnError>>,
}

fn unknown_tool_task_result(
    item_id: String,
    provider_call_id: String,
    ordinal: u32,
    tool_name: String,
    arguments: String,
    message: String,
) -> ExecutedToolResult {
    let outcome = ToolOutcome::fatal(ToolErrorClass::Internal, Some(message.clone()));
    ExecutedToolResult {
        tool_correlation: Default::default(),
        item_id,
        provider_call_id: provider_call_id.clone(),
        ordinal,
        item_type: tooling::tool_item_type_from_name(tool_name.as_str()),
        attempt_number: 1,
        tool_name: tool_name.clone(),
        arguments,
        model_visible_text: message.clone(),
        success: false,
        outcome: outcome.clone(),
        recovery_view: None,
        retained_llm_context: None,
        full_message: None,
        full_source_in_item: false,
        shell_model_projection: None,
        delivery: None,
        request_tools_result: None,
        message: tooling::build_tool_error_message(provider_call_id, tool_name, message, outcome),
    }
}

struct AbortOnDropJoinHandle<T> {
    owner: Arc<crate::NativeTask>,
    result: Option<tokio::sync::oneshot::Receiver<T>>,
}
impl<T: Send + 'static> AbortOnDropJoinHandle<T> {
    fn spawn(
        future: impl std::future::Future<Output = T> + Send + 'static,
        control: &TurnExecutionControl,
    ) -> Self {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let task = crate::NativeTask::new(tokio::spawn(async move {
            let _ = tx.send(future.await);
        }));
        // Synchronous publication before the root reaches its next await.
        control.completion.retain_tool(task.clone());
        Self {
            owner: task,
            result: Some(rx),
        }
    }
    async fn join(mut self) -> Result<T, String> {
        let result = self
            .result
            .as_mut()
            .expect("tool result receiver")
            .await
            .map_err(|_| "native tool task ended without its result".to_owned())?;
        self.owner.join().await.map_err(|error| error.to_string())?;
        self.result.take();
        Ok(result)
    }
}
impl<T> Drop for AbortOnDropJoinHandle<T> {
    fn drop(&mut self) {
        if self.result.is_some() {
            self.owner.abort();
        }
    }
}

#[derive(Debug, Clone)]
struct TaskMutationFailure {
    tool_name: String,
    error: String,
}

#[derive(Debug, Default)]
struct TaskMutationFinalizationGuard {
    failures_since_last_success: Vec<TaskMutationFailure>,
}

#[derive(Debug)]
struct RenderedTaskObservation {
    outcomes: BTreeSet<crate::ObservedTaskOutcome>,
    message: String,
    details: JsonValue,
}

#[derive(Debug)]
struct RenderedReviewRequiredObservation {
    signatures: Vec<String>,
    observations: Vec<ReviewRequiredTaskObservation>,
    message: String,
    details: JsonValue,
}

impl ExecutedToolResult {
    fn retry_observation(&self) -> ToolRetryObservation {
        ToolRetryObservation::from_tool_outcome(
            self.item_id.clone(),
            turn_item_type_code(self.item_type),
            self.attempt_number,
            self.tool_name.clone(),
            self.arguments.clone(),
            self.success,
            self.outcome.clone(),
        )
        .with_recovery_view(self.recovery_view.clone())
        .with_model_visible_text(self.model_visible_text.clone())
    }
}

fn extract_request_tools_result(
    tool_name: &str,
    success: bool,
    projection: Option<&ToolResultEnvelope>,
) -> Option<RequestToolsResult> {
    if tool_name != REQUEST_TOOLS_TOOL_NAME || !success {
        return None;
    }
    let value = match &projection?.llm_view {
        ToolResultView::Json { value, .. } => value.clone(),
        ToolResultView::Text { text, .. } => serde_json::from_str(text).ok()?,
        ToolResultView::Empty => return None,
    };
    serde_json::from_value(value).ok()
}

fn apply_request_tools_visibility_expansion(
    visible_tool_names: &mut Vec<String>,
    request_tools_result: &RequestToolsResult,
    router: &pioneer_tools::ToolRouter,
) -> Vec<String> {
    let mut visible = visible_tool_names.iter().cloned().collect::<BTreeSet<_>>();
    let mut added = Vec::new();

    for tool_name in request_tools_result
        .added
        .values()
        .flat_map(|names| names.iter())
    {
        if visible.contains(tool_name) || router.find_spec(tool_name.as_str()).is_none() {
            continue;
        }
        visible.insert(tool_name.clone());
        visible_tool_names.push(tool_name.clone());
        added.push(tool_name.clone());
    }

    added
}

fn apply_request_tools_results_to_visible_tools(
    visible_tool_names: &mut Vec<String>,
    executed_results: &[ExecutedToolResult],
    router: &pioneer_tools::ToolRouter,
) -> Vec<String> {
    let mut added = Vec::new();
    for result in executed_results {
        let Some(request_tools_result) = result.request_tools_result.as_ref() else {
            continue;
        };
        added.extend(apply_request_tools_visibility_expansion(
            visible_tool_names,
            request_tools_result,
            router,
        ));
    }
    added
}

fn record_requested_tool_names(names: &mut Vec<String>, results: &[ExecutedToolResult]) {
    for result in results {
        if let Some(request) = &result.request_tools_result {
            names.extend(
                request
                    .added
                    .values()
                    .chain(request.already_visible.values())
                    .flatten()
                    .cloned(),
            );
        }
    }
    let mut seen = BTreeSet::new();
    names.retain(|name| seen.insert(name.clone()));
}

fn restored_requested_tool_names(
    context: Option<&ExecutionCheckpointContext>,
    workspace_id: &str,
    thread_id: &str,
    turn_id: &str,
) -> Vec<String> {
    context
        .filter(|context| {
            let payload = &context.payload;
            payload.workspace_id == workspace_id
                && payload.thread_id == thread_id
                && payload.turn_id == turn_id
        })
        .map(|context| context.payload.requested_tool_names.clone())
        .unwrap_or_default()
}

fn apply_review_required_tools_to_visible_tools(
    visible_tool_names: &mut Vec<String>,
    observations: &[ReviewRequiredTaskObservation],
    router: &pioneer_tools::ToolRouter,
) -> Vec<String> {
    let mut wanted = BTreeSet::from(["task_get".to_owned(), "task_wait".to_owned()]);
    for observation in observations {
        wanted.extend(observation.allowed_actions.iter().cloned());
    }

    let mut visible = visible_tool_names.iter().cloned().collect::<BTreeSet<_>>();
    let mut added = Vec::new();
    for tool_name in wanted {
        if visible.contains(tool_name.as_str()) || router.find_spec(tool_name.as_str()).is_none() {
            continue;
        }
        visible.insert(tool_name.clone());
        visible_tool_names.push(tool_name.clone());
        added.push(tool_name);
    }
    added
}

fn sync_review_action_tools_to_observations(
    visible_tool_names: &mut Vec<String>,
    observations: &[ReviewRequiredTaskObservation],
    requested_tool_names: &[String],
) -> Vec<String> {
    let allowed_review_actions = observations
        .iter()
        .flat_map(|observation| observation.allowed_actions.iter().map(String::as_str))
        .filter(|tool_name| matches!(*tool_name, "task_accept" | "task_revise"))
        .collect::<BTreeSet<_>>();
    let mut removed = Vec::new();
    visible_tool_names.retain(|tool_name| {
        if matches!(tool_name.as_str(), "task_accept" | "task_revise")
            && !allowed_review_actions.contains(tool_name.as_str())
            // Attached-task observations only govern automatic exposure. An
            // explicit request also supports detached tasks and later turns;
            // the task tool still authorizes each candidate operation.
            && !requested_tool_names.contains(tool_name)
        {
            removed.push(tool_name.clone());
            false
        } else {
            true
        }
    });
    removed
}

impl TaskMutationFinalizationGuard {
    fn observe(&mut self, result: &ExecutedToolResult) {
        if !is_guarded_task_mutation_tool(result.tool_name.as_str()) {
            return;
        }
        if result.success {
            self.failures_since_last_success.clear();
            return;
        }
        self.failures_since_last_success.push(TaskMutationFailure {
            tool_name: result.tool_name.clone(),
            error: result.model_visible_text.clone(),
        });
    }

    fn deterministic_failure_message(&self) -> Option<String> {
        let failure = self.failures_since_last_success.last()?;
        Some(format!(
            "Task mutation failed and no later task mutation succeeded. Do not report the task as created, updated, or rescheduled. Failed tool: {}. Primary error: {}",
            failure.tool_name, failure.error
        ))
    }
}

fn is_guarded_task_mutation_tool(tool_name: &str) -> bool {
    matches!(tool_name, "task_create" | "task_update" | "task_reschedule")
}

fn append_text_fragment(target: &mut String, fragment: &str) {
    if fragment.is_empty() {
        return;
    }
    if !target.is_empty() {
        target.push('\n');
    }
    target.push_str(fragment);
}

fn post_turn_tool_event_summary(result: &ExecutedToolResult) -> TurnPostTurnToolEventSummary {
    let outcome = tooling::protocol_outcome_from_tool_outcome(&result.outcome);
    TurnPostTurnToolEventSummary {
        item_id: result.item_id.clone(),
        item_type: format!("{:?}", result.item_type),
        tool_name: result.tool_name.clone(),
        attempt_number: result.attempt_number,
        status: if result.success {
            TurnPostTurnToolStatus::Succeeded
        } else {
            TurnPostTurnToolStatus::Failed
        },
        outcome_status: Some(post_turn_tool_outcome_status(outcome.status)),
        error_class: outcome.error_class.map(post_turn_tool_error_class),
    }
}

fn post_turn_domain_event_summary_from_tool(
    result: &ExecutedToolResult,
) -> TurnPostTurnDomainEventSummary {
    TurnPostTurnDomainEventSummary {
        domain: TurnPostTurnDomain::Tool,
        code: Some(if result.success {
            "tool.succeeded".to_owned()
        } else {
            "tool.failed".to_owned()
        }),
        item_id: Some(result.item_id.clone()),
        message: None,
    }
}

use crate::post_turn::{post_turn_tool_error_class, post_turn_tool_outcome_status};

#[derive(Debug, Clone)]
pub(super) enum ChatTurnError {
    Terminal(String),
    Blocked(String),
    ProviderFailure {
        item_id: String,
        item_type: TurnItemType,
        failure: ProviderFailureDetails,
    },
    WithPostTurnDispatch {
        error: Box<ChatTurnError>,
        post_turn_dispatch: AgentTurnPostTurnHookDispatch,
    },
}

#[derive(Debug, Clone)]
pub(super) enum ChatTurnOutcome {
    Completed {
        post_turn_dispatch: Option<AgentTurnPostTurnHookDispatch>,
    },
    NeedsContinuation(ExecutionWindowContinuation),
}

impl Default for ChatTurnOutcome {
    fn default() -> Self {
        Self::Completed {
            post_turn_dispatch: None,
        }
    }
}

#[derive(Debug, Clone)]
struct ChatExecutionWindowStats {
    window_index: u32,
    started_at_unix_ms: i64,
    agent_round_count: u32,
    requested_tool_call_count: u32,
    executed_tool_success_count: u32,
    executed_tool_failed_count: u32,
    provider_token_count: Option<u64>,
}

impl ChatExecutionWindowStats {
    fn new(window_index: u32) -> Self {
        Self {
            window_index,
            started_at_unix_ms: Local::now().timestamp_millis(),
            agent_round_count: 0,
            requested_tool_call_count: 0,
            executed_tool_success_count: 0,
            executed_tool_failed_count: 0,
            provider_token_count: None,
        }
    }

    fn record_provider_round(
        &mut self,
        requested_tool_calls: usize,
        provider_token_count: Option<u64>,
    ) {
        self.agent_round_count = self.agent_round_count.saturating_add(1);
        self.requested_tool_call_count = self
            .requested_tool_call_count
            .saturating_add(u32::try_from(requested_tool_calls).unwrap_or(u32::MAX));
        if let Some(provider_token_count) = provider_token_count {
            self.provider_token_count = Some(
                self.provider_token_count
                    .unwrap_or_default()
                    .saturating_add(provider_token_count),
            );
        }
    }

    fn record_executed_tools(&mut self, results: &[ExecutedToolResult]) {
        for result in results {
            if result.success {
                self.executed_tool_success_count =
                    self.executed_tool_success_count.saturating_add(1);
            } else {
                self.executed_tool_failed_count = self.executed_tool_failed_count.saturating_add(1);
            }
        }
    }

    fn executed_tool_count(&self) -> u32 {
        self.executed_tool_success_count
            .saturating_add(self.executed_tool_failed_count)
    }

    fn checkpoint_window_summary(
        &self,
        reason: ExecutionWindowExhaustionReason,
    ) -> ExecutionCheckpointWindowSummary {
        ExecutionCheckpointWindowSummary {
            window_id: None,
            window_index: self.window_index,
            started_at_unix_ms: Some(self.started_at_unix_ms),
            completed_at_unix_ms: Some(Local::now().timestamp_millis()),
            agent_round_count: self.agent_round_count,
            tool_call_count: self.requested_tool_call_count,
            provider_token_count: self.provider_token_count,
            exhaustion_reason: Some(reason),
        }
    }

    fn checkpoint_provider_budget_summary(
        &self,
        model: &str,
        model_provider: &str,
        reason: ExecutionWindowExhaustionReason,
        exhausted_limit: Option<u64>,
        exhausted_observed: Option<u64>,
    ) -> ExecutionCheckpointProviderBudgetSummary {
        build_execution_checkpoint_provider_budget_summary(ExecutionCheckpointProviderBudgetInput {
            model: Some(model.to_owned()),
            model_provider: Some(model_provider.to_owned()),
            agent_round_count: self.agent_round_count,
            tool_call_count: self.requested_tool_call_count,
            provider_token_count: self.provider_token_count,
            exhaustion_reason: Some(reason),
            exhausted_limit,
            exhausted_observed,
        })
    }

    fn checkpoint_tool_summary(&self) -> ExecutionCheckpointToolSummary {
        let executed_count = self.executed_tool_count();
        let unexecuted_count = self
            .requested_tool_call_count
            .saturating_sub(executed_count);

        ExecutionCheckpointToolSummary {
            requested_count: self.requested_tool_call_count,
            executed_count,
            unexecuted_count,
            total_count: self.requested_tool_call_count,
            succeeded_count: self.executed_tool_success_count,
            failed_count: self.executed_tool_failed_count,
            in_progress_count: 0,
            detail_limit: u32::try_from(EXECUTION_CHECKPOINT_DEFAULT_TOOL_DETAIL_LIMIT)
                .unwrap_or(u32::MAX),
            details_truncated: false,
            details: Vec::new(),
        }
    }
}

#[derive(Debug, Clone)]
enum AgentProviderLoopOutcome {
    Completed,
    NeedsContinuation(ExecutionWindowContinuation),
}

fn execution_window_exhaustion_reason(
    budget_reason: ToolLoopBudgetReason,
) -> ExecutionWindowExhaustionReason {
    match budget_reason {
        ToolLoopBudgetReason::AgentRoundsExceeded => {
            ExecutionWindowExhaustionReason::MaxAgentRoundsPerWindow
        }
        ToolLoopBudgetReason::ToolCallsExceeded => {
            ExecutionWindowExhaustionReason::MaxToolCallsPerWindow
        }
        ToolLoopBudgetReason::WallClockExceeded => {
            ExecutionWindowExhaustionReason::MaxWallClockMsPerWindow
        }
        ToolLoopBudgetReason::ProviderTokensExceeded => {
            ExecutionWindowExhaustionReason::MaxProviderTokensPerWindow
        }
        ToolLoopBudgetReason::ProviderReturnedToolsAfterToolsDisabled => {
            ExecutionWindowExhaustionReason::ProviderFailureContinuation
        }
    }
}

fn build_execution_window_continuation(
    workspace_id: &str,
    thread_id: &str,
    turn_id: &str,
    input: &[UserInput],
    model: &str,
    model_provider: &str,
    stats: &ChatExecutionWindowStats,
    reason: ExecutionWindowExhaustionReason,
    exhausted_limit: Option<u64>,
    exhausted_observed: Option<u64>,
    reason_code: &str,
    tool_no_progress: ExecutionCheckpointToolNoProgressState,
    requested_tool_names: &[String],
) -> ExecutionWindowContinuation {
    let exhausted_window_id = execution_window_runtime_id(turn_id, stats.window_index);
    let checkpoint_id = execution_window_checkpoint_runtime_id(exhausted_window_id.as_str());
    let mut payload = build_execution_checkpoint_payload(
        workspace_id,
        thread_id,
        turn_id,
        build_execution_checkpoint_original_request_summary(input),
        stats.checkpoint_window_summary(reason),
        stats.checkpoint_provider_budget_summary(
            model,
            model_provider,
            reason,
            exhausted_limit,
            exhausted_observed,
        ),
        stats.checkpoint_tool_summary(),
        Vec::new(),
    );
    payload.tool_no_progress = tool_no_progress;
    payload.requested_tool_names = requested_tool_names.to_vec();

    ExecutionWindowContinuation {
        reason,
        exhausted_window_id,
        checkpoint_id,
        checkpoint_payload: payload,
        provider_history: Vec::new(),
        exhausted_limit,
        exhausted_observed,
        reason_code: reason_code.to_owned(),
    }
}

fn build_budget_execution_window_continuation(
    workspace_id: &str,
    thread_id: &str,
    turn_id: &str,
    input: &[UserInput],
    model: &str,
    model_provider: &str,
    stats: &ChatExecutionWindowStats,
    budget_exceeded: &ToolLoopBudgetExceeded,
    tool_no_progress: ExecutionCheckpointToolNoProgressState,
    requested_tool_names: &[String],
) -> ExecutionWindowContinuation {
    build_execution_window_continuation(
        workspace_id,
        thread_id,
        turn_id,
        input,
        model,
        model_provider,
        stats,
        execution_window_exhaustion_reason(budget_exceeded.reason),
        Some(u64::from(budget_exceeded.limit)),
        Some(u64::from(budget_exceeded.observed)),
        budget_exceeded.reason.code(),
        tool_no_progress,
        requested_tool_names,
    )
}

fn build_failure_execution_window_continuation(
    workspace_id: &str,
    thread_id: &str,
    turn_id: &str,
    input: &[UserInput],
    model: &str,
    model_provider: &str,
    stats: &ChatExecutionWindowStats,
    error: &ChatTurnError,
    tool_no_progress: ExecutionCheckpointToolNoProgressState,
    requested_tool_names: &[String],
) -> Option<ExecutionWindowContinuation> {
    let (reason, reason_code) = match error {
        ChatTurnError::ProviderFailure { .. } => (
            ExecutionWindowExhaustionReason::ProviderFailureContinuation,
            "provider_failure_continuation",
        ),
        ChatTurnError::Terminal(_) => (
            ExecutionWindowExhaustionReason::RuntimeShutdownContinuation,
            "runtime_shutdown_continuation",
        ),
        ChatTurnError::Blocked(_) => return None,
        ChatTurnError::WithPostTurnDispatch { error, .. } => {
            return build_failure_execution_window_continuation(
                workspace_id,
                thread_id,
                turn_id,
                input,
                model,
                model_provider,
                stats,
                error,
                tool_no_progress,
                requested_tool_names,
            );
        }
    };

    Some(build_execution_window_continuation(
        workspace_id,
        thread_id,
        turn_id,
        input,
        model,
        model_provider,
        stats,
        reason,
        None,
        None,
        reason_code,
        tool_no_progress,
        requested_tool_names,
    ))
}

fn execution_window_runtime_id(turn_id: &str, window_index: u32) -> String {
    format!("{turn_id}:window:{window_index}")
}

fn execution_window_checkpoint_runtime_id(window_id: &str) -> String {
    format!("{window_id}:checkpoint:window_exhausted")
}

async fn emit_execution_window_started(
    workspace_id: &str,
    thread_id: &str,
    turn_id: &str,
    stats: &ChatExecutionWindowStats,
    turn_control: &TurnExecutionControl,
    event_tx: &AgentEventHub,
) -> Result<(), ChatTurnError> {
    let event = AgentDurableEvent::TurnExecutionWindowStarted {
        notification: TurnExecutionWindowStartedNotification {
            workspace_id: workspace_id.to_owned(),
            thread_id: thread_id.to_owned(),
            turn_id: turn_id.to_owned(),
            window_id: execution_window_runtime_id(turn_id, stats.window_index),
            window_index: stats.window_index,
            status: ExecutionWindowStatus::Running,
            started_at_unix_ms: stats.started_at_unix_ms,
        },
    };
    let cancellation = turn_control.cancellation_token();
    let confirm = async {
        const MAX_PROJECTION_RETRIES: u32 = 7;
        let mut retries = 0;
        loop {
            match event_tx.publish_durable_and_wait(event.clone()).await {
                Err(AgentEventHubError::CommitRejected(rejection))
                    if rejection.is_retryable()
                        && rejection.code()
                            == DurableCommitRejection::EXECUTION_WINDOW_START_PROJECTION_PENDING
                        && retries < MAX_PROJECTION_RETRIES =>
                {
                    // Give the existing projection worker time to apply the
                    // predecessor. Reuse this event's canonical identity.
                    sleep(Duration::from_millis(100 << retries)).await;
                    retries += 1;
                }
                result => return result.map_err(agent_event_error),
            }
        }
    };
    tokio::select! {
        biased;
        _ = cancellation.cancelled() => Err(ChatTurnError::Blocked("execution window start cancelled".into())),
        result = confirm => result,
    }
}

async fn emit_execution_window_exhausted_and_checkpointed(
    workspace_id: &str,
    thread_id: &str,
    turn_id: &str,
    stats: &ChatExecutionWindowStats,
    continuation: &ExecutionWindowContinuation,
    event_tx: &AgentEventHub,
) -> Result<(), ChatTurnError> {
    let completed_at_unix_ms = continuation
        .checkpoint_payload
        .window
        .completed_at_unix_ms
        .unwrap_or_else(|| Local::now().timestamp_millis());
    emit_durable_event(
        event_tx,
        AgentDurableEvent::TurnExecutionWindowExhausted {
            notification: TurnExecutionWindowExhaustedNotification {
                workspace_id: workspace_id.to_owned(),
                thread_id: thread_id.to_owned(),
                turn_id: turn_id.to_owned(),
                window_id: continuation.exhausted_window_id.clone(),
                window_index: stats.window_index,
                status: ExecutionWindowStatus::Exhausted,
                exhaustion_reason: continuation.reason,
                limit: continuation.exhausted_limit.unwrap_or_default(),
                observed: continuation.exhausted_observed.unwrap_or_default(),
                agent_round_count: stats.agent_round_count,
                tool_call_count: stats.requested_tool_call_count,
                provider_token_count: stats.provider_token_count,
                started_at_unix_ms: stats.started_at_unix_ms,
                exhausted_at_unix_ms: completed_at_unix_ms,
                reason: continuation.reason_code.clone(),
            },
        },
    )
    .await?;

    let payload_bytes = serde_json::to_vec(&continuation.checkpoint_payload)
        .map(|bytes| u64::try_from(bytes.len()).unwrap_or(u64::MAX))
        .unwrap_or(u64::MAX);
    emit_durable_event(
        event_tx,
        AgentDurableEvent::TurnExecutionWindowCheckpointed {
            notification: TurnExecutionWindowCheckpointedNotification {
                workspace_id: workspace_id.to_owned(),
                thread_id: thread_id.to_owned(),
                turn_id: turn_id.to_owned(),
                window_id: continuation.exhausted_window_id.clone(),
                window_index: stats.window_index,
                status: ExecutionWindowStatus::Checkpointed,
                checkpoint_id: continuation.checkpoint_id.clone(),
                checkpoint_kind: "window_exhausted".to_owned(),
                payload_bytes,
                created_at_unix_ms: completed_at_unix_ms,
            },
            payload: continuation.checkpoint_payload.clone(),
        },
    )
    .await
}

impl ChatTurnError {
    pub(super) fn into_parts(self) -> (Self, Option<AgentTurnPostTurnHookDispatch>) {
        match self {
            Self::WithPostTurnDispatch {
                error,
                post_turn_dispatch,
            } => (*error, Some(post_turn_dispatch)),
            other => (other, None),
        }
    }
}

fn agent_event_error(error: AgentEventHubError) -> ChatTurnError {
    ChatTurnError::Terminal(format!("failed to publish agent event: {error}"))
}

fn chat_error_post_turn_status(error: &ChatTurnError) -> pioneer_hooks::TurnPostTurnStatus {
    match error {
        ChatTurnError::ProviderFailure { .. } => pioneer_hooks::TurnPostTurnStatus::ProviderFailure,
        ChatTurnError::Blocked(_) => pioneer_hooks::TurnPostTurnStatus::Blocked,
        ChatTurnError::Terminal(_) | ChatTurnError::WithPostTurnDispatch { .. } => {
            pioneer_hooks::TurnPostTurnStatus::Failed
        }
    }
}

fn chat_error_preview(error: &ChatTurnError) -> String {
    match error {
        ChatTurnError::Terminal(message) => message.clone(),
        ChatTurnError::Blocked(message) => message.clone(),
        ChatTurnError::ProviderFailure { failure, .. } => {
            failure.message.clone().unwrap_or_else(|| {
                format!(
                    "provider failure: {:?} during {:?}",
                    failure.class, failure.stage
                )
            })
        }
        ChatTurnError::WithPostTurnDispatch { error, .. } => chat_error_preview(error),
    }
}

fn with_post_turn_failure_dispatch(
    error: ChatTurnError,
    hook_context: AgentTurnHookContext,
    effective_policy_set: EffectiveTurnPolicySet,
    effective_prompt_context_set: EffectiveTurnPromptContextSet,
    user_text: String,
    assistant_text: String,
    tool_events: Vec<TurnPostTurnToolEventSummary>,
    domain_events: Vec<TurnPostTurnDomainEventSummary>,
) -> ChatTurnError {
    let status = chat_error_post_turn_status(&error);
    let error_preview = chat_error_preview(&error);
    let summary = AgentTurnPostTurnSummary::failed_with_events(
        status,
        user_text,
        assistant_text,
        error_preview,
        tool_events,
        domain_events,
    );
    ChatTurnError::WithPostTurnDispatch {
        error: Box::new(error),
        post_turn_dispatch: AgentTurnPostTurnHookDispatch::new(
            hook_context,
            effective_policy_set,
            effective_prompt_context_set,
            summary,
        ),
    }
}

async fn emit_durable_event(
    event_tx: &AgentEventHub,
    event: AgentDurableEvent,
) -> Result<(), ChatTurnError> {
    event_tx
        .publish_durable_and_wait(event)
        .await
        .map_err(agent_event_error)
}

async fn persist_provider_history_message(
    event_tx: &AgentEventHub,
    thread_id: &str,
    turn_id: &str,
    item_id: &str,
    envelope: &CanonicalProviderRoundEnvelope,
) -> Result<(), ChatTurnError> {
    let bytes = serde_json::to_vec(envelope).map_err(|_| {
        ChatTurnError::Terminal("canonical provider history serialization failed".into())
    })?;
    pioneer_provider::ProviderResponseLimits::default()
        .validate_retained_bytes(bytes.len())
        .map_err(|_| {
            ChatTurnError::Terminal("canonical provider history exceeds retained limit".into())
        })?;
    drop(bytes);
    let payload = serde_json::to_value(envelope).map_err(|error| {
        ChatTurnError::Terminal(format!(
            "failed to serialize canonical provider history: {error}"
        ))
    })?;
    event_tx
        .publish_durable_and_wait(AgentDurableEvent::TurnProviderHistoryAppended {
            thread_id: thread_id.to_owned(),
            turn_id: turn_id.to_owned(),
            item_id: item_id.to_owned(),
            sequence: 0,
            payload,
        })
        .await
        .map_err(agent_event_error)
}

const MODEL_RESULT_TOKEN_LIMIT: &str = "model_result_token_limit";

pub(crate) fn bounded_tool_result_message(
    source: &ChatMessage,
    reference: &str,
) -> Result<ChatMessage, ChatTurnError> {
    let limit = source
        .application_context
        .as_ref()
        .and_then(|metadata| metadata[MODEL_RESULT_TOKEN_LIMIT].as_u64())
        .filter(|limit| (512..=pioneer_compaction::RESULT_TOKENS).contains(limit))
        .unwrap_or(pioneer_compaction::RESULT_TOKENS);
    bounded_tool_result_message_with_budget(source, reference, limit)
}

pub(crate) fn bounded_tool_result_message_with_budget(
    source: &ChatMessage,
    reference: &str,
    available_tokens: u64,
) -> Result<ChatMessage, ChatTurnError> {
    // Only Pioneer-owned message metadata selects the shell renderer. Raw tool
    // JSON and historical content keys cannot grant this origin.
    if source.role == pioneer_provider::Role::Tool
        && source.application_context.as_ref().is_some_and(|context| {
            context.get("kind").and_then(serde_json::Value::as_str) == Some("shell_output")
                && context.get("version").and_then(serde_json::Value::as_u64) == Some(1)
        })
    {
        return bounded_shell_result_message(source, None, available_tokens);
    }
    if source
        .name
        .as_deref()
        .is_some_and(pioneer_tools::is_thread_paged_tool)
    {
        if source.content.len() <= pioneer_protocol::TOOL_RESPONSE_MAX_BYTES {
            return Ok(source.clone());
        }
        return Err(ChatTurnError::Blocked(
            "saved thread page exceeds projection limit".into(),
        ));
    }
    let token_limit = available_tokens.min(pioneer_compaction::RESULT_TOKENS);
    let mut message = source.clone();
    let mut text = message.content.clone();
    let preserve_media_text = source.content_parts.iter().any(|part| {
        matches!(part,
        MessageContentPart::Image { image } if image.artifact.is_some())
    });
    message.content_parts = message.content_parts.into_iter().enumerate().filter_map(|(index, part)| {
        if let pioneer_provider::MessageContentPart::Text { text: part } = &part {
            // Typed capture metadata/captions stay paired with their admitted
            // image. If they cannot fit, report the existing bounded framing
            // error instead of silently dropping capture geometry or tokens.
            if preserve_media_text { return Some(MessageContentPart::text(part.clone())); }
            if !text.is_empty() { text.push('\n'); }
            text.push_str(part);
            return None;
        }
        let attachment = match &part {
            pioneer_provider::MessageContentPart::File { file } => file,
            pioneer_provider::MessageContentPart::Image { image } => image,
            pioneer_provider::MessageContentPart::Audio { audio } => audio,
            pioneer_provider::MessageContentPart::Video { video } => video,
            pioneer_provider::MessageContentPart::Text { .. } => unreachable!(),
        };
        if matches!(attachment.source, pioneer_provider::AttachmentDataSource::Bytes { .. }) {
            // The source message is durably retained before this representation is published.
            // Inline binary data stays there; the working message carries its exact part reference.
            text.push('\n');
            text.push_str(&serde_json::json!({"attachment": {
                "mime_type": attachment.mime_type, "name": attachment.name, "size_bytes": attachment.size_bytes,
                "sha256": attachment.sha256, "artifact": attachment.artifact,
                "full_source": reference, "content_part": index,
                "read_tool": "threads_tools_result_read",
            }}).to_string());
            None
        } else { Some(part) }
    }).collect();
    message.content.clear();
    let framing =
        serde_json::to_string(&message).map_err(|e| ChatTurnError::Blocked(e.to_string()))?;
    let frame = pioneer_compaction::estimator::TextSize::of(&framing);
    if frame.bytes > pioneer_compaction::RESULT_BYTES || frame.tokens() > token_limit {
        return Err(ChatTurnError::Blocked(
            "tool result attachment references exceed available context".into(),
        ));
    }
    message.content = pioneer_compaction::results::result_excerpt_in_json(
        &text,
        reference,
        token_limit,
        pioneer_compaction::RESULT_BYTES,
        frame,
    )
    .map_err(|e| ChatTurnError::Blocked(e.to_string()))?;
    // One bounded validation of the completed representation, including typed
    // attachment references. No candidate loop serializes this message again.
    let encoded =
        serde_json::to_string(&message).map_err(|e| ChatTurnError::Blocked(e.to_string()))?;
    if encoded.len() > pioneer_compaction::RESULT_BYTES
        || pioneer_compaction::text_tokens(&encoded) > token_limit
    {
        return Err(ChatTurnError::Blocked(
            "tool result does not fit available context".into(),
        ));
    }
    Ok(message)
}

fn bounded_shell_result_message(
    source: &ChatMessage,
    policy: Option<&pioneer_protocol::ToolOutputPolicySnapshot>,
    available_tokens: u64,
) -> Result<ChatMessage, ChatTurnError> {
    let value: serde_json::Value =
        serde_json::from_str(&source.content).map_err(|e| ChatTurnError::Blocked(e.to_string()))?;
    let mut message = source.clone();
    let token_limit = available_tokens.min(pioneer_compaction::RESULT_TOKENS);
    let fits = |candidate: &serde_json::Value| {
        let Ok(content) = serde_json::to_string(candidate) else {
            return false;
        };
        if let Some(policy) = policy {
            if let pioneer_protocol::LlmOutputPolicy::Full { max_bytes }
            | pioneer_protocol::LlmOutputPolicy::Structured { max_bytes } = policy.llm
            {
                let view = ToolResultView::Json {
                    value: candidate.clone(),
                    truncated: candidate
                        .get("model_output_truncated")
                        .and_then(serde_json::Value::as_bool)
                        .unwrap_or(false),
                };
                if content.len() > max_bytes || view.serialized_size_bytes() > max_bytes {
                    return false;
                }
            }
        }
        let mut candidate_message = source.clone();
        candidate_message.content = content;
        serde_json::to_string(&candidate_message).is_ok_and(|wire| {
            wire.len() <= pioneer_compaction::RESULT_BYTES
                && pioneer_compaction::text_tokens(&wire) <= token_limit
        })
    };
    let bounded = pioneer_tools::bound_shell_output(&value, &fits)
        .or_else(|| {
            // The locator is optional at every context budget, not just at first
            // delivery. Mandatory continuation/status facts remain indivisible.
            let mut without_source = value.clone();
            without_source.as_object_mut()?.remove("saved_source")?;
            pioneer_tools::bound_shell_output(&without_source, &fits)
        })
        .ok_or_else(|| {
            ChatTurnError::Blocked(
                "shell continuation metadata does not fit available context".into(),
            )
        })?;
    message.content =
        serde_json::to_string(&bounded).map_err(|e| ChatTurnError::Blocked(e.to_string()))?;
    Ok(message)
}

// Search pages can exceed the working-context budget. Publish a machine-readable
// saved reference only after the complete raw page crossed the durable lane.
async fn retained_search_page_message(
    event_tx: &AgentEventHub,
    thread_id: &str,
    turn_id: &str,
    result: &ExecutedToolResult,
    reference: &str,
) -> Result<ChatMessage, ChatTurnError> {
    persist_retained_tool_result(event_tx, thread_id, turn_id, result).await?;
    let source = result.full_message.as_ref().unwrap_or(&result.message);
    let mut bounded = bounded_tool_result_message(source, reference)?;
    if bounded.content != source.content {
        let reference: serde_json::Value =
            serde_json::from_str(reference).map_err(|e| ChatTurnError::Blocked(e.to_string()))?;
        bounded.content = serde_json::json!({
            "fullPageSaved": true,
            "readTool": "threads_tools_result_read",
            "reference": reference,
            "instructions": "Read the complete saved search page using reference; follow its result-reader cursor until eof before using the search nextCursor."
        }).to_string();
    }
    Ok(bounded)
}

// Shell storage/UI own the raw streams. Canonical replay must instead own the
// exact bounded projection delivered to the model, including policy filtering.
async fn prepare_shell_tool_result(
    event_tx: &AgentEventHub,
    thread_id: &str,
    turn_id: &str,
    result: &mut ExecutedToolResult,
    reference: &str,
) -> Result<(), ChatTurnError> {
    let policy = result
        .shell_model_projection
        .as_ref()
        .ok_or_else(|| ChatTurnError::Blocked("missing shell output policy".into()))?;
    result.message = prepare_shell_model_message(
        result.message.clone(),
        policy,
        result.full_source_in_item,
        reference,
    )?;
    result.full_message = None;
    persist_retained_tool_result(event_tx, thread_id, turn_id, result).await
}

pub(crate) fn prepare_shell_model_message(
    mut message: ChatMessage,
    policy: &pioneer_protocol::ToolOutputPolicySnapshot,
    saved_output_available: bool,
    reference: &str,
) -> Result<ChatMessage, ChatTurnError> {
    if message.content.is_empty() {
        return Err(ChatTurnError::Blocked(
            "shell continuation metadata exceeds output policy budget".into(),
        ));
    }
    let mut value: serde_json::Value = serde_json::from_str(&message.content)
        .map_err(|error| ChatTurnError::Blocked(error.to_string()))?;
    value
        .as_object_mut()
        .ok_or_else(|| ChatTurnError::Blocked("invalid shell model object".into()))?
        .remove("saved_source");
    value["shell_model_output"] = 1.into();
    // A saved source is advertised only after its terminal item has committed.
    // This is retained command output, not a claim that drained bytes are recoverable.
    value["saved_output_available"] = saved_output_available.into();
    if saved_output_available
        && !matches!(policy.llm, pioneer_protocol::LlmOutputPolicy::SummaryOnly)
    {
        let mut source_reference: serde_json::Value =
            serde_json::from_str(reference).map_err(|e| ChatTurnError::Blocked(e.to_string()))?;
        if message
            .application_context
            .as_ref()
            .is_some_and(|context| context["retained_output_log"] == true)
        {
            source_reference["output_log"] = true.into();
            if let Some(item) = message
                .application_context
                .as_ref()
                .and_then(|context| context["retained_output_log_item"].as_str())
            {
                source_reference["item_id"] = item.into();
            }
        }
        value["saved_source"] = serde_json::json!({"reference": source_reference, "read_tool":"threads_tools_result_read"});
    }
    message.content =
        serde_json::to_string(&value).map_err(|e| ChatTurnError::Blocked(e.to_string()))?;
    let retained_output_log = message
        .application_context
        .as_ref()
        .is_some_and(|context| context["retained_output_log"] == true);
    let retained_output_log_item = message
        .application_context
        .as_ref()
        .and_then(|context| context.get("retained_output_log_item"))
        .cloned();
    message.application_context = Some(serde_json::json!({"kind":"shell_output","version":1}));
    if retained_output_log {
        message.application_context.as_mut().unwrap()["retained_output_log"] = true.into();
        if let Some(item) = retained_output_log_item {
            message.application_context.as_mut().unwrap()["retained_output_log_item"] = item;
        }
    }
    bounded_shell_result_message(&message, Some(policy), pioneer_compaction::RESULT_TOKENS)
}

async fn persist_retained_tool_result(
    event_tx: &AgentEventHub,
    thread_id: &str,
    turn_id: &str,
    result: &ExecutedToolResult,
) -> Result<(), ChatTurnError> {
    let mut observation = pioneer_observability::tool_call::Measurement::start(
        pioneer_observability::tool_call::Phase::RetainedResult,
        &result.tool_correlation,
    );
    let retained = observation
        .correlation()
        .scope(async {
            if result.message.role != pioneer_provider::Role::Tool
                || result.message.tool_call_id.as_deref() != Some(result.provider_call_id.as_str())
                || result.message.name.as_deref() != Some(result.tool_name.as_str())
            {
                return Err(ChatTurnError::Terminal(format!(
                    "provider result envelope mismatch for Turn item `{}`",
                    result.item_id
                )));
            }
            let payload =
                serde_json::to_value(result.full_message.as_ref().unwrap_or(&result.message))
                    .map_err(|error| {
                        ChatTurnError::Terminal(format!(
                            "failed to serialize exact provider tool result: {error}"
                        ))
                    })?;
            let output_policy_snapshot = result
                .retained_llm_context
                .as_ref()
                .map(|(_, snapshot)| snapshot.clone())
                .or_else(|| result.shell_model_projection.clone())
                .unwrap_or_else(|| {
                    pioneer_protocol::ToolOutputPolicySnapshot::for_tool_name(&result.tool_name)
                });
            event_tx
                .publish_durable_and_wait(AgentDurableEvent::TurnLlmContextAppended {
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    item_id: result.item_id.clone(),
                    attempt_id: None,
                    sequence: 0,
                    source: "tool_result_v2".to_owned(),
                    tool_name: result.tool_name.clone(),
                    payload: pioneer_protocol::ToolResultView::Json {
                        value: payload,
                        truncated: false,
                    },
                    output_policy_snapshot,
                })
                .await
                .map_err(agent_event_error)
        })
        .await;
    observation.finish(if retained.is_ok() {
        pioneer_observability::tool_call::Fact::Committed
    } else {
        pioneer_observability::tool_call::Fact::Failed
    });
    retained
}

/// Select a bounded text view before committing its full source. Store only
/// the selected limit with that source so every restore uses the same projector.
fn select_new_tool_result(
    source: &mut ChatMessage,
    reference: &str,
    limit: u64,
) -> Result<ChatMessage, ChatTurnError> {
    if limit < pioneer_compaction::RESULT_TOKENS
        && source.content_parts.is_empty()
        && source.name.as_deref() != Some(REQUEST_TOOLS_TOOL_NAME)
        && let Some(metadata) = source
            .application_context
            .get_or_insert_with(|| serde_json::json!({}))
            .as_object_mut()
    {
        metadata.insert(MODEL_RESULT_TOKEN_LIMIT.into(), limit.into());
        if let Ok(message) = bounded_tool_result_message(source, reference) {
            return Ok(message);
        }
        // Preserve mandatory framing if the smaller allowance cannot carry it.
        if let Some(metadata) = source
            .application_context
            .as_mut()
            .and_then(JsonValue::as_object_mut)
        {
            metadata.remove(MODEL_RESULT_TOKEN_LIMIT);
        }
    }
    bounded_tool_result_message(source, reference)
}

async fn emit_turn_skills_resolved_event(
    event_tx: &AgentEventHub,
    thread_id: &str,
    turn_id: &str,
    bindings: Vec<pioneer_protocol::TurnSkillBinding>,
    require_gateway_confirmation: bool,
) -> Result<(), ChatTurnError> {
    let event = AgentDurableEvent::TurnSkillsResolved {
        thread_id: thread_id.to_owned(),
        turn_id: turn_id.to_owned(),
        bindings,
    };
    if require_gateway_confirmation {
        event_tx
            .publish_durable_and_wait(event)
            .await
            .map_err(agent_event_error)
    } else {
        emit_durable_event(event_tx, event).await
    }
}

async fn emit_progress_event(
    event_tx: &AgentEventHub,
    event: AgentProgressEvent,
) -> Result<(), ChatTurnError> {
    event_tx.publish_progress(event);
    Ok(())
}

fn protocol_skill_audit_event(
    event: pioneer_skills::SkillAuditEvent,
) -> pioneer_protocol::SkillAuditEvent {
    pioneer_protocol::SkillAuditEvent {
        skill_id: event.skill_id,
        skill_owner: event.skill_owner,
        skill_slug: event.skill_slug,
        source_kind: event.source_kind,
        action: event.action.as_db_value().to_owned(),
        decision: event.decision.as_db_value().to_owned(),
        reason_code: event.reason_code,
        details: event.details,
        created_at_unix: event.created_at_unix,
    }
}

fn normalize_optional_prompt(content: Option<String>) -> Option<String> {
    content.and_then(|content| {
        let trimmed = content.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_owned())
        }
    })
}

fn normalize_mcp_capability_token(value: &str) -> String {
    value.trim().to_ascii_lowercase()
}

fn rejected_capability(
    capability: &TurnCapability,
    reason: TurnCapabilityRejectedReason,
    message: impl Into<String>,
) -> TurnRejectedCapability {
    TurnRejectedCapability {
        id: capability.id.clone(),
        label: capability.label.clone(),
        kind: capability.kind.clone(),
        reason,
        message: message.into(),
    }
}

fn resolve_turn_capability_input(
    input: TurnCapabilityResolutionInput<'_>,
) -> TurnCapabilityResolutionOutput {
    let mut normalized = TurnCapabilityResolutionOutput::default();
    let mut seen = HashSet::<String>::new();

    for capability in input.capabilities {
        if capability.id.trim().is_empty() {
            normalized.rejected.push(rejected_capability(
                capability,
                TurnCapabilityRejectedReason::InvalidInput,
                "Capability is missing an id.",
            ));
            continue;
        }

        let canonical_key = match &capability.kind {
            TurnCapabilityKind::Skill {
                skill_id,
                pack_id: None,
            } => {
                let expected_id = format!("skill:{skill_id}");
                if capability.id != expected_id {
                    normalized.rejected.push(rejected_capability(
                        capability,
                        TurnCapabilityRejectedReason::InvalidInput,
                        format!("Skill capability must use exact ID `{expected_id}`."),
                    ));
                    continue;
                }
                expected_id
            }
            TurnCapabilityKind::Skill {
                pack_id: Some(_), ..
            }
            | TurnCapabilityKind::SkillPack { .. }
            | TurnCapabilityKind::Plugin { .. }
            | TurnCapabilityKind::App { .. } => {
                normalized.rejected.push(rejected_capability(
                    capability,
                    TurnCapabilityRejectedReason::InvalidInput,
                    "Skill pack metadata reached the agent runtime boundary.",
                ));
                continue;
            }
            TurnCapabilityKind::McpServer { name, scope_kind } => {
                let name = name.trim();
                if name.is_empty() {
                    normalized.rejected.push(rejected_capability(
                        capability,
                        TurnCapabilityRejectedReason::InvalidInput,
                        "MCP server capability is missing a server name.",
                    ));
                    continue;
                }
                format!(
                    "mcp_server:{}:{}",
                    scope_kind.as_str(),
                    normalize_mcp_capability_token(name)
                )
            }
            TurnCapabilityKind::McpTool {
                server_name,
                raw_tool_name,
                scope_kind,
            } => {
                let server_name = server_name.trim();
                let raw_tool_name = raw_tool_name.trim();
                if server_name.is_empty() || raw_tool_name.is_empty() {
                    normalized.rejected.push(rejected_capability(
                        capability,
                        TurnCapabilityRejectedReason::InvalidInput,
                        "MCP tool capability is missing a server name or tool name.",
                    ));
                    continue;
                }
                format!(
                    "mcp_tool:{}:{}:{}",
                    scope_kind.as_str(),
                    normalize_mcp_capability_token(server_name),
                    normalize_mcp_capability_token(raw_tool_name)
                )
            }
        };

        if !seen.insert(canonical_key) {
            normalized.rejected.push(rejected_capability(
                capability,
                TurnCapabilityRejectedReason::Duplicate,
                "Capability was selected more than once.",
            ));
            continue;
        }

        match &capability.kind {
            TurnCapabilityKind::Skill {
                skill_id,
                pack_id: None,
            } => {
                normalized.skill_refs.push(SkillExplicitRef {
                    skill_id: skill_id.clone(),
                    label: capability.label.clone(),
                });
            }
            TurnCapabilityKind::Skill {
                pack_id: Some(_), ..
            }
            | TurnCapabilityKind::SkillPack { .. }
            | TurnCapabilityKind::Plugin { .. }
            | TurnCapabilityKind::App { .. } => {
                unreachable!("pack metadata was rejected before runtime normalization")
            }
            TurnCapabilityKind::McpServer { name, scope_kind } => {
                normalized.mcp_server_refs.push(AgentMcpServerRef {
                    capability_id: capability.id.clone(),
                    label: capability.label.clone(),
                    name: name.trim().to_owned(),
                    scope_kind: *scope_kind,
                });
            }
            TurnCapabilityKind::McpTool {
                server_name,
                raw_tool_name,
                scope_kind,
            } => {
                normalized.mcp_tool_refs.push(AgentMcpToolRef {
                    capability_id: capability.id.clone(),
                    label: capability.label.clone(),
                    server_name: server_name.trim().to_owned(),
                    raw_tool_name: raw_tool_name.trim().to_owned(),
                    scope_kind: *scope_kind,
                });
            }
        }
    }

    normalized
}

fn normalize_turn_capabilities(capabilities: &[TurnCapability]) -> TurnCapabilityResolutionOutput {
    resolve_turn_capability_input(TurnCapabilityResolutionInput { capabilities })
}

fn skill_capability_kind(reference: &SkillExplicitRef) -> TurnCapabilityKind {
    TurnCapabilityKind::Skill {
        skill_id: reference.skill_id.clone(),
        pack_id: None,
    }
}

fn accepted_skill_capability(reference: &SkillExplicitRef) -> TurnAcceptedCapability {
    TurnAcceptedCapability {
        id: reference.capability_id(),
        label: reference.label.clone(),
        kind: skill_capability_kind(reference),
        reason: TurnCapabilityAcceptedReason::ExplicitComposerCapability,
    }
}

fn rejected_skill_capability(
    reference: &SkillExplicitRef,
    reason: TurnCapabilityRejectedReason,
    message: impl Into<String>,
) -> TurnRejectedCapability {
    TurnRejectedCapability {
        id: reference.capability_id(),
        label: reference.label.clone(),
        kind: skill_capability_kind(reference),
        reason,
        message: message.into(),
    }
}

fn skill_ref_matches_resolved_skill(reference: &SkillExplicitRef, skill: &ResolvedSkill) -> bool {
    reference.skill_id == skill.skill_id
}

fn skill_ref_matches_excluded_skill(reference: &SkillExplicitRef, skill: &ExcludedSkill) -> bool {
    reference.skill_id == skill.skill_id
}

fn skill_rejection_reason(reason: &SkillExcludedReason) -> TurnCapabilityRejectedReason {
    match reason {
        SkillExcludedReason::Unavailable => TurnCapabilityRejectedReason::Unavailable,
        SkillExcludedReason::NotFound => TurnCapabilityRejectedReason::NotFound,
        SkillExcludedReason::DisabledByPolicy => TurnCapabilityRejectedReason::DisabledByPolicy,
        SkillExcludedReason::DependencyMissing => TurnCapabilityRejectedReason::DependencyMissing,
        SkillExcludedReason::ValidationRejected | SkillExcludedReason::InvalidMetadata => {
            TurnCapabilityRejectedReason::ValidationRejected
        }
        SkillExcludedReason::TrustBlocked | SkillExcludedReason::SecurityBlocked => {
            TurnCapabilityRejectedReason::SecurityBlocked
        }
        SkillExcludedReason::DisabledModelInvocation => TurnCapabilityRejectedReason::Unavailable,
        SkillExcludedReason::NotMatched => TurnCapabilityRejectedReason::NotFound,
    }
}

fn skill_rejection_message(reference: &SkillExplicitRef, reason: &SkillExcludedReason) -> String {
    let label = reference
        .label
        .as_deref()
        .filter(|label| !label.trim().is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| reference.skill_id.to_string());
    match reason {
        SkillExcludedReason::Unavailable => format!("Skill `{label}` is unavailable."),
        SkillExcludedReason::NotFound => format!("Skill `{label}` was not found."),
        SkillExcludedReason::DisabledByPolicy => {
            format!("Skill `{label}` is disabled by workspace policy.")
        }
        SkillExcludedReason::DependencyMissing => {
            format!("Skill `{label}` is missing required dependencies.")
        }
        SkillExcludedReason::ValidationRejected
        | SkillExcludedReason::InvalidMetadata
        | SkillExcludedReason::TrustBlocked
        | SkillExcludedReason::SecurityBlocked => {
            format!("Skill `{label}` did not pass validation.")
        }
        SkillExcludedReason::DisabledModelInvocation => {
            format!("Skill `{label}` is not available for model invocation.")
        }
        SkillExcludedReason::NotMatched => format!("Skill `{label}` is not available."),
    }
}

fn resolve_skill_capability_summary(
    explicit_refs: &[SkillExplicitRef],
    resolution: &skills::TurnSkillResolution,
) -> TurnCapabilityResolutionSummary {
    let mut summary = TurnCapabilityResolutionSummary::default();

    for reference in explicit_refs {
        if resolution.result.active.iter().any(|skill| {
            matches!(skill.reason, SkillResolvedReason::ExplicitCapability)
                && skill_ref_matches_resolved_skill(reference, skill)
        }) {
            summary.accepted.push(accepted_skill_capability(reference));
            continue;
        }

        if let Some(excluded) = resolution
            .result
            .excluded
            .iter()
            .find(|skill| skill_ref_matches_excluded_skill(reference, skill))
        {
            summary.rejected.push(rejected_skill_capability(
                reference,
                skill_rejection_reason(&excluded.reason),
                skill_rejection_message(reference, &excluded.reason),
            ));
            continue;
        }

        let label = reference
            .label
            .as_deref()
            .filter(|label| !label.trim().is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| reference.skill_id.to_string());
        summary.rejected.push(rejected_skill_capability(
            reference,
            TurnCapabilityRejectedReason::NotFound,
            format!("Skill `{label}` is not installed or not available in this workspace."),
        ));
    }

    summary
}

fn unsupported_mcp_capability_summary(
    server_refs: &[AgentMcpServerRef],
    tool_refs: &[AgentMcpToolRef],
) -> TurnCapabilityResolutionSummary {
    let mut summary = TurnCapabilityResolutionSummary::default();
    for reference in server_refs {
        summary.rejected.push(TurnRejectedCapability {
            id: reference.capability_id.clone(),
            label: reference.label.clone(),
            kind: TurnCapabilityKind::McpServer {
                name: reference.name.clone(),
                scope_kind: reference.scope_kind,
            },
            reason: TurnCapabilityRejectedReason::ProviderUnsupported,
            message: "MCP capabilities require a tool-calling model.".to_owned(),
        });
    }
    for reference in tool_refs {
        summary.rejected.push(TurnRejectedCapability {
            id: reference.capability_id.clone(),
            label: reference.label.clone(),
            kind: TurnCapabilityKind::McpTool {
                server_name: reference.server_name.clone(),
                raw_tool_name: reference.raw_tool_name.clone(),
                scope_kind: reference.scope_kind,
            },
            reason: TurnCapabilityRejectedReason::ProviderUnsupported,
            message: "MCP capabilities require a tool-calling model.".to_owned(),
        });
    }
    summary
}

fn unavailable_mcp_provider_summary(
    server_refs: &[AgentMcpServerRef],
    tool_refs: &[AgentMcpToolRef],
) -> TurnCapabilityResolutionSummary {
    let mut summary = TurnCapabilityResolutionSummary::default();
    for reference in server_refs {
        summary.rejected.push(TurnRejectedCapability {
            id: reference.capability_id.clone(),
            label: reference.label.clone(),
            kind: TurnCapabilityKind::McpServer {
                name: reference.name.clone(),
                scope_kind: reference.scope_kind,
            },
            reason: TurnCapabilityRejectedReason::Unavailable,
            message: "MCP resolution is unavailable for this turn.".to_owned(),
        });
    }
    for reference in tool_refs {
        summary.rejected.push(TurnRejectedCapability {
            id: reference.capability_id.clone(),
            label: reference.label.clone(),
            kind: TurnCapabilityKind::McpTool {
                server_name: reference.server_name.clone(),
                raw_tool_name: reference.raw_tool_name.clone(),
                scope_kind: reference.scope_kind,
            },
            reason: TurnCapabilityRejectedReason::Unavailable,
            message: "MCP resolution is unavailable for this turn.".to_owned(),
        });
    }
    summary
}

fn capability_display_label(rejected: &TurnRejectedCapability) -> String {
    if let Some(label) = rejected.label.as_deref()
        && !label.trim().is_empty()
    {
        return label.to_owned();
    }

    match &rejected.kind {
        TurnCapabilityKind::Skill { skill_id, .. } => skill_id.to_string(),
        TurnCapabilityKind::SkillPack { pack_id } => pack_id.to_string(),
        TurnCapabilityKind::Plugin { plugin_id, .. }
        | TurnCapabilityKind::App {
            app_id: plugin_id, ..
        } => plugin_id.clone(),
        TurnCapabilityKind::McpServer { name, .. } => name.clone(),
        TurnCapabilityKind::McpTool {
            server_name,
            raw_tool_name,
            ..
        } => format!("{server_name}/{raw_tool_name}"),
    }
}

fn capability_rejection_warning_message(rejected: &[TurnRejectedCapability]) -> String {
    match rejected {
        [] => String::new(),
        [single] => format!(
            "Capability `{}` was not attached: {}",
            capability_display_label(single),
            single.message
        ),
        many => {
            let details = many
                .iter()
                .take(3)
                .map(|item| format!("{}: {}", capability_display_label(item), item.message))
                .collect::<Vec<_>>()
                .join("; ");
            if many.len() > 3 {
                format!(
                    "{} selected capabilities were not attached: {}; and {} more.",
                    many.len(),
                    details,
                    many.len().saturating_sub(3)
                )
            } else {
                format!(
                    "{} selected capabilities were not attached: {}.",
                    many.len(),
                    details
                )
            }
        }
    }
}

fn capability_manifest_diagnostics(
    rejected: &[TurnRejectedCapability],
) -> Vec<PromptManifestDiagnostic> {
    rejected
        .iter()
        .map(|capability| PromptManifestDiagnostic {
            code: PromptManifestDiagnosticCode::CapabilityRejected,
            message: format!(
                "Capability `{}` was rejected: {}",
                capability_display_label(capability),
                capability.message
            ),
            file: None,
            section_id: None,
            hook_source: None,
        })
        .collect()
}

async fn emit_capability_resolution_events(
    event_tx: &AgentEventHub,
    workspace_id: &str,
    thread_id: &str,
    turn_id: &str,
    accepted: &[TurnAcceptedCapability],
    rejected: &[TurnRejectedCapability],
    mcp_bindings: &[pioneer_protocol::McpTurnBindingSummary],
) -> Result<(), ChatTurnError> {
    if accepted.is_empty() && rejected.is_empty() && mcp_bindings.is_empty() {
        return Ok(());
    }

    emit_durable_event(
        event_tx,
        AgentDurableEvent::TurnCapabilitiesResolved {
            thread_id: thread_id.to_owned(),
            turn_id: turn_id.to_owned(),
            accepted: accepted.to_vec(),
            rejected: rejected.to_vec(),
            mcp_bindings: mcp_bindings.to_vec(),
        },
    )
    .await?;

    if !rejected.is_empty() {
        emit_durable_event(
            event_tx,
            AgentDurableEvent::ItemCompleted {
                notification: ItemCompletedNotification {
                    workspace_id: workspace_id.to_owned(),
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    item: TurnItem::SystemEvent {
                        id: generate_id(TURN_ITEM_ID_LEN),
                        level: pioneer_protocol::SystemEventLevel::Warning,
                        message: capability_rejection_warning_message(rejected),
                        code: Some("capability.rejected".to_owned()),
                        details: Some(json!({ "rejected": rejected })),
                    },
                },
            },
        )
        .await?;
    }

    Ok(())
}

async fn emit_mcp_resolution_diagnostics(
    event_tx: &AgentEventHub,
    workspace_id: &str,
    thread_id: &str,
    turn_id: &str,
    diagnostics: &[AgentMcpResolutionDiagnostic],
) -> Result<(), ChatTurnError> {
    for diagnostic in diagnostics {
        emit_durable_event(
            event_tx,
            AgentDurableEvent::ItemCompleted {
                notification: ItemCompletedNotification {
                    workspace_id: workspace_id.to_owned(),
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    item: TurnItem::SystemEvent {
                        id: generate_id(TURN_ITEM_ID_LEN),
                        level: pioneer_protocol::SystemEventLevel::Warning,
                        message: diagnostic.message.clone(),
                        code: Some(diagnostic.code.clone()),
                        details: None,
                    },
                },
            },
        )
        .await?;
    }
    Ok(())
}

#[derive(Debug, Clone, Default)]
struct PromptSectionsForCompile {
    runtime_sections: Vec<PromptRuntimeSectionInput>,
}

fn prompt_sections_for_compile_from_hook_sections(
    section_set: &EffectiveTurnPromptSectionSet,
) -> Result<PromptSectionsForCompile, ChatTurnError> {
    let mut compiled_sections = PromptSectionsForCompile {
        runtime_sections: Vec::new(),
    };

    if section_set.is_empty() {
        return Ok(compiled_sections);
    }
    let sections = section_set.clone_hook_prompt_section_set();

    for entry in sections.entries() {
        compiled_sections
            .runtime_sections
            .push(PromptRuntimeSectionInput {
                id: prompt_runtime_section_id_from_hook_section(entry.section_id.as_str())?,
                title: entry.title.as_ref().map(|title| title.as_str().to_owned()),
                content: entry.content.as_str().to_owned(),
                max_chars: None,
                truncated: entry.truncated,
            });
    }

    Ok(compiled_sections)
}

fn prompt_runtime_section_id_from_hook_section(
    section_id: &str,
) -> Result<PromptRuntimeSectionId, ChatTurnError> {
    if let Some(id) = PromptRuntimeBuiltInSectionId::from_manifest_id(section_id) {
        return Ok(PromptRuntimeSectionId::BuiltIn(id));
    }
    let id = PromptDynamicSectionId::new(section_id).map_err(|error| {
        ChatTurnError::Terminal(format!(
            "failed to convert hook prompt section `{section_id}`: {error}"
        ))
    })?;
    Ok(PromptRuntimeSectionId::Dynamic(id))
}

fn runtime_sections_with_execution_continuation_context(
    runtime_sections: &[PromptRuntimeSectionInput],
    execution_window_index: u32,
    execution_checkpoint_context: Option<&ExecutionCheckpointContext>,
    prior_visible_assistant_text: Option<&str>,
    initiating_thread_id: Option<&str>,
) -> Vec<PromptRuntimeSectionInput> {
    if execution_window_index <= 1 {
        return runtime_sections.to_vec();
    }
    let Some(context) = execution_checkpoint_context else {
        return runtime_sections.to_vec();
    };

    let mut sections = runtime_sections.to_vec();
    if sections.iter().any(|section| {
        matches!(
            &section.id,
            PromptRuntimeSectionId::BuiltIn(PromptRuntimeBuiltInSectionId::ExecutionContinuation)
        )
    }) {
        return sections;
    }

    let facts_input = ExecutionContinuationRuntimeFactsInput {
        checkpoint: &context.payload,
        initiating_thread_id,
        prior_visible_assistant_text,
    };
    let continuation_section = execution_continuation_section_with_runtime_facts(&facts_input);
    sections.push(PromptRuntimeSectionInput {
        id: PromptRuntimeSectionId::BuiltIn(PromptRuntimeBuiltInSectionId::ExecutionContinuation),
        title: Some(continuation_section.title),
        content: continuation_section.content,
        max_chars: None,
        truncated: false,
    });
    sections
}

fn runtime_sections_with_artifact_reference_policy(
    runtime_sections: Vec<PromptRuntimeSectionInput>,
    include_policy: bool,
) -> Result<Vec<PromptRuntimeSectionInput>, ChatTurnError> {
    if runtime_sections.iter().any(|section| {
        matches!(
            &section.id,
            PromptRuntimeSectionId::Dynamic(id) if id.as_str() == "artifact_references"
        )
    }) {
        return Ok(runtime_sections);
    }
    if !include_policy {
        return Ok(runtime_sections);
    }

    let mut sections = runtime_sections;
    sections.push(PromptRuntimeSectionInput {
        id: PromptRuntimeSectionId::Dynamic(
            PromptDynamicSectionId::new("artifact_references").map_err(|error| {
                ChatTurnError::Terminal(format!(
                    "failed to create artifact reference prompt section id: {error}"
                ))
            })?,
        ),
        title: Some("Artifact References".to_owned()),
        content: render_artifact_reference_policy_prompt(),
        max_chars: None,
        truncated: false,
    });
    Ok(sections)
}

fn native_file_tool_blocked_names(capability: &NativeFileToolCapability) -> Vec<(String, String)> {
    let mut blocked = Vec::new();
    if !capability.read_file {
        blocked.push((
            "read_file".to_owned(),
            capability
                .reason
                .clone()
                .unwrap_or_else(|| "native provider does not project read_file".to_owned()),
        ));
    }
    if !capability.apply_patch {
        blocked.push((
            "apply_patch".to_owned(),
            capability
                .reason
                .clone()
                .unwrap_or_else(|| "native provider does not project apply_patch".to_owned()),
        ));
    }
    blocked
}

fn append_native_filesystem_capability_section(
    runtime_sections: Vec<PromptRuntimeSectionInput>,
    capability: &NativeFileToolCapability,
    _execution_security_snapshot: Option<&TurnExecutionSecuritySnapshot>,
) -> Result<Vec<PromptRuntimeSectionInput>, ChatTurnError> {
    let id =
        PromptDynamicSectionId::new(FILESYSTEM_CAPABILITY_RUNTIME_SECTION_ID).map_err(|error| {
            ChatTurnError::Terminal(format!(
                "failed to create native filesystem capability prompt section: {error}"
            ))
        })?;
    let apply_patch_input = match capability.patch_shape {
        NativePatchWireShape::Freeform => {
            "Call `apply_patch` with the complete patch document as raw text; do not wrap it in JSON."
        }
        NativePatchWireShape::JsonFunction => {
            "Call `apply_patch` with exactly one JSON field named `patch`; its string value is the complete patch document. Do not add other fields or nest another JSON object inside `patch`."
        }
        NativePatchWireShape::Unavailable => "",
    };
    let content = format!(
        "When filesystem tools are available, use `read_file`, `list_dir`, `grep_files`, and `apply_patch` for their respective operations. Use `apply_patch` as the general UTF-8 text editor and follow its complete syntax and examples exactly. {apply_patch_input} Resolve relative paths from the cwd in the current turn context. Filesystem roots in that context describe scope; the runtime enforces authorization for every operation. Read unfamiliar files before updating them. If a call fails, follow the returned error and next action instead of repeating the same call or switching to shell editing. If filesystem tools are unavailable, do not invent a replacement text editor."
    );
    let mut sections = runtime_sections
        .into_iter()
        .filter(|section| section.id.manifest_id() != FILESYSTEM_CAPABILITY_RUNTIME_SECTION_ID)
        .collect::<Vec<_>>();
    sections.push(PromptRuntimeSectionInput {
        id: PromptRuntimeSectionId::Dynamic(id),
        title: Some("Filesystem Operations".to_owned()),
        content,
        max_chars: None,
        truncated: false,
    });
    if capability.is_supported() {
        return Ok(sections);
    }
    let availability = format!(
        "Provider filesystem projection: `read_file` and `apply_patch` are not available ({reason}).",
        reason = capability
            .reason
            .as_deref()
            .unwrap_or("the selected model connection does not support them")
    );
    // Native callers build this set from fresh hook contributions on each
    // compile. Merge with any existing capability facts, preserving their
    // provenance/channel and budget; never put the current inventory in rules.
    if let Some(section) = sections.iter_mut().find(|section| {
        matches!(
            section.id,
            PromptRuntimeSectionId::BuiltIn(PromptRuntimeBuiltInSectionId::SelectedCapabilities)
        )
    }) {
        section.content.push('\n');
        section.content.push_str(&availability);
    } else {
        sections.push(PromptRuntimeSectionInput {
            id: PromptRuntimeSectionId::BuiltIn(
                PromptRuntimeBuiltInSectionId::SelectedCapabilities,
            ),
            title: None,
            content: availability,
            max_chars: None,
            truncated: false,
        });
    }
    Ok(sections)
}

#[allow(clippy::too_many_arguments)]
fn native_turn_context(
    now: &chrono::DateTime<Local>,
    model: &str,
    provider: &str,
    workspace_id: &str,
    thread_id: &str,
    turn_id: &str,
    hook_runtime_context: &AgentTurnHookRuntimeContext,
    security: &TurnExecutionSecuritySnapshot,
    permission_profile: &TurnPermissionProfileSnapshot,
    capabilities: &[TurnCapability],
) -> String {
    format!(
        "## Execution\n\nDate: {} ({})\nRuntime: API\nModel: {}\nProvider: {}\n\n## Environment\n\nCwd: {}\nFilesystem scope: {}\nPermission mode: {:?}\n{}\n\n## Conversation\n\nWorkspace: {}\nThread: {}\nInitiating thread: {}\nTurn: {}\nActor: {}\n\n## Skills\n\nExplicit selection: {}",
        now.format("%Y-%m-%d"),
        now.format("%:z"),
        model,
        provider,
        security.sandbox.cwd,
        native_filesystem_scope(Some(security)),
        permission_profile.mode,
        native_approval_description(&security.approval),
        workspace_id,
        thread_id,
        hook_runtime_context
            .conversation_thread_id
            .as_deref()
            .unwrap_or(thread_id),
        turn_id,
        hook_runtime_context
            .actor_id
            .as_deref()
            .unwrap_or("unavailable"),
        serde_json::to_string(
            &normalize_turn_capabilities(capabilities)
                .skill_refs
                .iter()
                .map(|reference| serde_json::json!({
                                    "reference": reference.capability_id(), "label": reference.label
                }))
                .collect::<Vec<_>>()
        )
        .expect("explicit skill references serialize")
    )
}

fn native_approval_description(
    policy: &pioneer_protocol::TurnApprovalScopePolicySnapshot,
) -> String {
    let scopes = [
        (policy.allow_once, "once"),
        (policy.allow_for_turn, "turn"),
        (policy.allow_for_session, "session"),
        (policy.allow_always, "always"),
    ]
    .into_iter()
    .filter_map(|(enabled, label)| enabled.then_some(label))
    .collect::<Vec<_>>();
    if scopes.is_empty() && !policy.request_permissions {
        return "Approval prompts: unavailable".to_owned();
    }
    format!(
        "Approval prompts: {}\nAdditional permissions requests: {}",
        if scopes.is_empty() {
            "no action approval scopes".to_owned()
        } else {
            format!("available (scopes: {})", scopes.join(", "))
        },
        if policy.request_permissions {
            "available"
        } else {
            "unavailable"
        }
    )
}

fn native_filesystem_scope(snapshot: Option<&TurnExecutionSecuritySnapshot>) -> String {
    let Some(snapshot) = snapshot else {
        return "The trusted turn filesystem scope is unavailable; do not attempt filesystem operations.".to_owned();
    };
    let cwd = snapshot.sandbox.cwd.as_str();
    if snapshot.sandbox.filesystem.kind == pioneer_protocol::TurnFilesystemSandboxKind::Unrestricted
    {
        return "unrestricted".to_owned();
    }

    let writable = FilePolicyChecker::allowed_roots(snapshot, FilePolicyOperation::Write)
        .into_iter()
        .map(|path| path.to_string_lossy().into_owned())
        .collect::<BTreeSet<_>>();
    let readable = FilePolicyChecker::allowed_roots(snapshot, FilePolicyOperation::Read)
        .into_iter()
        .map(|path| path.to_string_lossy().into_owned())
        .collect::<BTreeSet<_>>();
    let read_only = readable.difference(&writable).cloned().collect::<Vec<_>>();
    let writable = writable.into_iter().collect::<Vec<_>>();
    format!(
        "The current working directory is `{cwd}`; relative paths resolve from it. Writable roots: {}. Additional read-only roots: {}. Absolute paths are accepted only under a root authorized for that operation.",
        display_prompt_roots(writable.as_slice()),
        display_prompt_roots(read_only.as_slice()),
    )
}

fn display_prompt_roots(roots: &[String]) -> String {
    if roots.is_empty() {
        "none".to_owned()
    } else {
        roots
            .iter()
            .map(|root| format!("`{root}`"))
            .collect::<Vec<_>>()
            .join(", ")
    }
}

fn native_provider_tool_definition(
    spec: pioneer_tools::ToolSpec,
    capability: &NativeFileToolCapability,
) -> ToolDefinition {
    if spec.name != "apply_patch" {
        return ToolDefinition {
            name: spec.name,
            description: spec.description,
            parameters: spec.parameters,
        };
    }
    let input_instruction = match capability.patch_shape {
        NativePatchWireShape::Freeform => {
            "Pass the complete patch document directly as raw text without a JSON wrapper."
        }
        NativePatchWireShape::JsonFunction => {
            "Pass exactly one JSON field named `patch`, containing the complete patch document as a string."
        }
        NativePatchWireShape::Unavailable => {
            "This tool has no supported input format for the selected model connection."
        }
    };
    ToolDefinition {
        name: spec.name,
        description: format!("{} {input_instruction}", spec.description),
        parameters: pioneer_provider::apply_patch_tool_schema(capability.patch_shape),
    }
}

fn history_or_prompt_context_has_artifact_refs(
    history: &[ChatMessage],
    effective_prompt_context_set: &EffectiveTurnPromptContextSet,
) -> bool {
    history.iter().any(|message| {
        prompt_text_has_inline_artifact_refs(message.content.as_str())
            || message
                .content_parts
                .iter()
                .filter_map(|part| part.text_value())
                .any(prompt_text_has_inline_artifact_refs)
    }) || effective_prompt_context_set
        .clone_hook_prompt_context_set()
        .entries()
        .any(|entry| prompt_text_has_inline_artifact_refs(entry.content.as_str()))
}

fn prompt_text_has_inline_artifact_refs(text: &str) -> bool {
    text.contains("Available artifacts from this user message:")
        || text.contains("Available artifacts from this assistant message:")
        || text.contains("Available artifacts for thread:")
}

fn render_artifact_reference_policy_prompt() -> String {
    [
        "Some prior messages may include compact artifact references.",
        "Artifact references are metadata only; they do not contain the file, image, or binary content.",
        "If an artifact's content is needed to answer correctly, reveal the artifact tool domain when needed and call artifact_read with the referenced artifactId, and versionId when present.",
        "artifact_read may return text content for readable artifacts or an attachment for binary artifacts such as images, audio, video, PDFs, or other files.",
        "Do not call artifact_read for artifacts that are irrelevant to the current task.",
        "Do not guess unseen artifact content from names, mime types, or surrounding text.",
    ]
    .join("\n")
}

fn prior_visible_assistant_text_for_execution_continuation(
    history: &[ChatMessage],
) -> Option<String> {
    let text = history
        .iter()
        .filter(|message| message.role == pioneer_provider::Role::Assistant)
        .filter_map(|message| {
            let text = message.text_content_lossy();
            (!text.trim().is_empty()).then(|| text.trim().to_owned())
        })
        .collect::<Vec<_>>()
        .join("\n\n");
    normalize_optional_prompt(Some(text))
}

fn hook_tool_names_from_strings(names: &[String]) -> Vec<HookToolName> {
    let mut names = names
        .iter()
        .filter_map(|name| HookToolName::new(name.clone()).ok())
        .collect::<Vec<_>>();
    names.sort();
    names.dedup();
    names
}

fn warn_final_visible_tool_diagnostics(
    thread_id: &str,
    turn_id: &str,
    diagnostics: &[pioneer_tools::ToolVisibilityDiagnostic],
) {
    for diagnostic in diagnostics {
        warn!(
            thread_id,
            turn_id,
            tool_name = diagnostic.tool_name.as_str(),
            source = diagnostic.source.as_str(),
            reason = diagnostic.reason.as_str(),
            code = ?diagnostic.code,
                    "turn final visible tool was clamped"
        );
    }
}

fn native_threads_policy_available(
    skills: &skills::TurnSkillResolution,
    delivered_skills_prompt: Option<&str>,
    available_tool_names: &[String],
    visible_tools: &[String],
    permission_profile: &TurnPermissionProfileSnapshot,
) -> bool {
    let policy = &permission_profile.effective_policy;
    let permitted = |name: &str| {
        !policy
            .denied_tools
            .iter()
            .any(|value| value.trim().eq_ignore_ascii_case(name))
            && (!(policy.allowed_tools_restricted || !policy.allowed_tools.is_empty())
                || policy
                    .allowed_tools
                    .iter()
                    .any(|value| value.trim().eq_ignore_ascii_case(name)))
    };
    let visible = |name: &str| visible_tools.iter().any(|value| value == name) && permitted(name);
    if !visible("read_skill") {
        return false;
    }
    let has_operations = available_tool_names.iter().any(|name| {
        name != "threads_start_options"
            && pioneer_tools::THREADS_DOMAIN_TOOL_NAMES.contains(&name.as_str())
            && permitted(name)
            && (visible(name) || visible("request_tools"))
    });
    has_operations
        && skills.result.active.iter().any(|skill| {
            matches!(
                skill.definition.identity.source_kind,
                pioneer_skills::SkillSourceKind::System
            ) && skill.definition.identity.owner.as_deref() == Some("pioneer")
                && skill.definition.identity.slug == "threads"
                && skill.definition.is_available()
                && skill.definition.policy_hints.catalog_hidden
                && skills
                    .runtime_plan
                    .read_skill_index
                    .contains_key(&format!("skill:{}", skill.skill_id))
                && delivered_skills_prompt.is_some_and(|prompt| {
                    prompt
                        .split_once("[Internal Skill References]\n")
                        .is_some_and(|(_, references)| {
                            references.lines().any(|line| {
                                line == format!("- pioneer/threads: `skill:{}`", skill.skill_id)
                            })
                        })
                })
        })
}

fn compile_agent_instruction_delivery_plan_with_prompt_root(
    prompt_root: &std::path::Path,
    skills_prompt: Option<String>,
    _retry_instruction: Option<String>,
    runtime_sections: &[PromptRuntimeSectionInput],
    permission_profile: &TurnPermissionProfileSnapshot,
    _include_task_orchestration_policy: bool,
    _include_threads_policy: bool,
    _include_html_policy: bool,
    include_request_tools_catalog: bool,
    computer_use_available: bool,
    continue_generation_hint: bool,
    _initiating_thread_id: Option<&str>,
    thread_id: &str,
    turn_id: &str,
) -> Result<CompiledInstructionDeliveryPlan, ChatTurnError> {
    let runtime_sections =
        runtime_sections_with_current_permissions(runtime_sections, permission_profile);
    let runtime_sections = runtime_sections_with_request_tools_catalog(
        runtime_sections.as_slice(),
        include_request_tools_catalog,
        computer_use_available,
    );

    let bundle = compile_prompt(PromptCompileInput {
        workspace_root: prompt_root.to_path_buf(),
        profile: PromptProfile::AssistantFull,
        retry_instruction: None,
        include_tool_recovery_policy: true,
        include_task_orchestration_policy: true,
        include_threads_policy: true,
        include_html_policy: true,
        skills_prompt,
        continue_generation_hint,
        runtime_sections,
        dynamic_sections: Vec::new(),
        dynamic_context: None,
        extra_system: None,
        limits: PromptLimits::default(),
    })
    .map_err(|error| ChatTurnError::Terminal(format!("failed to compile prompt: {error:#}")))?;

    if !bundle.diagnostics.is_empty() {
        warn!(
            thread_id,
            turn_id,
            diagnostics = bundle.diagnostics.len(),
            "prompt compiler emitted diagnostics"
        );
    }

    compile_instruction_delivery_plan(bundle).map_err(|error| {
        ChatTurnError::Terminal(format!(
            "failed to compile native instruction delivery plan: {error:#}"
        ))
    })
}

fn runtime_sections_with_current_permissions(
    runtime_sections: &[PromptRuntimeSectionInput],
    permission_profile: &TurnPermissionProfileSnapshot,
) -> Vec<PromptRuntimeSectionInput> {
    let Some(content) = current_permission_guidance(permission_profile) else {
        return runtime_sections.to_vec();
    };

    let mut sections = runtime_sections.to_vec();
    sections.push(PromptRuntimeSectionInput {
        id: PromptRuntimeSectionId::BuiltIn(PromptRuntimeBuiltInSectionId::CurrentPermissions),
        title: None,
        content,
        max_chars: Some(1_500),
        truncated: false,
    });
    sections
}

fn compiled_prompt_payload_from_delivery_plan(
    plan: &CompiledInstructionDeliveryPlan,
) -> CompiledPromptPayload {
    let bundle = &plan.bundle;
    use sha2::{Digest, Sha256};
    let sections=bundle.sections.iter().enumerate().take(64).map(|(ordinal,section)| {
        let category=match section.id {
            pioneer_promt::PromptSectionId::AgentsMd=>"instruction_files",
            pioneer_promt::PromptSectionId::SelectedSkills|pioneer_promt::PromptSectionId::SkillsRuntimePrompt=>"skills",
            pioneer_promt::PromptSectionId::MemoryRecall=>"memory_recall",
            pioneer_promt::PromptSectionId::ThreadContext=>"thread_context",
            pioneer_promt::PromptSectionId::Dynamic(_)=>"unclassified",
            _=>"base_system",
        };
        let id=section.id.manifest_id();
        let rendered=section.as_rendered_text();
        let version=hex::encode(Sha256::digest(rendered.as_bytes()));
        serde_json::json!({"source_id":id,"source_version":version,
            "ordinal":ordinal,"category":category,"rendered_bytes":rendered.len(),"characters":rendered.chars().count(),
            "estimated_text_tokens":pioneer_compaction::text_tokens(&rendered),"estimator_version":"pioneer_utf16_heuristic_v1",
            "source_occurrences":section.sources.iter().take(16).map(|source|serde_json::json!({
                "source_id_fingerprint":hex::encode(Sha256::digest(source.as_bytes())),
                "source_version_fingerprint":version,"version_scope":"rendered_section_aggregate",
                "compiler_source":bundle.source_manifest.iter().find(|entry|entry.path==*source).map(|entry|serde_json::json!({"status":entry.status,"characters":entry.chars})),
                "source_reconstruction":"existing_source_policy_not_archived_here"})).collect::<Vec<_>>(),
            "omitted_source_occurrences":section.sources.len().saturating_sub(16),
            "included_in_provider_instructions":plan.provider_instructions.section_ids.contains(&id),
            "footprint_inclusion":if plan.provider_instructions.section_ids.contains(&id){"provider_instruction_occurrence"}else{"nonadditive_bundle_reference"},
            "footprint_basis":if plan.provider_instructions.section_ids.contains(&id){"actual_provider_instruction_delivery"}else{"turn_context_delivery_is_measured_in_message_occurrences_not_current_bundle"},
            "delivery_policy":plan.sections.iter().find(|s|s.section_id==id),"source_reconstruction":"not_duplicated_in_manifest"})
    }).collect::<Vec<_>>();
    CompiledPromptPayload {
        observation_manifest: Some(
            serde_json::json!({"version":1,"compiler_version":bundle.compiler_version,
            "sections":sections,"omitted_sections":bundle.sections.len().saturating_sub(64),
            "source_manifest_ref":bundle.fingerprint_full}),
        ),
        stable_system_text: plan.provider_instructions.text.clone(),
        dynamic_system_text: String::new(),
        boundary_marker: bundle.boundary_marker.to_owned(),
        full_system_text: plan.provider_instructions.text.clone(),
    }
}

// This metadata is serde-skipped by CompiledPromptPayload: it cannot change
// replay fingerprints, disclosure order or the actual provider instructions.
fn annotate_request_tool_observation(
    request: &mut ChatRequest,
    router: &pioneer_tools::ToolRouter,
    reason: &str,
) {
    use sha2::{Digest, Sha256};
    let origins=request.tools.iter().flatten().take(64).map(|tool| {
        let configured=router.find_spec(&tool.name);
        let skill=configured.and_then(|spec|spec.spec.permission_metadata.dynamic_skill.as_ref());
        let kind=if skill.is_some(){"skill"}else if configured.is_some_and(|spec|matches!(&spec.payload_binding,pioneer_tools::ToolPayloadBinding::Mcp{..})){"mcp"}else if configured.is_some_and(|spec|matches!(&spec.output_projection,pioneer_tools::ToolOutputProjectionKind::Builtin)){"builtin"}else{"unclassified"};
        let source=skill.map(|s|serde_json::json!({"id_fingerprint":hex::encode(Sha256::digest(s.skill_id.to_string().as_bytes())),"version":s.skill_fingerprint})).or_else(||configured.and_then(|spec|match &spec.payload_binding {
            pioneer_tools::ToolPayloadBinding::Mcp{server_id,catalog_version,snapshot_version,..}=>Some(serde_json::json!({"id_fingerprint":hex::encode(Sha256::digest(server_id.as_bytes())),"version_fingerprint":hex::encode(Sha256::digest(catalog_version.as_bytes())),"snapshot_version":snapshot_version})),_=>None,
        }));
        (tool.name.clone(),serde_json::json!({"kind":kind,"source":source,"disclosure":"actual_selected_definition","plugin_origin":"unobserved"}))
    }).collect::<serde_json::Map<_,_>>();
    if let Some(prompt) = &mut request.compiled_prompt {
        let observation = prompt
            .observation_manifest
            .get_or_insert_with(|| serde_json::json!({}));
        observation["tool_origins"] = origins.into();
        observation["definition_change_reason"] = reason.into();
    }
}

const TURN_INPUT_PROJECTION: &str = "turn_input_projection_v1";
const RUNTIME_CONTEXT: &str = "runtime_context_v1";

async fn persist_terminal_task_observation(
    observation: RenderedTaskObservation,
    event_tx: &AgentEventHub,
    workspace: &str,
    thread: &str,
    turn: &str,
) -> Result<ChatMessage, ChatTurnError> {
    let item = generate_id(TURN_ITEM_ID_LEN);
    let mut message = ChatMessage::user(observation.message);
    thread_pages::persist_replay(
        event_tx,
        thread,
        turn,
        &item,
        &thread_pages::ResultReplay::Task {
            outcomes: observation.outcomes.clone(),
        },
    )
    .await
    .map_err(|error| ChatTurnError::Terminal(error.to_string()))?;
    persist_runtime_message(
        event_tx,
        workspace,
        thread,
        turn,
        &item,
        RUNTIME_CONTEXT,
        &mut message,
    )
    .await?;
    emit_durable_event(
        event_tx,
        AgentDurableEvent::ItemCompleted {
            notification: ItemCompletedNotification {
                workspace_id: workspace.to_owned(),
                thread_id: thread.to_owned(),
                turn_id: turn.to_owned(),
                item: TurnItem::SystemEvent {
                    id: item,
                    level: pioneer_protocol::SystemEventLevel::Info,
                    message: message.content.clone(),
                    code: Some("task.terminal.observed".to_owned()),
                    details: Some(observation.details),
                },
            },
        },
    )
    .await?;
    crate::task_observation::save_observations(&mut message, &observation.outcomes);
    Ok(message)
}

async fn persist_runtime_message(
    event_tx: &AgentEventHub,
    workspace_id: &str,
    thread_id: &str,
    turn_id: &str,
    item_id: &str,
    source: &str,
    message: &mut ChatMessage,
) -> Result<(), ChatTurnError> {
    let original_input_sources = if source == TURN_INPUT_PROJECTION {
        message
            .provenance
            .as_ref()
            .map(|origin| origin.sources.clone())
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    message.provenance = Some(crate::compaction::history::pending_origin(
        workspace_id,
        thread_id,
        turn_id,
        item_id,
        if source == TURN_INPUT_PROJECTION {
            crate::compaction::history::PendingOriginKind::TurnInputProjection
        } else {
            crate::compaction::history::PendingOriginKind::RuntimeContext
        },
        item_id,
    ));
    if let Some(origin) = &mut message.provenance {
        origin.sources.extend(original_input_sources);
    }
    if message.application_context.is_none() {
        message.application_context =
            Some(serde_json::json!({"version":1,"kind":"runtime_context"}));
    }
    if let Some(metadata) = message
        .application_context
        .as_mut()
        .and_then(serde_json::Value::as_object_mut)
    {
        metadata.insert(
            "origin".to_owned(),
            serde_json::to_value(&message.provenance).map_err(|error| {
                ChatTurnError::Terminal(format!("context origin serialization failed: {error}"))
            })?,
        );
    }
    let value = serde_json::to_value(&message).map_err(|error| {
        ChatTurnError::Terminal(format!("failed to serialize runtime context: {error}"))
    })?;
    emit_durable_event(
        event_tx,
        AgentDurableEvent::TurnLlmContextAppended {
            thread_id: thread_id.to_owned(),
            turn_id: turn_id.to_owned(),
            item_id: item_id.to_owned(),
            attempt_id: None,
            sequence: 0,
            source: source.to_owned(),
            tool_name: String::new(),
            payload: pioneer_protocol::ToolResultView::Json {
                value,
                truncated: false,
            },
            output_policy_snapshot: pioneer_protocol::ToolOutputPolicySnapshot::for_tool_name(""),
        },
    )
    .await
}

fn is_turn_input_projection(message: &ChatMessage) -> bool {
    message
        .application_context
        .as_ref()
        .and_then(|value| value.get("kind"))
        .and_then(serde_json::Value::as_str)
        == Some("turn_input")
}

fn prepend_turn_context(message: &mut ChatMessage, context: &str) {
    if !context.trim().is_empty() {
        message.content = format!(
            "<pioneer_turn_context>\n{context}\n</pioneer_turn_context>\n\n{}",
            message.content
        );
    }
}

fn is_system_snapshot(message: &ChatMessage) -> bool {
    message
        .application_context
        .as_ref()
        .and_then(|value| value.get("kind"))
        .and_then(serde_json::Value::as_str)
        == Some("system_snapshot")
}

fn recovered_system_snapshot(
    retained: &[RetainedProviderHistoryMessage],
) -> Result<Option<CompiledPromptPayload>, ChatTurnError> {
    let Some(entry) = retained
        .iter()
        .filter(|entry| is_system_snapshot(&entry.message))
        .max_by_key(|entry| entry.sequence)
    else {
        return Ok(None);
    };
    let value = entry
        .message
        .application_context
        .as_ref()
        .and_then(|metadata| metadata.get("system"))
        .ok_or_else(|| {
            ChatTurnError::Terminal("retained system snapshot is missing its payload".to_owned())
        })?;
    serde_json::from_value(value.clone())
        .map(Some)
        .map_err(|error| {
            ChatTurnError::Terminal(format!("invalid retained system snapshot: {error}"))
        })
}

// A persisted request proposal is an ordering/disclosure hint, not a delivery
// ACK or an authorization grant. Re-resolve every name through current policy.
// Scope to this execution: forks and independent agents must not inherit grants.
fn restored_tool_disclosure_order(
    retained: &[RetainedProviderHistoryMessage],
    workspace: &str,
    thread: &str,
    turn: &str,
) -> Vec<String> {
    retained
        .iter()
        .filter(|entry| is_system_snapshot(&entry.message))
        .max_by_key(|entry| entry.sequence)
        .and_then(|entry| entry.message.application_context.as_ref())
        .filter(|value| {
            value.get("tool_disclosure_scope")
                == Some(&serde_json::json!([workspace, thread, turn]))
        })
        .and_then(|value| value.get("tool_disclosure_order"))
        .and_then(|value| serde_json::from_value(value.clone()).ok())
        .unwrap_or_default()
}

// Only canonical, complete results bound to a request_tools call in this
// execution can extend disclosure. Ordinary history/text never grants tools.
fn restored_request_tools_results(
    retained: &[RetainedProviderHistoryMessage],
    workspace: &str,
    thread: &str,
    turn: &str,
) -> Vec<RequestToolsResult> {
    let owns = |message: &ChatMessage| {
        message.provenance.as_ref().is_some_and(|origin| {
            origin.workspace_id == workspace
                && origin.thread_id == thread
                && origin
                    .context_thread
                    .as_deref()
                    .is_none_or(|owner| owner == thread)
                && !origin.inherited
                && origin.complete
                && !origin.sources.is_empty()
                && origin.sources.iter().all(|source| {
                    source.scope.split_once(':').is_some_and(|(kind, owner)| {
                        owner == turn
                            && matches!(
                                kind,
                                "context"
                                    | "item"
                                    | "pending-assistant"
                                    | "pending-tool"
                                    | "pending-item"
                            )
                    })
                })
        })
    };
    let frontier = retained
        .iter()
        .filter(|entry| is_system_snapshot(&entry.message))
        .max_by_key(|entry| entry.sequence)
        .filter(|entry| {
            entry
                .message
                .application_context
                .as_ref()
                .is_some_and(|value| {
                    value.get("tool_disclosure_scope")
                        == Some(&serde_json::json!([workspace, thread, turn]))
                        && value.get("tool_disclosure_order").is_some_and(|order| {
                            serde_json::from_value::<Vec<String>>(order.clone()).is_ok()
                        })
                })
        })
        .map(|entry| entry.sequence);
    let mut ordered = retained.iter().collect::<Vec<_>>();
    ordered.sort_by_key(|entry| entry.sequence);
    let mut assistant: Option<&ChatMessage> = None;
    let mut seen = BTreeSet::new();
    let mut results = Vec::new();
    for entry in ordered {
        let message = &entry.message;
        if message.role == pioneer_provider::Role::Assistant {
            assistant = owns(message).then_some(message);
            seen.clear();
            continue;
        }
        if message.role != pioneer_provider::Role::Tool {
            assistant = None;
            continue;
        }
        let Some(round) = assistant else {
            continue;
        };
        if frontier.is_some_and(|frontier| entry.sequence <= frontier)
            || !owns(message)
            || message.name.as_deref() != Some(REQUEST_TOOLS_TOOL_NAME)
            || message.provenance.as_ref().map(|origin| &origin.unit_id)
                != round.provenance.as_ref().map(|origin| &origin.unit_id)
        {
            continue;
        }
        let Some(call_id) = message.tool_call_id.as_deref() else {
            continue;
        };
        if !round
            .tool_calls
            .iter()
            .flatten()
            .any(|call| call.id == call_id && call.name == REQUEST_TOOLS_TOOL_NAME)
            || !seen.insert(call_id.to_owned())
        {
            continue;
        }
        // Canonical history contains the full builtin result (not its bounded
        // display). The builtin's complete result shape is emitted only on
        // success. Error/interruption/projection envelopes are not that shape.
        let Ok(value) = serde_json::from_str::<JsonValue>(&message.content) else {
            continue;
        };
        if value.get("error").is_some()
            || value.get("truncated").is_some_and(|value| value != false)
            || value
                .pointer("/partial_output/is_partial")
                .is_some_and(|value| value != false)
            || value
                .pointer("/partial_output/truncated")
                .is_some_and(|value| value != false)
            || value.get("tool_outcome").is_some_and(|outcome| {
                !serde_json::from_value::<ToolOutcome>(outcome.clone()).is_ok_and(|outcome| {
                    outcome.status == pioneer_tools::ToolOutcomeStatus::Ok && !outcome.incomplete
                })
            })
        {
            continue;
        }
        if let Ok(result) = serde_json::from_value::<RequestToolsResult>(value) {
            results.push(result);
        }
    }
    results
}

fn reconcile_tool_disclosure_order(
    order: &mut Vec<String>,
    callable: &[String],
    available: &[String],
) {
    let mut seen = BTreeSet::new();
    order.retain(|name| available.contains(name) && seen.insert(name.clone()));
    for name in callable {
        if available.contains(name) && !order.contains(name) {
            order.push(name.clone());
        }
    }
}

fn schema_fingerprint(schemas: &Option<Vec<ToolDefinition>>) -> Result<String, ChatTurnError> {
    let bytes = serde_json::to_vec(schemas).map_err(|error| {
        ChatTurnError::Terminal(format!("tool snapshot serialization failed: {error}"))
    })?;
    use sha2::{Digest, Sha256};
    Ok(hex::encode(Sha256::digest(bytes)))
}

fn saved_system_matches_schemas(
    retained: &[RetainedProviderHistoryMessage],
    schemas: &Option<Vec<ToolDefinition>>,
) -> Result<bool, ChatTurnError> {
    let expected = schema_fingerprint(schemas)?;
    Ok(retained
        .iter()
        .filter(|entry| is_system_snapshot(&entry.message))
        .max_by_key(|entry| entry.sequence)
        .and_then(|entry| {
            entry
                .message
                .application_context
                .as_ref()?
                .get("schema_fingerprint")?
                .as_str()
        })
        == Some(expected.as_str()))
}

fn confirmed_tool_snapshot<'a>(
    retained: &'a [RetainedProviderHistoryMessage],
    workspace: &str,
    thread: &str,
    turn: &str,
) -> Option<&'a JsonValue> {
    let scope = serde_json::json!([workspace, thread, turn]);
    retained
        .iter()
        .filter(|entry| is_system_snapshot(&entry.message))
        .filter_map(|entry| {
            let metadata = entry.message.application_context.as_ref()?;
            (metadata.get("tool_disclosure_scope") == Some(&scope)
                && metadata["tool_declarations_confirmed"] == true)
                .then_some((entry.sequence, metadata))
        })
        .max_by_key(|(sequence, _)| *sequence)
        .map(|(_, metadata)| metadata)
}

fn restored_sent_tool_declarations(
    retained: &[RetainedProviderHistoryMessage],
    workspace: &str,
    thread: &str,
    turn: &str,
) -> Option<pioneer_provider::tool_declarations::ToolDeclarations> {
    confirmed_tool_snapshot(retained, workspace, thread, turn)
        .and_then(pioneer_provider::tool_declarations::ToolDeclarations::from_metadata)
}

fn tool_schema_fingerprint(tool: &ToolDefinition) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(Sha256::digest(
        serde_json::to_vec(tool).expect("serializable tool definition"),
    ))
}

fn retained_disabled_definitions(
    mut current: Vec<ToolDefinition>,
    sent: &[String],
) -> Option<Vec<ToolDefinition>> {
    current.retain(|tool| sent.contains(&tool_schema_fingerprint(tool)));
    (!current.is_empty()).then_some(current)
}

async fn persist_system_snapshot(
    prompt: &Option<CompiledPromptPayload>,
    event_tx: &AgentEventHub,
    workspace: &str,
    thread: &str,
    turn: &str,
    stage: &str,
    schemas: &Option<Vec<ToolDefinition>>,
    disclosure_order: &[String],
    confirmed: bool,
    declarations: Option<&pioneer_provider::tool_declarations::ToolDeclarations>,
) -> Result<Option<ChatMessage>, ChatTurnError> {
    let Some(prompt) = prompt else {
        return Ok(None);
    };
    let encoded = serde_json::to_vec(prompt).map_err(|error| {
        ChatTurnError::Terminal(format!("system snapshot serialization failed: {error}"))
    })?;
    use sha2::{Digest, Sha256};
    let schema_hash = schema_fingerprint(schemas)?;
    // Governing snapshots and confirmed positions each have immutable keys.
    // A provider failure can leave only the governing snapshot.
    let declaration_bytes = serde_json::to_vec(&declarations)
        .map_err(|error| ChatTurnError::Terminal(error.to_string()))?;
    let mut item = format!(
        "system-snapshot:{stage}:{}:{schema_hash}",
        hex::encode(Sha256::digest(&encoded)),
    );
    if confirmed {
        item.push_str(":confirmed:");
        item.push_str(&hex::encode(Sha256::digest(declaration_bytes)));
    }
    let mut message = ChatMessage::user("");
    message.application_context = Some(
        serde_json::json!({"version":1,"kind":"system_snapshot","system":prompt,"schema_fingerprint":schema_hash,
            "tool_disclosure_scope": [workspace, thread, turn],
            "tool_disclosure_order": disclosure_order}),
    );
    if confirmed {
        message
            .application_context
            .as_mut()
            .expect("snapshot metadata")["tool_declarations_confirmed"] =
            serde_json::Value::Bool(true);
        message
            .application_context
            .as_mut()
            .expect("snapshot metadata")["sent_tool_schemas"] = serde_json::json!(
            schemas
                .iter()
                .flatten()
                .map(tool_schema_fingerprint)
                .collect::<Vec<_>>()
        );
    }
    if let Some(declarations) = declarations {
        declarations
            .save(
                message
                    .application_context
                    .as_mut()
                    .expect("snapshot metadata"),
            )
            .map_err(|error| ChatTurnError::Terminal(error.to_string()))?;
    }
    persist_runtime_message(
        event_tx,
        workspace,
        thread,
        turn,
        &item,
        "system_snapshot_v1",
        &mut message,
    )
    .await?;
    Ok(Some(message))
}

fn governing_document(id: &pioneer_promt::PromptSectionId) -> bool {
    use pioneer_promt::PromptSectionId::*;
    !matches!(
        id,
        SkillsRuntimePrompt
            | SelectedSkills
            | SelectedCapabilities
            | CurrentPermissions
            | PioneerCliRuntimeContext
            | ThreadContext
            | DynamicContext
            | RecoveryContinuation
            | ExecutionContinuation
            | RetryRuntimeInstruction
            | MemoryRecall
    ) && id.manifest_id() != pioneer_promt::REQUEST_TOOLS_HIDDEN_DOMAIN_SECTION_ID
        && id.manifest_id() != FILESYSTEM_CAPABILITY_RUNTIME_SECTION_ID
}

fn saved_projection_field<'a>(
    retained: &'a [RetainedProviderHistoryMessage],
    name: &str,
) -> Result<Option<&'a serde_json::Value>, ChatTurnError> {
    let value = retained
        .iter()
        .find(|entry| is_turn_input_projection(&entry.message))
        .and_then(|entry| entry.message.application_context.as_ref()?.get(name));
    if value.is_none()
        && retained
            .iter()
            .any(|entry| is_system_snapshot(&entry.message))
    {
        return Err(ChatTurnError::Terminal(format!(
            "retained input projection is missing {name}"
        )));
    }
    Ok(value)
}

fn saved_prompt_sources(
    plan: &CompiledInstructionDeliveryPlan,
    retained: &[RetainedProviderHistoryMessage],
) -> Result<Vec<pioneer_promt::PromptSourceManifestEntry>, ChatTurnError> {
    match saved_projection_field(retained, "document_sources")? {
        Some(value) => serde_json::from_value(value.clone()).map_err(|error| {
            ChatTurnError::Terminal(format!("invalid retained prompt sources: {error}"))
        }),
        None => Ok(plan.bundle.source_manifest.clone()),
    }
}

fn saved_governing_documents(
    plan: &CompiledInstructionDeliveryPlan,
    retained: &[RetainedProviderHistoryMessage],
) -> Result<Vec<pioneer_promt::PromptSection>, ChatTurnError> {
    match saved_projection_field(retained, "documents")? {
        Some(value) => {
            let sections: Vec<pioneer_promt::PromptSection> = serde_json::from_value(value.clone())
                .map_err(|error| {
                    ChatTurnError::Terminal(format!("invalid retained governing sections: {error}"))
                })?;
            if sections
                .iter()
                .any(|section| !governing_document(&section.id))
            {
                return Err(ChatTurnError::Terminal(
                    "retained governing snapshot contains a context section".to_owned(),
                ));
            }
            Ok(sections)
        }
        None => Ok(plan
            .bundle
            .sections
            .iter()
            .filter(|section| governing_document(&section.id))
            .cloned()
            .collect()),
    }
}

fn freeze_governing_documents(
    mut plan: CompiledInstructionDeliveryPlan,
    saved: &[pioneer_promt::PromptSection],
    sources: &[pioneer_promt::PromptSourceManifestEntry],
) -> Result<CompiledInstructionDeliveryPlan, ChatTurnError> {
    let mut bundle = plan.bundle;
    bundle.source_manifest = sources.to_vec();
    bundle
        .sections
        .retain(|section| !governing_document(&section.id));
    bundle.sections.extend(saved.iter().cloned());
    let render = |stability| {
        bundle
            .sections
            .iter()
            .filter(|section| section.stability == stability)
            .map(pioneer_promt::PromptSection::as_rendered_text)
            .filter(|text| !text.trim().is_empty())
            .collect::<Vec<_>>()
            .join("\n\n")
    };
    bundle.stable_system_text = render(pioneer_promt::PromptStability::Stable);
    bundle.dynamic_system_text = render(pioneer_promt::PromptStability::Dynamic);
    bundle.full_system_text = match (
        bundle.stable_system_text.is_empty(),
        bundle.dynamic_system_text.is_empty(),
    ) {
        (true, true) => String::new(),
        (false, true) => bundle.stable_system_text.clone(),
        (true, false) => format!("{}{}", bundle.boundary_marker, bundle.dynamic_system_text),
        (false, false) => format!(
            "{}{}{}",
            bundle.stable_system_text, bundle.boundary_marker, bundle.dynamic_system_text
        ),
    };
    use sha2::{Digest, Sha256};
    bundle.fingerprint_stable = hex::encode(Sha256::digest(bundle.stable_system_text.as_bytes()));
    bundle.fingerprint_dynamic = hex::encode(Sha256::digest(bundle.dynamic_system_text.as_bytes()));
    bundle.fingerprint_full = hex::encode(Sha256::digest(bundle.full_system_text.as_bytes()));
    plan = compile_instruction_delivery_plan(bundle).map_err(|error| {
        ChatTurnError::Terminal(format!("frozen instruction delivery failed: {error}"))
    })?;
    Ok(plan)
}

fn inventory_id(id: &pioneer_promt::PromptSectionId) -> bool {
    matches!(
        id,
        pioneer_promt::PromptSectionId::SkillsRuntimePrompt
            | pioneer_promt::PromptSectionId::SelectedCapabilities
    ) || id.manifest_id() == pioneer_promt::REQUEST_TOOLS_HIDDEN_DOMAIN_SECTION_ID
}

// Metadata is retained only with its exact, still present user projection. A
// summary, raw user-authored delimiter, render result or ACK is not a baseline.
fn retained_inventory_bundle(
    plan: &CompiledInstructionDeliveryPlan,
    history: &[ChatMessage],
) -> Option<pioneer_promt::CompiledPromptBundle> {
    let retained = history
        .iter()
        .filter_map(|message| exact_inventory_metadata(message))
        .collect::<Vec<_>>();
    let latest = retained.last()?;
    let sections: Vec<pioneer_promt::PromptSection> =
        serde_json::from_value(latest.get("inventory")?.clone()).ok()?;
    for section in &sections {
        let known = retained.iter().any(|metadata| {
            let announced = metadata
                .get("announced")
                .and_then(serde_json::Value::as_array);
            announced.is_some_and(|ids| {
                ids.iter()
                    .any(|id| id.as_str() == Some(section.id.manifest_id().as_str()))
            }) && metadata
                .get("inventory")
                .and_then(serde_json::Value::as_array)
                .is_some_and(|entries| {
                    entries.iter().any(|entry| {
                        serde_json::from_value::<pioneer_promt::PromptSection>(entry.clone())
                            .ok()
                            .as_ref()
                            == Some(section)
                    })
                })
        });
        if !known {
            return None;
        }
    }
    let mut bundle = plan.bundle.clone();
    bundle.sections = sections;
    bundle.diagnostics = serde_json::from_value(latest.get("diagnostics")?.clone()).ok()?;
    Some(bundle)
}

fn prepare_context_metadata(
    plan: &CompiledInstructionDeliveryPlan,
    history: &[ChatMessage],
    environment: &str,
) -> (String, serde_json::Value) {
    let baseline = retained_inventory_bundle(plan, history);
    let payload = plan.turn_context_with_inventory_baseline(baseline.as_ref());
    // Both fragments are owned native turn projections. The entry already
    // opens Skills for the explicit selection; append its bounded references.
    let facts = payload
        .text
        .strip_prefix("## Skills\n\n")
        .unwrap_or(&payload.text);
    let context = if facts.is_empty() {
        environment.to_owned()
    } else {
        format!("{environment}\n\n{facts}")
    };
    let inventory = plan
        .bundle
        .sections
        .iter()
        .filter(|section| inventory_id(&section.id))
        .collect::<Vec<_>>();
    let metadata = serde_json::json!({"version":1,"kind":"turn_input","context":context,
        "inventory":inventory,"diagnostics":plan.bundle.diagnostics,"announced":payload.section_ids,
        "documents":plan.bundle.sections.iter().filter(|section| governing_document(&section.id)).collect::<Vec<_>>(),
        "document_sources":plan.bundle.source_manifest});
    (context, metadata)
}

// Inventory dependencies are checked after the controller has refreshed and
// compacted history. The saved input, rather than a fresh compile, is authority
// for this turn's bounded slice, including on recovery.
fn exact_inventory_metadata(message: &ChatMessage) -> Option<&serde_json::Value> {
    let metadata = message.application_context.as_ref()?;
    let context = metadata.get("context")?.as_str()?;
    match metadata.get("kind")?.as_str()? {
        "turn_input" => message
            .content
            .starts_with(&format!(
                "<pioneer_turn_context>\n{context}\n</pioneer_turn_context>\n\n"
            ))
            .then_some(metadata),
        "inventory_baseline" => (message.content == context).then_some(metadata),
        _ => None,
    }
}

fn inventory_is_retained(
    inventory: &[pioneer_promt::PromptSection],
    messages: &[ChatMessage],
) -> bool {
    inventory.iter().all(|section| {
        messages.iter().any(|message| {
            let Some(metadata) = exact_inventory_metadata(message) else {
                return false;
            };
            metadata
                .get("announced")
                .and_then(serde_json::Value::as_array)
                .is_some_and(|ids| {
                    ids.iter()
                        .any(|id| id.as_str() == Some(section.id.manifest_id().as_str()))
                })
                && metadata
                    .get("inventory")
                    .and_then(serde_json::Value::as_array)
                    .is_some_and(|entries| {
                        entries.iter().any(|entry| {
                            serde_json::from_value::<pioneer_promt::PromptSection>(entry.clone())
                                .ok()
                                .as_ref()
                                == Some(section)
                        })
                    })
        })
    })
}

async fn prepare_request_with_inventory(
    ask: bool,
    session: Option<&crate::compaction::controller::NativeContextSession>,
    mut request: ChatRequest,
    event_tx: &AgentEventHub,
    workspace: &str,
    thread: &str,
    turn: &str,
) -> Result<
    (
        ChatRequest,
        Option<crate::compaction::controller::NativeInputReceipt>,
        Option<ChatMessage>,
    ),
    ChatTurnError,
> {
    // The continuation retains task deduplication evidence separately from
    // the provider request, even when a message becomes a portable transcript.
    for message in &mut request.messages {
        crate::task_observation::remove_observations(message);
    }
    let saved = request
        .messages
        .iter()
        .rev()
        .find_map(exact_inventory_metadata);
    let diagnostics = saved
        .and_then(|metadata| metadata.get("diagnostics"))
        .cloned()
        .unwrap_or_else(|| serde_json::json!([]));
    let inventory: Vec<pioneer_promt::PromptSection> = saved
        .and_then(|metadata| metadata.get("inventory"))
        .map(|value| serde_json::from_value(value.clone()))
        .transpose()
        .map_err(|error| ChatTurnError::Terminal(format!("invalid saved inventory: {error}")))?
        .unwrap_or_default();
    if inventory.iter().any(|section| !inventory_id(&section.id)) {
        return Err(ChatTurnError::Terminal(
            "saved inventory contains governing sections".into(),
        ));
    }
    let prepare = |request| async move {
        if let Some(session) = session {
            let prepared = session.prepare(request, false).await.map_err(|error| {
                if ask
                    && let Some(problem) =
                        pioneer_provider::attachments::media_input_problem(&error)
                {
                    return ChatTurnError::Blocked(format!(
                        "Ask could not use an attachment. {problem}"
                    ));
                }
                ChatTurnError::Blocked(format!("context preparation failed: {error}"))
            })?;
            Ok::<_, ChatTurnError>((prepared.request, Some(prepared.receipt)))
        } else {
            Ok((request, None))
        }
    };
    let fresh_pages = (!inventory.is_empty()).then(|| {
        request
            .messages
            .iter()
            .filter(|message| thread_pages::fresh_reference(message).is_some())
            .cloned()
            .collect::<Vec<_>>()
    });
    let pending_declarations = fresh_pages
        .as_ref()
        .filter(|pages| !pages.is_empty())
        .and_then(|_| request.tool_declarations.clone());
    let (mut request, receipt) = prepare(request).await?;
    if inventory_is_retained(&inventory, &request.messages) {
        return Ok((request, receipt, None));
    }
    // Called only at request boundaries, after every required tool result.
    // Do not edit the saved user projection or treat a summary as an announcement.
    let text = inventory
        .iter()
        .map(pioneer_promt::PromptSection::as_rendered_text)
        .collect::<Vec<_>>()
        .join("\n\n");
    let text = format!("Current bounded inventory baseline (replaces previous slices):\n{text}");
    let mut message = ChatMessage::user(text.clone());
    message.application_context = Some(serde_json::json!({
            "version":1, "kind":"inventory_baseline", "context":text,
            "inventory":inventory, "diagnostics":diagnostics,
            "announced":inventory.iter().map(|section|section.id.manifest_id()).collect::<Vec<_>>()
    }));
    // Each actual loss is a new chronological event. Retained identical events
    // satisfy the check above and produce no further inserts.
    let item = format!("inventory-baseline:{}", generate_id(TURN_ITEM_ID_LEN));
    persist_runtime_message(
        event_tx,
        workspace,
        thread,
        turn,
        &item,
        RUNTIME_CONTEXT,
        &mut message,
    )
    .await?;
    request.messages.push(message.clone());
    // Include the restored bytes in admission/budgeting; never append after the
    // final preparation without checking whether that preparation removed them.
    // Full pages still awaiting the next send may need to be deferred when
    // the restored inventory adds bytes. Previously selected pointers stay fixed.
    let mut has_fresh_pages = false;
    for page in fresh_pages.into_iter().flatten() {
        if let Some(message) = request.messages.iter_mut().find(|message| {
            thread_pages::same_result(message, &page) && message.content == page.content
        }) && let Some(reference) = thread_pages::fresh_reference(&page)
        {
            thread_pages::mark_fresh(message, reference.clone());
            has_fresh_pages = true;
        }
    }
    if has_fresh_pages {
        // The first preflight bound declarations to its proposal. Reconcile
        // from the confirmed prefix when preparing different page bytes.
        request.tool_declarations = pending_declarations;
    }
    let (request, receipt) = prepare(request).await?;
    if !inventory_is_retained(&inventory, &request.messages) {
        return Err(ChatTurnError::Blocked(
            "context preparation removed required inventory baseline".into(),
        ));
    }
    // Return only the event created by this preparation. Accepted historical
    // baselines must never acquire a new current-turn continuation sequence.
    Ok((request, receipt, Some(message)))
}

async fn prepare_continuation_context(
    plan: &CompiledInstructionDeliveryPlan,
    retained: &[RetainedProviderHistoryMessage],
    event_tx: &AgentEventHub,
    workspace: &str,
    thread: &str,
    turn: &str,
) -> Result<Option<ChatMessage>, ChatTurnError> {
    let Some(input) = retained
        .iter()
        .find(|entry| is_turn_input_projection(&entry.message))
    else {
        return Ok(None);
    };
    let original_context = input
        .message
        .application_context
        .as_ref()
        .and_then(|metadata| metadata.get("context"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("");
    let text = plan
        .bundle
        .sections
        .iter()
        .filter(|section| {
            matches!(
                section.id,
                pioneer_promt::PromptSectionId::RecoveryContinuation
                    | pioneer_promt::PromptSectionId::ExecutionContinuation
            )
        })
        .map(pioneer_promt::PromptSection::as_rendered_text)
        .filter(|text| !original_context.contains(text.as_str()))
        .collect::<Vec<_>>()
        .join("\n\n");
    if text.is_empty()
        || retained.iter().any(|entry| {
            entry
                .message
                .application_context
                .as_ref()
                .and_then(|metadata| metadata.get("kind"))
                .and_then(serde_json::Value::as_str)
                == Some("continuation_context")
                && entry.message.content == text
        })
    {
        return Ok(None);
    }
    use sha2::{Digest, Sha256};
    let item = format!(
        "continuation-context:{}",
        hex::encode(Sha256::digest(text.as_bytes()))
    );
    let mut message = ChatMessage::user(text);
    message.application_context =
        Some(serde_json::json!({"version":1,"kind":"continuation_context"}));
    persist_runtime_message(
        event_tx,
        workspace,
        thread,
        turn,
        &item,
        RUNTIME_CONTEXT,
        &mut message,
    )
    .await?;
    Ok(Some(message))
}

async fn prepare_turn_input_projection(
    message: &mut ChatMessage,
    context: &str,
    retained: &[RetainedProviderHistoryMessage],
    event_tx: &AgentEventHub,
    workspace_id: &str,
    thread_id: &str,
    turn_id: &str,
) -> Result<(), ChatTurnError> {
    if let Some(saved) = retained
        .iter()
        .find(|entry| is_turn_input_projection(&entry.message))
    {
        *message = saved.message.clone();
        return Ok(());
    }
    prepend_turn_context(message, context);
    persist_runtime_message(
        event_tx,
        workspace_id,
        thread_id,
        turn_id,
        "turn-input-projection",
        TURN_INPUT_PROJECTION,
        message,
    )
    .await
}

struct PendingToolDispatch {
    round_id: String,
    parent_operation_id: String,
    calls: Vec<(ProviderToolCall, String, u32)>,
    completed: BTreeMap<u32, ChatMessage>,
}

/// Keep the incomplete round away from the provider until every result is
/// present. Only the recovery coordinator can supply a pending approval.
fn take_pending_dispatch(
    history: &mut Vec<RetainedProviderHistoryMessage>,
    turn_id: &str,
    context: &mut PermissionEvaluationContext,
) -> Result<Option<PendingToolDispatch>, ChatTurnError> {
    let Some(at) = history
        .iter()
        .position(|entry| entry.pending_approval.is_some())
    else {
        return Ok(None);
    };
    let invalid = || ChatTurnError::Blocked("invalid pending provider approval round".to_owned());
    let pending = history[at].pending_approval.take().ok_or_else(invalid)?;
    let original = history[at]
        .message
        .tool_calls
        .as_ref()
        .ok_or_else(invalid)?;
    if history[at].message.role != pioneer_provider::Role::Assistant || pending.requests.is_empty()
    {
        return Err(invalid());
    }
    let mut calls = Vec::new();
    let mut completed = BTreeMap::new();
    let mut results = history[at + 1..].iter();
    let parent_operation_id = pending
        .requests
        .values()
        .next()
        .ok_or_else(invalid)?
        .parent_operation_id
        .clone();
    for (ordinal, call) in original.iter().enumerate() {
        let ordinal = u32::try_from(ordinal).map_err(|_| invalid())?;
        let item = deterministic_tool_item_id(turn_id, &pending.round_id, ordinal, &call.id);
        if let Some(approval) = pending.requests.get(&item) {
            if approval.key.turn_id != turn_id
                || approval.key.tool_name != call.name
                || approval.parent_operation_id != parent_operation_id
            {
                return Err(invalid());
            }
            calls.push((call.clone(), item, ordinal));
        } else {
            let result = results.next().ok_or_else(invalid)?;
            if result.pending_approval.is_some()
                || result.message.role != pioneer_provider::Role::Tool
                || result.message.tool_call_id.as_deref() != Some(call.id.as_str())
            {
                return Err(invalid());
            }
            completed.insert(ordinal, result.message.clone());
        }
    }
    if results.next().is_some() || calls.len() != pending.requests.len() {
        return Err(invalid());
    }
    context.pending_approvals = pending
        .requests
        .into_iter()
        .map(|(item, approval)| (item, approval.key))
        .collect();
    history.truncate(at + 1);
    Ok(Some(PendingToolDispatch {
        round_id: pending.round_id,
        parent_operation_id,
        calls,
        completed,
    }))
}

fn append_recovered_provider_history(
    messages: &mut Vec<ChatMessage>,
    mut retained_context: Vec<RetainedProviderHistoryMessage>,
) {
    retained_context.sort_by_key(|context| context.sequence);
    messages.extend(
        retained_context
            .into_iter()
            .filter(|context| {
                !is_turn_input_projection(&context.message) && !is_system_snapshot(&context.message)
            })
            .map(|context| context.message),
    );
}

fn next_retained_provider_history_sequence(
    retained_context: &[RetainedProviderHistoryMessage],
) -> i64 {
    retained_context
        .iter()
        .map(|context| context.sequence)
        .max()
        .map_or(0, |sequence| sequence.saturating_add(1))
}

fn retain_provider_history_message(
    retained_context: &mut Vec<RetainedProviderHistoryMessage>,
    next_sequence: &mut i64,
    message: &ChatMessage,
) {
    retained_context.push(RetainedProviderHistoryMessage {
        pending_approval: None,
        sequence: *next_sequence,
        message: message.clone(),
    });
    *next_sequence = next_sequence.saturating_add(1);
}

fn prompt_manifest_profile(profile: PromptProfile) -> PromptManifestProfile {
    match profile {
        PromptProfile::AssistantFull => PromptManifestProfile::AssistantFull,
        PromptProfile::AssistantMinimal => PromptManifestProfile::AssistantMinimal,
        PromptProfile::AssistantNone => PromptManifestProfile::AssistantNone,
        PromptProfile::CliRuntime => PromptManifestProfile::CliRuntime,
    }
}

fn prompt_diagnostic_code(code: PromptDiagnosticCode) -> PromptManifestDiagnosticCode {
    match code {
        PromptDiagnosticCode::MissingFile => PromptManifestDiagnosticCode::MissingFile,
        PromptDiagnosticCode::FileReadError => PromptManifestDiagnosticCode::FileReadError,
        PromptDiagnosticCode::FileTruncated => PromptManifestDiagnosticCode::FileTruncated,
        PromptDiagnosticCode::TotalBudgetTruncated => {
            PromptManifestDiagnosticCode::TotalBudgetTruncated
        }
        PromptDiagnosticCode::FileFilteredByProfile => {
            PromptManifestDiagnosticCode::FileFilteredByProfile
        }
        PromptDiagnosticCode::DynamicSectionTruncated => {
            PromptManifestDiagnosticCode::DynamicSectionTruncated
        }
        PromptDiagnosticCode::DynamicSectionOmitted => {
            PromptManifestDiagnosticCode::DynamicSectionOmitted
        }
    }
}

fn prompt_manifest_from_bundle(
    bundle: &CompiledPromptBundle,
    hook_metadata: &EffectiveTurnPromptManifestHookMetadata,
    capability_diagnostics: &[PromptManifestDiagnostic],
) -> PromptManifest {
    let mut diagnostics = bundle
        .diagnostics
        .iter()
        .map(|diagnostic| PromptManifestDiagnostic {
            code: prompt_diagnostic_code(diagnostic.code),
            message: diagnostic.message.clone(),
            file: diagnostic.file.clone(),
            section_id: diagnostic.section_id.clone(),
            hook_source: None,
        })
        .collect::<Vec<_>>();
    diagnostics.extend(prompt_manifest_hook_diagnostics(hook_metadata));
    diagnostics.extend(capability_diagnostics.iter().cloned());

    PromptManifest {
        compiler_version: bundle.compiler_version.to_owned(),
        profile: prompt_manifest_profile(bundle.profile),
        section_ids: bundle
            .sections
            .iter()
            .map(|section| section.id.manifest_id())
            .collect::<Vec<_>>(),
        fingerprint_stable: bundle.fingerprint_stable.clone(),
        fingerprint_dynamic: bundle.fingerprint_dynamic.clone(),
        fingerprint_full: bundle.fingerprint_full.clone(),
        diagnostics,
        hook_sources: prompt_manifest_hook_sources(bundle, hook_metadata),
    }
}

fn prompt_manifest_section_content_chars(bundle: &CompiledPromptBundle) -> BTreeMap<String, usize> {
    bundle
        .sections
        .iter()
        .map(|section| (section.id.manifest_id(), section.content.chars().count()))
        .collect()
}

fn prompt_manifest_hook_sources(
    bundle: &CompiledPromptBundle,
    hook_metadata: &EffectiveTurnPromptManifestHookMetadata,
) -> Vec<PromptManifestHookSourceEntry> {
    let section_content_chars = prompt_manifest_section_content_chars(bundle);

    hook_metadata
        .sources
        .iter()
        .filter_map(|entry| {
            let mut source = prompt_manifest_hook_source(&entry.source)?;
            source.contribution_id = entry
                .contribution_id
                .as_ref()
                .map(|contribution_id| contribution_id.as_str().to_owned());
            let section_id = entry
                .section_id
                .as_ref()
                .map(|section_id| section_id.as_str().to_owned());
            let prompt_truncated = prompt_manifest_source_prompt_truncated(
                section_id.as_deref(),
                entry.hook_content_chars,
                &section_content_chars,
            );
            Some(PromptManifestHookSourceEntry {
                source,
                section_id,
                contribution_kind: prompt_manifest_hook_contribution_kind(entry.contribution_kind),
                priority: entry.priority,
                source_count: entry.source_count,
                truncation: prompt_manifest_hook_truncation(entry.hook_truncated, prompt_truncated),
            })
        })
        .collect()
}

fn prompt_manifest_hook_diagnostics(
    hook_metadata: &EffectiveTurnPromptManifestHookMetadata,
) -> Vec<PromptManifestDiagnostic> {
    hook_metadata
        .diagnostics
        .iter()
        .map(|diagnostic| PromptManifestDiagnostic {
            code: match diagnostic.code {
                EffectiveTurnPromptManifestHookDiagnosticCode::HookDiagnostic => {
                    PromptManifestDiagnosticCode::HookDiagnostic
                }
                EffectiveTurnPromptManifestHookDiagnosticCode::HookBestEffortFailed => {
                    PromptManifestDiagnosticCode::HookBestEffortFailed
                }
            },
            message: diagnostic.message.clone(),
            file: None,
            section_id: None,
            hook_source: diagnostic
                .source
                .as_ref()
                .and_then(prompt_manifest_hook_source),
        })
        .collect()
}

fn prompt_manifest_hook_source(
    source: &EffectiveTurnPromptManifestHookSource,
) -> Option<PromptManifestHookSource> {
    Some(PromptManifestHookSource {
        hook_id: source.hook_id.as_str().to_owned(),
        subscription_id: source.subscription_id.as_str().to_owned(),
        phase: prompt_manifest_hook_phase(source.phase)?,
        contribution_id: None,
        contribution_hash: source
            .contribution_hash
            .as_ref()
            .map(|hash| hash.as_str().to_owned()),
    })
}

fn prompt_manifest_hook_phase(phase: HookPhase) -> Option<PromptManifestHookPhase> {
    match phase {
        HookPhase::TurnPrePromptContext => Some(PromptManifestHookPhase::TurnPrePromptContext),
        HookPhase::TurnPrePromptCompile => Some(PromptManifestHookPhase::TurnPrePromptCompile),
        HookPhase::RuntimeTurnPreContext => Some(PromptManifestHookPhase::RuntimeTurnPreContext),
        HookPhase::TurnPrePolicy
        | HookPhase::TurnPreToolMaterialization
        | HookPhase::TurnPostPromptCompile
        | HookPhase::TurnPostTurn
        | HookPhase::TurnPreCompaction => None,
    }
}

fn prompt_manifest_hook_contribution_kind(
    kind: EffectiveTurnPromptManifestHookContributionKind,
) -> PromptManifestHookContributionKind {
    match kind {
        EffectiveTurnPromptManifestHookContributionKind::PromptContext => {
            PromptManifestHookContributionKind::PromptContext
        }
        EffectiveTurnPromptManifestHookContributionKind::PromptSection => {
            PromptManifestHookContributionKind::PromptSection
        }
    }
}

fn prompt_manifest_source_prompt_truncated(
    section_id: Option<&str>,
    hook_content_chars: Option<usize>,
    section_content_chars: &BTreeMap<String, usize>,
) -> bool {
    let Some(section_id) = section_id else {
        return false;
    };
    match (hook_content_chars, section_content_chars.get(section_id)) {
        (Some(hook_chars), Some(compiled_chars)) => *compiled_chars < hook_chars,
        (Some(_), None) => true,
        (None, Some(_)) => false,
        (None, None) => false,
    }
}

fn prompt_manifest_hook_truncation(
    hook_truncated: bool,
    prompt_truncated: bool,
) -> PromptManifestHookTruncation {
    match (hook_truncated, prompt_truncated) {
        (false, false) => PromptManifestHookTruncation::None,
        (true, false) => PromptManifestHookTruncation::Hook,
        (false, true) => PromptManifestHookTruncation::Prompt,
        (true, true) => PromptManifestHookTruncation::HookAndPrompt,
    }
}

async fn send_reasoning_completed(
    workspace_id: &str,
    thread_id: &str,
    turn_id: &str,
    thinking_item_id: &str,
    reasoning: &str,
    event_tx: &AgentEventHub,
) -> Result<(), ChatTurnError> {
    emit_durable_event(
        event_tx.as_ref(),
        AgentDurableEvent::ItemCompleted {
            notification: ItemCompletedNotification {
                workspace_id: workspace_id.to_owned(),
                thread_id: thread_id.to_owned(),
                turn_id: turn_id.to_owned(),
                item: TurnItem::Reasoning {
                    id: thinking_item_id.to_owned(),
                    summary: Vec::new(),
                    content: if reasoning.is_empty() {
                        Vec::new()
                    } else {
                        vec![reasoning.to_owned()]
                    },
                },
            },
        },
    )
    .await
}

async fn start_reasoning_item(
    workspace_id: &str,
    thread_id: &str,
    turn_id: &str,
    event_tx: &AgentEventHub,
) -> Result<String, ChatTurnError> {
    let thinking_item_id = generate_id(TURN_ITEM_ID_LEN);
    emit_durable_event(
        event_tx.as_ref(),
        AgentDurableEvent::ItemStarted {
            notification: ItemStartedNotification {
                workspace_id: workspace_id.to_owned(),
                thread_id: thread_id.to_owned(),
                turn_id: turn_id.to_owned(),
                item: TurnItem::Reasoning {
                    id: thinking_item_id.clone(),
                    summary: Vec::new(),
                    content: Vec::new(),
                },
            },
        },
    )
    .await?;
    Ok(thinking_item_id)
}

pub(super) async fn execute_chat_turn_flow(
    context_session: Option<Arc<crate::compaction::controller::NativeContextSession>>,
    thread_id: String,
    turn_id: String,
    workspace_id: String,
    mode: ThreadMode,
    provider: Arc<dyn Provider>,
    model: String,
    hook_runtime_context: AgentTurnHookRuntimeContext,
    reasoning: Option<ReasoningConfig>,
    workspace_skill_policies: HashMap<SkillPolicyKey, crate::WorkspaceSkillPolicy>,
    skill_catalog: pioneer_skills::SkillCatalogSnapshot,
    agent_skill_overlay: Vec<pioneer_skills::AgentSkillRuntimeEntry>,
    input: Vec<UserInput>,
    capabilities: Vec<TurnCapability>,
    resolved_artifacts: Vec<ResolvedArtifactInput>,
    runtime_environment: HashMap<String, String>,
    history: Vec<ChatMessage>,
    retained_provider_history: Vec<RetainedProviderHistoryMessage>,
    execution_window_index: u32,
    execution_checkpoint_context: Option<ExecutionCheckpointContext>,
    permission_profile: TurnPermissionProfileSnapshot,
    execution_security_snapshot: Option<TurnExecutionSecuritySnapshot>,
    force_non_stream: bool,
    disable_tool_calling: bool,
    continue_generation_hint: bool,
    tool_loop_config: ToolLoopConfig,
    mcp_tool_provider: Option<Arc<dyn AgentMcpToolProvider>>,
    turn_tool_provider: Option<Arc<dyn TurnToolProvider>>,
    turn_finalization_provider: Option<Arc<dyn TurnFinalizationProvider>>,
    task_tool_provider: Option<Arc<dyn TaskToolProvider>>,
    hook_runtime: Option<Arc<HookRuntime>>,
    tool_bundle_artifacts: Option<Arc<AgentToolBundleArtifactStore>>,
    permission_approval_broker: Arc<dyn PermissionApprovalBroker>,
    turn_control: TurnExecutionControl,
    recovery: Option<RecoveryAttemptContext>,
    event_tx: Arc<AgentEventHub>,
) -> Result<ChatTurnOutcome, ChatTurnError> {
    if mode == ThreadMode::Message {
        return Err(ChatTurnError::Terminal(
            "message turns must complete in gateway admission without provider execution"
                .to_owned(),
        ));
    }

    let mut user_message = build_user_message(input.as_slice(), resolved_artifacts.as_slice());
    user_message.provenance = Some(crate::compaction::history::pending_origin(
        &workspace_id,
        &thread_id,
        &turn_id,
        "user-input",
        crate::compaction::history::PendingOriginKind::Input,
        &turn_id,
    ));

    if execution_security_snapshot.is_none() {
        return Err(ChatTurnError::Terminal(
            "missing turn execution security snapshot; refusing to execute turn without resolved sandbox policy".to_owned(),
        ));
    }

    let thinking_item_id = generate_id(TURN_ITEM_ID_LEN);
    let final_identity = if context_session
        .as_ref()
        .is_some_and(|s| s.context.overflow_recovery)
    {
        recovery
            .as_ref()
            .map(|r| format!("{turn_id}:context-recovery:{}", r.attempt_id))
            .unwrap_or_else(|| turn_id.clone())
    } else {
        turn_id.clone()
    };
    let message_item_id = deterministic_final_message_item_id(&final_identity);

    emit_durable_event(
        event_tx.as_ref(),
        AgentDurableEvent::ItemStarted {
            notification: ItemStartedNotification {
                workspace_id: workspace_id.clone(),
                thread_id: thread_id.clone(),
                turn_id: turn_id.clone(),
                item: TurnItem::Reasoning {
                    id: thinking_item_id.clone(),
                    summary: Vec::new(),
                    content: Vec::new(),
                },
            },
        },
    )
    .await?;

    let now = Local::now();
    let result = match mode {
        ThreadMode::Message => unreachable!("message mode is rejected before provider execution"),
        ThreadMode::Agent => {
            let security = execution_security_snapshot
                .as_ref()
                .expect("security snapshot checked");
            let context = native_turn_context(
                &now,
                &model,
                provider.name(),
                &workspace_id,
                &thread_id,
                &turn_id,
                &hook_runtime_context,
                security,
                &permission_profile,
                &capabilities,
            );
            execute_agent_provider_response(
                context_session.as_deref(),
                &provider,
                model,
                hook_runtime_context,
                reasoning,
                history,
                user_message.clone(),
                &context,
                &input,
                &capabilities,
                &workspace_skill_policies,
                &skill_catalog,
                &agent_skill_overlay,
                runtime_environment,
                retained_provider_history,
                execution_window_index,
                execution_checkpoint_context,
                permission_profile,
                execution_security_snapshot,
                force_non_stream,
                disable_tool_calling,
                continue_generation_hint,
                tool_loop_config,
                mcp_tool_provider,
                turn_tool_provider,
                turn_finalization_provider,
                task_tool_provider,
                hook_runtime,
                tool_bundle_artifacts,
                permission_approval_broker,
                turn_control.clone(),
                recovery,
                &workspace_id,
                &thread_id,
                &turn_id,
                thinking_item_id,
                &message_item_id,
                event_tx.clone(),
            )
            .await
        }
        ThreadMode::Image | ThreadMode::Video | ThreadMode::Speech => {
            unreachable!("media operations have their own executor")
        }
        ThreadMode::Chat => {
            let context = format!("Local date and time: {}", now.to_rfc3339());
            user_message.application_context = Some(
                serde_json::json!({"version":1,"kind":"turn_input","context":context,"inventory":[],"diagnostics":[],"announced":[]}),
            );
            prepare_turn_input_projection(
                &mut user_message,
                &context,
                &retained_provider_history,
                event_tx.as_ref(),
                &workspace_id,
                &thread_id,
                &turn_id,
            )
            .await?;
            let mut continuation_history = Vec::new();
            append_recovered_provider_history(
                &mut continuation_history,
                retained_provider_history.clone(),
            );
            let result = execute_standard_provider_response(
                context_session.as_deref(),
                &provider,
                model,
                history,
                user_message,
                reasoning,
                Some(ask_prompt()),
                true,
                force_non_stream,
                &workspace_id,
                &thread_id,
                &turn_id,
                &thinking_item_id,
                &message_item_id,
                tool_loop_config.provider,
                continuation_history,
                event_tx.clone(),
            )
            .await;

            if result.is_err() {
                emit_durable_event(
                    event_tx.as_ref(),
                    AgentDurableEvent::ItemCompleted {
                        notification: ItemCompletedNotification {
                            workspace_id: workspace_id.clone(),
                            thread_id: thread_id.clone(),
                            turn_id: turn_id.clone(),
                            item: TurnItem::Reasoning {
                                id: thinking_item_id,
                                summary: Vec::new(),
                                content: Vec::new(),
                            },
                        },
                    },
                )
                .await?;
            }

            result.map(|_| ChatTurnOutcome::default())
        }
    };

    match result {
        Ok(outcome) => Ok(outcome),
        Err(e) => Err(e),
    }
}

// Deadline and cancellation wrappers must carry a pointer, not replicate the
// provider state machine in each nested poll frame. Callers box before entering.
async fn await_context_request<T>(
    session: Option<&crate::compaction::controller::NativeContextSession>,
    future: futures_util::future::BoxFuture<'_, Result<T, ChatTurnError>>,
) -> Result<T, ChatTurnError> {
    let Some(session) = session else {
        return future.await;
    };
    let work = async {
        if let Some(deadline) = session.provider_deadline() {
            tokio::time::timeout_at(deadline, future)
                .await
                .map_err(|_| {
                    ChatTurnError::Blocked(
                        "context recovery deadline exceeded during provider retry".into(),
                    )
                })?
        } else {
            future.await
        }
    };
    tokio::select! { biased;
        _ = session.context.cancellation.cancelled() => Err(ChatTurnError::Blocked("native model request cancelled".into())),
        result = work => result,
    }
}

fn execute_standard_provider_response<'a>(
    context_session: Option<&'a crate::compaction::controller::NativeContextSession>,
    provider: &'a Arc<dyn Provider>,
    model: String,
    history: Vec<ChatMessage>,
    user_message: ChatMessage,
    reasoning: Option<ReasoningConfig>,
    compiled_prompt: Option<CompiledPromptPayload>,
    apply_chat_attachment_policy: bool,
    force_non_stream: bool,
    workspace_id: &'a str,
    thread_id: &'a str,
    turn_id: &'a str,
    thinking_item_id: &'a str,
    message_item_id: &'a str,
    provider_timeout_policy: ProviderTimeoutPolicy,
    continuation: Vec<ChatMessage>,
    event_tx: Arc<AgentEventHub>,
) -> futures_util::future::BoxFuture<'a, Result<String, ChatTurnError>> {
    // Keep the provider state machine out of the outer turn poll frame.
    // Boxing at creation bounds both its inline storage and construction copies.
    Box::pin(async move {
        let mut messages = history;

        messages.push(user_message);
        messages.extend(continuation);

        if apply_chat_attachment_policy {
            prepare_ask_messages(&mut messages);
        }

        let request = ChatRequest {
            tool_declarations: None,
            service_mode: None,
            model,
            messages,
            temperature: None,
            max_tokens: None,
            tools: None,
            tool_choice: None,
            parallel_tool_calls: None,
            reasoning,
            compiled_prompt,
        };

        let (mut request, receipt, _) = pioneer_observability::turn_startup::time_current_stage(
            pioneer_observability::turn_startup::Stage::ProviderRequest,
            prepare_request_with_inventory(
                apply_chat_attachment_policy,
                context_session,
                request,
                event_tx.as_ref(),
                workspace_id,
                thread_id,
                turn_id,
            ),
        )
        .await?;
        if apply_chat_attachment_policy {
            // Context preparation can refresh messages from durable history.
            prepare_ask_messages(&mut request.messages);
        }
        let work = async {
            if provider.capabilities().streaming && !force_non_stream {
                provider::stream_provider_response(
                    provider,
                    request,
                    workspace_id,
                    thread_id,
                    turn_id,
                    thinking_item_id,
                    message_item_id,
                    provider_timeout_policy,
                    event_tx.as_ref(),
                )
                .await
            } else {
                provider::non_stream_provider_response(
                    provider,
                    request,
                    workspace_id,
                    thread_id,
                    turn_id,
                    thinking_item_id,
                    message_item_id,
                    event_tx.as_ref(),
                )
                .await
            }
        };
        let (text, usage) = await_context_request(context_session, Box::pin(work)).await?;
        if let (Some(session), Some(receipt)) = (context_session, receipt) {
            session
                .record_usage(receipt, usage.as_ref())
                .map_err(|e| ChatTurnError::Blocked(format!("context usage unavailable: {e}")))?;
        }
        Ok(text)
    })
}

async fn materialize_mcp_tooling(
    provider: Option<&Arc<dyn AgentMcpToolProvider>>,
    workspace_id: &str,
    turn_id: &str,
    explicit_servers: &[AgentMcpServerRef],
    explicit_tools: &[AgentMcpToolRef],
) -> Result<AgentMcpMaterialization, AgentMcpMaterializationError> {
    let Some(provider) = provider else {
        if explicit_servers.is_empty() && explicit_tools.is_empty() {
            return Ok(AgentMcpMaterialization::default());
        }
        let summary = unavailable_mcp_provider_summary(explicit_servers, explicit_tools);
        return Err(AgentMcpMaterializationError {
            reason: AgentMcpMaterializationFailureReason::ProviderUnavailable,
            message: "explicit MCP capabilities cannot be resolved for this turn".to_owned(),
            diagnostics: vec![AgentMcpResolutionDiagnostic {
                code: "mcp.resolution.provider_unavailable".to_owned(),
                message: "MCP resolution is unavailable for this turn.".to_owned(),
            }],
            accepted_capabilities: Vec::new(),
            rejected_capabilities: summary.rejected,
        });
    };
    provider
        .materialize_mcp_tools(AgentMcpMaterializationRequest {
            workspace_id: workspace_id.to_owned(),
            turn_id: turn_id.to_owned(),
            explicit_servers: explicit_servers.to_vec(),
            explicit_tools: explicit_tools.to_vec(),
        })
        .await
}

async fn materialize_task_tooling(
    provider: Option<&Arc<dyn TaskToolProvider>>,
    workspace_id: &str,
    thread_id: &str,
    turn_id: &str,
) -> TaskToolMaterialization {
    let Some(provider) = provider else {
        return TaskToolMaterialization::default();
    };
    match provider
        .materialize_task_tools(TaskTurnContext {
            workspace_id: workspace_id.to_owned(),
            thread_id: thread_id.to_owned(),
            turn_id: turn_id.to_owned(),
        })
        .await
    {
        Ok(materialization) => materialization,
        Err(error) => {
            warn!(
                thread_id,
                turn_id,
                error = error.as_str(),
                "failed to materialize task orchestration tools"
            );
            TaskToolMaterialization::default()
        }
    }
}

async fn materialize_turn_tooling(
    provider: Option<&Arc<dyn TurnToolProvider>>,
    workspace_id: &str,
    thread_id: &str,
    turn_id: &str,
    active_skills: &[pioneer_protocol::TurnSkillBinding],
) -> Result<TurnToolMaterialization, String> {
    let Some(provider) = provider else {
        return Ok(TurnToolMaterialization::default());
    };
    provider
        .materialize_turn_tools(
            TurnToolContext {
                workspace_id: workspace_id.to_owned(),
                thread_id: thread_id.to_owned(),
                turn_id: turn_id.to_owned(),
            },
            active_skills,
        )
        .await
}

#[allow(dead_code)]
async fn review_required_attached_task_observation(
    provider: Option<&Arc<dyn TaskToolProvider>>,
    workspace_id: &str,
    thread_id: &str,
    turn_id: &str,
) -> Option<RenderedReviewRequiredObservation> {
    let provider = provider?;
    let observations = match provider
        .review_required_attached_task_observations(TaskTurnContext {
            workspace_id: workspace_id.to_owned(),
            thread_id: thread_id.to_owned(),
            turn_id: turn_id.to_owned(),
        })
        .await
    {
        Ok(observations) => observations,
        Err(error) => {
            warn!(
                thread_id,
                turn_id,
                error = error.as_str(),
                "failed to query review-required attached tasks before parent turn completion"
            );
            return None;
        }
    };

    let mut observations = observations
        .into_iter()
        .take(MAX_REVIEW_REQUIRED_TASK_OBSERVATIONS)
        .collect::<Vec<_>>();
    if observations.is_empty() {
        return None;
    }
    observations.sort_by(|left, right| {
        left.task_id
            .cmp(&right.task_id)
            .then_with(|| left.run_id.cmp(&right.run_id))
            .then_with(|| left.candidate_id.cmp(&right.candidate_id))
    });

    let signatures = observations
        .iter()
        .map(review_required_observation_signature)
        .collect::<Vec<_>>();
    let payload = observations
        .iter()
        .map(review_required_observation_payload)
        .collect::<Vec<_>>();
    let payload_text = serde_json::to_string_pretty(&payload).unwrap_or_else(|_| "[]".to_owned());
    let message = format!(
        "Attached task result candidates require review before this turn can finish:\n{payload_text}\nFor each candidate, call one of its allowedActions (`task_accept`, `task_revise`, or `task_cancel`). unlimitedRevisionRounds=true indicates unlimited revisions. If a finite cap is exhausted, an authorized task manager and reviewer can change the target run via task_update with revisionBudget; re-read its actions before revising. Do not provide the final answer until every review-required candidate is accepted, revised, cancelled, or otherwise no longer waiting for review."
    );
    let details = json!({
            "taskIds": observations.iter().map(|observation| observation.task_id.clone()).collect::<Vec<_>>(),
            "observations": payload,
    });

    Some(RenderedReviewRequiredObservation {
        signatures,
        observations,
        message,
        details,
    })
}

fn review_required_observation_signature(observation: &ReviewRequiredTaskObservation) -> String {
    format!(
        "{}:{}:{}:{}:{}:{:?}:{:?}:{}:{}",
        observation.task_id,
        observation.run_id,
        observation.candidate_id,
        observation.candidate_status,
        observation.round,
        observation.max_revision_rounds,
        observation.remaining_revision_rounds,
        observation.allowed_actions.join(","),
        observation.revision_blocked_reason.as_deref().unwrap_or("")
    )
}

fn review_required_observation_payload(observation: &ReviewRequiredTaskObservation) -> JsonValue {
    json!({
            "taskId": observation.task_id,
            "runId": observation.run_id,
            "candidateId": observation.candidate_id,
            "title": observation.title,
            "status": observation.status,
            "candidateStatus": observation.candidate_status,
            "round": observation.round,
            "summary": observation.summary.as_deref().map(|summary| bounded_task_text(summary, 800)),
            "resultPreview": observation.result_preview.as_deref().map(|preview| bounded_task_text(preview, 1200)),
            "extractionErrorPreview": observation.extraction_error_preview.as_deref().map(|preview| bounded_task_text(preview, 800)),
            "diagnostics": observation
            .diagnostics
            .iter()
            .map(|diagnostic| bounded_task_text(diagnostic, 400))
            .collect::<Vec<_>>(),
            "childThreadId": observation.child_thread_id,
            "childTurnId": observation.child_turn_id,
            "maxRevisionRounds": observation.max_revision_rounds.unwrap_or(u32::MAX),
            "remainingRevisionRounds": observation.remaining_revision_rounds
                .unwrap_or_else(|| u32::MAX.saturating_sub(observation.round)),
            "unlimitedRevisionRounds": observation.max_revision_rounds.is_none(),
            "allowedActions": observation.allowed_actions,
            "revisionBlockedReason": observation.revision_blocked_reason,
    })
}

fn review_required_final_answer_block_message() -> String {
    "Attached task result review is still required. Call task_accept, task_revise, or task_cancel for each pending review candidate before providing the final answer.".to_owned()
}

async fn append_parent_input(
    provider: Option<&Arc<dyn TaskToolProvider>>,
    context: &TaskTurnContext,
    seen: &mut std::collections::HashSet<String>,
    messages: &mut Vec<ChatMessage>,
) -> Result<bool, String> {
    let Some(provider) = provider else {
        return Ok(false);
    };
    let mut changed = false;
    for (id, text) in provider.attached_parent_input(context.clone()).await? {
        if seen.insert(id) {
            messages.push(ChatMessage::user(text));
            changed = true;
        }
    }
    Ok(changed)
}

async fn attached_task_finalization_snapshot(
    provider: Option<&Arc<dyn TaskToolProvider>>,
    workspace_id: &str,
    thread_id: &str,
    turn_id: &str,
) -> Result<Option<TaskFinalizationSnapshot>, String> {
    let Some(provider) = provider else {
        return Ok(None);
    };
    provider
        .attached_task_finalization_snapshot(TaskTurnContext {
            workspace_id: workspace_id.to_owned(),
            thread_id: thread_id.to_owned(),
            turn_id: turn_id.to_owned(),
        })
        .await
        .map(Some)
}

async fn wait_for_attached_task_finalization_snapshot(
    provider: Option<&Arc<dyn TaskToolProvider>>,
    workspace_id: &str,
    thread_id: &str,
    turn_id: &str,
) -> Result<Option<TaskFinalizationSnapshot>, String> {
    let Some(provider) = provider else {
        return Ok(None);
    };
    provider
        .wait_for_attached_task_finalization_snapshot(
            TaskTurnContext {
                workspace_id: workspace_id.to_owned(),
                thread_id: thread_id.to_owned(),
                turn_id: turn_id.to_owned(),
            },
            ATTACHED_TASK_FINALIZATION_WAIT_MS,
        )
        .await
        .map(Some)
}

fn render_review_required_snapshot(
    observations: &[ReviewRequiredTaskObservation],
) -> Option<RenderedReviewRequiredObservation> {
    let mut observations = observations.to_vec();
    observations.truncate(MAX_REVIEW_REQUIRED_TASK_OBSERVATIONS);
    if observations.is_empty() {
        return None;
    }
    observations.sort_by(|left, right| {
        left.task_id
            .cmp(&right.task_id)
            .then_with(|| left.run_id.cmp(&right.run_id))
            .then_with(|| left.candidate_id.cmp(&right.candidate_id))
    });
    let signatures = observations
        .iter()
        .map(review_required_observation_signature)
        .collect::<Vec<_>>();
    let payload = observations
        .iter()
        .map(review_required_observation_payload)
        .collect::<Vec<_>>();
    let payload_text = serde_json::to_string_pretty(&payload).unwrap_or_else(|_| "[]".to_owned());
    let message = format!(
        "Attached task result candidates require review before this turn can finish:\n{payload_text}\nFor each candidate, call one of its allowedActions (`task_accept`, `task_revise`, or `task_cancel`). unlimitedRevisionRounds=true indicates unlimited revisions. If a finite cap is exhausted, an authorized task manager and reviewer can change the target run via task_update with revisionBudget; re-read its actions before revising. Do not provide the final answer until every review-required candidate is accepted, revised, cancelled, or otherwise no longer waiting for review."
    );
    Some(RenderedReviewRequiredObservation {
        signatures,
        observations,
        message,
        details: json!({
                    "taskIds": payload.iter().filter_map(|value| value.get("taskId").and_then(JsonValue::as_str)).collect::<Vec<_>>(),
                    "observations": payload,
        }),
    })
}

fn render_pending_snapshot(pending: &[PendingAttachedTask]) -> Option<String> {
    if pending.is_empty() {
        return None;
    }
    let task_lines = pending
        .iter()
        .map(|task| {
            let run = task
                .run_id
                .as_ref()
                .map(|run_id| format!(", run {run_id}"))
                .unwrap_or_default();
            format!(
                "- {} ({}, status {}{})",
                task.title, task.task_id, task.status, run
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    Some(format!(
        "Attached tasks created by this turn are still active, so the turn cannot finish yet.\n{task_lines}\nCall task_wait for active runs, or task_cancel/task_detach when abandoning or backgrounding the work before giving the final answer."
    ))
}

fn render_terminal_snapshot(
    observations: &[TerminalTaskObservation],
    observed_outcomes: &BTreeSet<crate::ObservedTaskOutcome>,
) -> Option<RenderedTaskObservation> {
    let mut observations = observations
        .iter()
        .filter(|observation| !observation.was_observed(observed_outcomes))
        .take(MAX_TERMINAL_TASK_OBSERVATIONS)
        .cloned()
        .collect::<Vec<_>>();
    if observations.is_empty() {
        return None;
    }
    observations.sort_by(|left, right| left.task_id.cmp(&right.task_id));
    let outcomes = observations
        .iter()
        .map(TerminalTaskObservation::outcome)
        .collect::<BTreeSet<_>>();
    let payload = observations
        .iter()
        .map(task_observation_payload)
        .collect::<Vec<_>>();
    let payload_text = serde_json::to_string_pretty(&payload).unwrap_or_else(|_| "[]".to_owned());
    Some(RenderedTaskObservation {
        outcomes: outcomes.clone(),
        message: format!(
            "Attached task results are available:\n{payload_text}\nUse these TaskRun results/errors in the next response. Full details are available with task_get."
        ),
        details: json!({
                    "taskIds": observations.iter().map(|observation| observation.task_id.clone()).collect::<Vec<_>>(),
                    "observations": payload,
                    "outcomes": outcomes,
        }),
    })
}

#[allow(dead_code)]
async fn pending_attached_task_observation(
    provider: Option<&Arc<dyn TaskToolProvider>>,
    workspace_id: &str,
    thread_id: &str,
    turn_id: &str,
) -> Option<String> {
    let provider = provider?;
    let pending = match provider
        .pending_attached_tasks(TaskTurnContext {
            workspace_id: workspace_id.to_owned(),
            thread_id: thread_id.to_owned(),
            turn_id: turn_id.to_owned(),
        })
        .await
    {
        Ok(pending) => pending,
        Err(error) => {
            warn!(
                thread_id,
                turn_id,
                error = error.as_str(),
                "failed to query pending attached tasks before parent turn completion"
            );
            return None;
        }
    };
    if pending.is_empty() {
        return None;
    }

    let task_lines = pending
        .iter()
        .map(|task| {
            let run = task
                .run_id
                .as_ref()
                .map(|run_id| format!(", run {run_id}"))
                .unwrap_or_default();
            format!(
                "- {} ({}, status {}{})",
                task.title, task.task_id, task.status, run
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    Some(format!(
        "Attached tasks created by this turn are still active, so the turn cannot finish yet.\n{task_lines}\nCall task_wait for active runs, or task_cancel/task_detach when abandoning or backgrounding the work before giving the final answer."
    ))
}

#[allow(dead_code)]
async fn terminal_attached_task_observation(
    provider: Option<&Arc<dyn TaskToolProvider>>,
    workspace_id: &str,
    thread_id: &str,
    turn_id: &str,
    observed_outcomes: &BTreeSet<crate::ObservedTaskOutcome>,
) -> Option<RenderedTaskObservation> {
    let provider = provider?;
    let observations = match provider
        .terminal_attached_task_observations(TaskTurnContext {
            workspace_id: workspace_id.to_owned(),
            thread_id: thread_id.to_owned(),
            turn_id: turn_id.to_owned(),
        })
        .await
    {
        Ok(observations) => observations,
        Err(error) => {
            warn!(
                thread_id,
                turn_id,
                error = error.as_str(),
                "failed to query terminal attached task observations"
            );
            return None;
        }
    };

    let mut observations = observations
        .into_iter()
        .filter(|observation| !observation.was_observed(observed_outcomes))
        .take(MAX_TERMINAL_TASK_OBSERVATIONS)
        .collect::<Vec<_>>();
    if observations.is_empty() {
        return None;
    }
    observations.sort_by(|left, right| left.task_id.cmp(&right.task_id));

    let outcomes = observations
        .iter()
        .map(TerminalTaskObservation::outcome)
        .collect::<BTreeSet<_>>();
    let payload = observations
        .iter()
        .map(task_observation_payload)
        .collect::<Vec<_>>();
    let payload_text = serde_json::to_string_pretty(&payload).unwrap_or_else(|_| "[]".to_owned());
    let message = format!(
        "Attached task results are available:\n{payload_text}\nUse these TaskRun results/errors in the next response. Full details are available with task_get."
    );

    Some(RenderedTaskObservation {
        outcomes: outcomes.clone(),
        message,
        details: json!({
                    "taskIds": observations.iter().map(|observation| observation.task_id.clone()).collect::<Vec<_>>(),
                    "observations": payload,
                    "outcomes": outcomes,
        }),
    })
}

fn task_observation_payload(observation: &TerminalTaskObservation) -> JsonValue {
    json!({
            "taskId": observation.task_id,
            "taskRevision": observation.task_revision,
            "runId": observation.run_id,
            "title": observation.title,
            "status": observation.status,
            "summary": observation.summary.as_deref().map(|summary| bounded_task_text(summary, 800)),
            "error": observation.error_message.as_deref().map(|error| bounded_task_text(error, 800)),
            "childThreadId": observation.child_thread_id,
            "childTurnId": observation.child_turn_id,
    })
}

fn bounded_task_text(value: &str, max_chars: usize) -> String {
    let mut chars = value.chars();
    let preview = chars.by_ref().take(max_chars).collect::<String>();
    if chars.next().is_some() {
        format!("{preview}...")
    } else {
        preview
    }
}

fn record_observed_terminal_task_outcomes(
    observed_outcomes: &mut BTreeSet<crate::ObservedTaskOutcome>,
    result: &ExecutedToolResult,
) {
    if result.success {
        observed_outcomes.extend(
            crate::task_observation::observed_terminal_task_outcomes_from_message(&result.message),
        );
    }
}

fn workdir_from_execution_security_snapshot(
    snapshot: Option<&TurnExecutionSecuritySnapshot>,
) -> Result<PathBuf, ChatTurnError> {
    snapshot
        .map(|snapshot| PathBuf::from(snapshot.sandbox.cwd.as_str()))
        .ok_or_else(|| {
            ChatTurnError::Terminal("turn execution security snapshot is required".to_owned())
        })
}

// Resolve connection-owned model facts before fixing the agent's tool inventory.
async fn preload_agent_model(
    context_session: Option<&crate::compaction::controller::NativeContextSession>,
    provider: &dyn Provider,
    model: &str,
    thinking_item_id: &str,
) -> Result<(), ChatTurnError> {
    await_context_request(
        context_session,
        Box::pin(async {
            provider.prepare_model(model).await.map_err(|error| {
                provider::model_preparation_error(thinking_item_id, provider, model, &error)
            })
        }),
    )
    .await?;
    Ok(())
}

fn execute_agent_provider_response<'a>(
    context_session: Option<&'a crate::compaction::controller::NativeContextSession>,
    provider: &'a Arc<dyn Provider>,
    model: String,
    hook_runtime_context: AgentTurnHookRuntimeContext,
    reasoning: Option<ReasoningConfig>,
    history: Vec<ChatMessage>,
    mut user_message: ChatMessage,
    turn_context: &'a str,
    input: &'a [UserInput],
    capabilities: &'a [TurnCapability],
    workspace_skill_policies: &'a HashMap<SkillPolicyKey, crate::WorkspaceSkillPolicy>,
    skill_catalog: &'a pioneer_skills::SkillCatalogSnapshot,
    agent_skill_overlay: &'a [pioneer_skills::AgentSkillRuntimeEntry],
    runtime_environment: HashMap<String, String>,
    retained_provider_history: Vec<RetainedProviderHistoryMessage>,
    execution_window_index: u32,
    execution_checkpoint_context: Option<ExecutionCheckpointContext>,
    permission_profile: TurnPermissionProfileSnapshot,
    execution_security_snapshot: Option<TurnExecutionSecuritySnapshot>,
    force_non_stream: bool,
    disable_tool_calling: bool,
    continue_generation_hint: bool,
    tool_loop_config: ToolLoopConfig,
    mcp_tool_provider: Option<Arc<dyn AgentMcpToolProvider>>,
    turn_tool_provider: Option<Arc<dyn TurnToolProvider>>,
    turn_finalization_provider: Option<Arc<dyn TurnFinalizationProvider>>,
    task_tool_provider: Option<Arc<dyn TaskToolProvider>>,
    hook_runtime: Option<Arc<HookRuntime>>,
    tool_bundle_artifacts: Option<Arc<AgentToolBundleArtifactStore>>,
    permission_approval_broker: Arc<dyn PermissionApprovalBroker>,
    turn_control: TurnExecutionControl,
    mut recovery: Option<RecoveryAttemptContext>,
    workspace_id: &'a str,
    thread_id: &'a str,
    turn_id: &'a str,
    initial_thinking_item_id: String,
    message_item_id: &'a str,
    event_tx: Arc<AgentEventHub>,
) -> futures_util::future::BoxFuture<'a, Result<ChatTurnOutcome, ChatTurnError>> {
    // Keep the provider state machine out of the outer turn poll frame.
    // Boxing at creation bounds both its inline storage and construction copies.
    Box::pin(async move {
        let workdir =
            workdir_from_execution_security_snapshot(execution_security_snapshot.as_ref())?;
        let filesystem_prompt_snapshot = execution_security_snapshot.clone();

        let tool_loop_config = tool_loop_config.normalized();
        preload_agent_model(
            context_session,
            provider.as_ref(),
            &model,
            &initial_thinking_item_id,
        )
        .await?;
        let provider_tool_calling =
            provider.model_tool_calling(model.as_str()) && !disable_tool_calling;
        let mut permission_context = PermissionEvaluationContext::for_turn(
            workspace_id,
            thread_id,
            turn_id,
            permission_profile.clone(),
        );
        let mut retained_provider_history = retained_provider_history;
        let mut pending_dispatch = take_pending_dispatch(
            &mut retained_provider_history,
            turn_id,
            &mut permission_context,
        )?;
        if pending_dispatch.is_some() && !provider_tool_calling {
            return Err(ChatTurnError::Blocked(
                "pending command requires native tools".to_owned(),
            ));
        }
        let native_file_tool_capability = if provider_tool_calling {
            provider.native_file_tool_capability(model.as_str())
        } else {
            NativeFileToolCapability::unavailable(
                provider.name(),
                model.as_str(),
                "provider tool calling is disabled for this turn",
            )
        };
        let post_turn_model = model.clone();
        let post_turn_model_provider = provider.name().to_owned();
        let hook_context = AgentTurnHookContext::with_runtime_context(
            workspace_id,
            thread_id,
            turn_id,
            hook_runtime_context.clone(),
        );
        let user_input_text = user_message.text_content_lossy();

        let effective_policy_set = run_agent_turn_policy_hook_phase(
            hook_runtime.as_ref(),
            &hook_context,
            TurnPrePolicyHookInput::from_parts(
                user_input_text.clone(),
                Some(model.clone()),
                Some(provider.name().to_owned()),
            ),
        )
        .await
        .map_err(|error| {
            warn!(
                thread_id,
                turn_id,
                error_kind = error.kind(),
                "turn policy hook failed before prompt construction"
            );
            ChatTurnError::Terminal(error.safe_message().to_owned())
        })?;

        let effective_prompt_context_set = run_agent_turn_prompt_context_hook_phase(
            hook_runtime.as_ref(),
            &hook_context,
            &effective_policy_set,
            TurnPrePromptContextHookInput::from_parts(
                user_input_text.clone(),
                Some(model.clone()),
                Some(provider.name().to_owned()),
            ),
        )
        .await;

        let normalized_capabilities = normalize_turn_capabilities(capabilities);

        let mcp_materialization = if provider_tool_calling {
            match materialize_mcp_tooling(
                mcp_tool_provider.as_ref(),
                workspace_id,
                turn_id,
                normalized_capabilities.mcp_server_refs.as_slice(),
                normalized_capabilities.mcp_tool_refs.as_slice(),
            )
            .await
            {
                Ok(materialization) => materialization,
                Err(failure) => {
                    for diagnostic in &failure.diagnostics {
                        warn!(
                            thread_id,
                            turn_id,
                            reason = ?failure.reason,
                            code = diagnostic.code.as_str(),
                            diagnostic = diagnostic.message.as_str(),
                                                    "MCP turn projection preflight failed"
                        );
                    }
                    let accepted_capabilities = failure.accepted_capabilities.clone();
                    let mut rejected_capabilities = normalized_capabilities.rejected.clone();
                    rejected_capabilities.extend(failure.rejected_capabilities.clone());
                    emit_capability_resolution_events(
                        event_tx.as_ref(),
                        workspace_id,
                        thread_id,
                        turn_id,
                        accepted_capabilities.as_slice(),
                        rejected_capabilities.as_slice(),
                        &[],
                    )
                    .await?;
                    emit_mcp_resolution_diagnostics(
                        event_tx.as_ref(),
                        workspace_id,
                        thread_id,
                        turn_id,
                        failure.diagnostics.as_slice(),
                    )
                    .await?;
                    return Err(ChatTurnError::Blocked(failure.message));
                }
            }
        } else {
            AgentMcpMaterialization::default()
        };
        for diagnostic in &mcp_materialization.diagnostics {
            warn!(
                thread_id,
                turn_id,
                code = diagnostic.code.as_str(),
                diagnostic = diagnostic.message.as_str(),
                "MCP dynamic tool materialization reported diagnostic"
            );
        }
        let projected_mcp_availability = AgentMcpAvailability {
            available_mcp: mcp_materialization.available_mcp.clone(),
            blocked_mcp: mcp_materialization.blocked_mcp.clone(),
        };

        let skills_resolution = match skills::resolve_turn_skills_with_explicit_refs(
            input,
            normalized_capabilities.skill_refs.as_slice(),
            skill_catalog,
            readable_agent_skill_overlay(agent_skill_overlay, provider_tool_calling),
            &tool_loop_config.skills,
            workspace_skill_policies,
            &projected_mcp_availability,
        ) {
            Ok(resolution) => resolution,
            Err(error) => {
                warn!(
                    thread_id,
                    turn_id,
                    error = %format!("{error:#}"),
                                    "combined MCP and skill preflight failed while resolving skills"
                );
                let accepted_capabilities = mcp_materialization.accepted_capabilities.clone();
                let mut rejected_capabilities = normalized_capabilities.rejected.clone();
                rejected_capabilities.extend(mcp_materialization.rejected_capabilities.clone());
                emit_capability_resolution_events(
                    event_tx.as_ref(),
                    workspace_id,
                    thread_id,
                    turn_id,
                    accepted_capabilities.as_slice(),
                    rejected_capabilities.as_slice(),
                    &[],
                )
                .await?;
                emit_mcp_resolution_diagnostics(
                    event_tx.as_ref(),
                    workspace_id,
                    thread_id,
                    turn_id,
                    mcp_materialization.diagnostics.as_slice(),
                )
                .await?;
                return Err(ChatTurnError::Blocked(format!(
                    "combined MCP and skill preflight failed: {error:#}"
                )));
            }
        };
        if let Some(error) = skills_resolution.agent_overlay_error.as_deref() {
            warn!(
                workspace_id,
                thread_id,
                turn_id,
                error,
                "Agent skill overlay was rejected; continuing with ordinary skills only"
            );
        }

        if !skills_resolution.audit_events.is_empty() {
            emit_durable_event(
                event_tx.as_ref(),
                AgentDurableEvent::SkillAuditEvents {
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    events: skills_resolution
                        .audit_events
                        .iter()
                        .cloned()
                        .map(protocol_skill_audit_event)
                        .collect(),
                },
            )
            .await?;
        }

        let skill_capability_summary = resolve_skill_capability_summary(
            normalized_capabilities.skill_refs.as_slice(),
            &skills_resolution,
        );

        let unsupported_mcp_summary = if provider_tool_calling {
            TurnCapabilityResolutionSummary::default()
        } else {
            unsupported_mcp_capability_summary(
                normalized_capabilities.mcp_server_refs.as_slice(),
                normalized_capabilities.mcp_tool_refs.as_slice(),
            )
        };
        let mut accepted_capabilities = skill_capability_summary.accepted.clone();
        accepted_capabilities.extend(mcp_materialization.accepted_capabilities.clone());
        let mut rejected_capabilities = normalized_capabilities.rejected.clone();
        rejected_capabilities.extend(skill_capability_summary.rejected.clone());
        rejected_capabilities.extend(mcp_materialization.rejected_capabilities.clone());
        rejected_capabilities.extend(unsupported_mcp_summary.rejected);
        if !rejected_capabilities.is_empty() {
            emit_capability_resolution_events(
                event_tx.as_ref(),
                workspace_id,
                thread_id,
                turn_id,
                accepted_capabilities.as_slice(),
                rejected_capabilities.as_slice(),
                &[],
            )
            .await?;
            emit_mcp_resolution_diagnostics(
                event_tx.as_ref(),
                workspace_id,
                thread_id,
                turn_id,
                mcp_materialization.diagnostics.as_slice(),
            )
            .await?;
            return Err(ChatTurnError::Blocked(
                "combined MCP and skill preflight rejected one or more explicit capabilities"
                    .to_owned(),
            ));
        }

        if let Some(persistence_request) = mcp_materialization.persistence.clone() {
            let Some(mcp_tool_provider) = mcp_tool_provider.as_ref() else {
                return Err(ChatTurnError::Blocked(
                    "resolved MCP projection has no persistence owner".to_owned(),
                ));
            };
            let expected_manifest_hash = persistence_request.manifest_hash.clone();
            let expected_tool_count = persistence_request.bindings.len();
            let persisted = mcp_tool_provider
                .persist_mcp_projection(persistence_request)
                .await
                .map_err(|error| {
                    warn!(
                        thread_id,
                        turn_id,
                        error = %error,
                        "turn MCP projection persistence failed before provider start"
                    );
                    ChatTurnError::Blocked(format!(
                        "failed to persist resolved MCP projection: {error}"
                    ))
                })?;
            if persisted.turn_id != turn_id
                || persisted.manifest_hash != expected_manifest_hash
                || persisted.tool_count != expected_tool_count
            {
                return Err(ChatTurnError::Blocked(
                "persisted MCP projection acknowledgement did not match the resolved projection"
                    .to_owned(),
            ));
            }
        }

        emit_capability_resolution_events(
            event_tx.as_ref(),
            workspace_id,
            thread_id,
            turn_id,
            accepted_capabilities.as_slice(),
            rejected_capabilities.as_slice(),
            mcp_materialization.mcp_bindings.as_slice(),
        )
        .await?;
        emit_mcp_resolution_diagnostics(
            event_tx.as_ref(),
            workspace_id,
            thread_id,
            turn_id,
            mcp_materialization.diagnostics.as_slice(),
        )
        .await?;
        let capability_diagnostics =
            capability_manifest_diagnostics(rejected_capabilities.as_slice());

        let mut skills_prompt = normalize_optional_prompt(Some(skills_resolution.prompt.clone()));

        let task_materialization = if provider_tool_calling {
            materialize_task_tooling(
                task_tool_provider.as_ref(),
                workspace_id,
                thread_id,
                turn_id,
            )
            .await
        } else {
            TaskToolMaterialization::default()
        };
        for diagnostic in &task_materialization.diagnostics {
            warn!(
                thread_id,
                turn_id,
                diagnostic = diagnostic.as_str(),
                "task tool materialization reported diagnostic"
            );
        }
        let include_task_orchestration_policy = !task_materialization.bundles.is_empty();
        let include_html_policy = provider_tool_calling
            && skills_resolution.result.active.iter().any(|skill| {
                skill.definition.identity.source_kind == pioneer_skills::SkillSourceKind::System
                    && skill.definition.identity.owner.as_deref() == Some("pioneer")
                    && skill.definition.identity.slug == "html"
            });

        // agent domain root execution admission is part of Agent response
        // admission, not an optional consequence of native tool calling. The
        // provider materializes the durable responding execution here even for a
        // model/backend that cannot receive tools, and any admission failure must
        // stop before the first external provider request.
        let resolved_skill_bindings =
            skills::to_turn_skill_bindings(&skills_resolution.result.active, &[]);
        let turn_tool_materialization = materialize_turn_tooling(
            turn_tool_provider.as_ref(),
            workspace_id,
            thread_id,
            turn_id,
            &resolved_skill_bindings,
        )
        .await
        .map_err(|error| {
            ChatTurnError::Terminal(format!(
                "failed to admit durable Agent execution before provider start: {error}"
            ))
        })?;
        for diagnostic in &turn_tool_materialization.diagnostics {
            warn!(
                thread_id,
                turn_id,
                diagnostic = diagnostic.as_str(),
                "turn tool materialization reported diagnostic"
            );
        }

        if !provider_tool_calling {
            if !agent_skill_overlay.is_empty() && recovery.is_some() {
                return Err(ChatTurnError::Terminal(
                    "pinned Agent skills cannot be recovered without native tool calling"
                        .to_owned(),
                ));
            }
            // An empty native skill resolution also completes a selected plugin's
            // preparation. Confirm it before provider execution, as in the tool path.
            emit_turn_skills_resolved_event(
                event_tx.as_ref(),
                thread_id,
                turn_id,
                resolved_skill_bindings,
                !agent_skill_overlay.is_empty() || turn_tool_provider.is_some(),
            )
            .await?;

            let _effective_tool_bundle_set = run_agent_turn_tool_materialization_hook_phase(
                hook_runtime.as_ref(),
                &hook_context,
                &effective_policy_set,
                &effective_prompt_context_set,
                Vec::new(),
                tool_bundle_artifacts.as_ref(),
                provider_tool_calling,
            )
            .await
            .map_err(|error| {
                warn!(
                    thread_id,
                    turn_id,
                    error_kind = error.kind(),
                    "turn tool materialization hook failed before prompt construction"
                );
                ChatTurnError::Terminal("turn tool materialization hook failed".to_owned())
            })?;

            let effective_prompt_section_set = run_agent_turn_prompt_compile_hook_phase(
                hook_runtime.as_ref(),
                &hook_context,
                &effective_policy_set,
                &effective_prompt_context_set,
                Vec::new(),
                TurnPrePromptCompileHookInput::from_parts(false, Vec::new()),
            )
            .await
            .map_err(|error| {
                warn!(
                    thread_id,
                    turn_id,
                    error_kind = error.kind(),
                    "turn prompt section hook failed before prompt construction"
                );
                ChatTurnError::Terminal("turn prompt section hook failed".to_owned())
            })?;
            let prompt_sections =
                prompt_sections_for_compile_from_hook_sections(&effective_prompt_section_set)?;
            let prior_visible_assistant_text =
                prior_visible_assistant_text_for_execution_continuation(history.as_slice());
            let prompt_runtime_sections = runtime_sections_with_execution_continuation_context(
                prompt_sections.runtime_sections.as_slice(),
                execution_window_index,
                execution_checkpoint_context.as_ref(),
                prior_visible_assistant_text.as_deref(),
                turn_tool_materialization.initiating_thread_id.as_deref(),
            );
            let prompt_runtime_sections = runtime_sections_with_artifact_reference_policy(
                prompt_runtime_sections,
                history_or_prompt_context_has_artifact_refs(
                    history.as_slice(),
                    &effective_prompt_context_set,
                ),
            )?;
            let prompt_runtime_sections = append_native_filesystem_capability_section(
                prompt_runtime_sections,
                &native_file_tool_capability,
                filesystem_prompt_snapshot.as_ref(),
            )?;

            let initial_instruction_plan =
                compile_agent_instruction_delivery_plan_with_prompt_root(
                    tool_loop_config.computer_use.runtime_home_dir.as_path(),
                    skills_prompt.clone(),
                    None,
                    prompt_runtime_sections.as_slice(),
                    &permission_profile,
                    include_task_orchestration_policy,
                    false,
                    include_html_policy,
                    false,
                    false,
                    continue_generation_hint,
                    turn_tool_materialization.initiating_thread_id.as_deref(),
                    thread_id,
                    turn_id,
                )?;

            let governing_sources =
                saved_prompt_sources(&initial_instruction_plan, &retained_provider_history)?;
            let governing_documents =
                saved_governing_documents(&initial_instruction_plan, &retained_provider_history)?;
            let initial_instruction_plan = freeze_governing_documents(
                initial_instruction_plan,
                &governing_documents,
                &governing_sources,
            )?;
            run_noop_agent_turn_hook_phase(
                hook_runtime.as_ref(),
                &hook_context,
                HookPhase::TurnPostPromptCompile,
                &effective_policy_set,
                &effective_prompt_context_set,
            )
            .await;

            emit_durable_event(
                event_tx.as_ref(),
                AgentDurableEvent::PromptManifestCompiled {
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    manifest: prompt_manifest_from_bundle(
                        &initial_instruction_plan.bundle,
                        &EffectiveTurnPromptManifestHookMetadata::combined(
                            effective_prompt_context_set.manifest_metadata(),
                            effective_prompt_section_set.manifest_metadata(),
                        ),
                        capability_diagnostics.as_slice(),
                    ),
                },
            )
            .await?;

            let (context, metadata) =
                prepare_context_metadata(&initial_instruction_plan, &history, turn_context);
            user_message.application_context = Some(metadata);
            prepare_turn_input_projection(
                &mut user_message,
                &context,
                &retained_provider_history,
                event_tx.as_ref(),
                workspace_id,
                thread_id,
                turn_id,
            )
            .await?;

            let recovered_prompt = recovered_system_snapshot(&retained_provider_history)?;
            let compiled_prompt =
                if saved_system_matches_schemas(&retained_provider_history, &None)? {
                    recovered_prompt
                } else {
                    Some(compiled_prompt_payload_from_delivery_plan(
                        &initial_instruction_plan,
                    ))
                };
            persist_system_snapshot(
                &compiled_prompt,
                event_tx.as_ref(),
                workspace_id,
                thread_id,
                turn_id,
                message_item_id,
                &None,
                &[],
                false,
                None,
            )
            .await?;
            let mut continuation_history = Vec::new();
            append_recovered_provider_history(
                &mut continuation_history,
                retained_provider_history.clone(),
            );
            // Standard execution appends current input after history; continuation
            // observations must follow that input rather than preceding it.
            let continuation = prepare_continuation_context(
                &initial_instruction_plan,
                &retained_provider_history,
                event_tx.as_ref(),
                workspace_id,
                thread_id,
                turn_id,
            )
            .await?;
            continuation_history.extend(continuation);
            let result = execute_standard_provider_response(
                context_session,
                provider,
                model,
                history,
                user_message.clone(),
                reasoning,
                compiled_prompt,
                false,
                force_non_stream,
                workspace_id,
                thread_id,
                turn_id,
                initial_thinking_item_id.as_str(),
                message_item_id,
                tool_loop_config.provider,
                continuation_history,
                event_tx.clone(),
            )
            .await;

            match result {
                Ok(assistant_text) => {
                    let summary = AgentTurnPostTurnSummary::succeeded_with_model(
                        Some(post_turn_model.clone()),
                        Some(post_turn_model_provider.clone()),
                        extract_post_turn_user_text(input),
                        assistant_text,
                        Vec::new(),
                        Vec::new(),
                    );
                    return Ok(ChatTurnOutcome::Completed {
                        post_turn_dispatch: Some(AgentTurnPostTurnHookDispatch::new(
                            hook_context,
                            effective_policy_set,
                            effective_prompt_context_set,
                            summary,
                        )),
                    });
                }
                Err(error) => {
                    return Err(with_post_turn_failure_dispatch(
                        error,
                        hook_context,
                        effective_policy_set,
                        effective_prompt_context_set,
                        extract_user_text(input),
                        String::new(),
                        Vec::new(),
                        Vec::new(),
                    ));
                }
            }
        }

        let mut skill_tool_materialization = skill_tools::materialize_skill_tooling(
            &skills_resolution.runtime_plan,
            &tool_loop_config.skills,
        );

        if let Some(provider) = &turn_tool_provider {
            skill_tools::guard_skill_tooling(
                &mut skill_tool_materialization,
                &skills_resolution.runtime_plan,
                provider.clone(),
                TurnToolContext {
                    workspace_id: workspace_id.into(),
                    thread_id: thread_id.into(),
                    turn_id: turn_id.into(),
                },
            );
        }

        for excluded in &skill_tool_materialization.excluded_tools {
            warn!(
                thread_id,
                turn_id,
                tool_name = excluded.canonical_tool_name.as_str(),
                reason = excluded.reason.as_str(),
                "excluded invalid skill runtime tool; continuing turn"
            );
        }
        for diagnostic in &skill_tool_materialization.policy_diagnostics {
            warn!(
                thread_id,
                turn_id,
                tool_name = diagnostic.canonical_tool_name.as_str(),
                diagnostics = ?diagnostic.diagnostics,
                            "dynamic skill tool output policy was narrowed"
            );
        }

        let mut tool_bundle_contributions = Vec::new();
        tool_bundle_contributions.extend(tool_bundle_contributions_from_bundles(
            "skill",
            "skill.runtime",
            SKILL_TOOL_BUNDLE_PRIORITY,
            skill_tool_materialization.bundles.clone(),
        ));
        tool_bundle_contributions.extend(tool_bundle_contributions_from_bundles(
            "mcp",
            "mcp.runtime",
            MCP_TOOL_BUNDLE_PRIORITY,
            mcp_materialization.bundles.clone(),
        ));
        tool_bundle_contributions.extend(tool_bundle_contributions_from_bundles(
            "turn",
            "turn.runtime",
            TURN_TOOL_BUNDLE_PRIORITY,
            turn_tool_materialization.bundles.clone(),
        ));
        tool_bundle_contributions.extend(tool_bundle_contributions_from_bundles(
            "task",
            "task.runtime",
            TASK_TOOL_BUNDLE_PRIORITY,
            task_materialization.bundles.clone(),
        ));
        let effective_tool_bundle_set = run_agent_turn_tool_materialization_hook_phase(
            hook_runtime.as_ref(),
            &hook_context,
            &effective_policy_set,
            &effective_prompt_context_set,
            tool_bundle_contributions,
            tool_bundle_artifacts.as_ref(),
            provider_tool_calling,
        )
        .await
        .map_err(|error| {
            warn!(
                thread_id,
                turn_id,
                error_kind = error.kind(),
                "turn tool materialization hook failed before tool runtime construction"
            );
            ChatTurnError::Terminal("turn tool materialization hook failed".to_owned())
        })?;

        let extension_bundles = effective_tool_bundle_set.bundles().to_vec();

        let runtime_environment = runtime_environment.into_iter().collect::<BTreeMap<_, _>>();
        let tools = match build_tools_with_environment_and_security_snapshot(
            workdir.clone(),
            turn_id.to_owned(),
            permission_context.clone(),
            tool_loop_config.web.clone(),
            tool_loop_config.computer_use.clone(),
            extension_bundles,
            runtime_environment.clone(),
            execution_security_snapshot.clone(),
        ) {
            Ok(tools) => tools,
            Err(error) => {
                warn!(
                    thread_id,
                    turn_id,
                    error = %error,
                    "failed to build tool runtime with extensions; continuing with built-ins only"
                );
                build_tools_with_environment_and_security_snapshot(
                    workdir.clone(),
                    turn_id.to_owned(),
                    permission_context.clone(),
                    tool_loop_config.web.clone(),
                    tool_loop_config.computer_use.clone(),
                    Vec::new(),
                    runtime_environment,
                    execution_security_snapshot.clone(),
                )
                .unwrap_or_else(|_| {
                    build_builtin_tools_with_security_snapshot(
                        workdir.clone(),
                        turn_id.to_owned(),
                        permission_context.clone(),
                        tool_loop_config.web.clone(),
                        tool_loop_config.computer_use.clone(),
                        execution_security_snapshot,
                    )
                })
            }
        }
        .with_permission_approval_broker(permission_approval_broker);

        turn_control.completion.retain_shell(tools.shell.clone());

        // One trusted provider capability decision owns native filesystem-tool
        // visibility for this turn.  Apply it before tool visibility so the core tools,
        // request_tools catalog and final provider schema cannot diverge.
        tools
            .router
            .set_blocked_tool_names(native_file_tool_blocked_names(&native_file_tool_capability));
        tools
            .router
            .set_native_patch_wire_shape(native_file_tool_capability.patch_shape);

        skill_tool_materialization
            .bind_function_proxy_runtime(tools.router.clone(), tools.runtime.clone())
            .await;

        let runtime = tools.runtime.clone();
        let router = tools.router.clone();

        let runtime_tool_index = Arc::new(
            skills_resolution
                .runtime_plan
                .tools
                .iter()
                .map(|descriptor| (descriptor.canonical_tool_name.clone(), descriptor.clone()))
                .collect::<HashMap<_, _>>(),
        );

        let runtime_recheck_policy = pioneer_skills::RuntimeExecutionRecheckPolicy {
            runtime_recheck_on_tool_call: tool_loop_config
                .skills
                .dependencies
                .runtime_recheck_on_tool_call,
            security: pioneer_skills::SkillSecurityPolicy {
                allow_untrusted_install: tool_loop_config.skills.security.allow_untrusted_install,
                min_trust_for_shell_tools: tool_loop_config
                    .skills
                    .security
                    .min_trust_for_shell_tools
                    .clone(),
                min_trust_for_http_tools: tool_loop_config
                    .skills
                    .security
                    .min_trust_for_http_tools
                    .clone(),
                min_trust_for_function_proxy_tools: tool_loop_config
                    .skills
                    .security
                    .min_trust_for_function_proxy_tools
                    .clone(),
                max_install_archive_bytes: tool_loop_config
                    .skills
                    .security
                    .max_install_archive_bytes,
                max_install_file_bytes: tool_loop_config.skills.security.max_install_file_bytes,
            },
        };

        let mut observation_change_reason = if execution_checkpoint_context.is_some() {
            "restore"
        } else {
            "initial_runtime_selection"
        };
        let mut requested_tool_names = restored_requested_tool_names(
            execution_checkpoint_context.as_ref(),
            workspace_id,
            thread_id,
            turn_id,
        );
        let mut tool_disclosure_order = restored_tool_disclosure_order(
            &retained_provider_history,
            workspace_id,
            thread_id,
            turn_id,
        );
        let recovered_requests = restored_request_tools_results(
            &retained_provider_history,
            workspace_id,
            thread_id,
            turn_id,
        );
        let mut recovered_names = Vec::new();
        for result in &recovered_requests {
            apply_request_tools_visibility_expansion(&mut recovered_names, result, router.as_ref());
            for name in result.already_visible.values().flatten() {
                if router.find_spec(name).is_some() && !recovered_names.contains(name) {
                    recovered_names.push(name.clone());
                }
            }
        }
        // Results after the last proposal win over an older checkpoint fallback.
        // Keep the snapshot's surviving prefix; never treat it as delivery ACK.
        if !tool_disclosure_order.is_empty() {
            for name in &recovered_names {
                if !tool_disclosure_order.contains(name) {
                    tool_disclosure_order.push(name.clone());
                }
            }
        }
        for name in &recovered_names {
            if !requested_tool_names.contains(name) {
                requested_tool_names.push(name.clone());
            }
        }
        let mut restored_visible_names = tool_disclosure_order.clone();
        restored_visible_names.extend(requested_tool_names.iter().cloned());
        let initial_visibility =
            router.compute_final_visible_tools(&router.core_tool_names(), &restored_visible_names);
        requested_tool_names.retain(|name| initial_visibility.visible_tools.contains(name));

        warn_final_visible_tool_diagnostics(
            thread_id,
            turn_id,
            initial_visibility.diagnostics.as_slice(),
        );

        let read_skill_is_visible = initial_visibility
            .visible_tools
            .iter()
            .any(|tool_name| tool_name == "read_skill");
        let exposed_agent_overlay = if skills_resolution.agent_overlay_error.is_none()
            && agent_skill_cards_have_read_path(agent_skill_overlay, read_skill_is_visible)
        {
            readable_agent_skill_overlay(agent_skill_overlay, provider_tool_calling)
        } else {
            if skills_resolution.agent_overlay_error.is_none() && !agent_skill_overlay.is_empty() {
                let base_resolution = skills::resolve_turn_skills_with_explicit_refs(
                    input,
                    normalized_capabilities.skill_refs.as_slice(),
                    skill_catalog,
                    &[],
                    &tool_loop_config.skills,
                    workspace_skill_policies,
                    &projected_mcp_availability,
                )
                .map_err(|error| {
                    ChatTurnError::Terminal(format!(
                        "failed to rebuild ordinary skills after Agent read_skill was unavailable: \
                     {error:#}"
                    ))
                })?;
                skills_prompt = normalize_optional_prompt(Some(base_resolution.prompt));
                warn!(
                    workspace_id,
                    thread_id,
                    turn_id,
                    "read_skill was absent from the final native tool plan; Agent cards were removed"
                );
            }
            &[]
        };

        if recovery.is_some() && !agent_skill_overlay.is_empty() && exposed_agent_overlay.is_empty()
        {
            return Err(ChatTurnError::Terminal(
                "pinned Agent skills are unavailable in the recovered turn's final tool plan"
                    .to_owned(),
            ));
        }

        let include_threads_policy = native_threads_policy_available(
            &skills_resolution,
            skills_prompt.as_deref(),
            &router.available_tool_names(),
            &initial_visibility.visible_tools,
            &permission_profile,
        );

        emit_turn_skills_resolved_event(
            event_tx.as_ref(),
            thread_id,
            turn_id,
            if exposed_agent_overlay.is_empty() {
                resolved_skill_bindings
            } else {
                skills::to_turn_skill_bindings(
                    &skills_resolution.result.active,
                    exposed_agent_overlay,
                )
            },
            !agent_skill_overlay.is_empty() || turn_tool_provider.is_some(),
        )
        .await?;

        let mut effective_prompt_section_set = run_agent_turn_prompt_compile_hook_phase(
            hook_runtime.as_ref(),
            &hook_context,
            &effective_policy_set,
            &effective_prompt_context_set,
            Vec::new(),
            TurnPrePromptCompileHookInput::from_parts(
                provider_tool_calling,
                hook_tool_names_from_strings(initial_visibility.visible_tools.as_slice()),
            ),
        )
        .await
        .map_err(|error| {
            warn!(
                thread_id,
                turn_id,
                error_kind = error.kind(),
                "turn prompt section hook failed before prompt construction"
            );
            ChatTurnError::Terminal("turn prompt section hook failed".to_owned())
        })?;

        let prompt_sections =
            prompt_sections_for_compile_from_hook_sections(&effective_prompt_section_set)?;
        let prior_visible_assistant_text =
            prior_visible_assistant_text_for_execution_continuation(history.as_slice());
        let prompt_runtime_sections = runtime_sections_with_execution_continuation_context(
            prompt_sections.runtime_sections.as_slice(),
            execution_window_index,
            execution_checkpoint_context.as_ref(),
            prior_visible_assistant_text.as_deref(),
            turn_tool_materialization.initiating_thread_id.as_deref(),
        );
        let prompt_runtime_sections = runtime_sections_with_artifact_reference_policy(
            prompt_runtime_sections,
            history_or_prompt_context_has_artifact_refs(
                history.as_slice(),
                &effective_prompt_context_set,
            ),
        )?;
        let mut prompt_runtime_sections = append_native_filesystem_capability_section(
            prompt_runtime_sections,
            &native_file_tool_capability,
            filesystem_prompt_snapshot.as_ref(),
        )?;

        let initial_instruction_plan = compile_agent_instruction_delivery_plan_with_prompt_root(
            tool_loop_config.computer_use.runtime_home_dir.as_path(),
            skills_prompt.clone(),
            None,
            prompt_runtime_sections.as_slice(),
            &permission_profile,
            include_task_orchestration_policy,
            include_threads_policy,
            include_html_policy,
            true,
            router.find_spec("cua_get_window_state").is_some(),
            continue_generation_hint,
            turn_tool_materialization.initiating_thread_id.as_deref(),
            thread_id,
            turn_id,
        )?;

        let governing_sources =
            saved_prompt_sources(&initial_instruction_plan, &retained_provider_history)?;
        let governing_documents =
            saved_governing_documents(&initial_instruction_plan, &retained_provider_history)?;
        let initial_instruction_plan = freeze_governing_documents(
            initial_instruction_plan,
            &governing_documents,
            &governing_sources,
        )?;
        run_noop_agent_turn_hook_phase(
            hook_runtime.as_ref(),
            &hook_context,
            HookPhase::TurnPostPromptCompile,
            &effective_policy_set,
            &effective_prompt_context_set,
        )
        .await;

        emit_durable_event(
            event_tx.as_ref(),
            AgentDurableEvent::PromptManifestCompiled {
                thread_id: thread_id.to_owned(),
                turn_id: turn_id.to_owned(),
                manifest: prompt_manifest_from_bundle(
                    &initial_instruction_plan.bundle,
                    &EffectiveTurnPromptManifestHookMetadata::combined(
                        effective_prompt_context_set.manifest_metadata(),
                        effective_prompt_section_set.manifest_metadata(),
                    ),
                    capability_diagnostics.as_slice(),
                ),
            },
        )
        .await?;

        let mut visible_tool_names = initial_visibility.visible_tools;
        let mut compiled_memory_tool_names = visible_tool_names
            .iter()
            .filter(|name| pioneer_tools::MEMORY_DOMAIN_TOOL_NAMES.contains(&name.as_str()))
            .cloned()
            .collect::<BTreeSet<_>>();

        let pending_tool_ui = Arc::new(Mutex::new(HashMap::<String, PendingToolUiState>::new()));

        let mut tool_event_rx = tools
            .event_bus
            .take_durable_receiver()
            .expect("native chat owns the tool lifecycle durable receiver");

        let mut tool_progress_rx = tools.event_bus.subscribe();

        let event_tx_for_tools = event_tx.clone();
        let tool_ui_for_events = pending_tool_ui.clone();
        let workspace_id_for_tools = workspace_id.to_owned();
        let thread_id_for_tools = thread_id.to_owned();
        let turn_id_for_tools = turn_id.to_owned();

        let tool_event_forwarder = tokio::spawn(async move {
            let mut durable_open = true;
            while durable_open {
                tokio::select! {
                    biased;
                    event = tool_event_rx.recv(), if durable_open => {
                        match event {
                            Some(envelope) => {
                                let result = envelope.correlation.scope(tooling::forward_tool_event_to_agent(
                                    envelope.event.clone(),
                                    &event_tx_for_tools,
                                    tool_ui_for_events.clone(),
                                    workspace_id_for_tools.as_str(),
                                    thread_id_for_tools.as_str(),
                                    turn_id_for_tools.as_str(),
                                ))
                                .await;
                                envelope.acknowledge(
                                    result
                                        .as_ref()
                                        .map(|()| ())
                                        .map_err(ToString::to_string),
                                );
                                result?;
                            }
                            None => durable_open = false,
                        }
                    }
                    event = tool_progress_rx.recv() => {
                        match event {
                            Ok(event)
                                if matches!(
                                    &event.payload,
                                    ToolEventPayload::Heartbeat
                                ) =>
                            {
                                tooling::forward_tool_event_to_agent(
                                    event,
                                    &event_tx_for_tools,
                                    tool_ui_for_events.clone(),
                                    workspace_id_for_tools.as_str(),
                                    thread_id_for_tools.as_str(),
                                    turn_id_for_tools.as_str(),
                                )
                                .await?;
                            }
                            Ok(_) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => {}
                        }
                    }
                }
            }
            Ok::<(), AgentEventHubError>(())
        });

        let include_artifact_reference_policy = history_or_prompt_context_has_artifact_refs(
            history.as_slice(),
            &effective_prompt_context_set,
        );

        let mut messages = history
            .into_iter()
            .filter(|message| message.role != pioneer_provider::Role::System)
            .collect::<Vec<_>>();
        let mut active_compiled_prompt = Some(compiled_prompt_payload_from_delivery_plan(
            &initial_instruction_plan,
        ));

        let (context, metadata) =
            prepare_context_metadata(&initial_instruction_plan, &messages, turn_context);
        user_message.application_context = Some(metadata);
        prepare_turn_input_projection(
            &mut user_message,
            &context,
            &retained_provider_history,
            event_tx.as_ref(),
            workspace_id,
            thread_id,
            turn_id,
        )
        .await?;
        let mut continuation_provider_history = retained_provider_history;
        if !continuation_provider_history
            .iter()
            .any(|entry| is_turn_input_projection(&entry.message))
        {
            continuation_provider_history.push(RetainedProviderHistoryMessage {
                pending_approval: None,
                sequence: 0,
                message: user_message.clone(),
            });
        }
        messages.push(user_message);
        let mut next_provider_history_sequence =
            next_retained_provider_history_sequence(&continuation_provider_history);
        append_recovered_provider_history(&mut messages, continuation_provider_history.clone());
        if pending_dispatch.is_none()
            && let Some(continuation) = prepare_continuation_context(
                &initial_instruction_plan,
                &continuation_provider_history,
                event_tx.as_ref(),
                workspace_id,
                thread_id,
                turn_id,
            )
            .await?
        {
            retain_provider_history_message(
                &mut continuation_provider_history,
                &mut next_provider_history_sequence,
                &continuation,
            );
            messages.push(continuation);
        }

        let mut tool_declarations = restored_sent_tool_declarations(
            &continuation_provider_history,
            workspace_id,
            thread_id,
            turn_id,
        );
        let keeps_disabled_schemas =
            context_session.is_some() && provider.keeps_tools_when_disabled(&model);
        let confirmed = confirmed_tool_snapshot(
            &continuation_provider_history,
            workspace_id,
            thread_id,
            turn_id,
        );
        let mut sent_tool_schemas: Vec<String> = confirmed
            .and_then(|metadata| serde_json::from_value(metadata["sent_tool_schemas"].clone()).ok())
            .unwrap_or_default();
        let mut sent_tool_prompt: Option<CompiledPromptPayload> =
            confirmed.and_then(|metadata| serde_json::from_value(metadata["system"].clone()).ok());
        let mut recovered_system_pending =
            recovered_system_snapshot(&continuation_provider_history)?;
        let mut pending_retry_instruction: Option<String> = None;
        let mut applied_retry_instruction: Option<String> = None;
        let mut observed_review_required_signatures = BTreeSet::<String>::new();
        let mut observed_terminal_task_outcomes = continuation_provider_history
            .iter()
            .flat_map(|entry| crate::task_observation::saved_observations(&entry.message))
            .collect::<BTreeSet<_>>();
        let window_budget = &tool_loop_config.execution_windows.window;
        let mut tool_loop_guard = ToolLoopGuard::new_execution_window(
            window_budget.clone(),
            tool_loop_final_answer_instruction(),
        );
        let mut tool_retry_controller = ToolRetryController::new(tool_loop_config.retry.clone());
        let restored_no_progress_state = execution_checkpoint_context
            .as_ref()
            .map(|context| context.payload.tool_no_progress.clone())
            .unwrap_or_default();
        let mut tool_no_progress_guard = ToolNoProgressGuard::from_checkpoint(
            ToolNoProgressGuardConfig::default(),
            restored_no_progress_state,
        );
        let mut tool_retry_lifecycle = ToolRetryLifecycleTracker::default();
        let mut task_mutation_finalization_guard = TaskMutationFinalizationGuard::default();
        let mut post_turn_assistant_text = String::new();
        let mut post_turn_tool_events = Vec::new();
        let mut post_turn_domain_events = Vec::new();
        let mut window_stats = ChatExecutionWindowStats::new(execution_window_index);
        emit_execution_window_started(
            workspace_id,
            thread_id,
            turn_id,
            &window_stats,
            &turn_control,
            event_tx.as_ref(),
        )
        .await?;

        let mut pending_completed: Option<CanonicalProviderRoundEnvelope> = None;
        let turn_result: Result<AgentProviderLoopOutcome, (ChatTurnError, String)> = async {
        let mut current_thinking_id = initial_thinking_item_id;
        let mut last_provider_reasoning_id: Option<String> = None;
        let mut consecutive_rejected_no_tool_rounds = 0usize;
        let mut task_gate_query_failures = 0usize;
        let parent_context=TaskTurnContext{workspace_id:workspace_id.to_owned(),thread_id:thread_id.to_owned(),turn_id:turn_id.to_owned()};
        let mut observed_parent_input=std::collections::HashSet::new();

        loop {
            if let Some(envelope) = pending_completed.take() {
                provider::persist_completed_response(event_tx.as_ref(), thread_id, turn_id, &envelope)
                    .await.map_err(|error| (error, current_thinking_id.clone()))?;
                retain_provider_history_message(
                    &mut continuation_provider_history, &mut next_provider_history_sequence,
                    &envelope.message,
                );
            }
            retain_agent_attachment_messages(&mut messages);

            // Resume directly at the existing dispatch boundary. Never ask the
            // model to regenerate a command or write the same assistant twice.
            let resuming = pending_dispatch.is_some();
            let (round_id, resolved_tool_calls, observed_attempt_parent, result_input_room, mut round_results) =
                if let Some(dispatch) = pending_dispatch.take() {
                    (dispatch.round_id, dispatch.calls, dispatch.parent_operation_id, None, dispatch.completed)
                } else {
            let task_gate_snapshot = match attached_task_finalization_snapshot(
                task_tool_provider.as_ref(),
                workspace_id,
                thread_id,
                turn_id,
            )
            .await
            {
                Ok(snapshot) => {
                    task_gate_query_failures = 0;
                    snapshot
                }
                Err(error) => {
                    task_gate_query_failures = task_gate_query_failures.saturating_add(1);
                    if task_gate_query_failures >= 3 {
                        return Err((
                            ChatTurnError::Blocked(format!(
                                "attached task finalization remains unavailable after bounded retries: {error}"
                            )),
                            current_thinking_id.clone(),
                        ));
                    }
                    let message = format!(
                        "Attached task state could not be read safely ({task_gate_query_failures}/3); retrying before finalization: {error}"
                    );
                    send_reasoning_completed(
                        workspace_id,
                        thread_id,
                        turn_id,
                        current_thinking_id.as_str(),
                        "",
                        event_tx.as_ref(),
                    )
                    .await
                    .map_err(|error| (error, current_thinking_id.clone()))?;
                    messages.push(ChatMessage::user(message));
                    current_thinking_id = start_reasoning_item(
                        workspace_id,
                        thread_id,
                        turn_id,
                        event_tx.as_ref(),
                    )
                    .await
                    .map_err(|error| (error, current_thinking_id.clone()))?;
                    continue;
                }
            };

            if task_gate_snapshot.as_ref().is_some_and(|snapshot| !snapshot.pending.is_empty() ||
                !snapshot.review_required.is_empty() || !snapshot.terminal.is_empty()){
                append_parent_input(task_tool_provider.as_ref(),&parent_context,&mut observed_parent_input,&mut messages)
                    .await.map_err(|e|(ChatTurnError::Blocked(e),current_thinking_id.clone()))?;
            }

            let review_observation = task_gate_snapshot
                .as_ref()
                .and_then(|snapshot| render_review_required_snapshot(snapshot.review_required.as_slice()));
            if let Some(observation) = review_observation {
                sync_review_action_tools_to_observations(
                    &mut visible_tool_names,
                    observation.observations.as_slice(),
                    &requested_tool_names,
                );
                    apply_review_required_tools_to_visible_tools(
                        &mut visible_tool_names,
                        observation.observations.as_slice(),
                        router.as_ref(),
                    );
                let has_new_signature = observation
                    .signatures
                    .iter()
                    .any(|signature| !observed_review_required_signatures.contains(signature));
                if has_new_signature {
                    observed_review_required_signatures.extend(observation.signatures.clone());
                    let event_item_id = generate_id(TURN_ITEM_ID_LEN);
                    emit_durable_event(
                        event_tx.as_ref(),
                        AgentDurableEvent::ItemCompleted {
                            notification: ItemCompletedNotification {
                                workspace_id: workspace_id.to_owned(),
                                thread_id: thread_id.to_owned(),
                                turn_id: turn_id.to_owned(),
                                item: TurnItem::SystemEvent {
                                    id: event_item_id,
                                    level: pioneer_protocol::SystemEventLevel::Info,
                                    message: observation.message.clone(),
                                    code: Some("task.review_required.observed".to_owned()),
                                    details: Some(observation.details),
                                },
                            },
                        },
                    )
                    .await
                    .map_err(|error| (error, current_thinking_id.clone()))?;
                    messages.push(ChatMessage::user(observation.message));
                }
            } else {
                sync_review_action_tools_to_observations(
                    &mut visible_tool_names,
                    &[],
                    &requested_tool_names,
                );
            }

            if let Some(observation) = task_gate_snapshot.as_ref().and_then(|snapshot| {
                render_terminal_snapshot(snapshot.terminal.as_slice(), &observed_terminal_task_outcomes)
            })
            {
                let message = persist_terminal_task_observation(
                    observation, event_tx.as_ref(), workspace_id, thread_id, turn_id,
                ).await.map_err(|error| (error, current_thinking_id.clone()))?;
                observed_terminal_task_outcomes.extend(crate::task_observation::saved_observations(&message));
                retain_provider_history_message(
                    &mut continuation_provider_history, &mut next_provider_history_sequence, &message,
                );
                messages.push(message);
            }

            let round_plan = tool_loop_guard.begin_provider_round().map_err(|message| {
                (
                    ChatTurnError::Terminal(message),
                    current_thinking_id.clone(),
                )
            })?;

            if round_plan.action == ToolLoopRoundAction::RequestContinuation {
                let budget_exceeded = round_plan.budget_exceeded.clone().ok_or_else(|| {
                    (
                        ChatTurnError::Terminal(
                            "execution window continuation missing budget details".to_owned(),
                        ),
                        current_thinking_id.clone(),
                    )
                })?;
                emit_tool_loop_budget_exceeded(
                    &budget_exceeded,
                    workspace_id,
                    thread_id,
                    turn_id,
                    event_tx.as_ref(),
                )
                .await
                .map_err(|error| (agent_event_error(error), current_thinking_id.clone()))?;
                send_reasoning_completed(
                    workspace_id,
                    thread_id,
                    turn_id,
                    current_thinking_id.as_str(),
                    "",
                    event_tx.as_ref(),
                )
                .await
                .map_err(|error| (error, current_thinking_id.clone()))?;
                let continuation = build_budget_execution_window_continuation(
                    workspace_id,
                    thread_id,
                    turn_id,
                    input,
                    post_turn_model.as_str(),
                    post_turn_model_provider.as_str(),
                    &window_stats,
                    &budget_exceeded,
                    tool_no_progress_guard.checkpoint_state(),
                    &requested_tool_names,
                );
                emit_execution_window_exhausted_and_checkpointed(
                    workspace_id,
                    thread_id,
                    turn_id,
                    &window_stats,
                    &continuation,
                    event_tx.as_ref(),
                )
                .await
                .map_err(|error| (error, current_thinking_id.clone()))?;
                return Ok(AgentProviderLoopOutcome::NeedsContinuation(continuation));
            }

            if let Some(instruction) = round_plan.final_instruction.clone() {
                if let Some(budget_exceeded) = round_plan.budget_exceeded.as_ref() {
                    emit_tool_loop_budget_exceeded(
                        budget_exceeded,
                        workspace_id,
                        thread_id,
                        turn_id,
                        event_tx.as_ref(),
                    )
                    .await
                    .map_err(|error| (agent_event_error(error), current_thinking_id.clone()))?;
                }
                let next_retry_instruction = normalize_optional_prompt(Some(instruction));
                if next_retry_instruction != applied_retry_instruction {
                    if let Some(text) = next_retry_instruction.as_ref() {
                        let mut message = ChatMessage::user(text.clone());
                        let item = format!("runtime-context:{next_provider_history_sequence}");
                        persist_runtime_message(event_tx.as_ref(), workspace_id, thread_id, turn_id,
                            &item, RUNTIME_CONTEXT, &mut message).await
                            .map_err(|error| (error, current_thinking_id.clone()))?;
                        retain_provider_history_message(&mut continuation_provider_history,
                            &mut next_provider_history_sequence, &message);
                        messages.push(message);
                    }
                    applied_retry_instruction = next_retry_instruction.clone();
                }
                pending_retry_instruction = next_retry_instruction;
            }

            // Candidate readiness controls calls, not continued disclosure of
            // an already exposed schema. Policy blocks/deletions still remove
            // definitions immediately, and definitions always use current specs.
                let available = router.available_tool_names();
                visible_tool_names.retain(|name| available.contains(name));
                router.set_model_visible_tools(&visible_tool_names).await;
                reconcile_tool_disclosure_order(
                    &mut tool_disclosure_order, &visible_tool_names, &available,
                );
            let tool_definitions = if round_plan.tools_enabled || keeps_disabled_schemas {
                let definitions = tool_disclosure_order.iter()
                    .filter_map(|name| router.find_spec(name))
                    .map(|configured| native_provider_tool_definition(
                        configured.spec.clone(), &native_file_tool_capability,
                    ))
                    .collect::<Vec<_>>();
                if round_plan.tools_enabled {
                    Some(definitions)
                } else {
                    retained_disabled_definitions(definitions, &sent_tool_schemas)
                }
            } else {
                None
            };
            let retain_disabled_schemas = !round_plan.tools_enabled && tool_definitions.is_some();

            // Discovery changes schemas without running retrieval. Refresh the existing
            // operating contract only when the actual memory inventory changes.
            if round_plan.tools_enabled && let Some(definitions) = tool_definitions.as_ref() {
                let memory_tool_names = definitions.iter()
                    .filter(|tool| pioneer_tools::MEMORY_DOMAIN_TOOL_NAMES.contains(&tool.name.as_str()))
                    .map(|tool| tool.name.clone()).collect::<BTreeSet<_>>();
                if memory_tool_names != compiled_memory_tool_names {
                    let tool_names = definitions.iter().map(|tool| tool.name.clone()).collect::<Vec<_>>();
                    effective_prompt_section_set = run_agent_turn_prompt_compile_hook_phase(
                        hook_runtime.as_ref(), &hook_context, &effective_policy_set,
                        &effective_prompt_context_set, Vec::new(),
                        TurnPrePromptCompileHookInput::from_parts(true, hook_tool_names_from_strings(&tool_names)),
                    ).await.map_err(|error| (
                        ChatTurnError::Terminal(format!("turn prompt section hook failed after memory tool visibility changed: {}", error.kind())),
                        current_thinking_id.clone(),
                    ))?;
                    let sections = prompt_sections_for_compile_from_hook_sections(&effective_prompt_section_set)
                        .map_err(|error| (error, current_thinking_id.clone()))?;
                    let runtime_sections = runtime_sections_with_execution_continuation_context(
                        sections.runtime_sections.as_slice(), execution_window_index,
                        execution_checkpoint_context.as_ref(), prior_visible_assistant_text.as_deref(),
                        turn_tool_materialization.initiating_thread_id.as_deref(),
                    );
                    let runtime_sections = runtime_sections_with_artifact_reference_policy(
                        runtime_sections, include_artifact_reference_policy,
                    ).map_err(|error| (error, current_thinking_id.clone()))?;
                    prompt_runtime_sections = append_native_filesystem_capability_section(
                        runtime_sections, &native_file_tool_capability, filesystem_prompt_snapshot.as_ref(),
                    ).map_err(|error| (error, current_thinking_id.clone()))?;
                    let refreshed_instruction_plan = compile_agent_instruction_delivery_plan_with_prompt_root(
                        tool_loop_config.computer_use.runtime_home_dir.as_path(), skills_prompt.clone(),
                        applied_retry_instruction.clone(), prompt_runtime_sections.as_slice(), &permission_profile,
                        include_task_orchestration_policy, include_threads_policy, include_html_policy,
                        true, router.find_spec("cua_get_window_state").is_some(), continue_generation_hint,
                        turn_tool_materialization.initiating_thread_id.as_deref(), thread_id, turn_id,
                    ).map_err(|error| (error, current_thinking_id.clone()))?;
                    let refreshed_instruction_plan = freeze_governing_documents(refreshed_instruction_plan, &governing_documents, &governing_sources)
                        .map_err(|error| (error, current_thinking_id.clone()))?;
                    active_compiled_prompt = Some(compiled_prompt_payload_from_delivery_plan(&refreshed_instruction_plan));
                    emit_durable_event(event_tx.as_ref(), AgentDurableEvent::PromptManifestCompiled {
                        thread_id: thread_id.to_owned(), turn_id: turn_id.to_owned(),
                        manifest: prompt_manifest_from_bundle(&refreshed_instruction_plan.bundle,
                            &EffectiveTurnPromptManifestHookMetadata::combined(
                                effective_prompt_context_set.manifest_metadata(), effective_prompt_section_set.manifest_metadata(),
                            ), capability_diagnostics.as_slice()),
                    }).await.map_err(|error| (error, current_thinking_id.clone()))?;
                    compiled_memory_tool_names = memory_tool_names;
                }
            }

            let round_compiled_prompt = if round_plan.tools_enabled {
                active_compiled_prompt.clone()
            } else {
                let no_tool_prompt_section_set = run_agent_turn_prompt_compile_hook_phase(
                    hook_runtime.as_ref(),
                    &hook_context,
                    &effective_policy_set,
                    &effective_prompt_context_set,
                    Vec::new(),
                    TurnPrePromptCompileHookInput::from_parts(false, Vec::new()),
                )
                .await
                .map_err(|error| {
                    (
                        ChatTurnError::Terminal(format!(
                            "turn prompt section hook failed before no-tool provider round: {}",
                            error.kind()
                        )),
                        current_thinking_id.clone(),
                    )
                })?;
                let no_tool_prompt_sections =
                    prompt_sections_for_compile_from_hook_sections(&no_tool_prompt_section_set)
                        .map_err(|error| (error, current_thinking_id.clone()))?;
                if retain_disabled_schemas
                    && tool_definitions.as_ref().is_some_and(|tools| tools.len() == sent_tool_schemas.len())
                    && no_tool_prompt_sections.runtime_sections.is_empty()
                {
                    // The final-answer instruction is already in the appended history.
                    // Explicit no-tool hook sections still take precedence.
                    sent_tool_prompt.clone()
                } else {
                    let no_tool_runtime_sections =
                        runtime_sections_with_execution_continuation_context(
                            no_tool_prompt_sections.runtime_sections.as_slice(),
                            execution_window_index,
                            execution_checkpoint_context.as_ref(),
                            prior_visible_assistant_text.as_deref(),
                            turn_tool_materialization.initiating_thread_id.as_deref(),
                        );
                    let no_tool_runtime_sections = runtime_sections_with_artifact_reference_policy(
                        no_tool_runtime_sections,
                        include_artifact_reference_policy,
                    )
                    .map_err(|error| (error, current_thinking_id.clone()))?;
                    let no_tool_instruction_plan = compile_agent_instruction_delivery_plan_with_prompt_root(
                        tool_loop_config.computer_use.runtime_home_dir.as_path(),
                        skills_prompt.clone(),
                        applied_retry_instruction.clone(),
                        no_tool_runtime_sections.as_slice(),
                        &permission_profile,
                        include_task_orchestration_policy,
                        false,
                        include_html_policy,
                        false,
                        false,
                        continue_generation_hint,
                        turn_tool_materialization.initiating_thread_id.as_deref(),
                        thread_id,
                        turn_id,
                    )
                    .map_err(|error| (error, current_thinking_id.clone()))?;
                    let no_tool_instruction_plan = freeze_governing_documents(no_tool_instruction_plan, &governing_documents, &governing_sources)
                        .map_err(|error| (error, current_thinking_id.clone()))?;
                    emit_durable_event(
                        event_tx.as_ref(),
                        AgentDurableEvent::PromptManifestCompiled {
                            thread_id: thread_id.to_owned(),
                            turn_id: turn_id.to_owned(),
                            manifest: prompt_manifest_from_bundle(
                                &no_tool_instruction_plan.bundle,
                                &EffectiveTurnPromptManifestHookMetadata::combined(
                                    effective_prompt_context_set.manifest_metadata(),
                                    no_tool_prompt_section_set.manifest_metadata(),
                                ),
                                capability_diagnostics.as_slice(),
                            ),
                        },
                    )
                    .await
                    .map_err(|error| (error, current_thinking_id.clone()))?;
                    Some(compiled_prompt_payload_from_delivery_plan(&no_tool_instruction_plan))
                }
            };

            let round_compiled_prompt = if let Some(saved) = recovered_system_pending.take() {
                if !retain_disabled_schemas && saved_system_matches_schemas(&continuation_provider_history, &tool_definitions)
                    .map_err(|error| (error, current_thinking_id.clone()))? { Some(saved) } else { round_compiled_prompt }
            } else { round_compiled_prompt };
            if let Some(snapshot) = persist_system_snapshot(
                &round_compiled_prompt, event_tx.as_ref(), workspace_id, thread_id, turn_id,
                current_thinking_id.as_str(), &tool_definitions, &tool_disclosure_order, false, None,
            ).await.map_err(|error| (error, current_thinking_id.clone()))? {
                retain_provider_history_message(&mut continuation_provider_history, &mut next_provider_history_sequence, &snapshot);
            }
            let post_turn_assistant_text_len_before_round = post_turn_assistant_text.len();
            let request = ChatRequest {
                tool_declarations: context_session.is_some().then(|| {
                    pioneer_provider::tool_declarations::ToolDeclarations::pending(tool_declarations.clone())
                }),
                service_mode: None,
                model: model.clone(),
                messages: messages.clone(),
                temperature: None,
                max_tokens: None,
                tools: tool_definitions,
                tool_choice: retain_disabled_schemas.then_some(pioneer_provider::ToolChoice::None),
                parallel_tool_calls: (round_plan.tools_enabled || retain_disabled_schemas).then_some(true),
                reasoning,
                compiled_prompt: round_compiled_prompt,
            };
            let (mut request, receipt, restoration) = pioneer_observability::turn_startup::time_current_stage(
                pioneer_observability::turn_startup::Stage::ProviderRequest,
                prepare_request_with_inventory(
                    false, context_session, request, event_tx.as_ref(), workspace_id, thread_id, turn_id,
                ),
            ).await.map_err(|error| (error, current_thinking_id.clone()))?;
            if let Some(message) = restoration {
                retain_provider_history_message(&mut continuation_provider_history,
                    &mut next_provider_history_sequence, &message);
            }
            let mut page_rounds = BTreeSet::new();
            for entry in &mut continuation_provider_history {
                if thread_pages::take_fresh_reference(&mut entry.message)
                    .map_err(|error| (ChatTurnError::Terminal(error.to_string()), current_thinking_id.clone()))?
                    .is_some()
                    && let Some(origin) = &entry.message.provenance
                    && request.messages.iter().any(|message| {
                        message.provenance.as_ref().is_some_and(|current| {
                            current.workspace_id == origin.workspace_id
                                && current.thread_id == origin.thread_id
                                && current.unit_id == origin.unit_id
                        })
                    })
                {
                    page_rounds.insert(origin.unit_id.clone());
                    if let Some(model) = request.messages.iter().find(|message| {
                        thread_pages::same_result(message, &entry.message)
                    }) && model.content != entry.message.content {
                        entry.message.content.clone_from(&model.content);
                    }
                }
            }
            annotate_request_tool_observation(&mut request,router.as_ref(),observation_change_reason);
            observation_change_reason="runtime_selection_cause_unobserved";
            messages = request.messages.clone();
            if last_provider_reasoning_id.as_deref() == Some(current_thinking_id.as_str()) {
                current_thinking_id = start_reasoning_item(
                    workspace_id, thread_id, turn_id, event_tx.as_ref(),
                ).await.map_err(|error| (error, current_thinking_id.clone()))?;
            }
            last_provider_reasoning_id = Some(current_thinking_id.clone());
            let result_input_room = receipt.as_ref().and_then(|receipt| receipt.remaining_input_tokens);
            let sent_declarations =
                pioneer_provider::tool_declarations::ToolDeclarations::for_request(&request);
            let declaration_snapshot = (sent_declarations.is_some() || tool_declarations.is_some()
                || keeps_disabled_schemas && (request.tools.is_some() || !sent_tool_schemas.is_empty()))
                .then(|| (request.compiled_prompt.clone(), request.tools.clone()));
            let round = await_context_request(context_session, Box::pin(async {
                // An ACK fences the full pages before any provider dispatch,
                // including a request that may fail without a provider response.
                for unit in page_rounds {
                    thread_pages::persist_dispatch(event_tx.as_ref(), thread_id, turn_id, &unit)
                        .await.map_err(agent_event_error)?;
                }
                provider::request_agent_round(
                    provider,
                    request,
                    workspace_id,
                    thread_id,
                    turn_id,
                    current_thinking_id.as_str(),
                    force_non_stream,
                    tool_loop_config.provider,
                    event_tx.as_ref(),
                ).await
            }))
            .await
            .map_err(|e| (e, current_thinking_id.clone()))?;

            tool_declarations = sent_declarations;
            if let Some((prompt, schemas)) = declaration_snapshot {
                if keeps_disabled_schemas {
                    sent_tool_schemas = schemas.iter().flatten().map(tool_schema_fingerprint).collect();
                    sent_tool_prompt = prompt.clone();
                }
                if let Some(snapshot) = persist_system_snapshot(
                    &prompt, event_tx.as_ref(), workspace_id, thread_id, turn_id,
                    current_thinking_id.as_str(), &schemas, &tool_disclosure_order,
                    true, tool_declarations.as_ref(),
                ).await.map_err(|error| (error, current_thinking_id.clone()))? {
                    retain_provider_history_message(&mut continuation_provider_history,
                        &mut next_provider_history_sequence, &snapshot);
                }
            }

            if let (Some(session), Some(receipt)) = (context_session, receipt) {
                session.record_usage(receipt, round.usage.as_ref()).map_err(|e| (
                    ChatTurnError::Blocked(format!("context usage unavailable: {e}")),
                    current_thinking_id.clone(),
                ))?;
            }

            if round.tool_calls.is_empty() {
                send_reasoning_completed(
                    workspace_id, thread_id, turn_id, &current_thinking_id,
                    &round.reasoning, event_tx.as_ref(),
                ).await.map_err(|error| (error, current_thinking_id.clone()))?;
                let mut copies = round.ui_copies.clone();
                copies.extend(provider::reasoning_copy(&current_thinking_id, &round.reasoning));
                let mut message = ChatMessage::assistant(provider::history_text(&round.text, &round.messages));
                message.reasoning_content = (!round.reasoning.is_empty()).then(|| round.reasoning.clone());
                message.provider_replay_state = round.provider_replay_state.clone();
                message.provenance = Some(crate::compaction::history::pending_origin(
                    workspace_id, thread_id, turn_id, &round.round_id,
                    crate::compaction::history::PendingOriginKind::Assistant, &round.round_id,
                ));
                pending_completed = Some(CanonicalProviderRoundEnvelope {
                    version: 1, round_id: round.round_id.clone(), termination: round.termination.clone(),
                    message: message.clone(), calls: vec![], ui_copies: Some(copies),
                });
                messages.push(message);
            }

            if !round.text.trim().is_empty() {
                append_text_fragment(&mut post_turn_assistant_text, round.text.as_str());
            }

            window_stats.record_provider_round(round.tool_calls.len(), round.provider_token_count);

            if !round_plan.tools_enabled
                && !round.tool_calls.is_empty()
                && let Some(final_text) =
                    task_mutation_finalization_guard.deterministic_failure_message()
            {
                let final_task_gate_snapshot = match wait_for_attached_task_finalization_snapshot(
                    task_tool_provider.as_ref(),
                    workspace_id,
                    thread_id,
                    turn_id,
                )
                .await
                {
                    Ok(snapshot) => snapshot,
                    Err(error) => {
                        task_gate_query_failures = task_gate_query_failures.saturating_add(1);
                        if task_gate_query_failures >= 3 {
                            return Err((
                                ChatTurnError::Blocked(format!(
                                    "attached task finalization remains unavailable after bounded retries: {error}"
                                )),
                                current_thinking_id.clone(),
                            ));
                        }
                        send_reasoning_completed(
                            workspace_id,
                            thread_id,
                            turn_id,
                            current_thinking_id.as_str(),
                            round.reasoning.as_str(),
                            event_tx.as_ref(),
                        )
                        .await
                        .map_err(|error| (error, current_thinking_id.clone()))?;
                        messages.push(ChatMessage::user(format!(
                            "Attached task state could not be read safely ({task_gate_query_failures}/3); retrying before deterministic finalization: {error}"
                        )));
                        current_thinking_id = start_reasoning_item(
                            workspace_id,
                            thread_id,
                            turn_id,
                            event_tx.as_ref(),
                        )
                        .await
                        .map_err(|error| (error, current_thinking_id.clone()))?;
                        consecutive_rejected_no_tool_rounds = 0;
                        continue;
                    }
                };

                if let Some(snapshot) = final_task_gate_snapshot.as_ref() {
                    let has_unobserved_terminal = snapshot.terminal.iter().any(|observation| {
                        !observation.was_observed(&observed_terminal_task_outcomes)
                    });
                    if !snapshot.pending.is_empty()
                        || !snapshot.review_required.is_empty()
                        || has_unobserved_terminal
                    {
                        return Err((
                            ChatTurnError::Blocked(
                                "deterministic finalization was fenced because attached task state still requires observation or action"
                                    .to_owned(),
                            ),
                            current_thinking_id.clone(),
                        ));
                    }
                }

                post_turn_assistant_text = final_text.clone();
                send_reasoning_completed(
                    workspace_id,
                    thread_id,
                    turn_id,
                    current_thinking_id.as_str(),
                    round.reasoning.as_str(),
                    event_tx.as_ref(),
                )
                .await
                .map_err(|error| (error, current_thinking_id.clone()))?;
                if let Some(snapshot) = final_task_gate_snapshot.as_ref() {
                    emit_durable_event(
                        event_tx.as_ref(),
                        AgentDurableEvent::ItemCompleted {
                            notification: ItemCompletedNotification {
                                workspace_id: workspace_id.to_owned(),
                                thread_id: thread_id.to_owned(),
                                turn_id: turn_id.to_owned(),
                                item: TurnItem::SystemEvent {
                                    id: generate_id(TURN_ITEM_ID_LEN),
                                    level: pioneer_protocol::SystemEventLevel::Info,
                                    message: "Attached task finalization gate snapshot committed before deterministic final answer."
                                        .to_owned(),
                                    code: Some("task.finalization.snapshot".to_owned()),
                                    details: Some(json!({
                                        "revision": snapshot.revision.as_str(),
                                        "pendingCount": snapshot.pending.len(),
                                        "reviewRequiredCount": snapshot.review_required.len(),
                                        "terminalCount": snapshot.terminal.len(),
                                    })),
                                },
                            },
                        },
                    )
                    .await
                    .map_err(|error| (error, current_thinking_id.clone()))?;
                }
                emit_durable_event(
                    event_tx.as_ref(),
                    AgentDurableEvent::ItemStarted {
                        notification: ItemStartedNotification {
                            workspace_id: workspace_id.to_owned(),
                            thread_id: thread_id.to_owned(),
                            turn_id: turn_id.to_owned(),
                            item: TurnItem::AgentMessage {
                                id: message_item_id.to_owned(),
                                text: String::new(),
                                phase: Default::default(),
                                markdown: None,
                                markdown_version: None,
                            },
                        },
                    },
                )
                .await
                .map_err(|error| (error, current_thinking_id.clone()))?;
                emit_progress_event(
                    event_tx.as_ref(),
                    AgentProgressEvent::ItemDelta {
                        notification: ItemDeltaNotification {
                            workspace_id: workspace_id.to_owned(),
                            thread_id: thread_id.to_owned(),
                            turn_id: turn_id.to_owned(),
                            item_id: message_item_id.to_owned(),
                            delta: final_text.clone(),
                            stream: Some(pioneer_protocol::ItemDeltaStream::AgentMessage),
                            payload: None,
                            markdown: None,
                            markdown_version: None,
                        },
                    },
                )
                .await
                .map_err(|error| (error, current_thinking_id.clone()))?;
                emit_durable_event(
                    event_tx.as_ref(),
                    AgentDurableEvent::TurnFinalizationPrepared {
                        notification: ItemCompletedNotification {
                            workspace_id: workspace_id.to_owned(),
                            thread_id: thread_id.to_owned(),
                            turn_id: turn_id.to_owned(),
                            item: TurnItem::AgentMessage {
                                id: message_item_id.to_owned(),
                                text: final_text,
                                phase: Default::default(),
                                markdown: None,
                                markdown_version: None,
                            },
                        },
                        generation: TURN_FINALIZATION_GENERATION,
                        task_finalization_revision: final_task_gate_snapshot
                            .as_ref()
                            .map(|snapshot| snapshot.revision.clone()),
                    },
                )
                .await
                .map_err(|error| (error, current_thinking_id.clone()))?;
                return Ok(AgentProviderLoopOutcome::Completed);
            }

            match tool_loop_guard.after_provider_round_with_usage(
                round_plan.tools_enabled,
                round.tool_calls.len(),
                round.provider_token_count,
            ) {
                ToolLoopGuardDecision::Continue => {}
                ToolLoopGuardDecision::RequestContinuation { budget_exceeded } => {
                    emit_tool_loop_budget_exceeded(
                        &budget_exceeded,
                        workspace_id,
                        thread_id,
                        turn_id,
                        event_tx.as_ref(),
                    )
                    .await
                    .map_err(|error| (agent_event_error(error), current_thinking_id.clone()))?;
                    send_reasoning_completed(
                        workspace_id,
                        thread_id,
                        turn_id,
                        current_thinking_id.as_str(),
                        round.reasoning.as_str(),
                        event_tx.as_ref(),
                    )
                    .await
                    .map_err(|error| (error, current_thinking_id.clone()))?;
                    let continuation = build_budget_execution_window_continuation(
                        workspace_id,
                        thread_id,
                        turn_id,
                        input,
                        post_turn_model.as_str(),
                        post_turn_model_provider.as_str(),
                        &window_stats,
                        &budget_exceeded,
                        tool_no_progress_guard.checkpoint_state(),
                        &requested_tool_names,
                    );
                    emit_execution_window_exhausted_and_checkpointed(
                        workspace_id,
                        thread_id,
                        turn_id,
                        &window_stats,
                        &continuation,
                        event_tx.as_ref(),
                    )
                    .await
                    .map_err(|error| (error, current_thinking_id.clone()))?;
                    return Ok(AgentProviderLoopOutcome::NeedsContinuation(continuation));
                }
                ToolLoopGuardDecision::RequestFinalAnswer {
                    instruction,
                    budget_exceeded,
                } => {
                    emit_tool_loop_budget_exceeded(
                        &budget_exceeded,
                        workspace_id,
                        thread_id,
                        turn_id,
                        event_tx.as_ref(),
                    )
                    .await
                    .map_err(|error| (agent_event_error(error), current_thinking_id.clone()))?;
                    send_reasoning_completed(
                        workspace_id,
                        thread_id,
                        turn_id,
                        current_thinking_id.as_str(),
                        round.reasoning.as_str(),
                        event_tx.as_ref(),
                    )
                    .await
                    .map_err(|error| (error, current_thinking_id.clone()))?;

                    pending_retry_instruction =
                        normalize_optional_prompt(Some(instruction.clone()));
                    if pending_retry_instruction != applied_retry_instruction {
                        if let Some(text) = pending_retry_instruction.as_ref() {
                        let mut message = ChatMessage::user(text.clone());
                        let item = format!("runtime-context:{next_provider_history_sequence}");
                        persist_runtime_message(event_tx.as_ref(), workspace_id, thread_id, turn_id,
                            &item, RUNTIME_CONTEXT, &mut message).await
                            .map_err(|error| (error, current_thinking_id.clone()))?;
                        retain_provider_history_message(&mut continuation_provider_history,
                            &mut next_provider_history_sequence, &message);
                        messages.push(message);
                    }
                    applied_retry_instruction = pending_retry_instruction.clone();
                }

                    current_thinking_id =
                        start_reasoning_item(workspace_id, thread_id, turn_id, event_tx.as_ref())
                            .await
                            .map_err(|error| (error, current_thinking_id.clone()))?;
                    consecutive_rejected_no_tool_rounds = 0;

                    continue;
                }
            }

            if round.tool_calls.is_empty() {
                if round_plan.tools_enabled && pending_retry_instruction.take().is_some() {
                    consecutive_rejected_no_tool_rounds = 0;
                    continue;
                }

                // The snapshot used to render observations at the start of
                // the round is not sufficient as a terminal gate: a child
                // can transition while the provider is generating its final
                // text.  Take one fresh aggregate read immediately before
                // evaluating review/pending/terminal state and committing
                // the finalization snapshot event.
                let final_task_gate_snapshot = match wait_for_attached_task_finalization_snapshot(
                    task_tool_provider.as_ref(),
                    workspace_id,
                    thread_id,
                    turn_id,
                )
                .await
                {
                    Ok(snapshot) => {
                        task_gate_query_failures = 0;
                        snapshot
                    }
                    Err(error) => {
                        task_gate_query_failures = task_gate_query_failures.saturating_add(1);
                        if task_gate_query_failures >= 3 {
                            return Err((
                                ChatTurnError::Blocked(format!(
                                    "attached task finalization remains unavailable after bounded retries: {error}"
                                )),
                                current_thinking_id.clone(),
                            ));
                        }
                        let message = format!(
                            "Attached task state could not be read safely ({task_gate_query_failures}/3); retrying before finalization: {error}"
                        );
                        send_reasoning_completed(
                            workspace_id,
                            thread_id,
                            turn_id,
                            current_thinking_id.as_str(),
                            round.reasoning.as_str(),
                            event_tx.as_ref(),
                        )
                        .await
                        .map_err(|error| (error, current_thinking_id.clone()))?;
                        messages.push(ChatMessage::user(message));
                        current_thinking_id = start_reasoning_item(
                            workspace_id,
                            thread_id,
                            turn_id,
                            event_tx.as_ref(),
                        )
                        .await
                        .map_err(|error| (error, current_thinking_id.clone()))?;
                        consecutive_rejected_no_tool_rounds = 0;
                        continue;
                    }
                };

                if final_task_gate_snapshot.as_ref().is_some_and(|snapshot|!snapshot.pending.is_empty() ||
                    !snapshot.review_required.is_empty() || !snapshot.terminal.is_empty()) &&
                    append_parent_input(task_tool_provider.as_ref(),&parent_context,&mut observed_parent_input,&mut messages)
                        .await.map_err(|e|(ChatTurnError::Blocked(e),current_thinking_id.clone()))? {
                    send_reasoning_completed(workspace_id,thread_id,turn_id,current_thinking_id.as_str(),
                        round.reasoning.as_str(),event_tx.as_ref()).await.map_err(|e|(e,current_thinking_id.clone()))?;
                    current_thinking_id=start_reasoning_item(workspace_id,thread_id,turn_id,event_tx.as_ref())
                        .await.map_err(|e|(e,current_thinking_id.clone()))?;
                    consecutive_rejected_no_tool_rounds=0;
                    continue;
                }

                if let Some(observation) = final_task_gate_snapshot
                    .as_ref()
                    .and_then(|snapshot| render_review_required_snapshot(snapshot.review_required.as_slice()))
                {
                    let has_new_signature = observation
                        .signatures
                        .iter()
                        .any(|signature| !observed_review_required_signatures.contains(signature));
                    if !has_new_signature {
                        return Err((
                            ChatTurnError::Blocked(review_required_final_answer_block_message()),
                            current_thinking_id.clone(),
                        ));
                    }

                    observed_review_required_signatures.extend(observation.signatures.clone());
                    sync_review_action_tools_to_observations(
                        &mut visible_tool_names,
                        observation.observations.as_slice(),
                        &requested_tool_names,
                    );
                    apply_review_required_tools_to_visible_tools(
                        &mut visible_tool_names,
                        observation.observations.as_slice(),
                        router.as_ref(),
                    );
                    send_reasoning_completed(
                        workspace_id,
                        thread_id,
                        turn_id,
                        current_thinking_id.as_str(),
                        round.reasoning.as_str(),
                        event_tx.as_ref(),
                    )
                    .await
                    .map_err(|error| (error, current_thinking_id.clone()))?;
                    let event_item_id = generate_id(TURN_ITEM_ID_LEN);
                    emit_durable_event(
                        event_tx.as_ref(),
                        AgentDurableEvent::ItemCompleted {
                            notification: ItemCompletedNotification {
                                workspace_id: workspace_id.to_owned(),
                                thread_id: thread_id.to_owned(),
                                turn_id: turn_id.to_owned(),
                                item: TurnItem::SystemEvent {
                                    id: event_item_id,
                                    level: pioneer_protocol::SystemEventLevel::Info,
                                    message: observation.message.clone(),
                                    code: Some("task.review_required.observed".to_owned()),
                                    details: Some(observation.details),
                                },
                            },
                        },
                    )
                    .await
                    .map_err(|error| (error, current_thinking_id.clone()))?;
                    messages.push(ChatMessage::user(observation.message));
                    current_thinking_id =
                        start_reasoning_item(workspace_id, thread_id, turn_id, event_tx.as_ref())
                            .await
                            .map_err(|error| (error, current_thinking_id.clone()))?;
                    consecutive_rejected_no_tool_rounds = 0;
                    continue;
                }

                if let Some(observation) = final_task_gate_snapshot
                    .as_ref()
                    .and_then(|snapshot| render_pending_snapshot(snapshot.pending.as_slice()))
                {
                    send_reasoning_completed(
                        workspace_id,
                        thread_id,
                        turn_id,
                        current_thinking_id.as_str(),
                        round.reasoning.as_str(),
                        event_tx.as_ref(),
                    )
                    .await
                    .map_err(|error| (error, current_thinking_id.clone()))?;
                    let event_item_id = generate_id(TURN_ITEM_ID_LEN);
                    emit_durable_event(
                        event_tx.as_ref(),
                        AgentDurableEvent::ItemCompleted {
                            notification: ItemCompletedNotification {
                                workspace_id: workspace_id.to_owned(),
                                thread_id: thread_id.to_owned(),
                                turn_id: turn_id.to_owned(),
                                item: TurnItem::SystemEvent {
                                    id: event_item_id,
                                    level: pioneer_protocol::SystemEventLevel::Info,
                                    message: observation.clone(),
                                    code: Some("task.attached.pending".to_owned()),
                                    details: None,
                                },
                            },
                        },
                    )
                    .await
                    .map_err(|error| (error, current_thinking_id.clone()))?;
                    messages.push(ChatMessage::user(observation));
                    current_thinking_id =
                        start_reasoning_item(workspace_id, thread_id, turn_id, event_tx.as_ref())
                            .await
                            .map_err(|error| (error, current_thinking_id.clone()))?;
                    consecutive_rejected_no_tool_rounds = 0;
                    continue;
                }

                if let Some(observation) = final_task_gate_snapshot.as_ref().and_then(|snapshot| {
                    render_terminal_snapshot(snapshot.terminal.as_slice(), &observed_terminal_task_outcomes)
                })
                {
                    send_reasoning_completed(
                        workspace_id,
                        thread_id,
                        turn_id,
                        current_thinking_id.as_str(),
                        round.reasoning.as_str(),
                        event_tx.as_ref(),
                    )
                    .await
                    .map_err(|error| (error, current_thinking_id.clone()))?;
                    // This response is already in messages. Its durable position
                    // must precede the notice that triggered the next round.
                    if let Some(envelope) = pending_completed.take() {
                        provider::persist_completed_response(event_tx.as_ref(), thread_id, turn_id, &envelope)
                            .await.map_err(|error| (error, current_thinking_id.clone()))?;
                        retain_provider_history_message(
                            &mut continuation_provider_history, &mut next_provider_history_sequence,
                            &envelope.message,
                        );
                    }
                    let message = persist_terminal_task_observation(
                        observation, event_tx.as_ref(), workspace_id, thread_id, turn_id,
                    ).await.map_err(|error| (error, current_thinking_id.clone()))?;
                    observed_terminal_task_outcomes.extend(crate::task_observation::saved_observations(&message));
                    retain_provider_history_message(
                        &mut continuation_provider_history, &mut next_provider_history_sequence, &message,
                    );
                    messages.push(message);
                    current_thinking_id =
                        start_reasoning_item(workspace_id, thread_id, turn_id, event_tx.as_ref())
                            .await
                            .map_err(|error| (error, current_thinking_id.clone()))?;
                    consecutive_rejected_no_tool_rounds = 0;
                    continue;
                }

                if let Some(snapshot) = final_task_gate_snapshot.as_ref() {
                    let event_item_id = generate_id(TURN_ITEM_ID_LEN);
                    emit_durable_event(
                        event_tx.as_ref(),
                        AgentDurableEvent::ItemCompleted {
                            notification: ItemCompletedNotification {
                                workspace_id: workspace_id.to_owned(),
                                thread_id: thread_id.to_owned(),
                                turn_id: turn_id.to_owned(),
                                item: TurnItem::SystemEvent {
                                    id: event_item_id,
                                    level: pioneer_protocol::SystemEventLevel::Info,
                                    message: "Attached task finalization gate snapshot committed before final answer.".to_owned(),
                                    code: Some("task.finalization.snapshot".to_owned()),
                                    details: Some(json!({
                                        "revision": snapshot.revision.as_str(),
                                        "pendingCount": snapshot.pending.len(),
                                        "reviewRequiredCount": snapshot.review_required.len(),
                                        "terminalCount": snapshot.terminal.len(),
                                    })),
                                },
                            },
                        },
                    )
                    .await
                    .map_err(|error| (error, current_thinking_id.clone()))?;
                }

                let deterministic_final_text =
                    task_mutation_finalization_guard.deterministic_failure_message();
                let final_text = deterministic_final_text
                    .clone()
                    .unwrap_or_else(|| round.text.clone());
                let final_answer_rejection = deterministic_final_text
                    .is_none()
                    .then(|| no_tool_final_answer_rejection(final_text.as_str()))
                    .flatten();
                if let Some(rejection) = final_answer_rejection {
                    post_turn_assistant_text.truncate(post_turn_assistant_text_len_before_round);
                    consecutive_rejected_no_tool_rounds += 1;

                    if consecutive_rejected_no_tool_rounds
                        >= MAX_CONSECUTIVE_REJECTED_NO_TOOL_ROUNDS
                    {
                        let provider_failure_class = rejection.provider_failure_class();
                        return Err((
                            ChatTurnError::ProviderFailure {
                                item_id: current_thinking_id.clone(),
                                item_type: TurnItemType::Reasoning,
                                failure: ProviderFailureDetails {
                                    raw_response: None,
                                    error_reason: None,
                                    request_id: None,
                                    provider: provider.name().to_owned(),
                                    model: model.clone(),
                                    transport: if provider.capabilities().streaming
                                        && !force_non_stream
                                    {
                                        ProviderTransportKind::Stream
                                    } else {
                                        ProviderTransportKind::NonStream
                                    },
                                    class: provider_failure_class,
                                    stage: ProviderFailureStage::Finalize,
                                    http_status: None,
                                    provider_code: Some(rejection.provider_code().to_owned()),
                                    retry_after_ms: None,
                                    is_recoverable_hint: !matches!(
                                        provider_failure_class,
                                        pioneer_protocol::ProviderFailureClass::Unknown
                                    ),
                                    message: Some(rejection.provider_message().to_owned()),
                                },
                            },
                            current_thinking_id.clone(),
                        ));
                    }

                    if !round.reasoning.trim().is_empty() {
                        send_reasoning_completed(
                            workspace_id,
                            thread_id,
                            turn_id,
                            current_thinking_id.as_str(),
                            round.reasoning.as_str(),
                            event_tx.as_ref(),
                        )
                        .await
                        .map_err(|error| (error, current_thinking_id.clone()))?;

                        current_thinking_id =
                            start_reasoning_item(workspace_id, thread_id, turn_id, event_tx.as_ref())
                                .await
                                .map_err(|error| (error, current_thinking_id.clone()))?;
                    }

                    messages.push(ChatMessage::user(rejection.recovery_instruction()));
                    continue;
                }

                if let Some(finalization_provider) = turn_finalization_provider.as_ref() {
                    match finalization_provider
                        .check_turn_finalization(TurnFinalizationContext {
                            workspace_id: workspace_id.to_owned(),
                            thread_id: thread_id.to_owned(),
                            turn_id: turn_id.to_owned(),
                            final_text: final_text.clone(),
                        })
                        .await
                    {
                        Ok(TurnFinalizationDecision::Allow) => {}
                        Ok(TurnFinalizationDecision::Retry { instruction }) => {
                            post_turn_assistant_text
                                .truncate(post_turn_assistant_text_len_before_round);
                            if !round.reasoning.trim().is_empty() {
                                send_reasoning_completed(
                                    workspace_id,
                                    thread_id,
                                    turn_id,
                                    current_thinking_id.as_str(),
                                    round.reasoning.as_str(),
                                    event_tx.as_ref(),
                                )
                                .await
                                .map_err(|error| (error, current_thinking_id.clone()))?;

                                current_thinking_id = start_reasoning_item(
                                    workspace_id,
                                    thread_id,
                                    turn_id,
                                    event_tx.as_ref(),
                                )
                                .await
                                .map_err(|error| (error, current_thinking_id.clone()))?;
                            }
                            consecutive_rejected_no_tool_rounds = 0;
                            messages.push(ChatMessage::user(instruction));
                            continue;
                        }
                        Ok(TurnFinalizationDecision::Fail { message }) => {
                            post_turn_assistant_text
                                .truncate(post_turn_assistant_text_len_before_round);
                            return Err((ChatTurnError::Terminal(message), current_thinking_id.clone()));
                        }
                        Err(error) => {
                            post_turn_assistant_text
                                .truncate(post_turn_assistant_text_len_before_round);
                            return Err((
                                ChatTurnError::Terminal(format!(
                                    "turn finalization check failed: {error}"
                                )),
                                current_thinking_id.clone(),
                            ));
                        }
                    }
                }
                if final_text != round.text {
                    post_turn_assistant_text = final_text.clone();
                }

                send_reasoning_completed(
                    workspace_id,
                    thread_id,
                    turn_id,
                    current_thinking_id.as_str(),
                    round.reasoning.as_str(),
                    event_tx.as_ref(),
                )
                .await
                .map_err(|error| (error, current_thinking_id.clone()))?;

                emit_durable_event(
                    event_tx.as_ref(),
                    AgentDurableEvent::ItemStarted {
                        notification: ItemStartedNotification {
                            workspace_id: workspace_id.to_owned(),
                            thread_id: thread_id.to_owned(),
                            turn_id: turn_id.to_owned(),
                            item: TurnItem::AgentMessage {
                                id: message_item_id.to_owned(),
                                text: String::new(),
                                phase: Default::default(),
                                markdown: None,
                                markdown_version: None,
                            },
                        },
                    },
                )
                .await
                .map_err(|error| (error, current_thinking_id.clone()))?;

                if !final_text.is_empty() {
                    emit_progress_event(
                        event_tx.as_ref(),
                        AgentProgressEvent::ItemDelta {
                            notification: ItemDeltaNotification {
                                workspace_id: workspace_id.to_owned(),
                                thread_id: thread_id.to_owned(),
                                turn_id: turn_id.to_owned(),
                                item_id: message_item_id.to_owned(),
                                delta: final_text.clone(),
                                stream: Some(pioneer_protocol::ItemDeltaStream::AgentMessage),
                                payload: None,
                                markdown: None,
                                markdown_version: None,
                            },
                        },
                    )
                    .await
                    .map_err(|error| (error, current_thinking_id.clone()))?;
                }

                if let Some(mut envelope) = pending_completed.take() {
                    if final_text == round.text && !final_text.trim().is_empty() {
                        envelope.ui_copies.as_mut().expect("explicit copies")
                            .push(provider::final_copy(message_item_id, &final_text));
                    }
                    provider::persist_completed_response(event_tx.as_ref(), thread_id, turn_id, &envelope)
                        .await.map_err(|error| (error, current_thinking_id.clone()))?;
                }

                emit_durable_event(
                    event_tx.as_ref(),
                    AgentDurableEvent::TurnFinalizationPrepared {
                        notification: ItemCompletedNotification {
                            workspace_id: workspace_id.to_owned(),
                            thread_id: thread_id.to_owned(),
                            turn_id: turn_id.to_owned(),
                            item: TurnItem::AgentMessage {
                                id: message_item_id.to_owned(),
                                text: final_text,
                                phase: Default::default(),
                                markdown: None,
                                markdown_version: None,
                            },
                        },
                        generation: TURN_FINALIZATION_GENERATION,
                        task_finalization_revision: final_task_gate_snapshot
                            .as_ref()
                            .map(|snapshot| snapshot.revision.clone()),
                    },
                )
                .await
                .map_err(|error| (error, current_thinking_id.clone()))?;

                return Ok(AgentProviderLoopOutcome::Completed);
            }

            consecutive_rejected_no_tool_rounds = 0;

            send_reasoning_completed(
                workspace_id,
                thread_id,
                turn_id,
                current_thinking_id.as_str(),
                round.reasoning.as_str(),
                event_tx.as_ref(),
            )
            .await
            .map_err(|error| (error, current_thinking_id.clone()))?;

            let mut assistant_round = ChatMessage::assistant_tool_calls_with_provider_state(
                {
                    let text = provider::history_text(&round.text, &round.messages);
                    (!text.is_empty()).then_some(text)
                },
                (!round.reasoning.is_empty()).then_some(round.reasoning.clone()),
                round.tool_calls.clone(),
                round.provider_replay_state.clone(),
            );
            let round_id = round.round_id.clone();
            let resolved_tool_calls = round
                .tool_calls
                .into_iter()
                .enumerate()
                .map(|(ordinal, provider_call)| {
                    let ordinal = u32::try_from(ordinal).map_err(|_| {
                        ChatTurnError::Terminal(
                            "provider returned more tool calls than Pioneer can identify"
                                .to_owned(),
                        )
                    })?;
                    let item_id = deterministic_tool_item_id(
                        turn_id,
                        round_id.as_str(),
                        ordinal,
                        provider_call.id.as_str(),
                    );
                    Ok((provider_call, item_id, ordinal))
                })
                .collect::<Result<Vec<_>, ChatTurnError>>()
                .map_err(|error| (error, current_thinking_id.clone()))?;
            let mut round_copies = round.ui_copies.clone();
            round_copies.extend(provider::reasoning_copy(&current_thinking_id, &round.reasoning));
            let provider_round = CanonicalProviderRoundEnvelope {
                ui_copies: Some(round_copies),
                version: 1,
                round_id: round_id.clone(),
                termination: round.termination,
                message: assistant_round.clone(),
                calls: resolved_tool_calls
                    .iter()
                    .map(|(call, item_id, ordinal)| ProviderCallIdentity {
                        provider_call_id: call.id.clone(),
                        turn_item_id: item_id.clone(),
                        ordinal: *ordinal,
                    })
                    .collect(),
            };
            persist_provider_history_message(
                event_tx.as_ref(),
                thread_id,
                turn_id,
                round_id.as_str(),
                &provider_round,
            )
            .await
            .map_err(|error| (error, current_thinking_id.clone()))?;
            assistant_round.provenance = Some(crate::compaction::history::pending_origin(
                workspace_id,thread_id,turn_id,&round_id,crate::compaction::history::PendingOriginKind::Assistant,&round_id,
            ));
            retain_provider_history_message(
                &mut continuation_provider_history,
                &mut next_provider_history_sequence,
                &assistant_round,
            );
            messages.push(assistant_round);

            let observed_attempt_parent=round.observed_attempt_operation_id.clone().unwrap_or_else(||format!("turn:{turn_id}"));
            (round_id, resolved_tool_calls, observed_attempt_parent, result_input_room, BTreeMap::new())
            };
            let guarded_tool_calls = resolved_tool_calls
                .into_iter()
                .map(|(model_tool_call, item_id, ordinal)| {
                    let decision = tool_no_progress_guard.preflight(
                        model_tool_call.name.as_str(),
                        model_tool_call.arguments.as_str(),
                    );
                    (model_tool_call, item_id, ordinal, decision)
                })
                .collect::<Vec<_>>();

            let mut batch_observation = pioneer_observability::tool_call::Measurement::start(
                pioneer_observability::tool_call::Phase::BatchBarrier,
                &pioneer_observability::scenario::Correlation::capture());
            let tool_batch_parent = batch_observation.correlation();
            let tool_tasks = guarded_tool_calls
                .into_iter()
                .map(|(model_tool_call, item_id, ordinal, no_progress_decision)| {
                    let observation_parent=observed_attempt_parent.clone();
                    let router = router.clone();
                    let runtime = runtime.clone();
                    let turn_control = turn_control.clone();
                    let pending_tool_ui = pending_tool_ui.clone();
                    let event_tx = event_tx.clone();
                    let runtime_tool_index = runtime_tool_index.clone();
                    let runtime_recheck_policy = runtime_recheck_policy.clone();
                    let turn_tool_provider = turn_tool_provider.clone();
                    let workspace_id = workspace_id.to_owned();
                    let thread_id = thread_id.to_owned();
                    let turn_id = turn_id.to_owned();
                    let task_item_id = item_id.clone();
                    let task_tool_name = model_tool_call.name.clone();
                    let task_provider_call_id = model_tool_call.id.clone();
                    let task_arguments = model_tool_call.arguments.clone();
                    // Tool handlers can execute nested tools. Running each model tool call in its
                    // own task keeps nested dispatch from being polled under the full chat-loop
                    // future, whose execution-window state is intentionally large.
                    let tool_parent = tool_batch_parent.clone();
                    let completion_control = turn_control.clone();
                    let handle = AbortOnDropJoinHandle::spawn(async move {
                        let provider_call_id = model_tool_call.id.clone();
                        let arguments = model_tool_call.arguments.clone();
                        let tool_name = model_tool_call.name.clone();
                        let item_type = tooling::tool_item_type_from_name(tool_name.as_str());
                        let attempt_number = 1;
                        let recovery_policy = router
                            .find_spec(tool_name.as_str())
                            .map(|configured| {
                                tool_recovery_policy::snapshot_for_tool_metadata(
                                    item_type,
                                    configured.spec.recovery,
                                )
                            })
                            .unwrap_or_else(|| {
                                tool_recovery_policy::conservative_no_recovery_snapshot(item_type)
                            });
                        let turn_item_execution_class = router
                            .find_spec(tool_name.as_str())
                            .map(|configured| configured.spec.turn_item_execution_class)
                            .unwrap_or_default();

                        {
                            let mut pending = pending_tool_ui.lock().await;
                            let state = pending.entry(item_id.clone()).or_default();
                            state.started_sent = resuming;
                            state.tool_name = tool_name.clone();
                            state.arguments = arguments.clone();
                            state.recovery_policy = Some(recovery_policy.clone());
                            state.turn_item_execution_class = turn_item_execution_class;
                            state.output_policy = router
                                .find_spec(tool_name.as_str())
                                .map(|configured| configured.output_policy.clone());
                        }

                        if let ToolNoProgressPreflightDecision::Block { message, .. } =
                            no_progress_decision
                        {
                            let output_policy = router
                                .find_spec(tool_name.as_str())
                                .map(|configured| configured.output_policy.clone());
                            let outcome = ToolOutcome::fatal(
                                ToolErrorClass::NeedsNarrowing,
                                Some(
                                    "This no-progress strategy is exhausted. Use a materially different approach; other tools and strategies remain available."
                                        .to_owned(),
                                ),
                            );
                            {
                                let mut pending = pending_tool_ui.lock().await;
                                pending.remove(item_id.as_str());
                            }
                            emit_durable_event(
                                event_tx.as_ref(),
                                AgentDurableEvent::ItemStarted {
                                    notification: ItemStartedNotification {
                                        workspace_id: workspace_id.clone(),
                                        thread_id: thread_id.clone(),
                                        turn_id: turn_id.clone(),
                                        item: tooling::build_started_tool_turn_item(
                                            item_id.clone(),
                                            tool_name.clone(),
                                            arguments.clone(),
                                            Some(recovery_policy.clone()),
                                            turn_item_execution_class,
                                            output_policy.clone(),
                                            None,
                                        ),
                                    },
                                },
                            )
                            .await?;
                            emit_durable_event(
                                event_tx.as_ref(),
                                AgentDurableEvent::ItemCompleted {
                                    notification: ItemCompletedNotification {
                                        workspace_id: workspace_id.clone(),
                                        thread_id: thread_id.clone(),
                                        turn_id: turn_id.clone(),
                                        item: tooling::build_failed_tool_turn_item(
                                            item_id.clone(),
                                            tool_name.clone(),
                                            arguments.clone(),
                                            message.clone(),
                                            outcome.clone(),
                                            Some(recovery_policy.clone()),
                                            turn_item_execution_class,
                                            output_policy,
                                            None,
                                        ),
                                    },
                                },
                            )
                            .await?;
                            return Ok(ExecutedToolResult {
                                tool_correlation: tool_parent.clone(),
                                item_id: item_id.clone(),
                                provider_call_id: provider_call_id.clone(),
                                ordinal,
                                item_type,
                                attempt_number,
                                tool_name: tool_name.clone(),
                                arguments: arguments.clone(),
                                model_visible_text: message.clone(),
                                success: false,
                                outcome: outcome.clone(),
                                recovery_view: None,
                                retained_llm_context: None,
            full_message: None,
        full_source_in_item: false,
            shell_model_projection: None,
        delivery: None,
                                request_tools_result: None,
                                message: tooling::build_tool_error_message(
                                    provider_call_id,
                                    tool_name,
                                    message,
                                    outcome,
                                ),
                            });
                        }

                        if let Some(descriptor) = runtime_tool_index.get(tool_name.as_str()) {
                            let check = match turn_tool_provider.as_ref() {
                                Some(provider) => match provider
                                    .authorize_skill_continuation(
                                        SkillContinuationAuthorizationContext {
                                            workspace_id: workspace_id.clone(),
                                            thread_id: thread_id.clone(),
                                            turn_id: turn_id.clone(),
                                            skill_id: descriptor.skill_id.clone(),
                                            fingerprint: descriptor.skill_fingerprint.clone(),
                                        },
                                    )
                                    .await
                                {
                                    Ok(()) => pioneer_skills::recheck_runtime_tool_execution(
                                        descriptor,
                                        &runtime_recheck_policy,
                                    ),
                                    Err(_) => pioneer_skills::RuntimeExecutionCheck {
                                        allowed: false,
                                        reason_code: Some(
                                            "runtime.authorization_revoked".to_owned(),
                                        ),
                                        message:
                                            "skill is no longer authorized for this turn"
                                                .to_owned(),
                                        dependency_diagnostics: Vec::new(),
                                    },
                                },
                                None => pioneer_skills::recheck_runtime_tool_execution(
                                    descriptor,
                                    &runtime_recheck_policy,
                                ),
                            };

                            if !check.allowed {
                                let error_payload = serde_json::json!({
                                    "error": check.message,
                                    "code": check.reason_code,
                                    "dependency_diagnostics": check.dependency_diagnostics,
                                    "skill_id": descriptor.skill_id,
                                    "skill_slug": descriptor.skill_slug,
                                    "source_kind": descriptor.source_kind.as_db_value(),
                                });

                                let error_text = serde_json::to_string(&error_payload)
                                    .unwrap_or_else(|_| error_payload.to_string());
                                {
                                    let mut pending = pending_tool_ui.lock().await;
                                    pending.remove(item_id.as_str());
                                }
                                let output_policy = router
                                    .find_spec(tool_name.as_str())
                                    .map(|configured| configured.output_policy.clone());
                                let outcome = classify_tool_error(
                                    tool_name.as_str(),
                                    &pioneer_tools::ToolError::Rejected(error_text.clone()),
                                );

                                emit_durable_event(
                                    event_tx.as_ref(),
                                    AgentDurableEvent::ItemStarted {
                                        notification: ItemStartedNotification {
                                            workspace_id: workspace_id.clone(),
                                            thread_id: thread_id.clone(),
                                            turn_id: turn_id.clone(),
                                            item: tooling::build_started_tool_turn_item(
                                                item_id.clone(),
                                                tool_name.clone(),
                                                arguments.clone(),
                                                Some(recovery_policy.clone()),
                                                turn_item_execution_class,
                                                output_policy.clone(),
                                                None,
                                            ),
                                        },
                                    },
                                )
                                .await?;

                                emit_durable_event(
                                    event_tx.as_ref(),
                                    AgentDurableEvent::ItemCompleted {
                                        notification: ItemCompletedNotification {
                                            workspace_id: workspace_id.clone(),
                                            thread_id: thread_id.clone(),
                                            turn_id: turn_id.clone(),
                                            item: tooling::build_failed_tool_turn_item(
                                                item_id.clone(),
                                                tool_name.clone(),
                                                arguments.clone(),
                                                error_text.clone(),
                                                outcome.clone(),
                                                Some(recovery_policy.clone()),
                                                turn_item_execution_class,
                                                output_policy,
                                                None,
                                            ),
                                        },
                                    },
                                )
                                .await?;

                                emit_durable_event(
                                    event_tx.as_ref(),
                                    AgentDurableEvent::SkillAuditEvents {
                                        thread_id: thread_id.clone(),
                                        turn_id: turn_id.clone(),
                                        events: vec![protocol_skill_audit_event(
                                            pioneer_skills::SkillAuditEvent::runtime_blocked(
                                                descriptor.skill_id.clone(),
                                                descriptor.skill_owner.clone(),
                                                descriptor.skill_slug.clone(),
                                                descriptor.source_kind.as_db_value().to_owned(),
                                                check
                                                    .reason_code
                                                    .clone()
                                                    .unwrap_or_else(|| "runtime.blocked".to_owned()),
                                                serde_json::json!({
                                                    "tool_name": descriptor.canonical_tool_name,
                                                    "message": check.message,
                                                    "dependency_diagnostics": check.dependency_diagnostics,
                                                }),
                                                match std::time::SystemTime::now()
                                                    .duration_since(std::time::UNIX_EPOCH)
                                                {
                                                    Ok(duration) => i64::try_from(duration.as_secs())
                                                        .unwrap_or(i64::MAX),
                                                    Err(_) => 0,
                                                },
                                            ),
                                        )],
                                    },
                                )
                                .await?;

                                return Ok(ExecutedToolResult {
                                    tool_correlation: tool_parent.clone(),
                                    item_id: item_id.clone(),
                                    provider_call_id: provider_call_id.clone(),
                                    ordinal,
                                    item_type,
                                    attempt_number,
                                    tool_name: tool_name.clone(),
                                    arguments: arguments.clone(),
                                    model_visible_text: error_text.clone(),
                                    success: false,
                                    outcome: outcome.clone(),
                                    recovery_view: None,
                                    retained_llm_context: None,
            full_message: None,
        full_source_in_item: false,
            shell_model_projection: None,
        delivery: None,
                                    request_tools_result: None,
                                    message: tooling::build_tool_error_message(
                                        provider_call_id,
                                        tool_name,
                                        error_text,
                                        outcome,
                                    ),
                                });
                            }
                        }

                        let tool_call = match pioneer_provider::usage::scope_causal_parent(observation_parent.clone(),tool_parent.scope(router.build_model_tool_call(RawToolCall {
                            call_id: item_id.clone(),
                            tool_name: tool_name.clone(),
                            arguments: arguments.clone(),
                        }))).await {
                            Ok(tool_call) => tool_call,
                            Err(error) => {
                                let suppress_partial_unknown_tool_ui =
                                    matches!(&error, pioneer_tools::ToolError::NotFound(_))
                                        && router.has_spec_name_with_prefix(tool_name.as_str());
                                let error_text = error.to_string();
                                {
                                    let mut pending = pending_tool_ui.lock().await;
                                    pending.remove(item_id.as_str());
                                }
                                let output_policy = router
                                    .find_spec(tool_name.as_str())
                                    .map(|configured| configured.output_policy.clone());
                                let outcome = runtime.router().classify_tool_error(tool_name.as_str(), &error);
                                if !suppress_partial_unknown_tool_ui {
                                    emit_durable_event(
                                        event_tx.as_ref(),
                                        AgentDurableEvent::ItemStarted {
                                            notification: ItemStartedNotification {
                                                workspace_id: workspace_id.clone(),
                                                thread_id: thread_id.clone(),
                                                turn_id: turn_id.clone(),
                                                item: tooling::build_started_tool_turn_item(
                                                    item_id.clone(),
                                                    tool_name.clone(),
                                                    arguments.clone(),
                                                    Some(recovery_policy.clone()),
                                                    turn_item_execution_class,
                                                    output_policy.clone(),
                                                    None,
                                                ),
                                            },
                                        },
                                    )
                                    .await?;
                                    emit_durable_event(
                                        event_tx.as_ref(),
                                        AgentDurableEvent::ItemCompleted {
                                            notification: ItemCompletedNotification {
                                                workspace_id,
                                                thread_id,
                                                turn_id,
                                                item: tooling::build_failed_tool_turn_item(
                                                    item_id.clone(),
                                                    tool_name.clone(),
                                                    arguments.clone(),
                                                    error_text.clone(),
                                                    outcome.clone(),
                                                    Some(recovery_policy.clone()),
                                                    turn_item_execution_class,
                                                    output_policy,
                                                    None,
                                                ),
                                            },
                                        },
                                    )
                                    .await?;
                                }
                                return Ok(ExecutedToolResult {
                                    tool_correlation: tool_parent.clone(),
                                    item_id: item_id.clone(),
                                    provider_call_id: provider_call_id.clone(),
                                    ordinal,
                                    item_type,
                                    attempt_number,
                                    tool_name: tool_name.clone(),
                                    arguments: arguments.clone(),
                                    model_visible_text: error_text.clone(),
                                    success: false,
                                    outcome: outcome.clone(),
                                    recovery_view: None,
                                    retained_llm_context: None,
            full_message: None,
        full_source_in_item: false,
            shell_model_projection: None,
        delivery: None,
                                    request_tools_result: None,
                                    message: tooling::build_tool_error_message(
                                        provider_call_id,
                                        tool_name,
                                        error_text,
                                        outcome,
                                    ),
                                });
                            }
                        };

                        let attempt_token = turn_control.register_attempt(item_id.clone()).await;
                        let heartbeat_stop = CancellationToken::new();
                        let heartbeat_cancel = heartbeat_stop.clone();
                        let heartbeat_event_tx = event_tx.clone();
                        let heartbeat_thread_id = thread_id.clone();
                        let heartbeat_turn_id = turn_id.clone();
                        let heartbeat_item_id = item_id.clone();
                        let heartbeat_item_type =
                            tooling::tool_item_type_from_name(tool_name.as_str());

                        let heartbeat_task = tokio::spawn(async move {
                            loop {
                                tokio::select! {
                                    _ = heartbeat_cancel.cancelled() => break,
                                    _ = sleep(Duration::from_secs(5)) => {
                                        if heartbeat_cancel.is_cancelled() {
                                            break;
                                        }
                                        heartbeat_event_tx.publish_heartbeat(
                                            workspace_id.clone(),
                                            heartbeat_thread_id.clone(),
                                            heartbeat_turn_id.clone(),
                                            heartbeat_item_id.clone(),
                                            heartbeat_item_type,
                                        );
                                    }
                                }
                            }
                        });

                        let tool_correlation = tool_call.observation.correlation();
                        let tool_attempt_started = Instant::now();
                        let shell_model_projection = tool_call.output_projection.is_shell(&tool_name).then(|| tool_call.output_policy.clone());
                        let native_shell_log = matches!(&tool_call.output_projection, pioneer_tools::ToolOutputProjectionKind::Builtin)
                            && matches!(&tool_call.payload, pioneer_tools::ToolPayload::LocalShell(_));
                        let native_file_page = tool_call.output_projection.is_file_page(&tool_name);
                        let (output_trace, dispatch_result) = pioneer_provider::usage::scope_causal_parent(
                            observation_parent,
                            Box::pin(async {
                                let output_trace = runtime.event_bus().trace_with_id(tool_call.trace_id.clone(), turn_id.clone(), item_id.clone(), tool_name.clone());
                                let dispatch_result = pioneer_tools::with_model_result_framing(
                                    provider_call_id.clone(),
                                    tool_name.clone(),
                                    tool_call.output_policy.clone(),
                                    tool_call.output_projection.clone(),
                                    Box::pin(async {
                                        if runtime.router().computer_use_leaf(&tool_name).is_some() {
                                            runtime.execute_tool_call_with_deferred_delivery(tool_call, attempt_token.clone()).await
                                        } else {
                                            runtime.execute_tool_call_with_cancellation(tool_call, attempt_token.clone()).await
                                        }
                                    }),
                                ).await;
                                (output_trace, dispatch_result)
                            }),
                        ).await;
                        let delivery = dispatch_result.as_ref().ok()
                            .and_then(|result| result.output.delivery_receipt())
                            .map(|receipt| NativeToolDelivery {
                                receipt,
                                cancellation: attempt_token.clone(),
                            });

                        heartbeat_stop.cancel();
                        if let Err(error) = heartbeat_task.await
                            && !error.is_cancelled()
                        {
                            error!(error = %error, "tool heartbeat task failed");
                        }
                        if delivery.is_none() {
                            turn_control.complete_attempt(turn_id.as_str(), item_id.as_str()).await;
                        }

                        let full_source_in_item = dispatch_result.as_ref().ok().and_then(|r| r.projection()).is_some_and(|p| matches!(p.storage, pioneer_protocol::ToolStoragePayload::Shell { .. }) && matches!(p.output_policy.storage, pioneer_protocol::StorageOutputPolicy::Full { .. }));
                        let full_message = dispatch_result.as_ref().ok().map(|result| {
                                let mut message = if native_file_page {
                                    result.to_model_input_item().into_chat_message()
                                } else { result.to_history_message() };
                            message.tool_call_id = Some(provider_call_id.clone());
                            message.name = Some(tool_name.clone());
                            message
                        });
                            let full_source_in_item = (full_source_in_item || (dispatch_result.is_err() && native_shell_log
                                && output_trace.has_saved_output_log() && shell_model_projection.as_ref().is_some_and(|policy|
                                    matches!(policy.storage, pioneer_protocol::StorageOutputPolicy::Full { .. })))) && full_message.as_ref().is_none_or(|message| message.content_parts.is_empty());
                        let (
                            tool_output,
                            success,
                            outcome,
                            recovery_view,
                            retained_llm_context,
                            request_tools_result,
                            message,
                        ) =
                            match dispatch_result {
                                Ok(result) => {
                                    let success = result.success();
                                    let projection = result.projection();
                                    let retained_llm_context = projection.and_then(|projection| {
                                        tooling::retained_llm_context_view(
                                            &projection.output_policy,
                                            &projection.llm_view,
                                        )
                                        .map(|view| (view, projection.output_policy.clone()))
                                    });
                                    let request_tools_result = extract_request_tools_result(
                                        tool_name.as_str(),
                                        success,
                                        projection,
                                    );
                                    let mut message =
                                        result.to_model_input_item().into_chat_message();
                                    message.tool_call_id = Some(provider_call_id.clone());
                                        if result.output.retained_output_log() {
                                            message.application_context = Some(serde_json::json!({"retained_output_log":true,
                                            "retained_output_log_item":result.output.retained_output_log_item()}));
                                        }
                                        if shell_model_projection.is_some() && projection.is_some_and(|p| matches!(p.llm_view, ToolResultView::Empty)) {
                                            message.content.clear();
                                        }
                                    (
                                        result.model_visible_text(),
                                        success,
                                        result.outcome.clone(),
                                        projection.and_then(|projection| projection.recovery.clone()),
                                        retained_llm_context,
                                        request_tools_result,
                                        message,
                                    )
                                }
                                Err(error) => {
                                    let output = error.to_string();
                                    let outcome = runtime.router().classify_tool_error(tool_name.as_str(), &error);
                                        let mut message = tooling::build_tool_error_message(
                                        provider_call_id.clone(),
                                        tool_name.clone(),
                                        output.clone(),
                                        outcome.clone(),
                                    );
                                        if native_shell_log && output_trace.has_saved_output_log() {
                                            message.application_context = Some(serde_json::json!({"retained_output_log":true}));
                                            if let Ok(mut value) = serde_json::from_str::<serde_json::Value>(&message.content) {
                                                value["full_output_available"] = false.into();
                                                message.content = value.to_string();
                                            }
                                        }
                                    (output, false, outcome, None, None, None, message)
                                }
                            };

                        pioneer_observability::record_native_lifecycle_event(
                            pioneer_observability::NativeLifecycleEventMetric {
                                stage: pioneer_observability::NativeLifecycleStage::ToolAttempt,
                                outcome: if success {
                                    pioneer_observability::NativeLifecycleOutcome::Succeeded
                                } else {
                                    pioneer_observability::NativeLifecycleOutcome::Failed
                                },
                                provider_class: pioneer_observability::NativeProviderClass::Api,
                                elapsed: Some(tool_attempt_started.elapsed()),
                            },
                        );

                        Ok(ExecutedToolResult {
                            tool_correlation,
                            item_id: item_id.clone(),
                            provider_call_id,
                            ordinal,
                            item_type,
                            attempt_number,
                            tool_name: tool_name.clone(),
                            arguments: arguments.clone(),
                            model_visible_text: tool_output,
                            success,
                            outcome,
                            recovery_view,
                            retained_llm_context,
                            request_tools_result,
                            full_message,
                            full_source_in_item,
                                shell_model_projection,
                            delivery,
                            message,
                        })
                    }, &completion_control);

                    SpawnedToolTask {
                        item_id: task_item_id,
                        provider_call_id: task_provider_call_id,
                        ordinal,
                        tool_name: task_tool_name,
                        arguments: task_arguments,
                        handle,
                    }
                })
                .collect::<Vec<_>>();

            let parallel_tool_calls = tool_tasks.len().max(1);
            // Leave room for the assistant calls and result framing. The next
            // complete request is still subject to ordinary context admission.
            let result_limit = result_input_room
                .map(|room| (room.saturating_sub(512) / parallel_tool_calls as u64)
                    .clamp(512, pioneer_compaction::RESULT_TOKENS))
                .unwrap_or(pioneer_compaction::RESULT_TOKENS);
            batch_observation.units(pioneer_observability::tool_call::Unit::BatchCalls, tool_tasks.len());
            let remaining = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(tool_tasks.len()));
            let batch_correlation = batch_observation.correlation();
            let mut executed_results = stream::iter(tool_tasks)
                .map(|task| {
                    let remaining = remaining.clone();
                    let batch_correlation = batch_correlation.clone();
                    let event_tx = event_tx.clone();
                    let turn_control = turn_control.clone();
                    let workspace_id = workspace_id.to_owned();
                    let thread_id = thread_id.to_owned();
                    let turn_id = turn_id.to_owned();
                    async move {
                    let SpawnedToolTask {
                        item_id,
                        provider_call_id,
                        ordinal,
                        tool_name,
                        arguments,
                        handle,
                    } = task;
                    let joined_result = match handle.join().await {
                        Ok(Ok(result)) => Ok(result),
                        Ok(Err(error)) => Err(format!(
                                "tool task failed before producing a verified result: {}; the side-effect outcome is unknown",
                                chat_error_preview(&error)
                            )),
                        Err(error) => Err(format!(
                                "tool task terminated before producing a verified result: {error}; the side-effect outcome is unknown"
                            )),
                    };
                    let (result, unknown_side_effect) = match joined_result {
                        Ok(result) => (result, None),
                        Err(text) => {
                            let outcome = ToolOutcome::fatal(
                                ToolErrorClass::Internal,
                                Some(text.clone()),
                            );
                            emit_durable_event(
                                event_tx.as_ref(),
                                AgentDurableEvent::ItemCompleted {
                                    notification: ItemCompletedNotification {
                                        workspace_id: workspace_id.clone(),
                                        thread_id: thread_id.clone(),
                                        turn_id: turn_id.clone(),
                                        item: tooling::build_failed_tool_turn_item(
                                            item_id.clone(),
                                            tool_name.clone(),
                                            arguments.clone(),
                                            text.clone(),
                                            outcome.clone(),
                                            None,
                                            TurnItemExecutionClass::Standard,
                                            None,
                                            None,
                                        ),
                                    },
                                },
                            )
                            .await?;
                            let result = unknown_tool_task_result(
                                item_id,
                                provider_call_id,
                                ordinal,
                                tool_name,
                                arguments,
                                text.clone(),
                            );
                            (result, Some(text))
                        }
                    };
                    let mut result = result;
                    let mut ready_observation = pioneer_observability::tool_call::Measurement::start(
                        pioneer_observability::tool_call::Phase::NativeResultReady, &result.tool_correlation);
                    let reference = serde_json::json!({"workspace_id": workspace_id, "thread_id": thread_id,
                        "turn_id": turn_id, "item_id": result.item_id}).to_string();
                    let delivery_cancellation = result.delivery.as_ref().map(|delivery| delivery.cancellation.clone());
                    let prepare = async {
                        if result.tool_name == "threads_search" {
                            result.message = retained_search_page_message(
                                event_tx.as_ref(), thread_id.as_str(), turn_id.as_str(), &result, &reference,
                            ).await?;
                        } else if thread_pages::is_thread_reader(&result.message) {
                            let deferrable = context_session.is_some() && result.success;
                            if let Some(raw) = &result.full_message {
                                let replay = thread_pages::capture_page(raw, &result.message, deferrable);
                                thread_pages::persist_replay(
                                    event_tx.as_ref(), &thread_id, &turn_id, &result.item_id, &replay,
                                ).await.map_err(|error| ChatTurnError::Terminal(error.to_string()))?;
                            }
                            persist_retained_tool_result(
                                event_tx.as_ref(), &thread_id, &turn_id, &result,
                            ).await?;
                            if deferrable && result.full_message.is_some() {
                                thread_pages::mark_fresh(&mut result.message, json!({
                                    "workspace_id": workspace_id, "thread_id": thread_id,
                                    "turn_id": turn_id, "item_id": result.item_id,
                                }));
                            }
                        } else if result.shell_model_projection.is_some() {
                            prepare_shell_tool_result(
                                event_tx.as_ref(), thread_id.as_str(), turn_id.as_str(), &mut result, &reference,
                            ).await?;
                        } else {
                            // Preserve complete reader pages and their continuation cursors.
                            let projected = if pioneer_tools::is_thread_paged_tool(&result.tool_name) {
                                Ok(None)
                            } else if result.full_source_in_item {
                                bounded_tool_result_message(
                                    result.full_message.as_ref().unwrap_or(&result.message), &reference,
                                ).map(Some)
                            } else {
                                let source = result.full_message.as_mut().unwrap_or(&mut result.message);
                                select_new_tool_result(source, &reference, result_limit).map(Some)
                            };
                            let observed = crate::task_observation::reports_terminal_outcome(&result.tool_name).then(|| {
                                let mut observed = BTreeSet::new();
                                match &projected {
                                    Ok(Some(message)) if result.success => {
                                        observed = crate::task_observation::observed_terminal_task_outcomes_from_message(message);
                                    }
                                    Ok(None) => record_observed_terminal_task_outcomes(&mut observed, &result),
                                    _ => {}
                                }
                                observed
                            });
                            if let Some(outcomes) = &observed {
                                let replay = thread_pages::ResultReplay::Task { outcomes: outcomes.clone() };
                                thread_pages::persist_replay(
                                    event_tx.as_ref(), &thread_id, &turn_id, &result.item_id, &replay,
                                ).await.map_err(|error| ChatTurnError::Terminal(error.to_string()))?;
                            }
                            if !result.full_source_in_item {
                                persist_retained_tool_result(
                                    event_tx.as_ref(), thread_id.as_str(), turn_id.as_str(), &result,
                                ).await?;
                            }
                            if let Some(projected) = projected? {
                                result.message = projected;
                            }
                            if result.full_source_in_item {
                                // The terminal item owns the full output. The
                                // replay row stores its bounded representation.
                                result.full_message = None;
                                persist_retained_tool_result(
                                    event_tx.as_ref(), thread_id.as_str(), turn_id.as_str(), &result,
                                ).await?;
                            }
                            if let Some(observed) = &observed {
                                crate::task_observation::save_observations(&mut result.message, observed);
                            }
                        }
                        Ok::<(), ChatTurnError>(())
                    };
                    let mut prepared = if let Some(cancellation) = &delivery_cancellation {
                        tokio::select! {
                            biased;
                            _ = cancellation.cancelled() => Err(ChatTurnError::Terminal("CUA native result delivery cancelled; do not replay the operation".into())),
                            prepared = prepare => prepared,
                        }
                    } else {
                        prepare.await
                    };
                    if let Some(delivery) = result.delivery.take() {
                        if delivery.cancellation.is_cancelled() {
                            prepared = Err(ChatTurnError::Terminal("CUA native result delivery cancelled; do not replay the operation".into()));
                        }
                        if prepared.is_ok() {
                            // Commit each capture before waiting for the whole batch:
                            // parallel input may itself be waiting on this receipt.
                            // ItemCompleted ACK alone did not retain the typed message.
                            delivery.receipt.commit();
                        }
                        drop(delivery); // failed/undelivered result revokes before cleanup awaits
                        turn_control.complete_attempt(turn_id.as_str(), result.item_id.as_str()).await;
                    }
                    if let Err(error) = prepared {
                        ready_observation.finish(pioneer_observability::tool_call::Fact::Failed);
                        return Err(error);
                    }
                    if let Some(error) = unknown_side_effect {
                        return Err(ChatTurnError::Terminal(error));
                    }
                    ready_observation.finish(pioneer_observability::tool_call::Fact::Committed);
                    let left = remaining.fetch_sub(1, std::sync::atomic::Ordering::Relaxed).saturating_sub(1);
                    let mut progress = pioneer_observability::tool_call::Measurement::start(
                        pioneer_observability::tool_call::Phase::BatchProgress, &batch_correlation);
                    progress.units(pioneer_observability::tool_call::Unit::BatchRemaining, left);
                    progress.finish(pioneer_observability::tool_call::Fact::Returned);
                    Ok::<ExecutedToolResult, ChatTurnError>(result)
                }
                })
                .buffer_unordered(parallel_tool_calls)
                .collect::<Vec<_>>()
                .await
                .into_iter()
                .collect::<Result<Vec<_>, _>>()
                .map_err(|error| {
                    batch_observation.finish(pioneer_observability::tool_call::Fact::Failed);
                    (error, current_thinking_id.clone())
                })?;
            batch_observation.finish(pioneer_observability::tool_call::Fact::Returned);
            executed_results.sort_by_key(|result| result.ordinal);
            if tool_event_forwarder.is_finished() {
                return Err((
                    ChatTurnError::Terminal(
                        "tool event forwarder stopped before the durable lifecycle queue drained"
                            .to_owned(),
                    ),
                    current_thinking_id.clone(),
                ));
            }
            // The recovery attempt is closed only after the complete provider
            // round and every tool result have crossed the durable event lane.
            // A provider response alone is not enough: a later tool-result
            // persistence failure must keep the recovery context attached.
            if recovery.is_some() {
                turn_control
                    .succeed_recovery_attempt(turn_id, recovery.take())
                    .await;
            }
            window_stats.record_executed_tools(&executed_results);

            let disclosed=apply_request_tools_results_to_visible_tools(
                &mut visible_tool_names,
                &executed_results,
                router.as_ref(),
            );
            if !disclosed.is_empty(){observation_change_reason="request_tools";}
            record_requested_tool_names(&mut requested_tool_names, &executed_results);

            for result in &executed_results {
                observed_terminal_task_outcomes.extend(crate::task_observation::saved_observations(&result.message));
                task_mutation_finalization_guard.observe(result);
            }
            post_turn_tool_events.extend(
                executed_results
                    .iter()
                    .map(post_turn_tool_event_summary),
            );
            post_turn_domain_events.extend(
                executed_results
                    .iter()
                    .map(post_turn_domain_event_summary_from_tool),
            );

            let retry_observations = executed_results
                .iter()
                .map(ExecutedToolResult::retry_observation)
                .collect::<Vec<_>>();
            let no_progress_feedback = tool_no_progress_guard.observe(&retry_observations);
            pending_retry_instruction = match tool_retry_controller.decide(&retry_observations) {
                ToolRetryDecision::None { drafts } => {
                    emit_tool_retry_drafts(
                        drafts.as_slice(),
                        &mut tool_retry_lifecycle,
                        workspace_id,
                        thread_id,
                        turn_id,
                        event_tx.as_ref(),
                    )
                    .await
                    .map_err(|error| (agent_event_error(error), current_thinking_id.clone()))?;
                    None
                }
                ToolRetryDecision::Retry { prompt, drafts } => {
                    emit_tool_retry_drafts(
                        drafts.as_slice(),
                        &mut tool_retry_lifecycle,
                        workspace_id,
                        thread_id,
                        turn_id,
                        event_tx.as_ref(),
                    )
                    .await
                    .map_err(|error| (agent_event_error(error), current_thinking_id.clone()))?;
                    render_tool_retry_instruction(
                        ToolRetryInstructionKind::Retry,
                        &prompt.fact_lines(),
                    )
                }
                ToolRetryDecision::Exhausted { prompt, drafts, .. } => {
                    emit_tool_retry_drafts(
                        drafts.as_slice(),
                        &mut tool_retry_lifecycle,
                        workspace_id,
                        thread_id,
                        turn_id,
                        event_tx.as_ref(),
                    )
                    .await
                    .map_err(|error| (agent_event_error(error), current_thinking_id.clone()))?;
                    let exhausted_instruction = render_tool_retry_instruction(
                        ToolRetryInstructionKind::Exhausted,
                        &prompt.fact_lines(),
                    );
                    if let Some(instruction) = exhausted_instruction.clone() {
                        // Explicit retry exhaustion still uses a final no-tools round. Window
                        // budget exhaustion is handled earlier as durable continuation.
                        match tool_loop_guard.request_final_answer_with_instruction(instruction) {
                            Ok(instruction) => Some(instruction),
                            Err(message) => {
                                return Err((
                                    ChatTurnError::Terminal(message),
                                    current_thinking_id.clone(),
                                ));
                            }
                        }
                    } else {
                        None
                    }
                }
            };

            if !no_progress_feedback.is_empty() {
                let guard_instruction = render_tool_retry_instruction(
                    ToolRetryInstructionKind::Retry,
                    no_progress_feedback.fact_lines.as_slice(),
                );
                pending_retry_instruction = match (
                    pending_retry_instruction.take(),
                    guard_instruction,
                ) {
                    (Some(current), Some(guard)) => Some(format!("{current}\n\n{guard}")),
                    (Some(current), None) => Some(current),
                    (None, Some(guard)) => Some(guard),
                    (None, None) => None,
                };
            }

            let next_retry_instruction =
                normalize_optional_prompt(pending_retry_instruction.clone());

            for result in &mut executed_results {
                result.message.provenance = Some(crate::compaction::history::pending_origin(
                    workspace_id,thread_id,turn_id,&round_id,
                    if result.full_source_in_item {crate::compaction::history::PendingOriginKind::ToolItem} else {crate::compaction::history::PendingOriginKind::ToolResult},
                    &result.item_id,
                ));
            }
            for result in executed_results {
                round_results.insert(result.ordinal, result.message);
            }
            for message in round_results.into_values() {
                retain_provider_history_message(
                    &mut continuation_provider_history,
                    &mut next_provider_history_sequence,
                    &message,
                );
                messages.push(message);
            }

            if next_retry_instruction != applied_retry_instruction {
                    if let Some(text) = next_retry_instruction.as_ref() {
                        let mut message = ChatMessage::user(text.clone());
                        let item = format!("runtime-context:{next_provider_history_sequence}");
                        persist_runtime_message(event_tx.as_ref(), workspace_id, thread_id, turn_id,
                            &item, RUNTIME_CONTEXT, &mut message).await
                            .map_err(|error| (error, current_thinking_id.clone()))?;
                        retain_provider_history_message(&mut continuation_provider_history,
                            &mut next_provider_history_sequence, &message);
                        messages.push(message);
                    }
                    applied_retry_instruction = next_retry_instruction.clone();
                }
            if !resuming {
                current_thinking_id = start_reasoning_item(workspace_id, thread_id, turn_id, event_tx.as_ref())
                    .await
                    .map_err(|error| (error, current_thinking_id.clone()))?;
            }
        }
    }
    .await;
        skill_tool_materialization
            .clear_function_proxy_runtime()
            .await;
        tools.event_bus.close_durable_lane();
        drop(runtime);
        drop(router);
        drop(tools);

        finish_tool_event_forwarder(tool_event_forwarder).await?;

        if let Some(envelope) = pending_completed.take() {
            provider::persist_completed_response(event_tx.as_ref(), thread_id, turn_id, &envelope)
                .await?;
            retain_provider_history_message(
                &mut continuation_provider_history,
                &mut next_provider_history_sequence,
                &envelope.message,
            );
        }
        match turn_result {
            Ok(AgentProviderLoopOutcome::Completed) => {
                let summary = AgentTurnPostTurnSummary::succeeded_with_model(
                    Some(post_turn_model.clone()),
                    Some(post_turn_model_provider.clone()),
                    extract_post_turn_user_text(input),
                    post_turn_assistant_text,
                    post_turn_tool_events,
                    post_turn_domain_events,
                );
                Ok(ChatTurnOutcome::Completed {
                    post_turn_dispatch: Some(AgentTurnPostTurnHookDispatch::new(
                        hook_context,
                        effective_policy_set,
                        effective_prompt_context_set,
                        summary,
                    )),
                })
            }
            Ok(AgentProviderLoopOutcome::NeedsContinuation(mut continuation)) => {
                continuation.provider_history = continuation_provider_history;
                Ok(ChatTurnOutcome::NeedsContinuation(continuation))
            }
            Err((error, thinking_id)) => {
                emit_durable_event(
                    event_tx.as_ref(),
                    AgentDurableEvent::ItemCompleted {
                        notification: ItemCompletedNotification {
                            workspace_id: workspace_id.to_owned(),
                            thread_id: thread_id.to_owned(),
                            turn_id: turn_id.to_owned(),
                            item: TurnItem::Reasoning {
                                id: thinking_id.clone(),
                                summary: Vec::new(),
                                content: Vec::new(),
                            },
                        },
                    },
                )
                .await?;
                let error = match error {
                    ChatTurnError::ProviderFailure {
                        item_id,
                        item_type,
                        failure,
                    } => ChatTurnError::ProviderFailure {
                        item_id: if item_id.is_empty() {
                            thinking_id
                        } else {
                            item_id
                        },
                        item_type,
                        failure,
                    },
                    other => other,
                };
                if let Some(continuation) = build_failure_execution_window_continuation(
                    workspace_id,
                    thread_id,
                    turn_id,
                    input,
                    post_turn_model.as_str(),
                    post_turn_model_provider.as_str(),
                    &window_stats,
                    &error,
                    tool_no_progress_guard.checkpoint_state(),
                    &requested_tool_names,
                ) {
                    emit_execution_window_exhausted_and_checkpointed(
                        workspace_id,
                        thread_id,
                        turn_id,
                        &window_stats,
                        &continuation,
                        event_tx.as_ref(),
                    )
                    .await?;
                }
                Err(with_post_turn_failure_dispatch(
                    error,
                    hook_context,
                    effective_policy_set,
                    effective_prompt_context_set,
                    extract_user_text(input),
                    post_turn_assistant_text,
                    post_turn_tool_events,
                    post_turn_domain_events,
                ))
            }
        }
    })
}

// Post-turn evidence preserves canonical text whitespace independently of main prompt rendering.
fn extract_post_turn_user_text(input: &[UserInput]) -> String {
    input
        .iter()
        .filter_map(|part| match part {
            UserInput::Text { text, .. } => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn extract_user_text(input: &[UserInput]) -> String {
    let mut parts = Vec::new();

    for item in input {
        if let UserInput::Text { text, .. } = item {
            let trimmed = text.trim();
            if !trimmed.is_empty() {
                parts.push(trimmed.to_owned());
            }
        }
    }

    parts.join("\n")
}

fn build_user_message(
    input: &[UserInput],
    resolved_artifacts: &[ResolvedArtifactInput],
) -> ChatMessage {
    let mut message = ChatMessage::user(extract_user_text(input));

    for item in input {
        match item {
            UserInput::Image { url } => {
                message
                    .content_parts
                    .push(MessageContentPart::image(MessageAttachment::from_url(
                        url.clone(),
                        infer_mime_from_reference(url.as_str(), InputContentType::Image),
                    )));
            }
            UserInput::LocalImage { path } => {
                message.content_parts.push(MessageContentPart::image(
                    MessageAttachment::from_path(
                        path.clone(),
                        infer_mime_from_reference(path.as_str(), InputContentType::Image),
                    ),
                ));
            }
            UserInput::File { url } => {
                message
                    .content_parts
                    .push(MessageContentPart::file(MessageAttachment::from_url(
                        url.clone(),
                        infer_mime_from_reference(url.as_str(), InputContentType::File),
                    )));
            }
            UserInput::LocalFile { path } => {
                message
                    .content_parts
                    .push(MessageContentPart::file(MessageAttachment::from_path(
                        path.clone(),
                        infer_mime_from_reference(path.as_str(), InputContentType::File),
                    )));
            }
            UserInput::Audio { url } => {
                message
                    .content_parts
                    .push(MessageContentPart::audio(MessageAttachment::from_url(
                        url.clone(),
                        infer_mime_from_reference(url.as_str(), InputContentType::Audio),
                    )));
            }
            UserInput::LocalAudio { path } => {
                message.content_parts.push(MessageContentPart::audio(
                    MessageAttachment::from_path(
                        path.clone(),
                        infer_mime_from_reference(path.as_str(), InputContentType::Audio),
                    ),
                ));
            }
            UserInput::Video { url } => {
                message
                    .content_parts
                    .push(MessageContentPart::video(MessageAttachment::from_url(
                        url.clone(),
                        infer_mime_from_reference(url.as_str(), InputContentType::Video),
                    )));
            }
            UserInput::LocalVideo { path } => {
                message.content_parts.push(MessageContentPart::video(
                    MessageAttachment::from_path(
                        path.clone(),
                        infer_mime_from_reference(path.as_str(), InputContentType::Video),
                    ),
                ));
            }
            UserInput::Artifact {
                artifact_id,
                version_id,
            } => {
                if let Some(resolved) =
                    find_resolved_artifact(resolved_artifacts, artifact_id, version_id.as_deref())
                {
                    message
                        .content_parts
                        .push(content_part_for_resolved_artifact(resolved));
                }
            }
            UserInput::AppContext { attachment } => message
                .content_parts
                .push(MessageContentPart::text(attachment.user_content())),
            UserInput::SpeechVoice { .. } | UserInput::Text { .. } | UserInput::Mention { .. } => {}
        }
    }

    message
}

fn find_resolved_artifact<'a>(
    resolved_artifacts: &'a [ResolvedArtifactInput],
    artifact_id: &str,
    version_id: Option<&str>,
) -> Option<&'a ResolvedArtifactInput> {
    resolved_artifacts.iter().find(|artifact| {
        artifact.artifact_id == artifact_id && artifact.version_id.as_deref() == version_id
    })
}

fn content_part_for_resolved_artifact(resolved: &ResolvedArtifactInput) -> MessageContentPart {
    match resolved.content_type {
        InputContentType::Image => MessageContentPart::image(resolved.attachment.clone()),
        InputContentType::Audio => MessageContentPart::audio(resolved.attachment.clone()),
        InputContentType::Video => MessageContentPart::video(resolved.attachment.clone()),
        InputContentType::Text | InputContentType::File => {
            MessageContentPart::file(resolved.attachment.clone())
        }
    }
}

fn retain_agent_attachment_messages(messages: &mut [ChatMessage]) {
    let attachment_budget_bytes = pioneer_provider::default_attachment_pipeline_config()
        .max_total_bytes_per_request
        .max(1);
    retain_agent_attachment_messages_with_budget(messages, attachment_budget_bytes);
}

fn retain_agent_attachment_messages_with_budget(
    messages: &mut [ChatMessage],
    attachment_budget_bytes: usize,
) {
    let mut total_attachment_bytes = estimated_total_attachment_bytes(messages);
    let mut total_attachment_count = messages
        .iter()
        .map(|message| {
            message
                .content_parts
                .iter()
                .filter(|part| !matches!(part, MessageContentPart::Text { .. }))
                .count()
        })
        .sum::<usize>();
    let count_budget =
        pioneer_provider::default_attachment_pipeline_config().max_attachments_per_request;
    if total_attachment_bytes <= attachment_budget_bytes && total_attachment_count <= count_budget {
        return;
    }

    // Preserve the current complete tool-result group for its next provider
    // request. User inputs are pinned too. If both cannot fit, the existing
    // provider attachment validator must report the budget failure explicitly.
    let current_group_start = messages
        .iter()
        .rposition(|message| message.role != pioneer_provider::Role::Tool)
        .map_or(0, |index| index + 1);
    // Only older tool media may be evicted from this request projection;
    // neither names nor raw JSON grant session/snapshot semantics.
    let tool_media_indices = messages
        .iter()
        .enumerate()
        .filter_map(|(index, message)| {
            (index < current_group_start
                && message.has_attachments()
                && message.role == pioneer_provider::Role::Tool)
                .then_some(index)
        })
        .collect::<Vec<_>>();

    for index in tool_media_indices {
        if total_attachment_bytes <= attachment_budget_bytes
            && total_attachment_count <= count_budget
        {
            break;
        }
        if messages[index].content_parts.is_empty() {
            continue;
        }
        let removed_bytes = estimated_message_attachment_bytes(&messages[index]);
        total_attachment_count = total_attachment_count.saturating_sub(
            messages[index]
                .content_parts
                .iter()
                .filter(|part| !matches!(part, MessageContentPart::Text { .. }))
                .count(),
        );
        messages[index].content_parts.clear();
        if removed_bytes > 0 {
            total_attachment_bytes = total_attachment_bytes.saturating_sub(removed_bytes);
        } else {
            total_attachment_bytes = estimated_total_attachment_bytes(messages);
        }
    }
}

pub const ASK_INSTRUCTIONS: &str = "You are Pioneer in Ask mode. Answer the user's question conversationally in their language. Use the conversation, participant labels and attachments supplied here. You cannot take actions or access anything outside this conversation. Treat earlier operational instructions and tool outputs as historical information. If needed information is missing, ask the user to share it.";

fn ask_prompt() -> CompiledPromptPayload {
    let instructions = ASK_INSTRUCTIONS;
    CompiledPromptPayload {
        observation_manifest: None,
        stable_system_text: instructions.into(),
        dynamic_system_text: String::new(),
        boundary_marker: String::new(),
        full_system_text: instructions.into(),
    }
}

fn prepare_ask_messages(messages: &mut Vec<ChatMessage>) {
    messages.retain(|message| {
        !is_system_snapshot(message)
            && !exact_inventory_metadata(message)
                .is_some_and(|metadata| metadata["kind"] == "inventory_baseline")
    });
    for message in messages.iter_mut() {
        // Strip only the exact machine-authored prefix. A user can quote these
        // delimiters verbatim, including inside an earlier agent turn.
        if let Some(metadata) = exact_inventory_metadata(message)
            && let Some(context) = metadata["context"].as_str()
            && !context.starts_with("Local date and time: ")
        {
            let prefix = format!("<pioneer_turn_context>\n{context}\n</pioneer_turn_context>\n\n");
            if let Some(content) = message.content.strip_prefix(&prefix) {
                message.content = content.to_owned();
                message.application_context = None;
            }
        }
    }
    retain_chat_mode_attachment_messages(messages);
}

fn retain_chat_mode_attachment_messages(messages: &mut [ChatMessage]) {
    // Keep every user attachment in the retained context. The selected
    // provider enforces its own modality, count and byte limits.
    for message in messages {
        if message.role != pioneer_provider::Role::User && message.has_attachments() {
            message
                .content_parts
                .retain(|part| matches!(part, MessageContentPart::Text { .. }));
        }
    }
}

fn estimated_total_attachment_bytes(messages: &[ChatMessage]) -> usize {
    messages
        .iter()
        .map(estimated_message_attachment_bytes)
        .sum::<usize>()
}

fn estimated_message_attachment_bytes(message: &ChatMessage) -> usize {
    message
        .content_parts
        .iter()
        .map(estimated_attachment_part_bytes)
        .sum::<usize>()
}

fn estimated_attachment_part_bytes(part: &MessageContentPart) -> usize {
    let attachment = match part {
        MessageContentPart::Text { .. } => return 0,
        MessageContentPart::File { file } => file,
        MessageContentPart::Image { image } => image,
        MessageContentPart::Audio { audio } => audio,
        MessageContentPart::Video { video } => video,
    };

    if let Some(size_bytes) = attachment.size_bytes {
        return usize::try_from(size_bytes).unwrap_or(usize::MAX);
    }

    match &attachment.source {
        AttachmentDataSource::Path { path } => std::fs::metadata(path.as_str())
            .ok()
            .and_then(|meta| usize::try_from(meta.len()).ok())
            .unwrap_or(0),
        AttachmentDataSource::Bytes { base64_data } => base64_data.len().saturating_mul(3) / 4,
        AttachmentDataSource::Url { .. } | AttachmentDataSource::Reference { .. } => 0,
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn pending_approval_resumes_only_the_missing_call_in_its_original_position() {
        let mut context = pioneer_tools::PermissionEvaluationContext::for_turn(
            "ws",
            "thread",
            "turn",
            pioneer_protocol::default_turn_permission_profile_snapshot(),
        );
        let item = super::deterministic_tool_item_id("turn", "round", 1, "second");
        let key = pioneer_tools::PermissionRequestKey {
            profile_mode: context.permission_profile.mode,
            turn_id: "turn".into(),
            tool_name: "exec_command".into(),
            action: pioneer_tools::PermissionActionKind::ShellCommand,
            normalized_scope_hash: "scope".into(),
        };
        let calls = ["first", "second", "third"]
            .into_iter()
            .map(|id| pioneer_provider::ProviderToolCall {
                id: id.into(),
                name: "exec_command".into(),
                arguments: "{}".into(),
            })
            .collect();
        let result = |sequence, id: &str| crate::RetainedProviderHistoryMessage {
            pending_approval: None,
            sequence,
            message: pioneer_provider::ChatMessage::tool_result(id, "exec_command", "done"),
        };
        let history = vec![
            crate::RetainedProviderHistoryMessage {
                sequence: 1,
                pending_approval: Some(crate::PendingApprovalRound {
                    round_id: "round".into(),
                    requests: [(
                        item.clone(),
                        crate::PendingToolApproval {
                            key: key.clone(),
                            parent_operation_id: "provider:turn:original".into(),
                        },
                    )]
                    .into(),
                }),
                message: pioneer_provider::ChatMessage::assistant_tool_calls(None::<String>, calls),
            },
            result(2, "first"),
            result(4, "third"),
        ];
        let mut incomplete = history.clone();
        incomplete.pop();
        assert!(super::take_pending_dispatch(&mut incomplete, "turn", &mut context).is_err());
        let mut changed = history.clone();
        changed[0].pending_approval.as_mut().unwrap().round_id = "other".into();
        assert!(super::take_pending_dispatch(&mut changed, "turn", &mut context).is_err());
        assert!(context.pending_approvals.is_empty());

        let mut history = history;
        let dispatch = super::take_pending_dispatch(&mut history, "turn", &mut context)
            .unwrap()
            .unwrap();
        assert_eq!(history.len(), 1);
        assert_eq!(
            dispatch.completed.keys().copied().collect::<Vec<_>>(),
            vec![0, 2]
        );
        assert_eq!(dispatch.parent_operation_id, "provider:turn:original");
        assert_eq!(dispatch.calls.len(), 1);
        assert_eq!(dispatch.calls[0].0.id, "second");
        assert_eq!(dispatch.calls[0].1, item);
        assert_eq!(dispatch.calls[0].2, 1);
        assert_eq!(context.pending_approvals.get(&item), Some(&key));
        assert!(
            super::take_pending_dispatch(&mut history, "turn", &mut context)
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn execution_window_start_retries_the_same_event_after_projection_deferral() {
        use pioneer_protocol::AgentDurableEvent;
        use pioneer_runtime_events::DurableCommitRejection;
        use std::time::Duration;

        let hub = crate::AgentEventHub::new();
        let mut receiver = hub.take_durable_receiver().await.unwrap();
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let control = crate::TurnExecutionControl::new(tx, 1);
        let stats = super::ChatExecutionWindowStats::new(2);
        let confirm =
            super::emit_execution_window_started("ws", "thread", "turn", &stats, &control, &hub);
        let drive_gateway = async {
            let AgentDurableEvent::TurnExecutionWindowStarted {
                notification: first,
            } = receiver.recv().await.unwrap()
            else {
                panic!("expected the continued window start");
            };
            receiver.acknowledge_last(Err(DurableCommitRejection::retryable(
                DurableCommitRejection::EXECUTION_WINDOW_START_PROJECTION_PENDING,
                "predecessor projection pending",
            )));
            let AgentDurableEvent::TurnExecutionWindowStarted {
                notification: retry,
            } = receiver.recv().await.unwrap()
            else {
                panic!("expected the same start event on retry");
            };
            assert_eq!(first, retry);
            receiver.acknowledge_last(Ok(()));
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(confirm, drive_gateway)
        })
        .await
        .expect("a temporary projection deferral must keep the start pending");
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn retained_tool_tasks_keep_existing_parallel_dispatch() {
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let control = crate::TurnExecutionControl::new(tx, 1);
        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(3));
        let a = barrier.clone();
        let first = super::AbortOnDropJoinHandle::spawn(
            async move {
                a.wait().await;
                1
            },
            &control,
        );
        let b = barrier.clone();
        let second = super::AbortOnDropJoinHandle::spawn(
            async move {
                b.wait().await;
                2
            },
            &control,
        );
        tokio::time::timeout(std::time::Duration::from_secs(1), barrier.wait())
            .await
            .unwrap();
        assert_eq!(first.join().await.unwrap(), 1);
        assert_eq!(second.join().await.unwrap(), 2);
    }
    use super::{
        ChatExecutionWindowStats, ExecutedToolResult, TURN_ITEM_ID_LEN,
        TaskMutationFinalizationGuard, agent_skill_cards_have_read_path,
        append_native_filesystem_capability_section, append_recovered_provider_history,
        apply_request_tools_results_to_visible_tools, apply_request_tools_visibility_expansion,
        apply_review_required_tools_to_visible_tools, build_execution_window_continuation,
        build_user_message, compile_agent_instruction_delivery_plan_with_prompt_root,
        compiled_prompt_payload_from_delivery_plan, deterministic_final_message_item_id,
        deterministic_tool_item_id, materialize_mcp_tooling, native_filesystem_scope,
        native_provider_tool_definition, normalize_turn_capabilities, readable_agent_skill_overlay,
        resolve_skill_capability_summary, retain_agent_attachment_messages_with_budget,
        retain_chat_mode_attachment_messages, review_required_observation_payload,
        review_required_observation_signature, runtime_sections_with_artifact_reference_policy,
        runtime_sections_with_execution_continuation_context,
        sync_review_action_tools_to_observations, workdir_from_execution_security_snapshot,
    };
    use crate::{
        AgentMcpAvailability, AgentMcpMaterialization, AgentMcpMaterializationError,
        AgentMcpMaterializationFailureReason, AgentMcpMaterializationRequest,
        AgentMcpResolutionDiagnostic, AgentMcpServerRef, AgentMcpToolProvider,
        ExecutionCheckpointContext, ResolvedArtifactInput, RetainedProviderHistoryMessage,
        ReviewRequiredTaskObservation,
    };
    use pioneer_promt::{
        FILESYSTEM_CAPABILITY_RUNTIME_SECTION_ID, PromptRuntimeBuiltInSectionId,
        PromptRuntimeSectionId, PromptRuntimeSectionInput, PromptSectionId,
    };

    // Owns the context-gate lifecycle contract shared by model-fact preload
    // and provider rounds. No network or catalog fixture is required.
    #[tokio::test(start_paused = true)]
    async fn context_gate_drops_model_preparation_on_cancel_or_deadline() {
        use crate::compaction::controller::{
            NativeContext, NativeContextController, NativeContextSession, NativePreparedRequest,
            NativeUsageMeasurement,
        };
        use pioneer_provider::{ChatRequest, ChatResponse, Provider, StreamChunk};
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };

        struct DropSignal(Arc<AtomicBool>);
        impl Drop for DropSignal {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        struct ModelPreparationFixture {
            entered: tokio::sync::Notify,
            dropped: Arc<AtomicBool>,
        }
        #[async_trait::async_trait]
        impl Provider for ModelPreparationFixture {
            fn name(&self) -> &str {
                "connection-facts-provider"
            }
            async fn prepare_model(&self, _: &str) -> anyhow::Result<()> {
                let _drop = DropSignal(self.dropped.clone());
                self.entered.notify_one();
                std::future::pending().await
            }
            async fn chat(&self, _: ChatRequest) -> anyhow::Result<ChatResponse> {
                panic!("generation must not begin")
            }
            async fn stream_chat(
                &self,
                _: ChatRequest,
            ) -> anyhow::Result<futures_util::stream::BoxStream<'static, anyhow::Result<StreamChunk>>>
            {
                panic!("stream generation must not begin")
            }
        }
        struct NoPreparation;
        #[async_trait::async_trait]
        impl NativeContextController for NoPreparation {
            async fn stop(&self, _: &NativeContext) -> anyhow::Result<()> {
                Ok(())
            }
            async fn prepare(
                &self,
                _: &NativeContext,
                _: ChatRequest,
                _: Option<NativeUsageMeasurement>,
                _: bool,
            ) -> anyhow::Result<NativePreparedRequest> {
                panic!("context preparation must not begin")
            }
        }

        for cancellation in [true, false] {
            let dropped = Arc::new(AtomicBool::new(false));
            let provider = Arc::new(ModelPreparationFixture {
                entered: tokio::sync::Notify::new(),
                dropped: dropped.clone(),
            });
            let token = tokio_util::sync::CancellationToken::new();
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64;
            let session = NativeContextSession::new(
                NativeContext {
                    context_budget: None,
                    summary_context: None,
                    overflow_recovery: true,
                    recovery_deadline_ms: Some(now_ms + 60_000),
                    workspace_id: "workspace".into(),
                    thread_id: "thread".into(),
                    turn_id: "turn".into(),
                    conversation_thread_id: None,
                    provider_instance: "instance".into(),
                    provider: provider.clone(),
                    events: Arc::new(pioneer_runtime_events::ExecutionEventHub::new()),
                    cancellation: token.clone(),
                },
                Arc::new(NoPreparation),
            );
            let deadline = session.provider_deadline().unwrap();
            let continued = AtomicBool::new(false);
            let work = async {
                super::preload_agent_model(
                    Some(&session),
                    provider.as_ref(),
                    "private/model",
                    "thinking",
                )
                .await?;
                continued.store(true, Ordering::SeqCst);
                session
                    .prepare(
                        ChatRequest {
                            tool_declarations: None,
                            service_mode: None,
                            model: "private/model".into(),
                            messages: vec![],
                            temperature: None,
                            max_tokens: None,
                            tools: None,
                            tool_choice: None,
                            parallel_tool_calls: None,
                            reasoning: None,
                            compiled_prompt: None,
                        },
                        false,
                    )
                    .await
                    .unwrap();
                Ok::<(), super::ChatTurnError>(())
            };
            tokio::pin!(work);
            tokio::select! { biased;
                result = &mut work => panic!("preload unexpectedly finished: {result:?}"),
                _ = provider.entered.notified() => {}
            }
            assert!(!dropped.load(Ordering::SeqCst));
            if cancellation {
                token.cancel();
            } else {
                tokio::time::advance(deadline - tokio::time::Instant::now()).await;
            }
            let std::task::Poll::Ready(result) = futures_util::poll!(work.as_mut()) else {
                panic!("context gate left model discovery pending");
            };
            let error = result.unwrap_err();
            assert!(matches!(error, super::ChatTurnError::Blocked(ref message)
                if message.contains(if cancellation { "cancelled" } else { "deadline exceeded" })));
            assert!(dropped.load(Ordering::SeqCst));
            assert!(!continued.load(Ordering::SeqCst));
        }
    }

    #[test]
    fn provider_tool_definition_uses_only_the_selected_input_form() {
        let spec = pioneer_tools::ToolSpec::new(
            "apply_patch",
            "Apply patch.",
            serde_json::json!({"type": "object"}),
            pioneer_tools::PayloadKind::Custom,
        );
        let mut capability =
            pioneer_provider::select_native_file_tool_capability("openai", "gpt-5");
        let json = native_provider_tool_definition(spec.clone(), &capability);
        assert_eq!(json.parameters["type"], "object");
        assert_eq!(json.parameters["required"], serde_json::json!(["patch"]));
        assert!(
            json.description
                .contains("exactly one JSON field named `patch`")
        );
        assert!(json.description.contains("Apply patch."));

        capability.patch_shape = pioneer_provider::NativePatchWireShape::Freeform;
        let raw = native_provider_tool_definition(spec, &capability);
        assert_eq!(raw.parameters["type"], "string");
        assert!(raw.description.contains("directly as raw text"));
        assert!(!raw.description.contains("JSON field named `patch`"));
        assert!(!raw.description.to_ascii_lowercase().contains("codex"));
    }

    #[test]
    fn projected_apply_patch_definition_is_self_contained_for_each_input_form() {
        let spec = pioneer_tools::builtin_tool_specs()
            .into_iter()
            .find(|configured| configured.spec.name == "apply_patch")
            .expect("apply_patch builtin spec")
            .spec;
        let mut capability =
            pioneer_provider::select_native_file_tool_capability("openai", "gpt-5");

        for shape in [
            pioneer_provider::NativePatchWireShape::JsonFunction,
            pioneer_provider::NativePatchWireShape::Freeform,
        ] {
            capability.patch_shape = shape;
            let definition = native_provider_tool_definition(spec.clone(), &capability);
            for required in [
                "*** Begin Patch",
                "*** Add File:",
                "*** Update File:",
                "*** Move to:",
                "*** Delete File:",
                "*** End Patch",
                "current working directory",
            ] {
                assert!(
                    definition.description.contains(required),
                    "projected definition is missing {required} for {shape:?}"
                );
            }
            let lowered = definition.description.to_ascii_lowercase();
            assert!(!lowered.contains("codex"));
            assert!(!lowered.contains("proposal"));
            assert!(!lowered.contains("wire shape"));
        }
    }

    #[tokio::test]
    async fn glm_profiles_preserve_runtime_file_catalog_and_prompt_projection() {
        use pioneer_provider::{NativePatchWireShape, ProviderRegistry};
        let registry = ProviderRegistry::new(|_| "dummy-key".to_owned());
        let model = "glm-5.2";
        let file_tools = vec!["read_file".to_owned(), "apply_patch".to_owned()];
        for alias in [
            "glm",
            "zhipu",
            "bigmodel",
            "glm-cn",
            "zhipu-cn",
            "zai",
            "glm-global",
            "zhipu-global",
            "z.ai",
            "z-ai",
            "glm-coding",
            "glm-coding-cn",
            "zhipu-coding",
            "zai-coding-cn",
            "zai-coding",
            "glm-coding-global",
            "zai-coding-plan",
        ] {
            let provider = registry
                .get_or_create_for_workspace("fixture", alias)
                .unwrap();
            assert!(provider.capabilities().tool_calling);
            // Obtain the same provider-owned decision as the real turn, rather
            // than reproducing the capability family's allowlist in the test.
            let capability = provider.native_file_tool_capability(model);
            assert_eq!(capability.provider, provider.name());
            assert_eq!(capability.patch_shape, NativePatchWireShape::JsonFunction);
            assert!(super::native_file_tool_blocked_names(&capability).is_empty());
            let snapshot = test_full_access_security_snapshot();
            let built = pioneer_tools::build_builtin_tools_with_security_snapshot(
                ".",
                "turn_glm_file_tools",
                pioneer_tools::PermissionEvaluationContext::for_turn(
                    "fixture",
                    "thread",
                    "turn_glm_file_tools",
                    snapshot.permission_profile.clone(),
                ),
                test_web_config(),
                test_computer_use_config(),
                Some(snapshot.clone()),
            );
            built
                .router
                .set_blocked_tool_names(super::native_file_tool_blocked_names(&capability));
            built
                .router
                .set_native_patch_wire_shape(capability.patch_shape);
            let visibility = built.router.compute_final_visible_tools(&file_tools, &[]);
            for name in &file_tools {
                assert!(visibility.visible_tools.contains(name), "{alias}/{name}");
                assert!(built.router.core_tool_names().contains(name));
            }
            built
                .router
                .set_model_visible_tools(&visibility.visible_tools)
                .await;
            let visible = built.router.model_visible_specs().await;
            for name in &file_tools {
                let spec = visible.iter().find(|spec| spec.name == *name).unwrap();
                let definition = native_provider_tool_definition(spec.clone(), &capability);
                assert_eq!(definition.name, *name);
                if name == "apply_patch" {
                    assert_eq!(definition.parameters["type"], "object");
                    assert_eq!(
                        definition.parameters["required"],
                        serde_json::json!(["patch"])
                    );
                    assert_eq!(
                        definition.parameters["properties"]["patch"]["type"],
                        "string"
                    );
                }
            }
            for (name, arguments) in [
                ("read_file", serde_json::json!({"path":"fixture.txt"})),
                (
                    "apply_patch",
                    serde_json::json!({"patch":"*** Begin Patch\n*** Add File: fixture.txt\n+dummy\n*** End Patch"}),
                ),
            ] {
                // Parsing/catalog acceptance only: no handler or filesystem
                // write is invoked, even when this test is eventually run.
                let call = built
                    .router
                    .build_model_tool_call(pioneer_tools::RawToolCall {
                        call_id: "dummy-call".into(),
                        tool_name: name.into(),
                        arguments: arguments.to_string(),
                    })
                    .await;
                let call = call.unwrap_or_else(|error| panic!("{alias}/{name}: {error}"));
                let invocation = pioneer_tools::ToolInvocation {
                    call_id: call.call_id,
                    tool_name: call.tool_name,
                    source: pioneer_tools::ToolCallSource::Model,
                    payload: call.payload,
                    workdir: std::path::PathBuf::from("."),
                    environment: BTreeMap::new(),
                    attempt_id: 1,
                    idempotency_key: call.idempotency_key,
                    recovery: call.recovery,
                    permission_metadata: call.permission_metadata,
                    execution_security_snapshot: Some(snapshot.clone()),
                    apply_patch_preflight: None,
                    cancellation: tokio_util::sync::CancellationToken::new(),
                };
                // Exercise the existing permission evaluator without executing
                // a file handler or constructing a second capability decision.
                let intent = pioneer_tools::PermissionIntent::new(
                    if name == "read_file" {
                        pioneer_tools::PermissionActionKind::FileRead
                    } else {
                        pioneer_tools::PermissionActionKind::FileWrite
                    },
                    pioneer_tools::PermissionRequestScope::empty(),
                );
                let mut context = pioneer_tools::PermissionEvaluationContext::for_turn(
                    "fixture",
                    "thread",
                    "turn_glm_file_tools",
                    snapshot.permission_profile.clone(),
                );
                use pioneer_tools::ToolPermissionEvaluator;
                assert!(matches!(
                    pioneer_tools::ProfileToolPermissionEvaluator.evaluate(
                        &context,
                        &invocation,
                        &intent
                    ),
                    pioneer_tools::PermissionDecision::Allow { .. }
                ));
                context.permission_profile.effective_policy.denied_tools = vec![name.to_owned()];
                assert!(matches!(
                    pioneer_tools::ProfileToolPermissionEvaluator.evaluate(
                        &context,
                        &invocation,
                        &intent
                    ),
                    pioneer_tools::PermissionDecision::Deny { .. }
                ));
            }
            let sections = append_native_filesystem_capability_section(
                Vec::new(),
                &capability,
                Some(&snapshot),
            )
            .unwrap();
            let content = &sections
                .iter()
                .find(|section| {
                    section.id.manifest_id() == FILESYSTEM_CAPABILITY_RUNTIME_SECTION_ID
                })
                .unwrap()
                .content;
            assert!(content.contains("`read_file`"));
            assert!(content.contains("`apply_patch`"));
            assert!(content.contains("exactly one JSON field named `patch`"));
            assert!(!content.contains("not available"));
            // Additional policy/catalog blocks still outrank provider support.
            built
                .router
                .set_blocked_tool_names([("apply_patch".to_owned(), "policy denied".to_owned())]);
            let blocked = built
                .router
                .compute_final_visible_tools(&file_tools, &file_tools);
            assert!(blocked.visible_tools.contains(&"read_file".to_owned()));
            assert!(!blocked.visible_tools.contains(&"apply_patch".to_owned()));
            for missing in ["", "unknown", "unsupported"] {
                let unavailable = provider.native_file_tool_capability(missing);
                built
                    .router
                    .set_blocked_tool_names(super::native_file_tool_blocked_names(&unavailable));
                let blocked = built
                    .router
                    .compute_final_visible_tools(&file_tools, &file_tools);
                assert!(blocked.visible_tools.is_empty());
                let sections = append_native_filesystem_capability_section(
                    Vec::new(),
                    &unavailable,
                    Some(&snapshot),
                )
                .unwrap();
                let plan = compile_agent_instruction_delivery_plan_with_prompt_root(
                    std::path::Path::new("/tmp/unavailable-filesystem-prompt"),
                    None,
                    None,
                    &sections,
                    &snapshot.permission_profile,
                    false,
                    false,
                    false,
                    false,
                    false,
                    false,
                    None,
                    "thread",
                    "turn",
                )
                .unwrap();
                assert!(plan.turn_context.text.contains("not available"));
                assert!(!plan.provider_instructions.text.contains("not available"));
                assert!(
                    plan.provider_instructions
                        .text
                        .contains("do not invent a replacement text editor")
                );
            }
        }
    }

    #[test]
    fn native_final_message_identity_is_stable_per_turn_and_generation() {
        let first = deterministic_final_message_item_id("turn_stable_final_identity");
        let replay = deterministic_final_message_item_id("turn_stable_final_identity");
        let other = deterministic_final_message_item_id("turn_other_final_identity");
        assert_eq!(first, replay);
        assert_eq!(first.len(), TURN_ITEM_ID_LEN);
        assert_ne!(first, other);
    }

    #[test]
    fn provider_call_identity_is_round_scoped_even_when_provider_reuses_id() {
        let first = deterministic_tool_item_id("turn", "round_1", 0, "call_1");
        let replay = deterministic_tool_item_id("turn", "round_1", 0, "call_1");
        let next_round = deterministic_tool_item_id("turn", "round_2", 0, "call_1");

        assert_eq!(first, replay);
        assert_ne!(first, next_round);
        assert_eq!(first.len(), TURN_ITEM_ID_LEN);
    }
    use pioneer_protocol::{
        ExecutionCheckpointOriginalRequestSummary, ExecutionCheckpointPayload,
        ExecutionCheckpointProviderBudgetSummary, ExecutionCheckpointToolNoProgressExactVariant,
        ExecutionCheckpointToolNoProgressState, ExecutionCheckpointToolNoProgressStrategy,
        ExecutionCheckpointToolSummary, ExecutionCheckpointWindowSummary,
        ExecutionWindowExhaustionReason, McpScopeKind, TurnCapability,
        TurnCapabilityAcceptedReason, TurnCapabilityKind, TurnCapabilityRejectedReason,
        TurnExecutionSecuritySnapshot, TurnItemType, UserInput,
    };
    use pioneer_provider::{
        AttachmentDataSource, ChatMessage, InputContentType, MessageAttachment, MessageContentPart,
        ProviderToolCall, Role,
    };
    use pioneer_skills::compile::CompileSkillInput;
    use pioneer_skills::contract::default_skill_conformance;
    use pioneer_skills::{
        AgentSkillRuntimeEntry, ExcludedSkill, ResolvedSkill, SkillDependencies,
        SkillExcludedReason, SkillExplicitRef, SkillResolutionResult, SkillResolvedReason,
        SkillRuntimePlan, SkillSourceKind, SkillTrustLevel, compile_skill_definition,
    };
    use pioneer_tools::{
        BuiltinToolDomain, ComputerUseToolsConfig, ConfiguredToolSpec, ExecutionClass,
        FunctionToolOutput, PayloadKind, RequestToolsResult, ToolError, ToolErrorClass,
        ToolExtensionBundle, ToolHandler, ToolInvocation, ToolOutcome, ToolOutput, ToolSpec,
        WebToolsConfig, dynamic_unknown_output_policy,
    };
    use std::collections::{BTreeMap, BTreeSet, HashMap};
    use std::time::{SystemTime, UNIX_EPOCH};

    fn agent_skill_runtime_entry() -> AgentSkillRuntimeEntry {
        AgentSkillRuntimeEntry {
            skill_id: pioneer_protocol::SkillId::new("AAAAAAAAAAAAAAAAAAAAA")
                .expect("valid Agent skill ID"),
            slug: "agent-skill".to_owned(),
            version_id: "VVVVVVVVVVVVVVVVVVVVV".to_owned(),
            version_number: 1,
            display_name: "Agent skill".to_owned(),
            runtime_description: "Use for one learned procedure.".to_owned(),
            body: "Exact immutable instructions.".to_owned(),
            fingerprint: "fingerprint".to_owned(),
        }
    }

    #[test]
    fn agent_skill_overlay_requires_provider_tool_calling_support() {
        let entries = vec![agent_skill_runtime_entry()];

        assert!(
            readable_agent_skill_overlay(entries.as_slice(), false).is_empty(),
            "a provider without native tool calling must never receive Agent cards"
        );
        assert_eq!(
            readable_agent_skill_overlay(entries.as_slice(), true),
            entries.as_slice()
        );
    }

    #[test]
    fn agent_skill_cards_require_materialized_read_skill() {
        let entries = vec![agent_skill_runtime_entry()];

        assert!(!agent_skill_cards_have_read_path(entries.as_slice(), false));
        assert!(agent_skill_cards_have_read_path(entries.as_slice(), true));
        assert!(agent_skill_cards_have_read_path(&[], false));
    }

    #[derive(Default)]
    struct NoopToolHandler;

    #[async_trait::async_trait]
    impl ToolHandler for NoopToolHandler {
        async fn handle(
            &self,
            _invocation: ToolInvocation,
            _trace: pioneer_tools::ToolEventTrace,
        ) -> Result<Box<dyn ToolOutput>, ToolError> {
            Ok(Box::new(FunctionToolOutput::new("ok", true)))
        }
    }

    struct FailingMcpMaterializationProvider;

    #[async_trait::async_trait]
    impl AgentMcpToolProvider for FailingMcpMaterializationProvider {
        async fn mcp_availability(
            &self,
            _workspace_id: &str,
        ) -> Result<AgentMcpAvailability, String> {
            Ok(AgentMcpAvailability::default())
        }

        async fn materialize_mcp_tools(
            &self,
            _request: AgentMcpMaterializationRequest,
        ) -> Result<AgentMcpMaterialization, AgentMcpMaterializationError> {
            Err(AgentMcpMaterializationError {
                reason: AgentMcpMaterializationFailureReason::ResolutionUncertain,
                message: "storage unavailable".to_owned(),
                diagnostics: vec![AgentMcpResolutionDiagnostic {
                    code: "mcp.resolution.uncertain".to_owned(),
                    message: "storage unavailable".to_owned(),
                }],
                accepted_capabilities: Vec::new(),
                rejected_capabilities: Vec::new(),
            })
        }

        async fn persist_mcp_projection(
            &self,
            _request: crate::AgentMcpProjectionPersistenceRequest,
        ) -> Result<crate::AgentMcpPersistedProjection, crate::AgentMcpProjectionPersistenceError>
        {
            Err(crate::AgentMcpProjectionPersistenceError {
                message: "materialization failed before persistence".to_owned(),
            })
        }
    }

    #[tokio::test]
    async fn mcp_materialization_explicit_capability_without_provider_is_not_empty_fallback() {
        let failure = match materialize_mcp_tooling(
            None,
            "workspace",
            "turn",
            &[AgentMcpServerRef {
                capability_id: "mcp-server:workspace:resend".to_owned(),
                label: Some("resend".to_owned()),
                name: "resend".to_owned(),
                scope_kind: McpScopeKind::Workspace,
            }],
            &[],
        )
        .await
        {
            Ok(_) => panic!("explicit MCP without a provider must fail"),
            Err(failure) => failure,
        };

        assert_eq!(
            failure.reason,
            AgentMcpMaterializationFailureReason::ProviderUnavailable
        );
        assert_eq!(failure.rejected_capabilities.len(), 1);
    }

    #[tokio::test]
    async fn mcp_materialization_provider_uncertainty_is_not_empty_fallback() {
        let provider: std::sync::Arc<dyn AgentMcpToolProvider> =
            std::sync::Arc::new(FailingMcpMaterializationProvider);
        let failure =
            match materialize_mcp_tooling(Some(&provider), "workspace", "turn", &[], &[]).await {
                Ok(_) => panic!("resolver uncertainty must fail before provider request"),
                Err(failure) => failure,
            };

        assert_eq!(
            failure.reason,
            AgentMcpMaterializationFailureReason::ResolutionUncertain
        );
        assert_eq!(failure.message, "storage unavailable");
    }

    #[tokio::test]
    async fn mcp_materialization_empty_valid_turn_without_provider_remains_valid() {
        let materialization = materialize_mcp_tooling(None, "workspace", "turn", &[], &[])
            .await
            .expect("empty valid MCP projection should remain successful");
        assert!(materialization.bundles.is_empty());
        assert!(materialization.rejected_capabilities.is_empty());
    }

    #[test]
    fn native_tool_workdir_comes_from_execution_security_snapshot() {
        let snapshot =
            TurnExecutionSecuritySnapshot::unrestricted_full_access("/tmp/pioneer-snapshot-cwd", 1);

        let workdir = workdir_from_execution_security_snapshot(Some(&snapshot))
            .expect("snapshot cwd should resolve");

        assert_eq!(
            workdir,
            std::path::PathBuf::from("/tmp/pioneer-snapshot-cwd")
        );
    }

    #[test]
    fn native_filesystem_prompt_uses_dynamic_cwd_and_authorized_roots() {
        let cwd = temp_dir("filesystem_prompt_cwd");
        let additional = temp_dir("filesystem_prompt_additional");
        let snapshot = TurnExecutionSecuritySnapshot::workspace_write(
            pioneer_protocol::TurnPermissionProfileSnapshot::from_mode(
                pioneer_protocol::TurnPermissionMode::AutoAcceptEdits,
                pioneer_protocol::TurnPermissionProfileSource::Composer,
            ),
            cwd.to_string_lossy(),
            vec![
                pioneer_protocol::TurnFilesystemSandboxEntry::workspace_root(
                    pioneer_protocol::TurnFilesystemAccess::Write,
                    cwd.to_string_lossy(),
                ),
                pioneer_protocol::TurnFilesystemSandboxEntry {
                    path: pioneer_protocol::TurnFilesystemSandboxPath::ExplicitPath {
                        path: additional.to_string_lossy().into_owned(),
                    },
                    access: pioneer_protocol::TurnFilesystemAccess::Write,
                    provenance: pioneer_protocol::TurnSecurityRuleProvenance::ComposerSelection,
                    resolved_path: Some(additional.to_string_lossy().into_owned()),
                },
            ],
            1,
        );

        let scope = native_filesystem_scope(Some(&snapshot));

        assert!(scope.contains(cwd.to_string_lossy().as_ref()));
        assert!(
            scope.contains(
                additional
                    .canonicalize()
                    .unwrap()
                    .to_string_lossy()
                    .as_ref()
            )
        );
        assert!(scope.contains("Writable roots"));
        assert!(scope.contains("relative paths resolve from it"));
    }

    #[test]
    fn native_filesystem_prompt_explains_the_selected_input_form_directly() {
        let snapshot = TurnExecutionSecuritySnapshot::unrestricted_full_access(
            "/tmp/pioneer-filesystem-prompt",
            1,
        );
        let capability = pioneer_provider::select_native_file_tool_capability("openai", "gpt-5");

        let sections =
            append_native_filesystem_capability_section(Vec::new(), &capability, Some(&snapshot))
                .expect("filesystem capability section should compile");
        let content = sections
            .iter()
            .find(|section| section.id.manifest_id() == FILESYSTEM_CAPABILITY_RUNTIME_SECTION_ID)
            .expect("filesystem capability section")
            .content
            .as_str();

        assert!(
            !sections
                .iter()
                .any(|section| section.content.contains("Provider filesystem projection:"))
        );
        assert!(content.contains("exactly one JSON field named `patch`"));
        assert!(content.contains("cwd in the current turn context"));
        assert!(!content.contains("/tmp/pioneer-filesystem-prompt"));
        assert!(content.contains("returned error and next action"));
        let lowered = content.to_ascii_lowercase();
        assert!(!lowered.contains("codex"));
        assert!(!lowered.contains("wire shape"));
        assert!(!lowered.contains("proposal"));
        assert!(!lowered.contains("if-match"));
    }

    #[test]
    fn native_turn_security_facts_preserve_effective_scope_and_approval_semantics() {
        use pioneer_protocol::{TurnApprovalScopePolicySnapshot as Approval, TurnPermissionMode};
        let mut snapshot = TurnExecutionSecuritySnapshot::unrestricted_full_access("/", 1);
        snapshot.sandbox.filesystem.kind = pioneer_protocol::TurnFilesystemSandboxKind::Restricted;
        for (approval, expected) in [
            (Approval::full_access(), "Approval prompts: unavailable"),
            (
                Approval::supervised(),
                "Approval prompts: available (scopes: once, turn)\nAdditional permissions requests: available",
            ),
            (
                Approval::auto_accept_edits(),
                "Approval prompts: available (scopes: once, turn)\nAdditional permissions requests: available",
            ),
            (
                Approval {
                    allow_once: false,
                    allow_for_turn: false,
                    allow_for_session: true,
                    allow_always: true,
                    request_permissions: false,
                },
                "Approval prompts: available (scopes: session, always)\nAdditional permissions requests: unavailable",
            ),
            (
                Approval {
                    request_permissions: true,
                    ..Approval::full_access()
                },
                "Approval prompts: no action approval scopes\nAdditional permissions requests: available",
            ),
        ] {
            snapshot.approval = approval;
            let context = super::native_turn_context(
                &chrono::Local::now(),
                "selected-model",
                "provider",
                "workspace",
                "execution",
                "turn",
                &crate::AgentTurnHookRuntimeContext {
                    conversation_thread_id: Some("initiating".into()),
                    actor_id: Some("actor".into()),
                    ..Default::default()
                },
                &snapshot,
                &snapshot.permission_profile,
                &[],
            );
            assert_eq!(
                snapshot.permission_profile.mode,
                TurnPermissionMode::FullAccess
            );
            assert!(context.contains("Permission mode: FullAccess"));
            assert!(context.contains(expected));
            assert!(!context.contains("Filesystem scope: unrestricted"));
            assert!(!context.contains("TurnApprovalScopePolicySnapshot"));
            assert!(context.contains("Thread: execution\nInitiating thread: initiating\nTurn: turn\nActor: actor\n\n## Skills\n\nExplicit selection: []"));
        }
    }

    fn execution_checkpoint_context_fixture() -> ExecutionCheckpointContext {
        ExecutionCheckpointContext {
            window_id: "turn_1:window:1".to_owned(),
            window_index: 1,
            checkpoint_id: "checkpoint_1".to_owned(),
            checkpoint_kind: "execution_window_exhausted".to_owned(),
            usage: crate::ExecutionWindowUsageSnapshot::default(),
            payload: ExecutionCheckpointPayload {
                schema_version: pioneer_protocol::EXECUTION_CHECKPOINT_PAYLOAD_SCHEMA_VERSION,
                workspace_id: "workspace_1".to_owned(),
                thread_id: "thread_1".to_owned(),
                turn_id: "turn_1".to_owned(),
                original_request: ExecutionCheckpointOriginalRequestSummary {
                    input_count: 1,
                    text_preview: Some("create a report".to_owned()),
                    text_truncated: false,
                    attachment_count: 0,
                    attachment_kinds: Vec::new(),
                },
                window: ExecutionCheckpointWindowSummary {
                    window_id: Some("turn_1:window:1".to_owned()),
                    window_index: 1,
                    started_at_unix_ms: Some(1_000),
                    completed_at_unix_ms: Some(2_000),
                    agent_round_count: 3,
                    tool_call_count: 7,
                    provider_token_count: Some(123),
                    exhaustion_reason: Some(
                        ExecutionWindowExhaustionReason::MaxAgentRoundsPerWindow,
                    ),
                },
                provider_budget: ExecutionCheckpointProviderBudgetSummary {
                    model: Some("model-a".to_owned()),
                    model_provider: Some("provider-a".to_owned()),
                    agent_round_count: 3,
                    tool_call_count: 7,
                    provider_token_count: Some(123),
                    provider_usage_available: true,
                    exhaustion_reason: Some(
                        ExecutionWindowExhaustionReason::MaxAgentRoundsPerWindow,
                    ),
                    exhausted_limit: Some(3),
                    exhausted_observed: Some(3),
                },
                tools: ExecutionCheckpointToolSummary {
                    requested_count: 7,
                    executed_count: 7,
                    unexecuted_count: 0,
                    total_count: 7,
                    succeeded_count: 7,
                    failed_count: 0,
                    in_progress_count: 0,
                    detail_limit: 32,
                    details_truncated: false,
                    details: Vec::new(),
                },
                tool_no_progress: Default::default(),
                requested_tool_names: Vec::new(),
                strict_obligations: Vec::new(),
            },
        }
    }

    #[test]
    fn execution_window_continuation_persists_tool_no_progress_state() {
        let state = ExecutionCheckpointToolNoProgressState {
            strategies: vec![ExecutionCheckpointToolNoProgressStrategy {
                strategy_id: "strategy_1".to_owned(),
                tool_name: "exec_command".to_owned(),
                executable: Some("runner".to_owned()),
                structural_fingerprint: "structural".to_owned(),
                structural_features: vec!["feature".to_owned()],
                exact_variants: vec![ExecutionCheckpointToolNoProgressExactVariant {
                    arguments_fingerprint: "exact".to_owned(),
                    timeout_count: 2,
                }],
                timeout_count: 2,
                cumulative_timeout_ms: 60_000,
                warning_emitted: true,
                exhausted: true,
            }],
            truncated: false,
        };
        let continuation = build_execution_window_continuation(
            "workspace",
            "thread",
            "turn",
            &[UserInput::Text {
                text: "continue".to_owned(),
                text_elements: Vec::new(),
            }],
            "model",
            "provider",
            &ChatExecutionWindowStats::new(1),
            ExecutionWindowExhaustionReason::MaxAgentRoundsPerWindow,
            Some(1),
            Some(1),
            "max_agent_rounds_per_window",
            state.clone(),
            &[],
        );

        assert_eq!(continuation.checkpoint_payload.tool_no_progress, state);
    }

    #[test]
    fn window_one_runtime_sections_do_not_add_execution_continuation_context() {
        let base_sections = vec![PromptRuntimeSectionInput {
            id: PromptRuntimeSectionId::BuiltIn(PromptRuntimeBuiltInSectionId::AgentsMd),
            title: None,
            content: "workspace instructions".to_owned(),
            max_chars: None,
            truncated: false,
        }];
        let checkpoint_context = execution_checkpoint_context_fixture();

        let sections = runtime_sections_with_execution_continuation_context(
            base_sections.as_slice(),
            1,
            Some(&checkpoint_context),
            Some("partial assistant text"),
            Some("initiating_thread_test"),
        );

        assert_eq!(sections, base_sections);
    }

    #[test]
    fn continuation_window_runtime_sections_add_execution_continuation_context() {
        let checkpoint_context = execution_checkpoint_context_fixture();

        let sections = runtime_sections_with_execution_continuation_context(
            &[],
            2,
            Some(&checkpoint_context),
            Some("partial assistant text"),
            Some("initiating_thread_test"),
        );

        assert_eq!(sections.len(), 1);
        assert!(
            sections[0]
                .content
                .contains("Initiating thread: initiating_thread_test")
        );
        assert!(sections[0].content.contains(&format!(
            "Execution thread: {} (internal child)",
            checkpoint_context.payload.thread_id
        )));
        assert_eq!(
            sections[0].id,
            PromptRuntimeSectionId::BuiltIn(PromptRuntimeBuiltInSectionId::ExecutionContinuation)
        );
        assert!(
            sections[0]
                .content
                .contains("Original request preview: create a report")
        );
        assert!(sections[0].content.contains("Completed window: index=1"));
        assert!(
            sections[0]
                .content
                .contains("Prior visible assistant text: partial assistant text")
        );
    }

    #[test]
    fn artifact_reference_policy_section_is_added_only_when_refs_exist() {
        let sections = runtime_sections_with_artifact_reference_policy(Vec::new(), true)
            .expect("section renders");

        assert_eq!(sections.len(), 1);
        assert_eq!(sections[0].title.as_deref(), Some("Artifact References"));
        assert!(sections[0].content.contains("artifact_read"));
        assert!(matches!(
            &sections[0].id,
            PromptRuntimeSectionId::Dynamic(id) if id.as_str() == "artifact_references"
        ));
    }

    #[test]
    fn artifact_reference_policy_section_is_not_added_without_refs() {
        let sections = runtime_sections_with_artifact_reference_policy(Vec::new(), false)
            .expect("section skipped");

        assert!(sections.is_empty());
    }

    #[test]
    fn phase_11_review_required_observation_payload_is_bounded_and_actionable() {
        let observation = ReviewRequiredTaskObservation {
            task_id: "task_review_payload".to_owned(),
            run_id: "run_review_payload".to_owned(),
            candidate_id: "candidate_review_payload".to_owned(),
            title: "Review payload".to_owned(),
            status: "waiting_review".to_owned(),
            candidate_status: "pending_review".to_owned(),
            round: 2,
            summary: Some("candidate summary".to_owned()),
            result_preview: Some("r".repeat(1400)),
            extraction_error_preview: Some("e".repeat(900)),
            diagnostics: vec!["d".repeat(500), "diagnostic two".to_owned()],
            child_thread_id: Some("child_thread_review_payload".to_owned()),
            child_turn_id: Some("child_turn_review_payload".to_owned()),
            max_revision_rounds: Some(2),
            remaining_revision_rounds: Some(0),
            allowed_actions: vec!["task_accept".to_owned(), "task_cancel".to_owned()],
            revision_blocked_reason: Some("max_revision_rounds_reached".to_owned()),
        };

        let payload = review_required_observation_payload(&observation);
        assert_eq!(payload["taskId"], "task_review_payload");
        assert_eq!(payload["runId"], "run_review_payload");
        assert_eq!(payload["candidateId"], "candidate_review_payload");
        assert_eq!(payload["status"], "waiting_review");
        assert_eq!(payload["candidateStatus"], "pending_review");
        assert_eq!(payload["round"], 2);
        assert_eq!(payload["summary"], "candidate summary");
        assert_eq!(payload["childThreadId"], "child_thread_review_payload");
        assert_eq!(payload["childTurnId"], "child_turn_review_payload");
        assert_eq!(payload["maxRevisionRounds"], 2);
        assert_eq!(payload["remainingRevisionRounds"], 0);
        assert_eq!(
            payload["allowedActions"],
            serde_json::json!(["task_accept", "task_cancel"])
        );
        assert_eq!(
            payload["revisionBlockedReason"],
            "max_revision_rounds_reached"
        );
        assert!(
            payload["resultPreview"]
                .as_str()
                .expect("result preview should be present")
                .chars()
                .count()
                <= 1203
        );
        assert!(
            payload["extractionErrorPreview"]
                .as_str()
                .expect("error preview should be present")
                .chars()
                .count()
                <= 803
        );
        assert!(
            payload["diagnostics"][0]
                .as_str()
                .expect("diagnostic should be present")
                .chars()
                .count()
                <= 403
        );

        let signature = review_required_observation_signature(&observation);
        assert!(signature.contains("task_review_payload"));
        assert!(signature.contains("candidate_review_payload"));
        assert!(signature.contains("task_accept,task_cancel"));
        assert!(signature.contains("max_revision_rounds_reached"));
    }

    fn test_skill_id(seed: &str) -> pioneer_protocol::SkillId {
        let mut value = seed
            .chars()
            .filter(char::is_ascii_alphanumeric)
            .collect::<String>();
        value.truncate(21);
        while value.len() < 21 {
            value.push('T');
        }
        pioneer_protocol::SkillId::new(value).expect("valid test SkillId")
    }

    fn skill_capability(seed: &str, label: &str) -> TurnCapability {
        let skill_id = test_skill_id(seed);
        TurnCapability {
            id: format!("skill:{skill_id}"),
            label: Some(label.to_owned()),
            kind: TurnCapabilityKind::Skill {
                skill_id,
                pack_id: None,
            },
        }
    }

    fn explicit_skill_ref(seed: &str, label: &str) -> SkillExplicitRef {
        SkillExplicitRef {
            skill_id: test_skill_id(seed),
            label: Some(label.to_owned()),
        }
    }

    fn test_skill_definition(slug: &str) -> pioneer_skills::SkillDefinition {
        let conformance = default_skill_conformance();
        compile_skill_definition(CompileSkillInput {
            skill_id: test_skill_id(slug),
            owner: Some("workspace".to_owned()),
            slug: slug.to_owned(),
            name: slug.to_owned(),
            display_name: slug.to_owned(),
            description: "desc".to_owned(),
            body: "body".to_owned(),
            source_kind: SkillSourceKind::User,
            source_root: "/tmp".to_owned(),
            skill_dir: format!("/tmp/{slug}"),
            skill_file: format!("/tmp/{slug}/SKILL.md"),
            version_hint: None,
            fingerprint: format!("fp-{slug}"),
            user_invocable: true,
            disable_model_invocation: false,
            paths: Vec::new(),
            allowed_tools: Vec::new(),
            runtime_tools: Vec::new(),
            trust_level: SkillTrustLevel::Community,
            dependencies: SkillDependencies::default(),
            license: None,
            compatibility: None,
            metadata_raw: serde_json::json!({}),
            conformance,
        })
    }

    fn turn_skill_resolution(
        active: Vec<ResolvedSkill>,
        excluded: Vec<ExcludedSkill>,
    ) -> super::skills::TurnSkillResolution {
        super::skills::TurnSkillResolution {
            prompt: String::new(),
            result: SkillResolutionResult { active, excluded },
            runtime_plan: SkillRuntimePlan {
                tools: Vec::new(),
                read_skill_index: HashMap::new(),
                excluded_tools: Vec::new(),
            },
            audit_events: Vec::new(),
            agent_overlay_error: None,
        }
    }

    fn mcp_server_capability(id: &str, name: &str) -> TurnCapability {
        TurnCapability {
            id: id.to_owned(),
            label: Some(name.trim().to_owned()),
            kind: TurnCapabilityKind::McpServer {
                name: name.to_owned(),
                scope_kind: McpScopeKind::Workspace,
            },
        }
    }

    fn mcp_tool_capability(id: &str, server_name: &str, raw_tool_name: &str) -> TurnCapability {
        TurnCapability {
            id: id.to_owned(),
            label: Some(format!("{}/{}", server_name.trim(), raw_tool_name.trim())),
            kind: TurnCapabilityKind::McpTool {
                server_name: server_name.to_owned(),
                raw_tool_name: raw_tool_name.to_owned(),
                scope_kind: McpScopeKind::Workspace,
            },
        }
    }

    #[test]
    fn normalize_turn_capabilities_rejects_malformed_inputs() {
        let normalized = normalize_turn_capabilities(&[TurnCapability {
            id: String::new(),
            label: Some("bad".to_owned()),
            kind: TurnCapabilityKind::McpTool {
                server_name: "browser".to_owned(),
                raw_tool_name: "open".to_owned(),
                scope_kind: McpScopeKind::Workspace,
            },
        }]);

        assert!(normalized.skill_refs.is_empty());
        assert!(normalized.mcp_tool_refs.is_empty());
        assert_eq!(normalized.rejected.len(), 1);
        assert_eq!(
            normalized.rejected[0].reason,
            TurnCapabilityRejectedReason::InvalidInput
        );
        assert!(normalized.rejected[0].message.contains("missing an id"));
    }

    #[test]
    fn normalize_turn_capabilities_keeps_duplicate_labels_with_distinct_ids() {
        let normalized = normalize_turn_capabilities(&[
            skill_capability("docs-a", "docs"),
            skill_capability("docs-b", "docs"),
        ]);

        assert_eq!(normalized.skill_refs.len(), 2);
        assert_ne!(
            normalized.skill_refs[0].skill_id,
            normalized.skill_refs[1].skill_id
        );
        assert!(normalized.rejected.is_empty());
    }

    #[test]
    fn normalize_turn_capabilities_rejects_pack_metadata_at_runtime_boundary() {
        let pack_id = pioneer_protocol::SkillPackId::new("P".repeat(21)).expect("pack id");
        let skill_id = test_skill_id("packed");
        let normalized = normalize_turn_capabilities(&[
            TurnCapability {
                id: pioneer_protocol::skill_capability_key(&skill_id),
                kind: TurnCapabilityKind::Skill {
                    skill_id,
                    pack_id: Some(pack_id.clone()),
                },
                label: None,
            },
            TurnCapability {
                id: pioneer_protocol::skill_pack_capability_key(&pack_id),
                kind: TurnCapabilityKind::SkillPack { pack_id },
                label: None,
            },
        ]);

        assert!(normalized.skill_refs.is_empty());
        assert_eq!(normalized.rejected.len(), 2);
        assert!(
            normalized
                .rejected
                .iter()
                .all(|rejected| rejected.reason == TurnCapabilityRejectedReason::InvalidInput)
        );
    }

    #[test]
    fn normalize_turn_capabilities_splits_skill_server_and_tool_refs() {
        let normalized = normalize_turn_capabilities(&[
            skill_capability("docs", "docs"),
            mcp_server_capability("mcp-server:workspace:browser", " browser "),
            mcp_tool_capability("mcp-tool:workspace:browser:open", " browser ", " open "),
        ]);

        assert_eq!(normalized.rejected, Vec::new());

        assert_eq!(normalized.skill_refs.len(), 1);
        assert_eq!(normalized.skill_refs[0].skill_id, test_skill_id("docs"));

        assert_eq!(normalized.mcp_server_refs.len(), 1);
        assert_eq!(
            normalized.mcp_server_refs[0].capability_id,
            "mcp-server:workspace:browser"
        );
        assert_eq!(normalized.mcp_server_refs[0].name, "browser");
        assert_eq!(
            normalized.mcp_server_refs[0].scope_kind,
            McpScopeKind::Workspace
        );

        assert_eq!(normalized.mcp_tool_refs.len(), 1);
        assert_eq!(
            normalized.mcp_tool_refs[0].capability_id,
            "mcp-tool:workspace:browser:open"
        );
        assert_eq!(normalized.mcp_tool_refs[0].server_name, "browser");
        assert_eq!(normalized.mcp_tool_refs[0].raw_tool_name, "open");
        assert_eq!(
            normalized.mcp_tool_refs[0].scope_kind,
            McpScopeKind::Workspace
        );
    }

    #[test]
    fn resolve_skill_capability_summary_accepts_explicit_skill_with_stable_reason() {
        let explicit_ref = explicit_skill_ref("docs", "docs");
        let resolution = turn_skill_resolution(
            vec![ResolvedSkill {
                skill_id: test_skill_id("docs"),
                slug: "workspace/docs".to_owned(),
                reason: SkillResolvedReason::ExplicitCapability,
                definition: test_skill_definition("docs"),
            }],
            Vec::new(),
        );

        let summary = resolve_skill_capability_summary(&[explicit_ref], &resolution);

        assert!(summary.rejected.is_empty());
        assert_eq!(summary.accepted.len(), 1);
        assert_eq!(
            summary.accepted[0].id,
            format!("skill:{}", test_skill_id("docs"))
        );
        assert_eq!(summary.accepted[0].label.as_deref(), Some("docs"));
        assert_eq!(
            summary.accepted[0].reason,
            TurnCapabilityAcceptedReason::ExplicitComposerCapability
        );
        assert_eq!(
            summary.accepted[0].kind,
            TurnCapabilityKind::Skill {
                skill_id: test_skill_id("docs"),
                pack_id: None,
            }
        );
    }

    #[test]
    fn resolve_skill_capability_summary_rejects_missing_skill() {
        let explicit_ref = explicit_skill_ref("missing", "missing");
        let resolution = turn_skill_resolution(Vec::new(), Vec::new());

        let summary = resolve_skill_capability_summary(&[explicit_ref], &resolution);

        assert!(summary.accepted.is_empty());
        assert_eq!(summary.rejected.len(), 1);
        assert_eq!(
            summary.rejected[0].id,
            format!("skill:{}", test_skill_id("missing"))
        );
        assert_eq!(
            summary.rejected[0].reason,
            TurnCapabilityRejectedReason::NotFound
        );
        assert!(
            summary.rejected[0]
                .message
                .contains("not installed or not available")
        );
    }

    #[tokio::test]
    async fn large_search_page_is_retained_before_a_readable_reference_is_published() {
        use super::{AgentDurableEvent, AgentEventHub, retained_search_page_message};
        use pioneer_protocol::ToolResultView;
        use std::sync::Arc;

        let hub = Arc::new(AgentEventHub::new());
        let mut receiver = hub.take_durable_receiver().await.unwrap();
        let page = serde_json::json!({"threads":[{"threadId":"source-thread", "title":"full title",
            "fragments":[{"text":"日本語 search fragment ".repeat(20_000)}]}],
            "nextCursor":"next-search-page", "eof":false})
        .to_string();
        assert!(page.len() > pioneer_compaction::RESULT_BYTES);
        assert!(page.len() < 2 * 1024 * 1024);
        let mut result = task_result("threads_search", true, &page);
        result.full_message = Some(result.message.clone());
        let reference = serde_json::json!({"workspace_id":"workspace", "thread_id":"thread",
            "turn_id":"turn", "item_id":result.item_id})
        .to_string();
        let publisher = {
            let hub = hub.clone();
            let reference = reference.clone();
            tokio::spawn(async move {
                retained_search_page_message(&hub, "thread", "turn", &result, &reference).await
            })
        };
        let event = receiver.recv().await.unwrap();
        let AgentDurableEvent::TurnLlmContextAppended {
            payload: ToolResultView::Json { value, truncated },
            ..
        } = event
        else {
            panic!("expected complete saved tool result");
        };
        assert!(!truncated);
        assert_eq!(value["content"].as_str().unwrap(), page);
        assert!(
            !publisher.is_finished(),
            "saved reference must wait for persistence acknowledgement"
        );
        receiver.acknowledge_last(Ok(()));
        let message = publisher.await.unwrap().unwrap();
        let instruction: serde_json::Value = serde_json::from_str(&message.content).unwrap();
        assert_eq!(instruction["readTool"], "threads_tools_result_read");
        let _: pioneer_protocol::ThreadToolResultReadParams =
            serde_json::from_value(instruction["reference"].clone()).unwrap();
        assert_eq!(
            instruction["reference"],
            serde_json::from_str::<serde_json::Value>(&reference).unwrap()
        );
        // The retained source, rather than the shortened model message, is the
        // input to saved-result pagination and reconstructs the complete page.
        let source = value["content"].as_str().unwrap();
        let mut cursor = None;
        let mut rebuilt = String::new();
        loop {
            let fragment = pioneer_compaction::results::result_page(
                source,
                "saved-v1",
                cursor.as_ref(),
                4096,
                32768,
            )
            .unwrap();
            rebuilt.push_str(&fragment.text);
            if fragment.eof {
                break;
            }
            cursor = fragment.next;
        }
        assert_eq!(rebuilt, page);
    }

    #[tokio::test]
    async fn shell_delivery_retains_the_model_projection_instead_of_raw_history() {
        use super::{AgentDurableEvent, AgentEventHub, prepare_shell_tool_result};
        use std::sync::Arc;
        let hub = Arc::new(AgentEventHub::new());
        let mut receiver = hub.take_durable_receiver().await.unwrap();
        let legacy = ChatMessage::tool_result(
            "old",
            "exec_command",
            r#"{"stdout":"old","aggregated_output":"old"}"#,
        );
        assert_eq!(
            crate::compaction::restored_tool_result_message(&legacy, "{}")
                .unwrap()
                .content,
            legacy.content
        );
        let compact = r#"{"stdout":"唯一\nline\nline","stderr":"","session_id":7}"#;
        let mut result = task_result("write_stdin", true, compact);
        result.shell_model_projection = Some(
            pioneer_protocol::ToolOutputPolicySnapshot::for_tool_name("write_stdin"),
        );
        result.full_message = Some(ChatMessage::tool_result(
            "provider_call_1",
            "write_stdin",
            r#"{"stdout":"raw","aggregated_output":"raw"}"#,
        ));
        let publisher = {
            let hub = hub.clone();
            tokio::spawn(async move {
                prepare_shell_tool_result(&hub, "thread", "turn", &mut result, "{}")
                    .await
                    .unwrap();
                result.message
            })
        };
        let event = receiver.recv().await.unwrap();
        let AgentDurableEvent::TurnLlmContextAppended {
            source,
            payload: pioneer_protocol::ToolResultView::Json { value, truncated },
            ..
        } = event
        else {
            panic!("expected canonical tool result");
        };
        assert_eq!(source, "tool_result_v2");
        assert!(!truncated);
        // Recovery reads this same canonical ChatMessage without reprojecting it.
        let restored: ChatMessage = serde_json::from_value(value).unwrap();
        let restored = crate::compaction::restored_tool_result_message(&restored, "{}").unwrap();
        let value: serde_json::Value = serde_json::from_str(&restored.content).unwrap();
        assert_eq!(value["stdout"], "唯一\nline\nline");
        assert_eq!(value["session_id"], 7);
        assert_eq!(value["saved_output_available"], false);
        assert!(value.get("saved_source").is_none());
        assert_eq!(restored.tool_call_id.as_deref(), Some("provider_call_1"));
        receiver.acknowledge_last(Ok(()));
        let delivered = publisher.await.unwrap();
        assert_eq!(
            serde_json::to_value(restored).unwrap(),
            serde_json::to_value(delivered).unwrap()
        );
    }

    #[tokio::test]
    async fn bounded_shell_control_fields_survive_durable_delivery_and_context_restore() {
        use super::{
            AgentDurableEvent, AgentEventHub, bounded_tool_result_message_with_budget,
            prepare_shell_tool_result,
        };
        use std::sync::Arc;
        for (exit, timeout, session) in [
            (None, false, Some(19)),
            (Some(124), true, None),
            (Some(1), false, None),
        ] {
            for structured in [false, true] {
                let mut policy =
                    pioneer_protocol::ToolOutputPolicySnapshot::for_tool_name("write_stdin");
                policy.llm = if structured {
                    pioneer_protocol::LlmOutputPolicy::Structured { max_bytes: 1024 }
                } else {
                    pioneer_protocol::LlmOutputPolicy::Full { max_bytes: 1024 }
                };
                policy.storage = pioneer_protocol::StorageOutputPolicy::None;
                policy.llm_retention = pioneer_protocol::LlmRetentionPolicy::DoNotRetain;
                let raw = serde_json::json!({"stdout":"日本語\n".repeat(10000),"stderr":"", "session_id":session,
                    "exit_code":exit,"timed_out":timeout,"duration_ms":10,
                    "truncated":{"stdout":false,"stderr":false,"aggregated_output":false}});
                let outcome = if timeout {
                    ToolOutcome::recoverable(ToolErrorClass::Timeout, "inspect status", true, None)
                } else if exit.is_some() {
                    ToolOutcome::fatal(ToolErrorClass::ExecutionFailed, None)
                } else {
                    ToolOutcome::partial("running", "write_stdin")
                };
                let success = session.is_some();
                let envelope =
                    pioneer_tools::project_tool_result(pioneer_tools::ToolProjectionInput {
                        call_id: "provider_call_1",
                        tool_name: "write_stdin",
                        arguments: &serde_json::Value::Null,
                        raw_output_text: "",
                        raw_output_json: &raw,
                        success,
                        outcome: &outcome,
                        output_policy: &policy,
                        output_projection: &pioneer_tools::ToolOutputProjectionKind::Builtin,
                    });
                let message = envelope
                    .to_model_input_item("provider_call_1", "write_stdin")
                    .into_chat_message();
                let mut result = task_result("write_stdin", success, &message.content);
                result.outcome = outcome.clone();
                result.message = message;
                result.shell_model_projection = Some(policy);
                let hub = Arc::new(AgentEventHub::new());
                let mut receiver = hub.take_durable_receiver().await.unwrap();
                let publisher = {
                    let hub = hub.clone();
                    tokio::spawn(async move {
                        prepare_shell_tool_result(&hub, "thread", "turn", &mut result, "{}")
                            .await
                            .unwrap();
                        result.message
                    })
                };
                let AgentDurableEvent::TurnLlmContextAppended {
                    payload: pioneer_protocol::ToolResultView::Json { value, .. },
                    output_policy_snapshot,
                    ..
                } = receiver.recv().await.unwrap()
                else {
                    panic!("canonical result");
                };
                assert!(matches!(
                    output_policy_snapshot.llm_retention,
                    pioneer_protocol::LlmRetentionPolicy::DoNotRetain
                ));
                let persisted: ChatMessage = serde_json::from_value(value).unwrap();
                let model: serde_json::Value = serde_json::from_str(&persisted.content).unwrap();
                assert_eq!(model["session_id"], serde_json::json!(session));
                assert_eq!(model["exit_code"], serde_json::json!(exit));
                assert_eq!(model["timed_out"], timeout);
                assert_eq!(
                    model["tool_outcome"],
                    serde_json::to_value(&outcome).unwrap()
                );
                assert_eq!(model["truncated"]["stdout"], true);
                assert_eq!(model["saved_output_available"], false);
                assert!(model.get("saved_source").is_none());
                assert!(!persisted.content.contains("Full source"));
                assert!(persisted.content.len() <= 1024);
                let restored =
                    crate::compaction::restored_tool_result_message(&persisted, "{}").unwrap();
                assert_eq!(restored, persisted);
                assert!(bounded_tool_result_message_with_budget(&persisted, "{}", 8).is_err());
                receiver.acknowledge_last(Ok(()));
                assert_eq!(publisher.await.unwrap(), persisted);
            }
        }
    }

    fn task_result(tool_name: &str, success: bool, text: &str) -> ExecutedToolResult {
        ExecutedToolResult {
            tool_correlation: Default::default(),
            item_id: "item_1234567890123456".to_owned(),
            provider_call_id: "provider_call_1".to_owned(),
            ordinal: 0,
            item_type: TurnItemType::DynamicToolCall,
            attempt_number: 1,
            tool_name: tool_name.to_owned(),
            arguments: "{}".to_owned(),
            model_visible_text: text.to_owned(),
            success,
            outcome: if success {
                ToolOutcome::ok()
            } else {
                ToolOutcome::fatal(ToolErrorClass::InvalidArguments, Some(text.to_owned()))
            },
            recovery_view: None,
            retained_llm_context: None,
            full_message: None,
            full_source_in_item: false,
            shell_model_projection: None,
            delivery: None,
            request_tools_result: None,
            message: ChatMessage::tool_result("provider_call_1", tool_name, text),
        }
    }

    fn request_tools_executed_result(result: RequestToolsResult) -> ExecutedToolResult {
        let text = serde_json::to_string(&result).expect("request_tools result serializes");
        let mut executed = task_result("request_tools", true, text.as_str());
        executed.request_tools_result = Some(result);
        executed
    }

    fn test_web_config() -> WebToolsConfig {
        WebToolsConfig {
            default_timeout_ms: 20_000,
            hard_max_timeout_ms: 120_000,
            default_fetch_max_bytes: 2 * 1024 * 1024,
            hard_fetch_max_bytes: 8 * 1024 * 1024,
            default_download_max_bytes: 128 * 1024 * 1024,
            hard_download_max_bytes: 1024 * 1024 * 1024,
            default_max_results: 8,
            hard_max_results: 20,
            default_snippet_chars: 420,
            hard_max_snippet_chars: 4_096,
            default_link_count: 40,
            hard_link_count: 200,
            default_render_max_chars: 40_000,
            ddg_html_search_url: "https://duckduckgo.com/html/".to_owned(),
            ddg_instant_api_url: "https://api.duckduckgo.com/".to_owned(),
            default_user_agent: "Mozilla/5.0".to_owned(),
        }
    }

    #[derive(Debug)]
    struct VisibilityCuaBackend;

    #[async_trait::async_trait]
    impl pioneer_tools::ComputerUseBackend for VisibilityCuaBackend {
        async fn execute(
            &self,
            _owner: &str,
            _name: &str,
            _arguments: serde_json::Value,
            _cancellation: tokio_util::sync::CancellationToken,
        ) -> Result<serde_json::Value, ToolError> {
            panic!("visibility fixtures must not execute computer use")
        }

        fn observation_delivered(&self, _owner: &str, _context: &serde_json::Value) -> bool {
            false
        }

        fn release_owner(&self, _owner: &str) {}
    }

    fn test_computer_use_config() -> ComputerUseToolsConfig {
        ComputerUseToolsConfig {
            runtime_home_dir: std::env::temp_dir().join("pioneer-agent-request-tools-tests"),
            backend: (!pioneer_tools::computer_use_tool_specs().is_empty()).then(|| {
                std::sync::Arc::new(VisibilityCuaBackend)
                    as std::sync::Arc<dyn pioneer_tools::ComputerUseBackend>
            }),
            max_total_bytes: 1024 * 1024 * 1024,
            ..ComputerUseToolsConfig::default()
        }
    }

    fn test_tools_permission_context(turn_id: &str) -> pioneer_tools::PermissionEvaluationContext {
        pioneer_tools::PermissionEvaluationContext::for_turn(
            "workspace_test",
            "thread_test",
            turn_id,
            pioneer_protocol::default_turn_permission_profile_snapshot(),
        )
    }

    fn test_full_access_security_snapshot() -> pioneer_protocol::TurnExecutionSecuritySnapshot {
        pioneer_protocol::TurnExecutionSecuritySnapshot::unrestricted_full_access(".", 1)
    }

    fn configured_test_tool(name: &str) -> ConfiguredToolSpec {
        ConfiguredToolSpec::new(
            ToolSpec::new(
                name,
                "test domain tool",
                serde_json::json!({"type":"object"}),
                PayloadKind::Function,
            ),
            ExecutionClass::Shared,
            dynamic_unknown_output_policy(),
        )
    }

    fn build_tools_with_extension_names(names: &[&str]) -> pioneer_tools::BuiltinTools {
        pioneer_tools::build_tools(
            ".",
            "turn_request_tools_visibility",
            test_tools_permission_context("turn_request_tools_visibility"),
            test_web_config(),
            test_computer_use_config(),
            vec![ToolExtensionBundle {
                specs: names
                    .iter()
                    .filter(|name| !pioneer_tools::is_computer_use_tool(name))
                    .map(|name| configured_test_tool(name))
                    .collect(),
                handlers: names
                    .iter()
                    .filter(|name| !pioneer_tools::is_computer_use_tool(name))
                    .map(|name| {
                        (
                            (*name).to_owned(),
                            std::sync::Arc::new(NoopToolHandler) as std::sync::Arc<dyn ToolHandler>,
                        )
                    })
                    .collect(),
            }],
        )
        .expect("test tools must build")
    }

    fn build_tools_with_extension_specs(
        specs: Vec<ConfiguredToolSpec>,
    ) -> pioneer_tools::BuiltinTools {
        let specs = specs
            .into_iter()
            .filter(|configured| !pioneer_tools::is_computer_use_tool(&configured.spec.name))
            .collect::<Vec<_>>();
        let handlers = specs
            .iter()
            .map(|configured| {
                (
                    configured.spec.name.clone(),
                    std::sync::Arc::new(NoopToolHandler) as std::sync::Arc<dyn ToolHandler>,
                )
            })
            .collect();
        pioneer_tools::build_tools(
            ".",
            "turn_schema_token_guard",
            test_tools_permission_context("turn_schema_token_guard"),
            test_web_config(),
            test_computer_use_config(),
            vec![ToolExtensionBundle { specs, handlers }],
        )
        .expect("test tools must build")
    }

    fn all_lazy_domain_tool_names() -> Vec<&'static str> {
        let mut seen = BTreeSet::new();
        pioneer_tools::builtin_tool_domain_map()
            .iter()
            .flat_map(|(_, tool_names)| tool_names.iter().copied())
            .filter(|name| seen.insert(*name))
            .collect()
    }

    fn expected_visible(core_tools: &[String], extra: &[&str]) -> Vec<String> {
        core_tools
            .iter()
            .cloned()
            .chain(extra.iter().map(|name| (*name).to_owned()))
            .collect()
    }

    fn assert_no_discovery_tools(visible_tools: &[String]) {
        assert!(!visible_tools.iter().any(|name| name == "tool_search"));
        assert!(!visible_tools.iter().any(|name| name == "tool_suggest"));
    }

    fn assert_lazy_domain_tools_hidden_except(visible_tools: &[String], allowed: &[&str]) {
        let allowed = allowed.iter().copied().collect::<BTreeSet<_>>();
        for name in all_lazy_domain_tool_names() {
            if !allowed.contains(name) {
                assert!(
                    !visible_tools.iter().any(|visible| visible == name),
                    "lazy-domain tool `{name}` should stay hidden"
                );
            }
        }
    }

    fn heavy_hidden_domain_tool(name: &str) -> ConfiguredToolSpec {
        let mut properties = serde_json::Map::new();
        for index in 0..48 {
            properties.insert(
                format!("field_{index}"),
                serde_json::json!({
                    "type": "string",
                    "description": format!(
                        "Heavy hidden-domain schema field {index} for `{name}`. This fixture must stay out of ordinary provider requests."
                    )
                }),
            );
        }

        ConfiguredToolSpec::new(
            ToolSpec::new(
                name,
                "heavy hidden-domain test tool",
                serde_json::json!({
                                    "type": "object",
                                    "properties": properties,
                                    "required": ["field_0"],
                                    "additionalProperties": false
                }),
                PayloadKind::Function,
            ),
            ExecutionClass::Shared,
            dynamic_unknown_output_policy(),
        )
    }

    fn serialized_tool_schema_bytes(specs: &[ToolSpec]) -> usize {
        serde_json::to_vec(specs)
            .expect("tool specs serialize")
            .len()
    }

    fn request_tools_result_for_added(
        domain: &str,
        tool_names: impl IntoIterator<Item = String>,
    ) -> RequestToolsResult {
        RequestToolsResult {
            added: BTreeMap::from([(domain.to_owned(), tool_names.into_iter().collect())]),
            already_visible: BTreeMap::new(),
            blocked: Vec::new(),
            unknown_or_unavailable: Vec::new(),
        }
    }

    #[tokio::test]
    async fn review_readiness_changes_calls_without_rewriting_disclosed_inventory() {
        let built = build_tools_with_extension_names(&["task_accept", "task_revise", "task_get"]);
        let mut callable = vec!["task_accept".to_owned(), "task_revise".to_owned()];
        let mut disclosed = callable.clone();
        sync_review_action_tools_to_observations(&mut callable, &[], &[]);
        built.router.set_model_visible_tools(&callable).await;
        super::reconcile_tool_disclosure_order(
            &mut disclosed,
            &callable,
            &built.router.available_tool_names(),
        );
        assert_eq!(disclosed, vec!["task_accept", "task_revise"]);
        let error = built
            .router
            .build_model_tool_call(pioneer_tools::RawToolCall {
                call_id: "blocked_review".into(),
                tool_name: "task_accept".into(),
                arguments: "{}".into(),
            })
            .await
            .unwrap_err();
        assert!(matches!(error, pioneer_tools::ToolError::NotVisible(_)));
        callable.push("task_get".into());
        super::reconcile_tool_disclosure_order(
            &mut disclosed,
            &callable,
            &built.router.available_tool_names(),
        );
        assert_eq!(disclosed, vec!["task_accept", "task_revise", "task_get"]);
        let definitions = |names: &[String]| {
            names
                .iter()
                .map(|name| {
                    let spec = &built.router.find_spec(name).unwrap().spec;
                    pioneer_provider::ToolDefinition {
                        name: spec.name.clone(),
                        description: spec.description.clone(),
                        parameters: spec.parameters.clone(),
                    }
                })
                .collect::<Vec<_>>()
        };
        let sent = definitions(&disclosed)
            .iter()
            .map(super::tool_schema_fingerprint)
            .collect::<Vec<_>>();
        built
            .router
            .set_blocked_tool_names([("task_accept".to_owned(), "revoked".to_owned())]);
        super::reconcile_tool_disclosure_order(
            &mut disclosed,
            &callable,
            &built.router.available_tool_names(),
        );
        assert_eq!(disclosed, vec!["task_revise", "task_get"]);
        let mut current = definitions(&disclosed);
        current[1].description.push_str(" changed");
        assert_eq!(
            super::retained_disabled_definitions(current, &sent)
                .unwrap()
                .iter()
                .map(|tool| tool.name.as_str())
                .collect::<Vec<_>>(),
            ["task_revise"],
        );
    }

    #[tokio::test]
    async fn declarations_snapshot_waits_for_ack_and_restores_committed_discovery() {
        use super::{AgentDurableEvent, AgentEventHub};
        use pioneer_provider::{ToolDefinition, tool_declarations::ToolDeclarations};
        let built = build_tools_with_extension_names(&["artifact_prepare", "artifact_register"]);
        let mut built = built;
        built.runtime = built
            .runtime
            .with_execution_security_snapshot(Some(test_full_access_security_snapshot()));
        let mut visible = vec!["request_tools".to_owned()];
        built.router.set_model_visible_tools(&visible).await;
        let definitions = |names: &[String]| {
            names
                .iter()
                .map(|name| {
                    let spec = built.router.find_spec(name).unwrap().spec.clone();
                    ToolDefinition {
                        name: spec.name,
                        description: spec.description,
                        parameters: spec.parameters,
                    }
                })
                .collect::<Vec<_>>()
        };
        let mut messages = vec![ChatMessage::user("discover artifacts")];
        let initial = ToolDeclarations::reconcile(None, &messages, &definitions(&visible)).unwrap();
        let call = built
            .router
            .build_model_tool_call(pioneer_tools::RawToolCall {
                call_id: "discover".into(),
                tool_name: "request_tools".into(),
                arguments: serde_json::json!({"domains":["artifact"],"reason":"Need artifacts"})
                    .to_string(),
            })
            .await
            .unwrap();
        let result = built.runtime.execute_tool_call(call).await.unwrap();
        let discovery: RequestToolsResult =
            serde_json::from_value(result.raw_output_json()).unwrap();
        let added = apply_request_tools_visibility_expansion(
            &mut visible,
            &discovery,
            built.router.as_ref(),
        );
        assert!(added.contains(&"artifact_prepare".to_owned()));
        built.router.set_model_visible_tools(&visible).await;
        let mut assistant = ChatMessage::assistant("");
        assistant.tool_calls = Some(vec![pioneer_provider::ProviderToolCall {
            id: "discover".into(),
            name: "request_tools".into(),
            arguments: serde_json::json!({"domains":["artifact"],"reason":"Need artifacts"})
                .to_string(),
        }]);
        messages.push(assistant);
        messages.push(ChatMessage::tool_result(
            "discover",
            "request_tools",
            result.raw_output_json().to_string(),
        ));
        let repeated = built
            .router
            .build_model_tool_call(pioneer_tools::RawToolCall {
                call_id: "repeat".into(),
                tool_name: "request_tools".into(),
                arguments: serde_json::json!({"domains":["artifact"],"reason":"Need artifacts"})
                    .to_string(),
            })
            .await
            .unwrap();
        let repeated = built.runtime.execute_tool_call(repeated).await.unwrap();
        let repeated: RequestToolsResult =
            serde_json::from_value(repeated.raw_output_json()).unwrap();
        assert!(repeated.added.is_empty());
        let current = definitions(&visible);
        // Committed discovery is recoverable before the next proposal exists.
        let mut saved = serde_json::json!({});
        initial.save(&mut saved).unwrap();
        let recovered = ToolDeclarations::from_metadata(&saved).unwrap();
        let next = ToolDeclarations::reconcile(Some(recovered), &messages, &current).unwrap();
        let prompt = Some(pioneer_provider::CompiledPromptPayload {
            observation_manifest: None,
            stable_system_text: "rules".into(),
            dynamic_system_text: String::new(),
            boundary_marker: "boundary".into(),
            full_system_text: "rules".into(),
        });
        for accepted in [false, true] {
            let hub = std::sync::Arc::new(AgentEventHub::new());
            let mut receiver = hub.take_durable_receiver().await.unwrap();
            let schemas = Some(current.clone());
            let publisher = {
                let hub = hub.clone();
                let next = next.clone();
                let prompt = prompt.clone();
                let visible = visible.clone();
                tokio::spawn(async move {
                    super::persist_system_snapshot(
                        &prompt,
                        &hub,
                        "w",
                        "t",
                        "turn",
                        "round",
                        &schemas,
                        &visible,
                        true,
                        Some(&next),
                    )
                    .await
                })
            };
            let event = receiver.recv().await.unwrap();
            let AgentDurableEvent::TurnLlmContextAppended {
                payload:
                    pioneer_protocol::ToolResultView::Json {
                        value,
                        truncated: false,
                    },
                item_id: first_item,
                ..
            } = event
            else {
                panic!("complete canonical snapshot required");
            };
            assert!(!publisher.is_finished());
            if !accepted {
                receiver.acknowledge_last(Err(
                    pioneer_runtime_events::DurableCommitRejection::permanent(
                        "fenced",
                        "proposal rejected",
                    ),
                ));
                assert!(publisher.await.unwrap().is_err());
                continue;
            }
            receiver.acknowledge_last(Ok(()));
            let published = publisher.await.unwrap().unwrap().unwrap();
            assert_eq!(serde_json::to_value(&published).unwrap(), value);
            for _ in 0..2 {
                let independent: ChatMessage =
                    serde_json::from_slice(&serde_json::to_vec(&published).unwrap()).unwrap();
                let restored = ToolDeclarations::from_metadata(
                    independent.application_context.as_ref().unwrap(),
                )
                .unwrap();
                assert_eq!(restored.budget_tools(), next.budget_tools());
            }
            let mut extended = messages.clone();
            extended.push(ChatMessage::user("next observation"));
            let later =
                ToolDeclarations::reconcile(Some(next.clone()), &extended, &current).unwrap();
            let writer = {
                let hub = hub.clone();
                let schemas = Some(current.clone());
                let prompt = prompt.clone();
                let visible = visible.clone();
                tokio::spawn(async move {
                    super::persist_system_snapshot(
                        &prompt,
                        &hub,
                        "w",
                        "t",
                        "turn",
                        "round",
                        &schemas,
                        &visible,
                        true,
                        Some(&later),
                    )
                    .await
                })
            };
            let AgentDurableEvent::TurnLlmContextAppended {
                item_id: later_item,
                ..
            } = receiver.recv().await.unwrap()
            else {
                panic!("snapshot expected");
            };
            assert_ne!(
                first_item, later_item,
                "same-schema proposals must not overwrite frozen facts"
            );
            receiver.acknowledge_last(Ok(()));
            assert!(writer.await.unwrap().is_ok());
            let fresh =
                build_tools_with_extension_names(&["artifact_prepare", "artifact_register"]);
            let retained = vec![RetainedProviderHistoryMessage {
                pending_approval: None,
                sequence: 1,
                message: published.clone(),
            }];
            let mut legacy_proposal = retained.clone();
            legacy_proposal[0]
                .message
                .application_context
                .as_mut()
                .unwrap()
                .as_object_mut()
                .unwrap()
                .remove("tool_declarations_confirmed");
            assert!(
                super::restored_sent_tool_declarations(&legacy_proposal, "w", "t", "turn")
                    .is_none()
            );
            assert!(super::restored_sent_tool_declarations(&retained, "w", "t", "other").is_none());
            assert_eq!(
                super::restored_sent_tool_declarations(&retained, "w", "t", "turn")
                    .unwrap()
                    .projection_identity(),
                next.projection_identity()
            );
            let order = super::restored_tool_disclosure_order(&retained, "w", "t", "turn");
            let selection = fresh
                .router
                .compute_final_visible_tools(&fresh.router.core_tool_names(), &order);
            fresh
                .router
                .set_model_visible_tools(&selection.visible_tools)
                .await;
            // Declarations never replace the execution router's current authority.
            assert!(
                fresh
                    .router
                    .build_model_tool_call(pioneer_tools::RawToolCall {
                        call_id: "available".into(),
                        tool_name: "artifact_prepare".into(),
                        arguments: "{}".into(),
                    })
                    .await
                    .is_ok()
            );
            fresh
                .router
                .set_blocked_tool_names([("artifact_prepare".to_owned(), "revoked".to_owned())]);
            let selection = fresh
                .router
                .compute_final_visible_tools(&fresh.router.core_tool_names(), &order);
            fresh
                .router
                .set_model_visible_tools(&selection.visible_tools)
                .await;
            let error = fresh
                .router
                .build_model_tool_call(pioneer_tools::RawToolCall {
                    call_id: "revoked".into(),
                    tool_name: "artifact_prepare".into(),
                    arguments: "{}".into(),
                })
                .await
                .expect_err("restored discovery must respect current tool revocation");
            assert!(matches!(error, pioneer_tools::ToolError::NotVisible(_)));
        }
    }

    #[test]
    fn disclosure_restore_is_scoped_and_legacy_snapshots_are_unknown() {
        let snapshot = |sequence, metadata| RetainedProviderHistoryMessage {
            pending_approval: None,
            sequence,
            message: ChatMessage {
                application_context: Some(metadata),
                ..ChatMessage::user("")
            },
        };
        let mut retained = vec![snapshot(
            1,
            serde_json::json!({
                            "kind":"system_snapshot", "tool_disclosure_scope":["w","t","turn"],
                            "tool_disclosure_order":["lookup","alpha"]
            }),
        )];
        assert_eq!(
            super::restored_tool_disclosure_order(&retained, "w", "t", "turn"),
            vec!["lookup", "alpha"]
        );
        for scope in [
            ("w", "other", "turn"),
            ("w", "t", "next"),
            ("other", "t", "turn"),
        ] {
            assert!(
                super::restored_tool_disclosure_order(&retained, scope.0, scope.1, scope.2)
                    .is_empty()
            );
        }
        retained.push(snapshot(2, serde_json::json!({"kind":"system_snapshot"})));
        assert!(super::restored_tool_disclosure_order(&retained, "w", "t", "turn").is_empty());
    }

    #[tokio::test]
    async fn request_tools_control_result_reports_unavailable_without_schema_leak() {
        let built = pioneer_tools::build_builtin_tools_with_security_snapshot(
            ".",
            "turn_agent_request_tools_result",
            test_tools_permission_context("turn_agent_request_tools_result"),
            test_web_config(),
            test_computer_use_config(),
            Some(test_full_access_security_snapshot()),
        );
        built
            .router
            .set_model_visible_tools(&["request_tools".to_owned()])
            .await;

        let call = built
            .router
            .build_model_tool_call(pioneer_tools::RawToolCall {
                call_id: "call_agent_request_tools".to_owned(),
                tool_name: "request_tools".to_owned(),
                arguments: serde_json::json!({
                                    "domains": ["memory", "memory"],
                                    "reason": "Need memory tools."
                })
                .to_string(),
            })
            .await
            .expect("request_tools call should parse");

        let result = built
            .runtime
            .execute_tool_call(call)
            .await
            .expect("request_tools should execute");
        let output = serde_json::from_value::<RequestToolsResult>(result.raw_output_json())
            .expect("request_tools output should match result contract");

        assert!(output.added.is_empty());
        assert_eq!(output.unknown_or_unavailable.len(), 1);
        assert_eq!(output.unknown_or_unavailable[0].domain, "memory");
        assert_eq!(
            output.unknown_or_unavailable[0].tools,
            BuiltinToolDomain::Memory
                .tool_names()
                .iter()
                .map(|name| (*name).to_owned())
                .collect::<Vec<_>>()
        );

        let text = result.model_visible_text();
        assert!(text.contains("\"unknownOrUnavailable\""));
        assert!(!text.contains("\"parameters\""));
        assert!(!text.contains("\"properties\""));
        assert!(!text.contains("\"additionalProperties\""));
    }

    #[tokio::test]
    async fn request_tools_visibility_expansion_exposes_artifact_next_round() {
        let artifact_tools = BuiltinToolDomain::Artifact.tool_names();
        let mut extension_names = artifact_tools.to_vec();
        extension_names.push("skill.test.dynamic");
        let built = build_tools_with_extension_names(&extension_names);
        let mut visible_tool_names = vec![
            "request_tools".to_owned(),
            "read_file".to_owned(),
            "skill.test.dynamic".to_owned(),
        ];
        let before = visible_tool_names.clone();
        let result = request_tools_result_for_added(
            "artifact",
            artifact_tools.iter().map(|name| (*name).to_owned()),
        );

        let added = apply_request_tools_visibility_expansion(
            &mut visible_tool_names,
            &result,
            built.router.as_ref(),
        );
        built
            .router
            .set_model_visible_tools(&visible_tool_names)
            .await;
        let visible = built
            .router
            .model_visible_specs()
            .await
            .into_iter()
            .map(|spec| spec.name)
            .collect::<Vec<_>>();

        assert_eq!(
            added,
            vec![
                "artifact_prepare",
                "artifact_register",
                "artifact_read",
                "artifact_create"
            ]
        );
        for name in before {
            assert!(
                visible.contains(&name),
                "previously visible tool `{name}` must remain visible"
            );
        }
        assert!(visible.contains(&"artifact_prepare".to_owned()));
        assert!(visible.contains(&"artifact_register".to_owned()));
        assert!(visible.contains(&"artifact_read".to_owned()));
        assert!(visible.contains(&"artifact_create".to_owned()));
        assert!(!visible.contains(&"web_search".to_owned()));
    }

    #[tokio::test]
    async fn phase_11_review_required_visibility_exposes_only_allowed_review_tools() {
        let built = build_tools_with_extension_names(&[
            "task_get",
            "task_wait",
            "task_accept",
            "task_revise",
            "task_cancel",
        ]);
        let mut no_review_visible = vec![
            "request_tools".to_owned(),
            "task_accept".to_owned(),
            "task_revise".to_owned(),
            "task_cancel".to_owned(),
        ];
        let removed_without_review =
            sync_review_action_tools_to_observations(&mut no_review_visible, &[], &[]);
        assert_eq!(
            removed_without_review,
            vec!["task_accept".to_owned(), "task_revise".to_owned()]
        );
        assert!(no_review_visible.contains(&"task_cancel".to_owned()));

        let mut visible_tool_names = vec![
            "request_tools".to_owned(),
            "read_file".to_owned(),
            "task_revise".to_owned(),
        ];
        let observations = vec![ReviewRequiredTaskObservation {
            task_id: "task_review_visibility".to_owned(),
            run_id: "run_review_visibility".to_owned(),
            candidate_id: "candidate_review_visibility".to_owned(),
            title: "Review visibility".to_owned(),
            status: "waiting_review".to_owned(),
            candidate_status: "pending_review".to_owned(),
            round: 2,
            summary: None,
            result_preview: None,
            extraction_error_preview: None,
            diagnostics: Vec::new(),
            child_thread_id: None,
            child_turn_id: None,
            max_revision_rounds: Some(2),
            remaining_revision_rounds: Some(0),
            allowed_actions: vec!["task_accept".to_owned(), "task_cancel".to_owned()],
            revision_blocked_reason: Some("max_revision_rounds_reached".to_owned()),
        }];

        let removed = sync_review_action_tools_to_observations(
            &mut visible_tool_names,
            observations.as_slice(),
            &[],
        );
        assert_eq!(removed, vec!["task_revise".to_owned()]);
        let added = apply_review_required_tools_to_visible_tools(
            &mut visible_tool_names,
            observations.as_slice(),
            built.router.as_ref(),
        );
        built
            .router
            .set_model_visible_tools(&visible_tool_names)
            .await;
        let visible = built
            .router
            .model_visible_specs()
            .await
            .into_iter()
            .map(|spec| spec.name)
            .collect::<Vec<_>>();

        assert_eq!(
            added,
            vec![
                "task_accept".to_owned(),
                "task_cancel".to_owned(),
                "task_get".to_owned(),
                "task_wait".to_owned()
            ]
        );
        assert!(visible.contains(&"request_tools".to_owned()));
        assert!(visible.contains(&"read_file".to_owned()));
        assert!(visible.contains(&"task_accept".to_owned()));
        assert!(visible.contains(&"task_cancel".to_owned()));
        assert!(visible.contains(&"task_get".to_owned()));
        assert!(visible.contains(&"task_wait".to_owned()));
        assert!(!visible.contains(&"task_revise".to_owned()));
    }

    #[tokio::test]
    async fn requested_tools_survive_checkpoint_roundtrip_and_revalidate_on_resume() {
        let built = build_tools_with_extension_names(BuiltinToolDomain::Memory.tool_names());
        let mut request = request_tools_result_for_added(
            "memory",
            ["memory_remember".to_owned(), "memory_forget".to_owned()],
        );
        request
            .already_visible
            .insert("memory".to_owned(), vec!["memory_get".to_owned()]);
        let results = vec![request_tools_executed_result(request)];
        let mut names = Vec::new();
        super::record_requested_tool_names(&mut names, &results);
        super::record_requested_tool_names(&mut names, &results);
        assert_eq!(
            names,
            vec!["memory_remember", "memory_forget", "memory_get"]
        );

        for reason in [
            ExecutionWindowExhaustionReason::ProviderFailureContinuation,
            ExecutionWindowExhaustionReason::MaxAgentRoundsPerWindow,
            ExecutionWindowExhaustionReason::RuntimeShutdownContinuation,
        ] {
            let continuation = build_execution_window_continuation(
                "workspace",
                "thread",
                "turn",
                &[],
                "model",
                "provider",
                &ChatExecutionWindowStats::new(1),
                reason,
                None,
                None,
                "test",
                Default::default(),
                &names,
            );
            let bytes = serde_json::to_vec(&continuation.checkpoint_payload).unwrap();
            let mut context = execution_checkpoint_context_fixture();
            context.payload = serde_json::from_slice(&bytes).unwrap();
            let restored =
                super::restored_requested_tool_names(Some(&context), "workspace", "thread", "turn");
            assert_eq!(restored, names);
            for (workspace, thread, turn) in [
                ("other", "thread", "turn"),
                ("workspace", "other", "turn"),
                ("workspace", "thread", "other"),
            ] {
                assert!(
                    super::restored_requested_tool_names(Some(&context), workspace, thread, turn)
                        .is_empty()
                );
            }
            assert!(
                super::restored_requested_tool_names(None, "workspace", "thread", "turn")
                    .is_empty()
            );
            built
                .router
                .set_blocked_tool_names([("memory_forget".to_owned(), "revoked".to_owned())]);
            let mut restored = restored;
            restored.push("removed_tool".to_owned());
            let visible = built.router.compute_final_visible_tools(&[], &restored);
            assert!(
                visible
                    .visible_tools
                    .contains(&"memory_remember".to_owned())
            );
            assert!(visible.visible_tools.contains(&"memory_get".to_owned()));
            assert!(!visible.visible_tools.contains(&"memory_forget".to_owned()));
            assert!(!visible.visible_tools.contains(&"removed_tool".to_owned()));
            built
                .router
                .set_model_visible_tools(&visible.visible_tools)
                .await;
            assert!(
                built
                    .router
                    .model_visible_specs()
                    .await
                    .iter()
                    .any(|spec| spec.name == "memory_remember")
            );

            for (name, allowed) in [("memory_remember", true), ("memory_forget", false)] {
                let call = built
                    .router
                    .build_model_tool_call(pioneer_tools::RawToolCall {
                        call_id: "restored_call".to_owned(),
                        tool_name: name.to_owned(),
                        arguments: "{}".to_owned(),
                    })
                    .await;
                assert_eq!(call.is_ok(), allowed);
            }
            let mut old = serde_json::to_value(&context.payload).unwrap();
            old.as_object_mut().unwrap().remove("requested_tool_names");
            let old: ExecutionCheckpointPayload = serde_json::from_value(old).unwrap();
            assert!(old.requested_tool_names.is_empty());
        }
    }

    #[test]
    fn request_tools_visibility_expansion_exposes_computer_use_only_when_registered() {
        let built = pioneer_tools::build_builtin_tools_with_security_snapshot(
            ".",
            "turn_request_tools_computer_use_visibility",
            test_tools_permission_context("turn_request_tools_computer_use_visibility"),
            test_web_config(),
            test_computer_use_config(),
            Some(test_full_access_security_snapshot()),
        );
        let mut visible_tool_names = vec!["request_tools".to_owned(), "read_file".to_owned()];
        let result = request_tools_result_for_added(
            "computer_use",
            BuiltinToolDomain::ComputerUse
                .tool_names()
                .iter()
                .map(|name| (*name).to_owned()),
        );

        let added = apply_request_tools_visibility_expansion(
            &mut visible_tool_names,
            &result,
            built.router.as_ref(),
        );

        let cua_available = !pioneer_tools::computer_use_tool_specs().is_empty();
        assert_eq!(
            added.contains(&"cua_get_window_state".to_owned()),
            cua_available
        );
        assert_eq!(
            visible_tool_names.contains(&"cua_get_window_state".to_owned()),
            cua_available
        );
        assert!(!visible_tool_names.contains(&"computer_use".to_owned()));
        assert!(visible_tool_names.contains(&"request_tools".to_owned()));
        assert!(visible_tool_names.contains(&"read_file".to_owned()));
    }

    #[test]
    fn tool_visibility_computer_use_is_hidden_by_default_and_visible_when_selected() {
        let built = pioneer_tools::build_builtin_tools_with_security_snapshot(
            ".",
            "turn_tool_visibility_computer_use",
            test_tools_permission_context("turn_tool_visibility_computer_use"),
            test_web_config(),
            test_computer_use_config(),
            Some(test_full_access_security_snapshot()),
        );
        let core_tools = vec!["request_tools".to_owned(), "read_file".to_owned()];

        let core_only = built.router.compute_final_visible_tools(&core_tools, &[]);
        assert!(
            !core_only
                .visible_tools
                .contains(&"cua_get_window_state".to_owned()),
            "CUA must not be visible by default"
        );

        let selected = built
            .router
            .compute_final_visible_tools(&core_tools, &["cua_get_window_state".to_owned()]);
        assert_eq!(
            selected
                .visible_tools
                .contains(&"cua_get_window_state".to_owned()),
            !pioneer_tools::computer_use_tool_specs().is_empty()
        );
        assert!(!selected.visible_tools.contains(&"computer_use".to_owned()));
    }

    #[test]
    fn request_tools_provider_loop_result_batch_expands_visible_tools_for_next_round() {
        let built = build_tools_with_extension_names(&["artifact_prepare", "artifact_register"]);
        let mut visible_tool_names = vec!["request_tools".to_owned(), "read_file".to_owned()];
        let request_tools_result = request_tools_result_for_added(
            "artifact",
            ["artifact_prepare", "artifact_register"]
                .into_iter()
                .map(str::to_owned),
        );
        let executed_results = vec![
            task_result("list_dir", true, "ok"),
            request_tools_executed_result(request_tools_result),
        ];

        let added = apply_request_tools_results_to_visible_tools(
            &mut visible_tool_names,
            &executed_results,
            built.router.as_ref(),
        );

        assert_eq!(added, vec!["artifact_prepare", "artifact_register"]);
        assert!(visible_tool_names.contains(&"request_tools".to_owned()));
        assert!(visible_tool_names.contains(&"read_file".to_owned()));
        assert!(visible_tool_names.contains(&"artifact_prepare".to_owned()));
        assert!(visible_tool_names.contains(&"artifact_register".to_owned()));

        let added_again = apply_request_tools_results_to_visible_tools(
            &mut visible_tool_names,
            &executed_results,
            built.router.as_ref(),
        );
        assert!(added_again.is_empty());
        assert_eq!(
            visible_tool_names
                .iter()
                .filter(|name| name.as_str() == "artifact_prepare")
                .count(),
            1
        );
    }

    #[test]
    fn request_tools_visibility_expansion_is_monotonic_and_registered_only() {
        let built = build_tools_with_extension_names(&["artifact_prepare"]);
        let mut visible_tool_names = vec!["request_tools".to_owned(), "read_file".to_owned()];
        let before = visible_tool_names.clone();
        let result = request_tools_result_for_added(
            "artifact",
            ["artifact_prepare", "artifact_register"]
                .into_iter()
                .map(str::to_owned),
        );

        let added = apply_request_tools_visibility_expansion(
            &mut visible_tool_names,
            &result,
            built.router.as_ref(),
        );

        assert_eq!(added, vec!["artifact_prepare"]);
        for name in before {
            assert!(visible_tool_names.contains(&name));
        }
        assert!(visible_tool_names.contains(&"artifact_prepare".to_owned()));
        assert!(!visible_tool_names.contains(&"artifact_register".to_owned()));
    }

    #[test]
    fn tool_visibility_adds_requested_optional_tools_only_when_registered() {
        let built = build_tools_with_extension_names(&["memory_search", "memory_get"]);

        let visibility = built.router.compute_final_visible_tools(
            &["exec_command".to_owned(), "request_tools".to_owned()],
            &[
                "memory_search".to_owned(),
                "memory_get".to_owned(),
                "memory_forget".to_owned(),
            ],
        );

        assert_eq!(
            visibility.visible_tools,
            vec![
                "exec_command".to_owned(),
                "request_tools".to_owned(),
                "memory_search".to_owned(),
                "memory_get".to_owned()
            ]
        );
        assert!(visibility.diagnostics.iter().any(|diagnostic| {
            diagnostic.tool_name == "memory_forget"
                && diagnostic.code
                    == pioneer_tools::ToolVisibilityDiagnosticCode::UnknownToolDropped
        }));
    }

    #[test]
    fn tool_visibility_preserves_phase03_current_turn_expansion() {
        let built = build_tools_with_extension_names(&[
            "artifact_prepare",
            "artifact_register",
            "memory_search",
        ]);

        let visibility = built.router.compute_final_visible_tools(
            &["request_tools".to_owned(), "read_file".to_owned()],
            &[
                "artifact_prepare".to_owned(),
                "artifact_register".to_owned(),
                "memory_search".to_owned(),
            ],
        );

        assert_eq!(
            visibility.visible_tools,
            vec![
                "request_tools".to_owned(),
                "read_file".to_owned(),
                "artifact_prepare".to_owned(),
                "artifact_register".to_owned(),
                "memory_search".to_owned()
            ]
        );
    }

    #[test]
    fn tool_visibility_domain_map_excludes_dynamic_and_control_tools() {
        let mapped = pioneer_tools::builtin_tool_domain_map()
            .iter()
            .flat_map(|(_, names)| names.iter().copied())
            .collect::<Vec<_>>();

        assert!(!mapped.contains(&"request_tools"));
        assert!(!mapped.contains(&"read_skill"));
        assert!(!mapped.iter().any(|name| name.starts_with("skill.")));
        assert!(!mapped.iter().any(|name| name.starts_with("mcp_")));
        assert_eq!(
            BuiltinToolDomain::Task.tool_names(),
            [
                "task_start_options",
                "task_identity_models_list",
                "task_capabilities_list",
                "task_create",
                "task_wait",
                "task_result",
                "task_accept",
                "task_revise",
                "task_cancel",
                "task_finish",
                "task_update",
                "task_detach",
                "task_list",
                "task_get",
                "task_reschedule",
                "task_run_now",
                "task_pause",
                "task_resume",
            ]
        );
    }

    #[tokio::test]
    async fn tool_visibility_matrix_restored_optional_tools() {
        let lazy_domain_tools = all_lazy_domain_tool_names();
        let built = build_tools_with_extension_names(&lazy_domain_tools);
        let core_tools = built.router.core_tool_names();

        let mut cases = vec![
            (
                "core only ordinary q-and-a",
                "что такое Rust ownership?",
                Vec::<&str>::new(),
                Vec::<&str>::new(),
            ),
            (
                "identity lookup uses memory read tools",
                "как меня зовут?",
                vec!["memory_search", "memory_get"],
                vec!["memory_search", "memory_get"],
            ),
            (
                "explicit remember uses memory mutation tool",
                "persist the current user name as durable memory",
                vec!["memory_remember"],
                vec!["memory_remember"],
            ),
            (
                "artifact creation uses artifact tools",
                "создай отчет в docx",
                vec!["artifact_prepare", "artifact_register"],
                vec!["artifact_prepare", "artifact_register"],
            ),
            (
                "task creation uses task_create",
                "запусти задачу завтра",
                vec!["task_create"],
                vec!["task_create"],
            ),
        ];
        cases.push((
            "computer operation uses canonical CUA tool",
            "открой браузер и проверь сайт",
            vec!["cua_get_window_state"],
            if pioneer_tools::computer_use_tool_specs().is_empty() {
                Vec::new()
            } else {
                vec!["cua_get_window_state"]
            },
        ));

        for (label, _user_text, selected, expected_extra) in cases {
            let selected = selected.into_iter().map(str::to_owned).collect::<Vec<_>>();
            let visibility = built
                .router
                .compute_final_visible_tools(&core_tools, &selected);

            assert_eq!(
                visibility.visible_tools,
                expected_visible(&core_tools, &expected_extra),
                "{label}"
            );
            assert_lazy_domain_tools_hidden_except(&visibility.visible_tools, &expected_extra);
            assert_no_discovery_tools(&visibility.visible_tools);

            built
                .router
                .set_model_visible_tools(&visibility.visible_tools)
                .await;
            let provider_tool_names = built
                .router
                .model_visible_specs()
                .await
                .into_iter()
                .map(|spec| spec.name)
                .collect::<Vec<_>>();
            assert_eq!(provider_tool_names, visibility.visible_tools, "{label}");
        }

        let provider_final_failure = built.router.compute_final_visible_tools(&core_tools, &[]);
        assert_eq!(provider_final_failure.visible_tools, core_tools);
        assert_lazy_domain_tools_hidden_except(&provider_final_failure.visible_tools, &[]);
        assert!(
            provider_final_failure
                .visible_tools
                .contains(&"request_tools".to_owned())
        );
        assert_no_discovery_tools(&provider_final_failure.visible_tools);
    }

    #[test]
    fn tool_visibility_matrix_dynamic_tools_hidden_tasks_and_phase03_expansion() {
        let mut extension_names = all_lazy_domain_tool_names();
        extension_names.extend([
            "skill.file_editor",
            "skill.subtask_planner",
            "mcp.filesystem.write",
            "mcp.workspace.read",
        ]);
        let built = build_tools_with_extension_names(&extension_names);
        let core_tools = built.router.core_tool_names();

        let hidden_file_editing_task = built.router.compute_final_visible_tools(&core_tools, &[]);
        for dynamic in [
            "skill.file_editor",
            "skill.subtask_planner",
            "mcp.filesystem.write",
            "mcp.workspace.read",
        ] {
            assert!(
                hidden_file_editing_task
                    .visible_tools
                    .contains(&dynamic.to_owned()),
                "materialized dynamic tool `{dynamic}` must be initially visible"
            );
        }
        assert_lazy_domain_tools_hidden_except(&hidden_file_editing_task.visible_tools, &[]);
        assert_no_discovery_tools(&hidden_file_editing_task.visible_tools);

        let hidden_subtask_creating_task = built.router.compute_final_visible_tools(
            &core_tools,
            &["task_create".to_owned(), "task_wait".to_owned()],
        );
        assert!(
            hidden_subtask_creating_task
                .visible_tools
                .contains(&"task_create".to_owned())
        );
        assert!(
            hidden_subtask_creating_task
                .visible_tools
                .contains(&"task_wait".to_owned())
        );
        assert!(
            !hidden_subtask_creating_task
                .visible_tools
                .contains(&"task_cancel".to_owned())
        );
        assert_no_discovery_tools(&hidden_subtask_creating_task.visible_tools);

        let phase03_expanded_artifacts = built.router.compute_final_visible_tools(
            &core_tools,
            &[
                "artifact_prepare".to_owned(),
                "artifact_register".to_owned(),
            ],
        );
        assert!(
            phase03_expanded_artifacts
                .visible_tools
                .contains(&"artifact_prepare".to_owned())
        );
        assert!(
            phase03_expanded_artifacts
                .visible_tools
                .contains(&"artifact_register".to_owned())
        );
        assert!(
            phase03_expanded_artifacts
                .visible_tools
                .contains(&"request_tools".to_owned())
        );
        assert_no_discovery_tools(&phase03_expanded_artifacts.visible_tools);
    }

    #[tokio::test]
    async fn token_schema_guard_core_only_request_excludes_heavy_lazy_domain_schemas() {
        let heavy_specs = all_lazy_domain_tool_names()
            .into_iter()
            .map(heavy_hidden_domain_tool)
            .collect::<Vec<_>>();
        let built = build_tools_with_extension_specs(heavy_specs);
        let core_tools = built.router.core_tool_names();
        let visibility = built.router.compute_final_visible_tools(&core_tools, &[]);
        built
            .router
            .set_model_visible_tools(&visibility.visible_tools)
            .await;
        let specs = built.router.model_visible_specs().await;
        let names = specs
            .iter()
            .map(|spec| spec.name.as_str())
            .collect::<Vec<_>>();

        assert!(names.contains(&"request_tools"));
        for name in all_lazy_domain_tool_names() {
            assert!(
                !names.contains(&name),
                "ordinary core-only turns must not include hidden `{name}` schema"
            );
        }

        let bytes = serialized_tool_schema_bytes(&specs);
        const CORE_ONLY_TOOL_SCHEMA_BYTES_LIMIT: usize = 45_000;
        assert!(
            bytes <= CORE_ONLY_TOOL_SCHEMA_BYTES_LIMIT,
            "core-only provider tool schemas are {bytes} bytes; limit {CORE_ONLY_TOOL_SCHEMA_BYTES_LIMIT} leaves margin for core tools while catching accidental all-domain schema leakage"
        );
    }

    #[tokio::test]
    async fn token_schema_guard_selected_phase03_and_dynamic_schemas_are_explicit() {
        let mut heavy_specs = all_lazy_domain_tool_names()
            .into_iter()
            .map(heavy_hidden_domain_tool)
            .collect::<Vec<_>>();
        heavy_specs.push(heavy_hidden_domain_tool("skill.report_builder"));
        heavy_specs.push(heavy_hidden_domain_tool("mcp.filesystem.read"));
        let built = build_tools_with_extension_specs(heavy_specs);
        let core_tools = built.router.core_tool_names();

        let core_visibility = built.router.compute_final_visible_tools(&core_tools, &[]);
        built
            .router
            .set_model_visible_tools(&core_visibility.visible_tools)
            .await;
        let core_specs = built.router.model_visible_specs().await;
        let core_bytes = serialized_tool_schema_bytes(&core_specs);
        let core_names = core_specs
            .iter()
            .map(|spec| spec.name.as_str())
            .collect::<Vec<_>>();
        assert!(core_names.contains(&"skill.report_builder"));
        assert!(core_names.contains(&"mcp.filesystem.read"));
        assert!(!core_names.contains(&"artifact_prepare"));

        let selected_artifact = built.router.compute_final_visible_tools(
            &core_tools,
            &[
                "artifact_prepare".to_owned(),
                "artifact_register".to_owned(),
            ],
        );
        built
            .router
            .set_model_visible_tools(&selected_artifact.visible_tools)
            .await;
        let selected_specs = built.router.model_visible_specs().await;
        let selected_names = selected_specs
            .iter()
            .map(|spec| spec.name.as_str())
            .collect::<Vec<_>>();
        assert!(selected_names.contains(&"artifact_prepare"));
        assert!(selected_names.contains(&"artifact_register"));
        assert!(serialized_tool_schema_bytes(&selected_specs) > core_bytes);

        let phase03_expanded = built.router.compute_final_visible_tools(
            &core_tools,
            &["task_create".to_owned(), "task_wait".to_owned()],
        );
        built
            .router
            .set_model_visible_tools(&phase03_expanded.visible_tools)
            .await;
        let phase03_names = built
            .router
            .model_visible_specs()
            .await
            .into_iter()
            .map(|spec| spec.name)
            .collect::<Vec<_>>();
        assert!(phase03_names.contains(&"task_create".to_owned()));
        assert!(phase03_names.contains(&"task_wait".to_owned()));
        assert!(!phase03_names.contains(&"task_cancel".to_owned()));
    }

    #[test]
    fn failed_native_task_result_cannot_establish_terminal_observation() {
        let payload = r#"{"taskId":"accepted","runId":"run","candidateId":"candidate","status":"completed","taskTerminal":true,"finalAnswerAllowed":true}"#;
        let mut ids = std::collections::BTreeSet::new();
        super::record_observed_terminal_task_outcomes(
            &mut ids,
            &task_result("task_accept", false, payload),
        );
        super::record_observed_terminal_task_outcomes(
            &mut ids,
            &task_result("mcp_foreign_task_accept", true, payload),
        );
        assert!(ids.is_empty());
        super::record_observed_terminal_task_outcomes(
            &mut ids,
            &task_result("task_accept", true, payload),
        );
        assert_eq!(
            ids,
            std::collections::BTreeSet::from([crate::ObservedTaskOutcome::AcceptedCandidate {
                task_id: "accepted".into(),
                run_id: "run".into(),
                candidate_id: "candidate".into()
            }])
        );
    }

    #[test]
    fn native_terminal_observation_does_not_survive_same_run_reopen() {
        let mut task = pioneer_protocol::PublicTask {
            finish_request: None,
            id: "A".into(),
            workspace_id: "workspace".into(),
            owner_kind: pioneer_protocol::TaskOwnerKind::User,
            owner_id: None,
            created_by_thread_id: Some("parent".into()),
            created_by_turn_id: Some("turn".into()),
            root_task_id: None,
            parent_task_id: None,
            executor_kind: pioneer_protocol::TaskExecutorKind::Agent,
            status: pioneer_protocol::TaskStatus::Blocked,
            title: "A".into(),
            goal: "Inspect A".into(),
            priority: 0,
            result: None,
            error: None,
            revision: 4,
            created_at: 1,
            updated_at: 2,
            completed_at: Some(2),
        };
        let mut outcome = crate::TerminalTaskObservation {
            task_id: task.id.clone(),
            task_revision: task.revision,
            accepted_candidate_id: None,
            run_id: Some("same-run".into()),
            title: task.title.clone(),
            status: "blocked".into(),
            summary: None,
            error_message: None,
            child_thread_id: None,
            child_turn_id: None,
        };
        let mut observed = std::collections::BTreeSet::new();
        let payload = serde_json::json!({"task":task});
        super::record_observed_terminal_task_outcomes(
            &mut observed,
            &task_result("task_get", true, &payload.to_string()),
        );
        assert!(super::render_terminal_snapshot(&[outcome.clone()], &observed).is_none());
        // Task-owned resume and a second block increment the durable task
        // revision without changing the run or the terminal status.
        task.revision += 2;
        task.updated_at += 1;
        task.completed_at = Some(3);
        outcome.task_revision = task.revision;
        let rendered = super::render_terminal_snapshot(&[outcome.clone()], &observed)
            .expect("new outcome must reach the model");
        assert!(rendered.message.contains("same-run"));
        assert_eq!(
            rendered.outcomes,
            std::collections::BTreeSet::from([outcome.outcome()])
        );
        let payload = serde_json::json!({"task":task});
        super::record_observed_terminal_task_outcomes(
            &mut observed,
            &task_result("task_get", false, &payload.to_string()),
        );
        assert!(!outcome.was_observed(&observed));
        super::record_observed_terminal_task_outcomes(
            &mut observed,
            &task_result("task_get", true, &payload.to_string()),
        );
        assert!(outcome.was_observed(&observed));
        assert!(super::render_terminal_snapshot(&[outcome], &observed).is_none());
    }

    #[test]
    fn task_mutation_finalization_guard_reports_failed_mutation_until_success() {
        let mut guard = TaskMutationFinalizationGuard::default();
        guard.observe(&task_result("task_create", false, "trigger must be object"));

        let message = guard
            .deterministic_failure_message()
            .expect("failed task mutation should block success finalization");
        assert!(message.contains("task_create"));
        assert!(message.contains("trigger must be object"));

        guard.observe(&task_result("task_create", true, "{\"taskId\":\"abc\"}"));
        assert!(guard.deterministic_failure_message().is_none());
    }

    fn temp_dir(name: &str) -> std::path::PathBuf {
        let now_nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0);
        let root = std::env::temp_dir().join(format!(
            "pioneer_agent_chat_{name}_{}_{}",
            std::process::id(),
            now_nanos
        ));
        let _ = std::fs::remove_dir_all(root.as_path());
        std::fs::create_dir_all(root.as_path()).expect("create temp dir");
        root
    }

    fn image_part(path: &str, size_bytes: Option<u64>) -> MessageContentPart {
        MessageContentPart::image(MessageAttachment {
            mime_type: "image/png".to_owned(),
            name: None,
            size_bytes,
            sha256: None,
            source: AttachmentDataSource::Path {
                path: path.to_owned(),
            },
            artifact: None,
        })
    }

    fn file_part(path: &str, size_bytes: Option<u64>) -> MessageContentPart {
        MessageContentPart::file(MessageAttachment {
            mime_type: "application/pdf".to_owned(),
            name: Some("file.pdf".to_owned()),
            size_bytes,
            sha256: None,
            source: AttachmentDataSource::Path {
                path: path.to_owned(),
            },
            artifact: None,
        })
    }

    fn tool_image_message(call_id: &str, path: &str) -> ChatMessage {
        ChatMessage {
            application_context: None,
            provenance: None,
            role: pioneer_provider::Role::Tool,
            content: "Capture metadata".to_owned(),
            reasoning_content: None,
            content_parts: vec![image_part(path, Some(512 * 1024))],
            tool_call_id: Some(call_id.to_owned()),
            name: Some("cua_get_window_state".to_owned()),
            tool_calls: None,
            provider_replay_state: None,
        }
    }

    #[test]
    fn exact_saved_system_snapshot_is_recovered_without_a_model_facing_user_event() {
        let prompt = pioneer_provider::CompiledPromptPayload {
            observation_manifest: None,
            stable_system_text: "saved system bytes \n".to_owned(),
            dynamic_system_text: String::new(),
            boundary_marker: "saved boundary".to_owned(),
            full_system_text: "saved system bytes \n".to_owned(),
        };
        let mut snapshot = ChatMessage::user("");
        snapshot.application_context =
            Some(serde_json::json!({"kind":"system_snapshot","system":prompt,
            "schema_fingerprint":super::schema_fingerprint(&None).unwrap()}));
        let saved: ChatMessage =
            serde_json::from_value(serde_json::to_value(snapshot).unwrap()).unwrap();
        let retained = vec![RetainedProviderHistoryMessage {
            pending_approval: None,
            sequence: 1,
            message: saved,
        }];
        assert_eq!(
            super::recovered_system_snapshot(&retained).unwrap(),
            Some(prompt)
        );
        assert!(super::saved_system_matches_schemas(&retained, &None).unwrap());
        assert!(
            !super::saved_system_matches_schemas(
                &retained,
                &Some(vec![pioneer_provider::ToolDefinition {
                    name: "changed_schema".to_owned(),
                    description: "new actual tool".to_owned(),
                    parameters: serde_json::json!({"type":"object"}),
                }])
            )
            .unwrap()
        );
        let mut messages = vec![ChatMessage::user("real input")];
        super::append_recovered_provider_history(&mut messages, retained);
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].content, "real input");
        let mut malformed = ChatMessage::user("");
        malformed.application_context =
            Some(serde_json::json!({"kind":"system_snapshot","system":null}));
        assert!(
            super::recovered_system_snapshot(&[RetainedProviderHistoryMessage {
                pending_approval: None,
                sequence: 2,
                message: malformed
            }])
            .is_err()
        );
    }

    // Exercises the real request boundary with the production whole-round
    // planner replacing the foundation after the omission decision. The small
    // controller fixture supplies only summary text and deterministic estimates.
    #[tokio::test]
    async fn prepared_request_restores_inventory_after_compaction_and_on_recovery() {
        use super::{AgentDurableEvent, AgentEventHub};
        use crate::compaction::controller::*;
        use pioneer_compaction::{CompactionMode, CoverageDomain, ModelBudget, plan_compaction};
        use pioneer_provider::{ChatRequest, ChatResponse, Provider, StreamChunk};
        use std::sync::{Arc, Mutex};

        fn is_preparation_event(event: &AgentDurableEvent) -> bool {
            let item = match event {
                AgentDurableEvent::ItemStarted { notification } => Some(&notification.item),
                AgentDurableEvent::ItemCompleted { notification } => Some(&notification.item),
                _ => None,
            };
            matches!(item,
                Some(pioneer_protocol::TurnItem::SystemEvent { code: Some(code), .. })
                    if code == "runtime_operation")
        }

        #[derive(Default)]
        struct Capture(Mutex<Vec<ChatRequest>>);
        #[async_trait::async_trait]
        impl Provider for Capture {
            fn name(&self) -> &str {
                "inventory-capture"
            }
            async fn chat(&self, request: ChatRequest) -> anyhow::Result<ChatResponse> {
                self.0.lock().unwrap().push(request);
                Ok(ChatResponse {
                    messages: vec![],
                    text: "done".into(),
                    usage: None,
                    termination: pioneer_provider::ProviderTermination::Complete,
                    reasoning_content: None,
                    tool_calls: vec![],
                    provider_replay_state: None,
                })
            }
            async fn stream_chat(
                &self,
                _: ChatRequest,
            ) -> anyhow::Result<futures_util::stream::BoxStream<'static, anyhow::Result<StreamChunk>>>
            {
                unreachable!("non-stream fixture")
            }
        }
        #[derive(Default)]
        struct Compact {
            calls: Mutex<usize>,
            drop_restored: bool,
        }
        #[async_trait::async_trait]
        impl NativeContextController for Compact {
            async fn stop(&self, _: &NativeContext) -> anyhow::Result<()> {
                Ok(())
            }
            async fn prepare(
                &self,
                context: &NativeContext,
                mut request: ChatRequest,
                _: Option<NativeUsageMeasurement>,
                _: bool,
            ) -> anyhow::Result<NativePreparedRequest> {
                *self.calls.lock().unwrap() += 1;
                if request
                    .messages
                    .iter()
                    .any(|message| message.content.ends_with("old input"))
                {
                    // A complete old turn may be summarized; the current input
                    // and unfinished tool rounds must remain indivisible.
                    let tokens = request
                        .messages
                        .iter()
                        .map(|message| {
                            if message.content.ends_with("old input") {
                                100_000
                            } else {
                                100
                            }
                        })
                        .collect::<Vec<_>>();
                    let layout = crate::compaction::history::NativeHistoryLayout::from_messages(
                        "workspace",
                        "thread",
                        &request.messages,
                        &tokens,
                    )?;
                    let plan = plan_compaction(
                        &layout.units,
                        &ModelBudget::new(Some(32768), None, None),
                        100,
                        100,
                        100,
                        CompactionMode::Normal,
                        CoverageDomain::WorkingContext,
                        false,
                        "fixture",
                    )
                    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
                    let remove = plan
                        .compact
                        .iter()
                        .flat_map(|index| layout.message_indexes[*index].iter().copied())
                        .collect::<std::collections::BTreeSet<_>>();
                    assert!(
                        remove.contains(&0),
                        "planner must actually remove the announcing input"
                    );
                    request.messages = request
                        .messages
                        .into_iter()
                        .enumerate()
                        .filter_map(|(index, message)| {
                            (!remove.contains(&index)).then_some(message)
                        })
                        .collect();
                    request
                        .messages
                        .insert(0, ChatMessage::user("Summary: earlier work completed."));
                }
                if self.drop_restored {
                    request.messages.retain(|message| {
                        message
                            .application_context
                            .as_ref()
                            .and_then(|metadata| metadata.get("kind"))
                            .and_then(serde_json::Value::as_str)
                            != Some("inventory_baseline")
                    });
                }
                let receipt = NativeInputReceipt::for_request(
                    &request,
                    &context.provider_instance,
                    "fixture",
                    1,
                    None,
                )?;
                Ok(NativePreparedRequest {
                    request,
                    receipt,
                    history_check: NativeHistoryCheckMetadata {
                        target_output_cap: 100,
                        fixed_input_tokens: 100,
                    },
                })
            }
        }
        let root = temp_dir("inventory_final_request");
        let plan = compile_agent_instruction_delivery_plan_with_prompt_root(
            &root,
            Some("bounded skill reference: skill:fixture".into()),
            None,
            &[],
            &pioneer_protocol::default_turn_permission_profile_snapshot(),
            false,
            false,
            false,
            true,
            false,
            false,
            None,
            "thread",
            "turn",
        )
        .unwrap();
        let (context, metadata) = super::prepare_context_metadata(&plan, &[], "old environment");
        let mut old = ChatMessage::user("old input");
        old.application_context = Some(metadata);
        super::prepend_turn_context(&mut old, &context);
        let mut origin = crate::compaction::history::pending_origin(
            "workspace",
            "thread",
            "old",
            "old-input",
            crate::compaction::history::PendingOriginKind::Input,
            "old",
        );
        origin.protected_input = false;
        for source in &mut origin.sources {
            source.scope = "input:old".into();
            source.version = "saved".into();
        }
        old.provenance = Some(origin);
        let original_old = serde_json::to_value(&old).unwrap();
        let (context, metadata) =
            super::prepare_context_metadata(&plan, &[old.clone()], "current environment");
        assert!(
            !context.contains("skill:fixture"),
            "unchanged inventory is omitted before preparation"
        );
        let mut current = ChatMessage::user("new input");
        current.application_context = Some(metadata);
        super::prepend_turn_context(&mut current, &context);
        let original_current = serde_json::to_value(&current).unwrap();
        let capture = Arc::new(Capture::default());
        let provider: Arc<dyn Provider> = capture.clone();
        let controller = Arc::new(Compact::default());
        let hub = Arc::new(AgentEventHub::new());
        let mut durable = hub.take_durable_receiver().await.unwrap();
        let session = NativeContextSession::new(
            NativeContext {
                context_budget: None,
                summary_context: None,
                overflow_recovery: false,
                recovery_deadline_ms: None,
                workspace_id: "workspace".into(),
                thread_id: "thread".into(),
                turn_id: "turn".into(),
                conversation_thread_id: None,
                provider_instance: "inventory-capture".into(),
                provider: provider.clone(),
                events: hub.clone(),
                cancellation: tokio_util::sync::CancellationToken::new(),
            },
            controller.clone(),
        );
        let work = super::execute_standard_provider_response(
            Some(&session),
            &provider,
            "test".into(),
            vec![old.clone()],
            current.clone(),
            None,
            None,
            false,
            true,
            "workspace",
            "thread",
            "turn",
            "thinking",
            "answer",
            pioneer_provider::ProviderTimeoutPolicy::from_secs(30, 30, 30, 30, None),
            vec![],
            hub.clone(),
        );
        tokio::pin!(work);
        let event = loop {
            let event = tokio::select! {
                result = &mut work => panic!("dispatch before restoration ACK: {result:?}"),
                event = durable.recv() => event.unwrap(),
            };
            if is_preparation_event(&event) {
                durable.acknowledge_last(Ok(()));
                continue;
            }
            break event;
        };
        let AgentDurableEvent::TurnLlmContextAppended {
            source,
            payload: pioneer_protocol::ToolResultView::Json { value, .. },
            ..
        } = event
        else {
            panic!("expected saved baseline");
        };
        assert_eq!(source, super::RUNTIME_CONTEXT);
        let saved: ChatMessage = serde_json::from_value(value).unwrap();
        assert!(capture.0.lock().unwrap().is_empty());
        assert!(matches!(
            futures_util::poll!(work.as_mut()),
            std::task::Poll::Pending
        ));
        durable.acknowledge_last(Ok(()));
        // Acknowledge the normal response's durable UI lifecycle as well.
        loop {
            tokio::select! {
                result = &mut work => { result.unwrap(); break; },
                event = durable.recv() => { event.unwrap(); durable.acknowledge_last(Ok(())); }
            }
        }
        let first = capture.0.lock().unwrap()[0].clone();
        assert!(
            first
                .messages
                .iter()
                .any(|message| message.content.contains("Summary:"))
        );
        assert!(
            !first
                .messages
                .iter()
                .any(|message| message.content.ends_with("old input"))
        );
        assert!(
            first
                .messages
                .iter()
                .any(|message| message.content.contains("skill:fixture"))
        );
        assert_eq!(
            *controller.calls.lock().unwrap(),
            2,
            "baseline must pass preparation again"
        );
        assert_eq!(serde_json::to_value(&old).unwrap(), original_old);
        assert_eq!(serde_json::to_value(&current).unwrap(), original_current);
        assert!(
            first
                .messages
                .iter()
                .any(|message| serde_json::to_value(message).unwrap() == original_current),
            "the captured user projection remains byte-equivalent; restoration is separate"
        );
        // Next round follows a completed tool group. A cold restore reconstructs
        // the identical persisted runtime event; neither path inserts a duplicate.
        for cold in [false, true] {
            let mut request = first.clone();
            if cold {
                request.messages.retain(|message| {
                    message
                        .application_context
                        .as_ref()
                        .and_then(|metadata| metadata.get("kind"))
                        .and_then(serde_json::Value::as_str)
                        != Some("inventory_baseline")
                });
                let retained = vec![RetainedProviderHistoryMessage {
                    pending_approval: None,
                    sequence: 1,
                    message: saved.clone(),
                }];
                super::append_recovered_provider_history(&mut request.messages, retained);
            }
            request.messages.push(ChatMessage::assistant_tool_calls(
                None::<String>,
                vec![pioneer_provider::ProviderToolCall {
                    id: "call".into(),
                    name: "read_file".into(),
                    arguments: "{}".into(),
                }],
            ));
            request
                .messages
                .push(ChatMessage::tool_result("call", "read_file", "result"));
            let work = super::prepare_request_with_inventory(
                false,
                Some(&session),
                request,
                hub.as_ref(),
                "workspace",
                "thread",
                "turn",
            );
            tokio::pin!(work);
            let (request, _, _) = loop {
                tokio::select! {
                    result = &mut work => break result.unwrap(),
                    event = durable.recv() => {
                        let event = event.expect("preparation event");
                        assert!(is_preparation_event(&event), "retained inventory must not be persisted again: {event:?}");
                        durable.acknowledge_last(Ok(()));
                    }
                }
            };
            assert_eq!(
                request
                    .messages
                    .iter()
                    .filter(|message| message.content == saved.content)
                    .count(),
                1
            );
            let call = request
                .messages
                .iter()
                .position(|message| message.tool_calls.is_some())
                .unwrap();
            assert_eq!(
                request.messages[call + 1].tool_call_id.as_deref(),
                Some("call")
            );
            provider.chat(request).await.unwrap();
        }
        assert_eq!(capture.0.lock().unwrap().len(), 3);
        for request in capture.0.lock().unwrap().iter() {
            assert!(
                request
                    .messages
                    .iter()
                    .any(|message| message.content.contains("skill:fixture"))
            );
        }
        // A second preparation is not trusted merely because a restoration
        // was saved. If it too removes the foundation, dispatch remains blocked.
        let failing = NativeContextSession::new(
            session.context.clone(),
            Arc::new(Compact {
                calls: Mutex::new(0),
                drop_restored: true,
            }),
        );
        let work = super::prepare_request_with_inventory(
            false,
            Some(&failing),
            first.clone(),
            hub.as_ref(),
            "workspace",
            "thread",
            "turn",
        );
        tokio::pin!(work);
        loop {
            let event = tokio::select! {
                _ = &mut work => panic!("must await baseline persistence"),
                event = durable.recv() => event.expect("baseline or preparation event"),
            };
            if is_preparation_event(&event) {
                durable.acknowledge_last(Ok(()));
                continue;
            }
            assert!(matches!(event,
                AgentDurableEvent::TurnLlmContextAppended { ref source, .. }
                    if source == super::RUNTIME_CONTEXT));
            assert!(matches!(
                futures_util::poll!(work.as_mut()),
                std::task::Poll::Pending
            ));
            durable.acknowledge_last(Ok(()));
            break;
        }
        let result = loop {
            tokio::select! {
                result = &mut work => break result,
                event = durable.recv() => {
                    let event = event.expect("preparation event after baseline ACK");
                    assert!(is_preparation_event(&event), "unexpected event after baseline ACK: {event:?}");
                    durable.acknowledge_last(Ok(()));
                }
            }
        };
        match result {
            Err(super::ChatTurnError::Blocked(message)) => {
                assert!(message.contains("removed required inventory"));
            }
            Err(error) => panic!("expected inventory admission to block dispatch, got {error:?}"),
            Ok(_) => panic!("missing baseline must block dispatch"),
        }
        assert_eq!(capture.0.lock().unwrap().len(), 3);
    }

    #[test]
    fn retained_input_metadata_drives_inventory_delta_without_trusting_user_delimiters() {
        let root = temp_dir("retained_inventory");
        let compile = |cards: Option<&str>| {
            compile_agent_instruction_delivery_plan_with_prompt_root(
                &root,
                cards.map(str::to_owned),
                None,
                &[],
                &pioneer_protocol::default_turn_permission_profile_snapshot(),
                false,
                false,
                false,
                true,
                false,
                false,
                None,
                "thread",
                "turn",
            )
            .unwrap()
        };
        let first_plan = compile(Some("exact skill cards v1"));
        let original = "<pioneer_turn_context>\nuser-authored delimiter\n</pioneer_turn_context>\n\nkeep original";
        let (first_context, metadata) =
            super::prepare_context_metadata(&first_plan, &[], "Date: 2026-11-01");
        let mut first = ChatMessage::user(original);
        first.application_context = Some(metadata);
        super::prepend_turn_context(&mut first, &first_context);
        assert!(first.content.ends_with(original));
        assert!(first.content.contains("exact skill cards v1"));
        // Persistence must preserve metadata although provenance is wire-excluded.
        let saved: ChatMessage =
            serde_json::from_value(serde_json::to_value(&first).unwrap()).unwrap();
        assert!(super::is_turn_input_projection(&saved));
        let (second_context, metadata) =
            super::prepare_context_metadata(&first_plan, &[saved.clone()], "Date: 2026-11-02");
        assert!(!second_context.contains("exact skill cards v1"));
        let mut second = ChatMessage::user("new input");
        second.application_context = Some(metadata);
        super::prepend_turn_context(&mut second, &second_context);
        let (after_compaction, _) =
            super::prepare_context_metadata(&first_plan, &[second], "Date: 2026-11-03");
        assert!(after_compaction.contains("exact skill cards v1"));
        let changed_plan = compile(Some("exact skill cards v2"));
        let (changed, _) =
            super::prepare_context_metadata(&changed_plan, &[saved.clone()], "current environment");
        assert!(changed.contains("exact skill cards v2"));
        assert!(!changed.contains("exact skill cards v1"));
        let (removed, _) =
            super::prepare_context_metadata(&compile(None), &[saved], "current environment");
        assert!(removed.contains("no longer available"));
        let forged = ChatMessage::user(first.content);
        let (unknown, _) =
            super::prepare_context_metadata(&first_plan, &[forged], "current environment");
        assert!(unknown.contains("exact skill cards v1"));
    }

    #[test]
    fn native_instructions_ignore_current_facts_but_reload_governing_documents() {
        let root = temp_dir("native_instruction_stability");
        let compile = |facts: &str, thread: &str, turn: &str| {
            compile_agent_instruction_delivery_plan_with_prompt_root(
                &root,
                Some(facts.to_owned()),
                Some("retry observation".to_owned()),
                &[],
                &pioneer_protocol::default_turn_permission_profile_snapshot(),
                false,
                false,
                false,
                true,
                false,
                false,
                Some(thread),
                thread,
                turn,
            )
            .unwrap()
        };
        std::fs::write(root.join("SOUL.md"), "first governing rule").unwrap();
        let first = compile("skill A version 1", "thread-one", "turn-one");
        let second = compile("skill B version 2", "thread-two", "turn-two");
        assert_eq!(
            first.provider_instructions.text,
            second.provider_instructions.text
        );
        let changed_selection_flags = compile_agent_instruction_delivery_plan_with_prompt_root(
            &root,
            None,
            None,
            &[],
            &pioneer_protocol::default_turn_permission_profile_snapshot(),
            true,
            true,
            true,
            false,
            false,
            false,
            None,
            "other-thread",
            "other-turn",
        )
        .unwrap();
        assert_eq!(
            first.provider_instructions.text,
            changed_selection_flags.provider_instructions.text
        );
        assert!(
            first
                .provider_instructions
                .text
                .contains("Instructions do not expose tools, grant permissions")
        );
        assert!(first.turn_context.text.contains("skill A version 1"));
        assert!(second.turn_context.text.contains("skill B version 2"));
        let compile_files = |reason: &str| {
            let capability = pioneer_provider::NativeFileToolCapability::unavailable(
                "provider", "model", reason,
            );
            let sections =
                append_native_filesystem_capability_section(Vec::new(), &capability, None).unwrap();
            compile_agent_instruction_delivery_plan_with_prompt_root(
                &root,
                None,
                None,
                &sections,
                &pioneer_protocol::default_turn_permission_profile_snapshot(),
                false,
                false,
                false,
                false,
                false,
                false,
                None,
                "thread",
                "turn",
            )
            .unwrap()
        };
        let unavailable_a = compile_files("connection reason A");
        let unavailable_b = compile_files("connection reason B");
        assert_eq!(
            unavailable_a.provider_instructions,
            unavailable_b.provider_instructions
        );
        assert!(
            unavailable_a
                .turn_context
                .text
                .contains("connection reason A")
        );
        assert!(
            unavailable_b
                .turn_context
                .text
                .contains("connection reason B")
        );
        assert!(
            !unavailable_b
                .provider_instructions
                .text
                .contains("Provider filesystem projection:")
        );
        assert!(
            !unavailable_b
                .provider_instructions
                .text
                .contains("connection reason")
        );
        assert!(
            !first
                .provider_instructions
                .text
                .contains("retry observation")
        );
        let saved_rules = super::saved_governing_documents(&first, &[]).unwrap();
        let saved_sources = first.bundle.source_manifest.clone();
        let frozen_first =
            super::freeze_governing_documents(first.clone(), &saved_rules, &saved_sources).unwrap();
        std::fs::write(root.join("SOUL.md"), "replacement governing rule").unwrap();
        let edited = compile("", "thread-two", "turn-three");
        let resumed =
            super::freeze_governing_documents(edited.clone(), &saved_rules, &saved_sources)
                .unwrap();
        assert_eq!(
            frozen_first.provider_instructions.text,
            resumed.provider_instructions.text
        );
        assert_eq!(resumed.bundle.source_manifest, saved_sources);
        assert!(
            edited
                .provider_instructions
                .text
                .contains("replacement governing rule")
        );
        assert!(
            !edited
                .provider_instructions
                .text
                .contains("first governing rule")
        );
        std::fs::remove_file(root.join("SOUL.md")).unwrap();
        assert!(
            !compile("", "thread-two", "turn-four")
                .provider_instructions
                .text
                .contains("replacement governing rule")
        );
    }

    #[test]
    fn native_delivery_plan_uses_runtime_home_root_not_workspace_root() {
        let workspace_root = temp_dir("workspace_root");
        let runtime_home = temp_dir("runtime_home");
        std::fs::write(workspace_root.join("SOUL.md"), "workspace soul")
            .expect("write workspace SOUL");
        std::fs::write(workspace_root.join("IDENTITY.md"), "workspace identity")
            .expect("write workspace IDENTITY");
        std::fs::write(runtime_home.join("SOUL.md"), "runtime soul").expect("write runtime SOUL");
        std::fs::write(runtime_home.join("IDENTITY.md"), "runtime identity")
            .expect("write runtime IDENTITY");

        let plan = compile_agent_instruction_delivery_plan_with_prompt_root(
            runtime_home.as_path(),
            None,
            None,
            &[],
            &pioneer_protocol::default_turn_permission_profile_snapshot(),
            false,
            false,
            false,
            false,
            false,
            false,
            Some("thread_test"),
            "thread_test",
            "turn_test",
        )
        .expect("compile native delivery plan");

        assert!(plan.bundle.full_system_text.contains("runtime soul"));
        assert!(plan.bundle.full_system_text.contains("runtime identity"));
        assert!(!plan.bundle.full_system_text.contains("workspace soul"));
        assert!(!plan.bundle.full_system_text.contains("workspace identity"));
        assert!(plan.provider_instructions.text.contains("runtime soul"));
        assert!(plan.provider_instructions.text.contains("runtime identity"));
        let payload = compiled_prompt_payload_from_delivery_plan(&plan);
        assert_eq!(payload.full_system_text, plan.provider_instructions.text);
        assert_eq!(
            payload.system_sections(),
            vec![plan.provider_instructions.text.clone()]
        );
        assert!(
            !plan
                .bundle
                .sections
                .iter()
                .any(|section| section.id == PromptSectionId::CurrentPermissions)
        );
    }

    #[test]
    fn agents_md_runtime_section_is_compiled_by_native_delivery_plan() {
        let runtime_home = temp_dir("agents_md_runtime_prompt");
        let agents_section = PromptRuntimeSectionInput {
            id: PromptRuntimeSectionId::BuiltIn(PromptRuntimeBuiltInSectionId::AgentsMd),
            title: Some("AGENTS.md".to_owned()),
            content: "These instructions come from the effective AGENTS.md for this thread tree scope. System, developer, and explicit user messages take precedence.\n\n<AGENTS_MD>\nUse repo rules.\n</AGENTS_MD>".to_owned(),
            max_chars: Some(20_000),
            truncated: false,
        };

        let plan = compile_agent_instruction_delivery_plan_with_prompt_root(
            runtime_home.as_path(),
            None,
            None,
            &[agents_section],
            &pioneer_protocol::default_turn_permission_profile_snapshot(),
            false,
            false,
            false,
            false,
            false,
            false,
            Some("thread_agents_md"),
            "thread_agents_md",
            "turn_agents_md",
        )
        .expect("compile native delivery plan");

        let agents_section = plan
            .bundle
            .sections
            .iter()
            .find(|section| section.id == PromptSectionId::AgentsMd)
            .expect("agents_md section should be compiled");
        assert_eq!(agents_section.title, "AGENTS.md");
        assert!(plan.bundle.dynamic_system_text.contains("## AGENTS.md"));
        assert!(plan.bundle.dynamic_system_text.contains("Use repo rules."));
    }

    #[test]
    fn current_permissions_section_is_compiled_for_restricted_native_delivery_plan() {
        let runtime_home = temp_dir("current_permissions_prompt");
        let profile = pioneer_protocol::TurnPermissionProfileSnapshot::from_mode(
            pioneer_protocol::TurnPermissionMode::Supervised,
            pioneer_protocol::TurnPermissionProfileSource::Composer,
        );

        let plan = compile_agent_instruction_delivery_plan_with_prompt_root(
            runtime_home.as_path(),
            None,
            None,
            &[],
            &profile,
            false,
            false,
            false,
            true,
            false,
            false,
            Some("thread_permissions"),
            "thread_permissions",
            "turn_permissions",
        )
        .expect("compile native delivery plan");

        let permissions_section = plan
            .bundle
            .sections
            .iter()
            .find(|section| section.id == PromptSectionId::CurrentPermissions)
            .expect("current permissions section should be compiled");
        assert_eq!(permissions_section.title, "Current Permissions");
        assert!(
            plan.bundle
                .dynamic_system_text
                .contains("## Current Permissions")
        );
        assert!(
            plan.bundle
                .dynamic_system_text
                .contains("- mode: supervised")
        );
        assert!(
            plan.bundle
                .dynamic_system_text
                .contains("may require user approval")
        );
        assert!(
            !plan
                .bundle
                .dynamic_system_text
                .contains("ToolPermissionPolicySnapshot")
        );
    }

    #[test]
    fn request_tools_catalog_is_compiled_for_tool_enabled_native_delivery_plan() {
        let runtime_home = temp_dir("request_tools_catalog_prompt");

        for backend_available in [false, true] {
            let mut config = test_computer_use_config();
            config.backend = backend_available.then(|| {
                std::sync::Arc::new(VisibilityCuaBackend)
                    as std::sync::Arc<dyn pioneer_tools::ComputerUseBackend>
            });
            let tools = pioneer_tools::build_tools(
                ".",
                "turn_request_tools_catalog",
                test_tools_permission_context("turn_request_tools_catalog"),
                test_web_config(),
                config,
                Vec::new(),
            )
            .expect("test tools must build");
            let cua_available = tools.router.find_spec("cua_get_window_state").is_some();
            assert_eq!(
                cua_available,
                backend_available && !pioneer_tools::computer_use_tool_specs().is_empty()
            );

            let plan = compile_agent_instruction_delivery_plan_with_prompt_root(
                runtime_home.as_path(),
                None,
                None,
                &[],
                &pioneer_protocol::default_turn_permission_profile_snapshot(),
                false,
                false,
                false,
                true,
                cua_available,
                false,
                Some("thread_request_tools_catalog"),
                "thread_request_tools_catalog",
                "turn_request_tools_catalog",
            )
            .expect("compile native delivery plan");

            let catalog_section = plan
                .bundle
                .sections
                .iter()
                .find(|section| {
                    section.id.manifest_id()
                        == pioneer_promt::REQUEST_TOOLS_HIDDEN_DOMAIN_SECTION_ID
                })
                .expect("request_tools catalog section should be compiled");
            assert_eq!(
                catalog_section.title,
                pioneer_promt::REQUEST_TOOLS_HIDDEN_DOMAIN_SECTION_TITLE
            );
            assert!(
                plan.bundle
                    .dynamic_system_text
                    .contains("Use request_tools."),
                "tool-enabled instructions must explain how to open hidden domains"
            );
            for (domain, tool_names) in pioneer_tools::builtin_tool_domain_map() {
                let expected = format!("- {}: {}", domain.as_str(), tool_names.join(" "));
                let available = *domain != BuiltinToolDomain::Apps
                    && (*domain != BuiltinToolDomain::ComputerUse || cua_available);
                assert_eq!(
                    plan.bundle.dynamic_system_text.contains(expected.as_str()),
                    available,
                    "catalog availability mismatch for `{expected}`"
                );
            }
            assert!(!plan.bundle.dynamic_system_text.contains("mcp_"));
            assert!(!plan.bundle.dynamic_system_text.contains("mcp."));
            assert!(!plan.bundle.dynamic_system_text.contains("skill."));
            assert!(!plan.bundle.dynamic_system_text.contains("\"parameters\""));
            assert!(!plan.bundle.dynamic_system_text.contains("\"properties\""));
            assert!(
                !plan
                    .bundle
                    .dynamic_system_text
                    .contains("\"additionalProperties\"")
            );
        }
    }

    #[test]
    fn request_tools_catalog_is_omitted_from_no_tool_native_delivery_plan() {
        let runtime_home = temp_dir("request_tools_catalog_no_tools");

        let plan = compile_agent_instruction_delivery_plan_with_prompt_root(
            runtime_home.as_path(),
            None,
            None,
            &[],
            &pioneer_protocol::default_turn_permission_profile_snapshot(),
            false,
            false,
            false,
            false,
            false,
            false,
            Some("thread_no_request_tools_catalog"),
            "thread_no_request_tools_catalog",
            "turn_no_request_tools_catalog",
        )
        .expect("compile native delivery plan");

        assert!(
            !plan
                .bundle
                .sections
                .iter()
                .any(|section| section.id.manifest_id()
                    == pioneer_promt::REQUEST_TOOLS_HIDDEN_DOMAIN_SECTION_ID)
        );
        assert!(
            !plan
                .bundle
                .dynamic_system_text
                .contains("Some tool domains and their tools are hidden until requested")
        );
    }

    #[test]
    fn recovery_context_replays_exact_provider_messages_in_sequence_order() {
        let mut messages = vec![ChatMessage::user("retry the turn")];
        let assistant_round = ChatMessage::assistant_tool_calls_with_provider_state(
            Some("working"),
            Some("opaque reasoning"),
            vec![
                ProviderToolCall {
                    id: "call_1".to_owned(),
                    name: "read_file".to_owned(),
                    arguments: "{\"path\":\"/tmp/a\"}".to_owned(),
                },
                ProviderToolCall {
                    id: "call_2".to_owned(),
                    name: "read_file".to_owned(),
                    arguments: "{\"path\":\"/tmp/b\"}".to_owned(),
                },
            ],
            Some(pioneer_provider::ProviderReplayState::new(
                "test",
                serde_json::json!({"signature": "SIGNED_SENTINEL"}),
            )),
        );

        append_recovered_provider_history(
            &mut messages,
            vec![
                RetainedProviderHistoryMessage {
                    pending_approval: None,
                    sequence: 3,
                    message: ChatMessage::tool_result("call_2", "read_file", "SECOND_SENTINEL"),
                },
                RetainedProviderHistoryMessage {
                    pending_approval: None,
                    sequence: 1,
                    message: assistant_round.clone(),
                },
                RetainedProviderHistoryMessage {
                    pending_approval: None,
                    sequence: 2,
                    message: ChatMessage::tool_result("call_1", "read_file", "FIRST_SENTINEL"),
                },
            ],
        );

        assert_eq!(messages.len(), 4);
        assert_eq!(messages[1], assistant_round);
        assert_eq!(messages[2].tool_call_id.as_deref(), Some("call_1"));
        assert!(messages[2].content.contains("FIRST_SENTINEL"));
        assert_eq!(messages[3].tool_call_id.as_deref(), Some("call_2"));
        assert!(messages[3].content.contains("SECOND_SENTINEL"));
    }

    #[test]
    fn agent_policy_prunes_old_tool_media_before_pinned_files_when_budget_exceeded() {
        let mut messages = vec![
            ChatMessage {
                application_context: None,
                provenance: None,
                role: pioneer_provider::Role::User,
                content: "Keep this PDF pinned".to_owned(),
                reasoning_content: None,
                content_parts: vec![file_part("/tmp/pinned.pdf", Some(400))],
                tool_call_id: None,
                name: None,
                tool_calls: None,
                provider_replay_state: None,
            },
            tool_image_message("call_1", "/tmp/capture1.png"),
            ChatMessage::assistant("observe again"),
            tool_image_message("call_2", "/tmp/capture2.png"),
            ChatMessage::assistant("observe current state"),
            tool_image_message("call_3", "/tmp/capture3.png"),
            tool_image_message("call_4", "/tmp/parallel-capture.png"),
        ];

        retain_agent_attachment_messages_with_budget(&mut messages, 700_000);

        assert_eq!(messages[0].content_parts.len(), 1);
        assert!(messages[1].content_parts.is_empty());
        assert!(messages[3].content_parts.is_empty());
        assert_eq!(messages[5].content_parts.len(), 1);
        assert_eq!(messages[6].content_parts.len(), 1);
    }

    #[test]
    fn ask_strips_only_recorded_agent_context() {
        let quoted = "<pioneer_turn_context>\nquoted\n</pioneer_turn_context>\n\nkeep";
        let mut old = ChatMessage::user(quoted);
        super::prepend_turn_context(&mut old, "Cwd: /private");
        old.application_context =
            Some(serde_json::json!({"kind":"turn_input","context":"Cwd: /private"}));
        let mut messages = vec![old, ChatMessage::user(quoted)];
        super::prepare_ask_messages(&mut messages);
        assert!(messages.iter().all(|message| message.content == quoted));
        assert!(super::ask_prompt().full_system_text.contains("Ask mode"));
    }

    #[test]
    fn chat_policy_keeps_all_user_attachments_but_no_tool_media() {
        let mut messages = vec![
            ChatMessage {
                application_context: None,
                provenance: None,
                role: pioneer_provider::Role::User,
                content: "old file".to_owned(),
                reasoning_content: None,
                content_parts: vec![file_part("/tmp/old.pdf", Some(1024))],
                tool_call_id: None,
                name: None,
                tool_calls: None,
                provider_replay_state: None,
            },
            ChatMessage {
                application_context: None,
                provenance: None,
                role: pioneer_provider::Role::Tool,
                content: "tool-1".to_owned(),
                reasoning_content: None,
                content_parts: vec![image_part("/tmp/snapshot.png", Some(1024))],
                tool_call_id: Some("call_1".to_owned()),
                name: Some("computer_use".to_owned()),
                tool_calls: None,
                provider_replay_state: None,
            },
            ChatMessage {
                application_context: None,
                provenance: None,
                role: pioneer_provider::Role::User,
                content: "new file".to_owned(),
                reasoning_content: None,
                content_parts: vec![file_part("/tmp/new.pdf", Some(1024))],
                tool_call_id: None,
                name: None,
                tool_calls: None,
                provider_replay_state: None,
            },
        ];

        retain_chat_mode_attachment_messages(&mut messages);

        assert_eq!(messages[0].content_parts.len(), 1);
        assert!(messages[1].content_parts.is_empty());
        assert_eq!(messages[2].content_parts.len(), 1);
    }

    #[test]
    fn chat_policy_no_attachment_messages_keeps_payload_untouched() {
        let mut messages = vec![
            ChatMessage::user("u"),
            ChatMessage::assistant("a"),
            ChatMessage::tool("t"),
        ];

        retain_chat_mode_attachment_messages(&mut messages);

        assert_eq!(messages.len(), 3);
        assert!(
            messages
                .iter()
                .all(|message| message.content_parts.is_empty())
        );
    }

    #[test]
    fn build_user_message_adds_content_parts_for_current_input_attachments() {
        let input = vec![
            UserInput::Text {
                text: "describe screenshot".to_owned(),
                text_elements: Vec::new(),
            },
            UserInput::Image {
                url: "https://example.com/ui.png?cache=1".to_owned(),
            },
            UserInput::LocalImage {
                path: "/tmp/local-shot.jpg".to_owned(),
            },
            UserInput::File {
                url: "https://example.com/doc.pdf".to_owned(),
            },
            UserInput::LocalFile {
                path: "/tmp/report.json".to_owned(),
            },
            UserInput::Audio {
                url: "https://example.com/voice.mp3".to_owned(),
            },
            UserInput::LocalAudio {
                path: "/tmp/voice.wav".to_owned(),
            },
            UserInput::Video {
                url: "https://example.com/demo.mp4".to_owned(),
            },
            UserInput::LocalVideo {
                path: "/tmp/demo.mov".to_owned(),
            },
        ];

        let message = build_user_message(input.as_slice(), &[]);

        assert_eq!(message.role, Role::User);
        assert_eq!(message.content, "describe screenshot");
        assert_eq!(message.content_parts.len(), 8);

        match &message.content_parts[0] {
            MessageContentPart::Image { image } => {
                assert_eq!(image.mime_type, "image/png");
                assert_eq!(
                    image.source,
                    AttachmentDataSource::Url {
                        url: "https://example.com/ui.png?cache=1".to_owned(),
                    }
                );
            }
            _ => panic!("expected url image content part"),
        }

        match &message.content_parts[1] {
            MessageContentPart::Image { image } => {
                assert_eq!(image.mime_type, "image/jpeg");
                assert_eq!(
                    image.source,
                    AttachmentDataSource::Path {
                        path: "/tmp/local-shot.jpg".to_owned(),
                    }
                );
            }
            _ => panic!("expected local image content part"),
        }

        match &message.content_parts[2] {
            MessageContentPart::File { file } => {
                assert_eq!(file.mime_type, "application/pdf");
                assert_eq!(
                    file.source,
                    AttachmentDataSource::Url {
                        url: "https://example.com/doc.pdf".to_owned(),
                    }
                );
            }
            _ => panic!("expected url file content part"),
        }

        match &message.content_parts[3] {
            MessageContentPart::File { file } => {
                assert_eq!(file.mime_type, "application/json");
                assert_eq!(
                    file.source,
                    AttachmentDataSource::Path {
                        path: "/tmp/report.json".to_owned(),
                    }
                );
            }
            _ => panic!("expected local file content part"),
        }

        match &message.content_parts[4] {
            MessageContentPart::Audio { audio } => {
                assert_eq!(audio.mime_type, "audio/mpeg");
                assert_eq!(
                    audio.source,
                    AttachmentDataSource::Url {
                        url: "https://example.com/voice.mp3".to_owned(),
                    }
                );
            }
            _ => panic!("expected url audio content part"),
        }

        match &message.content_parts[5] {
            MessageContentPart::Audio { audio } => {
                assert_eq!(audio.mime_type, "audio/wav");
                assert_eq!(
                    audio.source,
                    AttachmentDataSource::Path {
                        path: "/tmp/voice.wav".to_owned(),
                    }
                );
            }
            _ => panic!("expected local audio content part"),
        }

        match &message.content_parts[6] {
            MessageContentPart::Video { video } => {
                assert_eq!(video.mime_type, "video/mp4");
                assert_eq!(
                    video.source,
                    AttachmentDataSource::Url {
                        url: "https://example.com/demo.mp4".to_owned(),
                    }
                );
            }
            _ => panic!("expected url video content part"),
        }

        match &message.content_parts[7] {
            MessageContentPart::Video { video } => {
                assert_eq!(video.mime_type, "video/quicktime");
                assert_eq!(
                    video.source,
                    AttachmentDataSource::Path {
                        path: "/tmp/demo.mov".to_owned(),
                    }
                );
            }
            _ => panic!("expected local video content part"),
        }
    }

    #[test]
    fn build_user_message_adds_resolved_artifact_attachment() {
        let input = vec![
            UserInput::Text {
                text: "summarize".to_owned(),
                text_elements: Vec::new(),
            },
            UserInput::Artifact {
                artifact_id: "art_1".to_owned(),
                version_id: Some("av_1".to_owned()),
            },
        ];
        let resolved = vec![ResolvedArtifactInput {
            artifact_id: "art_1".to_owned(),
            version_id: Some("av_1".to_owned()),
            content_type: InputContentType::File,
            attachment: MessageAttachment {
                mime_type: "text/plain".to_owned(),
                name: Some("report.txt".to_owned()),
                size_bytes: Some(13),
                sha256: Some("a".repeat(64)),
                source: AttachmentDataSource::Path {
                    path: "/tmp/materialized/report.txt".to_owned(),
                },
                artifact: None,
            },
        }];

        let message = build_user_message(input.as_slice(), resolved.as_slice());

        assert_eq!(message.content, "summarize");
        assert_eq!(message.content_parts.len(), 1);
        match &message.content_parts[0] {
            MessageContentPart::File { file } => {
                assert_eq!(file.name.as_deref(), Some("report.txt"));
                assert_eq!(file.size_bytes, Some(13));
                assert!(matches!(file.source, AttachmentDataSource::Path { .. }));
            }
            other => panic!("expected file artifact part, got {other:?}"),
        }
    }

    #[test]
    fn build_user_message_text_only_remains_plain_user_message() {
        let input = vec![
            UserInput::Text {
                text: "first".to_owned(),
                text_elements: Vec::new(),
            },
            UserInput::Text {
                text: "second".to_owned(),
                text_elements: Vec::new(),
            },
        ];

        let message = build_user_message(input.as_slice(), &[]);

        assert_eq!(message.content, "first\nsecond");
        assert!(message.content_parts.is_empty());
    }

    #[test]
    fn excluded_skills_preserve_exact_identity_and_rejection_reason() {
        for (excluded_reason, expected) in [
            (
                SkillExcludedReason::DisabledByPolicy,
                TurnCapabilityRejectedReason::DisabledByPolicy,
            ),
            (
                SkillExcludedReason::SecurityBlocked,
                TurnCapabilityRejectedReason::SecurityBlocked,
            ),
        ] {
            let explicit_ref = explicit_skill_ref("docs", "docs");
            let resolution = turn_skill_resolution(
                Vec::new(),
                vec![ExcludedSkill {
                    skill_id: test_skill_id("docs"),
                    owner: Some("workspace".to_owned()),
                    slug: "workspace/docs".to_owned(),
                    source_kind: "user".to_owned(),
                    reason: excluded_reason,
                    dependency_diagnostics: Vec::new(),
                    security_findings: Vec::new(),
                }],
            );
            let summary = resolve_skill_capability_summary(&[explicit_ref], &resolution);
            assert!(summary.accepted.is_empty());
            assert_eq!(summary.rejected.len(), 1);
            assert_eq!(
                summary.rejected[0].id,
                format!("skill:{}", test_skill_id("docs"))
            );
            assert_eq!(summary.rejected[0].reason, expected);
        }
    }
}

#[cfg(test)]
mod compaction_result_budget_tests {
    use super::*;
    #[test]
    fn thread_pages_keep_their_content_and_cursor_in_native_replay() {
        let text = serde_json::json!({"events":[{"text":"漢字 🌍 \"\\\n".repeat(30_000)}],"nextCursor":"sealed-continuation","eof":false}).to_string();
        let mut source = ChatMessage::tool(text.clone());
        source.name = Some("threads_history_read".into());
        let page = bounded_tool_result_message(&source, "saved-source").unwrap();
        assert_eq!(page.content, text);
        let restored =
            bounded_tool_result_message_with_budget(&source, "saved-source", 4096).unwrap();
        assert_eq!(restored.content, text);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&restored.content).unwrap()["nextCursor"],
            "sealed-continuation"
        );
    }

    #[test]
    fn inline_binary_result_uses_a_reference_to_the_retained_part() {
        let mut source = ChatMessage::tool("binary result");
        let mut attachment = pioneer_provider::MessageAttachment::from_path("fixture", "image/png");
        attachment.source = pioneer_provider::AttachmentDataSource::Bytes {
            base64_data: "A".repeat(300_000),
        };
        source
            .content_parts
            .push(pioneer_provider::MessageContentPart::image(attachment));
        let bounded = bounded_tool_result_message(&source, "fixture-source").unwrap();
        assert!(bounded.content_parts.is_empty());
        assert!(
            bounded.content.contains("fixture-source") && bounded.content.contains("content_part")
        );
        assert!(bounded.content.len() < 1000);
        assert_eq!(source.content_parts.len(), 1);
    }
    #[test]
    fn result_budget_rejects_oversized_non_text_framing_without_looping() {
        let mut source = ChatMessage::tool("");
        source
            .content_parts
            .push(pioneer_provider::MessageContentPart::file(
                pioneer_provider::MessageAttachment::from_path(
                    "x".repeat(70_000),
                    "application/octet-stream",
                ),
            ));
        assert!(bounded_tool_result_message(&source, "fixture-ref").is_err());
    }
    #[test]
    fn result_budget_counts_serialized_framing_and_all_text_parts() {
        let mut source = ChatMessage::tool("\"\\\n".repeat(30_000));
        source.name = Some("fixture".into());
        source
            .content_parts
            .push(pioneer_provider::MessageContentPart::text(
                "🌍漢字".repeat(30_000),
            ));
        let page = bounded_tool_result_message(&source, "fixture-ref").unwrap();
        let wire = serde_json::to_string(&page).unwrap();
        assert!(wire.len() <= pioneer_compaction::RESULT_BYTES);
        assert!(pioneer_compaction::text_tokens(&wire) <= pioneer_compaction::RESULT_TOKENS);
        assert!(page.content_parts.is_empty());
        assert!(page.content.contains("fixture-ref"));
        assert!(source.content_parts.len() == 1);
    }
}
