use super::{
    ActiveTurnRequest, AgentCommand, AgentEventHub, AgentMcpToolProvider, AgentStartError,
    AgentThreadControlPlane, ExecutionCheckpointContext, NativeRuntimeDependencies,
    NativeTurnRuntimeSnapshot, TaskToolProvider, ToolLoopConfig, TurnExecutionControl,
    TurnExecutionUsageCounters, TurnFinalizationProvider, TurnTaskCompletion, TurnTaskFailure,
    TurnTaskSuccess, TurnToolProvider,
};
use crate::chat;
use crate::compaction::controller::{NativeContext, NativeContextSession};
use crate::execution::{OperationContext, TurnExecutor};
use crate::hooks::{
    AgentToolBundleArtifactStore, AgentTurnHookContext, AgentTurnPostTurnHookDispatch,
    AgentTurnPostTurnSummary, EffectiveTurnPolicySet, EffectiveTurnPromptContextSet,
};
use futures_util::FutureExt;
use pioneer_hooks::{HookRuntime, TurnPostTurnStatus};
use pioneer_observability::work::{Boundary, ExecutorRole, Outcome, WorkCarrier, WorkKind};
use pioneer_protocol::{
    AgentDurableEvent, ExecutionWindowStatus, NativeTerminalEffectGate, NativeTerminalEffectKind,
    NativeTerminalEffectPayload, NativeTerminalEffectPreparation, NativeTerminalEffectSpec,
    RecoveryAttemptContext, ThreadMode, TurnCapability, TurnExecutionSecuritySnapshot,
    TurnExecutionWindowBlockedNotification, TurnExecutionWindowContinuedNotification,
    TurnPermissionProfileSnapshot, UserInput,
};
use pioneer_provider::{ChatMessage, ProviderRegistry};
use pioneer_tools::{ExecutionWindowAdmissionDecision, decide_execution_window_admission};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::time::{Duration, sleep, timeout};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, warn};

// Tool dispatch uses a one-second cleanup grace.  The parent Turn must wait
// longer than that before resorting to a hard abort, otherwise dropping the
// tool future can detach external work before its process-group cleanup runs.
const TURN_CANCEL_GRACE_MS: u64 = 2_000;

type TurnFlowFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExecutionWindowTotalBudgetBlockKind {
    MaxWindows,
    MaxToolCalls,
    MaxWallClockMs,
    MaxProviderTokens,
    MaxConsecutiveNoProgressWindows,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ExecutionWindowTotalBudgetBlock {
    kind: ExecutionWindowTotalBudgetBlockKind,
    total_windows: u32,
    total_tool_calls: u32,
    reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ExecutionWindowTotalBudgetDecision {
    Continue { next_window_index: u32 },
    Block(ExecutionWindowTotalBudgetBlock),
}

fn decide_execution_window_total_budget(
    usage: &TurnExecutionUsageCounters,
    total_budget: &pioneer_tools::ExecutionWindowTotalBudgetConfig,
) -> ExecutionWindowTotalBudgetDecision {
    let next_window_index = match decide_execution_window_admission(
        Some(usage.total_windows.max(1)),
        total_budget.max_windows_per_turn,
    ) {
        ExecutionWindowAdmissionDecision::Open { window_index } => window_index,
        ExecutionWindowAdmissionDecision::Block {
            total_windows,
            max_windows_per_turn,
        } => {
            return ExecutionWindowTotalBudgetDecision::Block(ExecutionWindowTotalBudgetBlock {
                kind: ExecutionWindowTotalBudgetBlockKind::MaxWindows,
                total_windows,
                total_tool_calls: saturating_u32_from_u64(usage.total_tool_calls),
                reason: format!(
                    "max execution windows per turn reached: limit={}, observed={total_windows}",
                    max_windows_per_turn
                ),
            });
        }
    };

    if let Some(max_tool_calls) = total_budget.max_tool_calls_per_turn.map(u64::from)
        && usage.total_tool_calls >= max_tool_calls
    {
        return ExecutionWindowTotalBudgetDecision::Block(ExecutionWindowTotalBudgetBlock {
            kind: ExecutionWindowTotalBudgetBlockKind::MaxToolCalls,
            total_windows: usage.total_windows,
            total_tool_calls: saturating_u32_from_u64(usage.total_tool_calls),
            reason: format!(
                "max_total_tool_calls_per_turn reached: limit={max_tool_calls}, observed={}",
                usage.total_tool_calls
            ),
        });
    }

    if let Some(max_wall_clock_ms) = total_budget.max_wall_clock_ms_per_turn
        && usage.total_wall_clock_ms >= max_wall_clock_ms
    {
        return ExecutionWindowTotalBudgetDecision::Block(ExecutionWindowTotalBudgetBlock {
            kind: ExecutionWindowTotalBudgetBlockKind::MaxWallClockMs,
            total_windows: usage.total_windows,
            total_tool_calls: saturating_u32_from_u64(usage.total_tool_calls),
            reason: format!(
                "max_total_wall_clock_ms_per_turn reached: limit={max_wall_clock_ms}, observed={}",
                usage.total_wall_clock_ms
            ),
        });
    }

    if let Some(max_provider_tokens) = total_budget.max_provider_tokens_per_turn
        && !usage.provider_token_usage_unknown
        && usage.total_provider_tokens >= max_provider_tokens
    {
        return ExecutionWindowTotalBudgetDecision::Block(ExecutionWindowTotalBudgetBlock {
            kind: ExecutionWindowTotalBudgetBlockKind::MaxProviderTokens,
            total_windows: usage.total_windows,
            total_tool_calls: saturating_u32_from_u64(usage.total_tool_calls),
            reason: format!(
                "max_total_provider_tokens_per_turn reached: limit={max_provider_tokens}, observed={}",
                usage.total_provider_tokens
            ),
        });
    }

    let max_consecutive_no_progress_windows =
        total_budget.max_consecutive_no_progress_windows.max(1);
    if usage.consecutive_no_progress_windows >= max_consecutive_no_progress_windows {
        return ExecutionWindowTotalBudgetDecision::Block(ExecutionWindowTotalBudgetBlock {
            kind: ExecutionWindowTotalBudgetBlockKind::MaxConsecutiveNoProgressWindows,
            total_windows: usage.total_windows,
            total_tool_calls: saturating_u32_from_u64(usage.total_tool_calls),
            reason: format!(
                "max_consecutive_no_progress_windows reached: limit={max_consecutive_no_progress_windows}, observed={}",
                usage.consecutive_no_progress_windows
            ),
        });
    }

    ExecutionWindowTotalBudgetDecision::Continue { next_window_index }
}

fn total_budget_block_exhaustion_reason(
    kind: ExecutionWindowTotalBudgetBlockKind,
    fallback: pioneer_protocol::ExecutionWindowExhaustionReason,
) -> pioneer_protocol::ExecutionWindowExhaustionReason {
    match kind {
        ExecutionWindowTotalBudgetBlockKind::MaxWindows => fallback,
        ExecutionWindowTotalBudgetBlockKind::MaxToolCalls => {
            pioneer_protocol::ExecutionWindowExhaustionReason::MaxToolCallsPerWindow
        }
        ExecutionWindowTotalBudgetBlockKind::MaxWallClockMs => {
            pioneer_protocol::ExecutionWindowExhaustionReason::MaxWallClockMsPerWindow
        }
        ExecutionWindowTotalBudgetBlockKind::MaxProviderTokens => {
            pioneer_protocol::ExecutionWindowExhaustionReason::MaxProviderTokensPerWindow
        }
        ExecutionWindowTotalBudgetBlockKind::MaxConsecutiveNoProgressWindows => fallback,
    }
}

fn saturating_u32_from_u64(value: u64) -> u32 {
    u32::try_from(value).unwrap_or(u32::MAX)
}

fn recovery_execution_window_admission_error(
    turn_request: &ActiveTurnRequest,
    tool_loop_config: &ToolLoopConfig,
) -> Option<super::AgentControlError> {
    turn_request.execution_checkpoint_context.as_ref()?;
    match decide_execution_window_total_budget(
        &turn_request.execution_usage,
        &tool_loop_config.execution_windows.total.normalized(),
    ) {
        ExecutionWindowTotalBudgetDecision::Continue { .. } => None,
        ExecutionWindowTotalBudgetDecision::Block(block) => Some(
            super::AgentControlError::ExecutionWindowContinuationBlocked {
                stop_reason: (block.kind
                    == ExecutionWindowTotalBudgetBlockKind::MaxConsecutiveNoProgressWindows)
                    .then_some(pioneer_protocol::RecoveryStopReason::NoProgress),
                reason: block.reason,
            },
        ),
    }
}

// Agent turn execution composes prompt, hook, provider, and tool-loop futures; keep it off worker stacks.
fn turn_flow_future<'a, F, T>(future: F) -> TurnFlowFuture<'a, T>
where
    F: Future<Output = T> + Send + 'a,
{
    Box::pin(future)
}

// One logical guard shared only by its actor and current execution window.
// This is not another registry: finish takes the existing WorkGuard once.
// The per-owner mutex is used on terminal/drop only, never per poll or IO.
#[derive(Clone, Default)]
struct TurnWorkOwner(Option<Arc<std::sync::Mutex<TurnWorkState>>>);
struct TurnWorkState {
    live: Option<pioneer_observability::live::WorkGuard>,
    work: WorkCarrier,
}
impl TurnWorkOwner {
    fn new(work: &WorkCarrier) -> Self {
        Self(work.context().map(|context| {
            Arc::new(std::sync::Mutex::new(TurnWorkState {
                live: Some(pioneer_observability::live::WorkGuard::start(
                    Some(context),
                    false,
                )),
                work: work.clone(),
            }))
        }))
    }
    fn carrier(&self) -> WorkCarrier {
        self.0.as_ref().map_or_else(WorkCarrier::default, |owner| {
            let state = owner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.live.is_some() {
                state.work.clone()
            } else {
                WorkCarrier::default()
            }
        })
    }
    fn cancelled(&self) {
        // Actual window Drop is sticky, while the actor still owns cleanup.
        // The bounded memory-only update creates no entry and performs no IO.
        if let Some(owner) = self.0.as_ref() {
            let state = owner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(live) = state.live.as_ref() {
                live.cancel_on_finish();
            }
        }
    }
    fn finish(&self, outcome: Outcome) {
        let Some(owner) = self.0.as_ref() else {
            return;
        };
        let (live, work) = {
            let mut state = owner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (state.live.take(), std::mem::take(&mut state.work))
        };
        // Release inherited DB/causal metadata and the owner mutex before
        // touching the shared live store. All finish paths are idempotent.
        drop(work);
        if let Some(mut live) = live {
            live.finish(outcome);
        }
    }
}
impl Drop for TurnWorkOwner {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.finish(Outcome::Panicked);
        }
    }
}
struct TurnTaskObservation {
    owner: TurnWorkOwner,
    returned: bool,
}
impl Drop for TurnTaskObservation {
    fn drop(&mut self) {
        if !self.returned {
            if std::thread::panicking() {
                self.owner.finish(Outcome::Panicked);
            } else {
                self.owner.cancelled();
            }
        }
    }
}

fn resolve_turn_executor(
    registry: &ProviderRegistry,
    dependencies: &NativeRuntimeDependencies,
    workspace: &str,
    thread: &str,
    request: &ActiveTurnRequest,
) -> anyhow::Result<TurnExecutor> {
    if request.mode.is_media() {
        anyhow::ensure!(
            request
                .execution_security_snapshot
                .as_ref()
                .is_some_and(|snapshot| snapshot.backend.execution_backend
                    == pioneer_protocol::TurnSecurityExecutionBackendKind::Native
                    && snapshot.backend.provider.as_deref()
                        == Some(request.provider_name.as_str())
                    && snapshot.permission_profile.denies_all_actions())
                && request.permission_profile.denies_all_actions()
                && !request.provider_name.starts_with("cli_runtime:")
                && request.input.iter().all(|input| matches!(
                    input,
                    pioneer_protocol::UserInput::Text { .. }
                        | pioneer_protocol::UserInput::SpeechVoice { .. }
                        | pioneer_protocol::UserInput::Artifact {
                            version_id: Some(_),
                            ..
                        }
                ))
                && request.capabilities.is_empty(),
            "Media generation requires a tool-free API turn"
        );
        let provider = registry.get_or_create_for_workspace(workspace, &request.provider_name)?;
        let outputs = dependencies
            .output_store
            .get()
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("Turn output storage is unavailable"))?;
        return Ok(TurnExecutor::Media { provider, outputs });
    }
    if request.mode == ThreadMode::Chat {
        let security = request
            .execution_security_snapshot
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Ask requires a security snapshot"))?;
        if security.backend.execution_backend
            != pioneer_protocol::TurnSecurityExecutionBackendKind::Native
        {
            anyhow::ensure!(
                security.permission_profile.denies_all_actions()
                    && request.permission_profile.denies_all_actions(),
                "Ask requires a no-action policy"
            );
            let factory = dependencies
                .ask_cli
                .get()
                .ok_or_else(|| anyhow::anyhow!("Isolated Ask CLI service is unavailable"))?;
            return factory(
                Some((thread, &request.turn_id)),
                workspace,
                &request.provider_name,
                &security.backend,
            )
            .map(TurnExecutor::Text);
        }
        anyhow::ensure!(
            !request.provider_name.starts_with("cli_runtime:"),
            "Ask requires an explicit CLI runtime"
        );
    }
    registry
        .get_or_create_for_workspace(workspace, &request.provider_name)
        .map(TurnExecutor::Text)
}

pub(super) async fn run_agent_loop(
    thread_id: String,
    workspace_id: String,
    provider_registry: Arc<ProviderRegistry>,
    runtime_dependencies: Arc<NativeRuntimeDependencies>,
    command_tx: mpsc::Sender<AgentCommand>,
    mut command_rx: mpsc::Receiver<AgentCommand>,
    event_hub: Arc<AgentEventHub>,
    control_plane: AgentThreadControlPlane,
) {
    let _control_plane_guard = AgentLoopControlPlaneGuard(control_plane.clone());
    let mut active_turn_id: Option<String> = None;
    // The actor is the owner of the active turn. If the actor exits
    // unexpectedly, dropping a bare JoinHandle would detach provider/tool
    // work and leave it without a consumer for its terminal command.
    let mut active_turn_task: Option<ActiveTurnTask> = None;
    let mut context_fence: Option<OwnedContextFence> = None;
    let mut active_turn_control: Option<TurnExecutionControl> = None;
    let mut active_turn_request: Option<ActiveTurnRequest> = None;
    let mut last_turn_request: Option<ActiveTurnRequest> = None;
    let mut active_runtime_snapshot: Option<NativeTurnRuntimeSnapshot> = None;
    let mut last_runtime_snapshot: Option<NativeTurnRuntimeSnapshot> = None;
    let mut active_turn_run_id: Option<u64> = None;
    let mut active_recovery: Option<RecoveryAttemptContext> = None;
    let mut last_turn_observation: Option<(String, super::ExecutionTurnObservation)> = None;
    let mut next_turn_run_id: u64 = 1;
    // One logical turn entry spans execution windows AND the actor's durable
    // terminal handling. Per-poll execution scopes lease that same token.
    let mut active_turn_live: Option<TurnWorkOwner> = None;

    macro_rules! handle_loop_commit {
        ($outcome:expr) => {
            let outcome = $outcome;
            let outcome = if outcome == LoopDurableCommitOutcome::CooperativeCancellation
                && active_turn_id.as_deref().is_some_and(|turn_id|
                    active_turn_control.as_ref().is_some_and(|control| control.has_durable_cancellation(turn_id))) {
                LoopDurableCommitOutcome::SupersededByDurableInterruption
            } else { outcome };
            match outcome {
                LoopDurableCommitOutcome::Committed => {}
                LoopDurableCommitOutcome::SupersededByDurableInterruption => {
                    if let Some(control) = active_turn_control.as_ref() { control.cancel_all_attempts(); }
                    if let Some(task) = active_turn_task.take() {
                        wait_for_turn_task_shutdown(task.into_join_handle()).await;
                    }
                    if let Some(turn_id) = active_turn_id.clone() {
                        record_turn_observation!(turn_id, super::ExecutionTurnObservation {
                            status: super::ExecutionTurnStatus::Interrupted,
                            message: None,
                        });
                    }
                    clear_active_turn_control!();
                    active_turn_request = None;
                    active_recovery = None;
                    last_turn_request = None;
                    last_runtime_snapshot = None;
                    continue;
                }
                LoopDurableCommitOutcome::CooperativeCancellation => {
                    if let Some(live) = active_turn_live.take() { live.finish(Outcome::Cancelled); }
                    // Cooperative process control alone is not a durable result.
                    debug!(thread_id = %thread_id, "stopping agent loop after cooperative commit cancellation");
                    return;
                }
                LoopDurableCommitOutcome::PermanentRejection { .. } => {
                    if let Some(live) = active_turn_live.take() { live.finish(Outcome::Failed); }
                    // The publisher emitted the one ERROR for this refusal.
                    debug!(thread_id = %thread_id, "stopping agent loop after permanent durable event rejection");
                    return;
                }
            }
        };
    }

    macro_rules! turn_work {
        () => {
            active_turn_live
                .as_ref()
                .map_or_else(WorkCarrier::default, TurnWorkOwner::carrier)
        };
    }
    macro_rules! commit_or_stop {
        ($event:expr $(,)?) => {
            handle_loop_commit!(
                turn_work!()
                    .scope(publish_loop_durable_event(
                        event_hub.as_ref(),
                        $event,
                        active_turn_control
                            .as_ref()
                            .map(TurnExecutionControl::cancellation_token)
                    ))
                    .await
            );
        };
    }

    // Cooperative cancellation must not cancel a terminal commit.
    macro_rules! commit_terminal_or_stop {
        ($event:expr $(,)?) => {
            handle_loop_commit!(
                turn_work!()
                    .scope(publish_loop_durable_event(event_hub.as_ref(), $event, None))
                    .await
            );
        };
    }

    macro_rules! prepare_terminal_effects_or_stop {
        ($turn_id:expr, $run_id:expr, $snapshot:expr, $dispatch:expr, $cleanup:expr $(,)?) => {{
            let Some(snapshot) = $snapshot else {
                error!(
                    thread_id = %thread_id,
                    turn_id = %$turn_id,
                    "terminal transition lost its immutable runtime snapshot"
                );
                if let Some(live) = active_turn_live.take() { live.finish(Outcome::Failed); }
                return;
            };
            let preparation = turn_work!().run(|| terminal_effect_preparation(
                workspace_id.as_str(),
                thread_id.as_str(),
                $turn_id.as_str(),
                $run_id,
                snapshot,
                $dispatch,
                $cleanup,
            ));
            commit_terminal_or_stop!(AgentDurableEvent::NativeTerminalEffectsPrepared {
                preparation,
            });
        }};
    }

    macro_rules! clear_active_turn_control {
        () => {{
            if let Some(control) = active_turn_control.as_ref() {
                let _ = control.completion.finish(false).await;
            }
            if let (Some(turn_id), Some(run_id)) = (active_turn_id.as_deref(), active_turn_run_id) {
                control_plane.clear(turn_id, run_id);
            }
            // ProviderFailure has no local observation; all other normal
            // terminals finish explicitly in record_turn_observation below.
            if let Some(live) = active_turn_live.take() {
                live.finish(Outcome::Failed);
            }
            active_turn_id = None;
            active_turn_run_id = None;
            active_turn_control = None;
            active_runtime_snapshot = None;
        }};
    }

    macro_rules! record_turn_observation {
        ($turn_id:expr, $observation:expr $(,)?) => {{
            let observation = $observation;
            let outcome = match observation.status {
                super::ExecutionTurnStatus::InProgress => None,
                super::ExecutionTurnStatus::Completed => Some(Outcome::Completed),
                super::ExecutionTurnStatus::Interrupted => Some(Outcome::Cancelled),
                super::ExecutionTurnStatus::Blocked | super::ExecutionTurnStatus::Failed => {
                    Some(Outcome::Failed)
                }
            };
            if let Some(outcome) = outcome {
                if let Some(live) = active_turn_live.take() {
                    live.finish(outcome);
                }
            }
            if let Some(run_id) = active_turn_run_id {
                control_plane.set_observation($turn_id.as_str(), run_id, observation.clone());
            }
            last_turn_observation = Some(($turn_id.clone(), observation));
        }};
    }

    while let Some(command) = command_rx.recv().await {
        let command = match command {
            AgentCommand::CancelTurn {
                expected_run_id: Some(expected),
                ack,
                ..
            } if active_turn_run_id != Some(expected) => {
                let _ = ack.send(Err(super::AgentControlError::TurnMismatch));
                continue;
            }
            command => command,
        };
        // Start/recovery may ACK before replacement publication, and finish
        // may continue a drained root into a new execution window. Keep this
        // actor seam visible to stop snapshots through all intervening awaits.
        let _publication = matches!(
            &command,
            AgentCommand::StartTurn { .. }
                | AgentCommand::StartRecoveryAttempt { .. }
                | AgentCommand::StartRestoredRecoveryTurn { .. }
                | AgentCommand::TurnTaskFinished { .. }
        )
        .then(|| control_plane.publication_transition());
        // Retain the completed turn's Stop fence without owning background
        // preparation. Durable registration already happened before provider
        // execution and the Gateway worker owns all later work.
        let stop_check = matches!(
            &command,
            AgentCommand::StartTurn { .. }
                | AgentCommand::StartRecoveryAttempt { .. }
                | AgentCommand::StartRestoredRecoveryTurn { .. }
                | AgentCommand::Shutdown
        ) || matches!(&command, AgentCommand::CancelTurn { turn_id, captured_run, .. }
                if (captured_run.is_none() || *captured_run == active_turn_run_id) && context_fence.as_ref().is_some_and(|check| check.session.context.turn_id == *turn_id));
        let cancelled_context_check = matches!(&command, AgentCommand::CancelTurn { turn_id, captured_run, .. }
            if (captured_run.is_none() || *captured_run == active_turn_run_id) && context_fence.as_ref().is_some_and(|check| check.session.context.turn_id == *turn_id));
        let context_stop_error = if stop_check && let Some(check) = context_fence.take() {
            check
                .stop(!matches!(&command, AgentCommand::Shutdown))
                .await
                .err()
                .map(|error| error.to_string())
        } else {
            None
        };
        if context_stop_error.is_some() {
            tracing::warn!("context Stop fence could not be persisted");
        }
        match command {
            AgentCommand::StartTurn {
                work,
                turn_id,
                mode,
                hook_runtime_context,
                model,
                provider_name,
                reasoning,
                workspace_skill_policies,
                skill_catalog,
                agent_skill_overlay,
                input,
                capabilities,
                resolved_artifacts,
                runtime_environment,
                history,
                retained_provider_history,
                execution_checkpoint_context,
                permission_profile,
                execution_security_snapshot,
                ack,
            } => {
                if let Some(outcome) = ack.completed() {
                    let _ = ack.send(outcome);
                    continue;
                }
                if active_turn_id.is_some() {
                    let _ = ack.send(Err(AgentStartError::TurnAlreadyRunning));
                    continue;
                }

                let runtime_snapshot = runtime_dependencies.snapshot().await;

                let execution_window_index = execution_checkpoint_context
                    .as_ref()
                    .map(ExecutionCheckpointContext::next_window_index)
                    .unwrap_or(1);
                let execution_usage = execution_checkpoint_context
                    .as_ref()
                    .map(|context| super::TurnExecutionUsageCounters::from_snapshot(context.usage))
                    .unwrap_or_default();

                let turn_request = ActiveTurnRequest {
                    turn_id: turn_id.clone(),
                    execution_window_index,
                    mode,
                    hook_runtime_context,
                    model,
                    provider_name: provider_name.clone(),
                    reasoning,
                    workspace_skill_policies,
                    skill_catalog,
                    agent_skill_overlay,
                    input,
                    capabilities,
                    resolved_artifacts,
                    runtime_environment,
                    history,
                    retained_provider_history,
                    execution_checkpoint_context,
                    execution_usage,
                    execution_options: super::TurnExecutionOptions::default(),
                    permission_profile,
                    execution_security_snapshot,
                };

                let executor = match resolve_turn_executor(
                    &provider_registry,
                    &runtime_dependencies,
                    &workspace_id,
                    &thread_id,
                    &turn_request,
                ) {
                    Ok(p) => p,
                    Err(e) => {
                        let _ = ack.send(Err(AgentStartError::Internal(format!(
                            "failed to create provider `{provider_name}`: {e}"
                        ))));
                        continue;
                    }
                };

                // A direct start carrying an execution checkpoint is a native
                // recovery start (task recovery uses this path instead of the
                // explicit recovery command).  The durable state machine must
                // observe the continuation before the chat flow emits the
                // Started event for the next window; otherwise that Started
                // event is rejected because the checkpointed predecessor has
                // not been advanced yet and the provider loop waits forever
                // for a commit that can never become valid.
                if let Err(error) = publish_recovery_execution_window_continued(
                    event_hub.as_ref(),
                    workspace_id.as_str(),
                    thread_id.as_str(),
                    &turn_request,
                )
                .await
                {
                    let _ = ack.send(Err(AgentStartError::Internal(format!(
                        "failed to publish execution window continuation for direct start: {error}"
                    ))));
                    continue;
                }

                let run_id = next_turn_run_id;
                next_turn_run_id = next_turn_run_id.saturating_add(1);

                active_turn_id = Some(turn_id.clone());
                active_turn_request = Some(turn_request.clone());
                last_turn_request = Some(turn_request.clone());
                active_runtime_snapshot = Some(runtime_snapshot.clone());
                last_runtime_snapshot = Some(runtime_snapshot.clone());
                active_recovery = None;
                last_turn_observation = None;
                let task_recovery = None;

                let mut turn_control = TurnExecutionControl::new(command_tx.clone(), run_id);
                turn_control.initial_cancellation_registration =
                    turn_request.execution_window_index == 1;
                active_turn_control = Some(turn_control.clone());
                control_plane.activate(turn_id.clone(), run_id, turn_control.clone());

                active_turn_run_id = Some(run_id);

                let work = work.received(
                    Boundary::MessageFreshTask,
                    WorkKind::RpcTurn,
                    ExecutorRole::Gateway,
                );
                active_turn_live = Some(TurnWorkOwner::new(&work));
                active_turn_task = Some(ActiveTurnTask::new(spawn_turn_task(
                    work,
                    active_turn_live.clone().unwrap_or_default(),
                    command_tx.clone(),
                    event_hub.clone(),
                    thread_id.clone(),
                    workspace_id.clone(),
                    runtime_snapshot,
                    executor,
                    turn_request,
                    turn_control,
                    task_recovery,
                    run_id,
                )));

                let _ = ack.send(Ok(run_id));
            }
            AgentCommand::TurnTaskFinished {
                turn_id,
                run_id,
                completion,
                context_session,
            } => {
                if active_turn_id.as_deref() != Some(turn_id.as_str()) {
                    continue;
                }
                if active_turn_run_id != Some(run_id) {
                    continue;
                }

                let turn_request_snapshot = active_turn_request.clone();
                let runtime_snapshot = active_runtime_snapshot.clone();
                let recovery = active_recovery.clone();
                if let Some(task) = active_turn_task.take() {
                    let _ = task.into_join_handle().join().await;
                }
                if let Some(control) = active_turn_control.as_ref() {
                    let _ = control.completion.finish(false).await;
                }

                let TurnTaskCompletion {
                    result,
                    post_turn_dispatch,
                } = completion;

                match result {
                    Ok(TurnTaskSuccess::Completed) => {
                        prepare_terminal_effects_or_stop!(
                            turn_id,
                            run_id,
                            runtime_snapshot.as_ref(),
                            post_turn_dispatch,
                            None,
                        );
                        commit_terminal_or_stop!(AgentDurableEvent::TurnCompleted {
                            thread_id: thread_id.clone(),
                            turn_id: turn_id.clone(),
                            recovery: recovery.clone(),
                        },);
                        // Recovery success is a post-commit fact.  The provider
                        // response may already have arrived, but only this
                        // durable terminal event proves that the recovered Turn
                        // reached an observable terminal state.
                        if let Some(recovery) = recovery.clone() {
                            commit_terminal_or_stop!(AgentDurableEvent::RecoveryAttemptSucceeded {
                                thread_id: thread_id.clone(),
                                turn_id: turn_id.clone(),
                                recovery,
                            },);
                        }
                        record_turn_observation!(
                            turn_id,
                            super::ExecutionTurnObservation {
                                status: super::ExecutionTurnStatus::Completed,
                                message: None,
                            },
                        );
                        clear_active_turn_control!();
                        active_turn_request = None;
                        active_recovery = None;
                        if let Some(session) = context_session {
                            context_fence = Some(OwnedContextFence { session });
                        }
                    }
                    Ok(TurnTaskSuccess::NeedsContinuation(continuation)) => {
                        debug!(
                            turn_id = %turn_id,
                            reason = ?continuation.reason,
                            checkpoint_schema_version =
                                continuation.checkpoint_payload.schema_version,
                            "turn execution window needs continuation"
                        );
                        let Some(mut next_turn_request) = turn_request_snapshot.clone() else {
                            let blocked_reason =
                                "execution window continuation could not resume: active turn request missing"
                                    .to_owned();
                            commit_or_stop!(AgentDurableEvent::TurnExecutionWindowBlocked {
                                notification: TurnExecutionWindowBlockedNotification {
                                    workspace_id: workspace_id.clone(),
                                    thread_id: thread_id.clone(),
                                    turn_id: turn_id.clone(),
                                    window_id: continuation.exhausted_window_id.clone(),
                                    window_index: continuation
                                        .checkpoint_payload
                                        .window
                                        .window_index,
                                    status: ExecutionWindowStatus::Blocked,
                                    exhaustion_reason: Some(continuation.reason),
                                    checkpoint_id: Some(continuation.checkpoint_id.clone()),
                                    total_windows: continuation
                                        .checkpoint_payload
                                        .window
                                        .window_index,
                                    total_tool_calls: continuation
                                        .checkpoint_payload
                                        .tools
                                        .total_count,
                                    reason: blocked_reason.clone(),
                                    blocked_at_unix_ms: chrono::Local::now().timestamp_millis(),
                                },
                            },);
                            prepare_terminal_effects_or_stop!(
                                turn_id,
                                run_id,
                                runtime_snapshot.as_ref(),
                                None,
                                Some(format!("parent turn blocked: {blocked_reason}")),
                            );
                            commit_terminal_or_stop!(AgentDurableEvent::TurnBlocked {
                                thread_id: thread_id.clone(),
                                turn_id: turn_id.clone(),
                                reason: blocked_reason.clone(),
                                recovery,
                            },);
                            record_turn_observation!(
                                turn_id,
                                super::ExecutionTurnObservation {
                                    status: super::ExecutionTurnStatus::Blocked,
                                    message: Some(blocked_reason),
                                },
                            );
                            clear_active_turn_control!();
                            active_turn_request = None;
                            active_recovery = None;
                            continue;
                        };
                        let Some(runtime_snapshot_for_continuation) = runtime_snapshot.as_ref()
                        else {
                            error!(
                                thread_id = %thread_id,
                                turn_id = %turn_id,
                                "turn continuation lost its immutable runtime snapshot"
                            );
                            if let Some(live) = active_turn_live.take() {
                                live.finish(Outcome::Failed);
                            }
                            return;
                        };
                        let total_budget = runtime_snapshot_for_continuation
                            .tool_loop_config
                            .execution_windows
                            .total
                            .normalized();
                        next_turn_request
                            .execution_usage
                            .observe_checkpoint_payload(&continuation.checkpoint_payload);
                        let next_window_index = match decide_execution_window_total_budget(
                            &next_turn_request.execution_usage,
                            &total_budget,
                        ) {
                            ExecutionWindowTotalBudgetDecision::Continue { next_window_index } => {
                                next_window_index
                            }
                            ExecutionWindowTotalBudgetDecision::Block(block) => {
                                let blocked_reason = block.reason.clone();
                                commit_or_stop!(AgentDurableEvent::TurnExecutionWindowBlocked {
                                    notification: TurnExecutionWindowBlockedNotification {
                                        workspace_id: workspace_id.clone(),
                                        thread_id: thread_id.clone(),
                                        turn_id: turn_id.clone(),
                                        window_id: continuation.exhausted_window_id.clone(),
                                        window_index: continuation
                                            .checkpoint_payload
                                            .window
                                            .window_index,
                                        status: ExecutionWindowStatus::Blocked,
                                        exhaustion_reason: Some(
                                            total_budget_block_exhaustion_reason(
                                                block.kind,
                                                continuation.reason,
                                            ),
                                        ),
                                        checkpoint_id: Some(continuation.checkpoint_id.clone()),
                                        total_windows: block.total_windows,
                                        total_tool_calls: block.total_tool_calls,
                                        reason: block.reason,
                                        blocked_at_unix_ms: chrono::Local::now().timestamp_millis(),
                                    },
                                },);
                                let blocked_dispatch = synthesize_post_turn_failure_dispatch(
                                    workspace_id.as_str(),
                                    thread_id.as_str(),
                                    turn_id.as_str(),
                                    turn_request_snapshot.as_ref(),
                                    TurnPostTurnStatus::Blocked,
                                    blocked_reason.clone(),
                                );
                                prepare_terminal_effects_or_stop!(
                                    turn_id,
                                    run_id,
                                    runtime_snapshot.as_ref(),
                                    blocked_dispatch,
                                    Some(format!("parent turn blocked: {blocked_reason}")),
                                );
                                commit_terminal_or_stop!(AgentDurableEvent::TurnBlocked {
                                    thread_id: thread_id.clone(),
                                    turn_id: turn_id.clone(),
                                    reason: blocked_reason.clone(),
                                    recovery,
                                },);
                                record_turn_observation!(
                                    turn_id,
                                    super::ExecutionTurnObservation {
                                        status: super::ExecutionTurnStatus::Blocked,
                                        message: Some(blocked_reason),
                                    },
                                );
                                clear_active_turn_control!();
                                active_turn_request = None;
                                active_recovery = None;
                                continue;
                            }
                        };
                        next_turn_request.execution_window_index = next_window_index;
                        next_turn_request.retained_provider_history =
                            continuation.provider_history.clone();
                        next_turn_request.execution_options.continue_generation_hint = true;
                        next_turn_request.execution_checkpoint_context =
                            Some(ExecutionCheckpointContext {
                                window_id: continuation.exhausted_window_id.clone(),
                                window_index: continuation.checkpoint_payload.window.window_index,
                                checkpoint_id: continuation.checkpoint_id.clone(),
                                checkpoint_kind: "execution_window_exhausted".to_owned(),
                                payload: continuation.checkpoint_payload.clone(),
                                usage: next_turn_request.execution_usage.snapshot(),
                            });

                        let executor = match resolve_turn_executor(
                            &provider_registry,
                            &runtime_dependencies,
                            &workspace_id,
                            &thread_id,
                            &next_turn_request,
                        ) {
                            Ok(executor) => executor,
                            Err(error) => {
                                let failure_message = format!(
                                    "failed to recreate provider `{}` for execution window continuation: {error}",
                                    next_turn_request.provider_name
                                );
                                let failure_dispatch = synthesize_post_turn_failure_dispatch(
                                    workspace_id.as_str(),
                                    thread_id.as_str(),
                                    turn_id.as_str(),
                                    turn_request_snapshot.as_ref(),
                                    TurnPostTurnStatus::Failed,
                                    failure_message.clone(),
                                );
                                prepare_terminal_effects_or_stop!(
                                    turn_id,
                                    run_id,
                                    runtime_snapshot.as_ref(),
                                    failure_dispatch,
                                    Some(format!("parent turn failed: {failure_message}")),
                                );
                                commit_terminal_or_stop!(AgentDurableEvent::TurnFailed {
                                    thread_id: thread_id.clone(),
                                    turn_id: turn_id.clone(),
                                    error: failure_message.clone(),
                                    recovery,
                                },);
                                record_turn_observation!(
                                    turn_id,
                                    super::ExecutionTurnObservation {
                                        status: super::ExecutionTurnStatus::Failed,
                                        message: Some(failure_message),
                                    },
                                );
                                clear_active_turn_control!();
                                active_turn_request = None;
                                active_recovery = None;
                                continue;
                            }
                        };

                        let run_id = next_turn_run_id;
                        next_turn_run_id = next_turn_run_id.saturating_add(1);
                        let turn_control = TurnExecutionControl::new(command_tx.clone(), run_id);
                        let next_window_id = format!("{turn_id}:window:{next_window_index}");

                        commit_or_stop!(AgentDurableEvent::TurnExecutionWindowContinued {
                            notification: TurnExecutionWindowContinuedNotification {
                                workspace_id: workspace_id.clone(),
                                thread_id: thread_id.clone(),
                                turn_id: turn_id.clone(),
                                window_id: next_window_id,
                                window_index: next_window_index,
                                status: ExecutionWindowStatus::Continued,
                                previous_window_id: continuation.exhausted_window_id.clone(),
                                previous_window_index: continuation
                                    .checkpoint_payload
                                    .window
                                    .window_index,
                                checkpoint_id: continuation.checkpoint_id.clone(),
                                continued_at_unix_ms: chrono::Local::now().timestamp_millis(),
                            },
                        },);

                        // A committed continuation checkpoint is the durable
                        // target of a recovery attempt.  It is safe to close
                        // that attempt before starting the next execution
                        // window; the next window no longer inherits a stale
                        // recovery-success race.
                        if let Some(recovery) = recovery.clone() {
                            commit_or_stop!(AgentDurableEvent::RecoveryAttemptSucceeded {
                                thread_id: thread_id.clone(),
                                turn_id: turn_id.clone(),
                                recovery,
                            },);
                        }

                        active_turn_id = Some(turn_id.clone());
                        active_turn_run_id = Some(run_id);
                        active_turn_control = Some(turn_control.clone());
                        control_plane.activate(turn_id.clone(), run_id, turn_control.clone());
                        active_turn_request = Some(next_turn_request.clone());
                        last_turn_request = Some(next_turn_request.clone());
                        active_runtime_snapshot = runtime_snapshot.clone();
                        last_runtime_snapshot = runtime_snapshot.clone();
                        active_recovery = None;

                        let Some(runtime_snapshot) = runtime_snapshot.clone() else {
                            error!(
                                thread_id = %thread_id,
                                turn_id = %turn_id,
                                "turn continuation lost its immutable runtime snapshot"
                            );
                            if let Some(live) = active_turn_live.take() {
                                live.finish(Outcome::Failed);
                            }
                            return;
                        };

                        active_turn_task = Some(ActiveTurnTask::new(spawn_turn_task(
                            turn_work!(),
                            active_turn_live.clone().unwrap_or_default(),
                            command_tx.clone(),
                            event_hub.clone(),
                            thread_id.clone(),
                            workspace_id.clone(),
                            runtime_snapshot,
                            executor,
                            next_turn_request,
                            turn_control,
                            None,
                            run_id,
                        )));
                    }
                    Err(TurnTaskFailure::Terminal(error)) => {
                        let error_for_dispatch = error.clone();
                        let failure_dispatch = post_turn_dispatch.or_else(|| {
                            synthesize_post_turn_failure_dispatch(
                                workspace_id.as_str(),
                                thread_id.as_str(),
                                turn_id.as_str(),
                                turn_request_snapshot.as_ref(),
                                TurnPostTurnStatus::Failed,
                                error_for_dispatch.clone(),
                            )
                        });
                        prepare_terminal_effects_or_stop!(
                            turn_id,
                            run_id,
                            runtime_snapshot.as_ref(),
                            failure_dispatch,
                            Some(format!("parent turn failed: {error_for_dispatch}")),
                        );
                        commit_terminal_or_stop!(AgentDurableEvent::TurnFailed {
                            thread_id: thread_id.clone(),
                            turn_id: turn_id.clone(),
                            error,
                            recovery,
                        },);
                        record_turn_observation!(
                            turn_id,
                            super::ExecutionTurnObservation {
                                status: super::ExecutionTurnStatus::Failed,
                                message: Some(error_for_dispatch),
                            },
                        );
                        clear_active_turn_control!();
                        active_turn_request = None;
                        active_recovery = None;
                    }
                    Err(TurnTaskFailure::Blocked(reason)) => {
                        let reason_for_dispatch = reason.clone();
                        let blocked_dispatch = post_turn_dispatch.or_else(|| {
                            synthesize_post_turn_failure_dispatch(
                                workspace_id.as_str(),
                                thread_id.as_str(),
                                turn_id.as_str(),
                                turn_request_snapshot.as_ref(),
                                TurnPostTurnStatus::Blocked,
                                reason_for_dispatch,
                            )
                        });
                        prepare_terminal_effects_or_stop!(
                            turn_id,
                            run_id,
                            runtime_snapshot.as_ref(),
                            blocked_dispatch,
                            Some(format!("parent turn blocked: {reason}")),
                        );
                        commit_terminal_or_stop!(AgentDurableEvent::TurnBlocked {
                            thread_id: thread_id.clone(),
                            turn_id: turn_id.clone(),
                            reason: reason.clone(),
                            recovery,
                        },);
                        record_turn_observation!(
                            turn_id,
                            super::ExecutionTurnObservation {
                                status: super::ExecutionTurnStatus::Blocked,
                                message: Some(reason),
                            },
                        );
                        clear_active_turn_control!();
                        active_turn_request = None;
                        active_recovery = None;
                    }
                    Err(TurnTaskFailure::ProviderFailure {
                        item_id,
                        item_type,
                        failure,
                    }) => {
                        last_turn_request = turn_request_snapshot.clone();
                        let failure_message = failure.message.clone().unwrap_or_else(|| {
                            format!(
                                "provider failure: {:?} during {:?}",
                                failure.class, failure.stage
                            )
                        });
                        let failure_dispatch = post_turn_dispatch.or_else(|| {
                            synthesize_post_turn_failure_dispatch(
                                workspace_id.as_str(),
                                thread_id.as_str(),
                                turn_id.as_str(),
                                turn_request_snapshot.as_ref(),
                                TurnPostTurnStatus::ProviderFailure,
                                failure_message.clone(),
                            )
                        });
                        prepare_terminal_effects_or_stop!(
                            turn_id,
                            run_id,
                            runtime_snapshot.as_ref(),
                            failure_dispatch,
                            Some(format!(
                                "parent turn recovery terminalized after provider failure: {failure_message}"
                            )),
                        );
                        commit_terminal_or_stop!(AgentDurableEvent::ProviderFailureDetected {
                            thread_id: thread_id.clone(),
                            turn_id: turn_id.clone(),
                            item_id,
                            item_type,
                            failure,
                            recovery,
                        },);
                        clear_active_turn_control!();
                        active_turn_request = None;
                        active_recovery = None;
                    }
                }
            }
            AgentCommand::RecoveryAttemptSucceeded {
                turn_id,
                run_id,
                recovery,
            } => {
                if active_turn_id.as_deref() != Some(turn_id.as_str()) {
                    continue;
                }
                if active_turn_run_id != Some(run_id) {
                    continue;
                }
                if active_recovery.as_ref() != Some(&recovery) {
                    continue;
                }

                commit_or_stop!(AgentDurableEvent::RecoveryAttemptSucceeded {
                    thread_id: thread_id.clone(),
                    turn_id,
                    recovery,
                },);
                active_recovery = None;
            }
            AgentCommand::CancelAttempt {
                turn_id,
                item_id,
                ack,
            } => {
                if let Some(outcome) = ack.completed() {
                    let _ = ack.send(outcome);
                    continue;
                }
                if active_turn_id.is_none() {
                    let _ = ack.send(Err(super::AgentControlError::NoActiveTurn));
                    continue;
                }
                if active_turn_id.as_deref() != Some(turn_id.as_str()) {
                    let _ = ack.send(Err(super::AgentControlError::TurnMismatch));
                    continue;
                }

                let Some(control) = active_turn_control.clone() else {
                    let _ = ack.send(Err(super::AgentControlError::NoActiveTurn));
                    continue;
                };

                let cancelled = control.cancel_attempt(item_id.as_str()).await;

                if cancelled {
                    let _ = ack.send(Ok(()));
                } else {
                    let _ = ack.send(Err(super::AgentControlError::AttemptNotRunning));
                }
            }
            AgentCommand::CancelTurn {
                captured_run,
                turn_id,
                reason,
                expected_run_id: _,
                completion_ack,
                cancellation_owner,
                ack,
            } => {
                if captured_run.is_none()
                    && let Some(outcome) = ack.completed()
                {
                    let _ = ack.send(outcome);
                    continue;
                }
                if captured_run.is_some() && captured_run != active_turn_run_id {
                    let _ = ack.send(Err(super::AgentControlError::TurnMismatch));
                    continue;
                }
                if cancelled_context_check {
                    let _ = ack.send(match context_stop_error {
                        Some(error) => Err(super::AgentControlError::Internal(error)),
                        None => Ok(()),
                    });
                    continue;
                }
                if active_turn_id.is_none() {
                    let _ = ack.send(Err(super::AgentControlError::NoActiveTurn));
                    continue;
                }
                if active_turn_id.as_deref() != Some(turn_id.as_str()) {
                    let _ = ack.send(Err(super::AgentControlError::TurnMismatch));
                    continue;
                }

                if let Some(control) = active_turn_control.as_ref() {
                    control.cancel_all_attempts();
                }

                let durable_cancellation = active_turn_control
                    .as_ref()
                    .is_some_and(|control| control.has_durable_cancellation(&turn_id));
                // ACK only process admission of the accepted control command.
                // Both ordinary Task cancellation and generation-bound Gateway
                // Stop leave durable publication with this actor. Only the
                // separate completion receipt confirms canonical completion.
                let _ = ack.send(Ok(()));

                if let Some(task) = active_turn_task.take() {
                    wait_for_turn_task_shutdown(task.into_join_handle()).await;
                }
                if let Some(control) = active_turn_control.as_ref() {
                    let _ = control.completion.finish(false).await;
                }
                let turn_request_snapshot = active_turn_request.clone();
                let runtime_snapshot = active_runtime_snapshot.clone();
                let recovery = active_recovery.clone();
                let reason_for_dispatch = reason.clone();
                if !durable_cancellation {
                    // A direct caller may cancel during the initial registration
                    // ACK. Finish registration from the captured turn context;
                    // no cancellation token is treated as a durable receipt.
                    let Some(snapshot) = runtime_snapshot.as_ref() else {
                        error!(
                            commit_error_code = "cancellation_context_missing",
                            event_kind = "turn_interrupted",
                            "native cancellation lost its immutable runtime context"
                        );
                        if let Some(live) = active_turn_live.take() {
                            live.finish(Outcome::Failed);
                        }
                        return;
                    };
                    let context_dispatch = synthesize_post_turn_failure_dispatch(
                        &workspace_id,
                        &thread_id,
                        &turn_id,
                        turn_request_snapshot.as_ref(),
                        TurnPostTurnStatus::Interrupted,
                        String::new(),
                    );
                    let preparation = crate::post_turn::identify_native_cancellation(
                        terminal_effect_preparation(
                            &workspace_id,
                            &thread_id,
                            &turn_id,
                            active_turn_run_id.unwrap_or(0),
                            snapshot,
                            context_dispatch,
                            Some(String::new()),
                        ),
                    );
                    commit_terminal_or_stop!(
                        AgentDurableEvent::NativeCancellationContextPrepared {
                            preparation,
                            initial_turn: recovery.is_none()
                                && turn_request_snapshot
                                    .as_ref()
                                    .is_some_and(|r| r.execution_window_index == 1),
                        }
                    );
                }
                if !durable_cancellation || cancellation_owner.is_some() {
                    // The actor keeps the existing durable publication obligation
                    // after process ACK, through registration and canonical acceptance.
                    // A generation-bound Stop carries the exact Gateway owner fence.
                    commit_terminal_or_stop!(AgentDurableEvent::TurnInterrupted {
                        thread_id: thread_id.clone(),
                        turn_id: turn_id.clone(),
                        reason,
                        recovery,
                        cancellation_owner,
                    },);
                }
                record_turn_observation!(
                    turn_id,
                    super::ExecutionTurnObservation {
                        status: super::ExecutionTurnStatus::Interrupted,
                        message: Some(reason_for_dispatch),
                    },
                );
                if let Some(completion_ack) = completion_ack {
                    let _ = completion_ack.send(());
                }
                clear_active_turn_control!();
                active_turn_request = None;
                active_recovery = None;
                last_turn_request = None;
                last_runtime_snapshot = None;
            }
            AgentCommand::ObserveTurn { turn_id, ack } => {
                let observation = if active_turn_id.as_deref() == Some(turn_id.as_str()) {
                    Some(super::ExecutionTurnObservation {
                        status: super::ExecutionTurnStatus::InProgress,
                        message: None,
                    })
                } else {
                    last_turn_observation
                        .as_ref()
                        .and_then(|(observed_turn_id, observation)| {
                            (observed_turn_id == &turn_id).then(|| observation.clone())
                        })
                };
                let _ = ack.send(Ok(observation));
            }
            AgentCommand::StartRecoveryAttempt { work, request, ack } => {
                if let Some(outcome) = ack.completed() {
                    let _ = ack.send(outcome);
                    continue;
                }
                if active_turn_id.is_none()
                    && !request.item_type.is_tool_item()
                    && let Some(turn_request) = last_turn_request.clone()
                    && let Some(runtime_snapshot) = last_runtime_snapshot.clone()
                    && turn_request.turn_id == request.turn_id
                {
                    let mut turn_request = turn_request;

                    super::apply_recovery_adjustments(&mut turn_request, &request);
                    if let Some(error) = recovery_execution_window_admission_error(
                        &turn_request,
                        &runtime_snapshot.tool_loop_config,
                    ) {
                        let _ = ack.send(Err(error));
                        continue;
                    }

                    if request.refresh_provider_auth {
                        provider_registry.invalidate_workspace_provider(
                            workspace_id.as_str(),
                            turn_request.provider_name.as_str(),
                        );
                    }

                    let executor = match resolve_turn_executor(
                        &provider_registry,
                        &runtime_dependencies,
                        &workspace_id,
                        &thread_id,
                        &turn_request,
                    ) {
                        Ok(executor) => executor,
                        Err(error) => {
                            let _ = ack.send(Err(super::AgentControlError::Internal(format!(
                                "failed to recreate provider `{}` for recovery: {error}",
                                turn_request.provider_name
                            ))));
                            continue;
                        }
                    };
                    if let Err(error) = publish_recovery_execution_window_continued(
                        event_hub.as_ref(),
                        workspace_id.as_str(),
                        thread_id.as_str(),
                        &turn_request,
                    )
                    .await
                    {
                        let _ = ack.send(Err(error));
                        continue;
                    }

                    let run_id = next_turn_run_id;
                    next_turn_run_id = next_turn_run_id.saturating_add(1);

                    active_turn_run_id = Some(run_id);
                    active_turn_id = Some(request.turn_id.clone());
                    last_turn_observation = None;

                    let turn_control = TurnExecutionControl::new(command_tx.clone(), run_id);
                    active_turn_control = Some(turn_control.clone());
                    control_plane.activate(request.turn_id.clone(), run_id, turn_control.clone());

                    active_turn_request = Some(turn_request.clone());
                    last_turn_request = Some(turn_request.clone());
                    active_runtime_snapshot = Some(runtime_snapshot.clone());
                    last_runtime_snapshot = Some(runtime_snapshot.clone());
                    let recovery = recovery_context(&request);
                    active_recovery = Some(recovery.clone());

                    let work = work.received(
                        Boundary::MessageFreshTask,
                        WorkKind::RpcTurn,
                        ExecutorRole::Gateway,
                    );
                    active_turn_live = Some(TurnWorkOwner::new(&work));
                    active_turn_task = Some(ActiveTurnTask::new(spawn_turn_task(
                        work,
                        active_turn_live.clone().unwrap_or_default(),
                        command_tx.clone(),
                        event_hub.clone(),
                        thread_id.clone(),
                        workspace_id.clone(),
                        runtime_snapshot,
                        executor,
                        turn_request,
                        turn_control,
                        Some(recovery),
                        run_id,
                    )));

                    let _ = ack.send(Ok(()));
                    continue;
                }

                if active_turn_id.is_none() {
                    let _ = ack.send(Err(super::AgentControlError::NoActiveTurn));
                    continue;
                }
                if active_turn_id.as_deref() != Some(request.turn_id.as_str()) {
                    let _ = ack.send(Err(super::AgentControlError::TurnMismatch));
                    continue;
                }

                if request.item_type.is_tool_item() {
                    let Some(control) = active_turn_control.clone() else {
                        let _ = ack.send(Err(super::AgentControlError::NoActiveTurn));
                        continue;
                    };

                    let recovery = recovery_context(&request);
                    let cancelled = control
                        .cancel_attempt_for_recovery(request.item_id.as_str(), recovery.clone())
                        .await;

                    if cancelled {
                        active_recovery = Some(recovery);
                        let _ = ack.send(Ok(()));
                    } else {
                        let _ = ack.send(Err(super::AgentControlError::AttemptNotRunning));
                    }
                    continue;
                }

                let Some(turn_request) = active_turn_request.clone() else {
                    let _ = ack.send(Err(super::AgentControlError::NoActiveTurn));
                    continue;
                };
                let mut turn_request = turn_request;
                let Some(runtime_snapshot) = active_runtime_snapshot.clone() else {
                    let _ = ack.send(Err(super::AgentControlError::Internal(
                        "active turn runtime snapshot is missing".to_owned(),
                    )));
                    continue;
                };

                super::apply_recovery_adjustments(&mut turn_request, &request);
                if let Some(error) = recovery_execution_window_admission_error(
                    &turn_request,
                    &runtime_snapshot.tool_loop_config,
                ) {
                    let _ = ack.send(Err(error));
                    continue;
                }

                if request.refresh_provider_auth {
                    provider_registry.invalidate_workspace_provider(
                        workspace_id.as_str(),
                        turn_request.provider_name.as_str(),
                    );
                }

                let executor = match resolve_turn_executor(
                    &provider_registry,
                    &runtime_dependencies,
                    &workspace_id,
                    &thread_id,
                    &turn_request,
                ) {
                    Ok(executor) => executor,
                    Err(error) => {
                        let _ = ack.send(Err(super::AgentControlError::Internal(format!(
                            "failed to recreate provider `{}` for recovery: {error}",
                            turn_request.provider_name
                        ))));
                        continue;
                    }
                };

                // Prepare the replacement provider before touching the current
                // owner.  A provider/auth failure must leave the old executor
                // alive rather than creating a process-local ghost Turn.
                if let Some(control) = active_turn_control.as_ref() {
                    control.cancel_all_attempts();
                }

                // Provider resolution and recovery admission have succeeded,
                // so ownership of the restart has transferred to this actor.
                // ACK that acceptance before waiting through the cooperative
                // shutdown grace period; subsequent hand-off failures are
                // durable Turn failures, not ambiguous control-plane timeouts.
                let _ = ack.send(Ok(()));
                if let Some(task) = active_turn_task.take() {
                    wait_for_turn_task_shutdown(task.into_join_handle()).await;
                }
                if let Some(control) = active_turn_control.as_ref() {
                    let _ = control.completion.finish(false).await;
                }

                if let Err(error) = publish_recovery_execution_window_continued(
                    event_hub.as_ref(),
                    workspace_id.as_str(),
                    thread_id.as_str(),
                    &turn_request,
                )
                .await
                {
                    let recovery = active_recovery.clone();
                    let failure_message =
                        format!("failed to persist recovery execution-window handoff: {error}");
                    let failure_dispatch = synthesize_post_turn_failure_dispatch(
                        workspace_id.as_str(),
                        thread_id.as_str(),
                        request.turn_id.as_str(),
                        Some(&turn_request),
                        TurnPostTurnStatus::Failed,
                        failure_message.clone(),
                    );
                    prepare_terminal_effects_or_stop!(
                        request.turn_id,
                        active_turn_run_id.unwrap_or(0),
                        Some(&runtime_snapshot),
                        failure_dispatch,
                        Some(format!("parent turn failed: {failure_message}")),
                    );
                    commit_terminal_or_stop!(AgentDurableEvent::TurnFailed {
                        thread_id: thread_id.clone(),
                        turn_id: request.turn_id.clone(),
                        error: failure_message.clone(),
                        recovery,
                    },);
                    record_turn_observation!(
                        request.turn_id,
                        super::ExecutionTurnObservation {
                            status: super::ExecutionTurnStatus::Failed,
                            message: Some(failure_message),
                        },
                    );
                    clear_active_turn_control!();
                    active_turn_request = None;
                    active_recovery = None;
                    continue;
                }

                let run_id = next_turn_run_id;
                next_turn_run_id = next_turn_run_id.saturating_add(1);
                active_turn_run_id = Some(run_id);
                last_turn_observation = None;
                active_turn_request = Some(turn_request.clone());
                last_turn_request = Some(turn_request.clone());
                active_runtime_snapshot = Some(runtime_snapshot.clone());
                last_runtime_snapshot = Some(runtime_snapshot.clone());
                let recovery = recovery_context(&request);
                active_recovery = Some(recovery.clone());

                let turn_control = TurnExecutionControl::new(command_tx.clone(), run_id);
                active_turn_control = Some(turn_control.clone());
                control_plane.activate(request.turn_id.clone(), run_id, turn_control.clone());

                let work = work.received(
                    Boundary::MessageFreshTask,
                    WorkKind::RpcTurn,
                    ExecutorRole::Gateway,
                );
                active_turn_live = Some(TurnWorkOwner::new(&work));
                active_turn_task = Some(ActiveTurnTask::new(spawn_turn_task(
                    work,
                    active_turn_live.clone().unwrap_or_default(),
                    command_tx.clone(),
                    event_hub.clone(),
                    thread_id.clone(),
                    workspace_id.clone(),
                    runtime_snapshot,
                    executor,
                    turn_request,
                    turn_control,
                    Some(recovery),
                    run_id,
                )));
            }
            AgentCommand::StartRestoredRecoveryTurn {
                work,
                turn_request,
                recovery_request,
                ack,
            } => {
                if let Some(outcome) = ack.completed() {
                    let _ = ack.send(outcome);
                    continue;
                }
                if active_turn_id.is_some() {
                    let _ = ack.send(Err(super::AgentControlError::TurnAlreadyRunning));
                    continue;
                }
                if turn_request.turn_id != recovery_request.turn_id {
                    let _ = ack.send(Err(super::AgentControlError::TurnMismatch));
                    continue;
                }

                let runtime_snapshot = runtime_dependencies.snapshot().await;

                let mut active_request = ActiveTurnRequest {
                    turn_id: turn_request.turn_id.clone(),
                    execution_window_index: turn_request.execution_window_index.max(1),
                    mode: turn_request.mode,
                    hook_runtime_context: turn_request.hook_runtime_context,
                    model: turn_request.model,
                    provider_name: turn_request.provider_name,
                    reasoning: turn_request.reasoning,
                    workspace_skill_policies: turn_request.workspace_skill_policies,
                    skill_catalog: turn_request.skill_catalog,
                    agent_skill_overlay: turn_request.agent_skill_overlay,
                    input: turn_request.input,
                    capabilities: turn_request.capabilities,
                    resolved_artifacts: turn_request.resolved_artifacts,
                    runtime_environment: turn_request.runtime_environment,
                    history: turn_request.history,
                    retained_provider_history: Vec::new(),
                    execution_checkpoint_context: None,
                    execution_usage: super::TurnExecutionUsageCounters::default(),
                    execution_options: super::TurnExecutionOptions::default(),
                    permission_profile: turn_request.permission_profile,
                    execution_security_snapshot: turn_request.execution_security_snapshot,
                };

                super::apply_recovery_adjustments(&mut active_request, &recovery_request);
                if let Some(error) = recovery_execution_window_admission_error(
                    &active_request,
                    &runtime_snapshot.tool_loop_config,
                ) {
                    let _ = ack.send(Err(error));
                    continue;
                }

                if recovery_request.refresh_provider_auth {
                    provider_registry.invalidate_workspace_provider(
                        workspace_id.as_str(),
                        active_request.provider_name.as_str(),
                    );
                }

                let executor = match resolve_turn_executor(
                    &provider_registry,
                    &runtime_dependencies,
                    &workspace_id,
                    &thread_id,
                    &active_request,
                ) {
                    Ok(executor) => executor,
                    Err(error) => {
                        let _ = ack.send(Err(super::AgentControlError::Internal(format!(
                            "failed to recreate provider `{}` for restored recovery: {error}",
                            active_request.provider_name
                        ))));
                        continue;
                    }
                };
                if let Err(error) = publish_recovery_execution_window_continued(
                    event_hub.as_ref(),
                    workspace_id.as_str(),
                    thread_id.as_str(),
                    &active_request,
                )
                .await
                {
                    let _ = ack.send(Err(error));
                    continue;
                }

                let run_id = next_turn_run_id;
                next_turn_run_id = next_turn_run_id.saturating_add(1);
                let mut turn_control = TurnExecutionControl::new(command_tx.clone(), run_id);
                let recovery = recovery_context(&recovery_request);
                turn_control.restored_recovery = Some((
                    NativeTerminalEffectPreparation::bounded_id(format!(
                        "{}:terminal-effects:{run_id}:{}:recovery:{}",
                        active_request.turn_id, runtime_snapshot.generation, recovery.attempt_id
                    )),
                    recovery.clone(),
                ));

                active_turn_id = Some(active_request.turn_id.clone());
                active_turn_run_id = Some(run_id);
                active_turn_control = Some(turn_control.clone());
                control_plane.activate(
                    active_request.turn_id.clone(),
                    run_id,
                    turn_control.clone(),
                );
                active_turn_request = Some(active_request.clone());
                last_turn_request = Some(active_request.clone());
                active_runtime_snapshot = Some(runtime_snapshot.clone());
                last_runtime_snapshot = Some(runtime_snapshot.clone());
                active_recovery = Some(recovery.clone());

                let work = work.received(
                    Boundary::MessageFreshTask,
                    WorkKind::RpcTurn,
                    ExecutorRole::Gateway,
                );
                active_turn_live = Some(TurnWorkOwner::new(&work));
                active_turn_task = Some(ActiveTurnTask::new(spawn_turn_task(
                    work,
                    active_turn_live.clone().unwrap_or_default(),
                    command_tx.clone(),
                    event_hub.clone(),
                    thread_id.clone(),
                    workspace_id.clone(),
                    runtime_snapshot,
                    executor,
                    active_request,
                    turn_control,
                    Some(recovery),
                    run_id,
                )));

                let _ = ack.send(Ok(()));
            }
            AgentCommand::DurableStartRejected { turn_id, run_id } => {
                if active_turn_id.as_deref() == Some(&turn_id) && active_turn_run_id == Some(run_id)
                {
                    // Registration emitted the single safe ERROR. No provider ran.
                    if let Some(live) = active_turn_live.take() {
                        live.finish(Outcome::Failed);
                    }
                    return;
                }
            }
            AgentCommand::Shutdown => {
                if let Some(control) = active_turn_control.as_ref() {
                    control.cancel_all_attempts();
                }
                if let Some(task) = active_turn_task.take() {
                    wait_for_turn_task_shutdown(task.into_join_handle()).await;
                }
                if let Some(control) = active_turn_control.as_ref() {
                    let _ = control.completion.finish(false).await;
                }
                break;
            }
        }
    }
}

fn spawn_turn_task(
    work: WorkCarrier,
    observation: TurnWorkOwner,
    command_tx: mpsc::Sender<AgentCommand>,
    event_hub: Arc<AgentEventHub>,
    thread_id: String,
    workspace_id: String,
    runtime_snapshot: NativeTurnRuntimeSnapshot,
    executor: TurnExecutor,
    turn_request: ActiveTurnRequest,
    turn_control: TurnExecutionControl,
    recovery: Option<RecoveryAttemptContext>,
    run_id: u64,
) -> Arc<super::NativeTask> {
    let owner = turn_control.completion.clone();
    let panic_owner = owner.clone();
    let outer_panic_owner = owner.clone();
    let observation = TurnTaskObservation {
        owner: observation,
        returned: false,
    };
    let handle = tokio::spawn(turn_flow_future(async move {
        let mut observation = observation;
        let outcome = AssertUnwindSafe(work.scope_outcome(async move {
            // Admission ACK remains process control; provider/tool work cannot begin
            // until its immutable cancellation description has a durable ACK.
            let initial_turn = recovery.is_none() && turn_request.execution_window_index == 1;
            let cancellation_dispatch = if initial_turn {
                synthesize_post_turn_failure_dispatch(
                    &workspace_id,
                    &thread_id,
                    &turn_request.turn_id,
                    Some(&turn_request),
                    TurnPostTurnStatus::Interrupted,
                    String::new(),
                )
            } else {
                None
            };
            let mut cancellation_context =
                crate::post_turn::identify_native_cancellation(terminal_effect_preparation(
                    &workspace_id,
                    &thread_id,
                    &turn_request.turn_id,
                    run_id,
                    &runtime_snapshot,
                    cancellation_dispatch,
                    Some(String::new()),
                ));
            if !initial_turn {
                cancellation_context.effects.clear();
            }
            if let Some((batch_id, _)) = turn_control.restored_recovery.as_ref() {
                // The durable delivery identity must distinguish restored attempts,
                // even when a replacement actor restarts its local run counter.
                cancellation_context.batch_id = batch_id.clone();
            }
            match publish_loop_durable_event(
                &event_hub,
                AgentDurableEvent::NativeCancellationContextPrepared {
                    preparation: cancellation_context,
                    initial_turn,
                },
                Some(turn_control.cancellation_token()),
            )
            .await
            {
                LoopDurableCommitOutcome::Committed => {
                    turn_control
                        .cancellation_context_registered
                        .store(true, std::sync::atomic::Ordering::Release);
                }
                LoopDurableCommitOutcome::PermanentRejection { .. } => {
                    let _ = command_tx
                        .send(AgentCommand::DurableStartRejected {
                            turn_id: turn_request.turn_id.clone(),
                            run_id,
                        })
                        .await;
                    return Outcome::Failed;
                }
                LoopDurableCommitOutcome::CooperativeCancellation
                | LoopDurableCommitOutcome::SupersededByDurableInterruption => {
                    return Outcome::Cancelled;
                }
            }

            if turn_control.cancellation_token().is_cancelled() {
                return Outcome::Cancelled;
            }

            let NativeTurnRuntimeSnapshot {
                context_controller,
                context_measurement,
                generation: _,
                tool_loop_config,
                mcp_tool_provider,
                turn_tool_provider,
                turn_finalization_provider,
                task_tool_provider,
                task_cleanup_runtime_contract: _,
                hook_runtime,
                tool_bundle_artifacts,
                post_turn_hook_dispatch_policy: _,
                interrupted_hook_snapshot: _,
                permission_approval_broker,
            } = runtime_snapshot;
            let uses_text_model = turn_request.mode.uses_text_model();
            let missing_context_recovery = uses_text_model
                && turn_request.execution_options.context_overflow_recovery
                && context_controller.is_none();
            let context_session =
                context_controller
                    .filter(|_| uses_text_model)
                    .map(|controller| {
                        Arc::new(NativeContextSession::with_turn_measurement(
                            NativeContext {
                                context_budget: turn_request
                                    .execution_security_snapshot
                                    .as_ref()
                                    .and_then(|snapshot| snapshot.native_context.clone()),
                                summary_context: turn_request
                                    .execution_security_snapshot
                                    .as_ref()
                                    .and_then(|snapshot| snapshot.native_summary.clone()),
                                overflow_recovery: turn_request
                                    .execution_options
                                    .context_overflow_recovery,
                                recovery_deadline_ms: turn_request
                                    .execution_options
                                    .context_recovery_deadline_ms,
                                workspace_id: workspace_id.clone(),
                                thread_id: thread_id.clone(),
                                turn_id: turn_request.turn_id.clone(),
                                conversation_thread_id: turn_request
                                    .hook_runtime_context
                                    .conversation_thread_id
                                    .clone(),
                                provider_instance: turn_request.provider_name.clone(),
                                provider: executor.provider().clone(),
                                events: event_hub.clone(),
                                cancellation: turn_control.cancellation_token(),
                            },
                            controller,
                            context_measurement,
                        ))
                    });
            let attempted = AssertUnwindSafe(turn_flow_future(execute_turn_flow(
                missing_context_recovery,
                context_session.clone(),
                thread_id.clone(),
                turn_request.turn_id.clone(),
                workspace_id,
                turn_request.mode,
                executor,
                turn_request.model,
                turn_request.hook_runtime_context,
                turn_request.reasoning,
                turn_request.workspace_skill_policies,
                turn_request.skill_catalog,
                turn_request.agent_skill_overlay,
                turn_request.input,
                turn_request.capabilities,
                turn_request.resolved_artifacts,
                turn_request.runtime_environment,
                turn_request.history,
                turn_request.retained_provider_history,
                turn_request.execution_window_index,
                turn_request.execution_checkpoint_context,
                turn_request.permission_profile,
                turn_request.execution_security_snapshot,
                turn_request.execution_options.force_non_stream,
                turn_request.execution_options.disable_tool_calling,
                turn_request.execution_options.continue_generation_hint,
                tool_loop_config,
                mcp_tool_provider,
                turn_tool_provider,
                turn_finalization_provider,
                task_tool_provider,
                hook_runtime,
                tool_bundle_artifacts,
                permission_approval_broker,
                turn_control,
                recovery,
                event_hub,
            )))
            .catch_unwind()
            .await;
            let panicked = attempted.is_err();
            let result = attempted.unwrap_or_else(|panic| {
                panic_owner.mark_panic();
                let message = panic_payload_message(panic.as_ref());
                error!(
                    thread_id = %thread_id,
                    turn_id = %turn_request.turn_id,
                    message,
                    "agent turn task panicked"
                );
                TurnTaskCompletion {
                    result: Err(TurnTaskFailure::Terminal(format!(
                        "agent turn task panicked: {message}"
                    ))),
                    post_turn_dispatch: None,
                }
            });

            // A cancellation request alone is not an operation outcome. The
            // actor's Interrupted terminal / actual task Drop supplies Cancelled;
            // a completed turn must not be relabelled by a late token signal.
            let outcome = if panicked {
                Outcome::Panicked
            } else if result.result.is_err() {
                Outcome::Failed
            } else {
                Outcome::Completed
            };
            let _ = command_tx
                .send(AgentCommand::TurnTaskFinished {
                    turn_id: turn_request.turn_id,
                    run_id,
                    completion: result,
                    context_session,
                })
                .await;
            outcome
        }))
        .catch_unwind()
        .await;
        observation.returned = true;
        if let Err(panic) = outcome {
            // Preserve the original unhandled task panic/control semantics,
            // while retiring observation even before execute_turn_flow's catch.
            outer_panic_owner.mark_panic();
            observation.owner.finish(Outcome::Panicked);
            std::panic::resume_unwind(panic);
        }
    }));
    let root = super::NativeTask::new(handle);
    owner.set_root(root.clone());
    root
}

struct OwnedContextFence {
    session: Arc<crate::compaction::controller::NativeContextSession>,
}
impl OwnedContextFence {
    async fn stop(self, persist_stop: bool) -> anyhow::Result<()> {
        // User cancellation/new input still fences durable background work.
        let fence = if persist_stop {
            self.session.stop().await
        } else {
            Ok(())
        };
        self.session.context.cancellation.cancel();
        fence
    }
}
impl Drop for OwnedContextFence {
    fn drop(&mut self) {
        self.session.context.cancellation.cancel();
    }
}

struct ActiveTurnTask {
    handle: Option<Arc<super::NativeTask>>,
}

struct AgentLoopControlPlaneGuard(AgentThreadControlPlane);

impl Drop for AgentLoopControlPlaneGuard {
    fn drop(&mut self) {
        self.0.clear_all();
    }
}

impl ActiveTurnTask {
    fn new(handle: Arc<super::NativeTask>) -> Self {
        Self {
            handle: Some(handle),
        }
    }

    fn into_join_handle(mut self) -> Arc<super::NativeTask> {
        self.handle
            .take()
            .expect("active turn task handle should be present")
    }
}

impl Drop for ActiveTurnTask {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.as_ref() {
            // Dropping the actor must fence its active owner. Normal
            // cancellation takes the explicit cooperative path below; this
            // is the last-resort actor-panic boundary.
            handle.abort();
        }
    }
}

async fn wait_for_turn_task_shutdown(task: Arc<super::NativeTask>) {
    if timeout(Duration::from_millis(TURN_CANCEL_GRACE_MS), task.join())
        .await
        .is_err()
    {
        task.abort();
        let _ = task.join().await;
    }
}

fn panic_payload_message(payload: &(dyn std::any::Any + Send)) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        return (*message).to_owned();
    }
    if let Some(message) = payload.downcast_ref::<String>() {
        return message.clone();
    }
    "non-string panic payload".to_owned()
}

fn recovery_context(request: &super::RecoveryAttemptRequest) -> RecoveryAttemptContext {
    RecoveryAttemptContext {
        job_id: request.recovery_job_id.clone(),
        attempt_id: request.recovery_attempt_id.clone(),
    }
}

async fn execute_turn_flow(
    missing_context_recovery: bool,
    context_session: Option<Arc<crate::compaction::controller::NativeContextSession>>,
    thread_id: String,
    turn_id: String,
    workspace_id: String,
    mode: ThreadMode,
    executor: TurnExecutor,
    model: String,
    hook_runtime_context: super::AgentTurnHookRuntimeContext,
    reasoning: Option<pioneer_provider::ReasoningConfig>,
    workspace_skill_policies: std::collections::HashMap<
        pioneer_skills::SkillPolicyKey,
        super::WorkspaceSkillPolicy,
    >,
    skill_catalog: pioneer_skills::SkillCatalogSnapshot,
    agent_skill_overlay: Vec<pioneer_skills::AgentSkillRuntimeEntry>,
    input: Vec<UserInput>,
    capabilities: Vec<TurnCapability>,
    resolved_artifacts: Vec<super::ResolvedArtifactInput>,
    runtime_environment: std::collections::HashMap<String, String>,
    history: Vec<ChatMessage>,
    retained_provider_history: Vec<super::RetainedProviderHistoryMessage>,
    execution_window_index: u32,
    execution_checkpoint_context: Option<super::ExecutionCheckpointContext>,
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
    permission_approval_broker: Arc<dyn pioneer_tools::PermissionApprovalBroker>,
    turn_control: TurnExecutionControl,
    recovery: Option<RecoveryAttemptContext>,
    event_hub: Arc<AgentEventHub>,
) -> TurnTaskCompletion {
    if missing_context_recovery {
        return TurnTaskCompletion {
            result: Err(TurnTaskFailure::Blocked(
                "context recovery runtime is unavailable".into(),
            )),
            post_turn_dispatch: None,
        };
    }
    let cache_workspace = workspace_id.clone();
    let cache_conversation = hook_runtime_context
        .effective_conversation_thread_id(&thread_id)
        .to_owned();
    let cache_task_group = hook_runtime_context.cache_task_group_id.clone();
    match (mode, executor) {
        (ThreadMode::Message, _) => TurnTaskCompletion {
            result: Err(TurnTaskFailure::Terminal(
                "message turns must complete in gateway admission without entering agent execution"
                    .to_owned(),
            )),
            post_turn_dispatch: None,
        },
        (
            ThreadMode::Image | ThreadMode::Video | ThreadMode::Speech,
            TurnExecutor::Media { provider, outputs },
        ) => {
            let startup_key = Some(turn_id.clone());
            let context = OperationContext::new(
                workspace_id,
                thread_id,
                turn_id,
                model,
                turn_control.cancellation_token(),
                event_hub,
                outputs,
            );
            pioneer_observability::turn_startup::scope(
                startup_key,
                crate::execution::media::execute(
                    context,
                    mode.model_purpose(),
                    provider,
                    input,
                    resolved_artifacts,
                ),
            )
            .await
        }
        (ThreadMode::Chat | ThreadMode::Agent, TurnExecutor::Text(provider)) => turn_flow_future(
            pioneer_observability::turn_startup::scope(
                Some(turn_id.clone()),
                pioneer_provider::prompt_cache::conversation_task_scope(
                    cache_workspace,
                    cache_conversation,
                    cache_task_group,
                    chat::execute_chat_turn_flow(
                        context_session,
                        thread_id,
                        turn_id,
                        workspace_id,
                        mode,
                        provider,
                        model,
                        hook_runtime_context,
                        reasoning,
                        workspace_skill_policies,
                        skill_catalog,
                        agent_skill_overlay,
                        input,
                        capabilities,
                        resolved_artifacts,
                        runtime_environment,
                        history,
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
                        turn_control,
                        recovery,
                        event_hub,
                    ),
                ),
            ),
        )
        .await
        .map(|outcome| match outcome {
            chat::ChatTurnOutcome::Completed { post_turn_dispatch } => TurnTaskCompletion {
                result: Ok(TurnTaskSuccess::Completed),
                post_turn_dispatch,
            },
            chat::ChatTurnOutcome::NeedsContinuation(continuation) => TurnTaskCompletion {
                result: Ok(TurnTaskSuccess::NeedsContinuation(continuation)),
                post_turn_dispatch: None,
            },
        })
        .unwrap_or_else(|error| {
            let (error, post_turn_dispatch) = error.into_parts();
            TurnTaskCompletion {
                result: Err(match error {
                    chat::ChatTurnError::Terminal(message) => TurnTaskFailure::Terminal(message),
                    chat::ChatTurnError::Blocked(message) => TurnTaskFailure::Blocked(message),
                    chat::ChatTurnError::ProviderFailure {
                        item_id,
                        item_type,
                        failure,
                    } => TurnTaskFailure::ProviderFailure {
                        item_id,
                        item_type,
                        failure,
                    },
                    chat::ChatTurnError::WithPostTurnDispatch { .. } => {
                        unreachable!("post-turn dispatch wrapper should be unwrapped")
                    }
                }),
                post_turn_dispatch,
            }
        }),
        _ => TurnTaskCompletion {
            result: Err(TurnTaskFailure::Terminal(
                "Turn executor does not match its admitted mode".into(),
            )),
            post_turn_dispatch: None,
        },
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LoopDurableCommitOutcome {
    Committed,
    CooperativeCancellation,
    SupersededByDurableInterruption,
    PermanentRejection { code: &'static str, attempt: u32 },
}

fn loop_durable_event_kind(event: &AgentDurableEvent) -> &'static str {
    match event {
        AgentDurableEvent::ProviderUsageSnapshot { .. } => "provider_usage_snapshot",
        AgentDurableEvent::ToolOutputRecorded { .. } => "tool_output_recorded",
        AgentDurableEvent::PromptManifestCompiled { .. } => "prompt_manifest_compiled",
        AgentDurableEvent::TurnSkillsResolved { .. } => "turn_skills_resolved",
        AgentDurableEvent::TurnCapabilitiesResolved { .. } => "turn_capabilities_resolved",
        AgentDurableEvent::SkillAuditEvents { .. } => "skill_audit_events",
        AgentDurableEvent::TurnPermissionAudit { .. } => "turn_permission_audit",
        AgentDurableEvent::TurnLlmContextAppended { .. } => "turn_llm_context_appended",
        AgentDurableEvent::TurnProviderHistoryAppended { .. } => "turn_provider_history_appended",
        AgentDurableEvent::ItemStarted { .. } => "item_started",
        AgentDurableEvent::ItemCompleted { .. } => "item_completed",
        AgentDurableEvent::TurnFinalizationPrepared { .. } => "turn_finalization_prepared",
        AgentDurableEvent::ItemToolRetryScheduled { .. } => "item_tool_retry_scheduled",
        AgentDurableEvent::ItemToolRetryResolved { .. } => "item_tool_retry_resolved",
        AgentDurableEvent::ItemToolRetryExhausted { .. } => "item_tool_retry_exhausted",
        AgentDurableEvent::TurnToolLoopBudgetExceeded { .. } => "turn_tool_loop_budget_exceeded",
        AgentDurableEvent::TurnExecutionWindowStarted { .. } => "turn_execution_window_started",
        AgentDurableEvent::TurnExecutionWindowExhausted { .. } => "turn_execution_window_exhausted",
        AgentDurableEvent::TurnExecutionWindowCheckpointed { .. } => {
            "turn_execution_window_checkpointed"
        }
        AgentDurableEvent::TurnExecutionWindowContinued { .. } => "turn_execution_window_continued",
        AgentDurableEvent::TurnExecutionWindowBlocked { .. } => "turn_execution_window_blocked",
        AgentDurableEvent::ProviderFailureDetected { .. } => "provider_failure_detected",
        AgentDurableEvent::RecoveryAttemptSucceeded { .. } => "recovery_attempt_succeeded",
        AgentDurableEvent::NativeCancellationContextPrepared { .. } => {
            "native_cancellation_context_prepared"
        }
        AgentDurableEvent::NativeTerminalEffectsPrepared { .. } => {
            "native_terminal_effects_prepared"
        }
        AgentDurableEvent::TurnCompleted { .. } => "turn_completed",
        AgentDurableEvent::TurnFailed { .. } => "turn_failed",
        AgentDurableEvent::TurnBlocked { .. } => "turn_blocked",
        AgentDurableEvent::TurnInterrupted { .. } => "turn_interrupted",
        AgentDurableEvent::TaskEvent { .. } => "task_event",
        AgentDurableEvent::ThreadLineageCreated { .. } => "thread_lineage_created",
    }
}

async fn publish_loop_durable_event(
    event_hub: &AgentEventHub,
    event: AgentDurableEvent,
    cancellation: Option<CancellationToken>,
) -> LoopDurableCommitOutcome {
    let event_kind = loop_durable_event_kind(&event);
    const COMMIT_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(30);
    let mut attempt = 0_u32;
    loop {
        attempt = attempt.saturating_add(1);
        let commit = timeout(
            COMMIT_ATTEMPT_TIMEOUT,
            event_hub.publish_durable_and_wait(event.clone()),
        );
        let result = if let Some(cancellation) = cancellation.as_ref() {
            tokio::select! {
                _ = cancellation.cancelled() => return LoopDurableCommitOutcome::CooperativeCancellation,
                result = commit => result,
            }
        } else {
            commit.await
        };
        match result {
            Ok(Ok(())) => return LoopDurableCommitOutcome::Committed,
            Ok(Err(pioneer_runtime_events::ExecutionEventHubError::CommitRejected(rejection)))
                if rejection.kind() == pioneer_runtime_events::DurableCommitRejectionKind::SupersededByDurableInterruption =>
            {
                return LoopDurableCommitOutcome::SupersededByDurableInterruption;
            }
            Ok(Err(pioneer_runtime_events::ExecutionEventHubError::CommitRejected(rejection)))
                if !rejection.is_retryable() =>
            {
                error!(
                    attempt,
                    commit_error_code = rejection.code(),
                    event_kind,
                    "durable agent-loop event was permanently rejected"
                );
                return LoopDurableCommitOutcome::PermanentRejection {
                    code: rejection.code(),
                    attempt,
                };
            }
            Ok(Err(error)) => {
                // One error event identifies one continuous outage period;
                // sparse warnings remain useful breadcrumbs without sending
                // every retry to Sentry.
                if attempt == 8 {
                    error!(
                        attempt,
                        error = %error,
                        "durable agent-loop event remains pending during a commit outage"
                    );
                } else if attempt.is_power_of_two() {
                    warn!(
                        attempt,
                        error = %error,
                        "retrying durable agent-loop event after transient commit rejection"
                    );
                }
            }
            Err(_) => {
                if attempt == 8 {
                    error!(
                        attempt,
                        timeout_seconds = COMMIT_ATTEMPT_TIMEOUT.as_secs(),
                        "durable agent-loop event remains pending during a commit outage"
                    );
                } else if attempt.is_power_of_two() {
                    warn!(
                        attempt,
                        timeout_seconds = COMMIT_ATTEMPT_TIMEOUT.as_secs(),
                        "retrying durable agent-loop event after commit attempt timed out"
                    );
                }
            }
        }

        // A terminal/checkpoint boundary cannot be converted to process-local
        // success. It remains retryable across transient listener/database
        // outages, but an independently persisted cancellation is allowed to
        // fence this owner and terminate the retry loop.
        let delay_ms = 100_u64
            .saturating_mul(1_u64 << attempt.saturating_sub(1).min(8))
            .min(30_000);
        if let Some(cancellation) = cancellation.as_ref() {
            tokio::select! {
                _ = cancellation.cancelled() => return LoopDurableCommitOutcome::CooperativeCancellation,
                _ = sleep(Duration::from_millis(delay_ms)) => {}
            }
        } else {
            sleep(Duration::from_millis(delay_ms)).await;
        }
    }
}

async fn publish_recovery_execution_window_continued(
    event_hub: &AgentEventHub,
    workspace_id: &str,
    thread_id: &str,
    turn_request: &ActiveTurnRequest,
) -> Result<(), super::AgentControlError> {
    let Some(context) = turn_request.execution_checkpoint_context.as_ref() else {
        return Ok(());
    };
    let next_window_index = turn_request
        .execution_window_index
        .max(context.next_window_index());

    event_hub
        .publish_durable_and_wait(AgentDurableEvent::TurnExecutionWindowContinued {
            notification: TurnExecutionWindowContinuedNotification {
                workspace_id: workspace_id.to_owned(),
                thread_id: thread_id.to_owned(),
                turn_id: turn_request.turn_id.clone(),
                window_id: format!("{}:window:{next_window_index}", turn_request.turn_id),
                window_index: next_window_index,
                status: ExecutionWindowStatus::Continued,
                previous_window_id: context.window_id.clone(),
                previous_window_index: context.window_index,
                checkpoint_id: context.checkpoint_id.clone(),
                continued_at_unix_ms: chrono::Local::now().timestamp_millis(),
            },
        })
        .await
        .map_err(|error| {
            super::AgentControlError::Internal(format!(
                "failed to publish execution window continuation for recovery: {error}"
            ))
        })
}

fn terminal_effect_preparation(
    workspace_id: &str,
    thread_id: &str,
    turn_id: &str,
    run_id: u64,
    runtime_snapshot: &NativeTurnRuntimeSnapshot,
    post_turn_dispatch: Option<AgentTurnPostTurnHookDispatch>,
    cleanup_reason: Option<String>,
) -> NativeTerminalEffectPreparation {
    const MAX_ATTEMPTS: u16 = 5;
    const MAX_CLEANUP_REASON_CHARS: usize = 4_096;

    let mut effects = Vec::with_capacity(2);
    if runtime_snapshot.hook_runtime.is_some()
        && let Some(dispatch) = post_turn_dispatch
        && runtime_snapshot
            .post_turn_hook_dispatch_policy
            .should_dispatch(dispatch.status())
    {
        effects.push(if dispatch.status() == TurnPostTurnStatus::Interrupted {
            crate::post_turn::prepare_interrupted_dispatch_effect(
                turn_id,
                runtime_snapshot.interrupted_hook_snapshot.as_deref(),
                dispatch,
            )
        } else {
            crate::post_turn::prepare_dispatch_effect(
                turn_id,
                runtime_snapshot
                    .hook_runtime
                    .as_ref()
                    .expect("checked hook runtime"),
                dispatch,
            )
        });
    }

    if runtime_snapshot.task_tool_provider.is_some()
        && let Some(reason) = cleanup_reason
    {
        let runtime_contract = runtime_snapshot
            .task_cleanup_runtime_contract
            .clone()
            .expect("task cleanup provider and runtime contract are captured atomically");
        effects.push(NativeTerminalEffectSpec {
            effect_id: NativeTerminalEffectPreparation::bounded_id(format!(
                "{turn_id}:terminal-effect:attached-task-cleanup"
            )),
            effect_kind: NativeTerminalEffectKind::AttachedTaskCleanup,
            gate: NativeTerminalEffectGate::TerminalCommit,
            payload: NativeTerminalEffectPayload::AttachedTaskCleanup {
                reason: reason.chars().take(MAX_CLEANUP_REASON_CHARS).collect(),
                runtime_contract,
            },
            max_attempts: MAX_ATTEMPTS,
        });
    }

    NativeTerminalEffectPreparation {
        batch_id: NativeTerminalEffectPreparation::bounded_id(format!(
            "{turn_id}:terminal-effects:{run_id}:{}",
            runtime_snapshot.generation
        )),
        workspace_id: workspace_id.to_owned(),
        thread_id: thread_id.to_owned(),
        turn_id: turn_id.to_owned(),
        runtime_generation: runtime_snapshot.generation,
        effects,
    }
}

fn synthesize_post_turn_failure_dispatch(
    workspace_id: &str,
    thread_id: &str,
    turn_id: &str,
    turn_request: Option<&ActiveTurnRequest>,
    status: TurnPostTurnStatus,
    error: String,
) -> Option<AgentTurnPostTurnHookDispatch> {
    let Some(turn_request) = turn_request else {
        return None;
    };
    if turn_request.mode != ThreadMode::Agent {
        return None;
    }

    let summary = AgentTurnPostTurnSummary::failed(
        status,
        turn_request_user_text(turn_request.input.as_slice()),
        error,
    );
    Some(AgentTurnPostTurnHookDispatch::new(
        AgentTurnHookContext::with_runtime_context(
            workspace_id,
            thread_id,
            turn_id,
            turn_request.hook_runtime_context.clone(),
        ),
        EffectiveTurnPolicySet::empty(),
        EffectiveTurnPromptContextSet::empty(),
        summary,
    ))
}

fn turn_request_user_text(input: &[UserInput]) -> String {
    let mut parts = Vec::new();

    for item in input {
        if let UserInput::Text { text, .. } = item
            && !text.is_empty()
        {
            parts.push(text.clone());
        }
    }

    parts.join("\n")
}

#[cfg(test)]
mod tests {
    use super::{
        ExecutionWindowTotalBudgetBlockKind, ExecutionWindowTotalBudgetDecision,
        LoopDurableCommitOutcome, TurnExecutionUsageCounters, decide_execution_window_total_budget,
        publish_loop_durable_event,
    };
    use pioneer_protocol::AgentDurableEvent;
    use pioneer_runtime_events::{DurableCommitRejection, ExecutionEventHub};
    use std::sync::Arc;
    use tokio::time::{Duration, timeout};

    fn completed_event(turn_id: &str) -> AgentDurableEvent {
        AgentDurableEvent::TurnCompleted {
            thread_id: "thread_1".to_owned(),
            turn_id: turn_id.to_owned(),
            recovery: None,
        }
    }

    #[test]
    fn turn_task_observation_drop_and_unhandled_panic_retire_shared_owner_once() {
        use pioneer_observability::{
            live::{self, JournalPayload, WorkState},
            work::{Boundary, ExecutorRole, Outcome, Trigger, WorkCarrier, WorkKind},
        };
        let _lock = crate::TURN_OBSERVATION_TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        struct Restore(bool);
        impl Drop for Restore {
            fn drop(&mut self) {
                pioneer_observability::set_telemetry_enabled(self.0);
            }
        }
        let _restore = Restore(pioneer_observability::telemetry_enabled());
        for expected in [Outcome::Completed, Outcome::Cancelled, Outcome::Panicked] {
            pioneer_observability::set_telemetry_enabled(false);
            pioneer_observability::set_telemetry_enabled(true);
            let work = WorkCarrier::independent(
                Boundary::MessageFreshTask,
                WorkKind::RpcTurn,
                Trigger::Event,
                ExecutorRole::Gateway,
            );
            let context = work.context().unwrap();
            let owner = super::TurnWorkOwner::new(&work);
            let mut task = super::TurnTaskObservation {
                owner: owner.clone(),
                returned: false,
            };
            match expected {
                Outcome::Completed => {
                    task.returned = true;
                    drop(task);
                    assert!(
                        live::snapshot()
                            .unwrap()
                            .active
                            .iter()
                            .any(|entry| entry.context.token == context.token),
                        "normal window return keeps logical actor ownership"
                    );
                    owner.finish(Outcome::Completed);
                }
                Outcome::Cancelled => {
                    drop(task); // includes a never-polled window
                    assert!(
                        live::snapshot()
                            .unwrap()
                            .active
                            .iter()
                            .any(|entry| entry.context.token == context.token),
                        "actor still owns real cancellation cleanup"
                    );
                    owner.finish(Outcome::Completed); // late success cannot erase actual window Drop
                }
                Outcome::Panicked => {
                    assert!(
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                            let _task = task;
                            panic!("pre-flow fixture panic");
                        }))
                        .is_err()
                    );
                }
                _ => unreachable!(),
            }
            assert!(
                owner.carrier().context().is_none(),
                "later actor cleanup cannot resurrect finished work"
            );
            owner.carrier().run(|| {});
            owner.finish(Outcome::Completed); // late normal completion is inert
            let snapshot = live::snapshot().unwrap();
            assert!(
                snapshot
                    .active
                    .iter()
                    .all(|entry| entry.context.token != context.token)
            );
            let terminals: Vec<_> = snapshot
                .journal
                .iter()
                .filter_map(|record| match &record.payload {
                    JournalPayload::Work(entry) if entry.context.token == context.token => {
                        match entry.state {
                            WorkState::Terminal(outcome) => Some(outcome),
                            _ => None,
                        }
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(terminals, [expected]);
        }
    }

    #[tokio::test]
    async fn permanent_durable_commit_rejection_stops_terminal_retry() {
        let hub = Arc::new(ExecutionEventHub::with_capacity(4, 4));
        let mut receiver = hub.take_durable_receiver().await.expect("receiver");
        let publisher = {
            let hub = hub.clone();
            tokio::spawn(async move {
                publish_loop_durable_event(&hub, completed_event("turn_permanent"), None).await
            })
        };

        receiver.recv().await.expect("first attempt");
        receiver.acknowledge_last(Err(DurableCommitRejection::permanent(
            "execution_fenced",
            "durable event no longer has execution authority",
        )));

        assert_eq!(
            timeout(Duration::from_secs(1), publisher)
                .await
                .expect("permanent rejection should stop immediately")
                .expect("publisher task"),
            LoopDurableCommitOutcome::PermanentRejection {
                code: "execution_fenced",
                attempt: 1
            }
        );
    }

    #[tokio::test]
    async fn retryable_durable_commit_rejection_preserves_event_until_ack() {
        let hub = Arc::new(ExecutionEventHub::with_capacity(4, 4));
        let mut receiver = hub.take_durable_receiver().await.expect("receiver");
        let publisher = {
            let hub = hub.clone();
            tokio::spawn(async move {
                publish_loop_durable_event(&hub, completed_event("turn_retryable"), None).await
            })
        };

        receiver.recv().await.expect("first attempt");
        receiver.acknowledge_last(Err(DurableCommitRejection::retryable(
            "storage_temporarily_unavailable",
            "storage is temporarily unavailable",
        )));
        timeout(Duration::from_secs(1), receiver.recv())
            .await
            .expect("retry deadline")
            .expect("retry attempt");
        receiver.acknowledge_last(Ok(()));

        assert_eq!(
            timeout(Duration::from_secs(1), publisher)
                .await
                .expect("retry should finish")
                .expect("publisher task"),
            LoopDurableCommitOutcome::Committed
        );
    }

    #[tokio::test]
    async fn cooperative_cancellation_is_not_a_durable_ack() {
        let hub = ExecutionEventHub::with_capacity(4, 4);
        let token = tokio_util::sync::CancellationToken::new();
        token.cancel();
        assert_eq!(
            publish_loop_durable_event(&hub, completed_event("cancelled"), Some(token)).await,
            LoopDurableCommitOutcome::CooperativeCancellation
        );
    }

    #[tokio::test]
    async fn confirmed_supersession_is_distinct_from_permanent_rejection() {
        let hub = Arc::new(ExecutionEventHub::with_capacity(4, 4));
        let mut receiver = hub.take_durable_receiver().await.unwrap();
        let publisher = {
            let hub = hub.clone();
            tokio::spawn(async move {
                publish_loop_durable_event(&hub, completed_event("superseded"), None).await
            })
        };
        receiver.recv().await.unwrap();
        receiver.acknowledge_last(Err(
            DurableCommitRejection::superseded_by_durable_interruption(),
        ));
        assert_eq!(
            publisher.await.unwrap(),
            LoopDurableCommitOutcome::SupersededByDurableInterruption
        );
    }

    #[tokio::test(start_paused = true)]
    async fn timeout_preserves_event_and_retries_until_ack() {
        let hub = Arc::new(ExecutionEventHub::with_capacity(4, 4));
        let mut receiver = hub.take_durable_receiver().await.unwrap();
        let publisher = {
            let hub = hub.clone();
            tokio::spawn(async move {
                publish_loop_durable_event(&hub, completed_event("timeout"), None).await
            })
        };
        let first = receiver.recv().await.unwrap();
        tokio::time::advance(Duration::from_secs(30)).await;
        let second = receiver.recv().await.unwrap();
        assert_eq!(first, second);
        receiver.acknowledge_last(Ok(()));
        assert_eq!(
            publisher.await.unwrap(),
            LoopDurableCommitOutcome::Committed
        );
    }

    #[test]
    fn real_sentry_mapper_captures_one_safe_rejection_and_no_supersession() {
        use tracing_subscriber::prelude::*;
        const CANARY: &str = "private-user-payload-canary";
        // Keep two independent dispatchers alive: tracing-core's single-dispatch
        // fast path computes new callsite interest from the registering thread's
        // default. Parallel publisher tests have no default subscriber and can
        // otherwise cache Interest::never for our shared ERROR callsite. Neither
        // dispatcher is installed globally; only this thread uses the Sentry one.
        let interest_guard = tracing::Dispatch::new(tracing_subscriber::registry());
        let events = sentry::test::with_captured_events(|| {
            let subscriber = tracing::Dispatch::new(
                tracing_subscriber::registry().with(pioneer_observability::sentry_tracing_layer()),
            );
            tracing::dispatcher::with_default(&subscriber, || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(async {
                        for rejection in [
                            DurableCommitRejection::superseded_by_durable_interruption(),
                            DurableCommitRejection::permanent(
                                "execution_fenced",
                                "execution ownership was rejected",
                            ),
                            DurableCommitRejection::permanent(
                                "native_preparation_rejected",
                                "immutable preparation conflicts",
                            ),
                        ] {
                            let hub = ExecutionEventHub::with_capacity(4, 4);
                            let mut receiver = hub.take_durable_receiver().await.unwrap();
                            let publish =
                                publish_loop_durable_event(&hub, completed_event(CANARY), None);
                            let acknowledge = async {
                                receiver.recv().await.unwrap();
                                receiver.acknowledge_last(Err(rejection));
                            };
                            let _ = tokio::join!(publish, acknowledge);
                        }
                    });
            });
        });
        drop(interest_guard);
        assert_eq!(events.len(), 2);
        for event in events {
            assert_eq!(event.level, sentry::Level::Error);
            let encoded = serde_json::to_string(&event).unwrap();
            assert!(!encoded.contains(CANARY));
            assert!(encoded.contains("commit_error_code"));
            assert!(encoded.contains("event_kind"));
            assert!(!encoded.contains("exhausted"));
        }
    }

    fn total_budget(
        max_windows_per_turn: u32,
        max_tool_calls_per_turn: u32,
        max_wall_clock_ms_per_turn: Option<u64>,
        max_provider_tokens_per_turn: Option<u64>,
    ) -> pioneer_tools::ExecutionWindowTotalBudgetConfig {
        pioneer_tools::ExecutionWindowTotalBudgetConfig {
            max_windows_per_turn: Some(max_windows_per_turn),
            max_tool_calls_per_turn: Some(max_tool_calls_per_turn),
            max_wall_clock_ms_per_turn,
            max_provider_tokens_per_turn,
            max_consecutive_no_progress_windows: 3,
        }
    }

    fn checkpoint_payload(
        window_index: u32,
        agent_round_count: u32,
        succeeded_count: u32,
        failed_count: u32,
        exhaustion_reason: pioneer_protocol::ExecutionWindowExhaustionReason,
    ) -> pioneer_protocol::ExecutionCheckpointPayload {
        let executed_count = succeeded_count.saturating_add(failed_count);
        pioneer_protocol::build_execution_checkpoint_payload(
            "ws",
            "thr",
            "turn",
            pioneer_protocol::ExecutionCheckpointOriginalRequestSummary {
                input_count: 1,
                text_preview: Some("continue".to_owned()),
                text_truncated: false,
                attachment_count: 0,
                attachment_kinds: Vec::new(),
            },
            pioneer_protocol::ExecutionCheckpointWindowSummary {
                window_id: Some(format!("window_{window_index}")),
                window_index,
                started_at_unix_ms: Some(i64::from(window_index) * 1_000),
                completed_at_unix_ms: Some(i64::from(window_index) * 1_000 + 100),
                agent_round_count,
                tool_call_count: executed_count,
                provider_token_count: Some(10),
                exhaustion_reason: Some(exhaustion_reason),
            },
            pioneer_protocol::ExecutionCheckpointProviderBudgetSummary {
                model: Some("model".to_owned()),
                model_provider: Some("provider".to_owned()),
                agent_round_count,
                tool_call_count: executed_count,
                provider_token_count: Some(10),
                provider_usage_available: true,
                exhaustion_reason: Some(exhaustion_reason),
                exhausted_limit: Some(u64::from(executed_count)),
                exhausted_observed: Some(u64::from(executed_count)),
            },
            pioneer_protocol::ExecutionCheckpointToolSummary {
                requested_count: executed_count,
                executed_count,
                unexecuted_count: 0,
                total_count: executed_count,
                succeeded_count,
                failed_count,
                in_progress_count: 0,
                detail_limit: 0,
                details_truncated: false,
                details: Vec::new(),
            },
            Vec::new(),
        )
    }

    #[test]
    fn total_budget_decision_does_not_block_on_unknown_provider_tokens() {
        let usage = TurnExecutionUsageCounters {
            total_windows: 1,
            total_tool_calls: 4,
            total_wall_clock_ms: 500,
            total_provider_tokens: 10_000,
            provider_token_usage_unknown: true,
            consecutive_no_progress_windows: 0,
        };

        assert_eq!(
            decide_execution_window_total_budget(
                &usage,
                &total_budget(4, 100, Some(50_000), Some(10))
            ),
            ExecutionWindowTotalBudgetDecision::Continue {
                next_window_index: 2
            }
        );
    }

    #[test]
    fn default_total_budget_allows_long_running_turns() {
        let usage = TurnExecutionUsageCounters {
            total_windows: 96,
            total_tool_calls: 12_000,
            total_wall_clock_ms: 259_200_000,
            total_provider_tokens: 2_000_000,
            provider_token_usage_unknown: false,
            consecutive_no_progress_windows: 0,
        };

        assert_eq!(
            decide_execution_window_total_budget(
                &usage,
                &pioneer_tools::ExecutionWindowTotalBudgetConfig::default()
            ),
            ExecutionWindowTotalBudgetDecision::Continue {
                next_window_index: 97
            }
        );
    }

    #[test]
    fn no_progress_accounting_increments_only_for_empty_recovery_windows() {
        let mut usage = TurnExecutionUsageCounters::default();

        usage.observe_checkpoint_payload(&checkpoint_payload(
            1,
            0,
            0,
            0,
            pioneer_protocol::ExecutionWindowExhaustionReason::RuntimeShutdownContinuation,
        ));

        assert_eq!(usage.total_windows, 1);
        assert_eq!(usage.consecutive_no_progress_windows, 1);
    }

    #[test]
    fn durable_progress_resets_no_progress_accounting_even_when_tools_fail() {
        let mut usage = TurnExecutionUsageCounters::default();

        usage.observe_checkpoint_payload(&checkpoint_payload(
            1,
            0,
            0,
            0,
            pioneer_protocol::ExecutionWindowExhaustionReason::ProviderFailureContinuation,
        ));
        usage.observe_checkpoint_payload(&checkpoint_payload(
            2,
            1,
            0,
            3,
            pioneer_protocol::ExecutionWindowExhaustionReason::RuntimeShutdownContinuation,
        ));

        assert_eq!(usage.total_windows, 2);
        assert_eq!(usage.consecutive_no_progress_windows, 0);
    }

    #[test]
    fn total_budget_rejections_keep_limit_kind_usage_and_reason() {
        for (case, (usage, budget), kind, windows, calls, reason) in [
            (
                "total_budget_decision_blocks_at_max_windows",
                {
                    let usage = TurnExecutionUsageCounters {
                        total_windows: 3,
                        total_tool_calls: 2,
                        total_wall_clock_ms: 100,
                        total_provider_tokens: 0,
                        provider_token_usage_unknown: false,
                        consecutive_no_progress_windows: 0,
                    };
                    (usage, total_budget(3, 12, Some(10_000), None))
                },
                ExecutionWindowTotalBudgetBlockKind::MaxWindows,
                3,
                2,
                "limit=3, observed=3",
            ),
            (
                "total_budget_decision_blocks_on_total_tool_calls",
                {
                    let usage = TurnExecutionUsageCounters {
                        total_windows: 1,
                        total_tool_calls: 12,
                        total_wall_clock_ms: 100,
                        total_provider_tokens: 0,
                        provider_token_usage_unknown: false,
                        consecutive_no_progress_windows: 0,
                    };
                    (usage, total_budget(4, 12, Some(10_000), None))
                },
                ExecutionWindowTotalBudgetBlockKind::MaxToolCalls,
                1,
                12,
                "max_total_tool_calls_per_turn",
            ),
            (
                "total_budget_decision_blocks_on_total_wall_clock",
                {
                    let usage = TurnExecutionUsageCounters {
                        total_windows: 2,
                        total_tool_calls: 4,
                        total_wall_clock_ms: 5_000,
                        total_provider_tokens: 0,
                        provider_token_usage_unknown: false,
                        consecutive_no_progress_windows: 0,
                    };
                    (usage, total_budget(4, 100, Some(5_000), None))
                },
                ExecutionWindowTotalBudgetBlockKind::MaxWallClockMs,
                2,
                4,
                "max_total_wall_clock_ms_per_turn",
            ),
            (
                "total_budget_decision_blocks_on_known_provider_tokens",
                {
                    let usage = TurnExecutionUsageCounters {
                        total_windows: 2,
                        total_tool_calls: 4,
                        total_wall_clock_ms: 500,
                        total_provider_tokens: 10_000,
                        provider_token_usage_unknown: false,
                        consecutive_no_progress_windows: 0,
                    };
                    (usage, total_budget(4, 100, Some(50_000), Some(10_000)))
                },
                ExecutionWindowTotalBudgetBlockKind::MaxProviderTokens,
                2,
                4,
                "max_total_provider_tokens_per_turn",
            ),
            (
                "total_budget_decision_blocks_on_consecutive_no_progress_windows",
                {
                    let usage = TurnExecutionUsageCounters {
                        total_windows: 3,
                        total_tool_calls: 0,
                        total_wall_clock_ms: 300,
                        total_provider_tokens: 0,
                        provider_token_usage_unknown: true,
                        consecutive_no_progress_windows: 3,
                    };

                    let mut budget = total_budget(8, 100, Some(10_000), None);
                    budget.max_consecutive_no_progress_windows = 3;
                    (usage, budget)
                },
                ExecutionWindowTotalBudgetBlockKind::MaxConsecutiveNoProgressWindows,
                3,
                0,
                "max_consecutive_no_progress_windows",
            ),
        ] {
            let ExecutionWindowTotalBudgetDecision::Block(block) =
                decide_execution_window_total_budget(&usage, &budget)
            else {
                panic!("{case}: expected block");
            };
            assert_eq!(block.kind, kind, "{case}");
            assert_eq!(block.total_windows, windows, "{case}");
            assert_eq!(block.total_tool_calls, calls, "{case}");
            assert!(block.reason.contains(reason), "{case}: {}", block.reason);
        }
    }
}
