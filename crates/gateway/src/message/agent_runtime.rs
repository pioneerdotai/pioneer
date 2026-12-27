use super::cli_runtime::CLIRuntimeObservationGapReconciliation;
use super::turn_handlers::CliRuntimeRecoveryStartFailure;
use super::*;
use crate::patch_history_observer::{PostgresPatchObserver, reserve_patch_history_capacity};
use anyhow::{Context, Result, bail};
use futures_util::{FutureExt, StreamExt};
use pioneer_observability::closing::{Closing, Fact, Phase};
use pioneer_observability::{
    GatewayMarkdownMessageMetric, GatewayMarkdownMessageOutcome, GatewayMarkdownOutcome,
    GatewayMarkdownStage, GatewayMarkdownStageMetric, GatewayMarkdownStreamKind,
    record_gateway_markdown_message, record_gateway_markdown_stage,
};
use pioneer_tools::apply_patch::history::{
    AppliedPatchDelta, AppliedPatchRecord, PatchHistoryProvenance, PostgresAppliedPatchStore,
    PostgresCommitIntentStore, SnapshotDomain, StoredPatchRecord, TurnDiffAuthority,
    TurnFilesystemCoverage, TurnFilesystemMutationSource,
};
use sha2::{Digest, Sha256};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Instant;
const TITLE_JOB_MAX_ATTEMPTS: u32 = 3;
const TITLE_JOB_BASE_BACKOFF_MS: u64 = 200;
const TITLE_JOB_MAX_JITTER_MS: u64 = 250;

// Two bits per consumer: kicks publish pending before trying to own running.
// SeqCst gives the release/recheck handshake one order across both bits.
#[derive(Default)]
pub(super) struct NativeTurnEventDeliveryWake {
    pub(super) running: AtomicBool,
    pending: AtomicBool,
    deadline_wake: tokio::sync::Notify,
    #[cfg(test)]
    pub(super) claim_barrier: super::compaction_background::CompletedHistoryPreparationBarrier,
    #[cfg(test)]
    pub(super) handoff_barrier: super::compaction_background::CompletedHistoryPreparationBarrier,
}

#[derive(Default)]
pub(super) struct NativeTurnEventDeliveryWorkers {
    pub(super) live: Arc<NativeTurnEventDeliveryWake>,
    pub(super) episodic: Arc<NativeTurnEventDeliveryWake>,
    pub(super) tasks: tokio_util::task::TaskTracker,
    pub(super) shutdown: tokio_util::sync::CancellationToken,
    // Admission and close are synchronous; shutdown cannot miss a late spawn.
    pub(super) admission: std::sync::Mutex<()>,
}

struct NativeTurnEventDeliveryGuard {
    wake: Arc<NativeTurnEventDeliveryWake>,
    owned: bool,
    recovery: pioneer_postgres_pools::WorkSignal,
}

impl NativeTurnEventDeliveryGuard {
    fn acquire(
        wake: Arc<NativeTurnEventDeliveryWake>,
        recovery: pioneer_postgres_pools::WorkSignal,
    ) -> Option<Self> {
        wake.running
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .ok()?;
        Some(Self {
            wake,
            owned: true,
            recovery,
        })
    }

    fn release(&mut self) {
        // Disarm before publishing availability: Drop must never reset a
        // replacement owner's running bit, including after a failed reacquire.
        self.owned = false;
        self.wake.running.store(false, Ordering::SeqCst);
    }

    fn reacquire_if_pending(&mut self) -> bool {
        // A replacement may already be running. Do not consume its wake.
        if !self.wake.pending.load(Ordering::SeqCst) {
            return false;
        }
        self.owned = self
            .wake
            .running
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok();
        self.owned
    }
}

impl Drop for NativeTurnEventDeliveryGuard {
    fn drop(&mut self) {
        if self.owned {
            // Panic/cancellation retains a wake for recovery. Durable claims
            // remain leased; neither cancellation nor this bit ACKs an effect.
            self.wake.pending.store(true, Ordering::SeqCst);
            self.release();
            self.recovery.notify();
        }
    }
}

#[derive(Debug)]
pub(super) struct NativeTerminalEffectDispatchOutcome {
    pub count: u64,
    pub storage_failed: bool,
}

fn hook_error_metadata_text<'a>(
    error: &'a pioneer_hooks::HookRunErrorSummary,
    key: &str,
) -> Option<&'a str> {
    error
        .metadata
        .iter()
        .find(|(metadata_key, _)| metadata_key.as_str() == key)
        .map(|(_, value)| value.as_str())
}

fn hook_error_metadata_i64(error: &pioneer_hooks::HookRunErrorSummary, key: &str) -> Option<i64> {
    error
        .metadata
        .iter()
        .find(|(metadata_key, _)| metadata_key.as_str() == key)
        .and_then(|(_, value)| value.parse().ok())
}

fn native_terminal_effect_retry_delay_secs(
    attempt_count: u16,
    memory_post_turn_extractor: bool,
    retry_after_ms: Option<i64>,
) -> i64 {
    const MEMORY_RETRY_DELAYS_SECS: [i64; 7] = [5, 30, 120, 600, 1_800, 7_200, 21_600];
    let policy_delay = if memory_post_turn_extractor {
        let index = usize::from(attempt_count.saturating_sub(1))
            .min(MEMORY_RETRY_DELAYS_SECS.len().saturating_sub(1));
        MEMORY_RETRY_DELAYS_SECS[index]
    } else {
        let exponent = u32::from(attempt_count.saturating_sub(1)).min(8);
        1_i64.checked_shl(exponent).unwrap_or(256).min(300)
    };
    let provider_delay = retry_after_ms
        .unwrap_or_default()
        .max(0)
        .saturating_add(999)
        .saturating_div(1_000);
    policy_delay.max(provider_delay)
}

fn remove_agent_listener_task_if_generation(
    listeners: &mut HashMap<String, AgentListenerTask>,
    thread_id: &str,
    listener_generation: u64,
) -> bool {
    let owned = listeners
        .get(thread_id)
        .is_some_and(|listener| listener.listener_generation == listener_generation);
    if owned {
        listeners.remove(thread_id);
    }
    owned
}

async fn abort_agent_listener_task_and_wait(mut listener: AgentListenerTask) -> Result<()> {
    listener.handle.abort();
    if tokio::time::timeout(std::time::Duration::from_secs(2), &mut listener.handle)
        .await
        .is_err()
    {
        bail!("stale native durable listener did not stop within its replacement deadline");
    }
    Ok(())
}

enum TitleAttemptOutcome {
    Succeeded,
    EmptyTitle,
}

#[derive(Clone)]
pub(super) struct ParentTimelineTarget {
    workspace_id: String,
    parent_thread_id: String,
    parent_turn_id: String,
    child_turn_id: String,
}

fn tool_display_text(display: &pioneer_protocol::ToolDisplayPayload) -> Option<String> {
    match display {
        pioneer_protocol::ToolDisplayPayload::Shell {
            aggregated_output,
            stdout,
            stderr,
            ..
        } => aggregated_output
            .clone()
            .or_else(|| stdout.clone())
            .or_else(|| stderr.clone()),
        pioneer_protocol::ToolDisplayPayload::Summary(summary) => {
            let mut lines = Vec::new();
            if !summary.title.trim().is_empty() {
                lines.push(summary.title.clone());
            }
            lines.extend(
                summary
                    .lines
                    .iter()
                    .filter(|line| !line.trim().is_empty())
                    .cloned(),
            );
            (!lines.is_empty()).then(|| lines.join("\n"))
        }
        pioneer_protocol::ToolDisplayPayload::Progress { stage, .. } => Some(stage.clone()),
        pioneer_protocol::ToolDisplayPayload::Hidden => None,
    }
}

pub(super) fn thread_episodic_index_wakeup_after_commit(item: &pioneer_protocol::TurnItem) -> bool {
    !matches!(item, pioneer_protocol::TurnItem::UserMessage { .. })
}

fn now_db_timestamp() -> sea_orm::entity::prelude::DateTimeWithTimeZone {
    chrono::Utc::now().fixed_offset()
}

fn db_timestamp_from_unix_ms(value: i64) -> sea_orm::entity::prelude::DateTimeWithTimeZone {
    chrono::DateTime::<chrono::Utc>::from_timestamp_millis(value)
        .map(|timestamp| timestamp.fixed_offset())
        .unwrap_or_else(now_db_timestamp)
}

fn turn_llm_context_delivery_key(parts: &[&str]) -> String {
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update(part.as_bytes());
        hasher.update([0]);
    }
    hex::encode(hasher.finalize())
}

async fn native_patch_history_from_item(
    item: &pioneer_protocol::TurnItem,
) -> Result<Option<(AppliedPatchRecord, [u8; 32], AppliedPatchDelta)>> {
    let pioneer_protocol::TurnItem::FileChange {
        tool_name,
        storage: pioneer_protocol::ToolStoragePayload::Metadata { metadata },
        ..
    } = item
    else {
        return Ok(None);
    };
    if tool_name != "apply_patch" {
        return Ok(None);
    }
    let metadata_json = metadata.to_json();
    let Some(history) = metadata_json.get("patchHistory") else {
        return Ok(None);
    };
    let Some(record) = history.get("record") else {
        return Err(anyhow::anyhow!(
            "native apply_patch history metadata is missing its record"
        ));
    };
    let record: AppliedPatchRecord =
        serde_json::from_value(record.clone()).context("decode native applied patch record")?;
    let fingerprint_text = history
        .get("plan_fingerprint")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("native apply_patch history is missing plan fingerprint"))?;
    let fingerprint_bytes =
        hex::decode(fingerprint_text).context("decode native apply_patch plan fingerprint")?;
    let plan_fingerprint: [u8; 32] = fingerprint_bytes
        .try_into()
        .map_err(|_| anyhow::anyhow!("native apply_patch plan fingerprint must be 32 bytes"))?;
    // Exact committed bytes are never copied into the model-visible tool
    // result or the durable turn item.  The gateway reads the durable intent
    // progress below; older/in-process envelopes may still carry a delta, so
    // accept it when present and otherwise use an empty marker for fallback.
    let mut delta = history
        .get("delta")
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .context("decode native applied patch delta")?
        .unwrap_or_else(AppliedPatchDelta::empty);
    // The durable record intentionally contains only content-addressed
    // references.  During the same process, the tool runtime can hand the
    // exact committed prefix to the lifecycle consumer through its bounded
    // registry; this avoids copying source bytes through protocol items while
    // still preserving partial-step history. After restart the PostgreSQL intent
    // recovery plan remains the authoritative fallback.
    if let Some((_, committed_changes)) =
        pioneer_tools::native_patch_history_record(&record.identity).await
    {
        if !committed_changes.is_empty() {
            delta = AppliedPatchDelta::from_changes(committed_changes);
        }
    }
    Ok(Some((record, plan_fingerprint, delta)))
}

fn native_patch_call_id(item: &pioneer_protocol::TurnItem) -> Option<&str> {
    let pioneer_protocol::TurnItem::FileChange { id, tool_name, .. } = item else {
        return None;
    };
    (tool_name == "apply_patch").then_some(id.as_str())
}

fn is_known_read_only_filesystem_tool(tool_name: &str) -> bool {
    matches!(
        tool_name,
        "read_file" | "list_dir" | "grep" | "search_files" | "web_search" | "web_fetch"
    )
}

fn execution_window_started_metadata(runtime_window_id: &str) -> serde_json::Value {
    serde_json::json!({
        "runtimeWindowId": runtime_window_id,
    })
}

fn execution_window_exhausted_metadata(
    runtime_window_id: &str,
    limit: u64,
    observed: u64,
    reason: &str,
) -> serde_json::Value {
    serde_json::json!({
        "runtimeWindowId": runtime_window_id,
        "limit": limit,
        "observed": observed,
        "reason": reason,
    })
}

fn execution_window_blocked_metadata(
    runtime_window_id: &str,
    total_windows: u32,
    total_tool_calls: u32,
    reason: &str,
) -> serde_json::Value {
    serde_json::json!({
        "runtimeWindowId": runtime_window_id,
        "totalWindows": total_windows,
        "totalToolCalls": total_tool_calls,
        "reason": reason,
    })
}

fn execution_window_terminal_metadata(
    previous: &serde_json::Value,
    status: pioneer_protocol::ExecutionWindowStatus,
    reason: Option<&str>,
) -> serde_json::Value {
    let mut metadata = previous.as_object().cloned().unwrap_or_default();
    let status_label = match status {
        pioneer_protocol::ExecutionWindowStatus::Completed => "completed",
        pioneer_protocol::ExecutionWindowStatus::Failed => "failed",
        pioneer_protocol::ExecutionWindowStatus::Running => "running",
        pioneer_protocol::ExecutionWindowStatus::Exhausted => "exhausted",
        pioneer_protocol::ExecutionWindowStatus::Checkpointed => "checkpointed",
        pioneer_protocol::ExecutionWindowStatus::Continued => "continued",
        pioneer_protocol::ExecutionWindowStatus::Interrupted => "interrupted",
        pioneer_protocol::ExecutionWindowStatus::Blocked => "blocked",
    };
    metadata.insert(
        "terminalStatus".to_owned(),
        serde_json::Value::String(status_label.to_owned()),
    );
    metadata.insert(
        "terminalSource".to_owned(),
        serde_json::Value::String("turn_terminal_event".to_owned()),
    );
    if let Some(reason) = reason
        && !reason.trim().is_empty()
    {
        metadata.insert(
            "terminalReason".to_owned(),
            serde_json::Value::String(reason.to_owned()),
        );
    }
    serde_json::Value::Object(metadata)
}

fn execution_window_is_active_for_terminal_close(
    status: pioneer_protocol::ExecutionWindowStatus,
) -> bool {
    matches!(
        status,
        pioneer_protocol::ExecutionWindowStatus::Running
            | pioneer_protocol::ExecutionWindowStatus::Checkpointed
    )
}

fn execution_checkpoint_kind_from_wire(
    value: &str,
) -> Option<pioneer_crud::TurnExecutionCheckpointKind> {
    match value {
        "window_exhausted" => Some(pioneer_crud::TurnExecutionCheckpointKind::WindowExhausted),
        "turn_blocked" => Some(pioneer_crud::TurnExecutionCheckpointKind::TurnBlocked),
        "startup_recovery" => Some(pioneer_crud::TurnExecutionCheckpointKind::StartupRecovery),
        _ => None,
    }
}

fn durable_event_thread_id(event: &AgentDurableEvent) -> Option<&str> {
    match event {
        AgentDurableEvent::PromptManifestCompiled { thread_id, .. }
        | AgentDurableEvent::TurnSkillsResolved { thread_id, .. }
        | AgentDurableEvent::TurnCapabilitiesResolved { thread_id, .. }
        | AgentDurableEvent::SkillAuditEvents { thread_id, .. }
        | AgentDurableEvent::TurnLlmContextAppended { thread_id, .. }
        | AgentDurableEvent::ProviderUsageSnapshot { thread_id, .. }
        | AgentDurableEvent::TurnProviderHistoryAppended { thread_id, .. }
        | AgentDurableEvent::ProviderFailureDetected { thread_id, .. }
        | AgentDurableEvent::RecoveryAttemptSucceeded { thread_id, .. }
        | AgentDurableEvent::TurnCompleted { thread_id, .. }
        | AgentDurableEvent::TurnFailed { thread_id, .. }
        | AgentDurableEvent::TurnBlocked { thread_id, .. }
        | AgentDurableEvent::TurnInterrupted { thread_id, .. } => Some(thread_id.as_str()),
        AgentDurableEvent::NativeCancellationContextPrepared { preparation, .. }
        | AgentDurableEvent::NativeTerminalEffectsPrepared { preparation } => {
            Some(preparation.thread_id.as_str())
        }
        AgentDurableEvent::TurnPermissionAudit { event } => Some(event.thread_id.as_str()),
        AgentDurableEvent::ToolOutputRecorded { notification, .. } => {
            Some(notification.thread_id.as_str())
        }
        AgentDurableEvent::ItemStarted { notification } => Some(notification.thread_id.as_str()),
        AgentDurableEvent::ItemCompleted { notification }
        | AgentDurableEvent::TurnFinalizationPrepared { notification, .. } => {
            Some(notification.thread_id.as_str())
        }
        AgentDurableEvent::ItemToolRetryScheduled { notification } => {
            Some(notification.thread_id.as_str())
        }
        AgentDurableEvent::ItemToolRetryResolved { notification } => {
            Some(notification.thread_id.as_str())
        }
        AgentDurableEvent::ItemToolRetryExhausted { notification } => {
            Some(notification.thread_id.as_str())
        }
        AgentDurableEvent::TurnToolLoopBudgetExceeded { notification } => {
            Some(notification.thread_id.as_str())
        }
        AgentDurableEvent::TurnExecutionWindowStarted { notification } => {
            Some(notification.thread_id.as_str())
        }
        AgentDurableEvent::TurnExecutionWindowExhausted { notification } => {
            Some(notification.thread_id.as_str())
        }
        AgentDurableEvent::TurnExecutionWindowCheckpointed { notification, .. } => {
            Some(notification.thread_id.as_str())
        }
        AgentDurableEvent::TurnExecutionWindowContinued { notification } => {
            Some(notification.thread_id.as_str())
        }
        AgentDurableEvent::TurnExecutionWindowBlocked { notification } => {
            Some(notification.thread_id.as_str())
        }
        AgentDurableEvent::TaskEvent { .. } | AgentDurableEvent::ThreadLineageCreated { .. } => {
            None
        }
    }
}

fn durable_event_turn_id(event: &AgentDurableEvent) -> Option<&str> {
    match event {
        AgentDurableEvent::PromptManifestCompiled { turn_id, .. }
        | AgentDurableEvent::TurnSkillsResolved { turn_id, .. }
        | AgentDurableEvent::TurnCapabilitiesResolved { turn_id, .. }
        | AgentDurableEvent::SkillAuditEvents { turn_id, .. }
        | AgentDurableEvent::TurnLlmContextAppended { turn_id, .. }
        | AgentDurableEvent::ProviderUsageSnapshot { turn_id, .. }
        | AgentDurableEvent::TurnProviderHistoryAppended { turn_id, .. }
        | AgentDurableEvent::ProviderFailureDetected { turn_id, .. }
        | AgentDurableEvent::RecoveryAttemptSucceeded { turn_id, .. }
        | AgentDurableEvent::TurnCompleted { turn_id, .. }
        | AgentDurableEvent::TurnFailed { turn_id, .. }
        | AgentDurableEvent::TurnBlocked { turn_id, .. }
        | AgentDurableEvent::TurnInterrupted { turn_id, .. } => Some(turn_id.as_str()),
        AgentDurableEvent::NativeCancellationContextPrepared { preparation, .. }
        | AgentDurableEvent::NativeTerminalEffectsPrepared { preparation } => {
            Some(preparation.turn_id.as_str())
        }
        AgentDurableEvent::TurnPermissionAudit { event } => Some(event.turn_id.as_str()),
        AgentDurableEvent::ToolOutputRecorded { notification, .. } => {
            Some(notification.turn_id.as_str())
        }
        AgentDurableEvent::ItemStarted { notification } => Some(notification.turn_id.as_str()),
        AgentDurableEvent::ItemCompleted { notification }
        | AgentDurableEvent::TurnFinalizationPrepared { notification, .. } => {
            Some(notification.turn_id.as_str())
        }
        AgentDurableEvent::ItemToolRetryScheduled { notification } => {
            Some(notification.turn_id.as_str())
        }
        AgentDurableEvent::ItemToolRetryResolved { notification } => {
            Some(notification.turn_id.as_str())
        }
        AgentDurableEvent::ItemToolRetryExhausted { notification } => {
            Some(notification.turn_id.as_str())
        }
        AgentDurableEvent::TurnToolLoopBudgetExceeded { notification } => {
            Some(notification.turn_id.as_str())
        }
        AgentDurableEvent::TurnExecutionWindowStarted { notification } => {
            Some(notification.turn_id.as_str())
        }
        AgentDurableEvent::TurnExecutionWindowExhausted { notification } => {
            Some(notification.turn_id.as_str())
        }
        AgentDurableEvent::TurnExecutionWindowCheckpointed { notification, .. } => {
            Some(notification.turn_id.as_str())
        }
        AgentDurableEvent::TurnExecutionWindowContinued { notification } => {
            Some(notification.turn_id.as_str())
        }
        AgentDurableEvent::TurnExecutionWindowBlocked { notification } => {
            Some(notification.turn_id.as_str())
        }
        AgentDurableEvent::TaskEvent { .. } | AgentDurableEvent::ThreadLineageCreated { .. } => {
            None
        }
    }
}

fn native_lifecycle_event_metric(
    event: &AgentDurableEvent,
) -> Option<(
    pioneer_observability::NativeLifecycleStage,
    pioneer_observability::NativeLifecycleOutcome,
)> {
    use pioneer_observability::{NativeLifecycleOutcome as Outcome, NativeLifecycleStage as Stage};
    match event {
        AgentDurableEvent::ItemToolRetryScheduled { .. } => {
            Some((Stage::ToolRetry, Outcome::Started))
        }
        AgentDurableEvent::ItemToolRetryResolved { .. } => {
            Some((Stage::ToolRetry, Outcome::Recovered))
        }
        AgentDurableEvent::ItemToolRetryExhausted { .. } => {
            Some((Stage::ToolRetry, Outcome::Exhausted))
        }
        AgentDurableEvent::NativeTerminalEffectsPrepared { .. } => {
            Some((Stage::Terminalization, Outcome::Started))
        }
        AgentDurableEvent::TurnCompleted { .. } => Some((Stage::Turn, Outcome::Succeeded)),
        AgentDurableEvent::TurnFailed { .. } => Some((Stage::Turn, Outcome::Failed)),
        AgentDurableEvent::TurnBlocked { .. } => Some((Stage::Turn, Outcome::Blocked)),
        AgentDurableEvent::TurnInterrupted { .. } => Some((Stage::Turn, Outcome::Interrupted)),
        _ => None,
    }
}

fn terminal_durable_event_turn_id(event: &AgentDurableEvent) -> Option<&str> {
    match event {
        AgentDurableEvent::TurnCompleted { turn_id, .. }
        | AgentDurableEvent::TurnFailed { turn_id, .. }
        | AgentDurableEvent::TurnBlocked { turn_id, .. }
        | AgentDurableEvent::TurnInterrupted { turn_id, .. } => Some(turn_id.as_str()),
        _ => None,
    }
}

fn terminal_durable_event_status(event: &AgentDurableEvent) -> Option<TurnStatus> {
    match event {
        AgentDurableEvent::TurnCompleted { .. } => Some(TurnStatus::Completed),
        AgentDurableEvent::TurnFailed { .. } => Some(TurnStatus::Failed),
        AgentDurableEvent::TurnBlocked { .. } => Some(TurnStatus::Blocked),
        AgentDurableEvent::TurnInterrupted { .. } => Some(TurnStatus::Interrupted),
        _ => None,
    }
}

fn confirm_owned_cancellation_lookup(
    result: anyhow::Result<bool>,
) -> Result<bool, DurableCommitRejection> {
    result.map_err(classify_native_preparation_error)
}

#[derive(Debug)]
struct NativeTurnControlTransitionPending;
impl std::fmt::Display for NativeTurnControlTransitionPending {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("native Turn terminal transition is awaiting its durable outcome")
    }
}
impl std::error::Error for NativeTurnControlTransitionPending {}

fn classify_native_preparation_error(error: anyhow::Error) -> DurableCommitRejection {
    if error
        .downcast_ref::<pioneer_crud::UnactivatedTurnPhaseChanged>()
        .is_some()
    {
        return DurableCommitRejection::permanent(
            "execution_generation_changed",
            "Stop source ownership or generation changed",
        );
    }
    if pioneer_crud::turn_event_was_appended_before_error(&error) {
        return DurableCommitRejection::retryable(
            "native_terminal_projection_pending",
            "accepted Stop is waiting for canonical projection",
        );
    }
    if error
        .downcast_ref::<NativeTurnControlTransitionPending>()
        .is_some()
    {
        return DurableCommitRejection::retryable(
            "native_terminal_transition_pending",
            "native Turn control is waiting for a terminal commit or rollback",
        );
    }
    if error
        .downcast_ref::<pioneer_crud::NativeCancellationContextUnavailable>()
        .is_some()
    {
        return DurableCommitRejection::permanent(
            "cancellation_context_missing",
            "required immutable native cancellation context is unavailable",
        );
    }
    if pioneer_postgres_pools::is_anyhow_database_transient_access(&error) {
        DurableCommitRejection::retryable(
            "storage_temporarily_unavailable",
            "native preparation could not access storage",
        )
    } else {
        DurableCommitRejection::permanent(
            "native_preparation_rejected",
            "native immutable preparation was rejected",
        )
    }
}

fn classify_durable_commit_guard_error(
    event: &AgentDurableEvent,
    error: &anyhow::Error,
) -> Result<bool, DurableCommitRejection> {
    if let Some(not_in_progress) =
        error.downcast_ref::<crate::authorization::ExecutionTurnNotInProgress>()
        && terminal_durable_event_status(event) == Some(not_in_progress.status())
    {
        // The canonical terminal transaction committed, but a later cleanup
        // step or its ACK failed. The durable publish contract is already
        // satisfied; background reconcilers own any remaining cleanup. Do not
        // repeat the terminal write path or weaken the fence for another
        // event/outcome.
        return Ok(true);
    }

    if pioneer_postgres_pools::is_anyhow_database_transient_access(error) {
        Err(DurableCommitRejection::retryable(
            "storage_temporarily_unavailable",
            "durable commit authorization could not access storage",
        ))
    } else {
        Err(DurableCommitRejection::permanent(
            "execution_fenced",
            "durable event no longer has execution authority",
        ))
    }
}

fn tool_result_view_from_protocol(
    payload: pioneer_protocol::ToolResultView,
) -> pioneer_tools::ToolResultView {
    match payload {
        pioneer_protocol::ToolResultView::Text { text, truncated } => {
            pioneer_tools::ToolResultView::Text { text, truncated }
        }
        pioneer_protocol::ToolResultView::Json { value, truncated } => {
            pioneer_tools::ToolResultView::Json { value, truncated }
        }
        pioneer_protocol::ToolResultView::Empty => pioneer_tools::ToolResultView::Empty,
    }
}

fn title_retry_backoff(attempt: u32) -> Duration {
    let exponent = attempt.saturating_sub(1).min(10);
    let base = TITLE_JOB_BASE_BACKOFF_MS.saturating_mul(1_u64 << exponent);
    let jitter = rand::random_range(0..=TITLE_JOB_MAX_JITTER_MS);
    Duration::from_millis(base.saturating_add(jitter))
}

fn normalized_titles_equal(left: &str, right: &str) -> bool {
    summary::normalize_title_for_compare(left) == summary::normalize_title_for_compare(right)
}

#[derive(Debug, Clone, Copy)]
pub(super) enum TurnFailureRecoveryKind {
    TurnDispatch,
    ExecutionWindowContinuation,
    ArtifactFinalization,
    TaskDispatch,
    RuntimeFailure,
    ObservationGap,
}

impl TurnFailureRecoveryKind {
    const fn trigger(self) -> pioneer_protocol::RecoveryTrigger {
        match self {
            Self::TurnDispatch => pioneer_protocol::RecoveryTrigger::TurnDispatch,
            Self::ExecutionWindowContinuation => {
                pioneer_protocol::RecoveryTrigger::ExecutionWindowContinuation
            }
            Self::ArtifactFinalization => pioneer_protocol::RecoveryTrigger::ArtifactFinalization,
            Self::TaskDispatch => pioneer_protocol::RecoveryTrigger::TaskDispatch,
            Self::RuntimeFailure => pioneer_protocol::RecoveryTrigger::RuntimeFailure,
            Self::ObservationGap => pioneer_protocol::RecoveryTrigger::RuntimeFailure,
        }
    }

    const fn action(self) -> pioneer_protocol::RecoveryAction {
        match self {
            Self::ArtifactFinalization => {
                pioneer_protocol::RecoveryAction::RepairArtifactFinalization
            }
            Self::TurnDispatch
            | Self::ExecutionWindowContinuation
            | Self::TaskDispatch
            | Self::RuntimeFailure => pioneer_protocol::RecoveryAction::RestartTurn,
            Self::ObservationGap => pioneer_protocol::RecoveryAction::RehydrateTurnState,
        }
    }

    const fn label(self) -> &'static str {
        match self {
            Self::TurnDispatch => "turn_dispatch",
            Self::ExecutionWindowContinuation => "execution_window_continuation",
            Self::ArtifactFinalization => "artifact_finalization",
            Self::TaskDispatch => "task_dispatch",
            Self::RuntimeFailure => "runtime_failure",
            Self::ObservationGap => "observation_gap",
        }
    }
}

fn classify_legacy_turn_failure(_error_message: &str) -> TurnFailureRecoveryKind {
    TurnFailureRecoveryKind::RuntimeFailure
}

/// Bootstrap projects the shared messages for the provider. A continuation
/// stores a child-relative manifest and may only reuse validated graph metadata.
pub(super) enum TaskHistorySeed {
    Bootstrap((String, crate::compaction::frozen::PreparedHistory)),
    Continuation((String, crate::compaction::frozen::PreparedHistory)),
}

impl MessageProcessor {
    async fn close_latest_active_execution_window_for_terminal_turn(
        &self,
        turn_id: &str,
        terminal_status: pioneer_protocol::ExecutionWindowStatus,
        terminal_reason: Option<&str>,
    ) -> Result<()> {
        let Some(window) = self
            .crud_store
            .latest_turn_execution_window(turn_id)
            .await?
        else {
            return Ok(());
        };
        if !execution_window_is_active_for_terminal_close(window.status) {
            return Ok(());
        }

        let counts = self
            .crud_store
            .count_turn_execution_window_terminal_items_since(turn_id, window.started_at.clone())
            .await?;
        let now = now_db_timestamp();
        let stats = pioneer_crud::TurnExecutionWindowStatsRecord {
            agent_round_count: window.agent_round_count.max(counts.agent_round_count),
            tool_call_count: window.tool_call_count.max(counts.tool_call_count),
            provider_token_count: window.provider_token_count,
            metadata_json: execution_window_terminal_metadata(
                &window.metadata_json,
                terminal_status,
                terminal_reason,
            ),
            completed_at: now,
            updated_at: now,
        };

        match terminal_status {
            pioneer_protocol::ExecutionWindowStatus::Completed => {
                self.crud_store
                    .mark_turn_execution_window_completed(window.id.as_str(), stats)
                    .await?;
            }
            pioneer_protocol::ExecutionWindowStatus::Failed => {
                self.crud_store
                    .mark_turn_execution_window_failed(window.id.as_str(), stats)
                    .await?;
            }
            pioneer_protocol::ExecutionWindowStatus::Interrupted => {
                self.crud_store
                    .mark_turn_execution_window_interrupted(window.id.as_str(), stats)
                    .await?;
            }
            pioneer_protocol::ExecutionWindowStatus::Blocked => {
                self.crud_store
                    .mark_turn_execution_window_blocked(window.id.as_str(), None, stats)
                    .await?;
            }
            _ => {}
        }

        Ok(())
    }

    async fn parent_timeline_target_for_child_turn(
        &self,
        child_thread_id: &str,
        child_turn_id: &str,
        workspace_id: Option<&str>,
    ) -> Option<ParentTimelineTarget> {
        if let Some(cached) = self
            .parent_timeline_targets
            .lock()
            .await
            .get(child_thread_id)
            .cloned()
        {
            if cached.child_turn_id == child_turn_id {
                return Some(cached);
            }
        }

        match message_future(
            self.crud_store
                .get_task_run_turn_by_turn(child_thread_id, child_turn_id),
        )
        .await
        {
            Ok(Some(task_run_turn)) => {
                if let Ok(Some(lineage)) = message_future(
                    self.crud_store
                        .get_task_thread_lineage(task_run_turn.thread_id.as_str()),
                )
                .await
                {
                    if let Some(parent_turn_id) = lineage.created_by_turn_id {
                        let parent_thread_id = lineage
                            .created_by_thread_id
                            .unwrap_or(lineage.parent_thread_id);
                        let workspace_id = if let Some(workspace_id) = workspace_id {
                            workspace_id.to_owned()
                        } else {
                            match message_future(
                                self.crud_store.get_thread_model(parent_thread_id.as_str()),
                            )
                            .await
                            {
                                Ok(Some(thread)) => thread.workspace_id,
                                Ok(None) => {
                                    match message_future(
                                        self.crud_store
                                            .get_thread_model(task_run_turn.thread_id.as_str()),
                                    )
                                    .await
                                    {
                                        Ok(Some(thread)) => thread.workspace_id,
                                        Ok(None) => return None,
                                        Err(error) => {
                                            warn!(
                                                child_thread_id,
                                                child_turn_id,
                                                error = %format!("{error:#}"),
                                                "failed to load child thread workspace for parent timeline notification"
                                            );
                                            return None;
                                        }
                                    }
                                }
                                Err(error) => {
                                    warn!(
                                        parent_thread_id,
                                        child_thread_id,
                                        child_turn_id,
                                        error = %format!("{error:#}"),
                                        "failed to load parent thread workspace for parent timeline notification"
                                    );
                                    return None;
                                }
                            }
                        };
                        let target = ParentTimelineTarget {
                            workspace_id,
                            parent_thread_id,
                            parent_turn_id,
                            child_turn_id: task_run_turn.turn_id,
                        };
                        self.parent_timeline_targets
                            .lock()
                            .await
                            .insert(child_thread_id.to_owned(), target.clone());
                        return Some(target);
                    }
                }
            }
            Ok(None) => {}
            Err(error) => {
                warn!(
                    child_thread_id,
                    child_turn_id,
                    error = %format!("{error:#}"),
                    "failed to load task run turn for parent timeline notification"
                );
            }
        }

        None
    }

    pub(super) async fn ensure_agent_listener_task(&self, thread_id: &str) -> Result<()> {
        let this = self.task_agent_executor.processor_weak().ok();
        #[cfg(test)]
        // Unbound fixtures can move or drop their processor while this task runs.
        // Own a clone rather than borrowing its address across the spawn.
        let test_this = this.is_none().then(|| self.clone());
        #[cfg(not(test))]
        if this.is_none() {
            bail!("task agent executor is not bound");
        }

        // Keep reservation, receiver lease, and handle publication under one
        // lock. Concurrent start/recovery/supervisor callers must observe the
        // same listener rather than letting the loser mistake an already leased
        // healthy receiver for a fatal closed lane.
        let mut listeners = self.agent_listener_tasks.lock().await;
        let current_actor_generation = self
            .agent_manager
            .thread_generation(thread_id)
            .await
            .with_context(|| format!("native actor is missing for thread `{thread_id}`"))?;
        if listeners.get(thread_id).is_some_and(|listener| {
            listener.actor_generation == current_actor_generation && !listener.handle.is_finished()
        }) {
            return Ok(());
        }
        if let Some(stale) = listeners.remove(thread_id) {
            abort_agent_listener_task_and_wait(stale)
                .await
                .with_context(|| {
                    format!("failed to retire stale native listener for thread `{thread_id}`")
                })?;
        }

        let Some((actor_generation, mut durable_receiver)) = self
            .agent_manager
            .take_durable_receiver_with_generation(thread_id)
            .await
        else {
            bail!("native durable listener receiver is already leased for thread `{thread_id}`");
        };
        let listener_generation = self
            .agent_listener_generation
            .fetch_add(1, Ordering::Relaxed);

        let mut live_receiver = self.agent_manager.subscribe_progress(thread_id).await;

        let thread_id_owned = thread_id.to_owned();
        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    durable = durable_receiver.recv() => {
                        let Some(event) = durable else {
                            break;
                        };
                        let terminal_event = terminal_durable_event_turn_id(&event).is_some();
                        let terminal_enqueue_age =
                            durable_receiver.pending_enqueue_age().unwrap_or_default();
                        let projection_started = Instant::now();
                        let work=durable_receiver.pending_work();
                        let closing_correlation = durable_receiver.pending_closing_correlation();
                        let (commit_result, listener_failed) = match AssertUnwindSafe(work.scope_result(closing_correlation.scope(async {
                            if let Some(weak) = &this {
                                let Some(this) = weak.upgrade() else {
                                    return Err(DurableCommitRejection::permanent(
                                        "processor_stopped",
                                        "gateway message processor is no longer available",
                                    ));
                                };
                                let this = this.with_database_class(PostgresWriteClass::Critical);
                                this.commit_leased_durable_agent_event(event, actor_generation).await
                            } else {
                                #[cfg(test)]
                                { test_this.as_ref().expect("test listener owner").commit_leased_durable_agent_event(event, actor_generation).await }
                                #[cfg(not(test))]
                                { Err(DurableCommitRejection::permanent(
                                    "processor_stopped",
                                    "gateway message processor is no longer available",
                                )) }
                            }
                        })))
                        .catch_unwind()
                        .await
                        {
                            Ok(commit_result) => (commit_result, false),
                            Err(_) => {
                                warn!(
                                    thread_id = %thread_id_owned,
                                    "contained panic while projecting durable agent event"
                                );
                                (
                                    Err(DurableCommitRejection::retryable(
                                        "listener_panicked",
                                        "gateway durable event listener panicked",
                                    )),
                                    true,
                                )
                            }
                        };
                        let committed = commit_result.is_ok();
                        if terminal_event {
                            pioneer_observability::record_native_lifecycle_event(
                                pioneer_observability::NativeLifecycleEventMetric {
                                    stage: pioneer_observability::NativeLifecycleStage::TerminalCommit,
                                    outcome: if committed {
                                        pioneer_observability::NativeLifecycleOutcome::Succeeded
                                    } else {
                                        pioneer_observability::NativeLifecycleOutcome::Failed
                                    },
                                    provider_class: pioneer_observability::NativeProviderClass::Api,
                                    elapsed: Some(
                                        terminal_enqueue_age.saturating_add(projection_started.elapsed()),
                                    ),
                                },
                            );
                        }
                        durable_receiver.acknowledge_last(commit_result);
                        if listener_failed {
                            pioneer_observability::record_native_lifecycle_event(
                                pioneer_observability::NativeLifecycleEventMetric {
                                    stage: pioneer_observability::NativeLifecycleStage::DurableCommit,
                                    outcome: pioneer_observability::NativeLifecycleOutcome::Closed,
                                    provider_class: pioneer_observability::NativeProviderClass::Api,
                                    elapsed: None,
                                },
                            );
                            break;
                        }
                    }
                    live = async {
                        match live_receiver.as_mut() {
                            Some(receiver) => Some(receiver.recv().await),
                            None => None,
                        }
                    }, if live_receiver.is_some() => {
                        match live {
                            Some(Ok(event)) => {
                                let work=live_receiver.as_ref().map(|receiver|receiver.pending_work()).unwrap_or_default();
                                if AssertUnwindSafe(work.scope(async {
                                    if let Some(weak) = &this {
                                        let Some(this) = weak.upgrade() else { return; };
                                        let this = this.with_database_class(PostgresWriteClass::Critical);
                                        this.handle_progress_agent_event(event).await;
                                    } else {
                                        #[cfg(test)]
                                        { test_this.as_ref().expect("test listener owner").handle_progress_agent_event(event).await; }
                                    }
                                }))
                                    .catch_unwind()
                                    .await
                                    .is_err()
                                {
                                    warn!(
                                        thread_id = %thread_id_owned,
                                        "contained panic while projecting agent progress event"
                                    );
                                }
                            }
                            Some(Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped))) => {
                                pioneer_observability::record_native_lifecycle_event(
                                    pioneer_observability::NativeLifecycleEventMetric {
                                        stage: pioneer_observability::NativeLifecycleStage::DurableCommit,
                                        outcome: pioneer_observability::NativeLifecycleOutcome::Saturated,
                                        provider_class: pioneer_observability::NativeProviderClass::Api,
                                        elapsed: None,
                                    },
                                );
                                warn!(
                                    thread_id = %thread_id_owned,
                                    skipped,
                                    "agent live progress listener lagged behind and dropped progress events"
                                );
                            }
                            Some(Err(tokio::sync::broadcast::error::RecvError::Closed)) | None => {
                                live_receiver = None;
                            }
                        }
                    }
                }
            }
            if let Some(this) = this.and_then(|weak| weak.upgrade()) {
                let mut listeners = this.agent_listener_tasks.lock().await;
                remove_agent_listener_task_if_generation(
                    &mut listeners,
                    thread_id_owned.as_str(),
                    listener_generation,
                );
            }
        });

        listeners.insert(
            thread_id.to_owned(),
            AgentListenerTask {
                actor_generation,
                listener_generation,
                handle,
            },
        );
        Ok(())
    }

    fn item_type_allows_markdown(item_type: Option<TurnItemType>) -> bool {
        matches!(
            item_type,
            Some(TurnItemType::AgentMessage | TurnItemType::Reasoning | TurnItemType::UserMessage)
        )
    }

    pub(super) fn enrich_turn_item_events_markdown(events: &mut [TurnItemEvent]) {
        let mut buffers: HashMap<(String, String, String), String> = HashMap::new();

        for event in events {
            match &mut event.payload {
                TurnItemEventPayload::ItemStarted {
                    thread_id,
                    turn_id,
                    item,
                    ..
                }
                | TurnItemEventPayload::ItemUpdated {
                    thread_id,
                    turn_id,
                    item,
                    ..
                } => {
                    let key = (
                        thread_id.clone(),
                        turn_id.clone(),
                        item.item_id().to_owned(),
                    );
                    if Self::item_type_allows_markdown(Some(item.item_type())) {
                        let (_, text) = Self::normalize_item_markdown(item);
                        buffers.insert(key, text);
                    } else {
                        buffers.remove(&key);
                    }
                }
                TurnItemEventPayload::ItemDelta {
                    thread_id,
                    turn_id,
                    item_id,
                    delta,
                    payload,
                    markdown,
                    markdown_version,
                    ..
                } => {
                    if Self::is_provider_message_preview(payload.as_ref()) {
                        continue;
                    }
                    // A delta cannot establish its own type or full prefix.
                    // Wait for an allowed lifecycle snapshot in this event set.
                    let key = (thread_id.clone(), turn_id.clone(), item_id.clone());
                    let Some(text) = buffers.get_mut(&key) else {
                        continue;
                    };
                    let full_text = {
                        text.push_str(delta.as_str());
                        text.clone()
                    };

                    if markdown.is_none() {
                        *markdown = Some(markdown::parse_markdown_document(full_text.as_str()));
                    }
                    if markdown.is_some() && markdown_version.is_none() {
                        *markdown_version = Some(MARKDOWN_AST_VERSION);
                    }
                }
                TurnItemEventPayload::ItemCompleted {
                    thread_id,
                    turn_id,
                    item,
                    ..
                } => {
                    Self::normalize_item_markdown(item);
                    buffers.remove(&(
                        thread_id.clone(),
                        turn_id.clone(),
                        item.item_id().to_owned(),
                    ));
                }
                _ => {}
            }
        }
    }

    pub(super) fn force_fail_tool_item(
        mut item: TurnItem,
        error_message: &str,
    ) -> Option<TurnItem> {
        match &mut item {
            TurnItem::CommandExecution {
                status,
                success,
                display,
                storage,
                ..
            }
            | TurnItem::FileChange {
                status,
                success,
                display,
                storage,
                ..
            }
            | TurnItem::WebSearch {
                status,
                success,
                display,
                storage,
                ..
            }
            | TurnItem::WebFetch {
                status,
                success,
                display,
                storage,
                ..
            }
            | TurnItem::Download {
                status,
                success,
                display,
                storage,
                ..
            }
            | TurnItem::DynamicToolCall {
                status,
                success,
                display,
                storage,
                ..
            } => {
                if *status != ToolCallStatus::InProgress {
                    return None;
                }
                *status = ToolCallStatus::Failed;
                *success = Some(false);
                let existing = tool_display_text(display);
                let text = Self::append_recovery_error_to_output(existing, error_message);
                let summary = pioneer_protocol::ToolOutputSummary {
                    title: "Tool failed during recovery".to_owned(),
                    lines: vec![text],
                    metadata: pioneer_protocol::ToolMetadata::from_json(serde_json::json!({
                        "recoveryFailed": true
                    })),
                    truncated: false,
                };
                *display = pioneer_protocol::ToolDisplayPayload::Summary(summary.clone());
                *storage = pioneer_protocol::ToolStoragePayload::Summary(summary);
                Some(item)
            }
            TurnItem::UserMessage { .. }
            | TurnItem::AgentMessage { .. }
            | TurnItem::Reasoning { .. }
            | TurnItem::SystemEvent { .. }
            | TurnItem::Task { .. } => None,
        }
    }

    pub(super) fn append_recovery_error_to_output(
        existing: Option<String>,
        error_message: &str,
    ) -> String {
        const RECOVERY_DISPLAY_MAX_CHARS: usize = 1_800;

        let mut lines = Vec::new();
        if let Some(value) = existing
            && !value.trim().is_empty()
        {
            lines.push(value);
        }
        lines.push(format!("recovery failed: {error_message}"));
        let text = lines.join("\n");
        if text.chars().count() <= RECOVERY_DISPLAY_MAX_CHARS {
            return text;
        }
        text.chars().take(RECOVERY_DISPLAY_MAX_CHARS).collect()
    }

    pub(super) fn normalize_item_markdown(item: &mut TurnItem) -> (String, String) {
        if !Self::item_type_allows_markdown(Some(item.item_type())) {
            return (item.item_id().to_owned(), String::new());
        }
        match item {
            TurnItem::AgentMessage {
                id,
                text,
                markdown,
                markdown_version,
                ..
            } => {
                if markdown.is_none() {
                    *markdown = Some(markdown::parse_markdown_document(text.as_str()));
                }
                if markdown.is_some() && markdown_version.is_none() {
                    *markdown_version = Some(MARKDOWN_AST_VERSION);
                }

                (id.clone(), text.clone())
            }
            TurnItem::UserMessage { id, text, .. } => (id.clone(), text.clone()),
            TurnItem::Reasoning {
                id,
                summary,
                content,
            } => {
                let text = if !content.is_empty() {
                    content.join("\n")
                } else if !summary.is_empty() {
                    summary.join("\n")
                } else {
                    String::new()
                };
                (id.clone(), text)
            }
            _ => (item.item_id().to_owned(), String::new()),
        }
    }

    pub(super) async fn teardown_agent_thread(&self, thread_id: &str) {
        if let Some(listener) = self.agent_listener_tasks.lock().await.remove(thread_id) {
            if let Err(error) = abort_agent_listener_task_and_wait(listener).await {
                warn!(
                    thread_id,
                    error = %format!("{error:#}"),
                    "native durable listener did not stop cleanly during thread teardown"
                );
            }
        }
        self.agent_manager.remove_thread(thread_id).await;
        let prefix = format!("{thread_id}:");
        let removed = {
            let mut buffers = self.agent_message_buffers.lock().await;
            let mut removed = Vec::new();
            buffers.retain(|key, buffer| {
                if key.starts_with(prefix.as_str()) {
                    removed.push(std::mem::take(buffer));
                    false
                } else {
                    true
                }
            });
            removed
        };
        for buffer in removed {
            Self::record_agent_markdown_buffer(
                &buffer,
                buffer.text.len(),
                GatewayMarkdownMessageOutcome::Abandoned,
            );
        }
    }

    pub(super) async fn delete_turn_runtime_snapshot_for_closed_turn(
        &self,
        thread_id: &str,
        turn_id: &str,
        status: &str,
    ) {
        if let Err(error) = self.crud_store.delete_turn_runtime_snapshot(turn_id).await {
            warn!(
                thread_id,
                turn_id,
                status,
                error = %format!("{error:#}"),
                "failed to delete turn_runtime_snapshot row after turn close"
            );
        }
    }

    /// The operation owner supplies the same scoped store used by its runner:
    /// foreground preparation uses ordinary request access, while completed
    /// history workers and reconciliation use Maintenance.
    pub(crate) async fn publish_compaction_lifecycle(
        self: &Arc<Self>,
        lifecycle_store: &pioneer_crud::CrudStore,
        operation: &str,
        generation: u64,
        event: AgentDurableEvent,
    ) -> Result<()> {
        let canonical = match &event {
            AgentDurableEvent::ItemStarted { notification } => {
                pioneer_crud::CanonicalTurnEventPayload::ItemStarted(notification.clone())
            }
            AgentDurableEvent::ItemCompleted { notification } => {
                pioneer_crud::CanonicalTurnEventPayload::ItemCompleted(notification.clone())
            }
            _ => anyhow::bail!("invalid service compaction lifecycle event"),
        };
        let thread = canonical.thread_id().to_owned();
        lifecycle_store
            .compaction_materialize_lifecycle(
                operation,
                generation,
                canonical,
                chrono::Utc::now().timestamp(),
            )
            .await?;
        self.kick_native_turn_event_deliveries();
        self.agent_manager.publish_committed(&thread, event).await;
        Ok(())
    }

    pub(crate) async fn capture_current_context_basis_prepared(
        &self,
        store: &pioneer_crud::CrudStore,
        workspace: &str,
        thread: &str,
        turn: &str,
        excluded_turn: Option<&str>,
    ) -> Result<crate::compaction::frozen::PreparedHistory> {
        self.capture_context_basis_prepared(
            store,
            workspace,
            thread,
            turn,
            excluded_turn,
            false,
            None,
        )
        .await
    }

    pub(crate) async fn capture_running_context_basis_prepared(
        &self,
        store: &pioneer_crud::CrudStore,
        workspace: &str,
        thread: &str,
        turn: &str,
        excluded_turn: Option<&str>,
    ) -> Result<crate::compaction::frozen::PreparedHistory> {
        self.capture_context_basis_prepared(
            store,
            workspace,
            thread,
            turn,
            excluded_turn,
            true,
            None,
        )
        .await
    }

    pub(super) async fn capture_context_basis_prepared(
        &self,
        store: &pioneer_crud::CrudStore,
        workspace: &str,
        thread: &str,
        turn: &str,
        excluded_turn: Option<&str>,
        reuse_runtime: bool,
        task_history: Option<TaskHistorySeed>,
    ) -> Result<crate::compaction::frozen::PreparedHistory> {
        let read_authority =
            pioneer_crud::task_read_authority_revision(&store.database_connection(), false).await?;
        let authority =
            crate::authorization::ExecutionAuthorizationContext::load_for_turn(store, turn).await?;
        anyhow::ensure!(
            authority.workspace_id() == workspace,
            "context authority workspace changed"
        );
        let current = self
            .execution_leases
            .revalidate_context(
                store,
                &authority,
                authority.continuation_action(),
                self.current_authorization_revision().await?,
            )
            .await?;
        if reuse_runtime
            && !authority.is_linked()
            && let Some(snapshot) = store.get_turn_runtime_snapshot(turn).await?
        {
            anyhow::ensure!(
                snapshot.workspace_id == workspace && snapshot.thread_id == thread,
                "accepted runtime destination changed"
            );
            return crate::compaction::frozen::prepare_runtime_history_for_execution(
                store, &snapshot,
            )
            .await;
        }
        if authority.linked_foreground().is_some() {
            authority
                .verify_turn_scope(store, workspace, thread, turn)
                .await?;
            let mut history = crate::compaction::frozen::capture_execution_basis_prepared(
                store,
                workspace,
                thread,
                Some(turn),
                excluded_turn,
                None,
            )
            .await?;
            let binding = store
                .linked_turn_binding(turn)
                .await?
                .context("missing foreground admission")?;
            if !binding.history_owner {
                let launch: pioneer_protocol::linked_tasks::ForegroundLaunch =
                    serde_json::from_str(&binding.admission)?;
                history.linked_context =
                    super::task_agent_executor::linked_delivery_context(launch.context)?;
                // The execution shadow is reused for this child. Only the
                // owner decides which earlier turns are still visible.
                history.messages.retain(|message| {
                    message
                        .provenance
                        .as_ref()
                        .and_then(crate::compaction::frozen::accepted_provenance_source_turn)
                        .as_deref()
                        == Some(turn)
                });
                history
                    .freeze_cli_projection(store, workspace, thread, turn)
                    .await?;
            }
            return Ok(history);
        }
        if let Some(task_id) = authority.linked_task_id() {
            authority
                .verify_turn_scope(store, workspace, thread, turn)
                .await?;
            // A delegated Agent prompt already includes the selected context.
            // A direct Composer launch preserves the original user message and
            // supplies the authorized source history separately.
            anyhow::ensure!(
                store
                    .compaction_child_history_parent(workspace, thread)
                    .await?
                    .is_none(),
                "linked Task has an unexpected local conversation parent"
            );
            let mut history = crate::compaction::frozen::capture_execution_basis_prepared(
                store,
                workspace,
                thread,
                Some(turn),
                excluded_turn,
                None,
            )
            .await?;
            let origin = store
                .linked_task_origin(task_id)
                .await?
                .context("missing linked task source")?;
            let launch: pioneer_protocol::linked_tasks::TaskLaunch =
                serde_json::from_str(&origin.admission)?;
            if launch.composer.is_some() {
                history.linked_context =
                    super::task_agent_executor::linked_delivery_context(launch.context)?;
            }
            return Ok(history);
        }
        if let Some(seed) = task_history {
            let continuation = matches!(&seed, TaskHistorySeed::Continuation(_));
            let (run, mut prepared) = match seed {
                TaskHistorySeed::Bootstrap(history) | TaskHistorySeed::Continuation(history) => {
                    history
                }
            };
            let messages = std::mem::take(&mut prepared.messages);
            if let Some(shared) = crate::compaction::frozen::reuse_task_preparation(
                store, workspace, thread, turn, &run, &messages, prepared,
            )
            .await?
            {
                if continuation {
                    let graphs = shared.checkpoint_graphs;
                    // Reconstruct the child's references and imports with the original code.
                    // Carry only the metadata that was validated during this same preparation.
                    return crate::compaction::frozen::prepare_accepted_task_basis_prepared_seeded(
                        store, workspace, thread, turn, None, graphs,
                    )
                    .await;
                }
                return Ok(shared);
            }
        }
        if reuse_runtime
            && let Some(prepared) = crate::compaction::frozen::prepare_task_history_for_execution(
                store, workspace, thread, turn,
            )
            .await?
        {
            return Ok(prepared);
        }
        let prepared = self
            .capture_authorized_task_basis_prepared(
                store,
                current.principal()?,
                workspace,
                thread,
                Some(turn),
                excluded_turn,
                None,
            )
            .await?;
        anyhow::ensure!(
            prepared.publication.authority == Some(read_authority)
                && u64::try_from(read_authority.policy_generation)?
                    == current.validated_policy_generation(),
            pioneer_crud::compaction::HistoryPreparationChanged(
                "authority changed during history capture"
            )
        );
        Ok(prepared)
    }

    async fn initial_stop_handoff_is_current(
        &self,
        preparation: &pioneer_protocol::NativeTerminalEffectPreparation,
    ) -> Result<bool, DurableCommitRejection> {
        let Some(proof) = self
            .agent_manager
            .initial_cancellation_handoff(preparation)
            .await
        else {
            return Ok(false);
        };
        if proof.2 != self.turn_execution_owner_id.as_ref() {
            return Ok(false);
        }
        let current = self
            .crud_store
            .get_turn_execution(&preparation.turn_id)
            .await
            .map_err(|error| {
                if super::agent_action_tools::agent_start_has_storage_failure(&error) {
                    DurableCommitRejection::retryable(
                        "storage_temporarily_unavailable",
                        "initial Stop source proof could not access storage",
                    )
                } else {
                    classify_native_preparation_error(error)
                }
            })?;
        Ok(current.is_some_and(|owner| {
            owner.owner_id == proof.2
                && owner.owner_generation == proof.3
                && owner.thread_id == preparation.thread_id
                && owner.workspace_id == preparation.workspace_id
                && (owner.status.is_active()
                    || owner.status == pioneer_crud::TurnExecutionStatus::Interrupted)
        }) && self
            .agent_manager
            .initial_cancellation_handoff(preparation)
            .await
            .as_ref()
            == Some(&proof))
    }

    async fn prepare_native_turn_control(
        &self,
        preparation: pioneer_protocol::NativeTerminalEffectPreparation,
        initial_turn: bool,
        foreground: Option<Arc<super::turn_handlers::foreground_start::StartObligation>>,
    ) -> Result<(), DurableCommitRejection> {
        if initial_turn {
            #[cfg(test)]
            self.completed_history_preparation_barrier
                .wait_if_armed(
                    "__native_initial_control_before_registration__",
                    &tokio_util::sync::CancellationToken::new(),
                )
                .await;
            let result = if let Some(entry) = foreground.as_ref() {
                let expected = entry
                    .execution
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                let generation = *entry
                    .actor_generation
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                let source = self.agent_manager.initial_start_receipt(&preparation).await;
                match (expected, generation, source) {
                    (Some(expected), Some(generation), Some(source))
                        if source.actor_generation == generation =>
                    {
                        self.crud_store
                            .confirm_foreground_start_cancellation_context(
                                preparation.clone(),
                                &expected,
                                now_timestamp_secs(),
                            )
                            .await
                    }
                    _ => Err(anyhow::anyhow!(
                        "foreground activation actor retired or cancelled"
                    )),
                }
            } else {
                self.crud_store
                    .persist_native_cancellation_context(
                        preparation.clone(),
                        self.turn_execution_owner_id.as_ref(),
                        now_timestamp_secs(),
                        true,
                    )
                    .await
            };
            let result = match result {
                Err(error) => {
                    // A handed-off initial Stop still owns this registration
                    // publication. Typed storage unavailability cannot become a
                    // permanent refusal before its terminal completion receipt.
                    if super::agent_action_tools::agent_start_has_storage_failure(&error)
                        && self.initial_stop_handoff_is_current(&preparation).await?
                    {
                        #[cfg(test)]
                        self.completed_history_preparation_barrier
                            .wait_if_armed(
                                "__initial_stop_registration_failed__",
                                &tokio_util::sync::CancellationToken::new(),
                            )
                            .await;
                        Err(DurableCommitRejection::retryable(
                            "storage_temporarily_unavailable",
                            "initial native Stop could not register its immutable context",
                        ))
                    } else {
                        Err(classify_native_preparation_error(error))
                    }
                }
                Ok(()) => Ok(()),
            };
            #[cfg(test)]
            if result.is_ok() {
                self.completed_history_preparation_barrier
                    .wait_if_armed(
                        "__native_initial_control_after_registration__",
                        &tokio_util::sync::CancellationToken::new(),
                    )
                    .await;
            }
            if let Some(entry) = foreground {
                // Retryable storage failures retain the obligation; a definitive
                // outcome wakes only this startup, never optional publication.
                if result.is_ok() {
                    entry.activation_result(Ok(()));
                } else if let Err(error) = &result {
                    if !error.is_retryable() {
                        entry.activation_result(Err(format!("{error:?}")));
                    }
                }
            }
            return result;
        }
        // Capture the actor's exact delivery source before any await which can
        // retire it. A late delivery from another run must not fail its successor.
        let recovery = self
            .agent_manager
            .restored_turn_recovery_context(
                &preparation.thread_id,
                &preparation.turn_id,
                &preparation.batch_id,
            )
            .await;
        let execution = if recovery.is_some() {
            self.crud_store
                .get_turn_execution(&preparation.turn_id)
                .await
                .map_err(|_| {
                    DurableCommitRejection::retryable(
                        "native_recovery_source_unavailable",
                        "native recovery start outcome could not be checked",
                    )
                })?
        } else {
            None
        };
        let restored = async {
            self.crud_store
                .persist_native_cancellation_context(
                    preparation.clone(),
                    self.turn_execution_owner_id.as_ref(),
                    now_timestamp_secs(),
                    false,
                )
                .await?;
            let (workspace_id, turn) = self
                .crud_store
                .get_turn(&preparation.thread_id, &preparation.turn_id)
                .await?
                .context("native recovery Turn is missing")?;
            anyhow::ensure!(
                workspace_id == preparation.workspace_id
                    && turn.id == preparation.turn_id
                    && turn.status == TurnStatus::InProgress,
                "native recovery Turn scope or status changed"
            );
            self.ensure_runtime_turn_loaded_for_lifecycle(
                &preparation.workspace_id,
                &preparation.thread_id,
                &turn,
            )
            .await?;
            let thread = self
                .thread_manager
                .thread_get(&preparation.thread_id)
                .await
                .context("native recovery thread is not loaded")?;
            anyhow::ensure!(
                thread.workspace_id == preparation.workspace_id,
                "native recovery thread workspace changed"
            );
            let status = thread
                .turns
                .iter()
                .find(|turn| turn.id == preparation.turn_id)
                .context("native recovery Turn is not loaded")?
                .status;
            // A terminal in memory may still roll back. Confirm durable fences
            // before asking the existing delivery loop to retry this preparation.
            if status != TurnStatus::InProgress {
                self.defer_native_turn_control_transition(&preparation)
                    .await?;
            }
            if !self
                .foreground_starts
                .pending(&preparation.thread_id, &preparation.turn_id)
            {
                self.send_notification_to_thread_subscribers(
                    &preparation.thread_id,
                    events::THREAD_UPDATED,
                    &ThreadUpdatedNotification {
                        thread,
                        placement: None,
                    },
                )
                .await;
            }
            #[cfg(test)]
            self.completed_history_preparation_barrier
                .wait_if_armed(
                    "__native_recovery_before_control_ack__",
                    &tokio_util::sync::CancellationToken::new(),
                )
                .await;

            // Fanout holds no database capacity and can yield to cancellation.
            // Revalidate continuation authority and the writer fence afterwards,
            // before returning the ACK that admits provider/tool execution.
            self.guard_execution_commit(&preparation.turn_id).await?;
            if let (Some(recovery), Some(execution)) = (recovery.as_ref(), execution.as_ref()) {
                self.crud_store
                    .confirm_native_recovery_cancellation_context(
                        preparation.clone(),
                        execution,
                        recovery,
                        self.turn_execution_owner_id.as_ref(),
                        now_timestamp_secs(),
                    )
                    .await?;
            } else {
                self.crud_store
                    .persist_native_cancellation_context(
                        preparation.clone(),
                        self.turn_execution_owner_id.as_ref(),
                        now_timestamp_secs(),
                        false,
                    )
                    .await?;
            }
            let (workspace_id, current) = self
                .thread_manager
                .turn_get(&preparation.thread_id, &preparation.turn_id)
                .await
                .context("native recovery Turn disappeared before ACK")?;
            anyhow::ensure!(
                workspace_id == preparation.workspace_id,
                "native recovery Turn workspace changed before ACK"
            );
            if current.status != TurnStatus::InProgress {
                self.defer_native_turn_control_transition(&preparation)
                    .await?;
            }
            Ok::<_, anyhow::Error>(())
        }
        .await;
        if let Err(error) = restored {
            // An accepted terminal event fences execution even before projection,
            // but only the projected durable Turn confirms a snapshot for fanout.
            // Conflicting provisional state is left to rollback and existing delivery.
            self.synchronize_projected_native_terminal_turn(
                &preparation.workspace_id,
                &preparation.thread_id,
                &preparation.turn_id,
            )
            .await
            .map_err(|_| {
                DurableCommitRejection::retryable(
                    "native_recovery_outcome_unavailable",
                    "native recovery outcome could not be synchronized",
                )
            })?;
            let failure_message = format!("native Turn control restoration failed: {error:#}");
            let rejection = classify_native_preparation_error(error);
            if !rejection.is_retryable()
                && let (Some(recovery), Some(execution)) = (recovery.as_ref(), execution.as_ref())
                && execution.turn_id == preparation.turn_id
                && execution.thread_id == preparation.thread_id
                && execution.workspace_id == preparation.workspace_id
            {
                let now = now_timestamp_secs();
                let events = self
                    .recovery_coordinator
                    .record_native_recovery_start_failure(execution, recovery, failure_message, now)
                    .await
                    .map_err(|_| {
                        DurableCommitRejection::retryable(
                            "native_recovery_refusal_uncommitted",
                            "native recovery refusal could not be committed",
                        )
                    })?;
                if events.is_empty() {
                    // Replay only a recorded refusal for this exact attempt.
                    // A terminal or superseded source legitimately produces none.
                    let job = self
                        .crud_store
                        .get_recovery_job(&recovery.job_id)
                        .await
                        .map_err(|_| {
                            DurableCommitRejection::retryable(
                                "native_recovery_refusal_uncommitted",
                                "native recovery refusal could not be confirmed",
                            )
                        })?;
                    if job.is_some_and(|job| {
                        job.last_failure_attempt_id.as_deref() == Some(recovery.attempt_id.as_str())
                            && matches!(
                                job.status,
                                pioneer_protocol::RecoveryJobStatus::Pending
                                    | pioneer_protocol::RecoveryJobStatus::Exhausted
                            )
                    }) && !self
                        .replay_applied_recovery_provider_failure(
                            &preparation.turn_id,
                            recovery,
                            now,
                            None,
                        )
                        .await
                    {
                        return Err(DurableCommitRejection::retryable(
                            "native_recovery_refusal_uncommitted",
                            "native recovery refusal could not be delivered",
                        ));
                    }
                } else {
                    for event in events {
                        if !self.handle_recovery_event(event, now).await {
                            return Err(DurableCommitRejection::retryable(
                                "native_recovery_refusal_uncommitted",
                                "native recovery refusal could not be delivered",
                            ));
                        }
                    }
                }
            }
            return Err(rejection);
        }
        Ok(())
    }

    async fn defer_native_turn_control_transition(
        &self,
        preparation: &pioneer_protocol::NativeTerminalEffectPreparation,
    ) -> Result<()> {
        // This writer confirmation checks durable status, cancellation receipt,
        // accepted terminal marker and owner, without overwriting immutable data.
        self.crud_store
            .persist_native_cancellation_context(
                preparation.clone(),
                self.turn_execution_owner_id.as_ref(),
                now_timestamp_secs(),
                false,
            )
            .await?;
        #[cfg(test)]
        self.completed_history_preparation_barrier
            .wait_if_armed(
                "__native_recovery_transition_pending__",
                &tokio_util::sync::CancellationToken::new(),
            )
            .await;
        Err(NativeTurnControlTransitionPending.into())
    }

    // Statistics are supplemental only when the CLI producer marker and native
    // identity agree with this Turn's persisted CLI binding. A code alone must
    // never exempt API usage or arbitrary SystemEvents from failure handling.
    async fn is_bound_cli_statistics(&self, notification: &ItemCompletedNotification) -> bool {
        let TurnItem::SystemEvent {
            code: Some(code),
            details: Some(details),
            ..
        } = &notification.item
        else {
            return false;
        };
        let identity = match code.as_str() {
            "provider_usage"
                if details["schema_version"] == 1
                    && details["observation_kind"] == "cli_native_statistics" =>
            {
                &details["usage"]
            }
            "cli_native_turn_timing" if details["observation_kind"] == "cli_native_turn_timing" => {
                details
            }
            _ => return false,
        };
        let (Some(runtime), Some(native_thread), Some(native_turn)) = (
            identity["runtime"].as_str(),
            identity["native_thread_id"].as_str(),
            identity["native_turn_id"].as_str(),
        ) else {
            return false;
        };
        if !matches!(runtime, "codex" | "claude" | "opencode") || native_turn.is_empty() {
            return false;
        }
        match self
            .crud_store
            .get_cli_runtime_turn_binding_control(&notification.turn_id)
            .await
        {
            Ok(Some(binding)) => {
                binding.workspace_id == notification.workspace_id
                    && binding.thread_id == notification.thread_id
                    && binding.runtime_kind == runtime
                    && binding.native_thread_id == native_thread
            }
            Ok(None) => false,
            Err(error) => {
                warn!(error = %error, "failed to validate supplemental CLI statistics binding");
                false
            }
        }
    }

    pub(super) fn handle_durable_agent_event<'a>(
        &'a self,
        event: AgentDurableEvent,
    ) -> MessageFuture<'a, bool> {
        message_future(async move { self.commit_durable_agent_event(event).await.is_ok() })
    }

    async fn commit_leased_durable_agent_event(
        &self,
        event: AgentDurableEvent,
        actor_generation: u64,
    ) -> Result<(), DurableCommitRejection> {
        let initial = match &event {
            AgentDurableEvent::NativeCancellationContextPrepared {
                preparation,
                initial_turn: true,
            } => Some(preparation.clone()),
            _ => None,
        };
        // Construct before the first await: the canonical owner captures any
        // foreground obligation, including across retirement while guards wait.
        let commit = self.commit_durable_agent_event(event);
        if let Some(preparation) = initial {
            if self
                .agent_manager
                .initial_start_receipt(&preparation)
                .await
                .is_none_or(|receipt| receipt.actor_generation != actor_generation)
            {
                return Err(DurableCommitRejection::permanent(
                    "stale_initial_actor",
                    "initial registration actor was retired",
                ));
            }
        }
        commit.await
    }

    pub(crate) fn commit_durable_agent_event<'a>(
        &'a self,
        event: AgentDurableEvent,
    ) -> MessageFuture<'a, Result<(), DurableCommitRejection>> {
        self.commit_durable_agent_event_with_cli_blocked_guard(event, None, None)
    }

    pub(crate) fn commit_durable_agent_event_with_cli_blocked_guard<'a>(
        &'a self,
        event: AgentDurableEvent,
        cli_blocked_guard: Option<pioneer_protocol::CliRuntimeBlockedTurnGuard>,
        mut turn_transition: Option<Arc<tokio::sync::OwnedMutexGuard<()>>>,
    ) -> MessageFuture<'a, Result<(), DurableCommitRejection>> {
        let closing_correlation = (event.is_terminal()
            || matches!(&event, AgentDurableEvent::TurnFinalizationPrepared { .. }))
        .then(pioneer_observability::scenario::Correlation::capture);
        let foreground_activation = match &event {
            AgentDurableEvent::NativeCancellationContextPrepared {
                preparation,
                initial_turn: true,
            } => self
                .foreground_starts
                .entry(&preparation.thread_id, &preparation.turn_id),
            _ => None,
        };
        let terminal_delivery = cli_blocked_guard
            .as_ref()
            .filter(|guard| guard.terminal_delivery_id.is_some())
            .cloned();
        let cli_blocked_guard =
            cli_blocked_guard.filter(|guard| guard.terminal_delivery_id.is_none());
        let startup_key = durable_event_turn_id(&event).map(str::to_owned);
        let future = match event {
            AgentDurableEvent::TurnSkillsResolved {
                thread_id,
                turn_id,
                bindings,
            } => self.handle_turn_skills_resolved_event(thread_id, turn_id, bindings),
            event => message_future(async move {
                let thread_id = durable_event_thread_id(&event).map(str::to_owned);
                let turn_id = durable_event_turn_id(&event).map(str::to_owned);
                let terminal_turn_id = terminal_durable_event_turn_id(&event).map(str::to_owned);
                let lifecycle_event = native_lifecycle_event_metric(&event);
                if let Some(source) = terminal_delivery.as_ref() {
                    if turn_transition.is_none() {
                        return Err(DurableCommitRejection::permanent(
                            "missing_cli_ownership",
                            "native terminal delivery has no retained ownership",
                        ));
                    }
                    if source.terminal_delivery_id.as_deref()
                        != Some(
                            super::cli_runtime::cli_runtime_terminal_event_record(
                                source,
                                String::new(),
                            )
                            .id
                            .as_str(),
                        )
                    {
                        return Err(DurableCommitRejection::permanent(
                            "invalid_terminal_delivery",
                            "native terminal delivery identity mismatch",
                        ));
                    }
                    let id = source
                        .terminal_delivery_id
                        .as_deref()
                        .expect("delivery identity checked");
                    let saved = self
                        .crud_store
                        .get_cli_runtime_native_event(id)
                        .await
                        .map_err(|_| {
                            DurableCommitRejection::retryable(
                                "source_unavailable",
                                "native terminal journal lookup failed",
                            )
                        })?
                        .ok_or_else(|| {
                            DurableCommitRejection::permanent(
                                "source_superseded",
                                "accepted native outcome disappeared",
                            )
                        })?;
                    let (accepted, _): (
                        pioneer_protocol::CliRuntimeBlockedTurnGuard,
                        serde_json::Value,
                    ) = serde_json::from_str(&saved.payload_redacted_json).map_err(|_| {
                        DurableCommitRejection::permanent(
                            "invalid_terminal_delivery",
                            "invalid saved terminal outcome",
                        )
                    })?;
                    if self
                        .crud_store
                        .authorize_cli_runtime_terminal_event(
                            &saved,
                            &accepted,
                            source,
                            self.turn_execution_owner_id.as_ref(),
                        )
                        .await
                        .map_err(|_| {
                            DurableCommitRejection::retryable(
                                "source_unavailable",
                                "native terminal authority validation failed",
                            )
                        })?
                        .is_none()
                    {
                        return Err(DurableCommitRejection::permanent(
                            "source_superseded",
                            "native execution or replay authority changed",
                        ));
                    }
                }
                // Normal CLI terminal events enter through this consumer too.
                // Retained publishers already own the gate; never reacquire it.
                if turn_transition.is_none()
                    && let Some(turn_id) = terminal_turn_id.as_deref()
                {
                    let binding = self
                        .crud_store
                        .get_cli_runtime_turn_binding_control(turn_id)
                        .await
                        .map_err(|_| {
                            DurableCommitRejection::retryable(
                                "source_unavailable",
                                "CLI terminal source lookup failed",
                            )
                        })?;
                    if let Some(binding) = binding {
                        let expected = self
                            .crud_store
                            .cli_runtime_turn_terminal_control_guard(&binding)
                            .await
                            .map_err(|_| {
                                DurableCommitRejection::retryable(
                                    "source_unavailable",
                                    "CLI terminal source lookup failed",
                                )
                            })?;
                        // Admission may itself await a window ACK in this lane.
                        // Reject busy instead of waiting and creating a gate/ACK cycle.
                        turn_transition = self
                            .try_cli_runtime_turn_transition(&binding)
                            .await
                            .map_err(|_| {
                                DurableCommitRejection::permanent(
                                    "invalid_cli_source",
                                    "invalid CLI terminal source",
                                )
                            })?;
                        if turn_transition.is_none() {
                            return Err(DurableCommitRejection::retryable(
                                "transition_busy",
                                "CLI session transition is owned",
                            ));
                        }
                        if expected.is_none()
                            || self
                                .crud_store
                                .cli_runtime_turn_terminal_control_guard(&binding)
                                .await
                                .map_err(|_| {
                                    DurableCommitRejection::retryable(
                                        "source_unavailable",
                                        "CLI terminal source lookup failed",
                                    )
                                })?
                                != expected
                        {
                            return Err(DurableCommitRejection::retryable(
                                "source_superseded",
                                "CLI terminal source changed",
                            ));
                        }
                    }
                }
                let initial_stop = matches!(
                    &event,
                    AgentDurableEvent::TurnInterrupted {
                        cancellation_owner: Some(_),
                        ..
                    }
                );
                // A captured control cancellation proves authority at its
                // generation-bound writer, even after the work graph is fenced.
                // Numeric late evidence refines an already prepared attempt;
                // its source/physical identity is revalidated in the writer.
                // It neither activates nor mutates execution lifecycle state.
                let financial_refinement =
                    matches!(&event, AgentDurableEvent::ProviderUsageSnapshot { .. });
                let already_committed = if initial_stop || financial_refinement {
                    false
                } else if let Some(turn_id) = durable_event_turn_id(&event) {
                    match self.guard_execution_commit(turn_id).await {
                        Ok(_) => false,
                        Err(error) => {
                            // A failed handoff lookup cannot replace an already
                            // established semantic denial with a storage retry.
                            let handoff_relevant =
                                super::agent_action_tools::agent_start_has_storage_failure(&error)
                                    || error.downcast_ref::<crate::authorization::ExecutionTurnNotInProgress>()
                                        .is_some_and(|e| e.status() == TurnStatus::Interrupted);
                            let handed_off = if handoff_relevant
                                && let AgentDurableEvent::NativeCancellationContextPrepared {
                                    preparation,
                                    initial_turn: true,
                                } = &event
                            {
                                self.initial_stop_handoff_is_current(preparation).await?
                            } else {
                                false
                            };
                            if handed_off
                                && super::agent_action_tools::agent_start_has_storage_failure(
                                    &error,
                                )
                            {
                                #[cfg(test)]
                                self.completed_history_preparation_barrier
                                    .wait_if_armed(
                                        "__initial_stop_registration_guard_failed__",
                                        &tokio_util::sync::CancellationToken::new(),
                                    )
                                    .await;
                                return Err(DurableCommitRejection::retryable(
                                    "storage_temporarily_unavailable",
                                    "initial Stop registration guard could not access storage",
                                ));
                            }
                            let accepted_interruption = if !event.is_terminal()
                                && error.downcast_ref::<crate::authorization::ExecutionTurnNotInProgress>()
                                    .is_some_and(|e| e.status() == TurnStatus::Interrupted)
                            {
                                self.crud_store.native_cancellation_was_accepted_owned(
                                    turn_id, self.turn_execution_owner_id.as_ref()
                                ).await.map_err(|lookup| {
                                    if handed_off && super::agent_action_tools::agent_start_has_storage_failure(&lookup) {
                                        DurableCommitRejection::retryable("storage_temporarily_unavailable",
                                            "initial Stop acceptance proof could not access storage")
                                    } else { classify_native_preparation_error(lookup) }
                                })?
                            } else { false };
                            if accepted_interruption && handed_off {
                                // Registration replay after our cancellation append must
                                // preserve the control publisher through cleanup and sync.
                                true
                            } else {
                                if accepted_interruption {
                                    return Err(
                                        DurableCommitRejection::superseded_by_durable_interruption(
                                        ),
                                    );
                                }
                                match classify_durable_commit_guard_error(&event, &error) {
                                    // A targeted CLI source must still reach writer validation
                                    // when replaying a terminal canonical event.
                                    Ok(already_committed) => {
                                        already_committed && cli_blocked_guard.is_none()
                                    }
                                    Err(rejection) => {
                                        pioneer_observability::record_native_lifecycle_event(
                                    pioneer_observability::NativeLifecycleEventMetric {
                                        stage: pioneer_observability::NativeLifecycleStage::DurableCommit,
                                        outcome: pioneer_observability::NativeLifecycleOutcome::Rejected,
                                        provider_class: pioneer_observability::NativeProviderClass::Api,
                                        elapsed: None,
                                    },
                                );
                                        warn!(
                                            rejection_code = rejection.code(),
                                            retryable = rejection.is_retryable(),
                                            error = %format!("{error:#}"),
                                            "durable agent event failed its execution commit guard"
                                        );
                                        return Err(rejection);
                                    }
                                }
                            }
                        }
                    }
                } else {
                    false
                };
                let commit_started = Instant::now();
                let typed_commit = match &event {
                    AgentDurableEvent::TurnExecutionWindowStarted { notification } => Some(
                        self.commit_execution_window_started(notification.clone())
                            .await,
                    ),
                    AgentDurableEvent::TurnInterrupted {
                        thread_id,
                        turn_id,
                        reason,
                        recovery,
                        cancellation_owner,
                    } => {
                        if let Some((owner_id, generation)) = cancellation_owner {
                            Some(self.commit_initial_native_cancellation(
                                thread_id, turn_id, reason, owner_id, *generation,
                            ).await.map_err(|error| {
                                if pioneer_crud::turn_event_was_appended_before_error(&error) {
                                    DurableCommitRejection::retryable("native_terminal_projection_pending",
                                        "accepted initial Stop is waiting for canonical projection")
                                } else if super::agent_action_tools::agent_start_has_storage_failure(&error) {
                                    DurableCommitRejection::retryable("storage_temporarily_unavailable",
                                        "initial native Stop could not persist its terminal outcome")
                                } else if error.downcast_ref::<pioneer_crud::UnactivatedTurnPhaseChanged>().is_some() {
                                    DurableCommitRejection::permanent("execution_generation_changed",
                                        "initial native Stop source ownership changed")
                                } else { classify_native_preparation_error(error) }
                            }))
                        } else if already_committed {
                            Some(Ok(()))
                        } else {
                            let user_reason = self
                                .user_turn_cancel_intents
                                .lock()
                                .await
                                .get(&(thread_id.clone(), turn_id.clone()))
                                .cloned();
                            let user_cancellation = user_reason.is_some();
                            Some(
                                self.commit_turn_interrupted_with_recovery_disposition(
                                    thread_id.clone(),
                                    turn_id.clone(),
                                    user_reason
                                        .map(|intent| intent.reason)
                                        .unwrap_or_else(|| reason.clone()),
                                    recovery.clone(),
                                    user_cancellation,
                                )
                                .await,
                            )
                        }
                    }
                    AgentDurableEvent::NativeCancellationContextPrepared {
                        preparation,
                        initial_turn,
                    } => Some(if already_committed {
                        Ok(())
                    } else {
                        self.prepare_native_turn_control(
                            preparation.clone(),
                            *initial_turn,
                            foreground_activation.clone(),
                        )
                        .await
                    }),
                    AgentDurableEvent::NativeTerminalEffectsPrepared { preparation } => Some(
                        match self
                            .crud_store
                            .prepare_native_terminal_effects(
                                preparation.clone(),
                                now_timestamp_secs(),
                            )
                            .await
                        {
                            Ok(()) => Ok(()),
                            Err(error) => {
                                if confirm_owned_cancellation_lookup(
                                    self.crud_store
                                        .native_cancellation_was_accepted_owned(
                                            &preparation.turn_id,
                                            self.turn_execution_owner_id.as_ref(),
                                        )
                                        .await,
                                )? {
                                    Err(DurableCommitRejection::superseded_by_durable_interruption(
                                    ))
                                } else {
                                    Err(classify_native_preparation_error(error))
                                }
                            }
                        },
                    ),
                    _ => None,
                };
                let typed_rejection = typed_commit
                    .as_ref()
                    .and_then(|result| result.as_ref().err())
                    .cloned();
                let committed = if let Some(result) = typed_commit {
                    result.is_ok()
                } else {
                    already_committed
                        || self
                            .persist_durable_agent_event_with_cli_blocked_guard(
                                event.clone(),
                                cli_blocked_guard,
                                turn_transition.clone(),
                            )
                            .await
                };
                pioneer_observability::record_native_lifecycle_event(
                    pioneer_observability::NativeLifecycleEventMetric {
                        stage: pioneer_observability::NativeLifecycleStage::DurableCommit,
                        outcome: if committed {
                            pioneer_observability::NativeLifecycleOutcome::Succeeded
                        } else {
                            pioneer_observability::NativeLifecycleOutcome::Failed
                        },
                        provider_class: pioneer_observability::NativeProviderClass::Api,
                        elapsed: Some(commit_started.elapsed()),
                    },
                );
                if committed && terminal_turn_id.is_some() {
                    if let Some(source) = terminal_delivery.as_ref() {
                        let record = super::cli_runtime::cli_runtime_terminal_event_record(
                            source,
                            String::new(),
                        );
                        self.ack_cli_runtime_terminal_event(&record)
                            .await
                            .map_err(|_| {
                                DurableCommitRejection::retryable(
                                    "terminal_ack_storage_failure",
                                    "native terminal delivery ACK storage failure",
                                )
                            })?;
                        #[cfg(test)]
                        self.completed_history_preparation_barrier
                            .wait_if_armed(
                                "__cli_native_terminal_consumer_committed__",
                                &tokio_util::sync::CancellationToken::new(),
                            )
                            .await;
                    }
                }
                if committed {
                    if let Some((stage, outcome)) = lifecycle_event {
                        pioneer_observability::record_native_lifecycle_event(
                            pioneer_observability::NativeLifecycleEventMetric {
                                stage,
                                outcome,
                                provider_class: pioneer_observability::NativeProviderClass::Api,
                                elapsed: None,
                            },
                        );
                    }
                    if let Some(turn_id) = terminal_turn_id.as_deref() {
                        self.retire_execution_progress_state(turn_id).await;
                    }
                    if let (Some(thread_id), Some(turn_id)) =
                        (thread_id.as_deref(), turn_id.as_deref())
                        && let Some(elapsed) = self
                            .agent_manager
                            .observe_first_durable_event_latency(thread_id, turn_id)
                            .await
                    {
                        pioneer_observability::record_native_lifecycle_event(
                            pioneer_observability::NativeLifecycleEventMetric {
                                stage: pioneer_observability::NativeLifecycleStage::FirstEvent,
                                outcome: pioneer_observability::NativeLifecycleOutcome::Succeeded,
                                provider_class: pioneer_observability::NativeProviderClass::Api,
                                elapsed: Some(elapsed),
                            },
                        );
                    }
                    self.kick_native_turn_event_deliveries();
                    if let Some(thread_id) = thread_id {
                        self.agent_manager
                            .publish_committed(thread_id.as_str(), event)
                            .await;
                    }
                }
                let _transition = turn_transition;
                if committed {
                    Ok(())
                } else {
                    Err(typed_rejection.unwrap_or_else(|| {
                        DurableCommitRejection::retryable(
                            "projection_failed",
                            "gateway could not project the durable agent event",
                        )
                    }))
                }
            }),
        };
        message_future(pioneer_observability::turn_startup::scope_stage(
            startup_key,
            pioneer_observability::turn_startup::Stage::Projection,
            async move {
                match closing_correlation {
                    Some(correlation) => correlation.scope(future).await,
                    None => future.await,
                }
            },
        ))
    }

    fn handle_turn_skills_resolved_event<'a>(
        &'a self,
        thread_id: String,
        turn_id: String,
        bindings: Vec<pioneer_protocol::TurnSkillBinding>,
    ) -> MessageFuture<'a, Result<(), DurableCommitRejection>> {
        message_future(async move {
            let commit_started = Instant::now();
            if let Err(error) = self.guard_execution_commit(turn_id.as_str()).await {
                pioneer_observability::record_native_lifecycle_event(
                    pioneer_observability::NativeLifecycleEventMetric {
                        stage: pioneer_observability::NativeLifecycleStage::DurableCommit,
                        outcome: pioneer_observability::NativeLifecycleOutcome::Rejected,
                        provider_class: pioneer_observability::NativeProviderClass::Api,
                        elapsed: Some(commit_started.elapsed()),
                    },
                );
                let rejection =
                    if pioneer_postgres_pools::is_anyhow_database_transient_access(&error) {
                        DurableCommitRejection::retryable(
                            "storage_temporarily_unavailable",
                            "durable commit authorization could not access storage",
                        )
                    } else {
                        DurableCommitRejection::permanent(
                            "execution_fenced",
                            "durable event no longer has execution authority",
                        )
                    };
                warn!(
                    rejection_code = rejection.code(),
                    retryable = rejection.is_retryable(),
                    error = %format!("{error:#}"),
                    "turn skill event failed its execution commit guard"
                );
                return Err(rejection);
            }
            if let Err(error) = self
                .reconcile_turn_runtime_snapshot_agent_overlay(
                    thread_id.as_str(),
                    turn_id.as_str(),
                    bindings.as_slice(),
                )
                .await
            {
                warn!(
                    thread_id,
                    turn_id,
                    error = %format!("{error:#}"),
                    "failed to confirm Agent skill exposure before provider execution"
                );
                pioneer_observability::record_native_lifecycle_event(
                    pioneer_observability::NativeLifecycleEventMetric {
                        stage: pioneer_observability::NativeLifecycleStage::DurableCommit,
                        outcome: pioneer_observability::NativeLifecycleOutcome::Failed,
                        provider_class: pioneer_observability::NativeProviderClass::Api,
                        elapsed: Some(commit_started.elapsed()),
                    },
                );
                return Err(DurableCommitRejection::retryable(
                    "runtime_snapshot_projection_failed",
                    "gateway could not reconcile the turn runtime snapshot",
                ));
            }
            if let Err(error) = self
                .persist_turn_skill_projection(
                    thread_id.as_str(),
                    turn_id.as_str(),
                    bindings.as_slice(),
                )
                .await
            {
                warn!(
                    thread_id,
                    turn_id,
                    error = %format!("{error:#}"),
                    "failed to persist and authorize exact turn skill projection"
                );
                pioneer_observability::record_native_lifecycle_event(
                    pioneer_observability::NativeLifecycleEventMetric {
                        stage: pioneer_observability::NativeLifecycleStage::DurableCommit,
                        outcome: pioneer_observability::NativeLifecycleOutcome::Failed,
                        provider_class: pioneer_observability::NativeProviderClass::Api,
                        elapsed: Some(commit_started.elapsed()),
                    },
                );
                return Err(DurableCommitRejection::retryable(
                    "skill_projection_failed",
                    "gateway could not persist the turn skill projection",
                ));
            }
            let resolved_skills = bindings
                .iter()
                .map(|b| b.skill_id.clone())
                .collect::<Vec<_>>();
            self.crud_store
                .ready_plugin_selection(&turn_id, &resolved_skills)
                .await
                .map_err(|_| {
                    DurableCommitRejection::retryable(
                        "plugin_selection_unavailable",
                        "plugin selection could not become ready",
                    )
                })?;
            pioneer_observability::record_native_lifecycle_event(
                pioneer_observability::NativeLifecycleEventMetric {
                    stage: pioneer_observability::NativeLifecycleStage::DurableCommit,
                    outcome: pioneer_observability::NativeLifecycleOutcome::Succeeded,
                    provider_class: pioneer_observability::NativeProviderClass::Api,
                    elapsed: Some(commit_started.elapsed()),
                },
            );
            if let Some(elapsed) = self
                .agent_manager
                .observe_first_durable_event_latency(thread_id.as_str(), turn_id.as_str())
                .await
            {
                pioneer_observability::record_native_lifecycle_event(
                    pioneer_observability::NativeLifecycleEventMetric {
                        stage: pioneer_observability::NativeLifecycleStage::FirstEvent,
                        outcome: pioneer_observability::NativeLifecycleOutcome::Succeeded,
                        provider_class: pioneer_observability::NativeProviderClass::Api,
                        elapsed: Some(elapsed),
                    },
                );
            }
            let committed_event = AgentDurableEvent::TurnSkillsResolved {
                thread_id: thread_id.clone(),
                turn_id,
                bindings,
            };
            self.agent_manager
                .publish_committed(thread_id.as_str(), committed_event)
                .await;
            Ok(())
        })
    }

    async fn reconcile_turn_runtime_snapshot_agent_overlay(
        &self,
        thread_id: &str,
        turn_id: &str,
        bindings: &[pioneer_protocol::TurnSkillBinding],
    ) -> Result<()> {
        let agent_bindings = bindings
            .iter()
            .filter(|binding| binding.source_kind == "agent")
            .collect::<Vec<_>>();
        let Some(snapshot) = self
            .crud_store
            .get_turn_runtime_snapshot(turn_id)
            .await
            .context("failed to load the authoritative turn runtime snapshot")?
        else {
            if agent_bindings.is_empty() {
                return Ok(());
            }
            bail!("Agent skill exposure has no authoritative turn runtime snapshot");
        };
        if snapshot.thread_id != thread_id {
            bail!("Agent skill exposure does not match the authoritative snapshot thread");
        }

        let pins = crate::turn_runtime_snapshot::agent_skill_version_pins_from_snapshot(&snapshot)
            .context("authoritative Agent skill pins are invalid")?;
        if pins.is_empty() {
            if agent_bindings.is_empty() {
                return Ok(());
            }
            bail!("Agent skill exposure was not pinned in the authoritative snapshot");
        }

        if agent_bindings.is_empty() {
            let expected_json = snapshot
                .agent_skill_versions_json
                .as_deref()
                .context("nonempty Agent skill pins are missing their stored representation")?;
            let cleared = self
                .crud_store
                .clear_turn_runtime_snapshot_agent_skill_versions_if_matches(
                    thread_id,
                    turn_id,
                    expected_json,
                )
                .await
                .context("failed to persist the authoritative base-only runtime snapshot")?;
            if !cleared {
                bail!("authoritative Agent skill pins changed before base-only confirmation");
            }
            return Ok(());
        }

        if agent_bindings.iter().any(|binding| {
            binding.resolved_reason != "agent_catalog"
                || binding
                    .skill_version
                    .as_deref()
                    .and_then(|version| version.parse::<i64>().ok())
                    .is_none_or(|version| version <= 0)
        }) {
            bail!("Agent skill exposure contains invalid diagnostic metadata");
        }
        let mut expected = pins
            .iter()
            .map(|pin| (pin.skill_id.as_str().to_owned(), pin.fingerprint.clone()))
            .collect::<Vec<_>>();
        expected.sort();
        let mut actual = agent_bindings
            .iter()
            .map(|binding| {
                (
                    binding.skill_id.as_str().to_owned(),
                    binding.fingerprint.clone(),
                )
            })
            .collect::<Vec<_>>();
        actual.sort();
        actual.dedup();
        if actual.len() != agent_bindings.len() || actual != expected {
            bail!("Agent skill exposure does not match the authoritative pinned overlay");
        }
        Ok(())
    }

    async fn persist_turn_skill_projection(
        &self,
        thread_id: &str,
        turn_id: &str,
        bindings: &[pioneer_protocol::TurnSkillBinding],
    ) -> Result<()> {
        let mut context = self
            .load_turn_execution_authorization_context(turn_id)
            .await
            .context("failed to load execution authorization for skill projection")?;
        self.revalidate_execution_skill_bindings(&context, thread_id, turn_id, bindings)
            .await?;
        let workspace_id = context.workspace_id().to_owned();
        context
            .bind_revalidated_runtime_skill_projection(workspace_id.as_str(), bindings)
            .context("failed to bind exact skill projection")?;

        let event_timestamp = now_timestamp_secs();
        let binding_records = bindings
            .iter()
            .map(|binding| pioneer_crud::TurnSkillBindingRecord {
                skill_id: binding.skill_id.clone(),
                skill_owner: binding.skill_owner.clone(),
                skill_slug: binding.skill_slug.clone(),
                skill_version: binding.skill_version.clone(),
                fingerprint: binding.fingerprint.clone(),
                source_kind: binding.source_kind.clone(),
                resolved_reason: binding.resolved_reason.clone(),
            })
            .collect::<Vec<_>>();
        let encoded = context
            .to_persisted_json()
            .context("failed to encode skill-bound execution authorization")?;
        self.crud_store
            .replace_turn_skill_bindings_with_authorization_context(
                turn_id,
                binding_records.as_slice(),
                event_timestamp,
                encoded.as_str(),
            )
            .await
            .context("failed to persist authorized turn skill projection")?;
        Ok(())
    }

    async fn revalidate_execution_skill_bindings(
        &self,
        context: &crate::authorization::ExecutionAuthorizationContext,
        thread_id: &str,
        turn_id: &str,
        bindings: &[pioneer_protocol::TurnSkillBinding],
    ) -> Result<()> {
        use crate::authorization::{
            AuthorizationService, ExecutionResourceBoundary, ResourceAction,
        };
        let workspace_id = context.workspace_id();
        // Committing an empty projection still requires a live execution, but uses no skill.
        let action = if bindings.is_empty() && context.is_linked() {
            context.continuation_action()
        } else {
            ResourceAction::SkillUse
        };
        let proof = self
            .execution_leases
            .revalidate_for_turn(
                self.crud_store.as_ref(),
                context,
                workspace_id,
                thread_id,
                turn_id,
                action,
                self.current_authorization_revision()
                    .await
                    .context("agent continuation policy generation is unavailable")?,
            )
            .await
            .context("current execution authorization no longer permits skill projection")?;
        if bindings.is_empty() {
            return Ok(());
        }
        let policy = AuthorizationService::new();
        let resolver =
            crate::authorization::AuthorizationResolver::new(self.crud_store.as_ref().clone());
        let (base_catalog, base_policy_set) = if bindings
            .iter()
            .any(|binding| binding.source_kind != "agent")
        {
            let context = self
                .skills_runtime_context(workspace_id)
                .context("failed to resolve current skills runtime context")?;
            let catalog = self
                .load_skills_catalog(workspace_id, &context)
                .await
                .context("failed to load current skills catalog")?;
            let workspace_policies = self
                .crud_store
                .list_workspace_skill_policies(workspace_id)
                .await
                .context("failed to load current workspace skill policies")?;
            let policy_set = self.build_policy_set(
                catalog.skills.as_slice(),
                workspace_policies.as_slice(),
                &context,
            );
            (Some(catalog), Some(policy_set))
        } else {
            (None, None)
        };
        let installations = self
            .crud_store
            .list_skill_installations()
            .await
            .context("failed to load current skill installations")?
            .into_iter()
            .map(|installation| (installation.skill_id.clone(), installation))
            .collect::<HashMap<_, _>>();
        let active_learned = self
            .crud_store
            .list_active_agent_skill_versions(workspace_id)
            .await
            .context("failed to load active learned skill versions")?
            .into_iter()
            .map(|version| (version.skill_id.clone(), version))
            .collect::<HashMap<_, _>>();
        let database = self.crud_store.database_connection();

        for binding in bindings {
            let allowed = if proof.resource_boundary() == ExecutionResourceBoundary::LinkedTask {
                // The publication covers this workspace, never the remote user's private
                // catalog. Only the destination's implicitly resolved base skills qualify.
                let scope = pioneer_crud::resolve_persisted_capability_authorization_scope(
                    &database,
                    pioneer_crud::PersistedCapabilityScopeKind::Skill,
                    workspace_id,
                    binding.skill_id.as_str(),
                )
                .await?;
                binding.source_kind != "agent"
                    && (matches!(binding.resolved_reason.as_str(), "path_match" | "implicit")
                        || context
                            .granted_skill_ids()
                            .iter()
                            .any(|id| id == binding.skill_id.as_str()))
                    && scope.is_some_and(|s| {
                        s.workspace_is_active
                            && s.enabled
                            && s.workspace_id == workspace_id
                            && s.capability_id.as_str() == binding.skill_id.as_str()
                    })
                    && context.allows_runtime_skill(binding.skill_id.as_str())?
            } else {
                let principal = proof.principal()?;
                let gate =
                    policy.authorize_action(principal.kind, principal.role_key.as_ref(), action);
                matches!(
                    resolver
                        .authorize_persisted_capability(
                            principal,
                            &gate,
                            action,
                            workspace_id,
                            crate::authorization::CapabilityKind::Skill,
                            binding.skill_id.as_str(),
                        )
                        .await
                        .context("failed to resolve current workspace skill policy")?,
                    crate::authorization::ProofResolution::Authorized(_)
                )
            };
            if !allowed {
                bail!(
                    "current workspace policy no longer permits skill `{}`",
                    binding.skill_id
                );
            }

            if binding.source_kind == "agent" {
                let active = active_learned.get(&binding.skill_id).with_context(|| {
                    format!("learned skill `{}` is no longer active", binding.skill_id)
                })?;
                let active_version = active.version.version_number.to_string();
                if binding.skill_version.as_deref() != Some(active_version.as_str())
                    || binding.fingerprint != active.version.fingerprint
                {
                    bail!(
                        "learned skill `{}` no longer matches its immutable projection",
                        binding.skill_id
                    );
                }
                if pioneer_crud::derive_member_learned_version_eligibility(
                    &database,
                    workspace_id,
                    active.version.id.as_str(),
                )
                .await
                .context("failed to revalidate learned skill provenance")?
                    != pioneer_crud::MemberLearnedVersionEligibility::Eligible
                {
                    bail!(
                        "learned skill `{}` is not eligible for Member use",
                        binding.skill_id
                    );
                }
                continue;
            }

            let skill = base_catalog
                .as_ref()
                .and_then(|catalog| {
                    catalog
                        .skills
                        .iter()
                        .find(|skill| skill.identity.skill_id == binding.skill_id)
                })
                .with_context(|| format!("skill `{}` is no longer installed", binding.skill_id))?;
            if !pioneer_skills::effective_policy_for_skill(
                skill,
                base_policy_set
                    .as_ref()
                    .context("skill policy projection is unavailable")?,
            )
            .enabled
            {
                bail!(
                    "current effective policy no longer permits skill `{}`",
                    binding.skill_id
                );
            }
            if !skill.is_available()
                || skill.identity.fingerprint != binding.fingerprint
                || skill.identity.version_hint != binding.skill_version
                || skill.identity.source_kind.as_db_value() != binding.source_kind
            {
                bail!(
                    "skill `{}` no longer matches its immutable projection",
                    binding.skill_id
                );
            }
            if !matches!(
                skill.identity.source_kind,
                pioneer_skills::SkillSourceKind::System
            ) {
                let installation = installations.get(&binding.skill_id).with_context(|| {
                    format!("skill `{}` is no longer installed", binding.skill_id)
                })?;
                if installation.scope_key != workspace_id
                    || installation.fingerprint != binding.fingerprint
                    || installation.version != binding.skill_version
                    || installation.source_kind != binding.source_kind
                {
                    bail!(
                        "skill `{}` current installation differs from its projection",
                        binding.skill_id
                    );
                }
            }
        }
        Ok(())
    }

    pub(crate) async fn revalidate_persisted_turn_skill_projection(
        &self,
        thread_id: &str,
        turn_id: &str,
    ) -> Result<()> {
        let context = self
            .load_turn_execution_authorization_context(turn_id)
            .await
            .context("failed to load persisted execution authorization for skills")?;
        let bindings = self
            .crud_store
            .find_turn_skill_bindings(turn_id)
            .await
            .context("failed to load persisted turn skill bindings")?
            .into_iter()
            .map(|binding| pioneer_protocol::TurnSkillBinding {
                skill_id: binding.skill_id,
                skill_owner: binding.skill_owner,
                skill_slug: binding.skill_slug,
                skill_version: binding.skill_version,
                fingerprint: binding.fingerprint,
                source_kind: binding.source_kind,
                resolved_reason: binding.resolved_reason,
            })
            .collect::<Vec<_>>();
        context
            .verify_skill_projection(context.workspace_id(), bindings.as_slice())
            .context("persisted turn skill projection is stale or unbound")?;
        self.revalidate_execution_skill_bindings(&context, thread_id, turn_id, bindings.as_slice())
            .await?;
        Ok(())
    }

    pub(crate) async fn authorize_persisted_turn_skill_continuation(
        &self,
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
        skill_id: &pioneer_skills::SkillId,
        fingerprint: &str,
    ) -> Result<()> {
        self.revalidate_persisted_turn_skill_projection(thread_id, turn_id)
            .await?;
        let context = self
            .load_turn_execution_authorization_context(turn_id)
            .await
            .context("failed to load execution authorization for skill continuation")?;
        if context.workspace_id() != workspace_id {
            bail!("skill continuation differs from its authorized execution boundary");
        }
        let exact_binding_exists = self
            .crud_store
            .find_turn_skill_bindings(turn_id)
            .await
            .context("failed to load exact skill continuation binding")?
            .into_iter()
            .any(|binding| binding.skill_id == *skill_id && binding.fingerprint == fingerprint);
        if !exact_binding_exists {
            bail!("requested skill is absent from the immutable turn projection");
        }
        Ok(())
    }

    pub(crate) async fn revalidate_execution_authorization_for_turn(
        &self,
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
        action: crate::authorization::ResourceAction,
    ) -> Result<crate::authorization::ExecutionAuthorizationContext> {
        let (context, _) = self
            .revalidate_execution_authorization_projection_for_turn(
                workspace_id,
                thread_id,
                turn_id,
                action,
            )
            .await?;
        Ok(context)
    }

    pub(crate) async fn revalidate_execution_authorization_projection_for_turn(
        &self,
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
        action: crate::authorization::ResourceAction,
    ) -> Result<(
        crate::authorization::ExecutionAuthorizationContext,
        crate::authorization::RevalidatedExecutionAuthorization,
    )> {
        let context = self
            .load_turn_execution_authorization_context(turn_id)
            .await
            .context("failed to load execution authorization context")?;
        context
            .verify_current_provider_authority(self.provider_registry.as_ref())
            .context("execution provider authority is no longer current")?;
        let revalidated = self
            .execution_leases
            .revalidate_for_turn(
                self.crud_store.as_ref(),
                &context,
                workspace_id,
                thread_id,
                turn_id,
                action,
                self.current_authorization_revision()
                    .await
                    .context("agent continuation policy generation is unavailable")?,
            )
            .await
            .context("current collaboration authority no longer permits turn continuation")?;
        Ok((context, revalidated))
    }

    /// Reprojects the immutable tool permission profile through the current
    /// role and root-collaboration authority before every native tool call.
    /// The broker returns the same execution identity and may only narrow the
    /// admitted profile.
    pub(crate) async fn revalidate_native_tool_permission_context(
        &self,
        requested: &pioneer_tools::PermissionEvaluationContext,
    ) -> Result<pioneer_tools::PermissionEvaluationContext> {
        let workspace_id = requested
            .workspace_id
            .as_deref()
            .context("tool permission context has no workspace")?;
        let thread_id = requested
            .thread_id
            .as_deref()
            .context("tool permission context has no thread")?;
        let turn_id = requested
            .turn_id
            .as_deref()
            .context("tool permission context has no turn")?;
        let context = self
            .load_turn_execution_authorization_context(turn_id)
            .await
            .context("failed to load tool execution authorization context")?;
        context
            .verify_current_provider_authority(self.provider_registry.as_ref())
            .context("tool provider authority is no longer current")?;
        let revalidated = self
            .execution_leases
            .revalidate_for_turn(
                self.crud_store.as_ref(),
                &context,
                workspace_id,
                thread_id,
                turn_id,
                context.continuation_action(),
                self.current_authorization_revision()
                    .await
                    .context("tool permission policy generation is unavailable")?,
            )
            .await
            .context("tool permission authority is no longer current")?;
        Ok(pioneer_tools::PermissionEvaluationContext {
            permission_profile: revalidated.effective_permission_profile().clone(),
            ..requested.clone()
        })
    }

    /// Revalidates the mandatory immutable authority envelope used by
    /// in-process tool providers.
    pub(crate) async fn revalidate_tool_execution_authorization(
        &self,
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
        scoped_principal_hint: Option<&str>,
        action: crate::authorization::ResourceAction,
    ) -> Result<crate::authorization::RevalidatedExecutionAuthorization> {
        let context = self
            .load_turn_execution_authorization_context(turn_id)
            .await
            .context("failed to load tool execution authorization context")?;
        context
            .verify_current_provider_authority(self.provider_registry.as_ref())
            .context("tool provider authority is no longer current")?;
        if let Some(principal_id) = scoped_principal_hint
            && context.initiating_principal_id().as_str() != principal_id
        {
            anyhow::bail!("tool execution actor differs from its turn authority envelope");
        }
        self.execution_leases
            .revalidate_for_turn(
                self.crud_store.as_ref(),
                &context,
                workspace_id,
                thread_id,
                turn_id,
                action,
                self.current_authorization_revision()
                    .await
                    .context("agent continuation policy generation is unavailable")?,
            )
            .await
            .context("tool execution authority is no longer current")
    }

    /// Revalidates a post-turn hook against its immutable turn envelope and
    /// current root collaboration without requiring the foreground execution
    /// lease to remain active after the turn reached a terminal state.
    pub(crate) async fn revalidate_post_turn_execution_authorization(
        &self,
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
        scoped_principal_hint: Option<&str>,
        action: crate::authorization::ResourceAction,
    ) -> Result<crate::authorization::RevalidatedExecutionAuthorization> {
        let context = self
            .load_turn_execution_authorization_context(turn_id)
            .await
            .context("failed to load post-turn execution authorization context")?;
        context
            .verify_current_provider_authority(self.provider_registry.as_ref())
            .context("post-turn provider authority is no longer current")?;
        if let Some(principal_id) = scoped_principal_hint
            && context.initiating_principal_id().as_str() != principal_id
        {
            anyhow::bail!("post-turn actor differs from its turn authority envelope");
        }
        self.execution_leases
            .revalidate_post_turn(
                self.crud_store.as_ref(),
                &context,
                workspace_id,
                thread_id,
                turn_id,
                action,
                self.current_authorization_revision()
                    .await
                    .context("post-turn execution policy generation is unavailable")?,
            )
            .await
            .context("post-turn execution authority is no longer current")
    }

    pub(super) async fn handle_snapshot_agent_event(
        &self,
        event: crate::cli_runtime::projector::AgentSnapshotEvent,
    ) {
        match event {
            crate::cli_runtime::projector::AgentSnapshotEvent::ItemUpdated { notification } => {
                let thread_id = notification.thread_id.clone();
                let turn_id = notification.turn_id.clone();
                if self.guard_execution_commit(turn_id.as_str()).await.is_err() {
                    return;
                }
                let event_timestamp = now_timestamp_secs();
                let persist_snapshot = || {
                    let crud_store = self.crud_store.clone();
                    let notification = notification.clone();
                    async move {
                        super::message_fresh_task(async move {
                            crud_store
                                .materialize_item_snapshot_updated(notification, event_timestamp)
                                .await
                        })
                        .await
                        .map_err(|error| {
                            anyhow::anyhow!("item snapshot materialization task failed: {error}")
                        })?
                    }
                };
                if let Err(error) = super::retry_transient_storage_access(persist_snapshot).await {
                    warn!(
                        thread_id,
                        turn_id,
                        error = %format!("{error:#}"),
                        "item snapshot update could not be materialized; keeping the native turn running"
                    );
                    return;
                }

                // Source/job is already committed atomically; wake only advances execution.
                self.spawn_thread_episodic_index_run();
                if !self
                    .foreground_starts
                    .pending(&notification.thread_id, &notification.turn_id)
                {
                    self.send_notification_to_thread_subscribers(
                        notification.thread_id.as_str(),
                        events::ITEM_UPDATED,
                        &notification,
                    )
                    .await;
                }
                self.notify_semantic_timeline_item_changed(
                    notification.workspace_id.as_str(),
                    notification.thread_id.as_str(),
                    notification.turn_id.as_str(),
                    &notification.item,
                    None,
                )
                .await;
            }
        }
    }

    pub(super) async fn ingest_committed_thread_item_with_result(
        &self,
        notification: &pioneer_protocol::ItemCompletedNotification,
    ) -> Result<()> {
        let Some(input) = crate::thread_episodic::committed_item_ingestion_input(notification)
        else {
            debug!(
                workspace_id = notification.workspace_id,
                thread_id = notification.thread_id,
                turn_id = notification.turn_id,
                item_id = notification.item.item_id(),
                "skipping thread episodic ingestion for committed item with missing required ids"
            );
            return Ok(());
        };

        let wake_indexer = thread_episodic_index_wakeup_after_commit(&notification.item);
        let ingestor = self.thread_episodic_ingestor.read().await.clone();
        let ingestion_result =
            message_fresh_task(async move { ingestor.ingest_committed_item(input).await }).await;
        let ingestion_result = match ingestion_result {
            Ok(result) => result,
            Err(error) => Err(anyhow::anyhow!(
                "thread episodic committed-item ingestion task failed: {error}"
            )),
        };
        match ingestion_result {
            Ok(crate::thread_episodic::ThreadEpisodicIngestionOutcome::Accepted) => {
                debug!("thread episodic ingestion accepted committed item");
                if wake_indexer {
                    self.spawn_thread_episodic_index_run();
                }
            }
            Ok(crate::thread_episodic::ThreadEpisodicIngestionOutcome::Skipped { reason }) => {
                debug!(
                    reason = reason.as_str(),
                    "thread episodic ingestion skipped committed item"
                );
            }
            Err(error) => return Err(error),
        }
        Ok(())
    }

    async fn process_due_native_turn_event_deliveries_for_consumer(
        &self,
        consumer: &'static str,
        now_unix: i64,
        limit: u64,
    ) -> Result<(u64, Option<i64>)> {
        let batch = self
            .crud_store
            .claim_due_turn_event_deliveries_with_deadline(consumer, now_unix, limit)
            .await?;
        let processed = batch.deliveries.len() as u64;
        if processed == 1 {
            self.process_claimed_native_turn_event_delivery(
                batch.deliveries.into_iter().next().expect("one delivery"),
            )
            .await?;
            return Ok((processed, batch.next_eligible_at_unix));
        }

        let mut by_turn = std::collections::BTreeMap::<
            String,
            Vec<pioneer_crud::ClaimedTurnEventDeliveryRecord>,
        >::new();
        for delivery in batch.deliveries {
            by_turn
                .entry(delivery.event.turn_id.clone())
                .or_default()
                .push(delivery);
        }
        // Claim discovery admits only causal heads, so each turn has one
        // outstanding delivery. Keep per-turn sequencing explicit if that
        // representation changes; other turns remain independent.
        let deliveries = futures_util::stream::iter(by_turn.into_values())
            .map(|deliveries| async move {
                let mut outcomes = Vec::with_capacity(deliveries.len());
                for delivery in deliveries {
                    outcomes.push(
                        self.prepare_native_turn_event_delivery_settlement(delivery)
                            .await,
                    );
                }
                outcomes
            })
            .buffer_unordered(16)
            .ready_chunks(64);
        let storage_failed = AtomicBool::new(false);
        deliveries
            .for_each_concurrent(Some(16), |ready| {
                let storage_failed = &storage_failed;
                async move {
                    let ready = ready.into_iter().flatten().collect::<Vec<_>>();
                    // ready_chunks never waits to fill a batch. Settlement futures
                    // are polled alongside delivery, so waiting for the writer
                    // cannot suspend the other turns' notification futures.
                    if self
                        .crud_store
                        .settle_turn_event_deliveries(&ready)
                        .await
                        .is_err()
                    {
                        // Isolate a poison row. Exact tokens also fence a replay
                        // following an unknown but actually committed batch write.
                        for outcome in ready {
                            if self
                                .crud_store
                                .settle_turn_event_deliveries(&[outcome])
                                .await
                                .is_err()
                            {
                                storage_failed.store(true, Ordering::Relaxed);
                            }
                        }
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await;
        anyhow::ensure!(
            !storage_failed.load(Ordering::Relaxed),
            "turn-event delivery acknowledgement/deferral storage failed"
        );
        Ok((processed, batch.next_eligible_at_unix))
    }

    /// Wake both existing consumers after commit, or from periodic recovery.
    /// Each consumer owns a separate bounded drain; neither waits for the other.
    pub(super) fn kick_native_turn_event_deliveries(&self) {
        self.kick_native_turn_event_delivery_consumer(
            pioneer_crud::NATIVE_TURN_EVENT_LIVE_CONSUMER,
            self.native_turn_event_delivery_workers.live.clone(),
        );
        self.kick_native_turn_event_delivery_consumer(
            pioneer_crud::NATIVE_TURN_EVENT_EPISODIC_CONSUMER,
            self.native_turn_event_delivery_workers.episodic.clone(),
        );
    }

    fn kick_native_turn_event_delivery_consumer(
        &self,
        consumer: &'static str,
        wake: Arc<NativeTurnEventDeliveryWake>,
    ) {
        let workers = &self.native_turn_event_delivery_workers;
        let _admission = workers
            .admission
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if workers.tasks.is_closed() || workers.shutdown.is_cancelled() {
            return;
        }
        wake.pending.store(true, Ordering::SeqCst);
        wake.deadline_wake.notify_one();
        let Some(guard) = NativeTurnEventDeliveryGuard::acquire(
            wake.clone(),
            self.crud_store
                .database_connection()
                .work_signal("projection"),
        ) else {
            return;
        };
        let this = self.scoped_for_background_reconciliation();
        let shutdown = workers.shutdown.clone();
        // Construct the guard before spawning: even an unpolled cancelled task
        // must release ownership. The processor lifecycle tracks and cancels it.
        let future = async move {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => {}
                _ = this.drain_native_turn_event_delivery_consumer(consumer, wake, guard) => {}
            }
        };
        #[cfg(test)]
        let future = {
            use sentry::SentryFutureExt;
            use tracing::instrument::WithSubscriber;
            let dispatch = tracing::dispatcher::get_default(|dispatch| dispatch.clone());
            future
                .with_subscriber(dispatch)
                .bind_hub(sentry::Hub::current())
        };
        workers.tasks.spawn(future);
    }

    async fn drain_native_turn_event_delivery_consumer(
        &self,
        consumer: &'static str,
        wake: Arc<NativeTurnEventDeliveryWake>,
        mut guard: NativeTurnEventDeliveryGuard,
    ) {
        #[cfg(test)]
        let shutdown = &self.native_turn_event_delivery_workers.shutdown;
        loop {
            wake.pending.store(false, Ordering::SeqCst);
            // Consume the initial kick's permit before discovering timers.
            // A concurrent kick still publishes pending before its Notify.
            let _ = wake.deadline_wake.notified().now_or_never();
            let mut exhausted = true;
            for _ in 0..128 {
                let result = crate::database::attribution::scope_database_workload_result(
                    pioneer_observability::DatabaseWorkload::EventDelivery,
                    pioneer_observability::DatabaseOperationSite::NativeEventDelivery,
                    super::retry_transient_storage_access(|| {
                        self.process_due_native_turn_event_deliveries_for_consumer(
                            consumer,
                            now_timestamp_secs(),
                            64,
                        )
                    }),
                )
                .await;
                match result {
                    Ok((0, next_eligible_at_unix)) => {
                        exhausted = false;
                        #[cfg(test)]
                        wake.claim_barrier.wait_if_armed("empty", shutdown).await;
                        // Timed retry/lease is itself an unblocker: no new
                        // domain commit is required. Keep the coalesced owner
                        // only while a future eligible timer exists. A retained
                        // Notify permit plus pending covers kick-before-sleep.
                        if let Some(deadline) = next_eligible_at_unix {
                            #[cfg(test)]
                            wake.claim_barrier.wait_if_armed("timer", shutdown).await;
                            if !wake.pending.load(Ordering::SeqCst) {
                                tokio::select! {
                                    _ = wake.deadline_wake.notified() => {}
                                    _ = pioneer_postgres_pools::wait_for_unix_deadline(deadline) => {}
                                }
                            }
                            wake.pending.store(true, Ordering::SeqCst);
                        }
                        break;
                    }
                    Ok(_) => tokio::task::yield_now().await,
                    Err(error) => {
                        exhausted = false;
                        error!(consumer, error = %format!("{error:#}"), "native turn-event optional delivery worker failed");
                        #[cfg(test)]
                        wake.claim_barrier
                            .wait_if_armed("storage_failed", shutdown)
                            .await;
                        // Claim/ACK/deferral errors cannot turn coalesced
                        // wakes into a hot loop. No DB capacity is held.
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        // Retain the durable retry obligation when the owner is
                        // released below; no periodic external kick is needed.
                        wake.pending.store(true, Ordering::SeqCst);
                        break;
                    }
                }
            }
            if exhausted {
                // A nonempty last batch may have unblocked another
                // causal head. Hand that runnable possibility to the
                // next quantum, rather than waiting for periodic recovery.
                wake.pending.store(true, Ordering::SeqCst);
                #[cfg(test)]
                wake.claim_barrier.wait_if_armed("quantum", shutdown).await;
            }
            guard.release();
            #[cfg(test)]
            wake.handoff_barrier
                .wait_if_armed("released", shutdown)
                .await;
            if !guard.reacquire_if_pending() {
                break;
            }
            tokio::task::yield_now().await;
        }
    }

    /// Wake durable terminal work without lending handler latency to the
    /// process-wide resilience loop. One bounded claim wave runs at a time;
    /// terminal commits provide invalidation; this owner retains due clocks.
    pub(super) fn kick_native_terminal_effects(&self) {
        #[cfg(not(test))]
        self.spawn_native_terminal_effect_kick();
        #[cfg(test)]
        self.spawn_native_terminal_effect_kick(None);
    }

    // Regression fixtures fix only this owner's discovery clock. Production
    // has no clock override and still reads UTC separately for each wave.
    pub(super) fn spawn_native_terminal_effect_kick(
        &self,
        #[cfg(test)] discovery_clock: Option<Box<dyn Fn() -> i64 + Send>>,
    ) {
        let workers = &self.native_turn_event_delivery_workers;
        let _admission = workers
            .admission
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if workers.tasks.is_closed() || workers.shutdown.is_cancelled() {
            return;
        }
        let database = self.crud_store.database_connection().maintenance();
        let signal = database.work_signal("native.effects");
        let mut changes = signal.subscribe();
        // Retain a wakeup that arrives while the bounded worker is already
        // running. Without this bit, a terminal commit racing an earlier
        // preparation kick must still invalidate that owner's next discovery.
        self.native_terminal_effect_kick_pending
            .store(true, Ordering::Release);
        if self
            .native_terminal_effect_kick_running
            .swap(true, Ordering::AcqRel)
        {
            drop(_admission);
            signal.notify();
            return;
        }
        let this = self.scoped_for_background_reconciliation();
        let shutdown = workers.shutdown.clone();
        struct OwnerGuard {
            running: Arc<AtomicBool>,
            control: pioneer_postgres_pools::WorkSignal,
            shutdown: tokio_util::sync::CancellationToken,
            complete: bool,
        }
        impl Drop for OwnerGuard {
            fn drop(&mut self) {
                if !self.complete {
                    self.running.store(false, Ordering::Release);
                    if !self.shutdown.is_cancelled() {
                        self.control.notify_keys(&[
                            pioneer_crud::GatewayControlWake::NativeRetention.key(),
                        ]);
                    }
                }
            }
        }
        let owner = OwnerGuard {
            running: this.native_terminal_effect_kick_running.clone(),
            control: database.work_signal("gateway.control"),
            shutdown: shutdown.clone(),
            complete: false,
        };
        let worker_signal = signal.clone();
        let worker = async move {
            let mut owner = owner;
            loop {
                this.native_terminal_effect_kick_pending
                    .store(false, Ordering::Release);
                if changes.begin_pass(&database).await.is_err() {
                    warn!(
                        dispatched_count = 0_u64,
                        "native terminal-effect source settlement failed; retry deferred"
                    );
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue;
                }
                let discovery_now = now_timestamp_secs();
                #[cfg(test)]
                let discovery_now = discovery_clock
                    .as_ref()
                    .map_or(discovery_now, |clock| clock());
                let change = worker_signal.changing();
                let (dispatched_count, storage_failed) = match this
                    .process_due_native_terminal_effects(discovery_now, 8)
                    .await
                {
                    Ok(outcome) => (outcome.count, outcome.storage_failed),
                    Err(_error) => (0, true),
                };
                if !storage_failed {
                    change.completed(false);
                } else {
                    drop(change);
                }
                if storage_failed {
                    warn!(
                        dispatched_count,
                        "native terminal-effect kick failed; retry deferred"
                    );
                    // A failed durable deferral/claim must not spin on coalesced
                    // kicks. The quantum has released all database capacity.
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    // Retry settlement after one backoff. A failed discovery
                    // cannot supply a valid deadline head; querying it here
                    // could add a second backoff before the same retry.
                    continue;
                }

                // The raw due head covers quota continuation even if no row
                // dispatched (gate probes, exhausted rows or a stale claim).
                // Future retry, lease and acceptance clocks need no client.
                let deadline = match this
                    .crud_store
                    .next_native_terminal_effect_execution_deadline()
                    .await
                {
                    Ok(deadline) => deadline,
                    Err(_) => {
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        continue;
                    }
                };
                if this
                    .native_terminal_effect_kick_pending
                    .load(Ordering::Acquire)
                {
                    tokio::task::yield_now().await;
                    continue;
                }
                if deadline.is_some() {
                    #[cfg(test)]
                    this.completed_history_preparation_barrier
                        .wait_if_armed("__terminal_effect_before_timer__", &owner.shutdown)
                        .await;
                    changes.wait(deadline).await;
                    tokio::task::yield_now().await;
                    continue;
                }
                // Admission also guards release, so the old owner cannot
                // clear the running flag of a newly admitted replacement.
                let _admission = this
                    .native_turn_event_delivery_workers
                    .admission
                    .lock()
                    .unwrap_or_else(|error| error.into_inner());
                if this
                    .native_terminal_effect_kick_pending
                    .swap(false, Ordering::AcqRel)
                {
                    continue;
                }
                owner.complete = true;
                this.native_terminal_effect_kick_running
                    .store(false, Ordering::Release);
                break;
            }
        };
        workers.tasks.spawn(async move {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => {},
                _ = worker => {},
            }
        });
        drop(_admission);
        signal.notify();
    }

    async fn persist_native_patch_history(
        &self,
        thread_id: &str,
        turn_id: &str,
        item: &pioneer_protocol::TurnItem,
    ) -> Result<()> {
        let parsed = native_patch_history_from_item(item).await?;
        let Some((record, plan_fingerprint, delta)) = parsed else {
            // If terminal observer publication failed after the durable record
            // was inserted, the model-visible item may not contain a history
            // envelope.  Reconcile the aggregate from that existing record;
            // never execute the patch again and never fabricate a record.
            let Some(call_id) = native_patch_call_id(item) else {
                return Ok(());
            };
            let identity = pioneer_tools::apply_patch::history::InvocationIdentity::new(
                thread_id.to_owned(),
                turn_id.to_owned(),
                call_id.to_owned(),
            )
            .map_err(|error| anyhow::anyhow!("invalid native patch identity: {error}"))?;
            let store = PostgresAppliedPatchStore::new(self.crud_store.database_connection());
            if store.get(&identity).await?.is_some() {
                self.project_native_patch_projection(&thread_id, &turn_id, false)
                    .await?;
            }
            return Ok(());
        };
        let call_id = native_patch_call_id(item)
            .ok_or_else(|| anyhow::anyhow!("native apply_patch item is missing its call id"))?;
        if record.identity.thread_id != thread_id
            || record.identity.turn_id != turn_id
            || record.identity.invocation_id != call_id
        {
            bail!("native apply_patch history identity does not match the owning turn item");
        }
        let thread_id = record.identity.thread_id.clone();
        let turn_id = record.identity.turn_id.clone();
        let store = PostgresAppliedPatchStore::new(self.crud_store.database_connection());
        let intent_store = PostgresCommitIntentStore::new(self.crud_store.database_connection());
        // Lifecycle delivery is at-least-once.  A repeated ItemCompleted
        // notification must reuse the immutable record that was already
        // promoted instead of minting a new timestamp/metadata tuple and
        // turning an otherwise harmless replay into a conflicting duplicate.
        if let Some(existing) = store.get(&record.identity).await? {
            if existing.plan_fingerprint != plan_fingerprint {
                bail!("native apply_patch invocation was replayed with a different immutable plan");
            }
            // The operational intent may already have been compacted into its
            // terminal marker.  In that case there is deliberately no row to
            // update; the immutable record is the idempotency authority.
            if let Some(mut promoted) = intent_store.get(&record.identity).await?
                && matches!(
                    promoted.status,
                    pioneer_tools::apply_patch::history::IntentStatus::Pending
                )
            {
                promoted.status = pioneer_tools::apply_patch::history::IntentStatus::Promoted;
                intent_store.update_progress(&promoted).await?;
                intent_store.compact_terminal(&record.identity).await?;
            }
            // Promotion and live projection are separate durable steps.  A
            // crash or projection error may leave the record visible while
            // the aggregate row is absent; repair it from the immutable log.
            self.project_native_patch_projection(&thread_id, &turn_id, false)
                .await?;
            // A duplicated item/completed delivery is not a turn terminal
            // event.  It must not freeze the live projection while later
            // patch invocations in the same turn are still allowed to append.
            // The dedicated TurnCompleted/TurnFailed/TurnBlocked handlers
            // perform finalization once the whole turn is terminal.
            return Ok(());
        }
        let intent = intent_store
            .get(&record.identity)
            .await?
            .ok_or_else(|| anyhow::anyhow!("native apply_patch durable intent is missing"))?;
        let mut record = record;
        // The durable observer allocates the ordinal only after the executor
        // has acquired and revalidated its complete target lock set.  The
        // persisted intent remains authoritative across restart and replay.
        record.commit_ordinal = intent.commit_ordinal;
        if let Some(plan) = intent.recovery_plan.as_ref() {
            record.environment_id = plan.environment_id.clone();
            record.authority = plan.authority;
        }
        record.provenance = PatchHistoryProvenance::NativeEngine;
        record.committed_at_unix_ms = chrono::Utc::now().timestamp_millis();
        let delta = if !delta.is_empty() {
            delta
        } else if !intent.committed_changes.is_empty() {
            AppliedPatchDelta {
                changes: intent.committed_changes.clone(),
                exact: record.exactness.is_exact(),
                side_effects: pioneer_tools::apply_patch::history::PatchSideEffects {
                    exact: record.exactness.is_exact(),
                    ..Default::default()
                },
            }
        } else {
            // If the process-local observer has a record but its PostgreSQL
            // promotion was interrupted, recover the exact snapshots from
            // content-addressed storage. Never substitute the pre-mutation
            // recovery plan: contextual Update may have been replanned against
            // unrelated edits, so that plan can describe different bytes.
            store
                .materialize_delta(&StoredPatchRecord {
                    record: record.clone(),
                    plan_fingerprint,
                })
                .await?
        };
        let domain =
            SnapshotDomain::new(format!("thread:{thread_id}"), "pioneer", "thread_history");
        let snapshots = delta
            .changes
            .iter()
            .flat_map(|change| {
                [
                    change.before.as_ref(),
                    change.after.as_ref(),
                    change.overwritten_destination.as_ref(),
                ]
                .into_iter()
                .flatten()
                .cloned()
            })
            .collect::<Vec<_>>();
        let _inserted = store
            .insert_with_snapshots(
                record.clone(),
                plan_fingerprint,
                &domain,
                snapshots.as_slice(),
            )
            .await?;
        let mut promoted = intent;
        promoted.committed_changes = delta.changes.clone();
        promoted.status = pioneer_tools::apply_patch::history::IntentStatus::Promoted;
        intent_store.update_progress(&promoted).await?;
        self.project_native_patch_projection(&thread_id, &turn_id, false)
            .await?;
        intent_store.compact_terminal(&record.identity).await?;
        Ok(())
    }

    pub(super) async fn project_native_patch_projection(
        &self,
        thread_id: &str,
        turn_id: &str,
        final_state: bool,
    ) -> Result<()> {
        let db = self.crud_store.database_connection();
        let records = PostgresAppliedPatchStore::new(db.clone());
        let intent_store = PostgresCommitIntentStore::new(self.crud_store.database_connection());
        let existing_projection =
            pioneer_tools::apply_patch::history::PostgresTurnDiffStore::new(db.clone())
                .get(thread_id, turn_id)
                .await?;
        let (record_count, _) = records.record_summary_for_turn(thread_id, turn_id).await?;
        let status_ordinal = intent_store
            .max_ordinal_for_turn(thread_id, turn_id)
            .await?;
        // Terminal Agent events are shared by native and CLI-provider turns.
        // A Codex turn has its own AggregateOnly store and no native records or
        // intents; manufacturing an empty NativePatchEngine row here would
        // create two competing diff authorities for the same turn.
        if !has_native_patch_projection_source(
            existing_projection.is_some(),
            record_count,
            status_ordinal,
        ) {
            return Ok(());
        }
        let authority = intent_store
            .authority_for_turn(thread_id, turn_id)
            .await?
            .unwrap_or(TurnDiffAuthority::NativePatchEngine);
        let filesystem_coverage = if final_state {
            self.native_turn_filesystem_coverage(turn_id).await?
        } else {
            TurnFilesystemCoverage::Pending
        };
        let state = crate::patch_history_observer::PostgresPatchObserver::project_live(
            db,
            thread_id.to_owned(),
            turn_id.to_owned(),
            authority,
            final_state,
            filesystem_coverage,
        )
        .await?;
        self.publish_native_patch_projection(&state).await
    }

    async fn publish_native_patch_projection(
        &self,
        state: &pioneer_tools::apply_patch::history::TurnDiffState,
    ) -> Result<()> {
        let Some((stored_thread_id, workspace_id)) = self
            .crud_store
            .get_turn_location(state.turn_id.as_str())
            .await?
        else {
            bail!("native patch projection turn is missing");
        };
        if stored_thread_id != state.thread_id {
            bail!("native patch projection turn belongs to a different thread");
        }
        let payload = pioneer_tools::apply_patch::history::AgentDiffUpdatedProjection::from(state);
        let item = pioneer_protocol::TurnItem::SystemEvent {
            id: crate::cli_runtime::projector::agent_diff_item_id_for_native_turn_id(
                state.turn_id.as_str(),
            ),
            level: pioneer_protocol::SystemEventLevel::Info,
            message: "Diff updated".to_owned(),
            code: Some("agent_diff_updated".to_owned()),
            details: Some(serde_json::json!({
                "status": if state.final_state { "final" } else { "updated" },
                "nativeItemKind": "turn/diff/updated",
                "payload": payload,
            })),
        };
        self.handle_snapshot_agent_event(
            crate::cli_runtime::projector::AgentSnapshotEvent::ItemUpdated {
                notification: pioneer_protocol::ItemUpdatedNotification {
                    workspace_id,
                    thread_id: state.thread_id.clone(),
                    turn_id: state.turn_id.clone(),
                    item,
                },
            },
        )
        .await;
        Ok(())
    }

    async fn finalize_native_patch_projection(&self, thread_id: &str, turn_id: &str) -> Result<()> {
        self.project_native_patch_projection(thread_id, turn_id, true)
            .await
    }

    async fn native_turn_filesystem_coverage(
        &self,
        turn_id: &str,
    ) -> Result<TurnFilesystemCoverage> {
        let mut sources = Vec::new();
        for item_type in ["file_change", "download", "dynamic_tool_call"] {
            for item in self
                .crud_store
                .list_turn_items_by_type(turn_id, item_type)
                .await?
            {
                let source = match item {
                    pioneer_protocol::TurnItem::FileChange {
                        id,
                        tool_name,
                        status,
                        ..
                    } if tool_name != "apply_patch"
                        && status != pioneer_protocol::ToolCallStatus::InProgress =>
                    {
                        Some(TurnFilesystemMutationSource {
                            item_id: id,
                            tool_name,
                            reason: "a separate file mutation tool is not represented by Apply Patch records"
                                .to_owned(),
                        })
                    }
                    pioneer_protocol::TurnItem::Download {
                        id,
                        tool_name,
                        status,
                        ..
                    } if status != pioneer_protocol::ToolCallStatus::InProgress => {
                        Some(TurnFilesystemMutationSource {
                            item_id: id,
                            tool_name,
                            reason: "a download may have written a file outside Apply Patch history"
                                .to_owned(),
                        })
                    }
                    pioneer_protocol::TurnItem::DynamicToolCall {
                        id,
                        tool_name,
                        status,
                        ..
                    } if status != pioneer_protocol::ToolCallStatus::InProgress
                        && !is_known_read_only_filesystem_tool(tool_name.as_str()) =>
                    {
                        Some(TurnFilesystemMutationSource {
                            item_id: id,
                            tool_name,
                            reason: "a dynamic tool may have changed files outside Apply Patch history"
                                .to_owned(),
                        })
                    }
                    _ => None,
                };
                if let Some(source) = source {
                    sources.push(source);
                }
            }
        }
        if sources.is_empty() {
            Ok(TurnFilesystemCoverage::Complete)
        } else {
            sources.sort_by(|left, right| {
                left.item_id
                    .cmp(&right.item_id)
                    .then_with(|| left.tool_name.cmp(&right.tool_name))
            });
            sources.dedup_by(|left, right| {
                left.item_id == right.item_id && left.tool_name == right.tool_name
            });
            sources.truncate(256);
            Ok(TurnFilesystemCoverage::Incomplete {
                reason:
                    "the turn used filesystem-capable tools outside the native Apply Patch engine"
                        .to_owned(),
                sources,
            })
        }
    }

    async fn admit_native_patch_intent(
        &self,
        notification: &pioneer_protocol::ItemStartedNotification,
    ) -> Result<()> {
        let Some(call_id) = native_patch_call_id(&notification.item) else {
            return Ok(());
        };
        let identity = pioneer_tools::apply_patch::history::InvocationIdentity::new(
            notification.thread_id.clone(),
            notification.turn_id.clone(),
            call_id.to_owned(),
        )
        .map_err(|error| anyhow::anyhow!("invalid native patch identity: {error}"))?;
        // ItemStarted delivery is at-least-once.  Do not reject a replay just
        // because the durable record or intent already exists: the canonical
        // apply_patch observer performs the immutable-plan check and returns
        // the existing result (or a fail-closed recovery error) without
        // touching the workspace.
        let admission_permit = reserve_patch_history_capacity().await?;
        let observer = Arc::new(PostgresPatchObserver::new(
            self.crud_store.database_connection(),
            identity.clone(),
            admission_permit,
        ));
        if !pioneer_tools::register_native_patch_observer(&identity, observer) {
            bail!("native apply_patch observer admission capacity is exhausted");
        }
        Ok(())
    }

    pub(super) async fn materialize_native_agent_turn_event(
        &self,
        event: pioneer_crud::CanonicalTurnEventPayload,
        event_timestamp_secs: i64,
        item_started_deadlines: Option<pioneer_crud::TurnItemAttemptDeadlines>,
    ) -> Result<()> {
        self.materialize_native_agent_turn_event_with_cli_blocked_guard(
            event,
            event_timestamp_secs,
            item_started_deadlines,
            None,
        )
        .await
    }

    // Completion of a generation-bound initial Stop belongs to the actor's
    // existing durable publication, not to the lifetime of the HTTP request.
    // Registration alone is never an interruption receipt.
    async fn commit_initial_native_cancellation(
        &self,
        thread_id: &str,
        turn_id: &str,
        reason: &str,
        owner_id: &str,
        generation: u64,
    ) -> Result<()> {
        anyhow::ensure!(
            owner_id == self.turn_execution_owner_id.as_ref(),
            pioneer_crud::UnactivatedTurnPhaseChanged
        );
        let owner = self
            .crud_store
            .get_turn_execution(turn_id)
            .await?
            .ok_or(pioneer_crud::UnactivatedTurnPhaseChanged)?;
        anyhow::ensure!(
            owner.owner_id == owner_id
                && owner.owner_generation == generation
                && owner.thread_id == thread_id,
            pioneer_crud::UnactivatedTurnPhaseChanged
        );
        let context = self
            .crud_store
            .native_cancellation_context(turn_id)
            .await?
            .ok_or(pioneer_crud::NativeCancellationContextUnavailable)?;
        let (workspace_id, mut turn) = self
            .crud_store
            .get_turn(thread_id, turn_id)
            .await?
            .ok_or(pioneer_crud::UnactivatedTurnPhaseChanged)?;
        anyhow::ensure!(
            workspace_id == owner.workspace_id
                && matches!(
                    turn.status,
                    TurnStatus::InProgress | TurnStatus::Interrupted
                ),
            pioneer_crud::UnactivatedTurnPhaseChanged
        );
        turn.status = TurnStatus::Interrupted;
        turn.error = Some(reason.to_owned());
        let preparation = pioneer_agent::post_turn::prepare_native_cancellation(
            context.preparation.clone(),
            reason,
        )
        .map_err(anyhow::Error::msg)?;
        let actor = self
            .user_turn_cancel_intents
            .lock()
            .await
            .get(&(thread_id.to_owned(), turn_id.to_owned()))
            .and_then(|intent| intent.actor_id.clone());
        let acceptance = self
            .crud_store
            .materialize_native_cancellation_owned_at_generation(
                pioneer_crud::CanonicalTurnEventPayload::TurnFailed(TurnFailedNotification {
                    workspace_id: workspace_id.clone(),
                    thread_id: thread_id.to_owned(),
                    turn,
                }),
                now_timestamp_secs(),
                context,
                preparation,
                owner_id,
                actor,
                generation,
            )
            .await;
        #[cfg(test)]
        if acceptance.is_err() {
            self.completed_history_preparation_barrier
                .wait_if_armed(
                    "__initial_stop_terminal_commit_failed__",
                    &tokio_util::sync::CancellationToken::new(),
                )
                .await;
        }
        acceptance?;
        let completion = self.finish_turn_cancellation(&owner).await;
        #[cfg(test)]
        if completion.is_err() {
            self.completed_history_preparation_barrier
                .wait_if_armed(
                    "__initial_stop_terminal_completion_pending__",
                    &tokio_util::sync::CancellationToken::new(),
                )
                .await;
        }
        completion
    }

    async fn finish_turn_cancellation(
        &self,
        owner: &pioneer_crud::TurnExecutionRecord,
    ) -> Result<()> {
        let thread_id = owner.thread_id.as_str();
        let turn_id = owner.turn_id.as_str();
        let workspace_id = owner.workspace_id.as_str();
        let current = self
            .crud_store
            .get_turn_execution(turn_id)
            .await?
            .ok_or(pioneer_crud::UnactivatedTurnPhaseChanged)?;
        anyhow::ensure!(
            current.owner_id == owner.owner_id
                && current.owner_generation == owner.owner_generation
                && current.thread_id == owner.thread_id
                && current.workspace_id == owner.workspace_id,
            pioneer_crud::UnactivatedTurnPhaseChanged
        );
        let projected = self
            .crud_store
            .get_turn(thread_id, turn_id)
            .await?
            .ok_or(pioneer_crud::UnactivatedTurnPhaseChanged)?;
        if projected.1.status == TurnStatus::InProgress {
            return Err(NativeTurnControlTransitionPending.into());
        }

        anyhow::ensure!(
            projected.0 == owner.workspace_id && projected.1.status == TurnStatus::Interrupted,
            pioneer_crud::UnactivatedTurnPhaseChanged
        );
        if let Some(response) =
            pioneer_crud::load_agent_turn_response(&self.crud_store.database_connection(), turn_id)
                .await?
        {
            let execution = pioneer_crud::load_agent_execution(
                &self.crud_store.database_connection(),
                &response.execution_id,
            )
            .await?
            .ok_or(pioneer_crud::UnactivatedTurnPhaseChanged)?;
            // Tasks retain their own aggregate cleanup protocol. Direct Threads
            // and ordinary roots finish their exact resources before completion.
            if execution.parent_task_id.is_none() {
                anyhow::ensure!(
                    self.crud_store
                        .finalize_terminal_agent_turn_owned(
                            owner,
                            &response.execution_id,
                            pioneer_crud::utc_now(),
                        )
                        .await?,
                    pioneer_crud::UnactivatedTurnPhaseChanged
                );
            }
        }

        if !self
            .synchronize_projected_native_terminal_turn(workspace_id, thread_id, turn_id)
            .await?
        {
            return Err(NativeTurnControlTransitionPending.into());
        }
        let current = self
            .crud_store
            .get_turn_execution(turn_id)
            .await?
            .ok_or(pioneer_crud::UnactivatedTurnPhaseChanged)?;
        anyhow::ensure!(
            current.owner_id == owner.owner_id
                && current.owner_generation == owner.owner_generation
                && current.thread_id == owner.thread_id
                && current.workspace_id == owner.workspace_id,
            pioneer_crud::UnactivatedTurnPhaseChanged
        );
        Ok(())
    }

    async fn cancel_cli_after_initial_phase(
        &self,
        expected: &pioneer_crud::TurnExecutionRecord,
        notification: TurnFailedNotification,
        actor: Option<String>,
        timestamp: i64,
    ) -> Result<()> {
        let selected = self
            .crud_store
            .get_cli_runtime_turn_binding_control(&expected.turn_id)
            .await?
            .ok_or(pioneer_crud::UnactivatedTurnPhaseChanged)?;
        let selected_attempt = self
            .crud_store
            .latest_cli_runtime_turn_attempt(&expected.turn_id)
            .await?
            .ok_or(pioneer_crud::UnactivatedTurnPhaseChanged)?;
        let transition = Arc::new(
            self.cli_runtime_turn_resume_transition(&expected.turn_id)
                .await?
                .ok_or(pioneer_crud::UnactivatedTurnPhaseChanged)?,
        );
        // Re-read under the selected session gate. Neither a new binding nor
        // another durable owner/generation inherits this early Stop's proof.
        let binding = self
            .crud_store
            .get_cli_runtime_turn_binding_control(&expected.turn_id)
            .await?
            .ok_or(pioneer_crud::UnactivatedTurnPhaseChanged)?;
        anyhow::ensure!(
            binding.turn_id == selected.turn_id
                && binding.thread_id == selected.thread_id
                && binding.workspace_id == selected.workspace_id
                && binding.runtime_id == selected.runtime_id
                && binding.runtime_kind == selected.runtime_kind
                && binding.continuation_thread_id == selected.continuation_thread_id
                && binding.native_thread_id == selected.native_thread_id,
            pioneer_crud::UnactivatedTurnPhaseChanged
        );
        let source = self
            .crud_store
            .cli_runtime_turn_terminal_control_guard(&binding)
            .await?
            .ok_or(pioneer_crud::UnactivatedTurnPhaseChanged)?;
        anyhow::ensure!(
            source.execution_owner.as_ref()
                == Some(&(expected.owner_id.clone(), expected.owner_generation))
                && binding.workspace_id == expected.workspace_id
                && binding.thread_id == expected.thread_id
                && source
                    .attempt
                    .as_ref()
                    .is_some_and(|attempt| attempt.id == selected_attempt.id),
            pioneer_crud::UnactivatedTurnPhaseChanged
        );
        let reason = notification
            .turn
            .error
            .clone()
            .unwrap_or_else(|| "turn interrupted".into());
        if source.turn_status == TurnStatus::InProgress {
            anyhow::ensure!(
                source
                    .attempt
                    .as_ref()
                    .is_some_and(|attempt| attempt.status.is_active()),
                pioneer_crud::UnactivatedTurnPhaseChanged
            );
            self.crud_store
                .materialize_cli_runtime_cancellation_owned_as(
                    notification,
                    expected,
                    &source,
                    actor,
                    timestamp,
                )
                .await?;
        } else {
            // Activation may have observed this same public cancellation intent
            // while retaining the gate. Confirm its terminal; never append again.
            anyhow::ensure!(
                source.turn_status == TurnStatus::Interrupted,
                pioneer_crud::UnactivatedTurnPhaseChanged
            );
        }
        // Cleanup is the existing CLI binding/attempt lifecycle. Completion
        // still requires projection and the exact terminal resource release.
        self.finish_turn_cancellation(expected)
            .await
            .context(NativeTurnControlTransitionPending)?;
        anyhow::ensure!(
            self.cleanup_cli_runtime_terminal_turn_status_with_transition(
                &binding,
                TurnStatus::Interrupted,
                &reason,
                Some(&transition)
            )
            .await,
            NativeTurnControlTransitionPending
        );
        Ok(())
    }

    // A single Stop may cross initial actor admission while its early writer
    // waits. Re-observe the exact durable owner, then use the existing control
    // command only for the proved initial registration phase. None means the
    // actor confirmed canonical completion, never merely a missing context.
    async fn cancellation_context_after_initial_phase(
        &self,
        expected: &pioneer_crud::TurnExecutionRecord,
        reason: &str,
    ) -> Result<Option<pioneer_crud::NativeCancellationContext>> {
        let revalidate = |current: &pioneer_crud::TurnExecutionRecord| -> Result<()> {
            anyhow::ensure!(
                current.owner_id == expected.owner_id
                    && current.owner_generation == expected.owner_generation
                    && current.thread_id == expected.thread_id
                    && current.workspace_id == expected.workspace_id,
                pioneer_crud::UnactivatedTurnPhaseChanged
            );
            Ok(())
        };
        let current = self
            .crud_store
            .get_turn_execution(&expected.turn_id)
            .await?
            .ok_or(pioneer_crud::UnactivatedTurnPhaseChanged)?;
        revalidate(&current)?;
        if let Some(context) = self
            .crud_store
            .native_cancellation_context(&expected.turn_id)
            .await?
        {
            return Ok(Some(context));
        }
        if let Some((actor_generation, run_id)) = self
            .agent_manager
            .turn_owner_waiting_for_cancellation_context(&expected.thread_id, &expected.turn_id)
            .await
        {
            let canonical_accepted = self
                .agent_manager
                .cancel_turn_for_generation(
                    &expected.thread_id,
                    &expected.turn_id,
                    reason,
                    actor_generation,
                    run_id,
                    (expected.owner_id.clone(), expected.owner_generation),
                )
                .await?;
            if canonical_accepted {
                // The receipt proves the fenced canonical write and cleanup.
                // Fallible reads after it cannot revoke that accepted outcome.
                return Ok(None);
            }
        }
        let current = self
            .crud_store
            .get_turn_execution(&expected.turn_id)
            .await?
            .ok_or(pioneer_crud::UnactivatedTurnPhaseChanged)?;
        revalidate(&current)?;
        self.crud_store
            .native_cancellation_context(&expected.turn_id)
            .await?
            .map(Some)
            .ok_or_else(|| pioneer_crud::NativeCancellationContextUnavailable.into())
    }

    async fn materialize_native_agent_turn_event_with_cli_blocked_guard(
        &self,
        event: pioneer_crud::CanonicalTurnEventPayload,
        event_timestamp_secs: i64,
        item_started_deadlines: Option<pioneer_crud::TurnItemAttemptDeadlines>,
        cli_blocked_guard: Option<pioneer_protocol::CliRuntimeBlockedTurnGuard>,
    ) -> Result<()> {
        let cancellation_actor = if matches!(&event,
            pioneer_crud::CanonicalTurnEventPayload::TurnFailed(n)
            if n.turn.status == TurnStatus::Interrupted)
        {
            self.user_turn_cancel_intents
                .lock()
                .await
                .get(&(event.thread_id().to_owned(), event.turn_id().to_owned()))
                .and_then(|intent| intent.actor_id.clone())
        } else {
            None
        };
        let interruption = matches!(&event,
            pioneer_crud::CanonicalTurnEventPayload::TurnFailed(n)
                if n.turn.status == TurnStatus::Interrupted);
        let interruption_target = interruption.then(|| {
            (
                event.workspace_id().to_owned(),
                event.thread_id().to_owned(),
                event.turn_id().to_owned(),
            )
        });
        let guarded_cli_blocked_commit = cli_blocked_guard.is_some();
        let activates_terminal_effects = matches!(
            &event,
            pioneer_crud::CanonicalTurnEventPayload::TurnCompleted(_)
                | pioneer_crud::CanonicalTurnEventPayload::TurnFailed(_)
                | pioneer_crud::CanonicalTurnEventPayload::TurnBlocked(_)
        );
        let mut preactivation_cancellation = None;
        let mut cancellation_generation = None;
        let mut interruption_owner = None;
        let cancellation = if let pioneer_crud::CanonicalTurnEventPayload::TurnFailed(notification) =
            &event
            && notification.turn.status == TurnStatus::Interrupted
        {
            let mut context = self
                .crud_store
                .native_cancellation_context(&notification.turn.id)
                .await?;
            let execution = self
                .crud_store
                .get_turn_execution(&notification.turn.id)
                .await?;
            interruption_owner = execution.clone();
            if context.is_none() {
                let actor_generation = self
                    .agent_manager
                    .turn_owner_generation(&notification.thread_id, &notification.turn.id)
                    .await;
                let registration_pending = self
                    .agent_manager
                    .turn_owner_waiting_for_cancellation_context(
                        &notification.thread_id,
                        &notification.turn.id,
                    )
                    .await;
                let cli_attempt = self
                    .crud_store
                    .latest_cli_runtime_turn_attempt(&notification.turn.id)
                    .await?;
                if actor_generation.is_some()
                    && registration_pending.map(|(generation, _)| generation) != actor_generation
                {
                    // Registration may have completed after the first read.
                    // A completed phase still requires the actual context.
                    context = self
                        .crud_store
                        .native_cancellation_context(&notification.turn.id)
                        .await?;
                }
                if let Some(expected) = execution.as_ref().filter(|e| {
                    e.owner_id == self.turn_execution_owner_id.as_ref()
                        && (actor_generation.is_none()
                            || registration_pending.map(|(generation, _)| generation)
                                == actor_generation)
                        && e.thread_id == notification.thread_id
                        && e.workspace_id == notification.workspace_id
                        && (e.started_at.is_none()
                            || e.status == pioneer_crud::TurnExecutionStatus::Starting
                            || (actor_generation.is_some()
                                && registration_pending.map(|(generation, _)| generation)
                                    == actor_generation
                                && matches!(
                                    e.executor_kind,
                                    pioneer_crud::TurnExecutorKind::NativeAgent
                                        | pioneer_crud::TurnExecutorKind::ApiProvider
                                )))
                        && matches!(
                            e.status,
                            pioneer_crud::TurnExecutionStatus::Starting
                                | pioneer_crud::TurnExecutionStatus::Queued
                                | pioneer_crud::TurnExecutionStatus::Running
                                | pioneer_crud::TurnExecutionStatus::Interrupted
                        )
                }) && cli_attempt.is_none()
                    && context.is_none()
                {
                    if actor_generation.is_some() {
                        context = self
                            .cancellation_context_after_initial_phase(
                                expected,
                                notification
                                    .turn
                                    .error
                                    .as_deref()
                                    .unwrap_or("turn interrupted"),
                            )
                            .await?;
                        if context.is_none() {
                            return Ok(());
                        }
                    } else {
                        preactivation_cancellation = Some(expected.clone());
                    }
                }
                if context.is_none()
                    && preactivation_cancellation.is_none()
                    && (execution.as_ref().is_some_and(|e| {
                        matches!(
                            e.executor_kind,
                            pioneer_crud::TurnExecutorKind::NativeAgent
                                | pioneer_crud::TurnExecutorKind::ApiProvider
                        )
                    }) || actor_generation.is_some()
                        || (execution.as_ref().is_none_or(|e| {
                            e.executor_kind != pioneer_crud::TurnExecutorKind::CliRuntime
                        }) && self
                            .crud_store
                            .get_turn_runtime_snapshot(&notification.turn.id)
                            .await?
                            .is_some()))
                {
                    return Err(pioneer_crud::NativeCancellationContextUnavailable.into());
                }
            }
            if let Some(context) = context {
                cancellation_generation = execution.as_ref().map(|e| e.owner_generation);
                let preparation = pioneer_agent::post_turn::prepare_native_cancellation(
                    context.preparation.clone(),
                    notification
                        .turn
                        .error
                        .as_deref()
                        .unwrap_or("turn interrupted"),
                )
                .map_err(anyhow::Error::msg)?;
                Some((context, preparation))
            } else {
                None
            }
        } else {
            None
        };
        #[cfg(test)]
        if matches!(&event, pioneer_crud::CanonicalTurnEventPayload::TurnFailed(n)
            if n.turn.status == TurnStatus::Interrupted)
        {
            let barrier = self
                .native_cancellation_materialization_barrier
                .lock()
                .await
                .take();
            if let Some((reached, release)) = barrier {
                reached.notify_one();
                release.notified().await;
            }
            if let Some(error) = self
                .native_cancellation_materialization_failure
                .lock()
                .await
                .take()
            {
                // Fault before canonical commit and before any DB capacity.
                return Err(error.into());
            }
        }
        let crud_store = Arc::clone(&self.crud_store);
        let turn_execution_owner_id = Arc::clone(&self.turn_execution_owner_id);
        let early_cancellation = preactivation_cancellation.is_some();
        let phase_processor = preactivation_cancellation.as_ref().map(|_| self.clone());
        // Projection is one durable transaction, but it is reached from several
        // already-deep orchestration paths (including terminal recovery).  Keep
        // it in an awaited, abort-on-drop task so SeaORM does not inherit the
        // caller's poll stack.  Awaiting preserves event order; cancellation
        // still rolls back an in-flight transaction.
        let result = match message_fresh_task(
            crate::database::attribution::scope_database_workload_result(
                pioneer_observability::DatabaseWorkload::TurnEventCommit,
                pioneer_observability::DatabaseOperationSite::TurnEventCommit,
                async move {
                    if let Some(guard) = cli_blocked_guard {
                        let pioneer_crud::CanonicalTurnEventPayload::TurnBlocked(notification) =
                            event
                        else {
                            anyhow::bail!(
                                "CLI Blocked guard attached to a different lifecycle event"
                            );
                        };
                        anyhow::ensure!(
                            crud_store
                                .materialize_cli_runtime_blocked_turn_guarded(
                                    notification,
                                    &guard,
                                    turn_execution_owner_id.as_ref(),
                                    event_timestamp_secs
                                )
                                .await?,
                            "CLI Blocked observation superseded by its source"
                        );
                        return Ok(());
                    }
                    if let Some(expected) = preactivation_cancellation {
                        let early = crud_store
                            .materialize_unactivated_turn_cancellation_owned_as(
                                event.clone(),
                                event_timestamp_secs,
                                expected.clone(),
                                turn_execution_owner_id.as_ref(),
                                cancellation_actor.clone(),
                            )
                            .await;
                        match early {
                            Err(error)
                                if error
                                    .downcast_ref::<pioneer_crud::UnactivatedTurnPhaseChanged>()
                                    .is_some() =>
                            {
                                // One bounded phase transition, never a retry of
                                // arbitrary storage/authorization failures. The
                                // writer also fences the normal path generation.
                                let current = crud_store
                                    .get_turn_execution(&expected.turn_id)
                                    .await?
                                    .ok_or(pioneer_crud::UnactivatedTurnPhaseChanged)?;
                                anyhow::ensure!(
                                    current.owner_id == expected.owner_id
                                        && current.owner_generation == expected.owner_generation
                                        && current.thread_id == expected.thread_id
                                        && current.workspace_id == expected.workspace_id,
                                    pioneer_crud::UnactivatedTurnPhaseChanged
                                );
                                let pioneer_crud::CanonicalTurnEventPayload::TurnFailed(
                                    notification,
                                ) = &event
                                else {
                                    anyhow::bail!("early cancellation lost its interruption event");
                                };
                                if current.executor_kind
                                    == pioneer_crud::TurnExecutorKind::CliRuntime
                                    && crud_store
                                        .latest_cli_runtime_turn_attempt(&expected.turn_id)
                                        .await?
                                        .is_some()
                                {
                                    #[cfg(test)]
                                    phase_processor
                                        .as_ref()
                                        .expect("early cancellation owns its phase caller")
                                        .completed_history_preparation_barrier
                                        .wait_if_armed(
                                            "__early_stop_cli_after_phase_change__",
                                            &tokio_util::sync::CancellationToken::new(),
                                        )
                                        .await;
                                    return phase_processor
                                        .as_ref()
                                        .expect("early cancellation owns its phase caller")
                                        .cancel_cli_after_initial_phase(
                                            &expected,
                                            notification.clone(),
                                            cancellation_actor,
                                            event_timestamp_secs,
                                        )
                                        .await;
                                }
                                let context = phase_processor
                                    .as_ref()
                                    .expect("early cancellation owns its phase caller")
                                    .cancellation_context_after_initial_phase(
                                        &expected,
                                        notification
                                            .turn
                                            .error
                                            .as_deref()
                                            .unwrap_or("turn interrupted"),
                                    )
                                    .await?;
                                let Some(context) = context else {
                                    return Ok(());
                                };
                                let preparation =
                                    pioneer_agent::post_turn::prepare_native_cancellation(
                                        context.preparation.clone(),
                                        notification
                                            .turn
                                            .error
                                            .as_deref()
                                            .unwrap_or("turn interrupted"),
                                    )
                                    .map_err(anyhow::Error::msg)?;
                                crud_store
                                    .materialize_native_cancellation_owned_at_generation(
                                        event,
                                        event_timestamp_secs,
                                        context,
                                        preparation,
                                        turn_execution_owner_id.as_ref(),
                                        cancellation_actor,
                                        expected.owner_generation,
                                    )
                                    .await?;
                                return phase_processor
                                    .as_ref()
                                    .expect("early cancellation owns its phase caller")
                                    .finish_turn_cancellation(&expected)
                                    .await
                                    .context(NativeTurnControlTransitionPending);
                            }
                            result => {
                                result?;
                                return phase_processor
                                    .as_ref()
                                    .expect("early cancellation owns its phase caller")
                                    .finish_turn_cancellation(&expected)
                                    .await
                                    .context(NativeTurnControlTransitionPending);
                            }
                        }
                    }
                    if let Some((context, preparation)) = cancellation {
                        if let Some(generation) = cancellation_generation {
                            return crud_store
                                .materialize_native_cancellation_owned_at_generation(
                                    event,
                                    event_timestamp_secs,
                                    context,
                                    preparation,
                                    turn_execution_owner_id.as_ref(),
                                    cancellation_actor,
                                    generation,
                                )
                                .await;
                        }
                        return crud_store
                            .materialize_native_cancellation_owned_as(
                                event,
                                event_timestamp_secs,
                                context,
                                preparation,
                                turn_execution_owner_id.as_ref(),
                                cancellation_actor,
                            )
                            .await;
                    }
                    crud_store
                        .materialize_native_agent_turn_event_owned_as(
                            event,
                            event_timestamp_secs,
                            item_started_deadlines,
                            turn_execution_owner_id.as_ref(),
                            cancellation_actor,
                        )
                        .await
                },
            ),
        )
        .await
        {
            Ok(result) => result,
            Err(error) => Err(anyhow::anyhow!(
                "native turn event materialization task did not finish: {error}"
            )),
        };
        match result {
            Ok(()) => {
                if interruption {
                    self.kick_native_turn_event_deliveries();
                    self.kick_native_terminal_effects();
                }
                async {
                    if !early_cancellation
                        && let Some((workspace, thread, turn)) = interruption_target.as_ref()
                    {
                        if let Some(owner) = interruption_owner.as_ref() {
                            self.finish_turn_cancellation(owner).await?;
                            return Ok(());
                        }
                        let projected = self.crud_store.get_turn(thread, turn).await?;
                        if !projected.as_ref().is_some_and(|(scope, saved)| {
                            scope == workspace && saved.status == TurnStatus::Interrupted
                        }) || !self
                            .synchronize_projected_native_terminal_turn(workspace, thread, turn)
                            .await?
                        {
                            return Err(NativeTurnControlTransitionPending.into());
                        }
                    }
                    Ok::<_, anyhow::Error>(())
                }
                .await
                .context(NativeTurnControlTransitionPending)?;
                #[cfg(test)]
                if guarded_cli_blocked_commit {
                    self.completed_history_preparation_barrier
                        .wait_if_armed(
                            "__cli_blocked_after_atomic_commit__",
                            &tokio_util::sync::CancellationToken::new(),
                        )
                        .await;
                }
                #[cfg(not(test))]
                let _ = guarded_cli_blocked_commit;
                if !interruption {
                    self.kick_native_turn_event_deliveries();
                    if activates_terminal_effects {
                        self.kick_native_terminal_effects();
                    }
                }
                Ok(())
            }
            Err(error) if pioneer_crud::turn_event_was_appended_before_error(&error) => {
                // The canonical event is the authoritative commit. A read-model
                // predecessor backlog is recoverable projection work and must
                // not restart execution. Cancellation completion still waits for
                // projection; other events retain their producer ACK semantics.
                self.kick_native_turn_event_deliveries();
                if activates_terminal_effects {
                    self.kick_native_terminal_effects();
                }
                warn!(
                    error = %format!("{error:#}"),
                    "native event committed while its ordered projection remains pending"
                );
                if interruption { Err(error) } else { Ok(()) }
            }
            Err(error)
                if interruption
                    && error
                        .downcast_ref::<NativeTurnControlTransitionPending>()
                        .is_some() =>
            {
                self.kick_native_turn_event_deliveries();
                self.kick_native_terminal_effects();
                Err(error)
            }
            Err(error) => Err(error),
        }
    }

    pub(super) async fn process_claimed_native_turn_event_delivery(
        &self,
        delivery: pioneer_crud::ClaimedTurnEventDeliveryRecord,
    ) -> Result<()> {
        let settlement = self
            .prepare_native_turn_event_delivery_settlement(delivery)
            .await;
        self.crud_store
            .settle_turn_event_deliveries(&[settlement])
            .await?;
        Ok(())
    }

    async fn prepare_native_turn_event_delivery_settlement(
        &self,
        delivery: pioneer_crud::ClaimedTurnEventDeliveryRecord,
    ) -> pioneer_crud::TurnEventDeliverySettlement {
        use pioneer_crud::{TurnEventDeliveryOutcome as Outcome, TurnEventDeliverySettlement};
        let outcome = if delivery.consumer == pioneer_crud::NATIVE_TURN_EVENT_LIVE_CONSUMER
            && self.foreground_starts.pending(
                delivery.event.payload.thread_id(),
                delivery.event.payload.turn_id(),
            ) {
            Outcome::ForegroundDeferred
        } else {
            match tokio::time::timeout(
                Duration::from_secs(5),
                self.deliver_native_turn_event(&delivery),
            )
            .await
            .map_err(|_| anyhow::anyhow!("optional turn-event delivery timed out"))
            .and_then(|result| result)
            {
                Ok(()) => Outcome::Delivered,
                Err(error) => Outcome::Failed {
                    attempt_count: delivery.attempt_count,
                    error: format!("{error:#}"),
                },
            }
        };
        TurnEventDeliverySettlement {
            id: delivery.id,
            claim_token: delivery.claim_token,
            at_unix: now_timestamp_secs(),
            outcome,
        }
    }

    async fn deliver_native_turn_event(
        &self,
        delivery: &pioneer_crud::ClaimedTurnEventDeliveryRecord,
    ) -> Result<()> {
        match delivery.consumer.as_str() {
            pioneer_crud::NATIVE_TURN_EVENT_LIVE_CONSUMER => {
                self.deliver_native_turn_event_live(&delivery.event.payload)
                    .await
            }
            pioneer_crud::NATIVE_TURN_EVENT_EPISODIC_CONSUMER => {
                let notification = match &delivery.event.payload {
                    pioneer_crud::CanonicalTurnEventPayload::ItemCompleted(notification) => {
                        notification.clone()
                    }
                    pioneer_crud::CanonicalTurnEventPayload::ItemUpdated(notification) => {
                        pioneer_protocol::ItemCompletedNotification {
                            workspace_id: notification.workspace_id.clone(),
                            thread_id: notification.thread_id.clone(),
                            turn_id: notification.turn_id.clone(),
                            item: notification.item.clone(),
                        }
                    }
                    _ => bail!("episodic delivery references unsupported event"),
                };
                self.ingest_committed_thread_item_with_result(&notification)
                    .await
            }
            consumer => bail!("unknown native turn-event delivery consumer `{consumer}`"),
        }
    }

    /// Synchronize loaded control state only from the projected durable Turn.
    /// A conflicting provisional terminal remains untouched: live delivery must
    /// retain its existing outbox obligation until the local transition resolves.
    /// Returns false while the authoritative terminal projection is unavailable.
    pub(super) async fn synchronize_projected_native_terminal_turn(
        &self,
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
    ) -> Result<bool> {
        let expected_owner = self
            .crud_store
            .get_turn_execution(turn_id)
            .await?
            .map(|owner| (owner.owner_id, owner.owner_generation));
        let Some((workspace, terminal)) = self.crud_store.get_turn(thread_id, turn_id).await?
        else {
            return Ok(false);
        };
        anyhow::ensure!(workspace == workspace_id, "terminal Turn workspace changed");
        anyhow::ensure!(
            terminal.id == turn_id,
            "projected terminal Turn identity changed"
        );
        if terminal.status == TurnStatus::InProgress {
            // Acceptance alone fences execution, but cannot confirm memory state.
            return Ok(false);
        }
        #[cfg(test)]
        self.completed_history_preparation_barrier
            .wait_if_armed(
                "__agent_terminal_before_memory_sync__",
                &tokio_util::sync::CancellationToken::new(),
            )
            .await;
        if !self
            .thread_manager
            .commit_terminal_turn_if_current(workspace_id, thread_id, &terminal, async {
                let projection = self.crud_store.get_turn(thread_id, turn_id).await?;
                let owner = self
                    .crud_store
                    .get_turn_execution(turn_id)
                    .await?
                    .map(|owner| (owner.owner_id, owner.owner_generation));
                Ok(owner == expected_owner
                    && projection.as_ref().is_some_and(|(workspace, turn)| {
                        workspace == workspace_id && turn == &terminal
                    }))
            })
            .await?
        {
            return Ok(false);
        }
        if let Some(thread) = self.thread_manager.thread_get(thread_id).await {
            let targets = thread
                .turns
                .iter()
                .filter(|turn| turn.id == terminal.id)
                .collect::<Vec<_>>();
            if thread.workspace_id != workspace_id
                || targets.len() > 1
                || targets.iter().any(|turn| *turn != &terminal)
            {
                return Ok(false); // resume won after synchronization
            }
            self.send_notification_to_thread_subscribers(
                thread_id,
                events::THREAD_UPDATED,
                &ThreadUpdatedNotification {
                    thread,
                    placement: None,
                },
            )
            .await;
        }
        Ok(true)
    }

    async fn deliver_native_turn_event_live(
        &self,
        payload: &pioneer_crud::CanonicalTurnEventPayload,
    ) -> Result<()> {
        // A pending foreground publisher never occupies a delivery slot while
        // waiting. Existing claimed-delivery failure/retry owns the event body.
        if self
            .foreground_starts
            .pending(payload.thread_id(), payload.turn_id())
        {
            bail!("foreground start publication is pending");
        }
        use pioneer_crud::CanonicalTurnEventPayload as Event;

        let terminal = match payload {
            Event::TurnCompleted(n) => Some((&n.workspace_id, &n.thread_id, &n.turn)),
            Event::TurnFailed(n) => Some((&n.workspace_id, &n.thread_id, &n.turn)),
            // Blocked has an explicit resume lifecycle. Optional delivery must
            // not introduce a memory transition into that admission path.
            Event::TurnBlocked(_) => None,
            _ => None,
        };
        if let Some((workspace_id, thread_id, turn)) = terminal {
            // The outbox claim already proves canonical acceptance.
            // A matching local result is confirmed by that exact event, even if
            // aggregate hydration adds author or prompt metadata to the DB Turn.
            let matches_canonical = self
                .thread_manager
                .turn_get(thread_id, &turn.id)
                .await
                .is_some_and(|(workspace, current)| workspace == *workspace_id && current == *turn);
            if !matches_canonical {
                anyhow::ensure!(
                    self.synchronize_projected_native_terminal_turn(
                        workspace_id,
                        thread_id,
                        &turn.id,
                    )
                    .await?,
                    "canonical terminal projection is pending before control synchronization"
                );
            }
        }
        match payload {
            Event::ItemStarted(notification) => {
                if let TurnItem::DynamicToolCall {
                    id,
                    tool_name,
                    status,
                    ..
                } = &notification.item
                {
                    self.workflow_stream.tool_event(
                        &notification.thread_id,
                        &notification.turn_id,
                        id,
                        tool_name,
                        *status,
                    );
                }
                let mut presented = notification.clone();
                pioneer_protocol::compact_html_timeline_item(&mut presented.item);
                self.send_notification_to_thread_subscribers(
                    notification.thread_id.as_str(),
                    events::ITEM_STARTED,
                    &presented,
                )
                .await;
                self.notify_semantic_timeline_item_changed(
                    notification.workspace_id.as_str(),
                    notification.thread_id.as_str(),
                    notification.turn_id.as_str(),
                    &notification.item,
                    Some("in_progress"),
                )
                .await;
            }
            Event::ItemCompleted(notification) => {
                if let TurnItem::DynamicToolCall {
                    id,
                    tool_name,
                    status,
                    ..
                } = &notification.item
                {
                    self.workflow_stream.tool_event(
                        &notification.thread_id,
                        &notification.turn_id,
                        id,
                        tool_name,
                        *status,
                    );
                }
                self.register_artifacts_for_completed_item(notification)
                    .await;
                let mut presented = notification.clone();
                pioneer_protocol::compact_html_timeline_item(&mut presented.item);
                self.send_notification_to_thread_subscribers(
                    notification.thread_id.as_str(),
                    events::ITEM_COMPLETED,
                    &presented,
                )
                .await;
                self.notify_semantic_timeline_item_changed(
                    notification.workspace_id.as_str(),
                    notification.thread_id.as_str(),
                    notification.turn_id.as_str(),
                    &notification.item,
                    Some("completed"),
                )
                .await;
                if matches!(&notification.item, TurnItem::SystemEvent {
                    level: SystemEventLevel::Warning, code: Some(code), ..
                } if code == "codex_request_retried")
                    && let Some(target) = self
                        .crud_store
                        .codex_retry_notice_target(&notification.thread_id, &notification.turn_id)
                        .await?
                {
                    // Invalidate the existing parent Task card, never publish a
                    // child payload as a parent event or create a canonical copy.
                    self.notify_semantic_timeline_blocks_changed(
                        &target.workspace_id,
                        &target.thread_id,
                        vec![pioneer_crud::detached_task_run_block_id(
                            &target.turn_id,
                            &target.task.id,
                        )],
                        Vec::new(),
                    )
                    .await;
                }
            }
            Event::ItemUpdated(notification) => {
                let mut presented = notification.clone();
                pioneer_protocol::compact_html_timeline_item(&mut presented.item);
                self.send_notification_to_thread_subscribers(
                    notification.thread_id.as_str(),
                    events::ITEM_UPDATED,
                    &presented,
                )
                .await;
                self.notify_semantic_timeline_item_changed(
                    notification.workspace_id.as_str(),
                    notification.thread_id.as_str(),
                    notification.turn_id.as_str(),
                    &notification.item,
                    None,
                )
                .await;
            }
            Event::ItemToolRetryScheduled(notification) => {
                self.send_notification_to_thread_subscribers(
                    notification.thread_id.as_str(),
                    events::ITEM_TOOL_RETRY_SCHEDULED,
                    notification,
                )
                .await;
                self.notify_semantic_timeline_work_item_id_changed(
                    notification.workspace_id.as_str(),
                    notification.thread_id.as_str(),
                    notification.turn_id.as_str(),
                    notification.item_id.as_str(),
                )
                .await;
            }
            Event::ItemToolRetryResolved(notification) => {
                self.send_notification_to_thread_subscribers(
                    notification.thread_id.as_str(),
                    events::ITEM_TOOL_RETRY_RESOLVED,
                    notification,
                )
                .await;
                self.notify_semantic_timeline_work_item_id_changed(
                    notification.workspace_id.as_str(),
                    notification.thread_id.as_str(),
                    notification.turn_id.as_str(),
                    notification.item_id.as_str(),
                )
                .await;
            }
            Event::ItemToolRetryExhausted(notification) => {
                self.send_notification_to_thread_subscribers(
                    notification.thread_id.as_str(),
                    events::ITEM_TOOL_RETRY_EXHAUSTED,
                    notification,
                )
                .await;
                self.notify_semantic_timeline_work_item_id_changed(
                    notification.workspace_id.as_str(),
                    notification.thread_id.as_str(),
                    notification.turn_id.as_str(),
                    notification.item_id.as_str(),
                )
                .await;
            }
            Event::TurnToolLoopBudgetExceeded(notification) => {
                self.send_notification_to_thread_subscribers(
                    notification.thread_id.as_str(),
                    events::TURN_TOOL_LOOP_BUDGET_EXCEEDED,
                    notification,
                )
                .await;
            }
            Event::TurnExecutionWindowStarted(notification) => {
                self.send_notification_to_thread_subscribers(
                    notification.thread_id.as_str(),
                    events::TURN_EXECUTION_WINDOW_STARTED,
                    notification,
                )
                .await;
            }
            Event::TurnExecutionWindowExhausted(notification) => {
                self.send_notification_to_thread_subscribers(
                    notification.thread_id.as_str(),
                    events::TURN_EXECUTION_WINDOW_EXHAUSTED,
                    notification,
                )
                .await;
            }
            Event::TurnExecutionWindowCheckpointed(notification) => {
                self.send_notification_to_thread_subscribers(
                    notification.thread_id.as_str(),
                    events::TURN_EXECUTION_WINDOW_CHECKPOINTED,
                    notification,
                )
                .await;
            }
            Event::TurnExecutionWindowContinued(notification) => {
                self.send_notification_to_thread_subscribers(
                    notification.thread_id.as_str(),
                    events::TURN_EXECUTION_WINDOW_CONTINUED,
                    notification,
                )
                .await;
            }
            Event::TurnExecutionWindowBlocked(notification) => {
                self.send_notification_to_thread_subscribers(
                    notification.thread_id.as_str(),
                    events::TURN_EXECUTION_WINDOW_BLOCKED,
                    notification,
                )
                .await;
            }
            Event::ItemTimeoutDetected(notification) => {
                self.send_notification_to_thread_subscribers(
                    notification.thread_id.as_str(),
                    events::ITEM_TIMEOUT_DETECTED,
                    notification,
                )
                .await;
            }
            Event::ItemRecoveryOpened(notification) => {
                self.send_notification_to_thread_subscribers(
                    notification.thread_id.as_str(),
                    events::ITEM_RECOVERY_OPENED,
                    notification,
                )
                .await;
            }
            Event::ItemRecoveryAttached(notification) => {
                self.send_notification_to_thread_subscribers(
                    notification.thread_id.as_str(),
                    events::ITEM_RECOVERY_ATTACHED,
                    notification,
                )
                .await;
            }
            Event::ItemRetryScheduled(notification) => {
                self.send_notification_to_thread_subscribers(
                    notification.thread_id.as_str(),
                    events::ITEM_RETRY_SCHEDULED,
                    notification,
                )
                .await;
            }
            Event::ItemRetryAttemptStarted(notification) => {
                self.send_notification_to_thread_subscribers(
                    notification.thread_id.as_str(),
                    events::ITEM_RETRY_ATTEMPT_STARTED,
                    notification,
                )
                .await;
            }
            Event::ItemRecoverySucceeded(notification) => {
                self.send_notification_to_thread_subscribers(
                    notification.thread_id.as_str(),
                    events::ITEM_RECOVERY_SUCCEEDED,
                    notification,
                )
                .await;
            }
            Event::ItemRecoveryExhausted(notification) => {
                self.send_notification_to_thread_subscribers(
                    notification.thread_id.as_str(),
                    events::ITEM_RECOVERY_EXHAUSTED,
                    notification,
                )
                .await;
            }
            Event::TurnCompleted(notification) => {
                if notification.turn.turn_kind == pioneer_protocol::TurnKind::Conversation {
                    self.dirty_recent_activity(&notification.workspace_id, &notification.thread_id);
                }
                self.send_notification_to_thread_subscribers(
                    notification.thread_id.as_str(),
                    events::TURN_COMPLETED,
                    notification,
                )
                .await;
                self.notify_semantic_timeline_turn_state_changed(
                    notification.workspace_id.as_str(),
                    notification.thread_id.as_str(),
                    notification.turn.id.as_str(),
                )
                .await;
            }
            Event::TurnFailed(notification) => {
                if notification.turn.turn_kind == pioneer_protocol::TurnKind::Conversation {
                    self.dirty_recent_activity(&notification.workspace_id, &notification.thread_id);
                }
                self.send_notification_to_thread_subscribers(
                    notification.thread_id.as_str(),
                    events::TURN_FAILED,
                    notification,
                )
                .await;
                self.notify_semantic_timeline_turn_state_changed(
                    notification.workspace_id.as_str(),
                    notification.thread_id.as_str(),
                    notification.turn.id.as_str(),
                )
                .await;
            }
            Event::TurnBlocked(notification) => {
                if notification.turn.turn_kind == pioneer_protocol::TurnKind::Conversation {
                    self.dirty_recent_activity(&notification.workspace_id, &notification.thread_id);
                }
                self.send_notification_to_thread_subscribers(
                    notification.thread_id.as_str(),
                    events::TURN_BLOCKED,
                    notification,
                )
                .await;
                self.notify_semantic_timeline_turn_state_changed(
                    notification.workspace_id.as_str(),
                    notification.thread_id.as_str(),
                    notification.turn.id.as_str(),
                )
                .await;
            }
            Event::TurnStarted(_)
            | Event::TurnPermissionAudit(_)
            | Event::TurnMessageEdited(_)
            | Event::TurnMessageDeleted(_) => {
                bail!(
                    "event type `{}` is not a native live-delivery event",
                    payload.event_type()
                );
            }
        }

        Ok(())
    }

    fn spawn_thread_episodic_index_run(&self) {
        if self
            .thread_episodic_runtime_config
            .read()
            .is_ok_and(|config| !config.enabled || !config.indexing_enabled)
        {
            return;
        }
        self.thread_episodic_index_executor.wake();
    }

    async fn commit_execution_window_started(
        &self,
        notification: pioneer_protocol::TurnExecutionWindowStartedNotification,
    ) -> Result<(), DurableCommitRejection> {
        let thread_id = notification.thread_id.clone();
        let turn_id = notification.turn_id.clone();
        let event_timestamp = now_timestamp_secs();
        let event_time = db_timestamp_from_unix_ms(event_timestamp.saturating_mul(1000));
        let window = pioneer_crud::NewTurnExecutionWindowRecord {
            workspace_id: notification.workspace_id.clone(),
            thread_id: thread_id.clone(),
            turn_id: turn_id.clone(),
            window_index: notification.window_index,
            status: notification.status,
            exhaustion_reason: None,
            agent_round_count: 0,
            tool_call_count: 0,
            provider_token_count: 0,
            metadata_json: execution_window_started_metadata(notification.window_id.as_str()),
            started_at: db_timestamp_from_unix_ms(notification.started_at_unix_ms),
        };
        match self
            .crud_store
            .materialize_native_execution_window_transition(
                pioneer_crud::NativeExecutionWindowTransition::Started {
                    window,
                    notification,
                    created_at: event_time,
                    updated_at: event_time,
                },
                event_timestamp,
            )
            .await
        {
            Ok(()) => Ok(()),
            Err(error) if error.is::<pioneer_crud::ExecutionWindowStartProjectionPending>() => {
                Err(DurableCommitRejection::retryable(
                    DurableCommitRejection::EXECUTION_WINDOW_START_PROJECTION_PENDING,
                    "continued execution window start is waiting for an earlier turn event",
                ))
            }
            Err(error) => {
                self.report_legacy_turn_failure(
                    thread_id,
                    turn_id,
                    format!("failed to persist turn/execution_window/started: {error:#}"),
                )
                .await;
                Err(DurableCommitRejection::retryable(
                    "projection_failed",
                    "gateway could not project the durable agent event",
                ))
            }
        }
    }

    fn persist_durable_agent_event_with_cli_blocked_guard<'a>(
        &'a self,
        event: AgentDurableEvent,
        cli_blocked_guard: Option<pioneer_protocol::CliRuntimeBlockedTurnGuard>,
        turn_transition: Option<Arc<tokio::sync::OwnedMutexGuard<()>>>,
    ) -> MessageFuture<'a, bool> {
        match event {
            AgentDurableEvent::PromptManifestCompiled {
                thread_id,
                turn_id,
                manifest,
            } => message_future(async move {
                self.thread_manager
                    .set_turn_prompt_manifest(
                        thread_id.as_str(),
                        turn_id.as_str(),
                        manifest.clone(),
                    )
                    .await;

                let event_timestamp = now_timestamp_secs();

                match self
                    .crud_store
                    .update_turn_prompt_manifest(
                        thread_id.as_str(),
                        turn_id.as_str(),
                        &manifest,
                        event_timestamp,
                    )
                    .await
                {
                    Ok(true) => {}
                    Ok(false) => {
                        warn!(
                            thread_id,
                            turn_id, "turn was not found while persisting prompt manifest"
                        );
                        return false;
                    }
                    Err(error) => {
                        warn!(
                            thread_id,
                            turn_id,
                            error = %format!("{error:#}"),
                            "failed to persist prompt manifest metadata"
                        );
                        return false;
                    }
                }
                true
            }),
            AgentDurableEvent::TurnSkillsResolved {
                thread_id,
                turn_id,
                bindings,
            } => message_future(async move {
                if let Err(error) = self
                    .persist_turn_skill_projection(
                        thread_id.as_str(),
                        turn_id.as_str(),
                        bindings.as_slice(),
                    )
                    .await
                {
                    warn!(
                        thread_id,
                        turn_id,
                        error = %format!("{error:#}"),
                        "failed to persist durable turn skill projection"
                    );
                    return false;
                }
                true
            }),
            AgentDurableEvent::TurnCapabilitiesResolved {
                thread_id,
                turn_id,
                accepted,
                rejected,
                mcp_bindings,
            } => message_future(async move {
                debug!(
                    thread_id,
                    turn_id,
                    accepted = accepted.len(),
                    rejected = rejected.len(),
                    mcp_bindings = mcp_bindings.len(),
                    "observed durable capability result after pre-provider persistence"
                );
                if !rejected.is_empty() {
                    warn!(
                        thread_id,
                        turn_id,
                        accepted = accepted.len(),
                        rejected = rejected.len(),
                        "turn capability resolution rejected selected capabilities"
                    );
                }
                true
            }),
            AgentDurableEvent::SkillAuditEvents {
                thread_id,
                turn_id,
                events,
            } => message_future(async move {
                let mut records = Vec::new();
                let mut dependency_snapshots = Vec::new();

                for event in events {
                    let skill_id = event.skill_id;
                    let skill_owner = event.skill_owner;
                    let skill_slug = event.skill_slug;
                    let source_kind = event.source_kind;
                    let created_at_unix = event.created_at_unix;
                    let dependency_snapshot_json = event
                        .details
                        .get("dependency_diagnostics")
                        .and_then(|value| {
                            value
                                .as_array()
                                .filter(|diagnostics| !diagnostics.is_empty())
                                .map(|_| value.to_string())
                        });

                    records.push(pioneer_crud::SkillAuditEventRecord {
                        turn_id: Some(turn_id.clone()),
                        skill_id: skill_id.clone(),
                        skill_owner: skill_owner.clone(),
                        skill_slug: skill_slug.clone(),
                        source_kind: source_kind.clone(),
                        action: event.action,
                        decision: event.decision,
                        reason_code: event.reason_code,
                        details_json: event.details.to_string(),
                        created_at_unix,
                    });

                    if let Some(diagnostics_json) = dependency_snapshot_json {
                        dependency_snapshots.push(pioneer_crud::SkillDependencySnapshotRecord {
                            turn_id: Some(turn_id.clone()),
                            skill_id,
                            skill_owner,
                            skill_slug,
                            source_kind,
                            diagnostics_json,
                            created_at_unix,
                        });
                    }
                }

                if let Err(error) = self
                    .crud_store
                    .persist_native_skill_audit_bundle(
                        turn_id.as_str(),
                        records.as_slice(),
                        dependency_snapshots.as_slice(),
                    )
                    .await
                {
                    warn!(
                        thread_id,
                        turn_id,
                        error = %format!("{error:#}"),
                        "failed to persist skill audit events"
                    );
                    return false;
                }
                true
            }),
            AgentDurableEvent::TurnPermissionAudit { event } => message_future(async move {
                let event_timestamp = now_timestamp_secs();
                if let Err(error) = self
                    .crud_store
                    .materialize_turn_permission_audit(event.clone(), event_timestamp)
                    .await
                {
                    if error.chain().any(|cause| {
                        cause
                            .downcast_ref::<pioneer_crud::TurnEventProjectionAfterAppendError>()
                            .is_some_and(|projection| projection.is_pending())
                    }) {
                        // The audit is durable; ordered projection still belongs to replay.
                        return true;
                    }
                    warn!(
                        thread_id = event.thread_id,
                        turn_id = event.turn_id,
                        error = %format!("{error:#}"),
                        "failed to persist turn permission audit event"
                    );
                    return false;
                }
                true
            }),
            AgentDurableEvent::TurnLlmContextAppended {
                thread_id,
                turn_id,
                item_id,
                attempt_id,
                sequence,
                source,
                tool_name,
                payload,
                output_policy_snapshot,
            } => message_future(async move {
                let created_at = now_db_timestamp();
                let payload = match serde_json::to_string(&tool_result_view_from_protocol(payload))
                {
                    Ok(payload) => payload,
                    Err(error) => {
                        warn!(turn_id = %turn_id, error = %error, "rejecting unserializable retained tool result");
                        return false;
                    }
                };
                let output_policy_snapshot = match serde_json::to_string(&output_policy_snapshot) {
                    Ok(snapshot) => snapshot,
                    Err(error) => {
                        warn!(turn_id = %turn_id, error = %error, "rejecting unserializable retained tool output policy");
                        return false;
                    }
                };
                // A control-only receipt and the final canonical result belong
                // to the same item, but are distinct acknowledged deliveries.
                let delivery_key = if source == "shell_control_v1" {
                    turn_llm_context_delivery_key(&["shell_control_v1", item_id.as_str()])
                } else {
                    turn_llm_context_delivery_key(&[
                        "tool_result",
                        item_id.as_str(),
                        attempt_id.as_deref().unwrap_or(""),
                    ])
                };
                let entry = pioneer_crud::NewTurnLlmContextEntry {
                    turn_id: turn_id.clone(),
                    item_id: Some(item_id),
                    attempt_id,
                    sequence,
                    source,
                    tool_name: Some(tool_name),
                    payload,
                    output_policy_snapshot,
                    created_at,
                    expires_at: None,
                };
                if let Err(error) = self
                    .crud_store
                    .append_turn_llm_context(entry, delivery_key.as_str())
                    .await
                {
                    self.report_legacy_turn_failure(
                        thread_id,
                        turn_id,
                        format!("failed to persist turn llm context: {error:#}"),
                    )
                    .await;
                    return false;
                }
                true
            }),
            AgentDurableEvent::TurnProviderHistoryAppended {
                thread_id,
                turn_id,
                item_id,
                sequence,
                payload,
            } => message_future(async move {
                let created_at = now_db_timestamp();
                let source = if payload
                    .get("termination")
                    .and_then(|value| value.get("kind"))
                    .and_then(serde_json::Value::as_str)
                    == Some("provider_error")
                {
                    "provider_observation"
                } else {
                    "assistant_round"
                };
                let payload = match serde_json::to_string(&payload) {
                    Ok(payload) => payload,
                    Err(error) => {
                        self.report_legacy_turn_failure(
                            thread_id,
                            turn_id,
                            format!("failed to serialize retained provider history: {error:#}"),
                        )
                        .await;
                        return false;
                    }
                };
                let delivery_key = turn_llm_context_delivery_key(&[source, item_id.as_str()]);
                let entry = pioneer_crud::NewTurnLlmContextEntry {
                    turn_id: turn_id.clone(),
                    item_id: Some(item_id),
                    attempt_id: None,
                    sequence,
                    source: source.to_owned(),
                    tool_name: None,
                    payload,
                    output_policy_snapshot: serde_json::json!({}).to_string(),
                    created_at,
                    expires_at: None,
                };
                if let Err(error) = self
                    .crud_store
                    .append_turn_llm_context(entry, delivery_key.as_str())
                    .await
                {
                    self.report_legacy_turn_failure(
                        thread_id,
                        turn_id,
                        format!("failed to persist retained provider history: {error:#}"),
                    )
                    .await;
                    return false;
                }
                true
            }),
            AgentDurableEvent::ProviderUsageSnapshot {
                workspace_id,
                thread_id,
                turn_id,
                item_id,
                revision,
                usage,
            } => message_future(async move {
                self.crud_store
                    .record_native_provider_usage(
                        &workspace_id,
                        &thread_id,
                        &turn_id,
                        &item_id,
                        revision,
                        usage,
                    )
                    .await
                    .is_ok()
            }),
            AgentDurableEvent::ToolOutputRecorded { id, notification } => {
                message_future(async move {
                    if self
                        .crud_store
                        .record_tool_output(&id, &notification)
                        .await
                        .is_err()
                    {
                        warn!("failed to persist tool output");
                        return false;
                    }
                    self.handle_progress_agent_event(AgentProgressEvent::ItemDelta {
                        notification,
                    })
                    .await;
                    true
                })
            }
            AgentDurableEvent::ItemStarted { notification } => message_future(async move {
                let mut notification = notification;
                self.enrich_item_started_markdown(&mut notification).await;
                let thread_id = notification.thread_id.clone();
                let turn_id = notification.turn_id.clone();
                if let Err(error) = self.admit_native_patch_intent(&notification).await {
                    self.report_legacy_turn_failure(
                        thread_id.clone(),
                        turn_id.clone(),
                        format!("failed to admit native patch intent: {error:#}"),
                    )
                    .await;
                    return false;
                }
                let event_timestamp = now_timestamp_secs();
                let item_id = notification.item.item_id().to_owned();
                let deadlines = self
                    .timeout_supervisor
                    .deadlines_for_item(&notification.item, event_timestamp);
                if let Err(error) = message_future(self.materialize_native_agent_turn_event(
                    pioneer_crud::CanonicalTurnEventPayload::ItemStarted(notification.clone()),
                    event_timestamp,
                    deadlines,
                ))
                .await
                {
                    self.report_legacy_turn_failure(
                        thread_id,
                        turn_id,
                        format!("failed to persist item/started: {error:#}"),
                    )
                    .await;
                    return false;
                }
                let mut progress_items = self.progress_items.lock().await;
                if self
                    .execution_progress_is_current_cached(notification.turn_id.as_str())
                    .await
                    .unwrap_or(false)
                {
                    progress_items.remember_item(
                        notification.turn_id.as_str(),
                        item_id.as_str(),
                        notification.item.item_type(),
                        Some(event_timestamp),
                    );
                }
                debug!(
                    thread_id = notification.thread_id,
                    turn_id = notification.turn_id,
                    item_id,
                    item_type = ?notification.item.item_type(),
                    "persisted item/started projection"
                );
                true
            }),
            AgentDurableEvent::ItemCompleted { notification } => message_future(async move {
                let mut notification = notification;
                self.enrich_item_completed_markdown(&mut notification).await;
                let thread_id = notification.thread_id.clone();
                let turn_id = notification.turn_id.clone();
                if let Err(error) = self
                    .persist_native_patch_history(
                        thread_id.as_str(),
                        turn_id.as_str(),
                        &notification.item,
                    )
                    .await
                {
                    self.report_legacy_turn_failure(
                        thread_id.clone(),
                        turn_id.clone(),
                        format!("failed to persist native patch history: {error:#}"),
                    )
                    .await;
                    return false;
                }
                if let Some(call_id) = native_patch_call_id(&notification.item) {
                    if let Ok(identity) =
                        pioneer_tools::apply_patch::history::InvocationIdentity::new(
                            thread_id.clone(),
                            turn_id.clone(),
                            call_id.to_owned(),
                        )
                    {
                        pioneer_tools::unregister_native_patch_observer(&identity);
                    }
                }
                let event_timestamp = now_timestamp_secs();
                if let Err(error) = message_future(self.materialize_native_agent_turn_event(
                    pioneer_crud::CanonicalTurnEventPayload::ItemCompleted(notification.clone()),
                    event_timestamp,
                    None,
                ))
                .await
                {
                    if self.is_bound_cli_statistics(&notification).await {
                        warn!(thread_id, turn_id, error = %error,
                            "failed to persist supplemental CLI statistics; native execution remains owned by CLI");
                        return false;
                    }
                    if matches!(&notification.item, TurnItem::SystemEvent {
                        level: SystemEventLevel::Warning, code: Some(code), ..
                    } if code == "codex_request_retried")
                    {
                        warn!(thread_id, turn_id, error = %error,
                            "failed to persist Codex retry notice; native execution remains owned by CLI");
                        return false;
                    }
                    self.report_legacy_turn_failure(
                        thread_id,
                        turn_id,
                        format!("failed to persist item/completed: {error:#}"),
                    )
                    .await;
                    return false;
                }
                self.progress_items
                    .lock()
                    .await
                    .forget_item(notification.turn_id.as_str(), notification.item.item_id());
                // This tiny in-process projection participates in the
                // completion guard and therefore must be visible before the
                // agent receives the canonical commit ACK. Network, artifact,
                // and episodic work remains on the optional outbox.
                self.record_final_assistant_text_for_item(&notification)
                    .await;
                true
            }),
            AgentDurableEvent::TurnFinalizationPrepared {
                notification,
                generation,
                task_finalization_revision,
            } => message_future(async move {
                let artifact = self.artifact_finalization_ref(&notification.turn_id).await;
                let mut closing = Closing::start_linked(
                    Phase::NativePreparation,
                    &Closing::capture(),
                    artifact.as_slice(),
                );
                let mut notification = notification;
                self.enrich_item_completed_markdown(&mut notification).await;
                let thread_id = notification.thread_id.clone();
                let turn_id = notification.turn_id.clone();
                if let Err(error) = closing
                    .correlation()
                    .scope(self.crud_store.prepare_turn_finalization(
                        &notification,
                        generation,
                        task_finalization_revision.as_deref(),
                        now_timestamp_secs(),
                    ))
                    .await
                {
                    self.report_legacy_turn_failure(
                        thread_id,
                        turn_id,
                        format!("failed to persist turn finalization intent: {error:#}"),
                    )
                    .await;
                    return false;
                }
                closing.finish(Fact::Confirmed);
                self.progress_items
                    .lock()
                    .await
                    .forget_item(notification.turn_id.as_str(), notification.item.item_id());
                true
            }),
            AgentDurableEvent::ItemToolRetryScheduled { notification } => {
                message_future(async move {
                    let thread_id = notification.thread_id.clone();
                    let turn_id = notification.turn_id.clone();
                    let event_timestamp = now_timestamp_secs();
                    if let Err(error) = self
                        .materialize_native_agent_turn_event(
                            pioneer_crud::CanonicalTurnEventPayload::ItemToolRetryScheduled(
                                notification.clone(),
                            ),
                            event_timestamp,
                            None,
                        )
                        .await
                    {
                        self.report_legacy_turn_failure(
                            thread_id,
                            turn_id,
                            format!("failed to persist item/tool/retry_scheduled: {error:#}"),
                        )
                        .await;
                        return false;
                    }
                    true
                })
            }
            AgentDurableEvent::ItemToolRetryResolved { notification } => {
                message_future(async move {
                    let thread_id = notification.thread_id.clone();
                    let turn_id = notification.turn_id.clone();
                    let event_timestamp = now_timestamp_secs();
                    if let Err(error) = self
                        .materialize_native_agent_turn_event(
                            pioneer_crud::CanonicalTurnEventPayload::ItemToolRetryResolved(
                                notification.clone(),
                            ),
                            event_timestamp,
                            None,
                        )
                        .await
                    {
                        self.report_legacy_turn_failure(
                            thread_id,
                            turn_id,
                            format!("failed to persist item/tool/retry_resolved: {error:#}"),
                        )
                        .await;
                        return false;
                    }
                    true
                })
            }
            AgentDurableEvent::ItemToolRetryExhausted { notification } => {
                message_future(async move {
                    let thread_id = notification.thread_id.clone();
                    let turn_id = notification.turn_id.clone();
                    let event_timestamp = now_timestamp_secs();
                    if let Err(error) = self
                        .materialize_native_agent_turn_event(
                            pioneer_crud::CanonicalTurnEventPayload::ItemToolRetryExhausted(
                                notification.clone(),
                            ),
                            event_timestamp,
                            None,
                        )
                        .await
                    {
                        self.report_legacy_turn_failure(
                            thread_id,
                            turn_id,
                            format!("failed to persist item/tool/retry_exhausted: {error:#}"),
                        )
                        .await;
                        return false;
                    }
                    true
                })
            }
            AgentDurableEvent::TurnToolLoopBudgetExceeded { notification } => {
                message_future(async move {
                    let thread_id = notification.thread_id.clone();
                    let turn_id = notification.turn_id.clone();
                    let event_timestamp = now_timestamp_secs();
                    if let Err(error) = self
                        .materialize_native_agent_turn_event(
                            pioneer_crud::CanonicalTurnEventPayload::TurnToolLoopBudgetExceeded(
                                notification.clone(),
                            ),
                            event_timestamp,
                            None,
                        )
                        .await
                    {
                        self.report_legacy_turn_failure(
                            thread_id,
                            turn_id,
                            format!("failed to persist turn/tool_loop/budget_exceeded: {error:#}"),
                        )
                        .await;
                        return false;
                    }
                    true
                })
            }
            AgentDurableEvent::TurnExecutionWindowStarted { .. } => {
                unreachable!("window start uses the typed commit path")
            }
            AgentDurableEvent::TurnExecutionWindowExhausted { notification } => {
                message_future(async move {
                    let thread_id = notification.thread_id.clone();
                    let turn_id = notification.turn_id.clone();
                    let event_timestamp = now_timestamp_secs();
                    let stats = pioneer_crud::TurnExecutionWindowStatsRecord {
                        agent_round_count: notification.agent_round_count,
                        tool_call_count: notification.tool_call_count,
                        provider_token_count: notification.provider_token_count.unwrap_or(0),
                        metadata_json: execution_window_exhausted_metadata(
                            notification.window_id.as_str(),
                            notification.limit,
                            notification.observed,
                            notification.reason.as_str(),
                        ),
                        completed_at: db_timestamp_from_unix_ms(notification.exhausted_at_unix_ms),
                        updated_at: now_db_timestamp(),
                    };
                    if let Err(error) = self
                        .crud_store
                        .materialize_native_execution_window_transition(
                            pioneer_crud::NativeExecutionWindowTransition::Exhausted {
                                notification,
                                stats,
                            },
                            event_timestamp,
                        )
                        .await
                    {
                        self.report_legacy_turn_failure(
                            thread_id.clone(),
                            turn_id.clone(),
                            format!("failed to persist turn/execution_window/exhausted: {error:#}"),
                        )
                        .await;
                        return false;
                    }
                    true
                })
            }
            AgentDurableEvent::TurnExecutionWindowCheckpointed {
                notification,
                payload,
            } => message_future(async move {
                let thread_id = notification.thread_id.clone();
                let turn_id = notification.turn_id.clone();
                let event_timestamp = now_timestamp_secs();
                let Some(checkpoint_kind) =
                    execution_checkpoint_kind_from_wire(notification.checkpoint_kind.as_str())
                else {
                    warn!(
                        turn_id = %notification.turn_id,
                        checkpoint_kind = %notification.checkpoint_kind,
                        "rejecting execution window checkpoint with unknown kind"
                    );
                    return false;
                };
                let payload_json = match serde_json::to_value(&payload) {
                    Ok(payload_json) => payload_json,
                    Err(error) => {
                        warn!(
                            turn_id = %notification.turn_id,
                            error = %format!("{error:#}"),
                            "rejecting execution window checkpoint with unserializable payload"
                        );
                        return false;
                    }
                };
                let payload_size = match serde_json::to_vec(&payload_json) {
                    Ok(bytes) => bytes.len(),
                    Err(error) => {
                        warn!(
                            turn_id = %notification.turn_id,
                            error = %format!("{error:#}"),
                            "rejecting execution window checkpoint whose size cannot be measured"
                        );
                        return false;
                    }
                };
                if payload_size > pioneer_crud::TURN_EXECUTION_CHECKPOINT_PAYLOAD_MAX_BYTES
                    || u64::try_from(payload_size).ok() != Some(notification.payload_bytes)
                {
                    warn!(
                        turn_id = %notification.turn_id,
                        payload_size,
                        declared_payload_size = notification.payload_bytes,
                        max_payload_size = pioneer_crud::TURN_EXECUTION_CHECKPOINT_PAYLOAD_MAX_BYTES,
                        "rejecting invalid execution window checkpoint payload size"
                    );
                    return false;
                }
                if let Err(error) = self
                    .crud_store
                    .materialize_native_execution_window_transition(
                        pioneer_crud::NativeExecutionWindowTransition::Checkpointed {
                            checkpoint: pioneer_crud::NewTurnExecutionCheckpointRecord {
                                id: Some(notification.checkpoint_id.clone()),
                                window_id: String::new(),
                                workspace_id: notification.workspace_id.clone(),
                                thread_id: notification.thread_id.clone(),
                                turn_id: notification.turn_id.clone(),
                                checkpoint_kind,
                                payload_json,
                                created_at: db_timestamp_from_unix_ms(
                                    notification.created_at_unix_ms,
                                ),
                            },
                            notification,
                        },
                        event_timestamp,
                    )
                    .await
                {
                    self.report_legacy_turn_failure(
                        thread_id,
                        turn_id,
                        format!("failed to persist execution-window checkpoint: {error:#}"),
                    )
                    .await;
                    return false;
                }
                true
            }),
            AgentDurableEvent::TurnExecutionWindowContinued { notification } => {
                message_future(async move {
                    let event_timestamp = now_timestamp_secs();
                    let thread_id = notification.thread_id.clone();
                    let turn_id = notification.turn_id.clone();
                    let updated_at = db_timestamp_from_unix_ms(notification.continued_at_unix_ms);
                    if let Err(error) = self
                        .crud_store
                        .materialize_native_execution_window_transition(
                            pioneer_crud::NativeExecutionWindowTransition::Continued {
                                notification,
                                updated_at,
                            },
                            event_timestamp,
                        )
                        .await
                    {
                        self.report_legacy_turn_failure(
                            thread_id,
                            turn_id,
                            format!("failed to persist turn/execution_window/continued: {error:#}"),
                        )
                        .await;
                        return false;
                    }
                    true
                })
            }
            AgentDurableEvent::TurnExecutionWindowBlocked { notification } => {
                message_future(async move {
                    let event_timestamp = now_timestamp_secs();
                    let thread_id = notification.thread_id.clone();
                    let turn_id = notification.turn_id.clone();
                    let reason = notification.reason.clone();
                    let stats = pioneer_crud::TurnExecutionWindowStatsRecord {
                        agent_round_count: 0,
                        tool_call_count: notification.total_tool_calls,
                        provider_token_count: 0,
                        metadata_json: execution_window_blocked_metadata(
                            notification.window_id.as_str(),
                            notification.total_windows,
                            notification.total_tool_calls,
                            notification.reason.as_str(),
                        ),
                        completed_at: db_timestamp_from_unix_ms(notification.blocked_at_unix_ms),
                        updated_at: now_db_timestamp(),
                    };
                    if let Err(error) = self
                        .crud_store
                        .materialize_native_execution_window_transition(
                            pioneer_crud::NativeExecutionWindowTransition::Blocked {
                                notification,
                                stats,
                            },
                            event_timestamp,
                        )
                        .await
                    {
                        self.report_legacy_turn_failure(
                            thread_id.clone(),
                            turn_id.clone(),
                            format!("failed to persist turn/execution_window/blocked: {error:#}"),
                        )
                        .await;
                        return false;
                    }
                    if reason.contains("execution window continuation could not resume") {
                        if !self
                            .report_turn_failure(
                                thread_id,
                                turn_id,
                                TurnFailureRecoveryKind::ExecutionWindowContinuation,
                                reason,
                            )
                            .await
                        {
                            return false;
                        }
                    } else if !self.mark_turn_blocked(thread_id, turn_id, reason).await {
                        return false;
                    }
                    true
                })
            }
            AgentDurableEvent::NativeCancellationContextPrepared {
                preparation,
                initial_turn,
            } => {
                let foreground = self
                    .foreground_starts
                    .entry(&preparation.thread_id, &preparation.turn_id);
                message_future(async move {
                    self.prepare_native_turn_control(preparation, initial_turn, foreground)
                        .await
                        .is_ok()
                })
            }
            AgentDurableEvent::NativeTerminalEffectsPrepared { preparation } => {
                message_future(async move {
                    let thread_id = preparation.thread_id.clone();
                    let turn_id = preparation.turn_id.clone();
                    if let Err(error) = self
                        .crud_store
                        .prepare_native_terminal_effects(preparation, now_timestamp_secs())
                        .await
                    {
                        warn!(
                            thread_id,
                            turn_id,
                            error = %format!("{error:#}"),
                            "failed to persist native terminal-effect preparation"
                        );
                        return false;
                    }
                    true
                })
            }
            AgentDurableEvent::TurnCompleted {
                thread_id,
                turn_id,
                recovery,
            } => message_future(async move {
                if let Err(error) = self
                    .finalize_native_patch_projection(thread_id.as_str(), turn_id.as_str())
                    .await
                {
                    self.report_legacy_turn_failure(
                        thread_id.clone(),
                        turn_id.clone(),
                        format!("failed to finalize native patch projection: {error:#}"),
                    )
                    .await;
                    return false;
                }
                pioneer_tools::unregister_native_patch_observers_for_turn(
                    thread_id.as_str(),
                    turn_id.as_str(),
                );
                if !message_future(self.complete_native_turn(thread_id, turn_id, recovery)).await {
                    return false;
                }
                pioneer_tools::apply_patch::patch_telemetry().record_task_result(true);
                true
            }),
            AgentDurableEvent::ProviderFailureDetected {
                thread_id,
                turn_id,
                item_id,
                item_type,
                failure,
                recovery,
            } => message_future(async move {
                message_future(self.handle_provider_failure_detected(
                    thread_id, turn_id, item_id, item_type, failure, recovery,
                ))
                .await
            }),
            AgentDurableEvent::RecoveryAttemptSucceeded {
                thread_id,
                turn_id,
                recovery,
            } => message_future(async move {
                message_future(self.handle_recovery_attempt_succeeded(thread_id, turn_id, recovery))
                    .await
            }),
            AgentDurableEvent::TurnFailed {
                thread_id,
                turn_id,
                error,
                recovery,
            } => message_future(async move {
                if let Err(finalize_error) = self
                    .finalize_native_patch_projection(thread_id.as_str(), turn_id.as_str())
                    .await
                {
                    self.report_legacy_turn_failure(
                        thread_id.clone(),
                        turn_id.clone(),
                        format!("failed to finalize native patch projection: {finalize_error:#}"),
                    )
                    .await;
                    return false;
                }
                pioneer_tools::unregister_native_patch_observers_for_turn(
                    thread_id.as_str(),
                    turn_id.as_str(),
                );
                if recovery.is_some() {
                    if !message_future(
                        self.mark_turn_failed_with_recovery(thread_id, turn_id, error, recovery),
                    )
                    .await
                    {
                        return false;
                    }
                } else if !message_future(self.report_turn_failure(
                    thread_id,
                    turn_id,
                    TurnFailureRecoveryKind::RuntimeFailure,
                    error,
                ))
                .await
                {
                    return false;
                }
                pioneer_tools::apply_patch::patch_telemetry().record_task_result(false);
                true
            }),
            AgentDurableEvent::TurnBlocked {
                thread_id,
                turn_id,
                reason,
                recovery,
            } => message_future(async move {
                if let Err(error) = self
                    .finalize_native_patch_projection(thread_id.as_str(), turn_id.as_str())
                    .await
                {
                    if cli_blocked_guard.is_some() {
                        warn!(thread_id, turn_id, error = %error, "deferred guarded CLI Blocked projection preparation");
                        return false;
                    }
                    self.report_legacy_turn_failure(
                        thread_id.clone(),
                        turn_id.clone(),
                        format!("failed to finalize native patch projection: {error:#}"),
                    )
                    .await;
                    return false;
                }
                let guarded_patch_owner = cli_blocked_guard
                    .as_ref()
                    .map(|_| (thread_id.clone(), turn_id.clone()));
                if cli_blocked_guard.is_none() {
                    pioneer_tools::unregister_native_patch_observers_for_turn(
                        thread_id.as_str(),
                        turn_id.as_str(),
                    );
                }
                if cli_blocked_guard.is_none()
                    && recovery.is_none()
                    && reason.contains("execution window continuation could not resume")
                {
                    if !message_future(self.report_turn_failure(
                        thread_id,
                        turn_id,
                        TurnFailureRecoveryKind::ExecutionWindowContinuation,
                        reason,
                    ))
                    .await
                    {
                        return false;
                    }
                } else if !message_future(self.mark_turn_blocked_with_recovery(
                    thread_id,
                    turn_id,
                    reason,
                    recovery,
                    cli_blocked_guard,
                    turn_transition,
                ))
                .await
                {
                    return false;
                }
                if let Some((thread_id, turn_id)) = guarded_patch_owner {
                    pioneer_tools::unregister_native_patch_observers_for_turn(&thread_id, &turn_id);
                }
                pioneer_tools::apply_patch::patch_telemetry().record_task_result(false);
                true
            }),
            AgentDurableEvent::TurnInterrupted {
                thread_id,
                turn_id,
                reason,
                recovery,
                ..
            } => message_future(async move {
                if let Err(error) = self
                    .finalize_native_patch_projection(thread_id.as_str(), turn_id.as_str())
                    .await
                {
                    self.report_legacy_turn_failure(
                        thread_id.clone(),
                        turn_id.clone(),
                        format!("failed to finalize native patch projection: {error:#}"),
                    )
                    .await;
                    return false;
                }
                pioneer_tools::unregister_native_patch_observers_for_turn(
                    thread_id.as_str(),
                    turn_id.as_str(),
                );
                if !message_future(
                    self.mark_turn_interrupted_with_recovery(thread_id, turn_id, reason, recovery),
                )
                .await
                {
                    return false;
                }
                pioneer_tools::apply_patch::patch_telemetry().record_task_result(false);
                true
            }),
            AgentDurableEvent::TaskEvent { .. }
            | AgentDurableEvent::ThreadLineageCreated { .. } => message_future(async { false }),
        }
    }

    async fn record_final_assistant_text_for_item(
        &self,
        notification: &pioneer_protocol::ItemCompletedNotification,
    ) {
        if let TurnItem::AgentMessage {
            text,
            phase: pioneer_protocol::AgentMessagePhase::FinalAnswer,
            ..
        } = &notification.item
        {
            self.turn_final_assistant_texts
                .lock()
                .await
                .insert(notification.turn_id.clone(), text.clone());
        }
    }

    async fn progress_item_type(
        &self,
        turn_id: &str,
        item_id: &str,
        now_unix: i64,
    ) -> anyhow::Result<Option<TurnItemType>> {
        {
            let progress_items = self.progress_items.lock().await;
            if let Some(item_type) = progress_items.item_type(turn_id, item_id) {
                return Ok(Some(item_type));
            }
            if progress_items.missing_item_type_is_fresh(turn_id, item_id, now_unix) {
                return Ok(None);
            }
        }
        #[cfg(test)]
        self.progress_item_type_lookup_count
            .fetch_add(1, Ordering::Relaxed);
        let item_type = self.crud_store.get_turn_item_type(turn_id, item_id).await?;
        let mut progress_items = self.progress_items.lock().await;
        if !self.execution_progress_is_current_cached(turn_id).await? {
            return Ok(None);
        }
        match item_type {
            Some(item_type) => {
                progress_items.remember_item(turn_id, item_id, item_type, None);
            }
            None => progress_items.remember_missing_item_type(turn_id, item_id, now_unix),
        }
        Ok(item_type)
    }

    async fn heartbeat_progress_item_from_delta(
        &self,
        turn_id: &str,
        item_id: &str,
        now_unix: i64,
    ) -> anyhow::Result<()> {
        let claim = self
            .progress_items
            .lock()
            .await
            .claim_delta_heartbeat(turn_id, item_id, now_unix);
        let Some(claim) = claim else {
            return Ok(());
        };
        let result = self
            .timeout_supervisor
            .heartbeat_item_attempt(turn_id, item_id, claim.item_type, now_unix)
            .await;
        self.progress_items
            .lock()
            .await
            .finish_heartbeat_claim(&claim, result.is_ok());
        result
    }

    pub(super) async fn handle_progress_agent_event(&self, event: AgentProgressEvent) {
        crate::database::attribution::scope_database_workload(
            pioneer_observability::DatabaseWorkload::AgentProgress,
            pioneer_observability::DatabaseOperationSite::AgentProgress,
            pioneer_observability::turn_startup::scope_stage(
                Some(match &event {
                    AgentProgressEvent::ItemDelta { notification } => notification.turn_id.clone(),
                    AgentProgressEvent::ItemHeartbeat { turn_id, .. }
                    | AgentProgressEvent::ToolOutputDelta { turn_id, .. }
                    | AgentProgressEvent::TaskProgress { turn_id, .. } => turn_id.clone(),
                }),
                pioneer_observability::turn_startup::Stage::Projection,
                self.handle_progress_agent_event_inner(event),
            ),
        )
        .await;
    }

    async fn handle_progress_agent_event_inner(&self, event: AgentProgressEvent) {
        let turn_id = match &event {
            AgentProgressEvent::ItemDelta { notification } => notification.turn_id.as_str(),
            AgentProgressEvent::ItemHeartbeat { turn_id, .. }
            | AgentProgressEvent::ToolOutputDelta { turn_id, .. }
            | AgentProgressEvent::TaskProgress { turn_id, .. } => turn_id.as_str(),
        };
        if self.guard_execution_progress(turn_id).await.is_err() {
            return;
        }
        match event {
            AgentProgressEvent::ItemDelta { notification } => {
                let mut notification = notification;
                let event_timestamp = now_timestamp_secs();
                let item_type = match self
                    .progress_item_type(
                        notification.turn_id.as_str(),
                        notification.item_id.as_str(),
                        event_timestamp,
                    )
                    .await
                {
                    Ok(Some(item_type)) => Some(item_type),
                    Ok(None) => None,
                    Err(error) => {
                        warn!(
                            thread_id = notification.thread_id,
                            turn_id = notification.turn_id,
                            item_id = notification.item_id,
                            error = %format!("{error:#}"),
                            "failed to resolve turn item type for heartbeat"
                        );
                        None
                    }
                };

                let tool = notification.stream == Some(ItemDeltaStream::ToolProgress);
                if tool
                    || (item_type == Some(TurnItemType::AgentMessage)
                        && matches!(
                            notification.stream,
                            None | Some(ItemDeltaStream::AgentMessage)
                        )
                        && !Self::is_provider_message_preview(notification.payload.as_ref()))
                {
                    self.workflow_stream.delta(
                        &notification.thread_id,
                        &notification.turn_id,
                        &notification.item_id,
                        tool,
                        &notification.delta,
                    );
                }
                self.enrich_item_delta_markdown(&mut notification, item_type)
                    .await;
                let delta_method = Self::item_delta_event_method(notification.stream);
                if !self
                    .foreground_starts
                    .pending(&notification.thread_id, &notification.turn_id)
                {
                    self.send_progress_notification_to_thread_subscribers(
                        notification.thread_id.as_str(),
                        delta_method,
                        &notification,
                    )
                    .await;
                }

                if matches!(item_type, Some(TurnItemType::Reasoning)) {
                    self.forward_child_reasoning_delta_to_parent_turn(&notification)
                        .await;
                }

                if item_type.is_some()
                    && let Err(error) = self
                        .heartbeat_progress_item_from_delta(
                            notification.turn_id.as_str(),
                            notification.item_id.as_str(),
                            event_timestamp,
                        )
                        .await
                {
                    warn!(
                        thread_id = notification.thread_id,
                        turn_id = notification.turn_id,
                        item_id = notification.item_id,
                        error = %format!("{error:#}"),
                        "failed to heartbeat item attempt from delta"
                    );
                }
            }
            AgentProgressEvent::ItemHeartbeat {
                workspace_id: _,
                thread_id,
                turn_id,
                item_id,
                item_type,
                source,
            } => {
                let event_timestamp = now_timestamp_secs();
                let heartbeat = match source {
                    pioneer_protocol::ItemHeartbeatSource::OwnerLease => {
                        self.timeout_supervisor
                            .heartbeat_item_attempt(
                                turn_id.as_str(),
                                item_id.as_str(),
                                item_type,
                                event_timestamp,
                            )
                            .await
                    }
                    pioneer_protocol::ItemHeartbeatSource::ConfirmedExternalActivity => {
                        self.timeout_supervisor
                            .heartbeat_item_attempt_from_confirmed_external_activity(
                                turn_id.as_str(),
                                item_id.as_str(),
                                item_type,
                                event_timestamp,
                            )
                            .await
                    }
                };
                if let Err(error) = heartbeat {
                    warn!(
                        thread_id,
                        turn_id,
                        item_id,
                        error = %format!("{error:#}"),
                        "failed to heartbeat item attempt from agent heartbeat"
                    );
                } else {
                    let mut progress_items = self.progress_items.lock().await;
                    if self
                        .execution_progress_is_current_cached(turn_id.as_str())
                        .await
                        .unwrap_or(false)
                    {
                        progress_items.remember_item(
                            turn_id.as_str(),
                            item_id.as_str(),
                            item_type,
                            Some(event_timestamp),
                        );
                    }
                }
            }
            AgentProgressEvent::ToolOutputDelta {
                workspace_id,
                thread_id,
                turn_id,
                item_id,
                stream,
                delta,
                payload,
            } => {
                if stream == ItemDeltaStream::ToolProgress {
                    self.workflow_stream
                        .delta(&thread_id, &turn_id, &item_id, true, &delta);
                }
                if !self.foreground_starts.pending(&thread_id, &turn_id) {
                    self.send_progress_notification_to_thread_subscribers(
                        &thread_id,
                        Self::item_delta_event_method(Some(stream)),
                        &pioneer_protocol::ItemDeltaNotification {
                            workspace_id,
                            thread_id: thread_id.clone(),
                            turn_id,
                            item_id,
                            stream: Some(stream),
                            delta,
                            payload,
                            markdown: None,
                            markdown_version: None,
                        },
                    )
                    .await;
                }
            }
            AgentProgressEvent::TaskProgress { .. } => {}
        }
    }

    pub(super) async fn handle_recovery_attempt_succeeded(
        &self,
        thread_id: String,
        turn_id: String,
        recovery: pioneer_protocol::RecoveryAttemptContext,
    ) -> bool {
        let now_unix = now_timestamp_secs();
        match self
            .recovery_coordinator
            .succeed_active_recovery_attempt(turn_id.as_str(), &recovery, now_unix)
            .await
        {
            Ok(events) => {
                if events.is_empty() {
                    let job = match self
                        .crud_store
                        .get_recovery_job(recovery.job_id.as_str())
                        .await
                    {
                        Ok(Some(job))
                            if job.turn_id == turn_id
                                && job.status == pioneer_protocol::RecoveryJobStatus::Succeeded =>
                        {
                            job
                        }
                        Ok(_) => return false,
                        Err(error) => {
                            warn!(
                                thread_id,
                                turn_id,
                                recovery_job_id = recovery.job_id,
                                error = %format!("{error:#}"),
                                "failed to confirm idempotent recovery success"
                            );
                            return false;
                        }
                    };
                    let attempt_number =
                        if job.trigger == pioneer_protocol::RecoveryTrigger::ProviderError {
                            u32::try_from(job.provider_attempt_number.max(0)).unwrap_or(u32::MAX)
                        } else {
                            u32::try_from(job.run_count.max(0)).unwrap_or(u32::MAX)
                        };
                    return self
                        .handle_recovery_succeeded_event(
                            job.id,
                            job.turn_id,
                            job.item_id,
                            job.item_type,
                            attempt_number,
                            now_unix,
                        )
                        .await;
                }
                let mut committed = true;
                for event in events {
                    committed &= self.handle_recovery_event(event, now_unix).await;
                }
                committed
            }
            Err(error) => {
                self.report_legacy_turn_failure(
                    thread_id,
                    turn_id,
                    format!("failed to mark recovery attempt succeeded: {error:#}"),
                )
                .await;
                false
            }
        }
    }

    pub(super) async fn handle_cli_runtime_recovery_native_failure(
        &self,
        turn_id: String,
        recovery: pioneer_protocol::RecoveryAttemptContext,
        failure_message: String,
        transition: Option<Arc<tokio::sync::OwnedMutexGuard<()>>>,
        accepted_cli_outcome: Option<pioneer_protocol::CliRuntimeBlockedTurnGuard>,
    ) -> bool {
        let now_unix = now_timestamp_secs();
        match self
            .recovery_coordinator
            .record_cli_runtime_attempt_failure(
                recovery.job_id.as_str(),
                recovery.attempt_id.as_str(),
                failure_message,
                now_unix,
                accepted_cli_outcome.as_ref(),
            )
            .await
        {
            Ok(events) => {
                if events.is_empty() {
                    return self
                        .replay_applied_recovery_provider_failure(
                            &turn_id, &recovery, now_unix, transition,
                        )
                        .await;
                }
                let mut committed = true;
                for event in events {
                    committed &= self
                        .handle_recovery_event_with_transition(event, now_unix, transition.clone())
                        .await;
                }
                committed
            }
            Err(error) => {
                warn!(
                    turn_id,
                    recovery_job_id = recovery.job_id,
                    recovery_attempt_id = recovery.attempt_id,
                    error = %format!("{error:#}"),
                    "failed to record native CLI recovery attempt failure"
                );
                false
            }
        }
    }

    pub(super) async fn report_turn_failure(
        &self,
        thread_id: String,
        turn_id: String,
        kind: TurnFailureRecoveryKind,
        error_message: String,
    ) -> bool {
        self.report_turn_failure_with_max_wall_clock(
            thread_id,
            turn_id,
            kind,
            error_message,
            crate::resilience::TURN_RECOVERY_MAX_WALL_CLOCK_SECS,
        )
        .await
    }

    async fn report_turn_failure_with_max_wall_clock(
        &self,
        thread_id: String,
        turn_id: String,
        kind: TurnFailureRecoveryKind,
        error_message: String,
        max_wall_clock_secs: u64,
    ) -> bool {
        let turn_state = match self
            .crud_store
            .get_turn(thread_id.as_str(), turn_id.as_str())
            .await
        {
            Ok(state) => state,
            Err(error) => {
                warn!(
                    thread_id,
                    turn_id,
                    failure_kind = kind.label(),
                    error = %format!("{error:#}"),
                    "failed to load turn before reporting recoverable failure"
                );
                return false;
            }
        };
        let Some((_workspace_id, turn)) = turn_state else {
            warn!(
                thread_id,
                turn_id,
                failure_kind = kind.label(),
                "turn missing before reporting recoverable failure"
            );
            return false;
        };
        if turn.status != TurnStatus::InProgress {
            return false;
        }

        let now_unix = now_timestamp_secs();
        let candidate = crate::resilience::RuntimeFailureCandidate {
            turn_id: turn_id.clone(),
            item_id: format!("runtime:{}", kind.label()),
            item_type: TurnItemType::SystemEvent,
            trigger: kind.trigger(),
            action: kind.action(),
            reason: error_message.clone(),
            base_backoff_secs: 2,
            max_attempts: 3,
            max_wall_clock_secs,
            no_progress_limit: 3,
            metadata: pioneer_protocol::ToolMetadata::from_json(serde_json::json!({
                "thread_id": thread_id,
                "turn_id": turn_id,
                "failure_kind": kind.label(),
                "error": error_message,
            })),
        };

        let outcome = match self
            .recovery_coordinator
            .enqueue_runtime_failure_job(&candidate, now_unix)
            .await
        {
            Ok(outcome) => outcome,
            Err(error) => {
                warn!(
                    turn_id = candidate.turn_id,
                    failure_kind = kind.label(),
                    error = %format!("{error:#}"),
                    "failed to enqueue recoverable turn failure"
                );
                return false;
            }
        };

        let is_created = outcome.is_created();
        let next_attempt_number = outcome.next_attempt_number();
        let job = outcome.into_job();
        let event = if is_created {
            crate::resilience::RecoveryCoordinatorEvent::RecoveryOpened {
                job_id: job.id,
                turn_id: candidate.turn_id,
                item_id: candidate.item_id,
                item_type: candidate.item_type,
                trigger: job.trigger,
                action: job.action,
                attempt_number: next_attempt_number,
            }
        } else {
            crate::resilience::RecoveryCoordinatorEvent::RecoveryAttached {
                job_id: job.id,
                turn_id: candidate.turn_id,
                item_id: candidate.item_id,
                item_type: candidate.item_type,
                recovery_item_id: job.item_id,
                recovery_item_type: job.item_type,
                trigger: candidate.trigger,
                action: job.action,
                existing_status: job.status,
                next_attempt_number,
            }
        };
        self.handle_recovery_event(event, now_unix).await
    }

    pub(super) async fn ensure_turn_observation_recovery(
        &self,
        turn_id: &str,
        kind: TurnFailureRecoveryKind,
        reason: String,
        source_attempt_id: Option<&str>,
        recovery_grace_secs: Option<u64>,
    ) -> Result<()> {
        let mut unresolved_job = self
            .crud_store
            .find_unresolved_recovery_job_for_turn(turn_id)
            .await?;
        if unresolved_job.is_none() {
            let Some((thread_id, _workspace_id)) =
                self.crud_store.get_turn_location(turn_id).await?
            else {
                bail!("Turn `{turn_id}` disappeared before observation recovery could be opened");
            };
            let _ = self
                .report_turn_failure_with_max_wall_clock(
                    thread_id,
                    turn_id.to_owned(),
                    kind,
                    reason,
                    recovery_grace_secs
                        .unwrap_or(crate::resilience::TURN_RECOVERY_MAX_WALL_CLOCK_SECS),
                )
                .await;
            unresolved_job = self
                .crud_store
                .find_unresolved_recovery_job_for_turn(turn_id)
                .await?;
        }
        let Some(job) = unresolved_job.as_ref() else {
            bail!("failed to durably open observation recovery for Turn `{turn_id}`");
        };
        if let Some(attempt_id) = source_attempt_id {
            let _ = self
                .crud_store
                .mark_attempt_recovery_action(attempt_id, job.action, now_timestamp_secs())
                .await?;
        }
        Ok(())
    }

    pub(super) async fn handle_provider_failure_detected(
        &self,
        thread_id: String,
        turn_id: String,
        item_id: String,
        item_type: TurnItemType,
        failure: pioneer_protocol::ProviderFailureDetails,
        recovery: Option<pioneer_protocol::RecoveryAttemptContext>,
    ) -> bool {
        self.handle_provider_failure_detected_with_transition(
            thread_id, turn_id, item_id, item_type, failure, recovery, None, None,
        )
        .await
    }

    pub(super) async fn handle_provider_failure_detected_with_transition(
        &self,
        thread_id: String,
        turn_id: String,
        item_id: String,
        item_type: TurnItemType,
        failure: pioneer_protocol::ProviderFailureDetails,
        recovery: Option<pioneer_protocol::RecoveryAttemptContext>,
        transition: Option<Arc<tokio::sync::OwnedMutexGuard<()>>>,
        accepted_cli_outcome: Option<pioneer_protocol::CliRuntimeBlockedTurnGuard>,
    ) -> bool {
        let now_unix = now_timestamp_secs();

        if let Some(recovery) = recovery {
            return match self
                .recovery_coordinator
                .record_recovery_provider_failure(
                    recovery.job_id.as_str(),
                    recovery.attempt_id.as_str(),
                    failure,
                    now_unix,
                    accepted_cli_outcome.as_ref(),
                )
                .await
            {
                Ok(events) => {
                    if events.is_empty() {
                        return self
                            .replay_applied_recovery_provider_failure(
                                turn_id.as_str(),
                                &recovery,
                                now_unix,
                                transition.clone(),
                            )
                            .await;
                    }
                    let mut committed = true;
                    for event in events {
                        committed &= self
                            .handle_recovery_event_with_transition(
                                event,
                                now_unix,
                                transition.clone(),
                            )
                            .await;
                    }
                    committed
                }
                Err(error) => {
                    self.report_legacy_turn_failure(
                        thread_id,
                        turn_id,
                        format!("failed to update provider recovery: {error:#}"),
                    )
                    .await;
                    false
                }
            };
        }

        let candidate = crate::resilience::ProviderFailureCandidate {
            turn_id: turn_id.clone(),
            item_id: item_id.clone(),
            item_type,
            failure,
        };

        match self
            .recovery_coordinator
            .enqueue_provider_failure_job(&candidate, now_unix)
            .await
        {
            Ok(outcome) => {
                let is_created = outcome.is_created();
                let next_attempt_number = outcome.next_attempt_number();
                let job = outcome.into_job();
                let should_terminalize = job.action == pioneer_protocol::RecoveryAction::MarkFailed;
                let workspace_id = match self.crud_store.get_turn_location(turn_id.as_str()).await {
                    Ok(Some((stored_thread_id, workspace_id))) if stored_thread_id == thread_id => {
                        workspace_id
                    }
                    Ok(_) => return false,
                    Err(error) => {
                        warn!(
                            thread_id,
                            turn_id,
                            error = %format!("{error:#}"),
                            "failed to resolve provider recovery turn location"
                        );
                        return false;
                    }
                };

                // Retrying an unknown commit result reuses the same provider
                // recovery job. Keep the opened-event identity stable instead
                // of changing it to an attached event on the retry.
                let owns_provider_failure = job.trigger
                    == pioneer_protocol::RecoveryTrigger::ProviderError
                    && job.item_id == item_id
                    && job.item_type == item_type;
                let recovery_event_committed = if is_created || owns_provider_failure {
                    self.persist_and_send_item_recovery_opened(
                        pioneer_protocol::ItemRecoveryOpenedNotification {
                            workspace_id,
                            thread_id: thread_id.clone(),
                            turn_id: turn_id.clone(),
                            item_id: item_id.clone(),
                            item_type,
                            recovery_job_id: job.id.clone(),
                            trigger: job.trigger,
                            action: job.action,
                            attempt_number: next_attempt_number,
                        },
                        now_unix,
                    )
                    .await
                } else {
                    self.persist_and_send_item_recovery_attached(
                        pioneer_protocol::ItemRecoveryAttachedNotification {
                            workspace_id,
                            thread_id: thread_id.clone(),
                            turn_id: turn_id.clone(),
                            item_id: item_id.clone(),
                            item_type,
                            recovery_job_id: job.id.clone(),
                            recovery_item_id: job.item_id.clone(),
                            recovery_item_type: job.item_type,
                            trigger: pioneer_protocol::RecoveryTrigger::ProviderError,
                            action: job.action,
                            existing_status: job.status,
                            next_attempt_number,
                        },
                        now_unix,
                    )
                    .await
                };
                if !recovery_event_committed {
                    return false;
                }

                if should_terminalize {
                    return match self
                        .recovery_coordinator
                        .terminalize_pending_mark_failed_job(job, now_unix)
                        .await
                    {
                        Ok(events) => {
                            let mut committed = !events.is_empty();
                            for event in events {
                                committed &= self
                                    .handle_recovery_event_with_transition(
                                        event,
                                        now_unix,
                                        transition.clone(),
                                    )
                                    .await;
                            }
                            committed
                        }
                        Err(error) => {
                            self.report_legacy_turn_failure(
                                thread_id,
                                turn_id,
                                format!("failed to apply terminal provider recovery: {error:#}"),
                            )
                            .await;
                            false
                        }
                    };
                }
                true
            }
            Err(error) => {
                self.report_legacy_turn_failure(
                    thread_id,
                    turn_id,
                    format!("failed to schedule provider recovery: {error:#}"),
                )
                .await;
                false
            }
        }
    }

    async fn replay_applied_recovery_provider_failure(
        &self,
        turn_id: &str,
        recovery: &pioneer_protocol::RecoveryAttemptContext,
        event_timestamp: i64,
        transition: Option<Arc<tokio::sync::OwnedMutexGuard<()>>>,
    ) -> bool {
        let job = match self
            .crud_store
            .get_recovery_job(recovery.job_id.as_str())
            .await
        {
            Ok(Some(job)) if job.turn_id == turn_id => job,
            Ok(_) => return false,
            Err(error) => {
                warn!(
                    turn_id,
                    recovery_job_id = recovery.job_id,
                    error = %format!("{error:#}"),
                    "failed to reload applied provider recovery failure"
                );
                return false;
            }
        };

        if job.last_failure_attempt_id.as_deref() != Some(recovery.attempt_id.as_str()) {
            return false;
        }

        let event = match job.status {
            pioneer_protocol::RecoveryJobStatus::Pending => {
                let current_attempt =
                    if job.trigger == pioneer_protocol::RecoveryTrigger::ProviderError {
                        u32::try_from(job.provider_attempt_number.max(0)).unwrap_or(u32::MAX)
                    } else {
                        u32::try_from(job.run_count.max(0)).unwrap_or(u32::MAX)
                    };
                crate::resilience::RecoveryCoordinatorEvent::RetryScheduled {
                    job_id: job.id,
                    turn_id: job.turn_id,
                    item_id: job.item_id,
                    item_type: job.item_type,
                    attempt_number: current_attempt.saturating_add(1),
                    next_run_at_unix: job.next_run_at_unix,
                    reason: job.last_error,
                }
            }
            pioneer_protocol::RecoveryJobStatus::Failed
            | pioneer_protocol::RecoveryJobStatus::Exhausted => {
                let status = job.status;
                let attempt_number =
                    if job.trigger == pioneer_protocol::RecoveryTrigger::ProviderError {
                        u32::try_from(job.provider_attempt_number.max(0)).unwrap_or(u32::MAX)
                    } else {
                        u32::try_from(job.run_count.max(0)).unwrap_or(u32::MAX)
                    };
                let error_message = job
                    .diagnostic
                    .as_ref()
                    .filter(|value| value.stop_reason.is_some())
                    .cloned()
                    .unwrap_or_default()
                    .public_message();
                crate::resilience::RecoveryCoordinatorEvent::RecoveryExhausted(
                    crate::resilience::RecoveryTerminalOutcome {
                        job_id: job.id,
                        turn_id: job.turn_id,
                        item_id: job.item_id,
                        item_type: job.item_type,
                        attempt_number,
                        status,
                        error_message,
                    },
                )
            }
            _ => return false,
        };
        self.handle_recovery_event_with_transition(event, event_timestamp, transition)
            .await
    }

    pub(super) async fn handle_timeout_candidate(
        &self,
        candidate: TimeoutCandidate,
        now_unix: i64,
    ) {
        let mut active_recovery_job_id = None;
        let mut active_recovery_events = Vec::new();
        let classification = match self
            .timeout_supervisor
            .classify_timeout_candidate(&candidate)
            .await
        {
            Ok(classification) => classification,
            Err(error) => {
                warn!(
                    turn_id = %candidate.turn_id,
                    item_id = %candidate.item_id,
                    attempt_id = %candidate.attempt_id,
                    error = %format!("{error:#}"),
                    "failed to classify timeout candidate before recovery; falling back to recovery path"
                );
                crate::resilience::TimeoutRecoveryClassification::RecoverTurn
            }
        };
        let recovery_job_outcome = match classification {
            crate::resilience::TimeoutRecoveryClassification::SuppressRecoveryBecauseTurnProgressed { liveness } => {
                let context =
                    crate::resilience::timeout_recovery_suppression_context(&candidate, &liveness);
                if let Err(error) = self
                    .crud_store
                    .suppress_timeout_candidate_recovery(
                        &candidate,
                        crate::resilience::TIMEOUT_RECOVERY_SUPPRESSED_TURN_PROGRESS,
                        context,
                        now_unix,
                    )
                    .await
                {
                    warn!(
                        turn_id = %candidate.turn_id,
                        item_id = %candidate.item_id,
                        attempt_id = %candidate.attempt_id,
                        error = %format!("{error:#}"),
                        "failed to persist timeout recovery suppression for live turn"
                    );
                }
                None
            }
            crate::resilience::TimeoutRecoveryClassification::RecoverTurn => match self
                .recovery_coordinator
                .suppress_timeout_recovery_if_turn_not_in_progress(&candidate, now_unix)
                .await
            {
                Ok(true) => None,
                Ok(false) => match self
                    .recovery_coordinator
                    .record_recovery_timeout_failure(&candidate, now_unix)
                    .await
                {
                    Ok(crate::resilience::RecoveryTimeoutOutcome::Recorded(job_id, events)) => {
                        active_recovery_job_id = Some(job_id);
                        active_recovery_events = events;
                        None
                    }
                    Ok(crate::resilience::RecoveryTimeoutOutcome::Stale) => None,
                    Ok(crate::resilience::RecoveryTimeoutOutcome::NoActiveRecovery) => match self
                        .recovery_coordinator
                        .enqueue_timeout_job(&candidate, now_unix)
                        .await
                    {
                        Ok(job) => Some(job),
                        Err(error) => {
                            warn!(
                                turn_id = %candidate.turn_id,
                                item_id = %candidate.item_id,
                                attempt_id = %candidate.attempt_id,
                                error = %format!("{error:#}"),
                                "failed to enqueue recovery job for timed out attempt"
                            );
                            None
                        }
                    },
                    Err(error) => {
                        warn!(
                            turn_id = %candidate.turn_id,
                            item_id = %candidate.item_id,
                            attempt_id = %candidate.attempt_id,
                            error = %format!("{error:#}"),
                            "failed to update active recovery job for timed out attempt"
                        );
                        None
                    }
                },
                Err(error) => {
                    warn!(
                        turn_id = %candidate.turn_id,
                        item_id = %candidate.item_id,
                        attempt_id = %candidate.attempt_id,
                        error = %format!("{error:#}"),
                        "failed to check timeout candidate turn status before recovery"
                    );
                    None
                }
            },
        };

        let Some((thread_id, workspace_id)) = (match self
            .crud_store
            .get_turn_location(candidate.turn_id.as_str())
            .await
        {
            Ok(location) => location,
            Err(error) => {
                warn!(
                    turn_id = candidate.turn_id,
                    item_id = candidate.item_id,
                    error = %format!("{error:#}"),
                    "failed to resolve turn location for timeout notification"
                );
                None
            }
        }) else {
            return;
        };

        let notification = ItemTimeoutDetectedNotification {
            workspace_id,
            thread_id: thread_id.clone(),
            turn_id: candidate.turn_id,
            item_id: candidate.item_id,
            item_type: candidate.item_type,
            attempt_number: u32::try_from(candidate.attempt_number).unwrap_or(0),
            reason: candidate.timeout_reason,
            recovery_job_id: active_recovery_job_id.clone().or_else(|| {
                recovery_job_outcome
                    .as_ref()
                    .map(|outcome| outcome.job().id.clone())
            }),
        };

        self.persist_and_send_item_timeout_detected(notification.clone(), now_unix)
            .await;

        if let Some(outcome) = recovery_job_outcome {
            let is_created = outcome.is_created();
            let next_attempt_number = outcome.next_attempt_number();
            let job = outcome.into_job();
            if is_created {
                let opened = pioneer_protocol::ItemRecoveryOpenedNotification {
                    workspace_id: notification.workspace_id,
                    thread_id: notification.thread_id,
                    turn_id: notification.turn_id,
                    item_id: notification.item_id,
                    item_type: notification.item_type,
                    recovery_job_id: job.id,
                    trigger: job.trigger,
                    action: job.action,
                    attempt_number: next_attempt_number,
                };

                self.persist_and_send_item_recovery_opened(opened, now_unix)
                    .await;
            } else {
                let attached = pioneer_protocol::ItemRecoveryAttachedNotification {
                    workspace_id: notification.workspace_id,
                    thread_id: notification.thread_id,
                    turn_id: notification.turn_id,
                    item_id: notification.item_id,
                    item_type: notification.item_type,
                    recovery_job_id: job.id,
                    recovery_item_id: job.item_id,
                    recovery_item_type: job.item_type,
                    trigger: pioneer_protocol::RecoveryTrigger::Timeout,
                    action: job.action,
                    existing_status: job.status,
                    next_attempt_number,
                };

                self.persist_and_send_item_recovery_attached(attached, now_unix)
                    .await;
            }
        }

        for event in active_recovery_events {
            self.handle_recovery_event(event, now_unix).await;
        }
    }

    #[cfg(test)]
    pub(super) async fn poll_timeouts_respecting_human_wait(
        &self,
        now_unix: i64,
        limit: u64,
    ) -> Result<Vec<TimeoutCandidate>> {
        self.poll_timeout_candidate_page(now_unix, limit, None)
            .await
            .map(|(rows, _)| rows)
    }

    /// Control-loop continuation follows raw candidates, including human waits
    /// and unavailable runtime observations that emit no timeout event.
    pub(super) async fn poll_timeout_candidate_page(
        &self,
        now_unix: i64,
        limit: u64,
        after: Option<&pioneer_crud::TimeoutCandidateCursor>,
    ) -> Result<(
        Vec<TimeoutCandidate>,
        Option<pioneer_crud::TimeoutCandidateCursor>,
    )> {
        self.poll_timeout_candidate_page_scoped(None, now_unix, limit, after)
            .await
    }

    pub(super) async fn poll_timeout_candidate_page_for_turn(
        &self,
        turn_id: &str,
        now_unix: i64,
        limit: u64,
        after: Option<&pioneer_crud::TimeoutCandidateCursor>,
    ) -> Result<(
        Vec<TimeoutCandidate>,
        Option<pioneer_crud::TimeoutCandidateCursor>,
    )> {
        self.poll_timeout_candidate_page_scoped(Some(turn_id), now_unix, limit, after)
            .await
    }

    async fn poll_timeout_candidate_page_scoped(
        &self,
        turn_id: Option<&str>,
        now_unix: i64,
        limit: u64,
        after: Option<&pioneer_crud::TimeoutCandidateCursor>,
    ) -> Result<(
        Vec<TimeoutCandidate>,
        Option<pioneer_crud::TimeoutCandidateCursor>,
    )> {
        let (candidates, next) = if let Some(turn_id) = turn_id {
            self.crud_store
                .list_timeout_candidate_page_for_turn(turn_id, now_unix, limit, after)
                .await?
        } else {
            self.timeout_supervisor
                .list_timeout_candidate_page(now_unix, limit, after)
                .await?
        };
        let now_unix_ms = now_unix.saturating_mul(1_000);
        let mut timed_out = Vec::new();
        let mut human_waits = HashMap::<String, bool>::new();
        let mut cli_runtime_activity =
            HashMap::<String, crate::resilience::RuntimeTimeoutObservation>::new();
        let mut native_runtime_activity =
            HashMap::<String, crate::resilience::RuntimeTimeoutObservation>::new();
        for candidate in candidates {
            let human_wait_active = if let Some(active) = human_waits.get(&candidate.turn_id) {
                *active
            } else {
                let active = self
                    .reconcile_cli_runtime_human_wait_for_turn(
                        candidate.turn_id.as_str(),
                        now_unix_ms,
                        "timeout supervisor",
                    )
                    .await?;
                human_waits.insert(candidate.turn_id.clone(), active);
                active
            };
            if human_wait_active {
                continue;
            }

            let cli_observation = if let Some(observation) =
                cli_runtime_activity.get(&candidate.turn_id)
            {
                *observation
            } else {
                let observation = self
                    .renew_active_cli_runtime_turn_deadlines(candidate.turn_id.as_str(), now_unix)
                    .await?;
                cli_runtime_activity.insert(candidate.turn_id.clone(), observation);
                observation
            };
            let (runtime_observation, recovery_kind) = match cli_observation {
                crate::resilience::RuntimeTimeoutObservation::NotApplicable => {
                    let native_observation = if let Some(observation) =
                        native_runtime_activity.get(&candidate.turn_id)
                    {
                        *observation
                    } else {
                        let observation = self
                            .renew_active_native_runtime_turn_deadlines(
                                candidate.turn_id.as_str(),
                                now_unix,
                            )
                            .await?;
                        native_runtime_activity.insert(candidate.turn_id.clone(), observation);
                        observation
                    };
                    (native_observation, TurnFailureRecoveryKind::RuntimeFailure)
                }
                observation => (observation, TurnFailureRecoveryKind::ObservationGap),
            };

            if runtime_observation == crate::resilience::RuntimeTimeoutObservation::Deferred {
                continue;
            }
            // Reconcile the durable approval before interpreting an active
            // runtime observation.  Otherwise the generic timeout evidence
            // guard could `continue` first and leave a restart-orphaned
            // approval pending forever.
            if self
                .reconcile_native_permission_wait_for_turn(candidate.turn_id.as_str(), now_unix_ms)
                .await?
            {
                continue;
            }

            match runtime_observation {
                crate::resilience::RuntimeTimeoutObservation::Terminal
                | crate::resilience::RuntimeTimeoutObservation::Deferred => continue,
                crate::resilience::RuntimeTimeoutObservation::Active
                    if crate::resilience::timeout_requires_runtime_evidence(
                        candidate.timeout_reason,
                        candidate.execution_class,
                        candidate.item_type,
                    ) =>
                {
                    continue;
                }
                crate::resilience::RuntimeTimeoutObservation::Unavailable
                    if crate::resilience::timeout_requires_runtime_evidence(
                        candidate.timeout_reason,
                        candidate.execution_class,
                        candidate.item_type,
                    ) =>
                {
                    let reason = format!(
                        "runtime observation is unavailable after {:?} for Turn `{}` item `{}`; recovery must establish authoritative state before timeout terminalization",
                        candidate.timeout_reason, candidate.turn_id, candidate.item_id
                    );
                    self.ensure_turn_observation_recovery(
                        candidate.turn_id.as_str(),
                        recovery_kind,
                        reason,
                        Some(candidate.attempt_id.as_str()),
                        self.timeout_supervisor
                            .recovery_grace_secs_for_candidate(&candidate),
                    )
                    .await?;
                    continue;
                }
                crate::resilience::RuntimeTimeoutObservation::NotApplicable
                | crate::resilience::RuntimeTimeoutObservation::Active
                | crate::resilience::RuntimeTimeoutObservation::Unavailable => {}
            }
            if self
                .timeout_supervisor
                .transition_timeout_candidate(&candidate, now_unix)
                .await?
            {
                timed_out.push(candidate);
            }
        }
        Ok((timed_out, next))
    }

    async fn renew_active_native_runtime_turn_deadlines(
        &self,
        turn_id: &str,
        now_unix: i64,
    ) -> Result<crate::resilience::RuntimeTimeoutObservation> {
        let Some((thread_id, _workspace_id)) = self.crud_store.get_turn_location(turn_id).await?
        else {
            return Ok(crate::resilience::RuntimeTimeoutObservation::Unavailable);
        };
        let native_permission_wait = self
            .crud_store
            .list_cli_runtime_pending_requests(pioneer_crud::CliRuntimePendingRequestListFilter {
                runtime_id: Some(NATIVE_HUMAN_INTERACTION_RUNTIME_ID.to_owned()),
                turn_id: Some(turn_id.to_owned()),
                open_only: true,
                limit: None,
                ..Default::default()
            })
            .await?;
        if !native_permission_wait.is_empty() {
            // A human approval is a typed wait state, not causal execution
            // progress. Do not renew tool-attempt leases merely because the
            // native actor continues to emit heartbeats while awaiting a
            // durable response.
            return Ok(crate::resilience::RuntimeTimeoutObservation::Active);
        }
        if !self.agent_manager.has_thread(thread_id.as_str()).await {
            return Ok(crate::resilience::RuntimeTimeoutObservation::Unavailable);
        }
        let observation = match self
            .agent_manager
            .observe_turn(thread_id.as_str(), turn_id)
            .await
        {
            Ok(Some(observation)) => observation,
            Ok(None) => return Ok(crate::resilience::RuntimeTimeoutObservation::Unavailable),
            Err(error) => {
                debug!(
                    thread_id,
                    turn_id,
                    error = %error,
                    "native runtime control-plane observation is unavailable"
                );
                return Ok(crate::resilience::RuntimeTimeoutObservation::Unavailable);
            }
        };
        self.ensure_agent_listener_task(thread_id.as_str()).await?;
        if observation.status != pioneer_agent::ExecutionTurnStatus::InProgress {
            debug!(
                thread_id,
                turn_id,
                status = ?observation.status,
                "native runtime has queued a terminal lifecycle event; deferring item timeout until the durable listener commits it"
            );
            return Ok(crate::resilience::RuntimeTimeoutObservation::Terminal);
        }

        let renewed = self
            .timeout_supervisor
            .renew_running_attempt_deadlines_for_turn(turn_id, now_unix)
            .await?;
        debug!(
            thread_id,
            turn_id,
            renewed,
            "renewed item deadlines from authoritative active native runtime turn"
        );
        // An in-process actor is not itself proof of liveness. Report Active
        // only when a causal durable frontier actually renewed an item lease;
        // otherwise preserve the distinct Unavailable state for recovery.
        Ok(if renewed > 0 {
            crate::resilience::RuntimeTimeoutObservation::Active
        } else {
            crate::resilience::RuntimeTimeoutObservation::Unavailable
        })
    }

    pub(super) async fn handle_recovery_terminal_outcome(
        &self,
        outcome: RecoveryTerminalOutcome,
        event_timestamp: i64,
    ) {
        let Some((thread_id, workspace_id)) = (match self
            .crud_store
            .get_turn_location(outcome.turn_id.as_str())
            .await
        {
            Ok(value) => value,
            Err(error) => {
                warn!(
                    job_id = outcome.job_id,
                    turn_id = outcome.turn_id,
                    item_id = outcome.item_id,
                    error = %format!("{error:#}"),
                    "failed to resolve turn location for terminal recovery outcome"
                );
                None
            }
        }) else {
            return;
        };

        let turn_state = match self
            .crud_store
            .get_turn(thread_id.as_str(), outcome.turn_id.as_str())
            .await
        {
            Ok(value) => value,
            Err(error) => {
                warn!(
                    job_id = outcome.job_id,
                    turn_id = outcome.turn_id,
                    item_id = outcome.item_id,
                    error = %format!("{error:#}"),
                    "failed to load turn state for terminal recovery outcome"
                );
                None
            }
        };
        let Some((_workspace_id, turn)) = turn_state else {
            return;
        };
        if turn.status != TurnStatus::InProgress {
            return;
        }

        let item_snapshot = match self
            .crud_store
            .get_turn_item(outcome.turn_id.as_str(), outcome.item_id.as_str())
            .await
        {
            Ok(item) => item,
            Err(error) => {
                warn!(
                    job_id = outcome.job_id,
                    turn_id = outcome.turn_id,
                    item_id = outcome.item_id,
                    error = %format!("{error:#}"),
                    "failed to load item for terminal recovery outcome"
                );
                None
            }
        };

        let mut should_mark_turn_failed = item_snapshot.is_none();
        if let Some(item) = item_snapshot {
            if let Some(failed_item) =
                Self::force_fail_tool_item(item.clone(), outcome.error_message.as_str())
            {
                should_mark_turn_failed = true;
                let completed = pioneer_protocol::ItemCompletedNotification {
                    workspace_id: workspace_id.clone(),
                    thread_id: thread_id.clone(),
                    turn_id: outcome.turn_id.clone(),
                    item: failed_item,
                };
                match self
                    .materialize_independent_item_lifecycle(
                        pioneer_crud::CanonicalTurnEventPayload::ItemCompleted(completed.clone()),
                        event_timestamp,
                    )
                    .await
                {
                    Ok(live) => {
                        if !live {
                            self.send_notification_to_thread_subscribers(
                                thread_id.as_str(),
                                events::ITEM_COMPLETED,
                                &completed,
                            )
                            .await;
                        }
                        self.notify_semantic_timeline_item_changed(
                            completed.workspace_id.as_str(),
                            completed.thread_id.as_str(),
                            completed.turn_id.as_str(),
                            &completed.item,
                            Some("completed"),
                        )
                        .await;
                    }
                    Err(error) => {
                        warn!(
                            job_id = outcome.job_id,
                            turn_id = outcome.turn_id,
                            item_id = outcome.item_id,
                            error = %format!("{error:#}"),
                            "failed to persist synthetic item/completed for terminal recovery outcome"
                        );
                    }
                }
            } else if !item.is_tool_item() {
                should_mark_turn_failed = true;
            }
        }

        if should_mark_turn_failed {
            let turn_error = outcome.error_message.clone();
            self.mark_turn_failed_terminal(thread_id, outcome.turn_id, turn_error)
                .await;
        }
    }

    pub(super) async fn process_due_recovery_terminalizations(
        &self,
        now_unix: i64,
        limit: u64,
    ) -> Result<u64> {
        const CLAIM_LEASE_SECS: u64 = 45;
        let records = self
            .crud_store
            .claim_due_recovery_terminalizations(now_unix, CLAIM_LEASE_SECS, limit)
            .await?;
        let count = records.len() as u64;
        let classified = match self
            .crud_store
            .classify_claimed_recovery_terminalization_batch(&records, now_unix)
            .await
        {
            Ok(classified) => classified,
            Err(error) => {
                // A storage/ownership failure is transient. Preserve the
                // individual retry budgets; semantic poison is classified
                // and quarantined inside the successful batch transaction.
                for record in &records {
                    let exponent = record.attempt_count.min(8);
                    let delay = 1_i64.checked_shl(exponent).unwrap_or(256).min(300);
                    let retry_at = now_unix.saturating_add(delay);
                    if let Err(mark_error) = self
                        .crud_store
                        .fail_recovery_terminalization_claim(
                            record,
                            format!("{error:#}"),
                            retry_at,
                            now_unix,
                        )
                        .await
                    {
                        warn!(
                            recovery_job_id = record.recovery_job_id,
                            turn_id = record.turn_id,
                            error = %format!("{error:#}"),
                            mark_error = %format!("{mark_error:#}"),
                            "failed to classify recovery terminalization batch and could not persist retry state"
                        );
                    }
                }
                return Ok(count);
            }
        };
        for (record, classification) in classified {
            let needs_resume_metadata = match classification {
                pioneer_crud::RecoveryTerminalizationClaimDisposition::NeedsCommit => true,
                pioneer_crud::RecoveryTerminalizationClaimDisposition::AlreadyTerminal => {
                    false
                }
                pioneer_crud::RecoveryTerminalizationClaimDisposition::SupersededByTerminalStatus(
                    current_status,
                ) => {
                    debug!(
                        recovery_job_id = record.recovery_job_id,
                        turn_id = record.turn_id,
                        ?current_status,
                        "discarded recovery terminalization before metadata reconstruction"
                    );
                    continue;
                }
                pioneer_crud::RecoveryTerminalizationClaimDisposition::Quarantined {
                    reason_code,
                } => {
                    warn!(
                        recovery_job_id = record.recovery_job_id,
                        turn_id = record.turn_id,
                        reason_code,
                        "quarantined invalid recovery terminalization before metadata reconstruction"
                    );
                    continue;
                }
            };
            let resume = async {
                if !needs_resume_metadata
                    || record.recovery_status != pioneer_protocol::RecoveryJobStatus::Blocked
                {
                    return Ok(None);
                }
                let display_reason = self
                    .recovery_blocked_display_reason(
                        record.turn_id.as_str(),
                        record.recovery_job_id.as_str(),
                        record.error_message.as_str(),
                    )
                    .await?;
                self.build_recovery_blocked_resume_metadata(
                    record.turn_id.as_str(),
                    record.recovery_job_id.as_str(),
                    display_reason.as_str(),
                )
                .await
                .map(Some)
            }
            .await;
            let applied = match resume {
                Ok(resume) => match self.agent_manager.terminal_cleanup_runtime_binding().await {
                    Ok((runtime_generation, runtime_contract)) => {
                        let cleanup_plan = pioneer_crud::RecoveryTerminalCleanupPlan {
                            runtime_generation,
                            runtime_contract,
                        };
                        self.crud_store
                            .apply_claimed_recovery_terminalization(
                                &record,
                                resume,
                                cleanup_plan,
                                now_unix,
                            )
                            .await
                    }
                    Err(error) => Err(anyhow::anyhow!(error)),
                },
                Err(error) => Err(error),
            };
            match applied {
                Ok(pioneer_crud::RecoveryTerminalizationApplyOutcome::Applied(applied)) => {
                    if applied.newly_terminal_turn.is_some() {
                        let synchronized = async {
                            let (workspace, _) = self
                                .crud_store
                                .get_turn(&applied.thread_id, &record.turn_id)
                                .await?
                                .context("recovery terminal Turn is missing")?;
                            self.synchronize_projected_native_terminal_turn(
                                &workspace,
                                &applied.thread_id,
                                &record.turn_id,
                            )
                            .await
                        }
                        .await;
                        if let Err(error) = synchronized {
                            warn!(
                                recovery_job_id = record.recovery_job_id,
                                turn_id = record.turn_id,
                                error = %format!("{error:#}"),
                                "authoritative recovery terminalization committed but in-memory projection could not be synchronized"
                            );
                        }
                    }
                    self.kick_native_turn_event_deliveries();
                }
                Ok(
                    pioneer_crud::RecoveryTerminalizationApplyOutcome::SupersededByTerminalStatus(
                        current_status,
                    ),
                ) => {
                    debug!(
                        recovery_job_id = record.recovery_job_id,
                        turn_id = record.turn_id,
                        ?current_status,
                        "discarded recovery terminalization superseded by authoritative terminal Turn status"
                    );
                }
                Ok(pioneer_crud::RecoveryTerminalizationApplyOutcome::Quarantined {
                    reason_code,
                }) => {
                    warn!(
                        recovery_job_id = record.recovery_job_id,
                        turn_id = record.turn_id,
                        reason_code,
                        "quarantined permanently invalid recovery terminalization"
                    );
                }
                Err(error) => {
                    let exponent = record.attempt_count.min(8);
                    let delay = 1_i64.checked_shl(exponent).unwrap_or(256).min(300);
                    let retry_at = now_unix.saturating_add(delay);
                    if let Err(mark_error) = self
                        .crud_store
                        .fail_recovery_terminalization_claim(
                            &record,
                            format!("{error:#}"),
                            retry_at,
                            now_unix,
                        )
                        .await
                    {
                        warn!(
                            recovery_job_id = record.recovery_job_id,
                            turn_id = record.turn_id,
                            error = %format!("{error:#}"),
                            mark_error = %format!("{mark_error:#}"),
                            "failed recovery terminalization and could not persist retry state"
                        );
                    }
                }
            }
        }
        Ok(count)
    }

    pub(super) async fn process_due_native_terminal_effects(
        &self,
        now_unix: i64,
        limit: u64,
    ) -> Result<NativeTerminalEffectDispatchOutcome> {
        const CLAIM_LEASE_SECS: u64 = 90;
        const MAX_CONCURRENCY: usize = 8;
        const POST_TURN_TIMEOUT_SECS: u64 = 60;
        const CLEANUP_TIMEOUT_SECS: u64 = 15;

        #[cfg(not(test))]
        let outcome = self
            .crud_store
            .claim_due_native_terminal_effects(
                now_unix,
                CLAIM_LEASE_SECS,
                limit.min(MAX_CONCURRENCY as u64),
            )
            .await?;
        #[cfg(test)]
        let outcome = self
            .crud_store
            .claim_due_native_terminal_effects_at(
                now_unix,
                CLAIM_LEASE_SECS,
                limit.min(MAX_CONCURRENCY as u64),
            )
            .await?;
        let count = outcome.records.len() as u64;
        let storage_failed = outcome.storage_failed;
        futures_util::stream::iter(outcome.records)
            .for_each_concurrent(MAX_CONCURRENCY, |record| async move {
                let effect_started = Instant::now();
                let is_memory_post_turn_extractor_effect = match &record.payload {
                    pioneer_protocol::NativeTerminalEffectPayload::PostTurnHook {
                        runtime_snapshot,
                        ..
                    } => runtime_snapshot
                        .get("subscriptions")
                        .and_then(serde_json::Value::as_array)
                        .is_some_and(|subscriptions| {
                            subscriptions.iter().any(|subscription| {
                                subscription.get("hook_id").and_then(serde_json::Value::as_str)
                                    == Some("memory.post_turn_extractor")
                            })
                        }),
                    _ => false,
                };
                let timeout_secs = match &record.payload {
                    pioneer_protocol::NativeTerminalEffectPayload::PostTurnHook { .. } => {
                        POST_TURN_TIMEOUT_SECS
                    }
                    pioneer_protocol::NativeTerminalEffectPayload::PostTurnHookPreparationFailed {
                        ..
                    } => POST_TURN_TIMEOUT_SECS,
                    pioneer_protocol::NativeTerminalEffectPayload::AttachedTaskCleanup { .. } => {
                        CLEANUP_TIMEOUT_SECS
                    }
                };
                let execution = tokio::time::timeout(
                    Duration::from_secs(timeout_secs),
                    self.agent_manager.execute_terminal_effect(
                        record.effect_id.as_str(),
                        record.claim_token.as_str(),
                        record.runtime_generation,
                        record.workspace_id.as_str(),
                        record.thread_id.as_str(),
                        record.turn_id.as_str(),
                        record.payload,
                    ),
                )
                .await;
                match execution {
                    Ok(Ok(())) => {
                        pioneer_observability::record_native_lifecycle_event(
                            pioneer_observability::NativeLifecycleEventMetric {
                                stage: pioneer_observability::NativeLifecycleStage::Terminalization,
                                outcome: pioneer_observability::NativeLifecycleOutcome::Succeeded,
                                provider_class: pioneer_observability::NativeProviderClass::Api,
                                elapsed: Some(effect_started.elapsed()),
                            },
                        );
                        match self
                            .crud_store
                            .complete_native_terminal_effect(
                                record.effect_id.as_str(),
                                record.claim_token.as_str(),
                                chrono::Utc::now().timestamp(),
                            )
                            .await
                        {
                            Ok(true) => {}
                            Ok(false) => warn!(
                                effect_id = record.effect_id,
                                turn_id = record.turn_id,
                                "native terminal-effect success lost its claim fence"
                            ),
                            Err(error) => warn!(
                                effect_id = record.effect_id,
                                turn_id = record.turn_id,
                                error = %format!("{error:#}"),
                                "failed to persist native terminal-effect success"
                            ),
                        }
                    }
                    outcome => {
                        pioneer_observability::record_native_lifecycle_event(
                            pioneer_observability::NativeLifecycleEventMetric {
                                stage: pioneer_observability::NativeLifecycleStage::Terminalization,
                                outcome: if outcome.is_err() {
                                    pioneer_observability::NativeLifecycleOutcome::TimedOut
                                } else {
                                    pioneer_observability::NativeLifecycleOutcome::Failed
                                },
                                provider_class: pioneer_observability::NativeProviderClass::Api,
                                elapsed: Some(effect_started.elapsed()),
                            },
                        );
                        let (code, mut message, retryable, root_error) = match outcome {
                            Ok(Err(error)) => {
                                let root_error = error.root_hook_error().cloned();
                                let message = root_error
                                    .as_ref()
                                    .map(|root| root.message.to_string())
                                    .unwrap_or_else(|| error.to_string());
                                (
                                    error.code().to_owned(),
                                    message,
                                    error.retryable(),
                                    root_error,
                                )
                            }
                            Err(_) if record.legacy_manifest_revalidation => (
                                "memory.post_turn_extractor.legacy_manifest_revalidation_timeout"
                                    .to_owned(),
                                "legacy manifest revalidation exceeded its execution deadline"
                                    .to_owned(),
                                false,
                                None,
                            ),
                            Err(_) => (
                                "effect_timeout".to_owned(),
                                format!(
                                    "native terminal effect exceeded its {timeout_secs}s execution deadline"
                                ),
                                true,
                                None,
                            ),
                            Ok(Ok(())) => unreachable!("success handled above"),
                        };
                        let final_failure = !retryable || record.attempt_count >= record.max_attempts;
                        if is_memory_post_turn_extractor_effect {
                            let provider = root_error
                                .as_ref()
                                .and_then(|error| hook_error_metadata_text(error, "provider"));
                            let model = root_error
                                .as_ref()
                                .and_then(|error| hook_error_metadata_text(error, "model"));
                            let failure_class = root_error.as_ref().and_then(|error| {
                                hook_error_metadata_text(error, "failure_class")
                            });
                            let failure_stage = root_error.as_ref().and_then(|error| {
                                hook_error_metadata_text(error, "failure_stage")
                            });
                            let postgres_sqlstate = root_error.as_ref().and_then(|error| {
                                hook_error_metadata_text(error, "postgres_sqlstate")
                            });
                            let termination = root_error.as_ref().and_then(|error| {
                                hook_error_metadata_text(error, "termination")
                            });
                            let parse_category = root_error.as_ref().and_then(|error| {
                                hook_error_metadata_text(error, "parse_category")
                            });
                            let parse_line = root_error.as_ref().and_then(|error| {
                                hook_error_metadata_i64(error, "parse_line")
                            });
                            let parse_column = root_error.as_ref().and_then(|error| {
                                hook_error_metadata_i64(error, "parse_column")
                            });
                            let response_bytes = root_error.as_ref().and_then(|error| {
                                hook_error_metadata_i64(error, "response_bytes")
                            });
                            let http_status = root_error.as_ref().and_then(|error| {
                                hook_error_metadata_i64(error, "http_status")
                            });
                            // Revalidate at the reporting boundary too: hook metadata is
                            // a general string map, never authority for raw diagnostics.
                            let provider_error_reason = root_error.as_ref().and_then(|error| {
                                hook_error_metadata_text(error, "provider_error_reason")
                                    .filter(|reason| pioneer_protocol::ProviderErrorReason::from_openrouter_code(reason).is_some())
                            });
                            let provider_request_id = root_error.as_ref().and_then(|error| {
                                hook_error_metadata_text(error, "provider_request_id")
                                    .filter(|id| pioneer_protocol::ProviderRequestId::try_from((*id).to_owned()).is_ok())
                            });
                            let fact_index = root_error
                                .as_ref()
                                .and_then(|error| hook_error_metadata_i64(error, "fact_index"))
                                .map(|index| index.clamp(0, 255));
                            if final_failure {
                                tracing::error!(
                                    target: "pioneer::memory_post_turn_extractor",
                                    stage = "durable_terminal_effect",
                                    root_error_code = code,
                                    provider = provider.unwrap_or("unknown"),
                                    model = model.unwrap_or("unknown"),
                                    failure_class = failure_class.unwrap_or("unknown"),
                                    failure_stage = failure_stage.unwrap_or("unknown"),


                                    postgres_sqlstate = postgres_sqlstate,
                                    http_status = ?http_status,
                                    provider_error_reason,
                                    provider_request_id,
                                    termination = ?termination,
                                    parse_category = ?parse_category,
                                    parse_line = ?parse_line,
                                    parse_column = ?parse_column,
                                    response_bytes = ?response_bytes,
                                    fact_index = ?fact_index,
                                    retryable,
                                    attempt_count = record.attempt_count,
                                    max_attempts = record.max_attempts,
                                    elapsed_ms = ?effect_started.elapsed().as_millis(),
                                    "memory post-turn extractor exhausted durable delivery"
                                );
                            } else {
                                tracing::warn!(
                                    target: "pioneer::memory_post_turn_extractor",
                                    stage = "durable_terminal_effect",
                                    root_error_code = code,
                                    provider = provider.unwrap_or("unknown"),
                                    model = model.unwrap_or("unknown"),
                                    failure_class = failure_class.unwrap_or("unknown"),
                                    failure_stage = failure_stage.unwrap_or("unknown"),


                                    postgres_sqlstate = postgres_sqlstate,
                                    http_status = ?http_status,
                                    provider_error_reason,
                                    provider_request_id,
                                    termination = ?termination,
                                    parse_category = ?parse_category,
                                    parse_line = ?parse_line,
                                    parse_column = ?parse_column,
                                    response_bytes = ?response_bytes,
                                    fact_index = ?fact_index,
                                    retryable,
                                    attempt_count = record.attempt_count,
                                    max_attempts = record.max_attempts,
                                    elapsed_ms = ?effect_started.elapsed().as_millis(),
                                    "memory post-turn extractor durable attempt will retry"
                                );
                            }
                        }
                        if is_memory_post_turn_extractor_effect {
                            // The hook summary redacts/bounds its message separately.
                            // Preserve known safe metadata in the existing durable error
                            // message, without adding response values or a new DB protocol.
                            if let Some(error) = root_error.as_ref() {
                                for key in ["provider", "model", "failure_stage", "failure_class", "termination", "parse_category", "parse_line", "parse_column", "response_bytes"] {
                                    if let Some(value) = hook_error_metadata_text(error, key) {
                                        message.push_str(&format!("; {key}={value}"));
                                    }
                                }
                            }
                        }
                        let completed_at = chrono::Utc::now().timestamp();
                        let retry_after_ms = root_error.as_ref().and_then(|error| {
                            hook_error_metadata_i64(error, "retry_after_ms")
                        });
                        let retry_delay = native_terminal_effect_retry_delay_secs(
                            record.attempt_count,
                            is_memory_post_turn_extractor_effect,
                            retry_after_ms,
                        );
                        match self
                            .crud_store
                            .fail_native_terminal_effect(
                                record.effect_id.as_str(),
                                record.claim_token.as_str(),
                                code.as_str(),
                                message.as_str(),
                                retryable,
                                completed_at.saturating_add(retry_delay),
                                completed_at,
                            )
                            .await
                        {
                            Ok(true) => {}
                            Ok(false) => warn!(
                                effect_id = record.effect_id,
                                turn_id = record.turn_id,
                                "native terminal-effect failure lost its claim fence"
                            ),
                            Err(error) => warn!(
                                effect_id = record.effect_id,
                                turn_id = record.turn_id,
                                error = %format!("{error:#}"),
                                "failed to persist native terminal-effect failure"
                            ),
                        }
                    }
                }
            })
            .await;
        Ok(NativeTerminalEffectDispatchOutcome {
            count,
            storage_failed,
        })
    }

    /// Completes prepared provider outcomes and synchronizes any loaded
    /// in-memory Turn from the authoritative transaction. Bootstrap performs
    /// the same database repair before threads are loaded; this path covers a
    /// listener/agent task loss while the Gateway process keeps running.
    #[cfg(test)]
    pub(super) async fn reconcile_prepared_native_turn_finalizations(
        &self,
        now_unix: i64,
        limit: u64,
    ) -> Result<TurnFinalizationReconciliationSummary> {
        self.reconcile_prepared_native_turn_finalizations_scoped(now_unix, limit, None)
            .await
    }

    pub(super) async fn reconcile_prepared_native_turn_finalizations_scoped(
        &self,
        now_unix: i64,
        limit: u64,
        turns: Option<&[String]>,
    ) -> Result<TurnFinalizationReconciliationSummary> {
        let mut summary = match turns {
            Some(turns) => {
                self.crud_store
                    .reconcile_prepared_turn_finalizations_for_turns(turns, now_unix)
                    .await?
            }
            None => {
                self.crud_store
                    .reconcile_prepared_turn_finalizations(limit, now_unix)
                    .await?
            }
        };
        for committed in &summary.committed {
            if !committed.already_committed {
                self.recover_completed_turn_title(
                    committed.turn_completed.thread_id.clone(),
                    &committed.turn_completed.turn,
                )
                .await;
            }
            let turn_id = committed.turn_completed.turn.id.as_str();
            if let Err(error) = self
                .thread_manager
                .commit_terminal_turn(
                    committed.turn_completed.thread_id.as_str(),
                    &committed.turn_completed.turn,
                )
                .await
                .with_context(|| {
                    format!("failed to synchronize reconciled native Turn `{turn_id}` in memory")
                })
            {
                summary.failures.push(Arc::new(error));
            }
        }
        Ok(summary)
    }

    pub(super) fn handle_recovery_event<'a>(
        &'a self,
        event: crate::resilience::RecoveryCoordinatorEvent,
        event_timestamp: i64,
    ) -> MessageFuture<'a, bool> {
        self.handle_recovery_event_with_transition(event, event_timestamp, None)
    }

    pub(super) fn handle_recovery_event_with_transition<'a>(
        &'a self,
        event: crate::resilience::RecoveryCoordinatorEvent,
        event_timestamp: i64,
        transition: Option<Arc<tokio::sync::OwnedMutexGuard<()>>>,
    ) -> MessageFuture<'a, bool> {
        message_future(async move {
            use pioneer_observability::NativeLifecycleOutcome as Outcome;

            let expected_outcome = match &event {
                crate::resilience::RecoveryCoordinatorEvent::RecoverySucceeded { .. } => {
                    Outcome::Recovered
                }
                crate::resilience::RecoveryCoordinatorEvent::RecoveryBlocked { .. } => {
                    Outcome::Blocked
                }
                crate::resilience::RecoveryCoordinatorEvent::RecoveryExhausted(_) => {
                    Outcome::Exhausted
                }
                _ => Outcome::Started,
            };
            let started = Instant::now();
            let committed = match event {
                crate::resilience::RecoveryCoordinatorEvent::RecoveryOpened {
                    job_id,
                    turn_id,
                    item_id,
                    item_type,
                    trigger,
                    action,
                    attempt_number,
                } => {
                    message_future(self.handle_recovery_opened_event(
                        job_id,
                        turn_id,
                        item_id,
                        item_type,
                        trigger,
                        action,
                        attempt_number,
                        event_timestamp,
                    ))
                    .await
                }
                crate::resilience::RecoveryCoordinatorEvent::RecoveryAttached {
                    job_id,
                    turn_id,
                    item_id,
                    item_type,
                    recovery_item_id,
                    recovery_item_type,
                    trigger,
                    action,
                    existing_status,
                    next_attempt_number,
                } => {
                    message_future(self.handle_recovery_attached_event(
                        job_id,
                        turn_id,
                        item_id,
                        item_type,
                        recovery_item_id,
                        recovery_item_type,
                        trigger,
                        action,
                        existing_status,
                        next_attempt_number,
                        event_timestamp,
                    ))
                    .await
                }
                crate::resilience::RecoveryCoordinatorEvent::RetryScheduled {
                    job_id,
                    turn_id,
                    item_id,
                    item_type,
                    attempt_number,
                    next_run_at_unix,
                    reason,
                } => {
                    message_future(self.handle_retry_scheduled_event(
                        job_id,
                        turn_id,
                        item_id,
                        item_type,
                        attempt_number,
                        next_run_at_unix,
                        reason,
                        event_timestamp,
                    ))
                    .await
                }
                crate::resilience::RecoveryCoordinatorEvent::RetryAttemptStarted {
                    job_id,
                    turn_id,
                    item_id,
                    item_type,
                    attempt_number,
                } => {
                    message_future(self.handle_retry_attempt_started_event(
                        job_id,
                        turn_id,
                        item_id,
                        item_type,
                        attempt_number,
                        event_timestamp,
                    ))
                    .await
                }
                crate::resilience::RecoveryCoordinatorEvent::CliRuntimeRetryAttemptRequested(
                    request,
                ) => {
                    message_future(
                        self.handle_cli_runtime_recovery_attempt_requested(
                            *request,
                            event_timestamp,
                        ),
                    )
                    .await;
                    true
                }
                crate::resilience::RecoveryCoordinatorEvent::CliRuntimeTerminalReconciliationRequested(
                    request,
                ) => {
                    message_future(
                        self.handle_cli_runtime_terminal_reconciliation_requested(
                            *request,
                            event_timestamp,
                        ),
                    )
                    .await;
                    true
                }
                crate::resilience::RecoveryCoordinatorEvent::RecoverySucceeded {
                    job_id,
                    turn_id,
                    item_id,
                    item_type,
                    attempt_number,
                } => {
                    message_future(self.handle_recovery_succeeded_event(
                        job_id,
                        turn_id,
                        item_id,
                        item_type,
                        attempt_number,
                        event_timestamp,
                    ))
                    .await
                }
                crate::resilience::RecoveryCoordinatorEvent::RecoveryBlocked {
                    job_id,
                    turn_id,
                    reason,
                } => {
                    message_future(self.handle_recovery_blocked_event(job_id, turn_id, reason, event_timestamp, transition))
                        .await
                }
                crate::resilience::RecoveryCoordinatorEvent::RecoveryExhausted(outcome) => {
                    message_future(self.handle_recovery_exhausted_event(outcome, event_timestamp))
                        .await
                }
            };
            pioneer_observability::record_native_lifecycle_event(
                pioneer_observability::NativeLifecycleEventMetric {
                    stage: pioneer_observability::NativeLifecycleStage::Recovery,
                    outcome: if committed {
                        expected_outcome
                    } else {
                        Outcome::Failed
                    },
                    provider_class: pioneer_observability::NativeProviderClass::Unknown,
                    elapsed: Some(started.elapsed()),
                },
            );
            committed
        })
    }

    async fn handle_cli_runtime_recovery_attempt_requested(
        &self,
        request: crate::resilience::CliRuntimeRecoveryAttemptRequest,
        event_timestamp: i64,
    ) {
        let started = (
            request.job_id.clone(),
            request.turn_id.clone(),
            request.item_id.clone(),
            request.item_type,
            request.attempt_number,
        );
        match self
            .start_cli_runtime_recovery_attempt(request.clone())
            .await
        {
            Ok(true) => {
                self.handle_retry_attempt_started_event(
                    started.0,
                    started.1,
                    started.2,
                    started.3,
                    started.4,
                    event_timestamp,
                )
                .await;
            }
            Ok(false) => {}
            Err(CliRuntimeRecoveryStartFailure::Unavailable { diagnostic }) => {
                warn!(
                    turn_id = request.turn_id,
                    recovery_job_id = request.job_id,
                    recovery_attempt_id = request.recovery_attempt_id,
                    error = %diagnostic,
                    "CLI runtime recovery attempt is temporarily unavailable"
                );
                self.defer_cli_runtime_recovery_attempt(
                    request.job_id.as_str(),
                    request.recovery_attempt_id.as_str(),
                    request.turn_id.as_str(),
                    diagnostic,
                    event_timestamp,
                )
                .await;
            }
            Err(CliRuntimeRecoveryStartFailure::InvalidBinding { diagnostic }) => {
                self.block_cli_runtime_recovery_invalid_binding(
                    &request.binding,
                    request.job_id.as_str(),
                    request.recovery_attempt_id.as_str(),
                    diagnostic,
                    event_timestamp,
                    None,
                )
                .await;
            }
        }
    }

    async fn handle_cli_runtime_terminal_reconciliation_requested(
        &self,
        request: crate::resilience::CliRuntimeTerminalReconciliationRequest,
        event_timestamp: i64,
    ) {
        let recovery = pioneer_protocol::RecoveryAttemptContext {
            job_id: request.job_id.clone(),
            attempt_id: request.recovery_attempt_id.clone(),
        };
        let Some(expected) = self
            .cli_recovery_source_or_defer(
                &request.binding,
                &request.job_id,
                &request.recovery_attempt_id,
                event_timestamp,
            )
            .await
        else {
            return;
        };
        let transition = match self.try_cli_runtime_turn_transition(&request.binding).await {
            Ok(Some(transition)) => transition,
            result => {
                if let Err(error) = result {
                    warn!(error = %error, "CLI recovery transition lookup failed");
                }
                self.defer_cli_runtime_recovery_attempt(
                    &request.job_id,
                    &request.recovery_attempt_id,
                    &request.turn_id,
                    "CLI session transition is owned or unavailable".into(),
                    event_timestamp,
                )
                .await;
                return;
            }
        };
        #[cfg(test)]
        self.completed_history_preparation_barrier
            .wait_if_armed(
                "__cli_recovery_after_source__",
                &tokio_util::sync::CancellationToken::new(),
            )
            .await;
        let Some(current) = self
            .cli_recovery_source_or_defer(
                &request.binding,
                &request.job_id,
                &request.recovery_attempt_id,
                event_timestamp,
            )
            .await
        else {
            return;
        };
        if current != expected {
            self.defer_cli_runtime_recovery_attempt(
                &request.job_id,
                &request.recovery_attempt_id,
                &request.turn_id,
                "CLI reconciliation snapshot changed".into(),
                event_timestamp,
            )
            .await;
            return;
        }
        match self
            .reconcile_cli_runtime_observation_gap(&request.binding, recovery, &transition)
            .await
        {
            CLIRuntimeObservationGapReconciliation::Active => {}
            CLIRuntimeObservationGapReconciliation::Terminal {
                status: crate::cli_runtime::manager::CLIAgentRuntimeObservedTurnStatus::Completed,
                ..
            } => {}
            CLIRuntimeObservationGapReconciliation::Terminal {
                status: crate::cli_runtime::manager::CLIAgentRuntimeObservedTurnStatus::Blocked,
                diagnostic,
            } => {
                self.block_cli_runtime_recovery_invalid_binding(
                    &request.binding,
                    request.job_id.as_str(),
                    request.recovery_attempt_id.as_str(),
                    diagnostic
                        .unwrap_or_else(|| "native runtime reported a blocked turn".to_owned()),
                    event_timestamp,
                    Some(&transition),
                )
                .await;
            }
            CLIRuntimeObservationGapReconciliation::Terminal { status, diagnostic } => {
                self.complete_cli_observation_recovery_and_open_restart(
                    &request,
                    format!(
                        "authoritative native runtime snapshot reported {status:?}: {}",
                        diagnostic.unwrap_or_else(|| "no runtime diagnostic".to_owned())
                    ),
                    event_timestamp,
                )
                .await;
            }
            CLIRuntimeObservationGapReconciliation::Unavailable { diagnostic } => {
                self.defer_cli_runtime_recovery_attempt(
                    request.job_id.as_str(),
                    request.recovery_attempt_id.as_str(),
                    request.turn_id.as_str(),
                    diagnostic,
                    event_timestamp,
                )
                .await;
            }
            CLIRuntimeObservationGapReconciliation::InvalidBinding { diagnostic } => {
                self.block_cli_runtime_recovery_invalid_binding(
                    &request.binding,
                    request.job_id.as_str(),
                    request.recovery_attempt_id.as_str(),
                    diagnostic,
                    event_timestamp,
                    Some(&transition),
                )
                .await;
            }
        }
    }

    async fn complete_cli_observation_recovery_and_open_restart(
        &self,
        request: &crate::resilience::CliRuntimeTerminalReconciliationRequest,
        reason: String,
        event_timestamp: i64,
    ) {
        let recovery = pioneer_protocol::RecoveryAttemptContext {
            job_id: request.job_id.clone(),
            attempt_id: request.recovery_attempt_id.clone(),
        };
        match self
            .recovery_coordinator
            .succeed_active_recovery_attempt(request.turn_id.as_str(), &recovery, event_timestamp)
            .await
        {
            Ok(events) => {
                for event in events {
                    self.handle_recovery_event(event, event_timestamp).await;
                }
            }
            Err(error) => {
                warn!(
                    turn_id = request.turn_id,
                    recovery_job_id = request.job_id,
                    recovery_attempt_id = request.recovery_attempt_id,
                    error = %format!("{error:#}"),
                    "failed to complete authoritative CLI runtime observation recovery"
                );
                return;
            }
        }
        if let Err(error) = self
            .ensure_turn_observation_recovery(
                request.turn_id.as_str(),
                TurnFailureRecoveryKind::RuntimeFailure,
                reason,
                None,
                None,
            )
            .await
        {
            warn!(
                turn_id = request.turn_id,
                recovery_job_id = request.job_id,
                recovery_attempt_id = request.recovery_attempt_id,
                error = %format!("{error:#}"),
                "failed to open CLI runtime restart after authoritative terminal observation"
            );
        }
    }

    async fn cli_recovery_source_or_defer(
        &self,
        binding: &pioneer_crud::CliRuntimeTurnBindingRecord,
        job_id: &str,
        attempt_id: &str,
        now: i64,
    ) -> Option<pioneer_crud::CliRuntimeTurnTerminalGuard> {
        let context = pioneer_protocol::RecoveryAttemptContext {
            job_id: job_id.into(),
            attempt_id: attempt_id.into(),
        };
        match self
            .recovery_coordinator
            .is_active_recovery_attempt(&binding.turn_id, &context)
            .await
        {
            Ok(false) => return None,
            Ok(true) => {}
            Err(error) => {
                warn!(error = %error, "CLI recovery authority lookup failed");
                self.defer_cli_runtime_recovery_attempt(
                    job_id,
                    attempt_id,
                    &binding.turn_id,
                    format!("CLI recovery authority storage failure: {error:#}"),
                    now,
                )
                .await;
                return None;
            }
        }
        #[cfg(test)]
        self.completed_history_preparation_barrier
            .wait_if_armed(
                "__cli_recovery_before_source__",
                &tokio_util::sync::CancellationToken::new(),
            )
            .await;
        let result = self
            .crud_store
            .cli_runtime_turn_terminal_control_guard(binding)
            .await;
        let diagnostic = match result {
            Ok(Some(snapshot)) => return Some(snapshot),
            Ok(None) => "CLI recovery source disappeared or snapshot changed".to_owned(),
            Err(error) => {
                warn!(error = %error, "CLI recovery source storage lookup failed");
                format!("CLI recovery source storage failure: {error:#}")
            }
        };
        #[cfg(test)]
        self.completed_history_preparation_barrier
            .wait_if_armed(
                "__cli_recovery_before_defer__",
                &tokio_util::sync::CancellationToken::new(),
            )
            .await;
        self.defer_cli_runtime_recovery_attempt(
            job_id,
            attempt_id,
            &binding.turn_id,
            diagnostic,
            now,
        )
        .await;
        None
    }

    async fn defer_cli_runtime_recovery_attempt(
        &self,
        recovery_job_id: &str,
        recovery_attempt_id: &str,
        turn_id: &str,
        diagnostic: String,
        event_timestamp: i64,
    ) {
        match self
            .recovery_coordinator
            .defer_cli_runtime_attempt_unavailable(
                recovery_job_id,
                recovery_attempt_id,
                diagnostic,
                event_timestamp,
            )
            .await
        {
            Ok(events) => {
                for event in events {
                    self.handle_recovery_event(event, event_timestamp).await;
                }
            }
            Err(error) => {
                warn!(
                    turn_id,
                    recovery_job_id,
                    recovery_attempt_id,
                    error = %format!("{error:#}"),
                    "failed to defer unavailable CLI runtime recovery"
                );
            }
        }
    }

    async fn block_cli_runtime_recovery_invalid_binding(
        &self,
        binding: &pioneer_crud::CliRuntimeTurnBindingRecord,
        recovery_job_id: &str,
        recovery_attempt_id: &str,
        diagnostic: String,
        event_timestamp: i64,
        transition: Option<&Arc<tokio::sync::OwnedMutexGuard<()>>>,
    ) {
        let Some(expected) = self
            .cli_recovery_source_or_defer(
                binding,
                recovery_job_id,
                recovery_attempt_id,
                event_timestamp,
            )
            .await
        else {
            return;
        };
        let acquired = if transition.is_none() {
            match self.try_cli_runtime_turn_transition(binding).await {
                Ok(Some(acquired)) => Some(acquired),
                result => {
                    if let Err(error) = result {
                        warn!(error = %error, "CLI blocked recovery gate lookup failed");
                    }
                    self.defer_cli_runtime_recovery_attempt(
                        recovery_job_id,
                        recovery_attempt_id,
                        &binding.turn_id,
                        "CLI blocked recovery transition unavailable".into(),
                        event_timestamp,
                    )
                    .await;
                    return;
                }
            }
        } else {
            None
        };
        let Some(current) = self
            .cli_recovery_source_or_defer(
                binding,
                recovery_job_id,
                recovery_attempt_id,
                event_timestamp,
            )
            .await
        else {
            return;
        };
        if current != expected {
            self.defer_cli_runtime_recovery_attempt(
                recovery_job_id,
                recovery_attempt_id,
                &binding.turn_id,
                "CLI blocked recovery snapshot changed".into(),
                event_timestamp,
            )
            .await;
            return;
        }
        let transition = transition.or(acquired.as_ref());
        let recovery = pioneer_protocol::RecoveryAttemptContext {
            job_id: recovery_job_id.to_owned(),
            attempt_id: recovery_attempt_id.to_owned(),
        };
        let blocked = match self
            .recovery_coordinator
            .block_active_recoveries_for_turn_if_owned(
                &binding.turn_id,
                Some(&recovery),
                &diagnostic,
                event_timestamp,
            )
            .await
        {
            Ok(blocked) => blocked,
            Err(error) => {
                warn!(turn_id = binding.turn_id, recovery_job_id, recovery_attempt_id, error = %error,
                    "failed to persist invalid CLI runtime recovery binding");
                self.defer_cli_runtime_recovery_attempt(
                    recovery_job_id,
                    recovery_attempt_id,
                    &binding.turn_id,
                    "CLI blocked recovery storage unavailable".into(),
                    event_timestamp,
                )
                .await;
                return;
            }
        };
        if !blocked {
            return;
        }
        self.mark_turn_blocked_with_transition(
            binding.thread_id.clone(),
            binding.turn_id.clone(),
            format!("CLI runtime recovery is blocked: {diagnostic}"),
            transition.cloned(),
        )
        .await;
    }

    async fn handle_recovery_opened_event(
        &self,
        job_id: String,
        turn_id: String,
        item_id: String,
        item_type: pioneer_protocol::TurnItemType,
        trigger: pioneer_protocol::RecoveryTrigger,
        action: pioneer_protocol::RecoveryAction,
        attempt_number: u32,
        event_timestamp: i64,
    ) -> bool {
        let Some((thread_id, workspace_id)) = self
            .crud_store
            .get_turn_location(turn_id.as_str())
            .await
            .ok()
            .flatten()
        else {
            return false;
        };
        let notification = pioneer_protocol::ItemRecoveryOpenedNotification {
            workspace_id,
            thread_id: thread_id.clone(),
            turn_id,
            item_id,
            item_type,
            recovery_job_id: job_id,
            trigger,
            action,
            attempt_number,
        };
        self.persist_and_send_item_recovery_opened(notification, event_timestamp)
            .await
    }

    async fn handle_recovery_attached_event(
        &self,
        job_id: String,
        turn_id: String,
        item_id: String,
        item_type: pioneer_protocol::TurnItemType,
        recovery_item_id: String,
        recovery_item_type: pioneer_protocol::TurnItemType,
        trigger: pioneer_protocol::RecoveryTrigger,
        action: pioneer_protocol::RecoveryAction,
        existing_status: pioneer_protocol::RecoveryJobStatus,
        next_attempt_number: u32,
        event_timestamp: i64,
    ) -> bool {
        let Some((thread_id, workspace_id)) = self
            .crud_store
            .get_turn_location(turn_id.as_str())
            .await
            .ok()
            .flatten()
        else {
            return false;
        };
        let notification = pioneer_protocol::ItemRecoveryAttachedNotification {
            workspace_id,
            thread_id: thread_id.clone(),
            turn_id,
            item_id,
            item_type,
            recovery_job_id: job_id,
            recovery_item_id,
            recovery_item_type,
            trigger,
            action,
            existing_status,
            next_attempt_number,
        };
        self.persist_and_send_item_recovery_attached(notification, event_timestamp)
            .await
    }

    async fn handle_retry_scheduled_event(
        &self,
        job_id: String,
        turn_id: String,
        item_id: String,
        item_type: pioneer_protocol::TurnItemType,
        attempt_number: u32,
        next_run_at_unix: i64,
        reason: Option<String>,
        event_timestamp: i64,
    ) -> bool {
        let Some((thread_id, workspace_id)) = self
            .crud_store
            .get_turn_location(turn_id.as_str())
            .await
            .ok()
            .flatten()
        else {
            return false;
        };
        let reason = match self.crud_store.get_recovery_job(&job_id).await {
            Ok(Some(job))
                if job.trigger == pioneer_protocol::RecoveryTrigger::ProviderError
                    || job
                        .diagnostic
                        .as_ref()
                        .is_some_and(|value| value.last_failure.is_some()) =>
            {
                Some(
                    job.diagnostic
                        .as_ref()
                        .map(|value| value.public_retry_message())
                        .unwrap_or_else(|| {
                            "Provider request failed; recovery retry scheduled.".to_owned()
                        }),
                )
            }
            Ok(Some(_)) => reason,
            Ok(None) | Err(_) => return false,
        };
        let notification = pioneer_protocol::ItemRetryScheduledNotification {
            workspace_id,
            thread_id: thread_id.clone(),
            turn_id,
            item_id,
            item_type,
            recovery_job_id: job_id,
            attempt_number,
            next_run_at_unix,
            reason,
        };
        self.persist_and_send_item_retry_scheduled(notification, event_timestamp)
            .await
    }

    async fn handle_retry_attempt_started_event(
        &self,
        job_id: String,
        turn_id: String,
        item_id: String,
        item_type: pioneer_protocol::TurnItemType,
        attempt_number: u32,
        event_timestamp: i64,
    ) -> bool {
        let Some((thread_id, workspace_id)) = self
            .crud_store
            .get_turn_location(turn_id.as_str())
            .await
            .ok()
            .flatten()
        else {
            return false;
        };
        let notification = pioneer_protocol::ItemRetryAttemptStartedNotification {
            workspace_id,
            thread_id: thread_id.clone(),
            turn_id,
            item_id,
            item_type,
            recovery_job_id: job_id,
            attempt_number,
        };
        self.persist_and_send_item_retry_attempt_started(notification, event_timestamp)
            .await
    }

    async fn handle_recovery_succeeded_event(
        &self,
        job_id: String,
        turn_id: String,
        item_id: String,
        item_type: pioneer_protocol::TurnItemType,
        attempt_number: u32,
        event_timestamp: i64,
    ) -> bool {
        let Some((thread_id, workspace_id)) = self
            .crud_store
            .get_turn_location(turn_id.as_str())
            .await
            .ok()
            .flatten()
        else {
            return false;
        };
        let notification = pioneer_protocol::ItemRecoverySucceededNotification {
            workspace_id,
            thread_id: thread_id.clone(),
            turn_id,
            item_id,
            item_type,
            recovery_job_id: job_id,
            attempt_number,
        };
        self.persist_and_send_item_recovery_succeeded(notification, event_timestamp)
            .await
    }

    async fn handle_recovery_blocked_event(
        &self,
        job_id: String,
        turn_id: String,
        reason: String,
        event_timestamp: i64,
        transition: Option<Arc<tokio::sync::OwnedMutexGuard<()>>>,
    ) -> bool {
        // Use the durable outbox for typed no-progress stops in both live delivery
        // and restart replay. Its claim and commit fences own the terminal event.
        let job = match self.crud_store.get_recovery_job(&job_id).await {
            Ok(Some(job))
                if job.turn_id == turn_id
                    && job.status == pioneer_protocol::RecoveryJobStatus::Blocked =>
            {
                job
            }
            _ => return false,
        };
        if job.diagnostic.as_ref().is_some_and(|value| {
            value.stop_reason == Some(pioneer_protocol::RecoveryStopReason::NoProgress)
        }) {
            if self
                .process_due_recovery_terminalizations(event_timestamp, 64)
                .await
                .is_err()
            {
                return false;
            }
            let Ok(Some((thread_id, _))) = self.crud_store.get_turn_location(&turn_id).await else {
                return false;
            };
            let expected = format!(
                "{} (recovery job {job_id})",
                job.diagnostic.as_ref().unwrap().public_message()
            );
            return matches!(self.crud_store.get_turn(&thread_id, &turn_id).await,
                Ok(Some((_, turn))) if turn.status == TurnStatus::Blocked && turn.error.as_deref() == Some(expected.as_str()));
        }
        let Some((thread_id, _workspace_id)) = self
            .crud_store
            .get_turn_location(turn_id.as_str())
            .await
            .ok()
            .flatten()
        else {
            return false;
        };
        let display_reason = self
            .recovery_blocked_display_reason(turn_id.as_str(), job_id.as_str(), reason.as_str())
            .await;
        let display_reason = match display_reason {
            Ok(display_reason) => display_reason,
            Err(error) => {
                warn!(
                    recovery_job_id = %job_id,
                    turn_id = %turn_id,
                    error = %format!("{error:#}"),
                    "failed to resolve blocked recovery reason; durable outbox will retry"
                );
                return false;
            }
        };
        let resume = match self
            .build_recovery_blocked_resume_metadata(
                turn_id.as_str(),
                job_id.as_str(),
                display_reason.as_str(),
            )
            .await
        {
            Ok(resume) => resume,
            Err(error) => {
                warn!(
                    recovery_job_id = %job_id,
                    turn_id = %turn_id,
                    error = %format!("{error:#}"),
                    "failed to resolve blocked recovery resume metadata; durable outbox will retry"
                );
                return false;
            }
        };
        if !self
            .mark_turn_blocked_with_resume_metadata_guarded(
                thread_id,
                turn_id,
                format!("{display_reason} (recovery job {job_id})"),
                None,
                Some(resume),
                None,
                transition,
                None,
            )
            .await
        {
            warn!(
                recovery_job_id = %job_id,
                error = %display_reason,
                "failed to mark turn blocked for blocked recovery job"
            );
            return false;
        }
        true
    }

    async fn recovery_blocked_display_reason(
        &self,
        turn_id: &str,
        recovery_job_id: &str,
        fallback_reason: &str,
    ) -> Result<String> {
        if !fallback_reason
            .to_ascii_lowercase()
            .contains("durable turn runtime snapshot is missing")
        {
            return Ok(fallback_reason.to_owned());
        }

        let is_cli_runtime_turn = self
            .crud_store
            .get_cli_runtime_turn_binding_control(turn_id)
            .await?
            .is_some();
        if !is_cli_runtime_turn {
            return Ok(fallback_reason.to_owned());
        }

        Ok(self
            .crud_store
            .get_recovery_job(recovery_job_id)
            .await?
            .and_then(|job| job.reason)
            .filter(|reason| !reason.trim().is_empty())
            .unwrap_or_else(|| fallback_reason.to_owned()))
    }

    async fn handle_recovery_exhausted_event(
        &self,
        mut outcome: RecoveryTerminalOutcome,
        event_timestamp: i64,
    ) -> bool {
        let job = match self.crud_store.get_recovery_job(&outcome.job_id).await {
            Ok(Some(job))
                if job.turn_id == outcome.turn_id
                    && job.item_id == outcome.item_id
                    && job.item_type == outcome.item_type
                    && job.status == outcome.status =>
            {
                job
            }
            _ => return false,
        };
        outcome.error_message = job
            .diagnostic
            .as_ref()
            .filter(|value| value.stop_reason.is_some())
            .cloned()
            .unwrap_or_default()
            .public_message();
        let committed =
            message_future(self.send_recovery_exhausted_notification(&outcome, event_timestamp))
                .await;
        message_future(self.handle_recovery_terminal_outcome(outcome, event_timestamp)).await;
        committed
    }

    pub(super) async fn send_recovery_exhausted_notification(
        &self,
        outcome: &RecoveryTerminalOutcome,
        event_timestamp: i64,
    ) -> bool {
        let Some((thread_id, workspace_id)) = self
            .crud_store
            .get_turn_location(outcome.turn_id.as_str())
            .await
            .ok()
            .flatten()
        else {
            return false;
        };
        let notification = pioneer_protocol::ItemRecoveryExhaustedNotification {
            workspace_id,
            thread_id: thread_id.clone(),
            turn_id: outcome.turn_id.clone(),
            item_id: outcome.item_id.clone(),
            item_type: outcome.item_type,
            recovery_job_id: outcome.job_id.clone(),
            attempt_number: outcome.attempt_number,
            status: outcome.status,
            error_message: outcome.error_message.clone(),
        };
        self.persist_and_send_item_recovery_exhausted(notification, event_timestamp)
            .await
    }

    /// Task service/recovery own these mutations independently of provider
    /// execution. Choosing LIVE changes only optional delivery, not authority.
    /// Once a completion/timeout joined LIVE, its durable receipt keeps later
    /// updates behind the same canonical sequence even after Pending releases.
    pub(super) async fn materialize_independent_item_lifecycle(
        &self,
        event: pioneer_crud::CanonicalTurnEventPayload,
        timestamp: i64,
    ) -> Result<bool> {
        use pioneer_crud::CanonicalTurnEventPayload as Event;
        let (item_id, item) = match &event {
            Event::ItemCompleted(n) => (n.item.item_id(), Some(&n.item)),
            Event::ItemUpdated(n) => (n.item.item_id(), Some(&n.item)),
            Event::ItemTimeoutDetected(n) => (n.item_id.as_str(), None),
            _ => bail!("independent item lifecycle requires completion, update or timeout"),
        };
        let task_anchor = matches!(item, Some(TurnItem::Task { .. }));
        // A direct linked launch has no local foreground executor to own
        // publication. Its first card and later revisions must use canonical
        // LIVE delivery so replay publishes only after the projection commits.
        let linked_composer =
            matches!(item, Some(TurnItem::Task { item }) if item.is_linked_composer_task());
        let live = linked_composer
            || self
                .foreground_starts
                .pending(event.thread_id(), event.turn_id())
            || self
                .crud_store
                .independent_item_uses_live_delivery(event.thread_id(), event.turn_id(), item_id)
                .await?;
        let publication = if live {
            // The unowned CRUD API preserves task/recovery authority after
            // parent Stop/replacement. Provider-owned append remains fenced.
            self.crud_store
                .materialize_native_agent_turn_event(event, timestamp, None)
                .await
        } else {
            match event {
                Event::ItemCompleted(n) => {
                    self.crud_store
                        .materialize_item_completed(n, timestamp)
                        .await
                }
                Event::ItemUpdated(n) => {
                    self.crud_store.materialize_item_updated(n, timestamp).await
                }
                Event::ItemTimeoutDetected(n) => {
                    self.crud_store
                        .materialize_item_timeout_detected(n, timestamp)
                        .await
                }
                _ => unreachable!(),
            }
        };
        // The task card has already been appended. A pending predecessor
        // defers projection, not the Task mutation. Preserve the original
        // notification path: only live events have a delivery worker.
        if let Err(error) = publication
            && !(task_anchor
                && error
                    .downcast_ref::<pioneer_crud::TurnEventProjectionAfterAppendError>()
                    .is_some_and(|projection| projection.is_pending()))
        {
            return Err(error);
        }
        if live {
            self.kick_native_turn_event_deliveries();
        }
        Ok(live)
    }

    async fn persist_and_send_item_timeout_detected(
        &self,
        notification: pioneer_protocol::ItemTimeoutDetectedNotification,
        event_timestamp: i64,
    ) {
        let live = match self
            .materialize_independent_item_lifecycle(
                pioneer_crud::CanonicalTurnEventPayload::ItemTimeoutDetected(notification.clone()),
                event_timestamp,
            )
            .await
        {
            Ok(live) => live,
            Err(error) => {
                warn!(thread_id = notification.thread_id, turn_id = notification.turn_id,
                    item_id = notification.item_id, error = %format!("{error:#}"),
                    "failed to persist item timeout recovery timeline event; skipping live notification");
                return;
            }
        };
        if !live {
            self.send_notification_to_thread_subscribers(
                notification.thread_id.as_str(),
                events::ITEM_TIMEOUT_DETECTED,
                &notification,
            )
            .await;
        }
        self.notify_semantic_timeline_work_item_id_changed(
            notification.workspace_id.as_str(),
            notification.thread_id.as_str(),
            notification.turn_id.as_str(),
            notification.item_id.as_str(),
        )
        .await;
    }

    async fn persist_and_send_item_recovery_opened(
        &self,
        notification: pioneer_protocol::ItemRecoveryOpenedNotification,
        event_timestamp: i64,
    ) -> bool {
        if let Err(error) = self
            .materialize_native_agent_turn_event(
                pioneer_crud::CanonicalTurnEventPayload::ItemRecoveryOpened(notification.clone()),
                event_timestamp,
                None,
            )
            .await
        {
            warn!(
                thread_id = notification.thread_id.as_str(),
                turn_id = notification.turn_id.as_str(),
                item_id = notification.item_id.as_str(),
                recovery_job_id = notification.recovery_job_id.as_str(),
                error = %format!("{error:#}"),
                "failed to persist item recovery opened timeline event"
            );
            return false;
        }
        true
    }

    async fn persist_and_send_item_recovery_attached(
        &self,
        notification: pioneer_protocol::ItemRecoveryAttachedNotification,
        event_timestamp: i64,
    ) -> bool {
        if let Err(error) = self
            .materialize_native_agent_turn_event(
                pioneer_crud::CanonicalTurnEventPayload::ItemRecoveryAttached(notification.clone()),
                event_timestamp,
                None,
            )
            .await
        {
            warn!(
                thread_id = notification.thread_id.as_str(),
                turn_id = notification.turn_id.as_str(),
                item_id = notification.item_id.as_str(),
                recovery_job_id = notification.recovery_job_id.as_str(),
                error = %format!("{error:#}"),
                "failed to persist item recovery attached timeline event"
            );
            return false;
        }
        true
    }

    async fn persist_and_send_item_retry_scheduled(
        &self,
        notification: pioneer_protocol::ItemRetryScheduledNotification,
        event_timestamp: i64,
    ) -> bool {
        if let Err(error) = self
            .materialize_native_agent_turn_event(
                pioneer_crud::CanonicalTurnEventPayload::ItemRetryScheduled(notification.clone()),
                event_timestamp,
                None,
            )
            .await
        {
            warn!(
                thread_id = notification.thread_id.as_str(),
                turn_id = notification.turn_id.as_str(),
                item_id = notification.item_id.as_str(),
                recovery_job_id = notification.recovery_job_id.as_str(),
                error = %format!("{error:#}"),
                "failed to persist item retry scheduled timeline event"
            );
            return false;
        }
        true
    }

    async fn persist_and_send_item_retry_attempt_started(
        &self,
        notification: pioneer_protocol::ItemRetryAttemptStartedNotification,
        event_timestamp: i64,
    ) -> bool {
        if let Err(error) = self
            .materialize_native_agent_turn_event(
                pioneer_crud::CanonicalTurnEventPayload::ItemRetryAttemptStarted(
                    notification.clone(),
                ),
                event_timestamp,
                None,
            )
            .await
        {
            warn!(
                thread_id = notification.thread_id.as_str(),
                turn_id = notification.turn_id.as_str(),
                item_id = notification.item_id.as_str(),
                recovery_job_id = notification.recovery_job_id.as_str(),
                error = %format!("{error:#}"),
                "failed to persist item retry attempt started timeline event"
            );
            return false;
        }
        true
    }

    async fn persist_and_send_item_recovery_succeeded(
        &self,
        notification: pioneer_protocol::ItemRecoverySucceededNotification,
        event_timestamp: i64,
    ) -> bool {
        if let Err(error) = self
            .materialize_native_agent_turn_event(
                pioneer_crud::CanonicalTurnEventPayload::ItemRecoverySucceeded(
                    notification.clone(),
                ),
                event_timestamp,
                None,
            )
            .await
        {
            warn!(
                thread_id = notification.thread_id.as_str(),
                turn_id = notification.turn_id.as_str(),
                item_id = notification.item_id.as_str(),
                recovery_job_id = notification.recovery_job_id.as_str(),
                error = %format!("{error:#}"),
                "failed to persist item recovery succeeded timeline event"
            );
            return false;
        }
        true
    }

    async fn persist_and_send_item_recovery_exhausted(
        &self,
        notification: pioneer_protocol::ItemRecoveryExhaustedNotification,
        event_timestamp: i64,
    ) -> bool {
        if let Err(error) = self
            .materialize_native_agent_turn_event(
                pioneer_crud::CanonicalTurnEventPayload::ItemRecoveryExhausted(
                    notification.clone(),
                ),
                event_timestamp,
                None,
            )
            .await
        {
            warn!(
                thread_id = notification.thread_id.as_str(),
                turn_id = notification.turn_id.as_str(),
                item_id = notification.item_id.as_str(),
                recovery_job_id = notification.recovery_job_id.as_str(),
                error = %format!("{error:#}"),
                "failed to persist item recovery exhausted timeline event"
            );
            return false;
        }
        true
    }

    pub(super) fn item_markdown_buffer_key(thread_id: &str, item_id: &str) -> String {
        format!("{thread_id}:{item_id}")
    }

    pub(super) fn item_delta_event_method(stream: Option<ItemDeltaStream>) -> &'static str {
        match stream.unwrap_or(ItemDeltaStream::AgentMessage) {
            ItemDeltaStream::AgentMessage | ItemDeltaStream::Generic => {
                events::ITEM_AGENT_MESSAGE_DELTA
            }
            ItemDeltaStream::Stdout | ItemDeltaStream::Stderr => {
                events::ITEM_COMMAND_EXECUTION_OUTPUT_DELTA
            }
            ItemDeltaStream::FileChange => events::ITEM_FILE_CHANGE_OUTPUT_DELTA,
            ItemDeltaStream::ToolProgress => events::ITEM_TOOL_PROGRESS,
        }
    }

    fn markdown_stream_kind(stream: Option<ItemDeltaStream>) -> GatewayMarkdownStreamKind {
        match stream.unwrap_or(ItemDeltaStream::AgentMessage) {
            ItemDeltaStream::AgentMessage => GatewayMarkdownStreamKind::AgentMessage,
            ItemDeltaStream::Generic => GatewayMarkdownStreamKind::Generic,
            ItemDeltaStream::Stdout | ItemDeltaStream::Stderr => {
                GatewayMarkdownStreamKind::CommandOutput
            }
            ItemDeltaStream::FileChange => GatewayMarkdownStreamKind::FileChange,
            ItemDeltaStream::ToolProgress => GatewayMarkdownStreamKind::ToolProgress,
        }
    }

    pub(super) fn record_agent_markdown_buffer(
        buffer: &AgentMarkdownBuffer,
        final_source_bytes: usize,
        outcome: GatewayMarkdownMessageOutcome,
    ) {
        let (delta_count, cumulative_parse_input_bytes, cumulative_parse_duration) =
            buffer.stats.snapshot();
        record_gateway_markdown_message(GatewayMarkdownMessageMetric {
            outcome,
            delta_count,
            final_source_bytes,
            cumulative_parse_input_bytes,
            cumulative_parse_duration,
        });
    }

    pub(super) async fn enrich_item_started_markdown(
        &self,
        notification: &mut pioneer_protocol::ItemStartedNotification,
    ) {
        let item_id = notification.item.item_id().to_owned();
        let key = Self::item_markdown_buffer_key(notification.thread_id.as_str(), item_id.as_str());
        let buffer = if Self::item_type_allows_markdown(Some(notification.item.item_type())) {
            let (_, text) = Self::normalize_item_markdown(&mut notification.item);
            Some(AgentMarkdownBuffer::new(notification.turn_id.clone(), text))
        } else {
            None
        };
        let replaced = {
            let mut buffers = self.agent_message_buffers.lock().await;
            match buffer {
                Some(buffer) => buffers.insert(key, buffer),
                None => buffers.remove(&key),
            }
        };
        if let Some(replaced) = replaced {
            Self::record_agent_markdown_buffer(
                &replaced,
                replaced.text.len(),
                GatewayMarkdownMessageOutcome::Replaced,
            );
        }
    }

    fn is_provider_message_preview(payload: Option<&serde_json::Value>) -> bool {
        payload.and_then(|value| value["runtimeDeltaKind"].as_str())
            == Some("provider_message_preview")
    }

    pub(super) async fn enrich_item_delta_markdown(
        &self,
        notification: &mut pioneer_protocol::ItemDeltaNotification,
        item_type: Option<TurnItemType>,
    ) {
        if Self::is_provider_message_preview(notification.payload.as_ref()) {
            // Runtime drafts never enter canonical markdown buffers. A late
            // preview must not append to a resolved commentary's buffer, and
            // a final-only preview has no ItemCompleted to reclaim that buffer.
            return;
        }
        let stream = Self::markdown_stream_kind(notification.stream);
        let key = Self::item_markdown_buffer_key(
            notification.thread_id.as_str(),
            notification.item_id.as_str(),
        );
        if !Self::item_type_allows_markdown(item_type) {
            // If classification is lost, this fragment is absent from the
            // canonical prefix. Do not later publish an AST with that gap.
            let removed = {
                let mut buffers = self.agent_message_buffers.lock().await;
                if buffers
                    .get(&key)
                    .is_some_and(|buffer| buffer.turn_id == notification.turn_id)
                {
                    buffers.remove(&key)
                } else {
                    None
                }
            };
            if let Some(buffer) = removed {
                Self::record_agent_markdown_buffer(
                    &buffer,
                    buffer.text.len(),
                    GatewayMarkdownMessageOutcome::Abandoned,
                );
            }
            return;
        }
        let lock_started = Instant::now();
        let (full_text, stats, lock_elapsed, update_elapsed) = {
            let mut buffers = self.agent_message_buffers.lock().await;
            let lock_elapsed = lock_started.elapsed();
            let update_started = Instant::now();
            // Type resolution alone cannot recover an earlier streaming prefix.
            // Only a lifecycle snapshot may seed a canonical Markdown buffer.
            let Some(buffer) = buffers.get_mut(&key) else {
                return;
            };
            if buffer.turn_id != notification.turn_id {
                return;
            }
            buffer.text.push_str(notification.delta.as_str());
            let full_text = buffer.text.clone();
            let stats = buffer.stats.clone();
            stats.record_input(full_text.len());
            (full_text, stats, lock_elapsed, update_started.elapsed())
        };

        record_gateway_markdown_stage(GatewayMarkdownStageMetric {
            stage: GatewayMarkdownStage::BufferLockWait,
            stream,
            outcome: GatewayMarkdownOutcome::Ok,
            elapsed: lock_elapsed,
            input_bytes: None,
            output_bytes: None,
            block_count: None,
        });
        record_gateway_markdown_stage(GatewayMarkdownStageMetric {
            stage: GatewayMarkdownStage::BufferUpdate,
            stream,
            outcome: GatewayMarkdownOutcome::Ok,
            elapsed: update_elapsed,
            input_bytes: Some(full_text.len()),
            output_bytes: None,
            block_count: None,
        });

        #[cfg(test)]
        self.markdown_delta_parse_count
            .fetch_add(1, Ordering::Relaxed);
        let parsed = markdown::parse_streaming_markdown_document(full_text.as_str(), stream);
        stats.record_parse_duration(parsed.elapsed);
        notification.markdown = Some(parsed.document);
        notification.markdown_version = Some(MARKDOWN_AST_VERSION);
    }

    pub(super) async fn enrich_item_completed_markdown(
        &self,
        notification: &mut pioneer_protocol::ItemCompletedNotification,
    ) {
        let (item_id, final_text) = Self::normalize_item_markdown(&mut notification.item);
        let key = Self::item_markdown_buffer_key(notification.thread_id.as_str(), item_id.as_str());
        let buffer = {
            let mut buffers = self.agent_message_buffers.lock().await;
            if buffers
                .get(&key)
                .is_some_and(|buffer| buffer.turn_id == notification.turn_id)
            {
                buffers.remove(&key)
            } else {
                None
            }
        };
        if let Some(buffer) = buffer {
            Self::record_agent_markdown_buffer(
                &buffer,
                final_text.len().max(buffer.text.len()),
                GatewayMarkdownMessageOutcome::Completed,
            );
        }
    }

    async fn forward_child_reasoning_delta_to_parent_turn(
        &self,
        notification: &pioneer_protocol::ItemDeltaNotification,
    ) {
        let Some(target) = self
            .parent_timeline_target_for_child_turn(
                notification.thread_id.as_str(),
                notification.turn_id.as_str(),
                Some(notification.workspace_id.as_str()),
            )
            .await
        else {
            return;
        };

        let mut parent_delta = notification.clone();
        parent_delta.workspace_id = target.workspace_id;
        parent_delta.thread_id = target.parent_thread_id;
        parent_delta.turn_id = target.parent_turn_id;

        if self
            .foreground_starts
            .pending(&parent_delta.thread_id, &parent_delta.turn_id)
        {
            return;
        }
        let delta_method = Self::item_delta_event_method(parent_delta.stream);
        self.send_progress_notification_to_thread_subscribers(
            parent_delta.thread_id.as_str(),
            delta_method,
            &parent_delta,
        )
        .await;
    }

    async fn rollback_terminal_turn_finish_if_event_not_appended(
        &self,
        rollback_context: crate::thread::TurnFinishRollbackContext,
        error: &anyhow::Error,
        thread_id: &str,
        turn_id: &str,
        event_name: &'static str,
    ) -> bool {
        if pioneer_crud::turn_event_was_appended_before_error(error) {
            warn!(
                thread_id,
                turn_id,
                event = event_name,
                error = %format!("{error:#}"),
                "terminal turn event was appended but projection failed; preserving in-memory terminal state"
            );
            return false;
        }

        self.thread_manager
            .rollback_turn_finish(rollback_context)
            .await;
        // A competing cancellation or terminal write can commit while this
        // candidate is being rejected. Reuse the committed Turn so rolling
        // back the candidate cannot revive foreground ownership in memory.
        match self.crud_store.get_turn(thread_id, turn_id).await {
            Ok(Some((_, terminal))) if terminal.status != TurnStatus::InProgress => {
                match self
                    .thread_manager
                    .commit_terminal_turn(thread_id, &terminal)
                    .await
                {
                    Ok(_) => return false,
                    Err(error) => warn!(thread_id, turn_id, error = %error,
                        "failed to synchronize competing terminal Turn after rollback"),
                }
            }
            Err(error) => warn!(thread_id, turn_id, error = %error,
                "failed to read competing terminal Turn after rollback"),
            _ => {}
        }
        true
    }

    pub(super) async fn complete_turn(
        &self,
        thread_id: String,
        turn_id: String,
        recovery: Option<pioneer_protocol::RecoveryAttemptContext>,
    ) -> bool {
        self.complete_turn_with_title_recovery(thread_id, turn_id, recovery, true)
            .await
    }

    pub(super) async fn complete_turn_with_title_recovery(
        &self,
        thread_id: String,
        turn_id: String,
        recovery: Option<pioneer_protocol::RecoveryAttemptContext>,
        recover_title: bool,
    ) -> bool {
        let artifact = self.artifact_finalization_ref(&turn_id).await;
        let mut closing = Closing::start_linked(
            Phase::TerminalTransition,
            &Closing::capture(),
            artifact.as_slice(),
        );
        let terminal_actor_generation = self
            .agent_manager
            .turn_owner_generation(thread_id.as_str(), turn_id.as_str())
            .await;
        if let Some((workspace_id, current_turn)) = self
            .thread_manager
            .turn_get(thread_id.as_str(), turn_id.as_str())
            .await
        {
            if current_turn.status == TurnStatus::Completed {
                self.retire_execution_progress_state(turn_id.as_str()).await;
                let notification = TurnCompletedNotification {
                    workspace_id,
                    thread_id: thread_id.clone(),
                    turn: current_turn.clone(),
                };
                let committed = self
                    .materialize_native_agent_turn_event(
                        pioneer_crud::CanonicalTurnEventPayload::TurnCompleted(notification),
                        now_timestamp_secs(),
                        None,
                    )
                    .await
                    .map(|()| true)
                    .unwrap_or_else(|error| {
                        warn!(
                            thread_id,
                            turn_id,
                            error = %format!("{error:#}"),
                            "failed to confirm idempotent completed Turn commit"
                        );
                        false
                    });
                if committed {
                    self.finalize_agent_execution_for_turn(&current_turn, "completed")
                        .await;
                }
                closing.finish(if committed {
                    Fact::Duplicate
                } else {
                    Fact::Unconfirmed
                });
                return committed;
            }
            if current_turn.status != TurnStatus::InProgress {
                closing.finish(Fact::Superseded);
                self.retire_execution_progress_state(turn_id.as_str()).await;
                return false;
            }
        }

        if let Some(recovery) = recovery.as_ref() {
            match self
                .recovery_coordinator
                .is_active_recovery_attempt(turn_id.as_str(), recovery)
                .await
            {
                Ok(true) => {}
                Ok(false) => return false,
                Err(error) => {
                    warn!(
                        thread_id,
                        turn_id,
                        recovery_job_id = %recovery.job_id,
                        recovery_attempt_id = %recovery.attempt_id,
                        error = %format!("{error:#}"),
                        "failed to verify recovery completion context"
                    );
                    return false;
                }
            }
        }

        if self
            .artifact_finalization_blocks_completion(thread_id.as_str(), turn_id.as_str())
            .await
        {
            closing.finish(Fact::Rejected);
            return false;
        }

        let finish_outcome = match self
            .thread_manager
            .turn_finish(
                thread_id.as_str(),
                turn_id.as_str(),
                TurnStatus::Completed,
                None,
            )
            .await
        {
            Ok(outcome) => outcome,
            Err(error) => {
                warn!(
                    thread_id,
                    turn_id,
                    error = %format!("{error:#}"),
                    "failed to mark turn as completed"
                );
                return false;
            }
        };

        let turn_completed = TurnCompletedNotification {
            workspace_id: finish_outcome.workspace_id.clone(),
            thread_id: finish_outcome.thread_id.clone(),
            turn: finish_outcome.turn.clone(),
        };

        let event_timestamp = now_timestamp_secs();
        let persisted = closing
            .correlation()
            .scope(self.materialize_native_agent_turn_event(
                pioneer_crud::CanonicalTurnEventPayload::TurnCompleted(turn_completed.clone()),
                event_timestamp,
                None,
            ))
            .await;
        let fact = if persisted.is_ok() {
            Fact::Confirmed
        } else {
            Fact::Unconfirmed
        };
        if let Err(error) = persisted {
            let rolled_back = self
                .rollback_terminal_turn_finish_if_event_not_appended(
                    finish_outcome.rollback_context,
                    &error,
                    thread_id.as_str(),
                    turn_id.as_str(),
                    "turn/completed",
                )
                .await;
            if rolled_back {
                self.report_legacy_turn_failure(
                    thread_id,
                    turn_id,
                    format!("failed to persist turn/completed: {error:#}"),
                )
                .await;
                return false;
            }
        }
        closing.finish(fact);
        if recover_title {
            self.recover_completed_turn_title(thread_id.clone(), &turn_completed.turn)
                .await;
        }
        self.finalize_agent_execution_for_turn(&turn_completed.turn, "completed")
            .await;

        if let Err(error) = self
            .close_latest_active_execution_window_for_terminal_turn(
                turn_id.as_str(),
                pioneer_protocol::ExecutionWindowStatus::Completed,
                None,
            )
            .await
        {
            warn!(
                thread_id,
                turn_id,
                error = %format!("{error:#}"),
                "failed to close execution window after turn completion"
            );
        }

        // Turn completion and Task aggregate reconciliation are separate durable
        // boundaries. Poll the latter from a fresh runtime task so its CRUD
        // projection does not inherit the complete native-event listener stack.
        // Abort-on-drop is safe here: an interrupted reconciliation remains
        // discoverable by the durable terminal-child reconciler.
        self.observe_cli_terminal_phase(&turn_id, "reconcile_task_result")
            .await;
        let task_reconciliation = {
            let executor = Arc::clone(&self.task_agent_executor);
            let reconciliation_thread_id = thread_id.clone();
            let reconciliation_turn_id = turn_id.clone();
            let correlation = closing.correlation();
            message_fresh_task(async move {
                correlation
                    .scope(executor.reconcile_child_turn_completed(
                        reconciliation_thread_id.as_str(),
                        reconciliation_turn_id.as_str(),
                        TaskChildReconciliationOrigin::Live,
                    ))
                    .await
            })
            .await
        };
        let task_reconciliation_succeeded = match task_reconciliation {
            Ok(Ok(reconciled)) => reconciled,
            Ok(Err(mut error)) => {
                if let Some(failure) = error.downcast_mut::<pioneer_tasks::TaskStartFailure>() {
                    failure.report_in_place();
                    warn!(
                        descriptor = ?failure.descriptor(),
                        "completed child task preparation is pending durable retry"
                    );
                } else {
                    warn!(
                        thread_id,
                        turn_id,
                        error = %format!("{error:#}"),
                        "completed child task reconciliation is pending durable retry"
                    );
                }
                false
            }
            Err(error) => {
                warn!(
                    thread_id,
                    turn_id,
                    error = %error,
                    "completed child task reconciliation task did not finish"
                );
                false
            }
        };

        // The child Turn is terminal, but its task aggregate may still need
        // the immutable provider/result input.  Keep both durable records
        // until the live/startup reconciler completes the task transition.
        if task_reconciliation_succeeded {
            self.observe_cli_terminal_phase(&turn_id, "delete_task_context")
                .await;
            if let Err(error) = self
                .crud_store
                .delete_turn_llm_context_for_turn(turn_id.as_str())
                .await
            {
                warn!(
                    thread_id,
                    turn_id,
                    error = %format!("{error:#}"),
                    "failed to delete turn_llm_context rows after turn completion"
                );
            }
            self.observe_cli_terminal_phase(&turn_id, "delete_runtime_snapshot")
                .await;
            self.delete_turn_runtime_snapshot_for_closed_turn(
                thread_id.as_str(),
                turn_id.as_str(),
                "completed",
            )
            .await;
        }
        self.observe_cli_terminal_phase(&turn_id, "clear_artifact_state")
            .await;
        self.clear_artifact_finalization_state(turn_id.as_str())
            .await;

        self.observe_cli_terminal_phase(&turn_id, "reconcile_terminal_recovery")
            .await;
        match self
            .recovery_coordinator
            .complete_active_recovery_for_turn(turn_id.as_str(), recovery.as_ref(), event_timestamp)
            .await
        {
            Ok(events) => {
                for event in events {
                    self.handle_recovery_event(event, event_timestamp).await;
                }
            }
            Err(error) => {
                warn!(
                    thread_id,
                    turn_id,
                    error = %format!("{error:#}"),
                    "failed to mark active recovery jobs succeeded"
                );
            }
        }

        // Recovery job settlement follows the first cleanup attempt. Retry the
        // existing cleanup boundary now, so an aborted receipt needs no timer.
        if task_reconciliation_succeeded {
            let cleanup_store = self.crud_store.with_maintenance_access();
            if let Err(_error) = cleanup_store
                .release_settled_shell_controls(turn_id.as_str())
                .await
            {
                warn!("failed to release settled shell controls");
            }
            if let Err(_error) = cleanup_store
                .cleanup_terminal_task_child_capsule(thread_id.as_str(), turn_id.as_str())
                .await
            {
                warn!("terminal child control cleanup remains pending");
            }
        }

        self.observe_cli_terminal_phase(&turn_id, "retire_terminal_actor")
            .await;
        if task_reconciliation_succeeded
            && self
                .thread_manager
                .unload_orphaned_thread_if_idle(thread_id.as_str())
                .await
        {
            if let Some(terminal_actor_generation) = terminal_actor_generation {
                self.agent_manager
                    .retire_thread_after_terminal_commit(
                        thread_id.as_str(),
                        turn_id.as_str(),
                        terminal_actor_generation,
                    )
                    .await;
            }
        }
        true
    }

    async fn finalize_agent_execution_for_turn(
        &self,
        turn: &pioneer_protocol::Turn,
        terminal_status: &str,
    ) {
        // The committed turn terminal boundary revokes computer-use authority
        // even if a cancelled provider/proxy future still retains tool handles.
        self.mcp_service
            .cancel_turn_mcp_invocations(turn.id.as_str());
        self.retire_execution_progress_state(turn.id.as_str()).await;
        // Admission completes the handoff, never the AgentExecution that
        // authored it. The Task owns the responding execution and resources.
        if turn.work_owner == pioneer_protocol::TurnWorkOwner::DetachedTask {
            return;
        }
        let database = self.crud_store.database_connection();
        let responding_execution_id =
            match pioneer_crud::load_agent_turn_response(&database, turn.id.as_str()).await {
                Ok(response) => response.map(|response| response.execution_id),
                Err(_error) => {
                    warn!(
                        turn_id = turn.id.as_str(),
                        failure_class = "agent_execution_response_lookup_failed",
                        "failed to resolve agent domain responding AgentExecution"
                    );
                    return;
                }
            };
        let authored_execution_id = turn.author.as_ref().and_then(|author| match &author.actor {
            pioneer_protocol::PersistedActorRef::AgentExecution(execution_id) => {
                Some(execution_id.as_str().to_owned())
            }
            pioneer_protocol::PersistedActorRef::Principal(_)
            | pioneer_protocol::PersistedActorRef::System => None,
        });
        let execution_id = responding_execution_id
            .or(authored_execution_id)
            .unwrap_or_else(|| {
                super::agent_action_tools::root_agent_execution_id_for_turn(turn.id.as_str())
            });
        match pioneer_crud::load_agent_execution(&database, execution_id.as_str()).await {
            Ok(Some(execution)) if execution.parent_task_id.is_some() => {
                // Task candidate/reviewer lifecycles own their terminal point;
                // a candidate Turn may still be waiting for review.
                return;
            }
            Ok(Some(_)) => {}
            Ok(None) => return,
            Err(_error) => {
                warn!(
                    execution_id = execution_id.as_str(),
                    failure_class = "agent_execution_terminal_inspection_failed",
                    "failed to inspect agent domain execution before terminal release"
                );
                return;
            }
        }
        if let Err(_error) = self
            .finalize_agent_execution_and_notify(execution_id.as_str(), terminal_status)
            .await
        {
            warn!(
                execution_id = execution_id.as_str(),
                terminal_status,
                failure_class = "agent_execution_terminal_release_failed",
                "failed to release agent domain execution resources after terminal Turn"
            );
        }
    }

    // Concurrent Stop requests share the first authenticated intent. A failed
    // duplicate must not retire it while another request can still commit.
    pub(super) async fn release_user_turn_cancel_intent(&self, key: &(String, String)) {
        let mut intents = self.user_turn_cancel_intents.lock().await;
        if let Some(intent) = intents.get_mut(key) {
            intent.pending_requests -= 1;
            if intent.pending_requests == 0 {
                intents.remove(key);
            }
        }
    }

    pub(super) async fn cancel_root_agent_work_graph_for_turn(
        &self,
        thread_id: &str,
        turn: &pioneer_protocol::Turn,
        reason: &str,
    ) -> anyhow::Result<bool> {
        self.cancel_root_agent_work_graph(thread_id, turn, reason, None)
            .await
    }

    /// Internal lifecycle prerequisite, with one deadline for graph fencing,
    /// admission and every native root/descendant cleanup. No public RPC.
    pub(super) async fn cancel_root_agent_work_graph_for_turn_and_wait(
        &self,
        thread_id: &str,
        turn: &pioneer_protocol::Turn,
        reason: &str,
        request_deadline: tokio::time::Instant,
    ) -> anyhow::Result<bool> {
        tokio::time::timeout_at(
            request_deadline,
            self.cancel_root_agent_work_graph(thread_id, turn, reason, Some(request_deadline)),
        )
        .await
        .map_err(|_| anyhow::anyhow!("native graph stop deadline expired; cleanup unconfirmed"))?
    }

    async fn cancel_root_agent_work_graph(
        &self,
        thread_id: &str,
        turn: &pioneer_protocol::Turn,
        reason: &str,
        completion_deadline: Option<tokio::time::Instant>,
    ) -> anyhow::Result<bool> {
        // A detached admission records provenance, not a responding execution.
        // Its Task owns cancellation through the ordinary Task lifecycle.
        if turn.work_owner == pioneer_protocol::TurnWorkOwner::DetachedTask {
            return Ok(false);
        }
        let database = self.crud_store.database_connection();
        let responding_execution_id =
            pioneer_crud::load_agent_turn_response(&database, turn.id.as_str())
                .await?
                .map(|response| response.execution_id);
        let authored_execution_id = turn.author.as_ref().and_then(|author| match &author.actor {
            pioneer_protocol::PersistedActorRef::AgentExecution(execution_id) => {
                Some(execution_id.as_str().to_owned())
            }
            pioneer_protocol::PersistedActorRef::Principal(_)
            | pioneer_protocol::PersistedActorRef::System => None,
        });
        let execution_id = responding_execution_id
            .or(authored_execution_id)
            .unwrap_or_else(|| {
                super::agent_action_tools::root_agent_execution_id_for_turn(turn.id.as_str())
            });
        let Some(execution) =
            pioneer_crud::load_agent_execution(&database, execution_id.as_str()).await?
        else {
            if let Some(deadline) = completion_deadline {
                self.stop_graph_turn_without_root(thread_id, turn, reason, deadline)
                    .await?;
            }
            return Ok(false);
        };
        if execution.id != execution.work_graph_root_execution_id
            || execution.parent_execution_id.is_some()
        {
            if let Some(deadline) = completion_deadline {
                self.stop_graph_turn_without_root(thread_id, turn, reason, deadline)
                    .await?;
            }
            return Ok(false);
        }

        // Fence every queued/running descendant before asking provider
        // runtimes to stop. Any concurrent action commit then observes the
        // terminal execution/resource state and fails closed.
        let actor_id = self
            .user_turn_cancel_intents
            .lock()
            .await
            .get(&(thread_id.to_owned(), turn.id.clone()))
            .and_then(|intent| intent.actor_id.clone());
        let targets = if completion_deadline.is_some() {
            self.crud_store
                .cancel_agent_work_graph_and_collect_owners(
                    execution.id.as_str(),
                    reason,
                    pioneer_crud::utc_now(),
                )
                .await?
        } else {
            self.crud_store
                .cancel_agent_work_graph_as(
                    execution.id.as_str(),
                    reason,
                    pioneer_crud::utc_now(),
                    actor_id
                        .as_deref()
                        .map(|actor| (actor, thread_id, turn.id.as_str())),
                )
                .await?
        };

        let mut cli_turns = std::collections::BTreeSet::new();
        let mut cli_owners = Vec::new();
        let mut cli_bindings = std::collections::HashSet::new();
        if completion_deadline.is_some() {
            let mut turns = targets
                .iter()
                .filter_map(|target| {
                    Some((
                        target.thread_id.clone()?,
                        target.turn_id.clone()?,
                        target.turn_pending,
                    ))
                })
                .collect::<Vec<_>>();
            turns.push((
                thread_id.to_owned(),
                turn.id.clone(),
                turn.status == pioneer_protocol::TurnStatus::InProgress,
            ));
            for (thread, turn_id, pending) in turns {
                if let Some(binding) = self
                    .crud_store
                    .get_cli_runtime_turn_binding(&turn_id)
                    .await?
                {
                    anyhow::ensure!(
                        binding.thread_id == thread
                            && binding.workspace_id == execution.workspace_id,
                        "CLI graph binding scope changed"
                    );
                    cli_turns.insert((thread, turn_id.clone()));
                    let key = crate::cli_runtime::manager::CLIAgentRuntimeSessionKey::new(
                        binding.workspace_id,
                        binding.runtime_id,
                        binding.continuation_thread_id,
                    )?;
                    cli_bindings.insert((key.clone(), turn_id.clone()));
                    let manager = self
                        .cli_runtime_manager
                        .as_ref()
                        .ok_or_else(|| anyhow::anyhow!("CLI graph owner inventory unavailable"))?;
                    let owners = manager
                        .stop_inventory(&execution.workspace_id)
                        .into_iter()
                        .filter(|owner| owner.instance().key() == &key && owner.owns_turn(&turn_id))
                        .collect::<Vec<_>>();
                    anyhow::ensure!(
                        !pending || !owners.is_empty(),
                        "pending CLI graph owner is unknown"
                    );
                    for owner in owners {
                        if !cli_owners.iter().any(
                            |known: &crate::cli_runtime::manager::CliSessionStopOwner| {
                                known.instance() == owner.instance()
                            },
                        ) {
                            cli_owners.push(owner);
                        }
                    }
                }
            }
        }
        let api_targets = targets
            .iter()
            .filter(|target| !target.has_cli_binding)
            .cloned()
            .collect::<Vec<_>>();
        let (native_owners, native_threads, captured_runs) = if completion_deadline.is_some() {
            let mut threads = targets
                .iter()
                .filter_map(|target| target.turn_id.as_ref().and(target.thread_id.clone()))
                .collect::<std::collections::BTreeSet<_>>();
            threads.insert(thread_id.to_owned());
            // Capture before Task/native cancellation, after the durable admission
            // fence. Snapshot also covers predecessor and retirement ownership;
            // historical terminal rows alone are never cleanup proof.
            let threads = threads.into_iter().collect::<Vec<_>>();
            let owners = self
                .agent_manager
                .capture_native_stop_owners(&threads)
                .await?;
            // Include proven historical runs omitted from cancellation selection.
            let captured_runs = owners
                .iter()
                .cloned()
                .collect::<std::collections::HashSet<_>>();
            let owners = select_native_graph_owners(
                &api_targets,
                owners,
                thread_id,
                turn.id.as_str(),
                matches!(turn.status, pioneer_protocol::TurnStatus::InProgress)
                    && !cli_turns.contains(&(thread_id.to_owned(), turn.id.clone())),
            )?;
            (owners, threads, captured_runs)
        } else {
            (Vec::new(), Vec::new(), std::collections::HashSet::new())
        };

        let mut task_ids = targets
            .iter()
            .filter_map(|target| target.parent_task_id.clone())
            .collect::<std::collections::BTreeSet<_>>();
        self.cancel_linked_children(thread_id, &turn.id).await?;
        // A Task becomes durably visible before its child AgentExecution is
        // admitted. Include Tasks created by this exact Turn so cancellation
        // also closes that legitimate pre-admission window instead of leaving
        // the scheduler to reinterpret the closed root scope as a start error.
        for task in self
            .crud_store
            .list_tasks_created_by_turn(
                execution.workspace_id.as_str(),
                thread_id,
                turn.id.as_str(),
            )
            .await?
        {
            if task.lifecycle_policy.as_ref().is_some_and(|policy| {
                policy.attachment == pioneer_protocol::TaskAttachmentMode::Attached
                    && policy.on_parent_cancel == pioneer_protocol::TaskParentTerminalAction::Cancel
            }) {
                task_ids.insert(task.id);
            }
        }
        for task_id in task_ids {
            if let Err(error) = self
                .task_runtime
                .service()
                .cancel_task(
                    pioneer_tasks::TaskMutationContext {
                        actor_id: actor_id.clone(),
                        ..Default::default()
                    },
                    pioneer_protocol::TaskCancelParams {
                        task_id: task_id.clone(),
                        reason: Some(reason.to_owned()),
                        scope: pioneer_protocol::TaskCancelScope::FullSubtree,
                    },
                )
                .await
            {
                if completion_deadline.is_some() {
                    return Err(error.context("descendant Task cleanup failed"));
                }
                warn!(
                    root_execution_id = execution.id,
                    task_id,
                    error = %format!("{error:#}"),
                    failure_class = "agent_graph_task_cancellation_cleanup_failed",
                    "durable Agent work-graph fence committed but Task cancellation cleanup failed"
                );
            }
        }

        if let Some(deadline) = completion_deadline {
            if let Some(manager) = &self.cli_runtime_manager {
                for owner in &cli_owners {
                    manager.stop_and_wait(owner, deadline).await?;
                }
            }
            // Every captured run is awaited; execution IDs cannot overwrite
            // multiple revisions, recovery runs or outstanding predecessors.
            for owner in &native_owners {
                self.mcp_service
                    .cancel_turn_mcp_invocations(owner.turn_id());
                self.await_native_graph_owner(owner, reason, deadline)
                    .await?;
            }
        }

        let mut selected_turns = native_owners
            .iter()
            .map(|owner| (owner.thread_id(), owner.turn_id()))
            .collect::<std::collections::BTreeSet<_>>();
        selected_turns.extend(
            cli_turns
                .iter()
                .map(|(thread, turn)| (thread.as_str(), turn.as_str())),
        );
        let mut direct_failure = None;
        for target in targets {
            if target.execution_id == execution.id {
                continue;
            }
            let (Some(thread_id), Some(turn_id)) =
                (target.thread_id.as_deref(), target.turn_id.as_deref())
            else {
                if completion_deadline.is_some() && target.turn_id.is_some() {
                    anyhow::bail!("descendant native runtime owner is unknown");
                }
                continue;
            };
            self.mcp_service.cancel_turn_mcp_invocations(turn_id);
            if completion_deadline.is_some() {
                if !selected_turns.contains(&(thread_id, turn_id)) {
                    // The snapshot's full native lifetime invariant proves no
                    // outstanding owner; do not mutate historical completed Turns.
                    continue;
                }
            } else {
                let stopped_cli = match self
                    .cancel_task_cli_runtime_turn(thread_id, turn_id, reason)
                    .await
                {
                    Ok(stopped) => stopped,
                    Err(error) if target.parent_task_id.is_none() => {
                        direct_failure.get_or_insert(error);
                        continue;
                    }
                    Err(_) => false, // genuine Tasks retain their own cleanup owner
                };
                if !stopped_cli {
                    if target.parent_task_id.is_none() {
                        if let Err(error) = self
                            .commit_turn_interrupted_with_recovery_disposition(
                                thread_id.to_owned(),
                                turn_id.to_owned(),
                                reason.to_owned(),
                                None,
                                true,
                            )
                            .await
                        {
                            // Preserve completion failure, but keep process control
                            // and siblings downstream of the committed graph fence.
                            direct_failure.get_or_insert_with(|| anyhow::Error::msg(error.clone()));
                            if !error.is_retryable() {
                                // A semantic refusal grants no control over a
                                // replacement owner/generation or conflicting result.
                                continue;
                            }
                        }
                    }
                    let _ = self
                        .agent_manager
                        .cancel_turn(thread_id, turn_id, reason)
                        .await;
                }
            }
            self.unregister_agent_action_binding(turn_id).await;
        }
        if let Some(error) = direct_failure {
            return Err(error);
        }

        if completion_deadline.is_some() {
            // Completion of captured tasks can unblock a previously accepted
            // recovery/continuation. Revalidate actor admission/publication at
            // the success boundary; do not cancel a replacement by old run ID.
            let remaining = self
                .agent_manager
                .capture_native_stop_owners(&native_threads)
                .await?;
            validate_native_graph_stop_snapshot(&captured_runs, &remaining)?;
            if let Some(manager) = &self.cli_runtime_manager {
                anyhow::ensure!(
                    !manager
                        .stop_inventory(&execution.workspace_id)
                        .iter()
                        // The same continuation can already run an unrelated Turn in
                        // another generation. Drain captured instances, and reject a new
                        // publication only if it actually owns a fenced Turn.
                        .any(|owner| owner.conflicts_with_stop(
                            &cli_owners,
                            cli_bindings.iter().map(|(key, turn)| (key, turn.as_str()))
                        )),
                    "CLI graph publication changed during stop; retry required"
                );
            }
        }
        Ok(true)
    }

    async fn stop_graph_turn_without_root(
        &self,
        thread: &str,
        turn: &pioneer_protocol::Turn,
        reason: &str,
        deadline: tokio::time::Instant,
    ) -> anyhow::Result<()> {
        if let Some(binding) = self
            .crud_store
            .get_cli_runtime_turn_binding(&turn.id)
            .await?
        {
            anyhow::ensure!(
                binding.thread_id == thread,
                "CLI fallback binding scope changed"
            );
            let manager = self
                .cli_runtime_manager
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("CLI stop inventory unavailable"))?;
            let key = crate::cli_runtime::manager::CLIAgentRuntimeSessionKey::new(
                binding.workspace_id.clone(),
                binding.runtime_id,
                binding.continuation_thread_id,
            )?;
            let owners = manager
                .stop_inventory(&binding.workspace_id)
                .into_iter()
                .filter(|owner| owner.instance().key() == &key && owner.owns_turn(&turn.id))
                .collect::<Vec<_>>();
            anyhow::ensure!(
                turn.status != pioneer_protocol::TurnStatus::InProgress || !owners.is_empty(),
                "pending CLI fallback owner unknown"
            );
            for owner in &owners {
                manager.stop_and_wait(owner, deadline).await?;
            }
            anyhow::ensure!(
                !manager
                    .stop_inventory(&binding.workspace_id)
                    .iter()
                    .any(|owner| owner.conflicts_with_stop(&owners, [(&key, turn.id.as_str())])),
                "CLI fallback publication changed during stop"
            );
            return Ok(());
        }
        tokio::time::timeout_at(deadline, async {
            let threads = [thread.to_owned()];
            // Inventory rejects accepted/unpublished starts and unresolved
            // recovery. Terminal DB state or a missing owner is never proof.
            let captured = self
                .agent_manager
                .capture_native_stop_owners(&threads)
                .await?
                .into_iter()
                .collect::<std::collections::HashSet<_>>();
            let exact = self
                .agent_manager
                .capture_turn_stop_owner(thread, &turn.id)
                .await?;
            anyhow::ensure!(
                captured.contains(&exact),
                "native fallback owner changed before stop"
            );
            // Its normal completion path drains its captured predecessors;
            // do that before examining the rest of the unordered inventory.
            if !exact.is_quiescent() {
                self.await_native_graph_owner(&exact, reason, deadline)
                    .await?;
            }
            for owner in &captured {
                if owner == &exact {
                    continue;
                }
                if owner.turn_id() != turn.id {
                    anyhow::ensure!(
                        owner.is_quiescent(),
                        "outstanding native fallback predecessor or replacement"
                    );
                    continue;
                }
                // A logical Turn can stay pending after its native run drained.
                // This new stop needs actual quiescence, not that run's failure.
                if !owner.is_quiescent() {
                    self.await_native_graph_owner(owner, reason, deadline)
                        .await?;
                }
            }
            let remaining = self
                .agent_manager
                .capture_native_stop_owners(&threads)
                .await?;
            validate_native_graph_stop_snapshot(&captured, &remaining)?;
            Ok::<(), anyhow::Error>(())
        })
        .await
        .map_err(|_| {
            anyhow::anyhow!("native fallback stop deadline expired; cleanup unconfirmed")
        })?
    }

    pub(super) async fn await_native_graph_owner(
        &self,
        owner: &pioneer_agent::NativeTurnStopOwner,
        reason: &str,
        deadline: tokio::time::Instant,
    ) -> anyhow::Result<()> {
        self.agent_manager
            .cancel_captured_turn_and_wait(owner, reason, deadline)
            .await
            .map_err(|error| anyhow::anyhow!("descendant native cleanup failed: {error}"))
    }

    /// Native provider success with a final response is acknowledged only after
    /// the prepared final AgentMessage and Completed Turn commit in one
    /// authoritative transaction. A success with no final AgentMessage has only
    /// one terminal event to commit and therefore uses `complete_turn` as its
    /// atomic terminal-only boundary.
    pub(super) async fn complete_native_turn(
        &self,
        thread_id: String,
        turn_id: String,
        recovery: Option<pioneer_protocol::RecoveryAttemptContext>,
    ) -> bool {
        let artifact = self.artifact_finalization_ref(&turn_id).await;
        let mut closing = Closing::start_linked(
            Phase::NativeFinalization,
            &Closing::capture(),
            artifact.as_slice(),
        );
        if let Some(recovery) = recovery.as_ref() {
            match self
                .recovery_coordinator
                .is_active_recovery_attempt(turn_id.as_str(), recovery)
                .await
            {
                Ok(true) => {}
                Ok(false) => return false,
                Err(error) => {
                    warn!(
                        thread_id,
                        turn_id,
                        recovery_job_id = %recovery.job_id,
                        recovery_attempt_id = %recovery.attempt_id,
                        error = %format!("{error:#}"),
                        "failed to verify native finalization recovery context"
                    );
                    return false;
                }
            }
        }

        // TurnCompleted is shared by native API providers, CLI runtimes and
        // older native workers. A finalization intent means provider output and
        // terminal state must commit together. Without an intent there is no
        // final item to bind, so the single durable TurnCompleted event is the
        // complete atomic outcome.
        match self
            .crud_store
            .has_turn_finalization_intent(turn_id.as_str())
            .await
        {
            Ok(true) => {}
            Ok(false) => {
                closing.finish(Fact::Returned);
                return closing
                    .correlation()
                    .scope(self.complete_turn(thread_id, turn_id, recovery))
                    .await;
            }
            Err(error) => {
                warn!(
                    thread_id,
                    turn_id,
                    error = %format!("{error:#}"),
                    "failed to resolve native Turn finalization protocol"
                );
                return false;
            }
        }

        let committed = match closing
            .correlation()
            .scope(
                self.crud_store
                    .commit_prepared_turn_finalization(turn_id.as_str(), now_timestamp_secs()),
            )
            .await
        {
            Ok(TurnFinalizationCommitOutcome::Committed(committed)) => committed,
            Ok(TurnFinalizationCommitOutcome::TerminalAttemptsRemaining) => {
                closing.finish(Fact::Pending);
                return false;
            }
            Ok(TurnFinalizationCommitOutcome::DeferredByPredecessor) => {
                closing.finish(Fact::Pending);
                debug!(
                    thread_id,
                    turn_id, "native Turn finalization is waiting for an earlier projection"
                );
                return false;
            }
            Ok(TurnFinalizationCommitOutcome::SupersededByTerminalStatus(status)) => {
                closing.finish(Fact::Superseded);
                debug!(
                    thread_id,
                    turn_id,
                    ?status,
                    "native Turn finalization was superseded by authoritative terminal state"
                );
                return false;
            }
            Err(error) => {
                warn!(
                    thread_id,
                    turn_id,
                    error = %format!("{error:#}"),
                    "failed to atomically commit native Turn finalization"
                );
                return false;
            }
        };
        if committed.turn_completed.thread_id != thread_id {
            error!(
                requested_thread_id = thread_id,
                committed_thread_id = committed.turn_completed.thread_id,
                turn_id,
                "native finalization committed for a different thread"
            );
            return false;
        }
        closing.finish(if committed.already_committed {
            Fact::Duplicate
        } else {
            Fact::Confirmed
        });
        if !committed.already_committed {
            self.recover_completed_turn_title(thread_id.clone(), &committed.turn_completed.turn)
                .await;
        }
        self.record_final_assistant_text_for_item(&committed.final_item)
            .await;
        self.kick_native_turn_event_deliveries();

        // Reuse terminal cleanup/recovery/task reconciliation. Its canonical
        // TurnCompleted write is now an exact idempotent replay of the already
        // committed terminal half of the finalization transaction.
        closing
            .correlation()
            .scope(self.complete_turn_with_title_recovery(thread_id, turn_id, recovery, false))
            .await
    }

    // CLI launch has many terminal error branches. Keep their large recovery
    // futures on the heap even when the successful path never polls them.
    pub(super) fn mark_turn_blocked(
        &self,
        thread_id: String,
        turn_id: String,
        reason: String,
    ) -> MessageFuture<'_, bool> {
        message_future(self.mark_turn_blocked_with_transition(thread_id, turn_id, reason, None))
    }

    pub(super) async fn mark_turn_blocked_with_transition(
        &self,
        thread_id: String,
        turn_id: String,
        reason: String,
        transition: Option<Arc<tokio::sync::OwnedMutexGuard<()>>>,
    ) -> bool {
        self.mark_turn_blocked_with_task_start_failure(thread_id, turn_id, reason, transition, None)
            .await
    }

    pub(super) async fn mark_task_turn_blocked_on_start_failure(
        &self,
        thread_id: String,
        turn_id: String,
        descriptor: &pioneer_tasks::TaskStartFailureDescriptor,
    ) -> bool {
        self.mark_turn_blocked_with_task_start_failure(
            thread_id,
            turn_id,
            "task_cli_preparation_failed".to_owned(),
            None,
            Some(descriptor),
        )
        .await
    }

    async fn mark_turn_blocked_with_task_start_failure(
        &self,
        thread_id: String,
        turn_id: String,
        reason: String,
        transition: Option<Arc<tokio::sync::OwnedMutexGuard<()>>>,
        start_failure: Option<&pioneer_tasks::TaskStartFailureDescriptor>,
    ) -> bool {
        // An if-let scrutinee keeps its temporary MutexGuard throughout the
        // branch. The Interrupted commit reads this same map to persist the
        // authenticated actor, so release the guard before any terminal work.
        let user_cancellation_reason = {
            let intents = self.user_turn_cancel_intents.lock().await;
            intents.get(&(thread_id.clone(), turn_id.clone())).cloned()
        };
        if let Some(user_cancellation_reason) = user_cancellation_reason {
            // Cancellation wins over Blocked, but still cannot bypass a CLI
            // transition already performing terminal effects or admission.
            let _acquired = if transition.is_none() {
                match self
                    .crud_store
                    .get_cli_runtime_turn_binding_control(&turn_id)
                    .await
                {
                    Ok(Some(binding)) => {
                        let expected = self
                            .crud_store
                            .cli_runtime_turn_terminal_control_guard(&binding)
                            .await
                            .ok()
                            .flatten();
                        let Some(acquired) = self
                            .try_cli_runtime_turn_transition(&binding)
                            .await
                            .ok()
                            .flatten()
                        else {
                            return false;
                        };
                        if expected.is_none()
                            || self
                                .crud_store
                                .cli_runtime_turn_terminal_control_guard(&binding)
                                .await
                                .ok()
                                .flatten()
                                != expected
                        {
                            return false;
                        }
                        Some(acquired)
                    }
                    Ok(None) => None,
                    Err(_) => return false,
                }
            } else {
                None
            };
            return self
                .mark_turn_interrupted_with_recovery_disposition(
                    thread_id,
                    turn_id,
                    user_cancellation_reason.reason,
                    None,
                    true,
                )
                .await;
        }
        self.mark_turn_blocked_with_resume_metadata_guarded(
            thread_id,
            turn_id,
            reason,
            None,
            None,
            None,
            transition,
            start_failure,
        )
        .await
    }

    async fn build_recovery_blocked_resume_metadata(
        &self,
        turn_id: &str,
        recovery_job_id: &str,
        reason: &str,
    ) -> Result<pioneer_protocol::TurnBlockedResumeMetadata> {
        let latest_checkpoint_id = self
            .crud_store
            .latest_turn_execution_checkpoint_for_turn(turn_id)
            .await?
            .map(|checkpoint| checkpoint.id);
        let recovery_job = self.crud_store.get_recovery_job(recovery_job_id).await?;
        let has_runtime_snapshot = self
            .crud_store
            .get_turn_runtime_snapshot(turn_id)
            .await?
            .is_some();
        let can_resume_same_turn = recovery_job
            .as_ref()
            .is_some_and(|job| !job.item_type.is_tool_item() || has_runtime_snapshot);

        let normalized = reason.to_ascii_lowercase();
        let reason_class = if normalized.contains("auth")
            || normalized.contains("permission")
            || normalized.contains("credential")
            || normalized.contains("api key")
        {
            "auth_or_config"
        } else if normalized.contains("model") {
            "model_unavailable"
        } else if normalized.contains("capability") || normalized.contains("unsupported") {
            "unsupported_capability"
        } else {
            "recovery_blocked"
        };

        let mut resume_requirements = Vec::new();
        match reason_class {
            "auth_or_config" => {
                resume_requirements.push(
                    "Fix provider authentication/configuration for the selected model/provider."
                        .to_owned(),
                );
            }
            "model_unavailable" => {
                resume_requirements.push(
                    "Configure an available model or an explicit fallback policy.".to_owned(),
                );
            }
            "unsupported_capability" => {
                resume_requirements.push(
                    "Disable the unsupported capability or configure a provider/model that supports it."
                        .to_owned(),
                );
            }
            _ => {
                resume_requirements.push(
                    "Resolve the blocked recovery condition reported in the reason.".to_owned(),
                );
            }
        }
        resume_requirements
            .push("Resume the same turn after the requirement is satisfied.".to_owned());
        if !can_resume_same_turn {
            if recovery_job
                .as_ref()
                .is_some_and(|job| job.item_type.is_tool_item())
            {
                resume_requirements.push(
                    "This blocked tool recovery has no durable turn runtime snapshot; operator recovery is required."
                        .to_owned(),
                );
            } else {
                resume_requirements.push(
                    "This blocked recovery cannot be resumed automatically; operator recovery is required."
                        .to_owned(),
                );
            }
        }

        Ok(pioneer_protocol::TurnBlockedResumeMetadata {
            reason_class: reason_class.to_owned(),
            human_message: reason.to_owned(),
            resume_requirements,
            resume_command: format!("turn.resume:{turn_id}"),
            blocked_recovery_job_id: Some(recovery_job_id.to_owned()),
            latest_checkpoint_id,
            can_resume_same_turn,
        })
    }

    pub(super) async fn mark_turn_blocked_with_recovery(
        &self,
        thread_id: String,
        turn_id: String,
        reason: String,
        recovery: Option<pioneer_protocol::RecoveryAttemptContext>,
        cli_blocked_guard: Option<pioneer_protocol::CliRuntimeBlockedTurnGuard>,
        turn_transition: Option<Arc<tokio::sync::OwnedMutexGuard<()>>>,
    ) -> bool {
        self.mark_turn_blocked_with_resume_metadata_guarded(
            thread_id,
            turn_id,
            reason,
            recovery,
            None,
            cli_blocked_guard,
            turn_transition,
            None,
        )
        .await
    }

    async fn mark_turn_blocked_with_resume_metadata_guarded(
        &self,
        thread_id: String,
        turn_id: String,
        reason: String,
        recovery: Option<pioneer_protocol::RecoveryAttemptContext>,
        resume: Option<pioneer_protocol::TurnBlockedResumeMetadata>,
        cli_blocked_guard: Option<pioneer_protocol::CliRuntimeBlockedTurnGuard>,
        turn_transition: Option<Arc<tokio::sync::OwnedMutexGuard<()>>>,
        start_failure: Option<&pioneer_tasks::TaskStartFailureDescriptor>,
    ) -> bool {
        let turn_transition = if turn_transition.is_some() {
            turn_transition
        } else {
            match self
                .crud_store
                .get_cli_runtime_turn_binding_control(&turn_id)
                .await
            {
                Ok(Some(binding)) => {
                    let expected = match self
                        .crud_store
                        .cli_runtime_turn_terminal_control_guard(&binding)
                        .await
                    {
                        Ok(Some(expected)) => expected,
                        _ => return false,
                    };
                    let transition = match self.try_cli_runtime_turn_transition(&binding).await {
                        Ok(Some(transition)) => transition,
                        _ => return false,
                    };
                    if self
                        .crud_store
                        .cli_runtime_turn_terminal_control_guard(&binding)
                        .await
                        .ok()
                        .flatten()
                        .as_ref()
                        != Some(&expected)
                    {
                        return false;
                    }
                    Some(transition)
                }
                Ok(None) => None,
                Err(_) => return false,
            }
        };
        let terminal_actor_generation = self
            .agent_manager
            .turn_owner_generation(thread_id.as_str(), turn_id.as_str())
            .await;
        let turn_loaded_in_memory = if let Some((_workspace_id, current_turn)) = self
            .thread_manager
            .turn_get(thread_id.as_str(), turn_id.as_str())
            .await
        {
            if current_turn.status == TurnStatus::Blocked {
                let block_reason = current_turn
                    .error
                    .as_deref()
                    .unwrap_or_else(|| reason.as_str());
                let notification = TurnBlockedNotification {
                    workspace_id: _workspace_id,
                    thread_id: thread_id.clone(),
                    turn: current_turn.clone(),
                    resume: resume.clone(),
                };
                if let Err(error) = self
                    .materialize_native_agent_turn_event_with_cli_blocked_guard(
                        pioneer_crud::CanonicalTurnEventPayload::TurnBlocked(notification),
                        now_timestamp_secs(),
                        None,
                        cli_blocked_guard.clone(),
                    )
                    .await
                {
                    warn!(
                        thread_id,
                        turn_id,
                        error = %format!("{error:#}"),
                        "failed to confirm idempotent blocked Turn commit"
                    );
                    return false;
                }
                if !self
                    .ensure_blocked_turn_terminal_cleanup(
                        thread_id.as_str(),
                        turn_id.as_str(),
                        Some(block_reason),
                        turn_transition.as_ref(),
                    )
                    .await
                {
                    return false;
                }
                if let Err(error) = self
                    .recovery_coordinator
                    .block_active_recoveries_for_turn(
                        turn_id.as_str(),
                        recovery.as_ref(),
                        block_reason,
                        now_timestamp_secs(),
                    )
                    .await
                {
                    warn!(
                        thread_id,
                        turn_id,
                        error = %format!("{error:#}"),
                        "failed to mark active recovery jobs blocked for already blocked turn"
                    );
                }
                return true;
            }
            if current_turn.status != TurnStatus::InProgress {
                self.retire_execution_progress_state(turn_id.as_str()).await;
                return false;
            }
            true
        } else {
            false
        };

        if let Some(recovery) = recovery.as_ref() {
            match self
                .recovery_coordinator
                .is_active_recovery_attempt(turn_id.as_str(), recovery)
                .await
            {
                Ok(true) => {}
                Ok(false) => return false,
                Err(error) => {
                    warn!(
                        thread_id,
                        turn_id,
                        recovery_job_id = %recovery.job_id,
                        recovery_attempt_id = %recovery.attempt_id,
                        error = %format!("{error:#}"),
                        "failed to verify recovery block context"
                    );
                    return false;
                }
            }
        }

        if !turn_loaded_in_memory {
            return self
                .mark_unloaded_turn_blocked_with_resume_metadata(
                    thread_id,
                    turn_id,
                    reason,
                    recovery.as_ref(),
                    resume,
                    cli_blocked_guard,
                    turn_transition,
                    start_failure,
                )
                .await;
        }

        let finish_outcome = match self
            .thread_manager
            .turn_finish(
                thread_id.as_str(),
                turn_id.as_str(),
                TurnStatus::Blocked,
                Some(reason.clone()),
            )
            .await
        {
            Ok(outcome) => outcome,
            Err(error) => {
                warn!(
                    thread_id,
                    turn_id,
                    error = %format!("{error:#}"),
                    "failed to mark turn as blocked"
                );
                return false;
            }
        };

        let turn_blocked = TurnBlockedNotification {
            workspace_id: finish_outcome.workspace_id.clone(),
            thread_id: finish_outcome.thread_id.clone(),
            turn: finish_outcome.turn.clone(),
            resume,
        };

        let event_timestamp = now_timestamp_secs();
        let materialize_blocked_result = {
            let processor = self.clone();
            let turn_blocked = turn_blocked.clone();
            let cli_blocked_guard = cli_blocked_guard.clone();
            message_fresh_task(async move {
                processor
                    .materialize_native_agent_turn_event_with_cli_blocked_guard(
                        pioneer_crud::CanonicalTurnEventPayload::TurnBlocked(turn_blocked),
                        event_timestamp,
                        None,
                        cli_blocked_guard.clone(),
                    )
                    .await
            })
            .await
        };
        let materialize_blocked_result = match materialize_blocked_result {
            Ok(result) => result,
            Err(error) => Err(anyhow::anyhow!(
                "turn/blocked materialization task failed: {error}"
            )),
        };
        if let Err(error) = materialize_blocked_result {
            let rolled_back = self
                .rollback_terminal_turn_finish_if_event_not_appended(
                    finish_outcome.rollback_context,
                    &error,
                    thread_id.as_str(),
                    turn_id.as_str(),
                    "turn/blocked",
                )
                .await;
            if rolled_back {
                warn!(
                    thread_id,
                    turn_id,
                    error = %format!("{error:#}"),
                    "failed to persist turn/blocked event"
                );
                return false;
            }
        }

        if !self
            .ensure_blocked_turn_terminal_cleanup(
                thread_id.as_str(),
                turn_id.as_str(),
                turn_blocked.turn.error.as_deref(),
                turn_transition.as_ref(),
            )
            .await
        {
            return false;
        }

        // Like Completed reconciliation, this durable Task transition needs a
        // fresh poll stack below CLI preparation and terminal Turn cleanup.
        // Await the owned task; cancellation leaves durable reconciliation pending.
        let task_reconciliation = {
            let executor = Arc::clone(&self.task_agent_executor);
            let reconciliation_thread_id = thread_id.clone();
            let reconciliation_turn_id = turn_id.clone();
            let reason = turn_blocked
                .turn
                .error
                .clone()
                .unwrap_or_else(|| "turn blocked".to_owned());
            let start_failure = start_failure.cloned();
            message_fresh_task(async move {
                executor
                    .reconcile_child_turn_blocked_with_start_failure(
                        reconciliation_thread_id.as_str(),
                        reconciliation_turn_id.as_str(),
                        reason.as_str(),
                        TaskChildReconciliationOrigin::Live,
                        start_failure.as_ref(),
                    )
                    .await
            })
            .await
            .context("blocked child task reconciliation task did not finish")
            .and_then(|result| result)
        };
        let task_reconciliation_succeeded = match task_reconciliation {
            Ok(reconciled) => reconciled,
            Err(error) => {
                warn!(
                    thread_id,
                    turn_id,
                    error = %format!("{error:#}"),
                    "blocked child task reconciliation is pending durable retry"
                );
                false
            }
        };

        if let Err(error) = self
            .recovery_coordinator
            .block_active_recoveries_for_turn(
                turn_id.as_str(),
                recovery.as_ref(),
                turn_blocked.turn.error.as_deref().unwrap_or("turn blocked"),
                event_timestamp,
            )
            .await
        {
            warn!(
                thread_id,
                turn_id,
                error = %format!("{error:#}"),
                "failed to mark active recovery jobs blocked"
            );
        }

        if task_reconciliation_succeeded
            && self
                .thread_manager
                .unload_orphaned_thread_if_idle(thread_id.as_str())
                .await
        {
            if let Some(terminal_actor_generation) = terminal_actor_generation {
                self.agent_manager
                    .retire_thread_after_terminal_commit(
                        thread_id.as_str(),
                        turn_id.as_str(),
                        terminal_actor_generation,
                    )
                    .await;
            }
        }

        true
    }

    async fn mark_unloaded_turn_blocked_with_resume_metadata(
        &self,
        thread_id: String,
        turn_id: String,
        reason: String,
        recovery: Option<&pioneer_protocol::RecoveryAttemptContext>,
        resume: Option<pioneer_protocol::TurnBlockedResumeMetadata>,
        cli_blocked_guard: Option<pioneer_protocol::CliRuntimeBlockedTurnGuard>,
        turn_transition: Option<Arc<tokio::sync::OwnedMutexGuard<()>>>,
        start_failure: Option<&pioneer_tasks::TaskStartFailureDescriptor>,
    ) -> bool {
        let (workspace_id, current_turn) = match self
            .crud_store
            .get_turn(thread_id.as_str(), turn_id.as_str())
            .await
        {
            Ok(Some(turn_state)) => turn_state,
            Ok(None) => {
                warn!(
                    thread_id,
                    turn_id, "turn missing before marking unloaded turn as blocked"
                );
                return false;
            }
            Err(error) => {
                warn!(
                    thread_id,
                    turn_id,
                    error = %format!("{error:#}"),
                    "failed to load unloaded turn before marking it as blocked"
                );
                return false;
            }
        };

        if cli_blocked_guard.is_some() && current_turn.status != TurnStatus::InProgress {
            return false;
        }
        if current_turn.status == TurnStatus::Blocked {
            let block_reason = current_turn
                .error
                .as_deref()
                .unwrap_or_else(|| reason.as_str());
            if !self
                .ensure_blocked_turn_terminal_cleanup(
                    thread_id.as_str(),
                    turn_id.as_str(),
                    Some(block_reason),
                    turn_transition.as_ref(),
                )
                .await
            {
                return false;
            }
            if let Err(error) = self
                .recovery_coordinator
                .block_active_recoveries_for_turn(
                    turn_id.as_str(),
                    recovery,
                    block_reason,
                    now_timestamp_secs(),
                )
                .await
            {
                warn!(
                    thread_id,
                    turn_id,
                    error = %format!("{error:#}"),
                    "failed to mark active recovery jobs blocked for already blocked unloaded turn"
                );
            }
            return true;
        }
        if current_turn.status != TurnStatus::InProgress {
            self.retire_execution_progress_state(turn_id.as_str()).await;
            return false;
        }

        let turn_blocked = TurnBlockedNotification {
            workspace_id: workspace_id.clone(),
            thread_id: thread_id.clone(),
            turn: Turn {
                status: TurnStatus::Blocked,
                error: Some(reason.clone()),
                ..current_turn
            },
            resume,
        };
        let event_timestamp = now_timestamp_secs();
        let materialize_blocked_result = {
            let processor = self.clone();
            let turn_blocked = turn_blocked.clone();
            message_fresh_task(async move {
                processor
                    .materialize_native_agent_turn_event_with_cli_blocked_guard(
                        pioneer_crud::CanonicalTurnEventPayload::TurnBlocked(turn_blocked),
                        event_timestamp,
                        None,
                        cli_blocked_guard,
                    )
                    .await
            })
            .await
        };
        let materialize_blocked_result = match materialize_blocked_result {
            Ok(result) => result,
            Err(error) => Err(anyhow::anyhow!(
                "unloaded turn/blocked materialization task failed: {error}"
            )),
        };
        if let Err(error) = materialize_blocked_result {
            if pioneer_crud::turn_event_was_appended_before_error(&error) {
                warn!(
                    thread_id,
                    turn_id,
                    error = %format!("{error:#}"),
                    "unloaded turn/blocked event was appended but projection failed; continuing terminal cleanup"
                );
            } else {
                warn!(
                    thread_id,
                    turn_id,
                    error = %format!("{error:#}"),
                    "failed to persist unloaded turn/blocked event"
                );
                return false;
            }
        }

        if !self
            .ensure_blocked_turn_terminal_cleanup(
                thread_id.as_str(),
                turn_id.as_str(),
                turn_blocked.turn.error.as_deref(),
                turn_transition.as_ref(),
            )
            .await
        {
            return false;
        }

        // Like Completed reconciliation, this durable Task transition needs a
        // fresh poll stack below CLI preparation and terminal Turn cleanup.
        // Await the owned task; cancellation leaves durable reconciliation pending.
        let task_reconciliation = {
            let executor = Arc::clone(&self.task_agent_executor);
            let reconciliation_thread_id = thread_id.clone();
            let reconciliation_turn_id = turn_id.clone();
            let reason = turn_blocked
                .turn
                .error
                .clone()
                .unwrap_or_else(|| "turn blocked".to_owned());
            let start_failure = start_failure.cloned();
            message_fresh_task(async move {
                executor
                    .reconcile_child_turn_blocked_with_start_failure(
                        reconciliation_thread_id.as_str(),
                        reconciliation_turn_id.as_str(),
                        reason.as_str(),
                        TaskChildReconciliationOrigin::Live,
                        start_failure.as_ref(),
                    )
                    .await
            })
            .await
            .context("blocked child task reconciliation task did not finish")
            .and_then(|result| result)
        };
        let task_reconciliation_succeeded = match task_reconciliation {
            Ok(reconciled) => reconciled,
            Err(error) => {
                warn!(
                    thread_id,
                    turn_id,
                    error = %format!("{error:#}"),
                    "blocked child task reconciliation is pending durable retry for unloaded turn"
                );
                false
            }
        };

        if let Err(error) = self
            .recovery_coordinator
            .block_active_recoveries_for_turn(
                turn_id.as_str(),
                recovery,
                turn_blocked.turn.error.as_deref().unwrap_or("turn blocked"),
                event_timestamp,
            )
            .await
        {
            warn!(
                thread_id,
                turn_id,
                error = %format!("{error:#}"),
                "failed to mark active recovery jobs blocked for unloaded turn"
            );
        }

        if !task_reconciliation_succeeded {
            // Keep the child runtime reachable for the live/startup task
            // reconciler; the blocked Turn itself remains resumable.
            return false;
        }

        // The canonical blocked event already owns retry through LIVE.
        if !self.foreground_starts.pending(&thread_id, &turn_id) {
            self.send_notification_to_thread_subscribers(
                thread_id.as_str(),
                events::TURN_BLOCKED,
                &turn_blocked,
            )
            .await;
        }
        self.notify_semantic_timeline_turn_state_changed(
            turn_blocked.workspace_id.as_str(),
            turn_blocked.thread_id.as_str(),
            turn_blocked.turn.id.as_str(),
        )
        .await;
        true
    }

    async fn ensure_blocked_turn_terminal_cleanup(
        &self,
        thread_id: &str,
        turn_id: &str,
        reason: Option<&str>,
        transition: Option<&Arc<tokio::sync::OwnedMutexGuard<()>>>,
    ) -> bool {
        match self
            .crud_store
            .get_cli_runtime_turn_binding_control(turn_id)
            .await
        {
            Ok(Some(binding)) => {
                if binding.thread_id != thread_id
                    || !self
                        .cleanup_cli_runtime_terminal_turn_status_with_transition(
                            &binding,
                            TurnStatus::Blocked,
                            reason.unwrap_or("CLI Blocked cleanup"),
                            transition,
                        )
                        .await
                {
                    return false;
                }
            }
            Ok(None) => {}
            Err(_) => return false,
        }
        self.retire_execution_progress_state(turn_id).await;
        if let Err(error) = self
            .close_latest_active_execution_window_for_terminal_turn(
                turn_id,
                pioneer_protocol::ExecutionWindowStatus::Blocked,
                reason,
            )
            .await
        {
            warn!(
                thread_id,
                turn_id,
                error = %format!("{error:#}"),
                "failed to close execution window after turn block"
            );
        }

        // A blocked recovery is resumable by contract.  Provider rounds and
        // tool results are the resume capsule; deleting them here makes the
        // advertised `turn.resume:<id>` path reconstruct an empty transcript.
        // Terminal completion/failure cleanup still removes the context, while
        // blocked data is reclaimed only by an explicit abandon/retention path.
        self.clear_artifact_finalization_state(turn_id).await;
        true
    }

    pub(super) async fn report_legacy_turn_failure(
        &self,
        thread_id: String,
        turn_id: String,
        error_message: String,
    ) {
        if !self
            .report_turn_failure(
                thread_id.clone(),
                turn_id.clone(),
                classify_legacy_turn_failure(error_message.as_str()),
                error_message.clone(),
            )
            .await
        {
            warn!(
                thread_id,
                turn_id,
                error = %error_message,
                "recoverable turn failure could not be reported"
            );
        }
    }

    pub(super) async fn mark_turn_failed_terminal(
        &self,
        thread_id: String,
        turn_id: String,
        error_message: String,
    ) -> bool {
        self.mark_turn_failed_with_recovery(thread_id, turn_id, error_message, None)
            .await
    }

    async fn observe_accepted_native_cancellation(
        &self,
        thread_id: &str,
        turn_id: &str,
        generation: Option<u64>,
    ) {
        self.retire_execution_progress_state(turn_id).await;
        if let Some(generation) = generation
            && let Ok(Some(receipt)) = self
                .crud_store
                .native_cancellation_receipt_owned(turn_id, self.turn_execution_owner_id.as_ref())
                .await
            && receipt.thread_id == thread_id
        {
            let _ = self
                .agent_manager
                .observe_durable_cancellation(receipt, generation)
                .await;
        }
    }

    pub(super) async fn projected_terminal_cancel_outcome(
        &self,
        thread_id: &str,
        turn_id: &str,
        expected_owner: Option<&pioneer_crud::TurnExecutionRecord>,
    ) -> Result<Option<(String, pioneer_protocol::Turn)>> {
        let owner = self.crud_store.get_turn_execution(turn_id).await?;
        anyhow::ensure!(
            owner
                .as_ref()
                .map(|owner| (&owner.owner_id, owner.owner_generation))
                == expected_owner.map(|owner| (&owner.owner_id, owner.owner_generation)),
            pioneer_crud::UnactivatedTurnPhaseChanged
        );
        let Some((workspace, turn)) = self.crud_store.get_turn(thread_id, turn_id).await? else {
            return Ok(None);
        };
        if matches!(
            turn.status,
            TurnStatus::InProgress | TurnStatus::Interrupted
        ) || !self
            .synchronize_projected_native_terminal_turn(&workspace, thread_id, turn_id)
            .await?
        {
            return Ok(None);
        }
        let current_owner = self.crud_store.get_turn_execution(turn_id).await?;
        anyhow::ensure!(
            current_owner
                .as_ref()
                .map(|owner| (&owner.owner_id, owner.owner_generation))
                == expected_owner.map(|owner| (&owner.owner_id, owner.owner_generation)),
            pioneer_crud::UnactivatedTurnPhaseChanged
        );
        Ok(Some((workspace, turn)))
    }

    pub(super) async fn mark_turn_interrupted(
        &self,
        thread_id: String,
        turn_id: String,
        reason: String,
    ) -> bool {
        self.mark_turn_interrupted_with_recovery_disposition(thread_id, turn_id, reason, None, true)
            .await
    }

    pub(super) async fn mark_turn_interrupted_with_recovery(
        &self,
        thread_id: String,
        turn_id: String,
        reason: String,
        recovery: Option<pioneer_protocol::RecoveryAttemptContext>,
    ) -> bool {
        let user_cancellation_reason = self
            .user_turn_cancel_intents
            .lock()
            .await
            .get(&(thread_id.clone(), turn_id.clone()))
            .cloned();
        if let Some(user_cancellation_reason) = user_cancellation_reason {
            return self
                .mark_turn_interrupted_with_recovery_disposition(
                    thread_id,
                    turn_id,
                    user_cancellation_reason.reason,
                    recovery,
                    true,
                )
                .await;
        }
        self.mark_turn_interrupted_with_recovery_disposition(
            thread_id, turn_id, reason, recovery, false,
        )
        .await
    }

    async fn mark_turn_interrupted_with_recovery_disposition(
        &self,
        thread_id: String,
        turn_id: String,
        reason: String,
        recovery: Option<pioneer_protocol::RecoveryAttemptContext>,
        user_cancellation: bool,
    ) -> bool {
        match self
            .commit_turn_interrupted_with_recovery_disposition(
                thread_id,
                turn_id,
                reason,
                recovery,
                user_cancellation,
            )
            .await
        {
            Ok(()) => true,
            Err(rejection) => {
                if rejection.is_retryable() {
                    warn!(
                        commit_error_code = rejection.code(),
                        event_kind = "turn_interrupted",
                        "native controller cancellation remains pending after transient rejection"
                    );
                } else {
                    error!(
                        attempt = 1_u32,
                        commit_error_code = rejection.code(),
                        event_kind = "turn_interrupted",
                        "native controller cancellation was permanently rejected"
                    );
                }
                false
            }
        }
    }

    pub(super) async fn commit_turn_interrupted_with_recovery_disposition(
        &self,
        thread_id: String,
        turn_id: String,
        reason: String,
        recovery: Option<pioneer_protocol::RecoveryAttemptContext>,
        user_cancellation: bool,
    ) -> Result<(), DurableCommitRejection> {
        let terminal_actor_generation = self
            .agent_manager
            .turn_owner_generation(thread_id.as_str(), turn_id.as_str())
            .await;
        let accepted = self
            .crud_store
            .native_cancellation_accepted_notification_owned(
                &turn_id,
                self.turn_execution_owner_id.as_ref(),
            )
            .await
            .map_err(classify_native_preparation_error)?;
        let loaded = self.thread_manager.turn_get(&thread_id, &turn_id).await;
        // Projection may enrich memory with a persisted prompt manifest. Replay
        // the immutable accepted payload, whose full-payload idempotency key
        // must not be reconstructed from that enriched runtime snapshot.
        if let Some(notification) = accepted.or_else(|| {
            loaded
                .as_ref()
                .filter(|(_, turn)| turn.status == TurnStatus::Interrupted)
                .map(|(workspace, turn)| TurnFailedNotification {
                    workspace_id: workspace.clone(),
                    thread_id: thread_id.clone(),
                    turn: turn.clone(),
                })
        }) {
            self.retire_execution_progress_state(turn_id.as_str()).await;
            if let Err(error) = self
                .materialize_native_agent_turn_event(
                    pioneer_crud::CanonicalTurnEventPayload::TurnFailed(notification),
                    now_timestamp_secs(),
                    None,
                )
                .await
            {
                if error
                    .downcast_ref::<pioneer_crud::UnactivatedTurnPhaseChanged>()
                    .is_none()
                    && (pioneer_crud::turn_event_was_appended_before_error(&error)
                        || error
                            .downcast_ref::<NativeTurnControlTransitionPending>()
                            .is_some())
                {
                    self.observe_accepted_native_cancellation(
                        &thread_id,
                        &turn_id,
                        terminal_actor_generation,
                    )
                    .await;
                }
                warn!(
                    thread_id,
                    turn_id,
                    error = %format!("{error:#}"),
                    "failed to confirm idempotent interrupted Turn commit"
                );
                return Err(classify_native_preparation_error(error));
            }
            self.observe_accepted_native_cancellation(
                &thread_id,
                &turn_id,
                terminal_actor_generation,
            )
            .await;
            if user_cancellation
                && let Err(error) = self
                    .task_agent_executor
                    .reconcile_child_turn_cancelled(
                        thread_id.as_str(),
                        turn_id.as_str(),
                        reason.as_str(),
                        TaskChildReconciliationOrigin::Live,
                    )
                    .await
            {
                warn!(
                    thread_id,
                    turn_id,
                    error = %format!("{error:#}"),
                    "failed to reconcile already-interrupted child task turn as cancelled"
                );
            }
            return Ok(());
        }
        if let Some((_, current_turn)) = loaded {
            if current_turn.status != TurnStatus::InProgress {
                self.retire_execution_progress_state(turn_id.as_str()).await;
                return Err(DurableCommitRejection::permanent(
                    "terminal_result_conflict",
                    "interruption conflicts with an accepted terminal result",
                ));
            }
        }

        if let Some(recovery) = recovery.as_ref() {
            match self
                .recovery_coordinator
                .is_active_recovery_attempt(turn_id.as_str(), recovery)
                .await
            {
                Ok(true) => {}
                Ok(false) => {
                    return Err(DurableCommitRejection::permanent(
                        "recovery_attempt_stale",
                        "interruption recovery ownership changed",
                    ));
                }
                Err(error) => {
                    warn!(
                        thread_id,
                        turn_id,
                        recovery_job_id = %recovery.job_id,
                        recovery_attempt_id = %recovery.attempt_id,
                        error = %format!("{error:#}"),
                        "failed to verify recovery interruption context"
                    );
                    return Err(classify_native_preparation_error(error));
                }
            }
        }

        #[cfg(test)]
        {
            let barrier = self.native_cancellation_finish_barrier.lock().await.take();
            if let Some((read_completed, continue_finish)) = barrier {
                read_completed.notify_one();
                continue_finish.notified().await;
            }
        }

        let finish_outcome = match self
            .thread_manager
            .turn_finish(
                thread_id.as_str(),
                turn_id.as_str(),
                TurnStatus::Interrupted,
                Some(reason.clone()),
            )
            .await
        {
            Ok(outcome) => outcome,
            Err(error) => {
                if let Some((workspace_id, current_turn)) = self
                    .thread_manager
                    .turn_get(thread_id.as_str(), turn_id.as_str())
                    .await
                    && current_turn.status == TurnStatus::Interrupted
                {
                    let notification = self
                        .crud_store
                        .native_cancellation_accepted_notification_owned(
                            &turn_id,
                            self.turn_execution_owner_id.as_ref(),
                        )
                        .await
                        .map_err(classify_native_preparation_error)?
                        .unwrap_or(TurnFailedNotification {
                            workspace_id,
                            thread_id: thread_id.clone(),
                            turn: current_turn,
                        });
                    match self
                        .materialize_native_agent_turn_event(
                            pioneer_crud::CanonicalTurnEventPayload::TurnFailed(notification),
                            now_timestamp_secs(),
                            None,
                        )
                        .await
                    {
                        Ok(()) => {
                            self.observe_accepted_native_cancellation(
                                &thread_id,
                                &turn_id,
                                terminal_actor_generation,
                            )
                            .await;
                            self.retire_execution_progress_state(turn_id.as_str()).await;
                            return Ok(());
                        }
                        Err(error) => {
                            if error
                                .downcast_ref::<pioneer_crud::UnactivatedTurnPhaseChanged>()
                                .is_none()
                                && (pioneer_crud::turn_event_was_appended_before_error(&error)
                                    || error
                                        .downcast_ref::<NativeTurnControlTransitionPending>()
                                        .is_some())
                            {
                                self.observe_accepted_native_cancellation(
                                    &thread_id,
                                    &turn_id,
                                    terminal_actor_generation,
                                )
                                .await;
                            }
                            return Err(classify_native_preparation_error(error));
                        }
                    }
                }
                warn!(
                    thread_id,
                    turn_id,
                    error = %format!("{error:#}"),
                    "failed to mark turn as interrupted"
                );
                return Err(DurableCommitRejection::permanent(
                    "interruption_transition_rejected",
                    "interruption could not confirm a terminal transition",
                ));
            }
        };

        let turn_failed = TurnFailedNotification {
            workspace_id: finish_outcome.workspace_id.clone(),
            thread_id: finish_outcome.thread_id,
            turn: finish_outcome.turn,
        };

        let event_timestamp = now_timestamp_secs();
        if let Err(error) = self
            .materialize_native_agent_turn_event(
                pioneer_crud::CanonicalTurnEventPayload::TurnFailed(turn_failed.clone()),
                event_timestamp,
                None,
            )
            .await
        {
            if error
                .downcast_ref::<pioneer_crud::UnactivatedTurnPhaseChanged>()
                .is_none()
                && (pioneer_crud::turn_event_was_appended_before_error(&error)
                    || error
                        .downcast_ref::<NativeTurnControlTransitionPending>()
                        .is_some())
            {
                self.observe_accepted_native_cancellation(
                    &thread_id,
                    &turn_id,
                    terminal_actor_generation,
                )
                .await;
            }
            if error
                .downcast_ref::<NativeTurnControlTransitionPending>()
                .is_some()
            {
                // Materialization accepted this cancellation; its completion
                // validation is pending. Do not undo that accepted terminal.
                return Err(classify_native_preparation_error(error));
            }
            let rolled_back = self
                .rollback_terminal_turn_finish_if_event_not_appended(
                    finish_outcome.rollback_context,
                    &error,
                    thread_id.as_str(),
                    turn_id.as_str(),
                    "turn/interrupted",
                )
                .await;
            if rolled_back {
                warn!(
                    thread_id,
                    turn_id,
                    error = %format!("{error:#}"),
                    "failed to persist turn/interrupted event"
                );
                // A competing canonical terminal result may already have projected
                // while this cancellation held provisional Interrupted in memory.
                // Rollback resolves that conflict; later projection is handled by
                // the existing terminal live-delivery obligation instead.
                if let Err(sync_error) = self
                    .synchronize_projected_native_terminal_turn(
                        &turn_failed.workspace_id,
                        &thread_id,
                        &turn_id,
                    )
                    .await
                {
                    warn!(
                        thread_id,
                        turn_id,
                        error = %format!("{sync_error:#}"),
                        "failed to synchronize competing terminal result after cancellation rollback"
                    );
                }
                return Err(classify_native_preparation_error(error));
            }
            return Err(classify_native_preparation_error(error));
        }
        self.observe_accepted_native_cancellation(&thread_id, &turn_id, terminal_actor_generation)
            .await;
        self.finalize_agent_execution_for_turn(&turn_failed.turn, "cancelled")
            .await;

        if let Err(error) = self
            .close_latest_active_execution_window_for_terminal_turn(
                turn_id.as_str(),
                pioneer_protocol::ExecutionWindowStatus::Interrupted,
                Some(reason.as_str()),
            )
            .await
        {
            warn!(
                thread_id,
                turn_id,
                error = %format!("{error:#}"),
                "failed to close execution window after turn interruption"
            );
        }

        let task_reconciliation_succeeded = match if user_cancellation {
            self.task_agent_executor
                .reconcile_child_turn_cancelled(
                    thread_id.as_str(),
                    turn_id.as_str(),
                    turn_failed
                        .turn
                        .error
                        .as_deref()
                        .unwrap_or("turn cancelled by user"),
                    TaskChildReconciliationOrigin::Live,
                )
                .await
        } else {
            self.task_agent_executor
                .reconcile_child_turn_failed(
                    thread_id.as_str(),
                    turn_id.as_str(),
                    turn_failed
                        .turn
                        .error
                        .as_deref()
                        .unwrap_or("turn interrupted"),
                    TaskChildReconciliationOrigin::Live,
                )
                .await
        } {
            Ok(reconciled) => reconciled,
            Err(error) => {
                warn!(
                    thread_id,
                    turn_id,
                    error = %format!("{error:#}"),
                    user_cancellation,
                    "interrupted child task reconciliation is pending durable retry"
                );
                false
            }
        };

        if task_reconciliation_succeeded {
            if let Err(error) = self
                .crud_store
                .delete_turn_llm_context_for_turn(turn_id.as_str())
                .await
            {
                warn!(
                    thread_id,
                    turn_id,
                    error = %format!("{error:#}"),
                    "failed to delete turn_llm_context rows after turn interruption"
                );
            }
            self.delete_turn_runtime_snapshot_for_closed_turn(
                thread_id.as_str(),
                turn_id.as_str(),
                "interrupted",
            )
            .await;
        }
        self.clear_artifact_finalization_state(turn_id.as_str())
            .await;

        match self
            .recovery_coordinator
            .fail_active_recoveries_for_turn(
                turn_id.as_str(),
                recovery.as_ref(),
                turn_failed
                    .turn
                    .error
                    .as_deref()
                    .unwrap_or("turn interrupted"),
                event_timestamp,
            )
            .await
        {
            Ok(events) => {
                for event in events {
                    if let crate::resilience::RecoveryCoordinatorEvent::RecoveryExhausted(outcome) =
                        event
                    {
                        self.send_recovery_exhausted_notification(&outcome, event_timestamp)
                            .await;
                    }
                }
            }
            Err(error) => {
                warn!(
                    thread_id,
                    turn_id,
                    error = %format!("{error:#}"),
                    "failed to mark active recovery jobs interrupted"
                );
            }
        }

        // Recovery job settlement follows the first cleanup attempt. Retry the
        // existing cleanup boundary now, so an aborted receipt needs no timer.
        if task_reconciliation_succeeded {
            let cleanup_store = self.crud_store.with_maintenance_access();
            if let Err(_error) = cleanup_store
                .release_settled_shell_controls(turn_id.as_str())
                .await
            {
                warn!("failed to release settled shell controls");
            }
            if let Err(_error) = cleanup_store
                .cleanup_terminal_task_child_capsule(thread_id.as_str(), turn_id.as_str())
                .await
            {
                warn!("terminal child control cleanup remains pending");
            }
        }

        if task_reconciliation_succeeded
            && self
                .thread_manager
                .unload_orphaned_thread_if_idle(thread_id.as_str())
                .await
        {
            if let Some(terminal_actor_generation) = terminal_actor_generation {
                self.agent_manager
                    .retire_thread_after_terminal_commit(
                        thread_id.as_str(),
                        turn_id.as_str(),
                        terminal_actor_generation,
                    )
                    .await;
            }
        }
        Ok(())
    }

    pub(super) async fn mark_turn_failed_with_recovery(
        &self,
        thread_id: String,
        turn_id: String,
        error_message: String,
        recovery: Option<pioneer_protocol::RecoveryAttemptContext>,
    ) -> bool {
        let terminal_actor_generation = self
            .agent_manager
            .turn_owner_generation(thread_id.as_str(), turn_id.as_str())
            .await;
        if let Some((workspace_id, current_turn)) = self
            .thread_manager
            .turn_get(thread_id.as_str(), turn_id.as_str())
            .await
        {
            if current_turn.status == TurnStatus::Failed {
                self.retire_execution_progress_state(turn_id.as_str()).await;
                let notification = TurnFailedNotification {
                    workspace_id,
                    thread_id: thread_id.clone(),
                    turn: current_turn,
                };
                return self
                    .materialize_native_agent_turn_event(
                        pioneer_crud::CanonicalTurnEventPayload::TurnFailed(notification),
                        now_timestamp_secs(),
                        None,
                    )
                    .await
                    .map(|()| true)
                    .unwrap_or_else(|error| {
                        warn!(
                            thread_id,
                            turn_id,
                            error = %format!("{error:#}"),
                            "failed to confirm idempotent failed Turn commit"
                        );
                        false
                    });
            }
            if current_turn.status != TurnStatus::InProgress {
                self.retire_execution_progress_state(turn_id.as_str()).await;
                return false;
            }
        }

        if let Some(recovery) = recovery.as_ref() {
            match self
                .recovery_coordinator
                .is_active_recovery_attempt(turn_id.as_str(), recovery)
                .await
            {
                Ok(true) => {}
                Ok(false) => return false,
                Err(error) => {
                    warn!(
                        thread_id,
                        turn_id,
                        recovery_job_id = %recovery.job_id,
                        recovery_attempt_id = %recovery.attempt_id,
                        error = %format!("{error:#}"),
                        "failed to verify recovery failure context"
                    );
                    return false;
                }
            }
        }

        let finish_outcome = match self
            .thread_manager
            .turn_finish(
                thread_id.as_str(),
                turn_id.as_str(),
                TurnStatus::Failed,
                Some(error_message),
            )
            .await
        {
            Ok(outcome) => outcome,
            Err(error) => {
                warn!(
                    thread_id,
                    turn_id,
                    error = %format!("{error:#}"),
                    "failed to mark turn as failed"
                );
                return false;
            }
        };

        let turn_failed = TurnFailedNotification {
            workspace_id: finish_outcome.workspace_id.clone(),
            thread_id: finish_outcome.thread_id,
            turn: finish_outcome.turn,
        };

        let event_timestamp = now_timestamp_secs();
        if let Err(error) = self
            .materialize_native_agent_turn_event(
                pioneer_crud::CanonicalTurnEventPayload::TurnFailed(turn_failed.clone()),
                event_timestamp,
                None,
            )
            .await
        {
            let rolled_back = self
                .rollback_terminal_turn_finish_if_event_not_appended(
                    finish_outcome.rollback_context,
                    &error,
                    thread_id.as_str(),
                    turn_id.as_str(),
                    "turn/failed",
                )
                .await;
            if rolled_back {
                warn!(
                    thread_id,
                    turn_id,
                    error = %format!("{error:#}"),
                    "failed to persist turn/failed event"
                );
                return false;
            }
        }
        self.finalize_agent_execution_for_turn(&turn_failed.turn, "failed")
            .await;

        if let Err(error) = self
            .close_latest_active_execution_window_for_terminal_turn(
                turn_id.as_str(),
                pioneer_protocol::ExecutionWindowStatus::Failed,
                turn_failed.turn.error.as_deref(),
            )
            .await
        {
            warn!(
                thread_id,
                turn_id,
                error = %format!("{error:#}"),
                "failed to close execution window after turn failure"
            );
        }

        let task_reconciliation_succeeded = match self
            .task_agent_executor
            .reconcile_child_turn_failed(
                thread_id.as_str(),
                turn_id.as_str(),
                turn_failed.turn.error.as_deref().unwrap_or("turn failed"),
                TaskChildReconciliationOrigin::Live,
            )
            .await
        {
            Ok(reconciled) => reconciled,
            Err(error) => {
                warn!(
                    thread_id,
                    turn_id,
                    error = %format!("{error:#}"),
                    "failed child task reconciliation is pending durable retry"
                );
                false
            }
        };

        if task_reconciliation_succeeded {
            if let Err(error) = self
                .crud_store
                .delete_turn_llm_context_for_turn(turn_id.as_str())
                .await
            {
                warn!(
                    thread_id,
                    turn_id,
                    error = %format!("{error:#}"),
                    "failed to delete turn_llm_context rows after turn failure"
                );
            }
            self.delete_turn_runtime_snapshot_for_closed_turn(
                thread_id.as_str(),
                turn_id.as_str(),
                "failed",
            )
            .await;
        }
        self.clear_artifact_finalization_state(turn_id.as_str())
            .await;

        match self
            .recovery_coordinator
            .fail_active_recoveries_for_turn(
                turn_id.as_str(),
                recovery.as_ref(),
                turn_failed.turn.error.as_deref().unwrap_or("turn failed"),
                event_timestamp,
            )
            .await
        {
            Ok(events) => {
                for event in events {
                    if let crate::resilience::RecoveryCoordinatorEvent::RecoveryExhausted(outcome) =
                        event
                    {
                        self.send_recovery_exhausted_notification(&outcome, event_timestamp)
                            .await;
                    }
                }
            }
            Err(error) => {
                warn!(
                    thread_id,
                    turn_id,
                    error = %format!("{error:#}"),
                    "failed to mark active recovery jobs failed"
                );
            }
        }

        // Recovery job settlement follows the first cleanup attempt. Retry the
        // existing cleanup boundary now, so an aborted receipt needs no timer.
        if task_reconciliation_succeeded {
            let cleanup_store = self.crud_store.with_maintenance_access();
            if let Err(_error) = cleanup_store
                .release_settled_shell_controls(turn_id.as_str())
                .await
            {
                warn!("failed to release settled shell controls");
            }
            if let Err(_error) = cleanup_store
                .cleanup_terminal_task_child_capsule(thread_id.as_str(), turn_id.as_str())
                .await
            {
                warn!("terminal child control cleanup remains pending");
            }
        }

        if task_reconciliation_succeeded
            && self
                .thread_manager
                .unload_orphaned_thread_if_idle(thread_id.as_str())
                .await
        {
            if let Some(terminal_actor_generation) = terminal_actor_generation {
                self.agent_manager
                    .retire_thread_after_terminal_commit(
                        thread_id.as_str(),
                        turn_id.as_str(),
                        terminal_actor_generation,
                    )
                    .await;
            }
        }
        true
    }

    pub(super) async fn emit_user_message_item_lifecycle(
        &self,
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
        input: &[pioneer_protocol::UserInput],
        capability_attachments: &[pioneer_protocol::UserMessageAttachment],
    ) -> Result<()> {
        self.emit_user_message_item_lifecycle_with_live_delivery(
            workspace_id,
            thread_id,
            turn_id,
            input,
            capability_attachments,
            false,
        )
        .await
    }

    pub(super) async fn steer_native_parent(
        &self,
        params: pioneer_protocol::TurnSteerParams,
    ) -> Result<()> {
        let pioneer_protocol::TurnSteerParams {
            workspace_id,
            thread_id,
            turn_id,
            message,
        } = params;
        anyhow::ensure!(
            !message.trim().is_empty() && message.len() <= 65536,
            "invalid clarification"
        );
        let (workspace, turn) = self
            .crud_store
            .get_turn(&thread_id, &turn_id)
            .await?
            .context("missing parent")?;
        anyhow::ensure!(
            workspace == workspace_id
                && turn.status == TurnStatus::InProgress
                && self
                    .crud_store
                    .get_cli_runtime_turn_binding_control(&turn_id)
                    .await?
                    .is_none(),
            "not an active native parent"
        );
        self.guard_execution_progress(&turn_id).await?;
        let links = self
            .crud_store
            .linked_attached_for_turn(&thread_id, &turn_id)
            .await?;
        anyhow::ensure!(
            links.iter().any(|r| !r.revoked
                && r.workspace_id == workspace_id
                && r.anchor
                    .as_deref()
                    .and_then(|a| serde_json::from_str::<pioneer_protocol::TaskTurnItem>(a).ok())
                    .is_some_and(|a| !a.status.is_terminal())),
            "no attached work"
        );
        let item = TurnItem::UserMessage {
            id: format!("steer_{}", super::generate_id(20)),
            text: message,
            attachments: Vec::new(),
        };
        self.persist_user_message(&workspace_id, &thread_id, &turn_id, item, true)
            .await?;
        self.wake_linked_waits(&turn_id, true);
        Ok(())
    }

    pub(super) async fn emit_user_message_item_lifecycle_with_live_delivery(
        &self,
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
        input: &[pioneer_protocol::UserInput],
        capability_attachments: &[pioneer_protocol::UserMessageAttachment],
        publish_live: bool,
    ) -> Result<()> {
        let item_id = user_message_item_id(turn_id);
        let payload = self
            .user_message_payload_from_input_resolved(
                workspace_id,
                thread_id,
                turn_id,
                &item_id,
                input,
            )
            .await
            .context("failed to materialize artifact-aware user message payload")?;
        let (text, mut attachments) = payload.unwrap_or_default();
        let context_app_id = input.iter().find_map(|part| match part {
            pioneer_protocol::UserInput::AppContext { attachment } => Some(&attachment.app_id),
            _ => None,
        });
        // The context chip represents its app in the timeline. The execution
        // capability and the revision-bound package snapshot are kept separately.
        attachments.extend(
            capability_attachments
                .iter()
                .filter(|item| {
                    !matches!(item, pioneer_protocol::UserMessageAttachment::App { capability }
                        if Some(&capability.app_id) == context_app_id)
                })
                .cloned(),
        );
        // Freeze the authored image reference with the user message. Only the Gateway's
        // matching installed revision may supply it; client image references are ignored.
        for attachment in &mut attachments {
            if let pioneer_protocol::UserMessageAttachment::App { capability } = attachment {
                capability.icon = None;
                capability.dark_icon = None;
                if let Ok(Some(parent)) = self
                    .crud_store
                    .find_package_installation(&capability.app_id)
                    .await
                {
                    if parent.kind == pioneer_protocol::PackageKind::App
                        && parent.workspace_id == workspace_id
                        && parent.revision == capability.expected_revision
                        && parent.state == "installed"
                        && parent.pending_json.is_none()
                    {
                        let item = self.package_presentation_item(&parent).await?;
                        capability.dark_icon = item
                            .app
                            .as_ref()
                            .and_then(|a| a.composer_icon.as_ref())
                            .map(|i| i.dark.clone());
                        capability.icon = item.composer_icon;
                    }
                }
            }
            if let pioneer_protocol::UserMessageAttachment::Plugin { capability } = attachment {
                capability.icon = None;
                if let Ok(Some(parent)) = self
                    .crud_store
                    .find_package_installation(&capability.plugin_id)
                    .await
                {
                    if parent.workspace_id == workspace_id
                        && parent.revision == capability.expected_revision
                        && parent.state == "installed"
                        && parent.pending_json.is_none()
                    {
                        capability.icon = parent
                            .composer_icon_path
                            .as_ref()
                            .zip(parent.composer_icon_revision.as_ref())
                            .or_else(|| {
                                parent.logo_path.as_ref().zip(parent.logo_revision.as_ref())
                            })
                            .map(|(_, revision)| {
                                pioneer_protocol::ImageReference::plugin_icon(
                                    &parent.workspace_id,
                                    &parent.id,
                                    revision.clone(),
                                )
                            });
                    }
                }
            }
        }

        if text.is_empty() && attachments.is_empty() {
            return Ok(());
        }

        let item = TurnItem::UserMessage {
            id: item_id,
            text,
            attachments,
        };

        self.persist_user_message(workspace_id, thread_id, turn_id, item, publish_live)
            .await
    }

    async fn persist_user_message(
        &self,
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
        item: TurnItem,
        publish_live: bool,
    ) -> Result<()> {
        let started = pioneer_protocol::ItemStartedNotification {
            workspace_id: workspace_id.to_owned(),
            thread_id: thread_id.to_owned(),
            turn_id: turn_id.to_owned(),
            item: item.clone(),
        };

        self.materialize_native_agent_turn_event(
            pioneer_crud::CanonicalTurnEventPayload::ItemStarted(started.clone()),
            now_timestamp_secs(),
            None,
        )
        .await
        .context("failed to persist user message item/started")?;

        let completed = pioneer_protocol::ItemCompletedNotification {
            workspace_id: workspace_id.to_owned(),
            thread_id: thread_id.to_owned(),
            turn_id: turn_id.to_owned(),
            item,
        };

        self.materialize_native_agent_turn_event(
            pioneer_crud::CanonicalTurnEventPayload::ItemCompleted(completed.clone()),
            now_timestamp_secs(),
            None,
        )
        .await
        .context("failed to persist user message item/completed")?;
        if publish_live {
            // Both canonical lifecycle records are durable before fanout. Keep
            // the outbox obligations: retries/reconnect use the same item IDs.
            // This awaited delivery orders the user row before Task creation,
            // independently of the optional background delivery backlog.
            self.deliver_native_turn_event_live(
                &pioneer_crud::CanonicalTurnEventPayload::ItemStarted(started),
            )
            .await?;
            self.deliver_native_turn_event_live(
                &pioneer_crud::CanonicalTurnEventPayload::ItemCompleted(completed),
            )
            .await?;
        }
        Ok(())
    }

    pub(super) fn spawn_initial_thread_title_task(
        &self,
        thread_id: String,
        current_turn_first_user_text: Option<String>,
    ) {
        let processor = self.clone();
        tokio::spawn(async move {
            if processor.try_acquire_title_job(&thread_id).await {
                processor.spawn_owned_thread_title_task(
                    thread_id,
                    current_turn_first_user_text,
                    None,
                );
            }
        });
    }

    pub(super) async fn recover_thread_title(&self, thread_id: String) {
        // Consume the ticket at the completion boundary. An active job drops
        // the trigger; only the original full input survives a deferred attempt.
        let user_text = {
            let mut runtime = self.title_job_runtime.lock().await;
            let Some(ThreadTitleJobState::AwaitingSuccessfulTurn(text)) = runtime.get(&thread_id)
            else {
                return;
            };
            let text = text.clone();
            if text.remaining == 0 {
                return;
            }
            runtime.insert(thread_id.clone(), ThreadTitleJobState::Pending);
            text
        };
        self.spawn_owned_thread_title_task(thread_id, None, Some(user_text));
    }

    async fn recover_completed_turn_title(&self, thread_id: String, turn: &pioneer_protocol::Turn) {
        if turn.status == TurnStatus::Completed
            && turn.origin == pioneer_protocol::TurnOrigin::User
            && turn.turn_kind == pioneer_protocol::TurnKind::Conversation
        {
            self.recover_thread_title(thread_id).await;
        }
    }

    fn spawn_owned_thread_title_task(
        &self,
        thread_id: String,
        current_turn_first_user_text: Option<String>,
        recovery_source: Option<ThreadTitleRecovery>,
    ) {
        let processor = self.clone();
        tokio::spawn(async move {
            if let Err(error) = processor
                .run_initial_thread_title_task(
                    thread_id.as_str(),
                    current_turn_first_user_text.as_deref(),
                    recovery_source.as_deref(),
                    recovery_source
                        .as_ref()
                        .map_or(TITLE_JOB_MAX_RECOVERIES, |source| {
                            source.remaining.saturating_sub(1)
                        }),
                )
                .await
            {
                warn!(
                    thread_id = thread_id.as_str(),
                    error = %format!("{error:#}"),
                    "thread title job crashed (non-fatal)"
                );
                processor
                    .record_title_job_state(
                        thread_id.as_str(),
                        recovery_source.map_or(ThreadTitleJobState::FailedNonRetriable, |source| {
                            if source.remaining > 0 {
                                ThreadTitleJobState::DeferredUntilSuccessfulTurn(source)
                            } else {
                                ThreadTitleJobState::FailedNonRetriable
                            }
                        }),
                        TITLE_JOB_MAX_ATTEMPTS,
                    )
                    .await;
            }

            processor.release_title_job(thread_id.as_str()).await;
        });
    }

    async fn try_acquire_title_job(&self, thread_id: &str) -> bool {
        let mut runtime = self.title_job_runtime.lock().await;
        if runtime.contains_key(thread_id) {
            return false;
        }
        runtime.insert(thread_id.to_owned(), ThreadTitleJobState::Pending);
        true
    }

    async fn release_title_job(&self, thread_id: &str) {
        let mut runtime = self.title_job_runtime.lock().await;
        if let Some(ThreadTitleJobState::DeferredUntilSuccessfulTurn(text)) =
            runtime.remove(thread_id)
        {
            runtime.insert(
                thread_id.to_owned(),
                ThreadTitleJobState::AwaitingSuccessfulTurn(text),
            );
        }
    }

    async fn record_title_job_state(
        &self,
        thread_id: &str,
        state: ThreadTitleJobState,
        _attempt: u32,
    ) {
        self.title_job_runtime
            .lock()
            .await
            .insert(thread_id.to_owned(), state);
    }

    pub(super) async fn accept_automatic_thread_title(
        &self,
        thread_id: &str,
        title: &str,
        fallback: Option<&str>,
    ) -> Result<bool> {
        let changed = self
            .crud_store
            .with_maintenance_access()
            .update_automatic_thread_name(thread_id, title, fallback, None)
            .await?;
        if changed {
            self.send_thread_updated_notification(thread_id).await;
        }
        Ok(changed)
    }

    async fn run_initial_thread_title_task(
        &self,
        thread_id: &str,
        current_turn_first_user_text: Option<&str>,
        recovery_source: Option<&str>,
        remaining_recoveries: u8,
    ) -> Result<()> {
        self.record_title_job_state(thread_id, ThreadTitleJobState::Pending, 0)
            .await;

        let background = self.crud_store.with_maintenance_access();
        let Some(thread) = background.get_thread_model(thread_id).await? else {
            self.record_title_job_state(thread_id, ThreadTitleJobState::FailedNonRetriable, 0)
                .await;
            return Ok(());
        };

        if !matches!(
            thread.origin_kind,
            pioneer_protocol::ThreadOriginKind::User
                | pioneer_protocol::ThreadOriginKind::Collaborative
                | pioneer_protocol::ThreadOriginKind::DirectMessage
        ) || thread.sidebar_visibility == pioneer_protocol::ThreadSidebarVisibility::Hidden
            || background
                .get_task_thread_lineage(thread_id)
                .await?
                .is_some()
        {
            self.record_title_job_state(thread_id, ThreadTitleJobState::Succeeded, 0)
                .await;
            return Ok(());
        }

        let user_text = if let Some(source) = recovery_source {
            // The history may start with attachments, or have changed since
            // the deadline. Reuse the exact trusted text from that title job.
            Some(source.to_owned())
        } else {
            match background.get_first_thread_user_text(thread_id).await {
                Ok(Some(text)) => Some(text),
                Ok(None) => current_turn_first_user_text.map(str::to_owned),
                Err(error) => {
                    warn!(
                        thread_id,
                        error = %format!("{error:#}"),
                        "failed to resolve first thread user text for title generation"
                    );
                    current_turn_first_user_text.map(str::to_owned)
                }
            }
        };

        let Some(user_text) = user_text else {
            self.record_title_job_state(thread_id, ThreadTitleJobState::Succeeded, 0)
                .await;
            return Ok(());
        };

        let fallback_title = fallback_title_from_first_user_text(user_text.as_str());
        if thread
            .name
            .as_deref()
            .is_some_and(|name| !name.is_empty() && Some(name) != fallback_title.as_deref())
        {
            self.record_title_job_state(thread_id, ThreadTitleJobState::Succeeded, 0)
                .await;
            return Ok(());
        }
        if let Some(title) = fallback_title.as_deref()
            && let Err(error) = self
                .accept_automatic_thread_title(thread_id, title, None)
                .await
        {
            warn!(thread_id, error = %format!("{error:#}"), "failed to persist fallback thread title");
        }

        for attempt in 1..=TITLE_JOB_MAX_ATTEMPTS {
            self.record_title_job_state(thread_id, ThreadTitleJobState::Running, attempt)
                .await;

            match self
                .run_thread_title_attempt(thread_id, user_text.as_str(), fallback_title.as_deref())
                .await
            {
                Ok(TitleAttemptOutcome::Succeeded) => {
                    self.record_title_job_state(thread_id, ThreadTitleJobState::Succeeded, attempt)
                        .await;
                    return Ok(());
                }
                Ok(TitleAttemptOutcome::EmptyTitle) => {
                    self.record_title_job_state(
                        thread_id,
                        ThreadTitleJobState::FailedNonRetriable,
                        attempt,
                    )
                    .await;
                    return Ok(());
                }
                Err(error) => {
                    let recoverable = if let Some(failure) =
                        error.downcast_ref::<pioneer_cli_agent_runtime::service::ServiceFailure>()
                    {
                        matches!(
                            failure.class,
                            pioneer_protocol::ProviderFailureClass::NetworkTransient
                                | pioneer_protocol::ProviderFailureClass::RateLimit
                                | pioneer_protocol::ProviderFailureClass::Provider5xx
                        )
                    } else {
                        error.is::<pioneer_cli_agent_runtime::service::CodexServiceDeadline>()
                            || error
                                .is::<pioneer_cli_agent_runtime::service::ClaudeServiceDeadline>()
                            || error
                                .is::<pioneer_cli_agent_runtime::service::ServiceProcessFailure>()
                    };
                    if recoverable {
                        warn!(
                            thread_id,
                            attempt,
                            remaining_recoveries,
                            process_failure = ?error.downcast_ref::<pioneer_cli_agent_runtime::service::ServiceProcessFailure>(),
                            provider_failure = ?error.downcast_ref::<pioneer_cli_agent_runtime::service::ServiceFailure>(),
                            deadline = error.is::<pioneer_cli_agent_runtime::service::CodexServiceDeadline>()
                                || error.is::<pioneer_cli_agent_runtime::service::ClaudeServiceDeadline>(),
                            "title generation deferred after service failure"
                        );
                        // Retry only after another successful user turn, with
                        // a finite recovery budget and the original trusted input.
                        let state = if remaining_recoveries > 0 {
                            ThreadTitleJobState::DeferredUntilSuccessfulTurn(ThreadTitleRecovery {
                                text: user_text.as_str().into(),
                                remaining: remaining_recoveries,
                            })
                        } else {
                            ThreadTitleJobState::FailedNonRetriable
                        };
                        self.record_title_job_state(thread_id, state, attempt).await;
                        return Ok(());
                    }
                    if attempt >= TITLE_JOB_MAX_ATTEMPTS {
                        warn!(
                            thread_id,
                            attempt,
                            max_attempts = TITLE_JOB_MAX_ATTEMPTS,
                            error = %format!("{error:#}"),
                            "title generation failed after retry budget (non-fatal)"
                        );
                        self.record_title_job_state(
                            thread_id,
                            ThreadTitleJobState::FailedNonRetriable,
                            attempt,
                        )
                        .await;
                        return Ok(());
                    }

                    warn!(
                        thread_id,
                        attempt,
                        max_attempts = TITLE_JOB_MAX_ATTEMPTS,
                        error = %format!("{error:#}"),
                        "title generation attempt failed; retry scheduled"
                    );
                    self.record_title_job_state(
                        thread_id,
                        ThreadTitleJobState::FailedRetriable,
                        attempt,
                    )
                    .await;
                    sleep(title_retry_backoff(attempt)).await;
                }
            }
        }

        self.record_title_job_state(
            thread_id,
            ThreadTitleJobState::FailedNonRetriable,
            TITLE_JOB_MAX_ATTEMPTS,
        )
        .await;
        Ok(())
    }

    async fn run_thread_title_attempt(
        &self,
        thread_id: &str,
        user_text: &str,
        fallback_title: Option<&str>,
    ) -> Result<TitleAttemptOutcome> {
        let background = self.crud_store.with_maintenance_access();
        let generated_title = match summary::generate_thread_title(
            &background,
            &self.provider_registry,
            self,
            thread_id,
            user_text,
            &self.summary_config,
        )
        .await?
        {
            summary::ThreadTitleGeneration::Generated(title) => title,
            summary::ThreadTitleGeneration::Empty => return Ok(TitleAttemptOutcome::EmptyTitle),
        };

        if let Some(fallback_title) = fallback_title
            && normalized_titles_equal(fallback_title, generated_title.as_str())
        {
            return Ok(TitleAttemptOutcome::Succeeded);
        }

        self.accept_automatic_thread_title(thread_id, &generated_title, fallback_title)
            .await?;

        Ok(TitleAttemptOutcome::Succeeded)
    }

    // Both automatic publication and thread/update hold this per-thread gate
    // from before reading/mutating durable metadata through client publication.
    // The registry contains only weak references and is never held across I/O.
    pub(super) async fn thread_title_publication_guard(
        &self,
        thread_id: &str,
    ) -> tokio::sync::OwnedMutexGuard<()> {
        let gate = {
            let mut mutexes = self.thread_title_publication_mutexes.lock().await;
            mutexes.retain(|_, gate| gate.strong_count() > 0);
            match mutexes.get(thread_id).and_then(Weak::upgrade) {
                Some(gate) => gate,
                None => {
                    let gate = Arc::new(Mutex::new(()));
                    mutexes.insert(thread_id.into(), Arc::downgrade(&gate));
                    gate
                }
            }
        };
        #[cfg(test)]
        self.thread_title_publication_attempted.notify_one();
        gate.lock_owned().await
    }

    pub(super) async fn send_thread_updated_notification(&self, thread_id: &str) {
        let _publication = self.thread_title_publication_guard(thread_id).await;
        let thread = match self
            .crud_store
            .with_maintenance_access()
            .get_thread_model(thread_id)
            .await
        {
            Ok(Some(thread)) => thread,
            Ok(None) => {
                warn!(
                    thread_id,
                    "thread not found while sending thread/updated notification"
                );
                return;
            }
            Err(error) => {
                warn!(
                    thread_id,
                    error = %format!("{error:#}"),
                    "failed to load thread for thread/updated notification"
                );
                return;
            }
        };

        #[cfg(test)]
        {
            let barrier = self.thread_title_publication_barrier.lock().await.take();
            if let Some((read_completed, continue_publication)) = barrier {
                read_completed.notify_one();
                continue_publication.notified().await;
            }
        }

        self.thread_manager
            .sync_thread_metadata_from_persisted(&thread)
            .await;

        let notification = ThreadUpdatedNotification {
            thread,
            placement: None,
        };

        if !self.foreground_starts.pending_thread(thread_id) {
            self.send_notification_to_thread_subscribers(
                thread_id,
                events::THREAD_UPDATED,
                &notification,
            )
            .await;
        }
        self.notify_thread_title_changed(
            &notification.thread.workspace_id,
            &notification.thread.id,
        )
        .await;
    }
}

pub(super) fn user_message_attachments_from_capabilities_with_lookup<'a>(
    capabilities: &[pioneer_protocol::TurnCapability],
    mut skill_lookup: impl FnMut(
        &pioneer_protocol::SkillId,
    ) -> Option<(Option<&'a str>, &'a str, &'a str)>,
    pack_names: &HashMap<pioneer_protocol::SkillPackId, String>,
) -> Result<Vec<pioneer_protocol::UserMessageAttachment>> {
    capabilities
        .iter()
        .map(|capability| {
            Ok(match &capability.kind {
                pioneer_protocol::TurnCapabilityKind::Skill { skill_id, pack_id } => {
                    let (owner, slug, source_kind) = skill_lookup(skill_id).ok_or_else(|| {
                    anyhow::anyhow!(
                        "missing immutable presentation snapshot for selected skill `{skill_id}`"
                    )
                    })?;
                    let fallback_label = pioneer_skills::compact_skill_label(owner, slug);
                    let pack = pack_id
                        .as_ref()
                        .map(|pack_id| {
                            pack_names
                                .get(pack_id)
                                .map(|name| pioneer_protocol::TurnSkillPackPresentationSummary {
                                    pack_id: pack_id.clone(),
                                    label: name.clone(),
                                })
                                .ok_or_else(|| {
                                    anyhow::anyhow!(
                                        "missing immutable presentation snapshot for selected skill pack `{pack_id}`"
                                    )
                                })
                        })
                        .transpose()?;
                    let label = if pack.is_some() {
                        fallback_label
                    } else {
                        capability_label(capability.label.as_deref(), fallback_label.as_str())
                    };
                    pioneer_protocol::UserMessageAttachment::Skill {
                        capability: pioneer_protocol::TurnSkillCapabilitySummary {
                            skill_id: skill_id.clone(),
                            label,
                            owner: owner.map(str::to_owned),
                            slug: slug.to_owned(),
                            source_kind: source_kind.to_owned(),
                            pack,
                        },
                    }
                }
                pioneer_protocol::TurnCapabilityKind::App { app_id, expected_revision } => pioneer_protocol::UserMessageAttachment::App { capability: pioneer_protocol::TurnAppCapabilitySummary { app_id:app_id.clone(), expected_revision:*expected_revision, label:capability.label.clone().ok_or_else(|| anyhow::anyhow!("App presentation missing"))?, icon:None,dark_icon:None } },
                pioneer_protocol::TurnCapabilityKind::Plugin { plugin_id, expected_revision } => pioneer_protocol::UserMessageAttachment::Plugin { capability: pioneer_protocol::TurnPluginCapabilitySummary { plugin_id: plugin_id.clone(), expected_revision: *expected_revision, label: capability.label.clone().ok_or_else(|| anyhow::anyhow!("plugin presentation missing"))?, icon: None } },
                pioneer_protocol::TurnCapabilityKind::SkillPack { pack_id } => {
                    let name = pack_names.get(pack_id).ok_or_else(|| {
                        anyhow::anyhow!(
                            "missing immutable presentation snapshot for selected skill pack `{pack_id}`"
                        )
                    })?;
                    pioneer_protocol::UserMessageAttachment::SkillPack {
                        capability: pioneer_protocol::TurnSkillPackCapabilitySummary {
                            pack_id: pack_id.clone(),
                            label: name.clone(),
                        },
                    }
                }
                pioneer_protocol::TurnCapabilityKind::McpServer { name, scope_kind } => {
                    pioneer_protocol::UserMessageAttachment::McpServer {
                        capability: pioneer_protocol::TurnMcpServerCapabilitySummary {
                            id: capability.id.clone(),
                            label: capability_label(capability.label.as_deref(), name),
                            name: name.clone(),
                            scope_kind: *scope_kind,
                        },
                    }
                }
                pioneer_protocol::TurnCapabilityKind::McpTool {
                    server_name,
                    raw_tool_name,
                    scope_kind,
                } => {
                    let fallback = format!("{server_name} / {raw_tool_name}");
                    pioneer_protocol::UserMessageAttachment::McpTool {
                        capability: pioneer_protocol::TurnMcpToolCapabilitySummary {
                            id: capability.id.clone(),
                            label: capability_label(capability.label.as_deref(), fallback.as_str()),
                            server_name: server_name.clone(),
                            raw_tool_name: raw_tool_name.clone(),
                            scope_kind: *scope_kind,
                        },
                    }
                }
            })
        })
        .collect()
}

pub(super) fn user_message_attachments_from_capabilities_and_catalog(
    capabilities: &[pioneer_protocol::TurnCapability],
    catalog: &pioneer_skills::SkillCatalogSnapshot,
    pack_names: &HashMap<pioneer_protocol::SkillPackId, String>,
) -> Result<Vec<pioneer_protocol::UserMessageAttachment>> {
    user_message_attachments_from_capabilities_with_lookup(
        capabilities,
        |skill_id| {
            catalog
                .skills
                .iter()
                .find(|skill| &skill.identity.skill_id == skill_id)
                .map(|skill| {
                    (
                        skill.identity.owner.as_deref(),
                        skill.identity.slug.as_str(),
                        skill.identity.source_kind.as_db_value(),
                    )
                })
        },
        pack_names,
    )
}

pub(super) fn user_message_attachments_from_capabilities_and_bindings(
    capabilities: &[pioneer_protocol::TurnCapability],
    bindings: &[pioneer_protocol::TurnSkillBinding],
    pack_names: &HashMap<pioneer_protocol::SkillPackId, String>,
) -> Result<Vec<pioneer_protocol::UserMessageAttachment>> {
    user_message_attachments_from_capabilities_with_lookup(
        capabilities,
        |skill_id| {
            bindings
                .iter()
                .find(|binding| &binding.skill_id == skill_id)
                .map(|binding| {
                    (
                        binding.skill_owner.as_deref(),
                        binding.skill_slug.as_str(),
                        binding.source_kind.as_str(),
                    )
                })
        },
        pack_names,
    )
}

fn capability_label(label: Option<&str>, fallback: &str) -> String {
    label
        .map(str::trim)
        .filter(|label| !label.is_empty())
        .unwrap_or(fallback)
        .to_owned()
}

fn has_native_patch_projection_source(
    existing_projection: bool,
    record_count: u64,
    status_ordinal: Option<pioneer_tools::apply_patch::history::CommitOrdinal>,
) -> bool {
    existing_projection || record_count != 0 || status_ordinal.is_some()
}

#[cfg(test)]
mod listener_registry_tests {
    use super::*;

    struct DropSignal(Option<tokio::sync::oneshot::Sender<()>>);

    impl Drop for DropSignal {
        fn drop(&mut self) {
            if let Some(sender) = self.0.take() {
                let _ = sender.send(());
            }
        }
    }

    #[tokio::test]
    async fn aborted_listener_releases_owned_lease_before_replacement() {
        let (released_tx, released_rx) = tokio::sync::oneshot::channel();
        let lease = DropSignal(Some(released_tx));
        let listener = AgentListenerTask {
            actor_generation: 9,
            listener_generation: 21,
            handle: tokio::spawn(async move {
                let _lease = lease;
                std::future::pending::<()>().await;
            }),
        };

        abort_agent_listener_task_and_wait(listener)
            .await
            .expect("aborted listener should join before replacement");
        released_rx
            .await
            .expect("joining the listener must release its receiver lease");
    }

    #[tokio::test]
    async fn stale_listener_completion_cannot_remove_replacement_generation() {
        let mut listeners = HashMap::new();
        listeners.insert(
            "thread-listener-generation".to_owned(),
            AgentListenerTask {
                actor_generation: 9,
                listener_generation: 22,
                handle: tokio::spawn(async {}),
            },
        );

        assert!(!remove_agent_listener_task_if_generation(
            &mut listeners,
            "thread-listener-generation",
            21,
        ));
        assert_eq!(
            listeners
                .get("thread-listener-generation")
                .map(|listener| (listener.actor_generation, listener.listener_generation)),
            Some((9, 22)),
            "completion of listener 21 must leave replacement listener 22 visible"
        );
        assert!(remove_agent_listener_task_if_generation(
            &mut listeners,
            "thread-listener-generation",
            22,
        ));
        assert!(listeners.is_empty());
    }
}

#[cfg(test)]
mod native_patch_projection_tests {
    use super::has_native_patch_projection_source;
    use pioneer_tools::apply_patch::history::CommitOrdinal;

    #[test]
    fn provider_only_turn_does_not_gain_a_native_diff_authority() {
        assert!(!has_native_patch_projection_source(false, 0, None));
        assert!(has_native_patch_projection_source(true, 0, None));
        assert!(has_native_patch_projection_source(false, 1, None));
        assert!(has_native_patch_projection_source(
            false,
            0,
            Some(CommitOrdinal(0))
        ));
    }
}

#[cfg(test)]
mod user_message_attachment_tests {
    use super::user_message_attachments_from_capabilities_and_bindings;
    use pioneer_protocol::{
        SkillId, TurnCapability, TurnCapabilityKind, TurnSkillBinding, UserMessageAttachment,
    };
    use std::collections::HashMap;

    #[test]
    fn selected_skill_attachment_is_an_owned_binding_snapshot() {
        let skill_id = SkillId::new("AAAAAAAAAAAAAAAAAAAAA").expect("valid skill id");
        let capability = TurnCapability {
            id: format!("skill:{skill_id}"),
            kind: TurnCapabilityKind::Skill {
                skill_id: skill_id.clone(),
                pack_id: None,
            },
            label: None,
        };
        let mut bindings = vec![TurnSkillBinding {
            skill_id: skill_id.clone(),
            skill_owner: Some("owner-before".to_owned()),
            skill_slug: "slug-before".to_owned(),
            skill_version: None,
            fingerprint: "fingerprint".to_owned(),
            source_kind: "user".to_owned(),
            resolved_reason: "explicit".to_owned(),
        }];

        let attachments = user_message_attachments_from_capabilities_and_bindings(
            std::slice::from_ref(&capability),
            bindings.as_slice(),
            &HashMap::new(),
        )
        .expect("binding must snapshot");
        bindings[0].skill_owner = Some("owner-after".to_owned());
        bindings[0].skill_slug = "slug-after".to_owned();

        assert_eq!(
            attachments,
            vec![UserMessageAttachment::Skill {
                capability: pioneer_protocol::TurnSkillCapabilitySummary {
                    skill_id,
                    label: "owner-before/slug-before".to_owned(),
                    owner: Some("owner-before".to_owned()),
                    slug: "slug-before".to_owned(),
                    source_kind: "user".to_owned(),
                    pack: None,
                },
            }]
        );
    }

    #[test]
    fn selected_skill_attachment_requires_an_exact_binding_snapshot() {
        let skill_id = SkillId::new("BBBBBBBBBBBBBBBBBBBBB").expect("valid skill id");
        let capability = TurnCapability {
            id: format!("skill:{skill_id}"),
            kind: TurnCapabilityKind::Skill {
                skill_id,
                pack_id: None,
            },
            label: None,
        };

        let error = user_message_attachments_from_capabilities_and_bindings(
            std::slice::from_ref(&capability),
            &[],
            &HashMap::new(),
        )
        .expect_err("missing binding must fail closed");

        assert!(
            error
                .to_string()
                .contains("missing immutable presentation snapshot")
        );
    }

    #[test]
    fn pack_attachments_snapshot_authoritative_names_and_original_shape() {
        let pack_id = pioneer_protocol::SkillPackId::new("P".repeat(21)).expect("pack id");
        let skill_id = SkillId::new("S".repeat(21)).expect("skill id");
        let bindings = vec![TurnSkillBinding {
            skill_id: skill_id.clone(),
            skill_owner: Some("owner".to_owned()),
            skill_slug: "member".to_owned(),
            skill_version: None,
            fingerprint: "fingerprint".to_owned(),
            source_kind: "user".to_owned(),
            resolved_reason: "explicit".to_owned(),
        }];
        let mut pack_names = HashMap::from([(pack_id.clone(), "Authoritative Pack".to_owned())]);

        let partial = user_message_attachments_from_capabilities_and_bindings(
            &[TurnCapability {
                id: pioneer_protocol::skill_capability_key(&skill_id),
                kind: TurnCapabilityKind::Skill {
                    skill_id: skill_id.clone(),
                    pack_id: Some(pack_id.clone()),
                },
                label: Some("untrusted label".to_owned()),
            }],
            bindings.as_slice(),
            &pack_names,
        )
        .expect("partial pack snapshot");
        let full = user_message_attachments_from_capabilities_and_bindings(
            &[TurnCapability {
                id: pioneer_protocol::skill_pack_capability_key(&pack_id),
                kind: TurnCapabilityKind::SkillPack {
                    pack_id: pack_id.clone(),
                },
                label: Some("untrusted pack label".to_owned()),
            }],
            bindings.as_slice(),
            &pack_names,
        )
        .expect("full pack snapshot");

        pack_names.insert(pack_id.clone(), "Renamed Pack".to_owned());
        pack_names.remove(&pack_id);
        assert!(matches!(
            &partial[0],
            UserMessageAttachment::Skill { capability }
                if capability.label == "owner/member"
                    && matches!(
                        capability.pack.as_ref(),
                        Some(pack) if pack.pack_id == pack_id && pack.label == "Authoritative Pack"
                    )
        ));
        assert!(matches!(
            &full[0],
            UserMessageAttachment::SkillPack { capability }
                if capability.pack_id == pack_id && capability.label == "Authoritative Pack"
        ));
    }
}

/// Match bounded durable one-to-many bindings to captured actual native runs.
/// A missing pending binding is an admission/ownership gap, not a terminal-state
/// cleanup claim. Historical bindings can disappear only through the manager's
/// proven-quiescent release/actor-join invariant used by its snapshot.
pub(super) fn select_native_graph_owners(
    targets: &[pioneer_crud::AgentWorkGraphCancellationTarget],
    owners: Vec<pioneer_agent::NativeTurnStopOwner>,
    root_thread: &str,
    root_turn: &str,
    root_pending: bool,
) -> anyhow::Result<Vec<pioneer_agent::NativeTurnStopOwner>> {
    if targets.iter().any(|target| target.has_cli_binding) {
        anyhow::bail!("graph stop contains an unsupported CLI runtime binding");
    }
    let mut bindings = std::collections::BTreeSet::new();
    for target in targets {
        match (&target.thread_id, &target.turn_id) {
            (Some(thread), Some(turn)) => {
                bindings.insert((thread.as_str(), turn.as_str()));
            }
            (None, Some(_)) => anyhow::bail!("graph response thread owner is unknown"),
            (_, None) => {} // Serialized fence closes queued/unadmitted work.
        }
    }
    let known_turns = owners
        .iter()
        .map(|owner| (owner.thread_id(), owner.turn_id()))
        .collect::<std::collections::BTreeSet<_>>();
    for owner in &owners {
        if !owner.is_quiescent()
            && !bindings.contains(&(owner.thread_id(), owner.turn_id()))
            && (owner.thread_id(), owner.turn_id()) != (root_thread, root_turn)
        {
            anyhow::bail!("outstanding native run has no exact graph response binding");
        }
    }
    for target in targets.iter().filter(|target| target.turn_pending) {
        if let (Some(thread), Some(turn)) = (&target.thread_id, &target.turn_id) {
            if !known_turns.contains(&(thread.as_str(), turn.as_str())) {
                anyhow::bail!("pending graph response native owner is unknown");
            }
        }
    }
    if root_pending && !known_turns.contains(&(root_thread, root_turn)) {
        anyhow::bail!("pending root native owner is unknown");
    }
    // Pending rows require a known native owner above, but may lag its completed
    // cleanup. A new stop awaits outstanding runs; the complete initial snapshot
    // still owns final identity validation, including already quiescent runs.
    Ok(owners
        .into_iter()
        .filter(|owner| !owner.is_quiescent())
        .collect())
}

/// The success boundary permits only proven-quiescent identities already in
/// the initial snapshot, including history omitted from cancellation selection.
pub(super) fn validate_native_graph_stop_snapshot(
    captured: &std::collections::HashSet<pioneer_agent::NativeTurnStopOwner>,
    remaining: &[pioneer_agent::NativeTurnStopOwner],
) -> anyhow::Result<()> {
    if remaining
        .iter()
        .any(|owner| !owner.is_quiescent() || !captured.contains(owner))
    {
        anyhow::bail!("native graph publication changed during stop; retry required");
    }
    Ok(())
}

#[cfg(test)]
pub(super) mod native_preparation_failure_tests {
    include!("native_preparation_failure_tests.rs");
}
