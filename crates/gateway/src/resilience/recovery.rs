use anyhow::{Context, Result, bail};
use futures_util::future::BoxFuture;
use pioneer_agent::{
    AgentControlError, AgentManager, ExecutionCheckpointContext, RecoveryAttemptRequest,
    RestoredRecoveryTurnRequest, RetainedProviderHistoryMessage, ToolLoopConfig,
};
use pioneer_config::GatewayCommandExecutionTimeoutConfig;
use pioneer_crud::{
    AtomicRecoveryJobEnqueueOutcome, BlockedTurnRecoveryResumeOutcome, ClaimedRecoveryActivation,
    CrudStore, NewTurnExecutionCheckpointRecord, NewTurnExecutionWindowRecord, RecoveryJobRecord,
    TimeoutCandidate, TurnExecutionCheckpointKind, TurnExecutionRecord, TurnExecutorKind,
};
use pioneer_protocol::{
    EXECUTION_CHECKPOINT_DEFAULT_TOOL_DETAIL_LIMIT, ExecutionCheckpointPayload,
    ExecutionCheckpointProviderBudgetInput, ExecutionCheckpointWindowSummary,
    ExecutionWindowExhaustionReason, ExecutionWindowStatus, ProviderFailureClass,
    ProviderFailureDetails, ProviderFailureStage, RecoveryAction, RecoveryAttemptContext,
    RecoveryJobStatus, RecoveryTrigger, ToolMetadata, ToolRecoveryIdempotencyMode,
    ToolRecoveryPolicySnapshot, ToolRecoveryRetryClass, TurnItemType, TurnStatus, UserInput,
    build_execution_checkpoint_original_request_summary, build_execution_checkpoint_payload,
    build_execution_checkpoint_provider_budget_summary, build_execution_checkpoint_tool_summary,
    generate_id,
};
use pioneer_provider::{ChatMessage, ModelInputItem, ProviderRegistry, Role};
use pioneer_tools::{ExecutionWindowAdmissionDecision, decide_execution_window_admission};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::warn;

use super::timeout::{
    TIMEOUT_RECOVERY_SUPPRESSED_TURN_PROGRESS, TimeoutRecoveryClassification,
    classify_timeout_candidate_liveness, timeout_recovery_suppression_context,
};

const RECOVERY_JOB_CLAIM_LEASE_SECS: u64 = 45;
const ACTIVE_RECOVERY_RECHECK_SECS: i64 = 2;
const RECOVERY_ATTEMPT_ID_LEN: usize = 21;
const STREAM_TO_NON_STREAM_FALLBACK_ATTEMPT: u32 = 2;
const RECOVERY_PROGRESS_STALE_SECS: i64 = 2 * RECOVERY_JOB_CLAIM_LEASE_SECS as i64;
pub const TURN_RECOVERY_MAX_WALL_CLOCK_SECS: u64 = 15 * 60;
// This is an episode safety budget, not a universal three-minute lifetime for
// a healthy provider stream.  A fresh durable progress frontier keeps the
// attempt alive; an unchanged episode still gets bounded and re-planned.
const RECOVERY_ATTEMPT_MAX_WALL_CLOCK_SECS: u64 = 15 * 60;

/// Distinguish causal execution progress from the periodic owner heartbeat.
///
/// `item/heartbeat` is emitted by a task that is waiting for a tool/provider
/// operation and therefore can continue indefinitely even when that operation
/// is stuck. It keeps the short idle lease alive, but must not defeat the
/// bounded recovery-episode watchdog. Runtime observations are handled by the
/// explicit CLI/native liveness paths. Confirmed external activity uses its
/// own activity kind and is therefore a causal progress frontier.
fn is_causal_recovery_progress(activity_kind: &str) -> bool {
    !activity_kind.starts_with("runtime/") && activity_kind != "item/heartbeat"
}

pub struct SupervisionAuditBatch {
    pub events: Vec<RecoveryCoordinatorEvent>,
    pub has_more: bool,
    pub errors: Vec<String>,
}

pub(crate) enum RecoveryTimeoutOutcome {
    NoActiveRecovery,
    Stale,
    Recorded(String, Vec<RecoveryCoordinatorEvent>),
}

type RecoveryListenerStarter =
    Arc<dyn Fn(String) -> BoxFuture<'static, std::result::Result<(), String>> + Send + Sync>;

#[derive(Debug, Clone, Copy)]
pub struct RecoveryPolicy {
    pub action: RecoveryAction,
    pub max_attempts: i64,
    pub base_backoff_secs: u64,
    pub max_wall_clock_secs: u64,
    pub no_progress_limit: i64,
}

#[derive(Debug, Clone)]
struct TimeoutRecoveryPolicyDecision {
    policy: RecoveryPolicy,
    policy_source: TimeoutRecoveryPolicySource,
    tool_snapshot: Option<ToolRecoveryPolicySnapshot>,
}

#[derive(Debug, Clone)]
struct RetainedProviderHistoryRow {
    sequence: i64,
    source: String,
    item_id: Option<String>,
    // Retained only so test fixtures can reinsert the original context rows.
    #[cfg(test)]
    tool_name: Option<String>,
    payload: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TimeoutRecoveryPolicySource {
    CliRuntimeBinding,
    ItemTypeRegistry,
    ToolItemSnapshot,
    ToolItemMissingSnapshot,
}

impl TimeoutRecoveryPolicySource {
    const fn as_str(self) -> &'static str {
        match self {
            Self::CliRuntimeBinding => "cli_runtime_binding",
            Self::ItemTypeRegistry => "item_type_registry",
            Self::ToolItemSnapshot => "tool_item_snapshot",
            Self::ToolItemMissingSnapshot => "tool_item_missing_snapshot",
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct ProviderRecoveryPolicy {
    pub action: RecoveryAction,
    pub max_attempts: i64,
    pub base_backoff_secs: u64,
    pub max_wall_clock_secs: u64,
    pub no_progress_limit: i64,
}

const fn non_retryable_provider_failure_policy() -> ProviderRecoveryPolicy {
    ProviderRecoveryPolicy {
        action: RecoveryAction::MarkFailed,
        max_attempts: 0,
        base_backoff_secs: 0,
        max_wall_clock_secs: 10,
        no_progress_limit: 0,
    }
}

#[derive(Debug, Clone)]
pub struct RecoveryPolicyRegistry {
    by_item_type: HashMap<TurnItemType, RecoveryPolicy>,
    by_provider_failure_class: HashMap<ProviderFailureClass, ProviderRecoveryPolicy>,
}

impl Default for RecoveryPolicyRegistry {
    fn default() -> Self {
        use RecoveryAction::*;
        use TurnItemType::*;

        let mut by_item_type = HashMap::new();
        by_item_type.insert(
            UserMessage,
            RecoveryPolicy {
                action: MarkFailed,
                max_attempts: 0,
                base_backoff_secs: 0,
                max_wall_clock_secs: 10,
                no_progress_limit: 0,
            },
        );
        by_item_type.insert(
            AgentMessage,
            RecoveryPolicy {
                action: RestartTurn,
                max_attempts: 2,
                base_backoff_secs: 2,
                max_wall_clock_secs: 120,
                no_progress_limit: 2,
            },
        );
        by_item_type.insert(
            Reasoning,
            RecoveryPolicy {
                action: RestartTurn,
                max_attempts: 2,
                base_backoff_secs: 2,
                max_wall_clock_secs: 120,
                no_progress_limit: 2,
            },
        );
        by_item_type.insert(
            SystemEvent,
            RecoveryPolicy {
                action: RetryWithBackoff,
                max_attempts: 2,
                base_backoff_secs: 1,
                max_wall_clock_secs: 90,
                no_progress_limit: 2,
            },
        );
        by_item_type.insert(
            CommandExecution,
            RecoveryPolicy {
                action: RetryAttempt,
                max_attempts: 3,
                base_backoff_secs: 2,
                max_wall_clock_secs: GatewayCommandExecutionTimeoutConfig::default()
                    .recovery_max_wall_clock_secs,
                no_progress_limit: 3,
            },
        );
        by_item_type.insert(
            FileChange,
            RecoveryPolicy {
                action: RetryAttempt,
                max_attempts: 2,
                base_backoff_secs: 2,
                max_wall_clock_secs: 180,
                no_progress_limit: 2,
            },
        );
        by_item_type.insert(
            WebSearch,
            RecoveryPolicy {
                action: RetryAttempt,
                max_attempts: 3,
                base_backoff_secs: 2,
                max_wall_clock_secs: 180,
                no_progress_limit: 3,
            },
        );
        by_item_type.insert(
            WebFetch,
            RecoveryPolicy {
                action: RetryAttempt,
                max_attempts: 3,
                base_backoff_secs: 2,
                max_wall_clock_secs: 240,
                no_progress_limit: 3,
            },
        );
        by_item_type.insert(
            Download,
            RecoveryPolicy {
                action: RetryAttempt,
                max_attempts: 3,
                base_backoff_secs: 2,
                max_wall_clock_secs: 600,
                no_progress_limit: 3,
            },
        );
        by_item_type.insert(
            DynamicToolCall,
            RecoveryPolicy {
                action: RetryAttempt,
                max_attempts: 2,
                base_backoff_secs: 2,
                max_wall_clock_secs: 300,
                no_progress_limit: 2,
            },
        );

        let mut by_provider_failure_class = HashMap::new();
        by_provider_failure_class.insert(
            ProviderFailureClass::NetworkTransient,
            ProviderRecoveryPolicy {
                action: RetryWithBackoff,
                max_attempts: 3,
                base_backoff_secs: 2,
                max_wall_clock_secs: TURN_RECOVERY_MAX_WALL_CLOCK_SECS,
                no_progress_limit: 3,
            },
        );
        by_provider_failure_class.insert(
            ProviderFailureClass::RateLimit,
            ProviderRecoveryPolicy {
                action: RetryWithBackoff,
                max_attempts: 4,
                base_backoff_secs: 3,
                max_wall_clock_secs: TURN_RECOVERY_MAX_WALL_CLOCK_SECS,
                no_progress_limit: 4,
            },
        );
        by_provider_failure_class.insert(
            ProviderFailureClass::Provider5xx,
            ProviderRecoveryPolicy {
                action: RetryWithBackoff,
                max_attempts: 3,
                base_backoff_secs: 2,
                max_wall_clock_secs: TURN_RECOVERY_MAX_WALL_CLOCK_SECS,
                no_progress_limit: 3,
            },
        );
        by_provider_failure_class.insert(
            ProviderFailureClass::AuthExpired,
            ProviderRecoveryPolicy {
                action: RefreshProviderAuth,
                max_attempts: 1,
                base_backoff_secs: 2,
                max_wall_clock_secs: 120,
                no_progress_limit: 1,
            },
        );
        by_provider_failure_class.insert(
            ProviderFailureClass::AuthOrPermission,
            ProviderRecoveryPolicy {
                action: RefreshProviderAuth,
                max_attempts: 1,
                base_backoff_secs: 2,
                max_wall_clock_secs: 60,
                no_progress_limit: 1,
            },
        );
        by_provider_failure_class.insert(
            ProviderFailureClass::ModelNotFound,
            ProviderRecoveryPolicy {
                action: BlockResumable,
                max_attempts: 0,
                base_backoff_secs: 0,
                max_wall_clock_secs: 10,
                no_progress_limit: 0,
            },
        );
        by_provider_failure_class.insert(
            ProviderFailureClass::PromptTooLong,
            ProviderRecoveryPolicy {
                action: CompactHistory,
                max_attempts: 1,
                base_backoff_secs: 1,
                max_wall_clock_secs: 900,
                no_progress_limit: 1,
            },
        );
        by_provider_failure_class.insert(
            ProviderFailureClass::ContextTooLarge,
            ProviderRecoveryPolicy {
                action: CompactHistory,
                max_attempts: 1,
                base_backoff_secs: 1,
                max_wall_clock_secs: 900,
                no_progress_limit: 1,
            },
        );
        for class in [
            ProviderFailureClass::UnsupportedStreaming,
            ProviderFailureClass::ResponseProtocol,
        ] {
            by_provider_failure_class.insert(
                class,
                ProviderRecoveryPolicy {
                    action: DisableStreaming,
                    max_attempts: 1,
                    base_backoff_secs: 1,
                    max_wall_clock_secs: 120,
                    no_progress_limit: 1,
                },
            );
        }
        by_provider_failure_class.insert(
            ProviderFailureClass::UnsupportedParameter,
            non_retryable_provider_failure_policy(),
        );
        by_provider_failure_class.insert(
            ProviderFailureClass::UnsupportedCapability,
            non_retryable_provider_failure_policy(),
        );
        by_provider_failure_class.insert(
            ProviderFailureClass::UnsupportedImageInput,
            ProviderRecoveryPolicy {
                action: DisableUnsupportedCapability,
                max_attempts: 1,
                base_backoff_secs: 1,
                max_wall_clock_secs: 60,
                no_progress_limit: 1,
            },
        );
        by_provider_failure_class.insert(
            ProviderFailureClass::UnsupportedToolCalling,
            ProviderRecoveryPolicy {
                action: DisableUnsupportedCapability,
                max_attempts: 1,
                base_backoff_secs: 1,
                max_wall_clock_secs: 60,
                no_progress_limit: 1,
            },
        );
        by_provider_failure_class.insert(
            ProviderFailureClass::MalformedProviderRequest,
            non_retryable_provider_failure_policy(),
        );
        by_provider_failure_class.insert(
            ProviderFailureClass::MaxOutputTokens,
            ProviderRecoveryPolicy {
                action: RetryWithBackoff,
                max_attempts: 2,
                base_backoff_secs: 1,
                max_wall_clock_secs: 90,
                no_progress_limit: 2,
            },
        );
        by_provider_failure_class.insert(
            ProviderFailureClass::StreamStall,
            ProviderRecoveryPolicy {
                action: RetryWithBackoff,
                max_attempts: 2,
                base_backoff_secs: 2,
                max_wall_clock_secs: 600,
                no_progress_limit: 2,
            },
        );
        by_provider_failure_class.insert(
            ProviderFailureClass::StreamTruncated,
            ProviderRecoveryPolicy {
                action: RetryWithBackoff,
                max_attempts: 2,
                base_backoff_secs: 2,
                max_wall_clock_secs: 600,
                no_progress_limit: 2,
            },
        );
        by_provider_failure_class.insert(
            ProviderFailureClass::EmptyResponse,
            ProviderRecoveryPolicy {
                action: RetryWithBackoff,
                max_attempts: 2,
                base_backoff_secs: 2,
                max_wall_clock_secs: 300,
                no_progress_limit: 2,
            },
        );
        by_provider_failure_class.insert(
            ProviderFailureClass::ProviderRejected,
            non_retryable_provider_failure_policy(),
        );
        by_provider_failure_class.insert(
            ProviderFailureClass::InvalidRequest,
            non_retryable_provider_failure_policy(),
        );
        by_provider_failure_class.insert(
            ProviderFailureClass::PermissionDenied,
            ProviderRecoveryPolicy {
                action: RefreshProviderAuth,
                max_attempts: 1,
                base_backoff_secs: 2,
                max_wall_clock_secs: 60,
                no_progress_limit: 1,
            },
        );
        by_provider_failure_class.insert(
            ProviderFailureClass::Unknown,
            non_retryable_provider_failure_policy(),
        );

        Self {
            by_item_type,
            by_provider_failure_class,
        }
    }
}

impl RecoveryPolicyRegistry {
    pub fn with_command_execution_timeout_config(
        command_execution_config: GatewayCommandExecutionTimeoutConfig,
    ) -> Self {
        let mut registry = Self::default();
        if let Some(policy) = registry
            .by_item_type
            .get_mut(&TurnItemType::CommandExecution)
        {
            policy.max_wall_clock_secs = command_execution_config.recovery_max_wall_clock_secs;
        }
        registry
    }
}

impl RecoveryPolicyRegistry {
    pub fn policy_for_item_type(&self, item_type: TurnItemType) -> RecoveryPolicy {
        self.by_item_type
            .get(&item_type)
            .copied()
            .unwrap_or(RecoveryPolicy {
                action: RecoveryAction::RetryAttempt,
                max_attempts: 2,
                base_backoff_secs: 2,
                max_wall_clock_secs: 120,
                no_progress_limit: 2,
            })
    }

    pub fn policy_for_provider_failure(
        &self,
        class: ProviderFailureClass,
    ) -> ProviderRecoveryPolicy {
        self.by_provider_failure_class
            .get(&class)
            .copied()
            .unwrap_or_else(non_retryable_provider_failure_policy)
    }
}

#[derive(Debug, Clone)]
pub struct ProviderFailureCandidate {
    pub turn_id: String,
    pub item_id: String,
    pub item_type: TurnItemType,
    pub failure: ProviderFailureDetails,
}

#[derive(Debug, Clone)]
pub struct RuntimeFailureCandidate {
    pub turn_id: String,
    pub item_id: String,
    pub item_type: TurnItemType,
    pub trigger: RecoveryTrigger,
    pub action: RecoveryAction,
    pub reason: String,
    pub base_backoff_secs: u64,
    pub max_attempts: i64,
    pub max_wall_clock_secs: u64,
    pub no_progress_limit: i64,
    pub metadata: ToolMetadata,
}

#[derive(Clone, Default)]
struct OrphanExecutionScan {
    upper: Option<String>,
    foreign_after: Option<String>,
    owned_after: Option<String>,
    complete: [bool; 2],
}

#[derive(Clone)]
pub struct RecoveryCoordinator {
    crud_store: Arc<CrudStore>,
    agent_manager: Arc<AgentManager>,
    policy_registry: RecoveryPolicyRegistry,
    tool_loop_config: ToolLoopConfig,
    authorization_invalidation_hub: Arc<crate::authorization::AuthorizationInvalidationHub>,
    execution_leases: Arc<crate::authorization::ExecutionLeaseRegistry>,
    turn_execution_owner_id: Arc<str>,
    listener_starter: Arc<RwLock<Option<RecoveryListenerStarter>>>,
    plugin_launch_locks: Option<crate::message::packages::PluginMutationLocks>,
    active_scan: Arc<tokio::sync::Mutex<(Option<String>, Option<String>)>>,
    orphan_scan: Arc<tokio::sync::Mutex<OrphanExecutionScan>>,
    terminal_scan: Arc<tokio::sync::Mutex<(Option<String>, Option<String>)>>,
    timeout_backfill_scan: Arc<tokio::sync::Mutex<(Option<String>, Option<String>)>>,
    supervision_done: Arc<tokio::sync::Mutex<[bool; 4]>>,
}

#[derive(Debug, Clone)]
pub struct RecoveryTerminalOutcome {
    pub job_id: String,
    pub turn_id: String,
    pub item_id: String,
    pub item_type: TurnItemType,
    pub attempt_number: u32,
    pub status: RecoveryJobStatus,
    pub error_message: String,
}

#[derive(Debug, Clone)]
pub enum RecoveryJobEnqueueOutcome {
    Created(RecoveryJobRecord),
    Reused(RecoveryJobRecord),
}

impl From<AtomicRecoveryJobEnqueueOutcome> for RecoveryJobEnqueueOutcome {
    fn from(outcome: AtomicRecoveryJobEnqueueOutcome) -> Self {
        match outcome {
            AtomicRecoveryJobEnqueueOutcome::Created(job) => Self::Created(job),
            AtomicRecoveryJobEnqueueOutcome::Reused(job) => Self::Reused(job),
        }
    }
}

impl RecoveryJobEnqueueOutcome {
    pub fn job(&self) -> &RecoveryJobRecord {
        match self {
            Self::Created(job) | Self::Reused(job) => job,
        }
    }

    pub fn into_job(self) -> RecoveryJobRecord {
        match self {
            Self::Created(job) | Self::Reused(job) => job,
        }
    }

    pub fn is_created(&self) -> bool {
        matches!(self, Self::Created(_))
    }

    pub fn next_attempt_number(&self) -> u32 {
        attempt_number_for_job(self.job())
    }
}

#[derive(Debug, Clone)]
pub enum RecoveryCoordinatorEvent {
    RecoveryOpened {
        job_id: String,
        turn_id: String,
        item_id: String,
        item_type: TurnItemType,
        trigger: RecoveryTrigger,
        action: RecoveryAction,
        attempt_number: u32,
    },
    RecoveryAttached {
        job_id: String,
        turn_id: String,
        item_id: String,
        item_type: TurnItemType,
        recovery_item_id: String,
        recovery_item_type: TurnItemType,
        trigger: RecoveryTrigger,
        action: RecoveryAction,
        existing_status: RecoveryJobStatus,
        next_attempt_number: u32,
    },
    RetryScheduled {
        job_id: String,
        turn_id: String,
        item_id: String,
        item_type: TurnItemType,
        attempt_number: u32,
        next_run_at_unix: i64,
        reason: Option<String>,
    },
    RetryAttemptStarted {
        job_id: String,
        turn_id: String,
        item_id: String,
        item_type: TurnItemType,
        attempt_number: u32,
    },
    CliRuntimeRetryAttemptRequested(Box<CliRuntimeRecoveryAttemptRequest>),
    CliRuntimeTerminalReconciliationRequested(Box<CliRuntimeTerminalReconciliationRequest>),
    RecoverySucceeded {
        job_id: String,
        turn_id: String,
        item_id: String,
        item_type: TurnItemType,
        attempt_number: u32,
    },
    RecoveryBlocked {
        job_id: String,
        turn_id: String,
        reason: String,
    },
    RecoveryExhausted(RecoveryTerminalOutcome),
}

#[derive(Debug, Clone)]
pub struct CliRuntimeRecoveryAttemptRequest {
    pub job_id: String,
    pub recovery_attempt_id: String,
    pub turn_id: String,
    pub item_id: String,
    pub item_type: TurnItemType,
    pub attempt_number: u32,
    pub execution_window_index: u32,
    pub previous_failure_reason: String,
    pub binding: pioneer_crud::CliRuntimeTurnBindingRecord,
}

#[derive(Debug, Clone)]
pub struct CliRuntimeTerminalReconciliationRequest {
    pub job_id: String,
    pub recovery_attempt_id: String,
    pub turn_id: String,
    pub binding: pioneer_crud::CliRuntimeTurnBindingRecord,
}

#[derive(Debug, Default, Clone)]
struct RecoveryAttemptPlan {
    force_non_stream: bool,
    disable_tool_calling: bool,
    disable_image_input: bool,
    refresh_provider_auth: bool,
    compact_history: bool,
    continue_generation: bool,
    model_override: Option<String>,
    terminal_reason: Option<String>,
}

#[derive(Debug)]
enum RestoredRecoveryTurnRequestLookup {
    Available(RestoredRecoveryTurnRequest),
    Unavailable(RestoredRecoveryTurnUnavailable),
}

#[cfg(test)]
impl RestoredRecoveryTurnRequestLookup {
    fn into_available(self) -> Option<RestoredRecoveryTurnRequest> {
        match self {
            Self::Available(request) => Some(request),
            Self::Unavailable(_) => None,
        }
    }
}

#[derive(Debug)]
enum RestoredRecoveryTurnUnavailable {
    TurnNotFound,
    TurnNotInProgress,
    MissingRuntimeSnapshot,
    MissingExecutionSecuritySnapshot,
    SnapshotMismatch,
    SnapshotInvalid {
        error: String,
    },
    ExecutionWindowContinuationBlocked {
        reason: String,
        stop_reason: Option<pioneer_protocol::RecoveryStopReason>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ExecutionWindowContinuationAdmission {
    Open {
        window_index: u32,
    },
    Block {
        total_windows: u32,
        reason: String,
        stop_reason: Option<pioneer_protocol::RecoveryStopReason>,
    },
}

impl RestoredRecoveryTurnUnavailable {
    fn lost_loop_block_reason(&self) -> Option<String> {
        match self {
            Self::MissingRuntimeSnapshot => Some(
                "cannot restore recovery after agent loop loss because durable turn runtime snapshot is missing"
                    .to_owned(),
            ),
            Self::MissingExecutionSecuritySnapshot => Some(
                "cannot restore recovery after agent loop loss because durable turn execution security snapshot is missing"
                    .to_owned(),
            ),
            Self::SnapshotMismatch => Some(
                "cannot restore recovery after agent loop loss because durable turn runtime snapshot does not match the turn"
                    .to_owned(),
            ),
            Self::SnapshotInvalid { error } => Some(format!(
                "cannot restore recovery after agent loop loss because durable turn runtime snapshot is invalid: {error}"
            )),
            Self::ExecutionWindowContinuationBlocked { reason, .. } => Some(reason.clone()),
            Self::TurnNotFound | Self::TurnNotInProgress => None,
        }
    }
}

fn execution_window_limit_reason(total_windows: u32, max_windows_per_turn: u32) -> String {
    format!(
        "max execution windows per turn reached: limit={max_windows_per_turn}, observed={total_windows}"
    )
}

fn execution_window_no_progress_reason(limit: u32, observed: u32) -> String {
    format!(
        "max_consecutive_no_progress_windows reached: limit={limit}, observed={observed}; automatic recovery stopped because consecutive execution windows produced no durable agent round or tool result"
    )
}

fn finish_recovery_phases(
    events: Vec<RecoveryCoordinatorEvent>,
    errors: Vec<String>,
) -> Result<Vec<RecoveryCoordinatorEvent>> {
    if events.is_empty() && !errors.is_empty() {
        bail!("recovery coordinator phases failed: {}", errors.join("; "));
    }
    Ok(events)
}

impl RecoveryCoordinator {
    pub fn new(
        crud_store: Arc<CrudStore>,
        agent_manager: Arc<AgentManager>,
        _provider_registry: Arc<ProviderRegistry>,
        policy_registry: RecoveryPolicyRegistry,
        tool_loop_config: ToolLoopConfig,
    ) -> Self {
        let authorization_invalidation_hub = Arc::new(
            crate::authorization::AuthorizationInvalidationHub::durable(crud_store.clone()),
        );
        Self {
            crud_store,
            agent_manager,
            policy_registry,
            tool_loop_config,
            authorization_invalidation_hub,
            execution_leases: Arc::new(crate::authorization::ExecutionLeaseRegistry::default()),
            turn_execution_owner_id: format!(
                "gateway-turn-owner-{}",
                generate_id(RECOVERY_ATTEMPT_ID_LEN)
            )
            .into(),
            listener_starter: Arc::new(RwLock::new(None)),
            plugin_launch_locks: None,
            active_scan: Default::default(),
            orphan_scan: Default::default(),
            terminal_scan: Default::default(),
            timeout_backfill_scan: Default::default(),
            supervision_done: Default::default(),
        }
    }

    pub(crate) fn with_plugin_launch_locks(
        mut self,
        locks: crate::message::packages::PluginMutationLocks,
    ) -> Self {
        self.plugin_launch_locks = Some(locks);
        self
    }
    pub(crate) async fn acquire_plugin_recovery_admission(
        &self,
        workspace: &str,
        turn: &str,
    ) -> Result<Vec<tokio::sync::OwnedMutexGuard<()>>> {
        let Some(locks) = &self.plugin_launch_locks else {
            anyhow::ensure!(
                self.crud_store.get_plugin_selection(turn).await?.is_none(),
                "plugin recovery admission is unavailable"
            );
            return Ok(Vec::new());
        };
        crate::message::packages::acquire_plugin_launch_admission(
            &self.crud_store,
            locks,
            workspace,
            turn,
        )
        .await
    }

    pub(crate) fn with_crud_store(&self, crud_store: Arc<CrudStore>) -> Self {
        let mut scoped = self.clone();
        scoped.crud_store = crud_store;
        scoped
    }

    pub(crate) async fn set_listener_starter(&self, starter: RecoveryListenerStarter) {
        *self.listener_starter.write().await = Some(starter);
    }

    async fn ensure_recovery_listener(&self, thread_id: &str) -> Result<(), AgentControlError> {
        let starter = self.listener_starter.read().await.clone().ok_or_else(|| {
            AgentControlError::Internal(
                "native recovery durable listener is not configured".to_owned(),
            )
        })?;
        starter(thread_id.to_owned())
            .await
            .map_err(AgentControlError::Internal)
    }

    pub(crate) fn with_authorization_invalidation_hub(
        mut self,
        hub: Arc<crate::authorization::AuthorizationInvalidationHub>,
    ) -> Self {
        self.authorization_invalidation_hub = hub;
        self
    }

    pub(crate) fn with_execution_leases(
        mut self,
        execution_leases: Arc<crate::authorization::ExecutionLeaseRegistry>,
    ) -> Self {
        self.execution_leases = execution_leases;
        self
    }

    pub(crate) fn with_turn_execution_owner_id(mut self, owner_id: Arc<str>) -> Self {
        self.turn_execution_owner_id = owner_id;
        self
    }

    fn provider_recovery_policy(&self, failure: &ProviderFailureDetails) -> ProviderRecoveryPolicy {
        if failure.http_status == Some(403) {
            // A confirmed provider HTTP response takes precedence over the
            // classification hint. Reuse the bounded unchanged-request retry
            // profile without rewriting the original diagnostic class/hint.
            return self
                .policy_registry
                .policy_for_provider_failure(ProviderFailureClass::NetworkTransient);
        }
        if failure.class == ProviderFailureClass::ResponseProtocol
            && (failure.transport != pioneer_protocol::ProviderTransportKind::Stream
                || !matches!(
                    failure.stage,
                    ProviderFailureStage::MidStream | ProviderFailureStage::Finalize
                ))
        {
            return non_retryable_provider_failure_policy();
        }
        if !failure.is_recoverable_hint {
            return non_retryable_provider_failure_policy();
        }
        self.policy_registry
            .policy_for_provider_failure(failure.class)
    }

    pub async fn enqueue_timeout_job(
        &self,
        candidate: &TimeoutCandidate,
        now_unix: i64,
    ) -> Result<RecoveryJobEnqueueOutcome> {
        let decision = self.policy_for_timeout_candidate(candidate).await?;
        let policy = decision.policy;

        let mut snapshot = serde_json::json!({
            "source": "timeout",
            "policy_source": decision.policy_source.as_str(),
            "item_type": format!("{:?}", candidate.item_type),
            "timeout_reason": format!("{:?}", candidate.timeout_reason),
            "action": policy_action_name(policy.action),
            "base_backoff_secs": policy.base_backoff_secs,
            "max_attempts": policy.max_attempts,
            "max_wall_clock_secs": policy.max_wall_clock_secs,
            "no_progress_limit": policy.no_progress_limit,
        });

        if let Some(tool_snapshot) = decision.tool_snapshot {
            snapshot["retry_class"] =
                serde_json::json!(tool_retry_class_name(tool_snapshot.retry_class));
            snapshot["idempotency_mode"] =
                serde_json::json!(tool_idempotency_mode_name(tool_snapshot.idempotency_mode));
            snapshot["can_resume"] = serde_json::json!(tool_snapshot.can_resume);
            snapshot["tool_recovery_policy"] =
                serde_json::to_value(tool_snapshot).unwrap_or_else(|_| serde_json::json!({}));
        }

        let outcome: RecoveryJobEnqueueOutcome = self
            .crud_store
            .enqueue_recovery_job_if_no_unresolved(
                candidate.turn_id.clone(),
                candidate.item_id.clone(),
                candidate.item_type,
                Some(candidate.attempt_id.clone()),
                RecoveryTrigger::Timeout,
                policy.action,
                Some(format!(
                    "attempt {} timed out with {:?}",
                    candidate.attempt_number, candidate.timeout_reason
                )),
                None,
                None,
                None,
                0,
                policy.max_attempts,
                snapshot.clone(),
                snapshot,
                now_unix,
            )
            .await?
            .into();

        let _ = self
            .crud_store
            .mark_attempt_recovery_action(
                candidate.attempt_id.as_str(),
                outcome.job().action,
                now_unix,
            )
            .await?;

        Ok(outcome)
    }

    pub async fn enqueue_provider_failure_job(
        &self,
        candidate: &ProviderFailureCandidate,
        now_unix: i64,
    ) -> Result<RecoveryJobEnqueueOutcome> {
        let provider_policy = self.provider_recovery_policy(&candidate.failure);

        // TODO(fallback_model): persist configured fallback model into provider snapshot,
        // so model-not-found recovery can use deterministic provider-specific fallback first.
        let snapshot = serde_json::json!({
            "source": "provider_error",
            "provider": candidate.failure.provider,
            "model": candidate.failure.model,
            "transport": candidate.failure.transport,
            "class": candidate.failure.class,
            "stage": candidate.failure.stage,
            "base_backoff_secs": provider_policy.base_backoff_secs,
            "max_attempts": provider_policy.max_attempts,
            "max_wall_clock_secs": provider_policy.max_wall_clock_secs,
            "no_progress_limit": provider_policy.no_progress_limit,
            "is_recoverable_hint": candidate.failure.is_recoverable_hint,
        });

        let outcome = self
            .crud_store
            .enqueue_recovery_job_with_diagnostic_if_no_unresolved(
                candidate.turn_id.clone(),
                candidate.item_id.clone(),
                candidate.item_type,
                None,
                RecoveryTrigger::ProviderError,
                provider_policy.action,
                candidate.failure.message.clone(),
                Some(candidate.failure.class),
                Some(candidate.failure.stage),
                candidate
                    .failure
                    .retry_after_ms
                    .map(|value| i64::try_from(value).unwrap_or(i64::MAX)),
                0,
                provider_policy.max_attempts,
                snapshot.clone(),
                snapshot,
                Some(pioneer_protocol::RecoveryDiagnostic::provider(
                    &candidate.failure,
                )),
                now_unix,
            )
            .await?;
        Ok(outcome.into())
    }

    pub async fn enqueue_runtime_failure_job(
        &self,
        candidate: &RuntimeFailureCandidate,
        now_unix: i64,
    ) -> Result<RecoveryJobEnqueueOutcome> {
        let mut snapshot = serde_json::json!({
            "source": "runtime_failure",
            "trigger": recovery_trigger_name(candidate.trigger),
            "action": policy_action_name(candidate.action),
            "base_backoff_secs": candidate.base_backoff_secs,
            "max_attempts": candidate.max_attempts,
            "max_wall_clock_secs": candidate.max_wall_clock_secs,
            "no_progress_limit": candidate.no_progress_limit,
        });

        if let serde_json::Value::Object(snapshot_object) = &mut snapshot {
            snapshot_object.insert("metadata".to_owned(), candidate.metadata.to_json());
        }

        let outcome = self
            .crud_store
            .enqueue_recovery_job_if_no_unresolved(
                candidate.turn_id.clone(),
                candidate.item_id.clone(),
                candidate.item_type,
                None,
                candidate.trigger,
                candidate.action,
                Some(candidate.reason.clone()),
                None,
                None,
                None,
                0,
                candidate.max_attempts,
                snapshot.clone(),
                snapshot,
                now_unix,
            )
            .await?;
        Ok(outcome.into())
    }

    pub async fn record_recovery_provider_failure(
        &self,
        recovery_job_id: &str,
        recovery_attempt_id: &str,
        failure: ProviderFailureDetails,
        now_unix: i64,
        accepted_cli_outcome: Option<&pioneer_protocol::CliRuntimeBlockedTurnGuard>,
    ) -> Result<Vec<RecoveryCoordinatorEvent>> {
        let Some(job) = self.crud_store.get_recovery_job(recovery_job_id).await? else {
            return Ok(Vec::new());
        };

        if job.status != RecoveryJobStatus::Active
            || job.active_attempt_id.as_deref() != Some(recovery_attempt_id)
        {
            return Ok(Vec::new());
        }

        if self.provider_recovery_policy(&failure).action == RecoveryAction::MarkFailed
            || failure.class == ProviderFailureClass::ResponseProtocol
        {
            // A running recovery has a fixed policy and budget. A protocol
            // failure here must not start another stream under the old policy.
            return self
                .terminalize_active_non_retryable_provider_failure(
                    job,
                    recovery_attempt_id,
                    failure,
                    now_unix,
                    accepted_cli_outcome,
                )
                .await;
        }

        let diagnostic = pioneer_protocol::RecoveryDiagnostic::provider(&failure);
        self.record_active_recovery_failure(
            job,
            recovery_attempt_id,
            failure.message,
            failure.retry_after_ms,
            Some(diagnostic),
            now_unix,
            accepted_cli_outcome,
        )
        .await
    }

    async fn terminalize_active_non_retryable_provider_failure(
        &self,
        job: RecoveryJobRecord,
        recovery_attempt_id: &str,
        failure: ProviderFailureDetails,
        now_unix: i64,
        accepted_cli_outcome: Option<&pioneer_protocol::CliRuntimeBlockedTurnGuard>,
    ) -> Result<Vec<RecoveryCoordinatorEvent>> {
        let mut diagnostic = pioneer_protocol::RecoveryDiagnostic::provider(&failure);
        diagnostic.stop_reason = Some(pioneer_protocol::RecoveryStopReason::PolicyRejected);
        let message = diagnostic.public_message();
        let attempt_number = attempt_number_for_job(&job);
        if !self
            .crud_store
            .mark_recovery_job_terminal_after_attempt_with_diagnostic(
                job.id.as_str(),
                recovery_attempt_id,
                RecoveryJobStatus::Failed,
                Some(message.clone()),
                Some(diagnostic),
                now_unix,
                accepted_cli_outcome,
            )
            .await?
        {
            return Ok(Vec::new());
        }

        self.cancel_other_open_jobs_after_terminal_recovery(
            job.turn_id.as_str(),
            job.id.as_str(),
            now_unix,
        )
        .await?;

        Ok(vec![RecoveryCoordinatorEvent::RecoveryExhausted(
            RecoveryTerminalOutcome {
                job_id: job.id,
                turn_id: job.turn_id,
                item_id: job.item_id,
                item_type: job.item_type,
                attempt_number,
                status: RecoveryJobStatus::Failed,
                error_message: message,
            },
        )])
    }

    pub async fn record_cli_runtime_attempt_failure(
        &self,
        recovery_job_id: &str,
        recovery_attempt_id: &str,
        failure_message: String,
        now_unix: i64,
        accepted_cli_outcome: Option<&pioneer_protocol::CliRuntimeBlockedTurnGuard>,
    ) -> Result<Vec<RecoveryCoordinatorEvent>> {
        let Some(job) = self.crud_store.get_recovery_job(recovery_job_id).await? else {
            return Ok(Vec::new());
        };
        if job.status != RecoveryJobStatus::Active
            || job.active_attempt_id.as_deref() != Some(recovery_attempt_id)
        {
            return Ok(Vec::new());
        }

        self.record_active_recovery_failure(
            job,
            recovery_attempt_id,
            Some(failure_message),
            None,
            None,
            now_unix,
            accepted_cli_outcome,
        )
        .await
    }

    /// Requeues an observation/restart attempt without consuming the retry or
    /// no-progress budgets. Runtime unavailability is absence of evidence, not
    /// a failed execution attempt; the Turn hard deadline remains the terminal
    /// safety boundary.
    pub async fn defer_cli_runtime_attempt_unavailable(
        &self,
        recovery_job_id: &str,
        recovery_attempt_id: &str,
        diagnostic: String,
        now_unix: i64,
    ) -> Result<Vec<RecoveryCoordinatorEvent>> {
        const UNAVAILABLE_RECHECK_SECS: i64 = 5;

        let Some(job) = self.crud_store.get_recovery_job(recovery_job_id).await? else {
            return Ok(Vec::new());
        };
        if job.status != RecoveryJobStatus::Active
            || job.active_attempt_id.as_deref() != Some(recovery_attempt_id)
        {
            return Ok(Vec::new());
        }

        let next_run_at_unix = now_unix.saturating_add(UNAVAILABLE_RECHECK_SECS);
        if !self
            .crud_store
            .defer_active_recovery_job(
                job.id.as_str(),
                recovery_attempt_id,
                next_run_at_unix,
                Some(diagnostic),
                now_unix,
            )
            .await?
        {
            return Ok(Vec::new());
        }

        // The durable Pending transition is the retry schedule. Do not emit a
        // RetryScheduled product event for each availability probe: repeated
        // process restarts may last a long time and must not grow Turn history.
        Ok(Vec::new())
    }

    pub(crate) async fn record_recovery_timeout_failure(
        &self,
        candidate: &TimeoutCandidate,
        now_unix: i64,
    ) -> Result<RecoveryTimeoutOutcome> {
        let jobs = self
            .crud_store
            .find_recovery_jobs_by_turn_and_status(
                candidate.turn_id.as_str(),
                RecoveryJobStatus::Active,
            )
            .await?;
        let Some(job) = jobs.into_iter().next() else {
            return Ok(RecoveryTimeoutOutcome::NoActiveRecovery);
        };
        let start_sequence = job.policy_snapshot["active_attempt_start_sequence"].as_i64();
        // Activation captures the durable stream frontier under the same
        // writer as the attempt ID. Backfill uses the original item sequence.
        let Some(active_attempt_id) = job.active_attempt_id.clone().filter(|_| {
            start_sequence
                .zip(candidate.started_event_sequence)
                .is_some_and(|(frontier, item)| item > frontier)
        }) else {
            let _ = self
                .crud_store
                .suppress_timeout_candidate_recovery(
                    candidate,
                    "outside_active_recovery_attempt",
                    serde_json::json!({
                        "active_attempt_start_sequence": start_sequence,
                        "item_started_event_sequence": candidate.started_event_sequence,
                    }),
                    now_unix,
                )
                .await?;
            return Ok(RecoveryTimeoutOutcome::Stale);
        };

        let recovery_job_id = job.id.clone();
        let _ = self
            .crud_store
            .mark_attempt_recovery_action(candidate.attempt_id.as_str(), job.action, now_unix)
            .await?;
        let message = Some(format!(
            "recovery attempt timed out with {:?}",
            candidate.timeout_reason
        ));
        let events = self
            .record_active_recovery_failure(
                job,
                &active_attempt_id,
                message,
                None,
                None,
                now_unix,
                None,
            )
            .await?;
        // The active-attempt CAS may have lost to a newer attempt.
        if events.is_empty() {
            return Ok(RecoveryTimeoutOutcome::Stale);
        }
        Ok(RecoveryTimeoutOutcome::Recorded(recovery_job_id, events))
    }

    async fn record_active_recovery_failure(
        &self,
        job: RecoveryJobRecord,
        active_attempt_id: &str,
        failure_message: Option<String>,
        retry_after_ms: Option<u64>,
        diagnostic: Option<pioneer_protocol::RecoveryDiagnostic>,
        now_unix: i64,
        accepted_cli_outcome: Option<&pioneer_protocol::CliRuntimeBlockedTurnGuard>,
    ) -> Result<Vec<RecoveryCoordinatorEvent>> {
        self.record_active_recovery_failure_with_native_source(
            job,
            active_attempt_id,
            failure_message,
            retry_after_ms,
            diagnostic,
            now_unix,
            accepted_cli_outcome,
            None,
        )
        .await
    }

    pub(crate) async fn record_native_recovery_start_failure(
        &self,
        execution: &TurnExecutionRecord,
        recovery: &RecoveryAttemptContext,
        failure_message: String,
        now_unix: i64,
    ) -> Result<Vec<RecoveryCoordinatorEvent>> {
        let Some(job) = self.crud_store.get_recovery_job(&recovery.job_id).await? else {
            return Ok(Vec::new());
        };
        if job.turn_id != execution.turn_id
            || job.status != RecoveryJobStatus::Active
            || job.active_attempt_id.as_deref() != Some(recovery.attempt_id.as_str())
            || execution.owner_id != self.turn_execution_owner_id.as_ref()
        {
            return Ok(Vec::new());
        }
        self.record_active_recovery_failure_with_native_source(
            job,
            &recovery.attempt_id,
            Some(failure_message),
            None,
            None,
            now_unix,
            None,
            Some(execution),
        )
        .await
    }

    async fn record_active_recovery_failure_with_native_source(
        &self,
        job: RecoveryJobRecord,
        active_attempt_id: &str,
        failure_message: Option<String>,
        retry_after_ms: Option<u64>,
        diagnostic: Option<pioneer_protocol::RecoveryDiagnostic>,
        now_unix: i64,
        accepted_cli_outcome: Option<&pioneer_protocol::CliRuntimeBlockedTurnGuard>,
        native_source: Option<&TurnExecutionRecord>,
    ) -> Result<Vec<RecoveryCoordinatorEvent>> {
        let policy = self.policy_for_recovery_job(&job).await?;
        let attempt_number = attempt_number_for_job(&job);
        let consumed_run_count = job.run_count.saturating_add(1);
        let wall_clock_exceeded = i64::try_from(policy.max_wall_clock_secs)
            .ok()
            .is_some_and(|limit| now_unix.saturating_sub(job.scheduled_at_unix) > limit);
        let no_progress_exceeded =
            policy.no_progress_limit >= 0 && consumed_run_count >= policy.no_progress_limit;
        let attempts_exhausted =
            policy.max_attempts >= 0 && consumed_run_count >= policy.max_attempts;

        if wall_clock_exceeded || no_progress_exceeded || attempts_exhausted {
            let stop_reason = budget_stop_reason(wall_clock_exceeded, attempts_exhausted);
            let mut diagnostic = diagnostic
                .or_else(|| job.diagnostic.clone())
                .unwrap_or_default();
            diagnostic.stop_reason = Some(stop_reason);
            let message = diagnostic.public_message();

            let last_error = failure_message
                .clone()
                .map(|detail| format!("{message}: {detail}"))
                .unwrap_or_else(|| message.clone());

            let applied = if let Some(execution) = native_source {
                self.crud_store
                    .record_native_recovery_start_failure_owned(
                        execution,
                        &RecoveryAttemptContext {
                            job_id: job.id.clone(),
                            attempt_id: active_attempt_id.to_owned(),
                        },
                        RecoveryJobStatus::Exhausted,
                        None,
                        Some(last_error),
                        Some(diagnostic),
                        now_unix,
                    )
                    .await?
            } else {
                self.crud_store
                    .mark_recovery_job_terminal_after_attempt_with_diagnostic(
                        job.id.as_str(),
                        active_attempt_id,
                        RecoveryJobStatus::Exhausted,
                        Some(last_error),
                        Some(diagnostic),
                        now_unix,
                        accepted_cli_outcome,
                    )
                    .await?
            };
            if applied {
                self.cancel_other_open_jobs_after_terminal_recovery(
                    job.turn_id.as_str(),
                    job.id.as_str(),
                    now_unix,
                )
                .await?;
                return Ok(vec![RecoveryCoordinatorEvent::RecoveryExhausted(
                    RecoveryTerminalOutcome {
                        job_id: job.id,
                        turn_id: job.turn_id,
                        item_id: job.item_id,
                        item_type: job.item_type,
                        attempt_number,
                        status: RecoveryJobStatus::Exhausted,
                        error_message: message,
                    },
                )]);
            }

            return Ok(Vec::new());
        }

        let next_run_at_unix = backoff_deadline(
            now_unix,
            policy.base_backoff_secs,
            job.run_count,
            job.id.as_str(),
            retry_after_ms.map(|value| i64::try_from(value).unwrap_or(i64::MAX)),
        );
        let budget_origin_after_cooldown_unix = retry_after_ms.map(|_| {
            let consumed_wall_clock_secs = now_unix.saturating_sub(job.scheduled_at_unix).max(0);
            next_run_at_unix.saturating_sub(consumed_wall_clock_secs)
        });
        let reason = failure_message;
        let applied = if let Some(execution) = native_source {
            self.crud_store
                .record_native_recovery_start_failure_owned(
                    execution,
                    &RecoveryAttemptContext {
                        job_id: job.id.clone(),
                        attempt_id: active_attempt_id.to_owned(),
                    },
                    RecoveryJobStatus::Pending,
                    Some(next_run_at_unix),
                    reason.clone(),
                    diagnostic,
                    now_unix,
                )
                .await?
        } else {
            self.crud_store
                .mark_recovery_job_retrying_with_diagnostic(
                    job.id.as_str(),
                    active_attempt_id,
                    next_run_at_unix,
                    budget_origin_after_cooldown_unix,
                    reason.clone(),
                    diagnostic,
                    now_unix,
                    accepted_cli_outcome,
                )
                .await?
        };
        if applied {
            let next_attempt_number = attempt_number.saturating_add(1);
            return Ok(vec![RecoveryCoordinatorEvent::RetryScheduled {
                job_id: job.id,
                turn_id: job.turn_id,
                item_id: job.item_id,
                item_type: job.item_type,
                attempt_number: next_attempt_number,
                next_run_at_unix,
                reason,
            }]);
        }

        Ok(Vec::new())
    }

    pub async fn complete_active_recovery_for_turn(
        &self,
        turn_id: &str,
        recovery: Option<&RecoveryAttemptContext>,
        now_unix: i64,
    ) -> Result<Vec<RecoveryCoordinatorEvent>> {
        self.complete_active_recovery_with_cancel_reason(
            turn_id,
            recovery,
            now_unix,
            "turn finished; pending recovery jobs cancelled",
        )
        .await
    }

    async fn complete_active_recovery_with_cancel_reason(
        &self,
        turn_id: &str,
        recovery: Option<&RecoveryAttemptContext>,
        now_unix: i64,
        cancel_reason: &str,
    ) -> Result<Vec<RecoveryCoordinatorEvent>> {
        let jobs = if let Some(recovery) = recovery {
            self.crud_store
                .get_recovery_job(recovery.job_id.as_str())
                .await?
                .filter(|job| job.turn_id == turn_id)
                .filter(|job| job.status == RecoveryJobStatus::Active)
                .filter(|job| {
                    job.active_attempt_id.as_deref() == Some(recovery.attempt_id.as_str())
                })
                .into_iter()
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        let mut events = Vec::new();
        let mut completed_job_id = None;

        for job in jobs {
            let Some(active_attempt_id) = job.active_attempt_id.clone() else {
                continue;
            };
            let attempt_number = attempt_number_for_job(&job);
            if self
                .crud_store
                .mark_recovery_job_terminal_after_attempt(
                    job.id.as_str(),
                    active_attempt_id.as_str(),
                    RecoveryJobStatus::Succeeded,
                    None,
                    now_unix,
                )
                .await?
            {
                completed_job_id = Some(job.id.clone());
                events.push(RecoveryCoordinatorEvent::RecoverySucceeded {
                    job_id: job.id,
                    turn_id: job.turn_id,
                    item_id: job.item_id,
                    item_type: job.item_type,
                    attempt_number,
                });
            }
        }

        if recovery.is_none() || completed_job_id.is_some() {
            let _ = self
                .crud_store
                .cancel_open_recovery_jobs_for_turn(
                    turn_id,
                    completed_job_id.as_deref(),
                    Some(cancel_reason.to_owned()),
                    now_unix,
                )
                .await?;
        }

        Ok(events)
    }

    pub async fn succeed_active_recovery_attempt(
        &self,
        turn_id: &str,
        recovery: &RecoveryAttemptContext,
        now_unix: i64,
    ) -> Result<Vec<RecoveryCoordinatorEvent>> {
        self.complete_active_recovery_with_cancel_reason(
            turn_id,
            Some(recovery),
            now_unix,
            "recovery attempt succeeded; pending recovery jobs cancelled",
        )
        .await
    }

    pub async fn fail_active_recoveries_for_turn(
        &self,
        turn_id: &str,
        recovery: Option<&RecoveryAttemptContext>,
        error_message: &str,
        now_unix: i64,
    ) -> Result<Vec<RecoveryCoordinatorEvent>> {
        self.fail_active_recoveries_for_turn_with_cancel_reason(
            turn_id,
            recovery,
            error_message,
            now_unix,
            "turn failed; pending recovery jobs cancelled",
        )
        .await
    }

    pub async fn block_active_recoveries_for_turn(
        &self,
        turn_id: &str,
        recovery: Option<&RecoveryAttemptContext>,
        error_message: &str,
        now_unix: i64,
    ) -> Result<Vec<RecoveryCoordinatorEvent>> {
        self.block_active_recoveries_for_turn_if_owned(turn_id, recovery, error_message, now_unix)
            .await?;
        Ok(Vec::new())
    }

    pub async fn block_active_recoveries_for_turn_if_owned(
        &self,
        turn_id: &str,
        recovery: Option<&RecoveryAttemptContext>,
        error_message: &str,
        now_unix: i64,
    ) -> Result<bool> {
        let jobs = if let Some(recovery) = recovery {
            self.crud_store
                .get_recovery_job(recovery.job_id.as_str())
                .await?
                .filter(|job| job.turn_id == turn_id)
                .filter(|job| job.status == RecoveryJobStatus::Active)
                .filter(|job| {
                    job.active_attempt_id.as_deref() == Some(recovery.attempt_id.as_str())
                })
                .into_iter()
                .collect::<Vec<_>>()
        } else {
            self.crud_store
                .find_recovery_jobs_by_turn_and_status(turn_id, RecoveryJobStatus::Active)
                .await?
        };

        let mut blocked_any = false;
        for job in jobs {
            if let Some(active_attempt_id) = job.active_attempt_id.clone() {
                blocked_any |= self
                    .crud_store
                    .mark_recovery_job_terminal_after_attempt(
                        job.id.as_str(),
                        active_attempt_id.as_str(),
                        RecoveryJobStatus::Blocked,
                        Some(error_message.to_owned()),
                        now_unix,
                    )
                    .await?;
            } else {
                blocked_any |= self
                    .crud_store
                    .mark_malformed_active_recovery_job_terminal(
                        job.id.as_str(),
                        RecoveryJobStatus::Blocked,
                        Some(error_message.to_owned()),
                        now_unix,
                    )
                    .await?;
            }
        }

        if recovery.is_none() || blocked_any {
            let _ = self
                .crud_store
                .cancel_open_recovery_jobs_for_turn(
                    turn_id,
                    None,
                    Some("turn blocked; pending recovery jobs cancelled".to_owned()),
                    now_unix,
                )
                .await?;
        }

        Ok(blocked_any)
    }

    async fn fail_active_recoveries_for_turn_with_cancel_reason(
        &self,
        turn_id: &str,
        recovery: Option<&RecoveryAttemptContext>,
        error_message: &str,
        now_unix: i64,
        pending_cancel_reason: &str,
    ) -> Result<Vec<RecoveryCoordinatorEvent>> {
        let jobs = if let Some(recovery) = recovery {
            self.crud_store
                .get_recovery_job(recovery.job_id.as_str())
                .await?
                .filter(|job| job.turn_id == turn_id)
                .filter(|job| job.status == RecoveryJobStatus::Active)
                .filter(|job| {
                    job.active_attempt_id.as_deref() == Some(recovery.attempt_id.as_str())
                })
                .into_iter()
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        let mut events = Vec::new();
        let mut failed_job_id = None;

        for job in jobs {
            let Some(active_attempt_id) = job.active_attempt_id.clone() else {
                continue;
            };
            let attempt_number = attempt_number_for_job(&job);
            let diagnostic =
                terminal_diagnostic(&job, pioneer_protocol::RecoveryStopReason::TerminalFailure);
            let message = diagnostic.public_message();
            if self
                .crud_store
                .mark_recovery_job_terminal_after_attempt_with_diagnostic(
                    job.id.as_str(),
                    active_attempt_id.as_str(),
                    RecoveryJobStatus::Failed,
                    Some(error_message.to_owned()),
                    Some(diagnostic),
                    now_unix,
                    None,
                )
                .await?
            {
                failed_job_id = Some(job.id.clone());
                events.push(RecoveryCoordinatorEvent::RecoveryExhausted(
                    RecoveryTerminalOutcome {
                        job_id: job.id,
                        turn_id: job.turn_id,
                        item_id: job.item_id,
                        item_type: job.item_type,
                        attempt_number,
                        status: RecoveryJobStatus::Failed,
                        error_message: message,
                    },
                ));
            }
        }

        if recovery.is_none() || failed_job_id.is_some() {
            let _ = self
                .crud_store
                .cancel_open_recovery_jobs_for_turn(
                    turn_id,
                    failed_job_id.as_deref(),
                    Some(pending_cancel_reason.to_owned()),
                    now_unix,
                )
                .await?;
        }

        Ok(events)
    }

    pub async fn is_active_recovery_attempt(
        &self,
        turn_id: &str,
        recovery: &RecoveryAttemptContext,
    ) -> Result<bool> {
        Ok(self
            .crud_store
            .get_recovery_job(recovery.job_id.as_str())
            .await?
            .is_some_and(|job| {
                job.turn_id == turn_id
                    && job.status == RecoveryJobStatus::Active
                    && job.active_attempt_id.as_deref() == Some(recovery.attempt_id.as_str())
            }))
    }

    /// Test helper that runs both independent worker phases.
    #[cfg(test)]
    pub async fn run_ready_jobs(
        &self,
        now_unix: i64,
        limit: u64,
    ) -> Result<Vec<RecoveryCoordinatorEvent>> {
        let mut events = Vec::new();
        let mut errors = Vec::new();
        match self.run_supervision_audits(now_unix, limit).await {
            Ok(mut found) => events.append(&mut found),
            Err(error) => errors.push(format!("supervision: {error:#}")),
        }
        match self.run_due_jobs(now_unix, limit).await {
            Ok(mut found) => events.append(&mut found),
            Err(error) => errors.push(format!("due: {error:#}")),
        }
        finish_recovery_phases(events, errors)
    }

    #[cfg(test)]
    pub async fn run_supervision_audits(
        &self,
        now_unix: i64,
        limit: u64,
    ) -> Result<Vec<RecoveryCoordinatorEvent>> {
        let batch = self.run_supervision_quantum(now_unix, limit).await;
        finish_recovery_phases(batch.events, batch.errors)
    }

    /// Row failures do not stop raw-page continuation or discard successful
    /// events. The owner retains invalidations and errors until the finite pass
    /// reaches EOF, then retries failures from the head after its error delay.
    pub async fn run_supervision_quantum(
        &self,
        now_unix: i64,
        limit: u64,
    ) -> SupervisionAuditBatch {
        if limit == 0 {
            return SupervisionAuditBatch {
                events: Vec::new(),
                has_more: false,
                errors: Vec::new(),
            };
        }
        let mut done = *self.supervision_done.lock().await;
        let mut events = Vec::new();
        let mut phase_errors = Vec::new();
        if !done[0] {
            match self
                .reconcile_orphan_turn_executions_quantum(now_unix, limit)
                .await
            {
                Ok(mut batch) => {
                    done[0] = !batch.has_more;
                    events.append(&mut batch.events);
                    phase_errors.append(&mut batch.errors);
                }
                Err(error) => phase_errors.push(format!("orphan Turn executions: {error:#}")),
            }
        }
        if !done[1] {
            match self.backfill_timeout_jobs(now_unix, limit).await {
                Ok(mut batch) => {
                    done[1] = !batch.has_more;
                    events.append(&mut batch.events);
                    phase_errors.append(&mut batch.errors);
                }
                Err(error) => phase_errors.push(format!("timeout backfill: {error:#}")),
            }
        }
        if !done[2] {
            match self
                .expire_active_recovery_jobs_quantum(now_unix, limit)
                .await
            {
                Ok(mut batch) => {
                    done[2] = !batch.has_more;
                    events.append(&mut batch.events);
                    phase_errors.append(&mut batch.errors);
                }
                Err(error) => phase_errors.push(format!("active expiration: {error:#}")),
            }
        }
        if !done[3] {
            match self
                .repair_due_terminal_recovery_jobs_quantum(now_unix, limit)
                .await
            {
                Ok(mut batch) => {
                    done[3] = !batch.has_more;
                    events.append(&mut batch.events);
                    phase_errors.append(&mut batch.errors);
                }
                Err(error) => phase_errors.push(format!("terminal repair: {error:#}")),
            }
        }
        let has_more = done.iter().any(|complete| !complete);
        *self.supervision_done.lock().await = if has_more { done } else { [false; 4] };
        SupervisionAuditBatch {
            events,
            has_more,
            errors: phase_errors,
        }
    }

    /// Timed supervision obligations after a completed source sweep. Policy
    /// calculation is shared with watchdog execution, including legacy compact
    /// policies, strict `>` expiry and the causal-progress stale boundary.
    pub async fn next_supervision_deadline(&self, now: i64) -> Result<Option<i64>> {
        let mut next = None;
        let mut after = None;
        let Some(upper) = self.crud_store.active_recovery_job_upper_id().await? else {
            return Ok(None);
        };
        loop {
            let jobs = self
                .crud_store
                .list_active_recovery_job_page(after.as_deref(), &upper, 256)
                .await?;
            if jobs.is_empty() {
                break;
            }
            for job in &jobs {
                let policy = self.policy_for_recovery_job(job).await?;
                let Ok(budget) = i64::try_from(policy.max_wall_clock_secs) else {
                    continue;
                };
                let attempt_budget = i64::try_from(
                    policy
                        .max_wall_clock_secs
                        .min(RECOVERY_ATTEMPT_MAX_WALL_CLOCK_SECS),
                )
                .unwrap_or(i64::MAX);
                let started = job
                    .active_attempt_started_at_unix
                    .unwrap_or(job.updated_at_unix);
                let mut due = job
                    .scheduled_at_unix
                    .saturating_add(budget)
                    .saturating_add(1)
                    .min(started.saturating_add(attempt_budget).saturating_add(1));
                if let Some(progress) = self.crud_store.get_turn_liveness(&job.turn_id).await? {
                    if is_causal_recovery_progress(&progress.last_activity_kind)
                        && progress.last_activity_at_unix > started
                    {
                        due = due.max(
                            progress
                                .last_activity_at_unix
                                .saturating_add(RECOVERY_PROGRESS_STALE_SECS)
                                .saturating_add(1),
                        );
                    }
                }
                // Already due rows were visited by the completed audit. A CAS
                // competitor invalidates sources; an error retains retry authority.
                if due > now {
                    next = Some(next.map_or(due, |old: i64| old.min(due)));
                }
            }
            let last = jobs.last().unwrap().id.clone();
            if last == upper {
                break;
            }
            after = Some(last);
        }
        Ok(next)
    }

    /// Due work never invokes discovery/backfill or active supervision. A
    /// retained wake is advisory; durable due/retry deadlines and expired claims
    /// determine the next pass after the current bounded portion.
    pub async fn run_due_jobs(
        &self,
        now_unix: i64,
        limit: u64,
    ) -> Result<Vec<RecoveryCoordinatorEvent>> {
        let mut events = Vec::new();
        let mut phase_errors = Vec::new();
        match self
            .crud_store
            .claim_due_recovery_jobs(now_unix, RECOVERY_JOB_CLAIM_LEASE_SECS, limit)
            .await
        {
            Ok(jobs) => {
                for job in jobs {
                    match self.run_single_job(job, now_unix).await {
                        Ok(mut job_events) => events.append(&mut job_events),
                        Err(error) => {
                            warn!(
                                error = %format!("{error:#}"),
                                "recovery coordinator due job phase failed"
                            );
                            phase_errors.push(format!("due job: {error:#}"));
                        }
                    }
                }
            }
            Err(error) => {
                warn!(
                    error = %format!("{error:#}"),
                    "recovery coordinator due claim phase failed"
                );
                phase_errors.push(format!("due claim: {error:#}"));
            }
        }

        finish_recovery_phases(events, phase_errors)
    }

    /// Reconcile executions whose durable process-owner lease proves that the
    /// Gateway which admitted them is gone. Executor kind is persisted at the
    /// same boundary as the Turn, so a missing provider binding is never used
    /// to guess whether work is native or CLI-backed.
    #[cfg(test)]
    async fn reconcile_orphan_turn_executions(&self, now_unix: i64, limit: u64) -> Result<bool> {
        let batch = self
            .reconcile_orphan_turn_executions_quantum(now_unix, limit)
            .await?;
        finish_recovery_phases(batch.events, batch.errors)?;
        Ok(batch.has_more)
    }

    async fn reconcile_orphan_turn_executions_quantum(
        &self,
        now_unix: i64,
        limit: u64,
    ) -> Result<SupervisionAuditBatch> {
        let mut errors = Vec::new();
        let mut scan = self.orphan_scan.lock().await.clone();
        if scan.upper.is_none() {
            scan.upper = self.crud_store.control_turn_execution_upper_id().await?;
            *self.orphan_scan.lock().await = scan.clone();
        }
        let Some(upper) = scan.upper.as_deref() else {
            return Ok(SupervisionAuditBatch {
                events: Vec::new(),
                has_more: false,
                errors,
            });
        };
        if !scan.complete[0] {
            let (expired, next) = self
                .crud_store
                .list_expired_foreign_turn_execution_page(
                    self.turn_execution_owner_id.as_ref(),
                    now_unix,
                    scan.foreign_after.as_deref(),
                    upper,
                    limit,
                )
                .await?;
            for execution in expired {
                let result: Result<()> = async {
                    let execution = execution?;
                    let Some(claimed) = self
                        .crud_store
                        .claim_expired_turn_execution(
                            &execution,
                            self.turn_execution_owner_id.as_ref(),
                            now_unix,
                            now_unix.saturating_add(RECOVERY_JOB_CLAIM_LEASE_SECS as i64),
                        )
                        .await?
                    else {
                        return Ok(());
                    };
                    self.enqueue_claimed_turn_execution_recovery(&claimed, now_unix)
                        .await
                }
                .await;
                if let Err(error) = result {
                    errors.push(format!("orphan Turn execution: {error:#}"));
                }
            }
            scan.complete[0] = next.is_none();
            scan.foreign_after = next;
            *self.orphan_scan.lock().await = scan.clone();
        }
        // Revisit owned rows after a crash between ownership CAS and job creation.
        // Both inputs share a fixed ceiling; a continuous new suffix cannot keep
        // this supervision phase alive or repeatedly restart its finished half.
        if !scan.complete[1] {
            let (recovering, next) = self
                .crud_store
                .list_owned_recovering_turn_execution_page(
                    self.turn_execution_owner_id.as_ref(),
                    scan.owned_after.as_deref(),
                    upper,
                    limit,
                )
                .await?;
            for claimed in recovering {
                let result = match claimed {
                    Ok(claimed) => {
                        self.enqueue_claimed_turn_execution_recovery(&claimed, now_unix)
                            .await
                    }
                    Err(error) => Err(error),
                };
                if let Err(error) = result {
                    errors.push(format!("owned recovering Turn execution: {error:#}"));
                }
            }
            scan.complete[1] = next.is_none();
            scan.owned_after = next;
        }
        let has_more = scan.complete.iter().any(|done| !done);
        *self.orphan_scan.lock().await = if has_more {
            scan
        } else {
            OrphanExecutionScan::default()
        };

        Ok(SupervisionAuditBatch {
            events: Vec::new(),
            has_more,
            errors,
        })
    }

    async fn enqueue_claimed_turn_execution_recovery(
        &self,
        execution: &TurnExecutionRecord,
        now_unix: i64,
    ) -> Result<()> {
        if execution.executor_kind == TurnExecutorKind::CliRuntime
            && self
                .crud_store
                .task_owns_initial_cli_recovery(&execution.thread_id, &execution.turn_id)
                .await?
        {
            // Share the ordinary process-lease takeover. Only the Task
            // occurrence can recover the first provider dispatch.
            return Ok(());
        }
        if let Some((workspace_id, mut turn)) = self
            .crud_store
            .get_turn(&execution.thread_id, &execution.turn_id)
            .await?
            && turn.work_owner == pioneer_protocol::TurnWorkOwner::DetachedTask
        {
            anyhow::ensure!(
                workspace_id == execution.workspace_id,
                "detached admission execution scope changed"
            );
            if turn.status != TurnStatus::InProgress {
                return Ok(());
            }
            // The ownership CAS has fenced late Task creation in its existing
            // atomic commit. Read the exact creator binding, never provider state
            // or a nearby Task, to distinguish the two admission crash windows.
            let tasks = self
                .crud_store
                .list_tasks_created_by_turn(&workspace_id, &execution.thread_id, &execution.turn_id)
                .await?;
            if tasks.is_empty() {
                turn.status = TurnStatus::Failed;
                turn.error = Some("Gateway replaced before detached Task acceptance".to_owned());
                return self
                    .crud_store
                    .materialize_native_agent_turn_event_owned(
                        pioneer_crud::CanonicalTurnEventPayload::TurnFailed(
                            pioneer_protocol::TurnFailedNotification {
                                workspace_id,
                                thread_id: execution.thread_id.clone(),
                                turn,
                            },
                        ),
                        now_unix,
                        None,
                        self.turn_execution_owner_id.as_ref(),
                    )
                    .await;
            }
            anyhow::ensure!(
                tasks.len() == 1,
                "detached admission has ambiguous Task ownership"
            );
            let task = &tasks[0];
            let contract = self
                .crud_store
                .get_task_actor_contract(&task.id)
                .await?
                .context("detached admission Task has no actor contract")?;
            let launch = &task
                .metadata
                .as_ref()
                .and_then(|m| m.composer_work.as_ref())
                .context("detached admission Task has no pinned launch")?
                .launch;
            anyhow::ensure!(
                task.owner_kind == pioneer_protocol::TaskOwnerKind::Thread
                    && task.owner_id.as_deref() == Some(execution.thread_id.as_str())
                    && task.parent_task_id.is_none()
                    && task.lifecycle_policy.as_ref().is_some_and(
                        |p| p.attachment == pioneer_protocol::TaskAttachmentMode::Detached
                    )
                    && launch.thread_id == execution.thread_id
                    && launch.turn_id == execution.turn_id
                    && contract.task_id == task.id
                    && contract.workspace_id == workspace_id
                    && contract.work_graph_root_execution_id.is_none()
                    && turn
                        .author
                        .as_ref()
                        .is_some_and(|a| a.actor == contract.creator),
                "detached admission differs from its accepted Task binding"
            );
            if matches!(
                contract.creator,
                pioneer_protocol::PersistedActorRef::AgentExecution(_)
            ) {
                // The Task/action receipt and outbox were committed atomically.
                // That existing outbox publishes the accepted agent admission.
                return Ok(());
            }
            // User admissions have no agent-action outbox. Accept their terminal
            // event through the ordinary durable projection/delivery pipeline.
            turn.status = TurnStatus::Completed;
            turn.error = None;
            return self
                .crud_store
                .materialize_native_agent_turn_event_owned(
                    pioneer_crud::CanonicalTurnEventPayload::TurnCompleted(
                        pioneer_protocol::TurnCompletedNotification {
                            workspace_id,
                            thread_id: execution.thread_id.clone(),
                            turn,
                        },
                    ),
                    now_unix,
                    None,
                    self.turn_execution_owner_id.as_ref(),
                )
                .await;
        }
        if execution.executor_kind == TurnExecutorKind::CliRuntime
            && self
                .crud_store
                .has_pending_cli_runtime_terminal_event(&execution.turn_id)
                .await?
        {
            // Ownership takeover precedes the active scan. Preserve the exact
            // accepted outcome for that scan instead of synthesizing a restart.
            return Ok(());
        }
        if matches!(
            execution.executor_kind,
            TurnExecutorKind::ApiProvider | TurnExecutorKind::NativeAgent
        ) {
            // A process takeover fences the previous observer, not the Tasks.
            // Settle its interrupted wait before replaying provider history so
            // the old attempt cannot time out a second time during recovery.
            for attempt in self
                .crud_store
                .list_running_turn_item_attempts_for_turn(&execution.turn_id)
                .await?
            {
                if attempt.execution_class != pioneer_protocol::TurnItemExecutionClass::DurableWait
                {
                    continue;
                }
                let Some(mut item) = self
                    .crud_store
                    .get_turn_item(&execution.turn_id, &attempt.item_id)
                    .await?
                else {
                    continue;
                };
                if !matches!(
                    &item,
                    pioneer_protocol::TurnItem::DynamicToolCall {
                        tool_name,
                        status: pioneer_protocol::ToolCallStatus::InProgress,
                        ..
                    } if tool_name == "task_wait"
                ) {
                    continue;
                }
                pioneer_crud::terminalize_turn_item_payload(
                    &mut item,
                    pioneer_crud::TurnItemTerminalState::Cancelled {
                        reason: Some("Task observation interrupted by Gateway replacement".into()),
                    },
                );
                self.crud_store
                    .materialize_native_agent_turn_event_owned(
                        pioneer_crud::CanonicalTurnEventPayload::ItemCompleted(
                            pioneer_protocol::ItemCompletedNotification {
                                workspace_id: execution.workspace_id.clone(),
                                thread_id: execution.thread_id.clone(),
                                turn_id: execution.turn_id.clone(),
                                item,
                            },
                        ),
                        now_unix,
                        None,
                        self.turn_execution_owner_id.as_ref(),
                    )
                    .await?;
            }
        }
        if self
            .open_recovery_for_turn(execution.turn_id.as_str())
            .await?
            .is_some()
        {
            return Ok(());
        }

        let has_runtime_snapshot = self
            .crud_store
            .get_turn_runtime_snapshot(execution.turn_id.as_str())
            .await?
            .is_some();
        let has_cli_binding = self
            .crud_store
            .get_cli_runtime_turn_binding_control(execution.turn_id.as_str())
            .await?
            .is_some();
        let recoverable = match execution.executor_kind {
            TurnExecutorKind::NativeAgent | TurnExecutorKind::ApiProvider => has_runtime_snapshot,
            TurnExecutorKind::CliRuntime => has_cli_binding,
            TurnExecutorKind::AcpRuntime => false,
        };
        let (action, reason) = if recoverable {
            (
                RecoveryAction::RestartTurn,
                format!(
                    "{} Turn execution owner lease expired after Gateway replacement; resuming from durable provider state",
                    execution.executor_kind.as_str()
                ),
            )
        } else {
            (
                RecoveryAction::BlockResumable,
                format!(
                    "{} Turn execution owner lease expired before resumable provider state was committed; preserving it as explicitly resumable blocked work",
                    execution.executor_kind.as_str()
                ),
            )
        };
        let policy = self
            .policy_registry
            .policy_for_item_type(TurnItemType::Reasoning);
        let _ = self
            .enqueue_runtime_failure_job(
                &RuntimeFailureCandidate {
                    turn_id: execution.turn_id.clone(),
                    item_id: format!("orphan:{}", execution.turn_id),
                    item_type: TurnItemType::Reasoning,
                    trigger: RecoveryTrigger::RuntimeFailure,
                    action,
                    reason,
                    base_backoff_secs: policy.base_backoff_secs,
                    max_attempts: if recoverable { policy.max_attempts } else { 0 },
                    max_wall_clock_secs: policy.max_wall_clock_secs,
                    no_progress_limit: policy.no_progress_limit,
                    metadata: ToolMetadata::empty(),
                },
                now_unix,
            )
            .await?;
        Ok(())
    }

    pub async fn resume_blocked_turn(
        &self,
        thread_id: &str,
        turn_id: &str,
        recovery_job_id: Option<&str>,
        now_unix: i64,
    ) -> Result<Option<pioneer_crud::ResumedBlockedTurn>> {
        let outcome = self
            .crud_store
            .resume_blocked_turn_recovery(
                thread_id,
                turn_id,
                recovery_job_id,
                now_unix,
                self.turn_execution_owner_id.as_ref(),
                now_unix.saturating_add(RECOVERY_JOB_CLAIM_LEASE_SECS as i64),
            )
            .await?;

        let resumed = match outcome {
            BlockedTurnRecoveryResumeOutcome::Resumed(resumed) => resumed,
            BlockedTurnRecoveryResumeOutcome::NotFound => return Ok(None),
            BlockedTurnRecoveryResumeOutcome::MissingRuntimeSnapshot { recovery_job_id } => {
                let _ = self
                    .crud_store
                    .mark_recovery_job_terminal(
                        recovery_job_id.as_str(),
                        RecoveryJobStatus::Blocked,
                        Some(
                            "blocked tool-item recovery cannot resume without a durable turn runtime snapshot"
                                .to_owned(),
                        ),
                        now_unix,
                    )
                    .await?;
                bail!(
                    "blocked recovery job `{}` is attached to a tool item and has no durable turn runtime snapshot",
                    recovery_job_id
                );
            }
        };

        Ok(Some(resumed))
    }

    #[cfg(test)]
    pub async fn repair_due_terminal_recovery_jobs(
        &self,
        now_unix: i64,
        limit: u64,
    ) -> Result<Vec<RecoveryCoordinatorEvent>> {
        self.repair_due_terminal_recovery_jobs_quantum(now_unix, limit)
            .await
            .and_then(|batch| finish_recovery_phases(batch.events, batch.errors))
    }

    async fn repair_due_terminal_recovery_jobs_quantum(
        &self,
        now_unix: i64,
        limit: u64,
    ) -> Result<SupervisionAuditBatch> {
        let (after, mut upper) = self.terminal_scan.lock().await.clone();
        let mut errors = Vec::new();
        if upper.is_none() {
            upper = self.crud_store.control_recovery_job_upper_id().await?;
            self.terminal_scan.lock().await.1 = upper.clone();
        }
        let Some(upper) = upper.as_deref() else {
            return Ok(SupervisionAuditBatch {
                events: Vec::new(),
                has_more: false,
                errors,
            });
        };
        let (jobs, next) = self
            .crud_store
            .list_due_terminal_repair_page(now_unix, limit, after.as_deref(), upper)
            .await?;
        let has_more = next.is_some();
        let mut events = Vec::new();

        for job in jobs {
            match self
                .terminalize_pending_mark_failed_job(job, now_unix)
                .await
            {
                Ok(mut found) => events.append(&mut found),
                Err(error) => errors.push(format!("terminal recovery job: {error:#}")),
            }
        }

        *self.terminal_scan.lock().await = (next, has_more.then(|| upper.to_owned()));
        Ok(SupervisionAuditBatch {
            events,
            has_more,
            errors,
        })
    }

    pub async fn terminalize_pending_mark_failed_job(
        &self,
        job: RecoveryJobRecord,
        now_unix: i64,
    ) -> Result<Vec<RecoveryCoordinatorEvent>> {
        if job.status != RecoveryJobStatus::Pending || job.action != RecoveryAction::MarkFailed {
            return Ok(Vec::new());
        }

        let attempt_number = attempt_number_for_job(&job);
        let diagnostic =
            terminal_diagnostic(&job, pioneer_protocol::RecoveryStopReason::PolicyRejected);
        let message = diagnostic.public_message();
        if self
            .crud_store
            .mark_due_pending_recovery_job_terminal_if_turn_idle_with_diagnostic(
                job.id.as_str(),
                RecoveryAction::MarkFailed,
                RecoveryJobStatus::Failed,
                Some(message.clone()),
                Some(diagnostic),
                now_unix,
            )
            .await?
        {
            self.cancel_other_open_jobs_after_terminal_recovery(
                job.turn_id.as_str(),
                job.id.as_str(),
                now_unix,
            )
            .await?;
            return Ok(vec![RecoveryCoordinatorEvent::RecoveryExhausted(
                RecoveryTerminalOutcome {
                    job_id: job.id,
                    turn_id: job.turn_id,
                    item_id: job.item_id,
                    item_type: job.item_type,
                    attempt_number,
                    status: RecoveryJobStatus::Failed,
                    error_message: message,
                },
            )]);
        }

        Ok(Vec::new())
    }

    #[cfg(test)]
    async fn expire_active_recovery_jobs(
        &self,
        now_unix: i64,
        limit: u64,
    ) -> Result<Vec<RecoveryCoordinatorEvent>> {
        let batch = self
            .expire_active_recovery_jobs_quantum(now_unix, limit)
            .await?;
        finish_recovery_phases(batch.events, batch.errors)
    }

    async fn expire_active_recovery_jobs_quantum(
        &self,
        now_unix: i64,
        limit: u64,
    ) -> Result<SupervisionAuditBatch> {
        if limit == 0 {
            return Ok(SupervisionAuditBatch {
                events: Vec::new(),
                has_more: false,
                errors: Vec::new(),
            });
        }
        let (jobs, has_more) = {
            // Serialize only discovery cursor updates, never domain work.
            let mut scan = self.active_scan.lock().await;
            if scan.1.is_none() {
                scan.1 = self.crud_store.active_recovery_job_upper_id().await?;
            }
            let Some(upper) = scan.1.as_deref() else {
                return Ok(SupervisionAuditBatch {
                    events: Vec::new(),
                    has_more: false,
                    errors: Vec::new(),
                });
            };
            let jobs = self
                .crud_store
                .list_active_recovery_job_page(scan.0.as_deref(), upper, limit)
                .await?;
            if let Some(last) = jobs.last() {
                if scan.1.as_ref() == Some(&last.id) {
                    *scan = (None, None);
                } else {
                    scan.0 = Some(last.id.clone());
                }
            } else {
                *scan = (None, None);
            }
            (jobs, scan.0.is_some())
        };
        let mut events = Vec::new();
        let mut errors = Vec::new();
        for job in jobs {
            match self.expire_active_recovery_job(job, now_unix).await {
                Ok(mut found) => events.append(&mut found),
                Err(error) => {
                    warn!(error = %format!("{error:#}"), "active recovery row deferred");
                    errors.push(format!("active recovery: {error:#}"));
                }
            }
        }
        Ok(SupervisionAuditBatch {
            events,
            has_more,
            errors,
        })
    }

    async fn expire_active_recovery_job(
        &self,
        job: RecoveryJobRecord,
        now_unix: i64,
    ) -> Result<Vec<RecoveryCoordinatorEvent>> {
        let mut events = Vec::new();

        let policy = self.policy_for_recovery_job(&job).await?;
        let Some(max_wall_clock_secs) = i64::try_from(policy.max_wall_clock_secs).ok() else {
            return Ok(Vec::new());
        };
        let wall_clock_elapsed = now_unix.saturating_sub(job.scheduled_at_unix);
        let active_elapsed = job
            .active_attempt_started_at_unix
            .map(|started_at| now_unix.saturating_sub(started_at))
            .unwrap_or_else(|| now_unix.saturating_sub(job.updated_at_unix));
        let attempt_wall_clock_secs = i64::try_from(
            policy
                .max_wall_clock_secs
                .min(RECOVERY_ATTEMPT_MAX_WALL_CLOCK_SECS),
        )
        .unwrap_or(i64::MAX);
        let progress_frontier = self
            .crud_store
            .get_turn_liveness(job.turn_id.as_str())
            .await?;
        let progress_since_attempt = progress_frontier.as_ref().is_some_and(|liveness| {
            is_causal_recovery_progress(liveness.last_activity_kind.as_str())
                && now_unix.saturating_sub(liveness.last_activity_at_unix)
                    <= RECOVERY_PROGRESS_STALE_SECS
                && liveness.last_activity_at_unix
                    > job
                        .active_attempt_started_at_unix
                        .unwrap_or(job.updated_at_unix)
        });
        // Wall-clock expiry is only a no-progress episode guard.  A
        // provider stream that is durably emitting causal progress must
        // not be failed merely because recovery mode crossed the old
        // hidden 180-second ceiling.
        let job_budget_exceeded =
            wall_clock_elapsed > max_wall_clock_secs && !progress_since_attempt;
        let attempt_budget_exceeded =
            active_elapsed > attempt_wall_clock_secs && !progress_since_attempt;
        if !job_budget_exceeded && !attempt_budget_exceeded {
            return Ok(Vec::new());
        }

        let message = Some(if job_budget_exceeded {
            format!(
                "recovery job exceeded {max_wall_clock_secs}s wall-clock budget after {wall_clock_elapsed}s (active attempt ran for {active_elapsed}s)"
            )
        } else {
            format!(
                "recovery attempt exceeded {attempt_wall_clock_secs}s wall-clock budget after {active_elapsed}s"
            )
        });

        let attempt_number = attempt_number_for_job(&job);
        let consumed = job.run_count.saturating_add(1);
        let exhausted = job.active_attempt_id.is_some()
            && (job_budget_exceeded
                || (policy.no_progress_limit >= 0 && consumed >= policy.no_progress_limit)
                || (policy.max_attempts >= 0 && consumed >= policy.max_attempts));
        let status = if job.active_attempt_id.is_none() {
            RecoveryJobStatus::Failed
        } else if exhausted {
            RecoveryJobStatus::Exhausted
        } else {
            RecoveryJobStatus::Pending
        };
        let next_run = (status == RecoveryJobStatus::Pending).then(|| {
            backoff_deadline(
                now_unix,
                policy.base_backoff_secs,
                job.run_count,
                &job.id,
                None,
            )
        });
        let diagnostic = if next_run.is_some() {
            None
        } else if job.active_attempt_id.is_some() {
            let mut value = job.diagnostic.clone().unwrap_or_default();
            value.stop_reason = Some(budget_stop_reason(
                job_budget_exceeded,
                policy.max_attempts >= 0 && consumed >= policy.max_attempts,
            ));
            Some(value)
        } else {
            Some(terminal_diagnostic(
                &job,
                if job_budget_exceeded {
                    pioneer_protocol::RecoveryStopReason::WallClockExhausted
                } else {
                    pioneer_protocol::RecoveryStopReason::TerminalFailure
                },
            ))
        };
        let public_message = diagnostic.as_ref().map(|value| value.public_message());
        let last_error = if job.active_attempt_id.is_some() && next_run.is_none() {
            public_message.as_ref().map(|public| match &message {
                Some(detail) => format!("{public}: {detail}"),
                None => public.clone(),
            })
        } else {
            message.clone()
        };
        if self
            .crud_store
            .apply_recovery_watchdog_failure(
                &job,
                status,
                next_run,
                last_error,
                diagnostic,
                now_unix,
                progress_frontier.as_ref(),
            )
            .await?
        {
            if let Some(next_run_at_unix) = next_run {
                events.push(RecoveryCoordinatorEvent::RetryScheduled {
                    job_id: job.id,
                    turn_id: job.turn_id,
                    item_id: job.item_id,
                    item_type: job.item_type,
                    attempt_number: attempt_number.saturating_add(1),
                    next_run_at_unix,
                    reason: message,
                });
            } else {
                self.cancel_other_open_jobs_after_terminal_recovery(
                    &job.turn_id,
                    &job.id,
                    now_unix,
                )
                .await?;
                events.push(RecoveryCoordinatorEvent::RecoveryExhausted(
                    RecoveryTerminalOutcome {
                        job_id: job.id,
                        turn_id: job.turn_id,
                        item_id: job.item_id,
                        item_type: job.item_type,
                        attempt_number,
                        status,
                        error_message: public_message.unwrap_or_default(),
                    },
                ));
            }
        }
        Ok(events)
    }

    async fn run_single_job(
        &self,
        job: RecoveryJobRecord,
        now_unix: i64,
    ) -> Result<Vec<RecoveryCoordinatorEvent>> {
        let mut events = Vec::new();

        let policy = self.policy_for_recovery_job(&job).await?;
        let Some(claim_token) = job.claim_token.clone() else {
            bail!("claimed recovery job `{}` has no claim token", job.id);
        };

        if self
            .crud_store
            .get_turn_execution(&job.turn_id)
            .await?
            .is_some_and(|execution| {
                execution.executor_kind == TurnExecutorKind::CliRuntime
                    && execution.status.is_active()
                    && (execution.owner_id != self.turn_execution_owner_id.as_ref()
                        || execution.lease_until.timestamp() <= now_unix)
            })
        {
            self.crud_store
                .release_claimed_recovery_job(
                    &job.id,
                    &claim_token,
                    now_unix.saturating_add(5),
                    Some("Turn execution authority awaits ownership takeover".into()),
                    now_unix,
                )
                .await?;
            return Ok(events);
        }

        if self
            .crud_store
            .has_pending_cli_runtime_terminal_event(&job.turn_id)
            .await?
        {
            self.crud_store
                .release_claimed_recovery_job(
                    &job.id,
                    &claim_token,
                    now_unix.saturating_add(5),
                    Some("accepted CLI terminal outcome awaits delivery".into()),
                    now_unix,
                )
                .await?;
            return Ok(events);
        }

        let run_index = job.run_count.saturating_add(1);

        let attempt_number = attempt_number_for_job(&job);

        if self
            .active_recovery_exists_for_turn(job.turn_id.as_str())
            .await?
        {
            let _ = self
                .crud_store
                .release_claimed_recovery_job(
                    job.id.as_str(),
                    claim_token.as_str(),
                    now_unix.saturating_add(ACTIVE_RECOVERY_RECHECK_SECS),
                    Some("another recovery is already active for this turn".to_owned()),
                    now_unix,
                )
                .await?;
            return Ok(events);
        }

        if policy.action == RecoveryAction::MarkFailed {
            let diagnostic =
                terminal_diagnostic(&job, pioneer_protocol::RecoveryStopReason::PolicyRejected);
            let message = diagnostic.public_message();
            if self
                .crud_store
                .mark_claimed_recovery_job_terminal_with_diagnostic(
                    job.id.as_str(),
                    claim_token.as_str(),
                    RecoveryJobStatus::Failed,
                    Some(message.clone()),
                    Some(diagnostic),
                    now_unix,
                )
                .await?
            {
                self.cancel_other_open_jobs_after_terminal_recovery(
                    job.turn_id.as_str(),
                    job.id.as_str(),
                    now_unix,
                )
                .await?;
                events.push(RecoveryCoordinatorEvent::RecoveryExhausted(
                    RecoveryTerminalOutcome {
                        job_id: job.id,
                        turn_id: job.turn_id,
                        item_id: job.item_id,
                        item_type: job.item_type,
                        attempt_number,
                        status: RecoveryJobStatus::Failed,
                        error_message: message,
                    },
                ));
            }
            return Ok(events);
        }

        if policy.action == RecoveryAction::BlockResumable {
            let message = block_resumable_policy_message(&job);
            if self
                .crud_store
                .mark_claimed_recovery_job_terminal(
                    job.id.as_str(),
                    claim_token.as_str(),
                    RecoveryJobStatus::Blocked,
                    Some(message.clone()),
                    now_unix,
                )
                .await?
            {
                self.cancel_other_open_jobs_after_terminal_recovery(
                    job.turn_id.as_str(),
                    job.id.as_str(),
                    now_unix,
                )
                .await?;
                events.push(RecoveryCoordinatorEvent::RecoveryBlocked {
                    job_id: job.id,
                    turn_id: job.turn_id,
                    reason: message,
                });
            }
            return Ok(events);
        }

        let wall_clock_exceeded = i64::try_from(policy.max_wall_clock_secs)
            .ok()
            .is_some_and(|limit| now_unix.saturating_sub(job.scheduled_at_unix) > limit);

        let no_progress_exceeded =
            policy.no_progress_limit >= 0 && run_index > policy.no_progress_limit;

        let attempts_exhausted = policy.max_attempts >= 0 && run_index > policy.max_attempts;

        if wall_clock_exceeded || no_progress_exceeded || attempts_exhausted {
            let diagnostic = terminal_diagnostic(
                &job,
                budget_stop_reason(wall_clock_exceeded, attempts_exhausted),
            );
            let message = diagnostic.public_message();

            if self
                .crud_store
                .mark_claimed_recovery_job_terminal_with_diagnostic(
                    job.id.as_str(),
                    claim_token.as_str(),
                    RecoveryJobStatus::Exhausted,
                    Some(message.clone()),
                    Some(diagnostic),
                    now_unix,
                )
                .await?
            {
                self.cancel_other_open_jobs_after_terminal_recovery(
                    job.turn_id.as_str(),
                    job.id.as_str(),
                    now_unix,
                )
                .await?;
                events.push(RecoveryCoordinatorEvent::RecoveryExhausted(
                    RecoveryTerminalOutcome {
                        job_id: job.id,
                        turn_id: job.turn_id,
                        item_id: job.item_id,
                        item_type: job.item_type,
                        attempt_number,
                        status: RecoveryJobStatus::Exhausted,
                        error_message: message,
                    },
                ));
            }

            return Ok(events);
        }

        let Some((thread_id, workspace_id)) = self
            .crud_store
            .get_turn_location(job.turn_id.as_str())
            .await?
        else {
            let next_run_at_unix = backoff_deadline(
                now_unix,
                policy.base_backoff_secs,
                job.run_count,
                job.id.as_str(),
                None,
            );
            let reason = Some("turn location missing".to_owned());
            if self
                .crud_store
                .mark_claimed_recovery_job_retrying(
                    job.id.as_str(),
                    claim_token.as_str(),
                    next_run_at_unix,
                    reason.clone(),
                    now_unix,
                )
                .await?
            {
                events.push(RecoveryCoordinatorEvent::RetryScheduled {
                    job_id: job.id,
                    turn_id: job.turn_id,
                    item_id: job.item_id,
                    item_type: job.item_type,
                    attempt_number,
                    next_run_at_unix,
                    reason,
                });
            }
            return Ok(events);
        };

        if let Err(error) = self
            .revalidate_persisted_turn_execution_authorization(
                workspace_id.as_str(),
                thread_id.as_str(),
                job.turn_id.as_str(),
            )
            .await
        {
            warn!(
                turn_id = job.turn_id.as_str(),
                error = %format!("{error:#}"),
                "blocked recovery after initiating execution authority changed"
            );
            let reason =
                "automatic recovery blocked because initiating authority is no longer active"
                    .to_owned();
            if self
                .crud_store
                .mark_claimed_recovery_job_terminal(
                    job.id.as_str(),
                    claim_token.as_str(),
                    RecoveryJobStatus::Blocked,
                    Some(reason.clone()),
                    now_unix,
                )
                .await?
            {
                self.cancel_other_open_jobs_after_terminal_recovery(
                    job.turn_id.as_str(),
                    job.id.as_str(),
                    now_unix,
                )
                .await?;
                events.push(RecoveryCoordinatorEvent::RecoveryBlocked {
                    job_id: job.id,
                    turn_id: job.turn_id,
                    reason,
                });
            }
            return Ok(events);
        }

        if job.action == RecoveryAction::RehydrateTurnState {
            let Some(binding) = self
                .crud_store
                .get_cli_runtime_turn_binding_control(job.turn_id.as_str())
                .await?
            else {
                let reason =
                    "terminal reconciliation requires the durable CLI runtime binding".to_owned();
                if self
                    .crud_store
                    .mark_claimed_recovery_job_terminal(
                        job.id.as_str(),
                        claim_token.as_str(),
                        RecoveryJobStatus::Blocked,
                        Some(reason.clone()),
                        now_unix,
                    )
                    .await?
                {
                    events.push(RecoveryCoordinatorEvent::RecoveryBlocked {
                        job_id: job.id,
                        turn_id: job.turn_id,
                        reason,
                    });
                }
                return Ok(events);
            };
            let active_attempt_id = generate_id(RECOVERY_ATTEMPT_ID_LEN);
            match self
                .crud_store
                .mark_claimed_recovery_job_active(
                    job.id.as_str(),
                    claim_token.as_str(),
                    active_attempt_id.as_str(),
                    now_unix,
                )
                .await?
            {
                ClaimedRecoveryActivation::Activated => {}
                ClaimedRecoveryActivation::BlockedByActiveRecovery => {
                    let _ = self
                        .crud_store
                        .release_claimed_recovery_job(
                            job.id.as_str(),
                            claim_token.as_str(),
                            now_unix.saturating_add(ACTIVE_RECOVERY_RECHECK_SECS),
                            Some("another recovery is already active for this turn".to_owned()),
                            now_unix,
                        )
                        .await?;
                    return Ok(events);
                }
                ClaimedRecoveryActivation::ClaimNotFound => return Ok(events),
            }
            events.push(
                RecoveryCoordinatorEvent::CliRuntimeTerminalReconciliationRequested(Box::new(
                    CliRuntimeTerminalReconciliationRequest {
                        job_id: job.id,
                        recovery_attempt_id: active_attempt_id,
                        turn_id: job.turn_id,
                        binding,
                    },
                )),
            );
            return Ok(events);
        }

        let execution_plan = self.build_attempt_plan(&job, attempt_number).await?;

        if execution_plan.terminal_reason.is_some() {
            let diagnostic =
                terminal_diagnostic(&job, pioneer_protocol::RecoveryStopReason::PolicyRejected);
            let message = diagnostic.public_message();
            if self
                .crud_store
                .mark_claimed_recovery_job_terminal_with_diagnostic(
                    job.id.as_str(),
                    claim_token.as_str(),
                    RecoveryJobStatus::Failed,
                    Some(message.clone()),
                    Some(diagnostic),
                    now_unix,
                )
                .await?
            {
                self.cancel_other_open_jobs_after_terminal_recovery(
                    job.turn_id.as_str(),
                    job.id.as_str(),
                    now_unix,
                )
                .await?;
                events.push(RecoveryCoordinatorEvent::RecoveryExhausted(
                    RecoveryTerminalOutcome {
                        job_id: job.id,
                        turn_id: job.turn_id,
                        item_id: job.item_id,
                        item_type: job.item_type,
                        attempt_number,
                        status: RecoveryJobStatus::Failed,
                        error_message: message,
                    },
                ));
            }
            return Ok(events);
        }

        let cli_runtime_binding = if job.action == RecoveryAction::RestartTurn {
            self.crud_store
                .get_cli_runtime_turn_binding_control(job.turn_id.as_str())
                .await?
        } else {
            None
        };
        let active_attempt_id = generate_id(RECOVERY_ATTEMPT_ID_LEN);
        match self
            .crud_store
            .mark_claimed_recovery_job_active(
                job.id.as_str(),
                claim_token.as_str(),
                active_attempt_id.as_str(),
                now_unix,
            )
            .await?
        {
            ClaimedRecoveryActivation::Activated => {}
            ClaimedRecoveryActivation::BlockedByActiveRecovery => {
                let _ = self
                    .crud_store
                    .release_claimed_recovery_job(
                        job.id.as_str(),
                        claim_token.as_str(),
                        now_unix.saturating_add(ACTIVE_RECOVERY_RECHECK_SECS),
                        Some("another recovery is already active for this turn".to_owned()),
                        now_unix,
                    )
                    .await?;
                return Ok(events);
            }
            ClaimedRecoveryActivation::ClaimNotFound => return Ok(events),
        }

        if let Some(binding) = cli_runtime_binding {
            let execution_window_index = match self
                .prepare_recovery_execution_window(
                    job.turn_id.as_str(),
                    now_unix,
                    "cli_runtime_recovery",
                    "native CLI turn was replaced by a recovery attempt",
                )
                .await
            {
                Ok(ExecutionWindowContinuationAdmission::Open { window_index }) => window_index,
                Ok(ExecutionWindowContinuationAdmission::Block {
                    reason,
                    stop_reason,
                    ..
                }) => {
                    return self
                        .block_active_recovery(
                            job,
                            active_attempt_id,
                            reason,
                            stop_reason,
                            now_unix,
                        )
                        .await;
                }
                Err(error) => {
                    return self
                        .record_active_recovery_failure(
                            job,
                            active_attempt_id.as_str(),
                            Some(format!(
                                "failed to prepare CLI runtime recovery execution window: {error:#}"
                            )),
                            None,
                            None,
                            now_unix,
                            None,
                        )
                        .await;
                }
            };
            events.push(RecoveryCoordinatorEvent::CliRuntimeRetryAttemptRequested(
                Box::new(CliRuntimeRecoveryAttemptRequest {
                    job_id: job.id,
                    recovery_attempt_id: active_attempt_id,
                    turn_id: job.turn_id,
                    item_id: job.item_id,
                    item_type: job.item_type,
                    attempt_number,
                    execution_window_index,
                    previous_failure_reason: job
                        .last_error
                        .or(job.reason)
                        .unwrap_or_else(|| "native CLI turn was interrupted".to_owned()),
                    binding,
                }),
            ));
            return Ok(events);
        }

        let retained_provider_history = match self
            .retained_provider_history_for_turn(job.turn_id.as_str())
            .await
        {
            Ok(history) => history,
            Err(error) => {
                return self
                    .block_active_recovery(
                        job,
                        active_attempt_id,
                        format!(
                            "automatic recovery cannot safely replay the provider history: {error:#}"
                        ),
                        None,
                        now_unix,
                    )
                    .await;
            }
        };
        let execution_checkpoint_context = self
            .prepare_execution_checkpoint_for_recovery(
                workspace_id.as_str(),
                thread_id.as_str(),
                &job,
                now_unix,
            )
            .await?;
        // Explicit Resume clears the last failure attempt while retaining the
        // diagnostic. Give that one dispatch a window to make progress again.
        let explicit_no_progress_resume = job.action == RecoveryAction::RestartTurn
            && job.last_failure_attempt_id.is_none()
            && job.diagnostic.as_ref().and_then(|value| value.stop_reason)
                == Some(pioneer_protocol::RecoveryStopReason::NoProgress);
        if let Some(context) = execution_checkpoint_context.as_ref()
            && let ExecutionWindowContinuationAdmission::Block {
                reason,
                stop_reason,
                ..
            } = self
                .execution_window_continuation_admission_for_turn(
                    job.turn_id.as_str(),
                    Some(context.window_index),
                )
                .await?
            && !(explicit_no_progress_resume
                && stop_reason == Some(pioneer_protocol::RecoveryStopReason::NoProgress))
        {
            return self
                .block_active_recovery(job, active_attempt_id, reason, stop_reason, now_unix)
                .await;
        }
        let continue_generation =
            execution_plan.continue_generation || execution_checkpoint_context.is_some();

        let mut request = RecoveryAttemptRequest {
            recovery_job_id: job.id.clone(),
            recovery_attempt_id: active_attempt_id.clone(),
            turn_id: job.turn_id.clone(),
            item_id: job.item_id.clone(),
            item_type: job.item_type,
            force_non_stream: execution_plan.force_non_stream,
            disable_tool_calling: execution_plan.disable_tool_calling,
            disable_image_input: execution_plan.disable_image_input,
            refresh_provider_auth: execution_plan.refresh_provider_auth,
            compact_history: execution_plan.compact_history,
            context_recovery_deadline_ms: execution_plan.compact_history.then(|| {
                u64::try_from(job.scheduled_at_unix)
                    .unwrap_or(0)
                    .saturating_mul(1000)
                    .saturating_add(pioneer_compaction::OPERATION_MILLIS)
            }),
            continue_generation,
            model_override: execution_plan.model_override,
            retained_provider_history,
            execution_checkpoint_context,
        };

        if self.agent_manager.has_thread(thread_id.as_str()).await
            && let Err(error) = self.ensure_recovery_listener(thread_id.as_str()).await
        {
            return self
                .handle_recovery_start_error(
                    job,
                    active_attempt_id,
                    error,
                    policy,
                    attempt_number,
                    now_unix,
                )
                .await;
        }

        let plugin_launch = match self
            .acquire_plugin_recovery_admission(&workspace_id, &job.turn_id)
            .await
        {
            Ok(guards) => guards,
            Err(_) => {
                return self
                    .block_active_recovery(
                        job,
                        active_attempt_id,
                        "Plugin selection changed or is unavailable; refresh the selection".into(),
                        None,
                        now_unix,
                    )
                    .await;
            }
        };
        match self
            .agent_manager
            .start_recovery_attempt(thread_id.as_str(), request.clone())
            .await
        {
            Ok(()) => {
                if let Err(error) = self
                    .mark_recovered_execution_running(job.turn_id.as_str(), now_unix)
                    .await
                {
                    let reason =
                        format!("failed to commit recovered Turn execution ownership: {error:#}");
                    let _ = self
                        .agent_manager
                        .cancel_turn(thread_id.as_str(), job.turn_id.as_str(), reason.as_str())
                        .await;
                    return self
                        .record_active_recovery_failure(
                            job,
                            active_attempt_id.as_str(),
                            Some(reason),
                            None,
                            None,
                            now_unix,
                            None,
                        )
                        .await;
                }
                events.push(RecoveryCoordinatorEvent::RetryAttemptStarted {
                    job_id: job.id.clone(),
                    turn_id: job.turn_id.clone(),
                    item_id: job.item_id.clone(),
                    item_type: job.item_type,
                    attempt_number,
                });
            }
            Err(error) => {
                drop(plugin_launch);
                if matches!(
                    &error,
                    AgentControlError::ThreadNotFound | AgentControlError::NoActiveTurn
                ) {
                    match self
                        .restored_recovery_turn_request(
                            thread_id.as_str(),
                            job.turn_id.as_str(),
                            now_unix,
                        )
                        .await?
                    {
                        RestoredRecoveryTurnRequestLookup::Available(restored_turn_request) => {
                            request.execution_checkpoint_context = self
                                .execution_checkpoint_context_for_turn(
                                    thread_id.as_str(),
                                    job.turn_id.as_str(),
                                )
                                .await?;
                            request.continue_generation = request.continue_generation
                                || request.execution_checkpoint_context.is_some();
                            if let Err(error) = self
                                .agent_manager
                                .ensure_thread(thread_id.as_str(), workspace_id.as_str())
                                .await
                            {
                                return self
                                    .handle_recovery_start_error(
                                        job,
                                        active_attempt_id,
                                        AgentControlError::Internal(error.to_string()),
                                        policy,
                                        attempt_number,
                                        now_unix,
                                    )
                                    .await;
                            }
                            if let Err(error) =
                                self.ensure_recovery_listener(thread_id.as_str()).await
                            {
                                return self
                                    .handle_recovery_start_error(
                                        job,
                                        active_attempt_id,
                                        error,
                                        policy,
                                        attempt_number,
                                        now_unix,
                                    )
                                    .await;
                            }
                            let _restored_plugin_launch = match self.acquire_plugin_recovery_admission(
                                &workspace_id, &job.turn_id).await {
                                Ok(guards) => guards,
                                Err(_) => return self.block_active_recovery(job, active_attempt_id,
                                    "Plugin selection changed or is unavailable; refresh the selection".into(), None, now_unix).await,
                            };
                            let execution_source =
                                self.crud_store.get_turn_execution(&job.turn_id).await?;
                            if execution_source.as_ref().is_some_and(|execution| {
                                execution.owner_id != self.turn_execution_owner_id.as_ref()
                                    || execution.thread_id != thread_id
                                    || execution.workspace_id != workspace_id
                                    || !execution.status.is_active()
                            }) {
                                // Ownership may change after the earlier admission read.
                                // Do not admit an actor or update another owner's execution.
                                return Ok(events);
                            }
                            match self
                                .agent_manager
                                .start_restored_recovery_turn(
                                    thread_id.as_str(),
                                    workspace_id.as_str(),
                                    restored_turn_request,
                                    request.clone(),
                                )
                                .await
                            {
                                Ok(()) => {
                                    let admission =
                                        if let Some(execution) = execution_source.as_ref() {
                                            self.crud_store
                                                .mark_native_recovery_start_running_owned(
                                                    execution,
                                                    &RecoveryAttemptContext {
                                                        job_id: job.id.clone(),
                                                        attempt_id: active_attempt_id.clone(),
                                                    },
                                                    now_unix,
                                                    now_unix.saturating_add(
                                                        RECOVERY_JOB_CLAIM_LEASE_SECS as i64,
                                                    ),
                                                )
                                                .await
                                        } else {
                                            self.mark_recovered_execution_running(
                                                &job.turn_id,
                                                now_unix,
                                            )
                                            .await
                                            .map(|()| true)
                                        };
                                    if matches!(admission, Ok(false)) {
                                        // A pre-start refusal or terminal transition already won.
                                        return Ok(events);
                                    }
                                    if let Err(error) = admission {
                                        let reason = format!(
                                            "failed to commit restored Turn execution ownership: {error:#}"
                                        );
                                        let _ = self
                                            .agent_manager
                                            .cancel_turn(
                                                thread_id.as_str(),
                                                job.turn_id.as_str(),
                                                reason.as_str(),
                                            )
                                            .await;
                                        return self
                                            .record_active_recovery_failure(
                                                job,
                                                active_attempt_id.as_str(),
                                                Some(reason),
                                                None,
                                                None,
                                                now_unix,
                                                None,
                                            )
                                            .await;
                                    }
                                    events.push(RecoveryCoordinatorEvent::RetryAttemptStarted {
                                        job_id: job.id.clone(),
                                        turn_id: job.turn_id.clone(),
                                        item_id: job.item_id.clone(),
                                        item_type: job.item_type,
                                        attempt_number,
                                    });
                                    return Ok(events);
                                }
                                Err(restored_error) => {
                                    return self
                                        .handle_recovery_start_error(
                                            job,
                                            active_attempt_id,
                                            restored_error,
                                            policy,
                                            attempt_number,
                                            now_unix,
                                        )
                                        .await;
                                }
                            }
                        }
                        RestoredRecoveryTurnRequestLookup::Unavailable(unavailable) => {
                            if let Some(reason) = unavailable.lost_loop_block_reason() {
                                let stop_reason = match unavailable {
                                    RestoredRecoveryTurnUnavailable::ExecutionWindowContinuationBlocked { stop_reason, .. } => stop_reason,
                                    _ => None,
                                };
                                return self
                                    .block_active_recovery(
                                        job,
                                        active_attempt_id,
                                        reason,
                                        stop_reason,
                                        now_unix,
                                    )
                                    .await;
                            }
                        }
                    }
                }

                return self
                    .handle_recovery_start_error(
                        job,
                        active_attempt_id,
                        error,
                        policy,
                        attempt_number,
                        now_unix,
                    )
                    .await;
            }
        }

        Ok(events)
    }

    async fn mark_recovered_execution_running(&self, turn_id: &str, now_unix: i64) -> Result<()> {
        if self.crud_store.get_turn_execution(turn_id).await?.is_none() {
            return Ok(());
        }
        if !self
            .crud_store
            .mark_turn_execution_running_owned(
                turn_id,
                self.turn_execution_owner_id.as_ref(),
                now_unix,
                now_unix.saturating_add(RECOVERY_JOB_CLAIM_LEASE_SECS as i64),
            )
            .await?
        {
            bail!("Turn execution ownership changed during recovery start");
        }
        Ok(())
    }

    async fn block_active_recovery(
        &self,
        job: RecoveryJobRecord,
        active_attempt_id: String,
        reason: String,
        stop_reason: Option<pioneer_protocol::RecoveryStopReason>,
        now_unix: i64,
    ) -> Result<Vec<RecoveryCoordinatorEvent>> {
        let diagnostic = stop_reason.map(|stop_reason| terminal_diagnostic(&job, stop_reason));
        // Keep the last provider failure separate from the reason retries stopped.
        let last_error = if diagnostic.is_some() {
            job.last_error.clone().or_else(|| job.reason.clone())
        } else {
            Some(reason.clone())
        };
        let mut events = Vec::new();
        if self
            .crud_store
            .mark_recovery_job_terminal_after_attempt_with_diagnostic(
                job.id.as_str(),
                active_attempt_id.as_str(),
                RecoveryJobStatus::Blocked,
                last_error,
                diagnostic,
                now_unix,
                None,
            )
            .await?
        {
            self.cancel_other_open_jobs_after_terminal_recovery(
                job.turn_id.as_str(),
                job.id.as_str(),
                now_unix,
            )
            .await?;
            events.push(RecoveryCoordinatorEvent::RecoveryBlocked {
                job_id: job.id,
                turn_id: job.turn_id,
                reason,
            });
        }

        Ok(events)
    }

    #[cfg(test)]
    pub(crate) async fn run_claimed_recovery_job_for_test(
        &self,
        job: RecoveryJobRecord,
        now_unix: i64,
    ) -> Result<Vec<RecoveryCoordinatorEvent>> {
        self.run_single_job(job, now_unix).await
    }

    #[cfg(test)]
    pub(crate) async fn handle_recovery_start_error_for_test(
        &self,
        job: RecoveryJobRecord,
        attempt_id: String,
        error: AgentControlError,
        now_unix: i64,
    ) -> Result<Vec<RecoveryCoordinatorEvent>> {
        let policy = self.policy_for_recovery_job(&job).await?;
        let attempt_number = attempt_number_for_job(&job);
        self.handle_recovery_start_error(job, attempt_id, error, policy, attempt_number, now_unix)
            .await
    }

    async fn handle_recovery_start_error(
        &self,
        job: RecoveryJobRecord,
        active_attempt_id: String,
        error: AgentControlError,
        policy: RecoveryPolicy,
        attempt_number: u32,
        now_unix: i64,
    ) -> Result<Vec<RecoveryCoordinatorEvent>> {
        if let AgentControlError::ExecutionWindowContinuationBlocked {
            reason,
            stop_reason,
        } = &error
        {
            return self
                .block_active_recovery(
                    job,
                    active_attempt_id,
                    reason.clone(),
                    *stop_reason,
                    now_unix,
                )
                .await;
        }

        let mut events = Vec::new();
        let terminal = matches!(
            &error,
            AgentControlError::TurnMismatch | AgentControlError::ThreadNotFound
        );
        if terminal {
            let diagnostic =
                terminal_diagnostic(&job, pioneer_protocol::RecoveryStopReason::TerminalFailure);
            let message = diagnostic.public_message();
            if self
                .crud_store
                .mark_recovery_job_terminal_after_attempt_with_diagnostic(
                    job.id.as_str(),
                    active_attempt_id.as_str(),
                    RecoveryJobStatus::Failed,
                    Some(error.to_string()),
                    Some(diagnostic),
                    now_unix,
                    None,
                )
                .await?
            {
                self.cancel_other_open_jobs_after_terminal_recovery(
                    job.turn_id.as_str(),
                    job.id.as_str(),
                    now_unix,
                )
                .await?;
                events.push(RecoveryCoordinatorEvent::RecoveryExhausted(
                    RecoveryTerminalOutcome {
                        job_id: job.id,
                        turn_id: job.turn_id,
                        item_id: job.item_id,
                        item_type: job.item_type,
                        attempt_number,
                        status: RecoveryJobStatus::Failed,
                        error_message: message,
                    },
                ));
            }
        } else {
            let next_run_at_unix = backoff_deadline(
                now_unix,
                policy.base_backoff_secs,
                job.run_count,
                job.id.as_str(),
                None,
            );
            let reason = Some(error.to_string());
            if self
                .crud_store
                .mark_recovery_job_retrying(
                    job.id.as_str(),
                    active_attempt_id.as_str(),
                    next_run_at_unix,
                    None,
                    reason.clone(),
                    now_unix,
                )
                .await?
            {
                events.push(RecoveryCoordinatorEvent::RetryScheduled {
                    job_id: job.id,
                    turn_id: job.turn_id,
                    item_id: job.item_id,
                    item_type: job.item_type,
                    attempt_number,
                    next_run_at_unix,
                    reason,
                });
            }
        }

        Ok(events)
    }

    async fn execution_checkpoint_context_for_turn(
        &self,
        thread_id: &str,
        turn_id: &str,
    ) -> Result<Option<ExecutionCheckpointContext>> {
        let Some((_workspace_id, turn)) = self.crud_store.get_turn(thread_id, turn_id).await?
        else {
            return Ok(None);
        };
        if turn.status != TurnStatus::InProgress {
            return Ok(None);
        }

        let Some(window) = self
            .crud_store
            .latest_turn_execution_window(turn_id)
            .await?
        else {
            return Ok(None);
        };
        if !matches!(
            window.status,
            ExecutionWindowStatus::Exhausted
                | ExecutionWindowStatus::Checkpointed
                | ExecutionWindowStatus::Continued
        ) {
            return Ok(None);
        }

        let Some(checkpoint) = self
            .crud_store
            .list_turn_execution_checkpoints_for_window(window.id.as_str())
            .await?
            .into_iter()
            .last()
        else {
            return Ok(None);
        };

        let Ok(payload) =
            serde_json::from_value::<ExecutionCheckpointPayload>(checkpoint.payload_json.clone())
        else {
            return Ok(None);
        };
        // Continuation notifications carry the runtime window identity.  The
        // checkpoint's window_id is a database foreign key and must not be
        // leaked into the provider/runtime event contract.
        let runtime_window_id = window
            .metadata_json
            .get("runtimeWindowId")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned)
            .or_else(|| {
                payload
                    .window
                    .window_id
                    .as_ref()
                    .filter(|id| id.as_str() != window.id.as_str())
                    .cloned()
            })
            .unwrap_or_else(|| format!("{turn_id}:window:{}", window.window_index));

        Ok(Some(ExecutionCheckpointContext {
            window_id: runtime_window_id,
            window_index: window.window_index,
            checkpoint_id: checkpoint.id,
            checkpoint_kind: checkpoint_kind_label(checkpoint.checkpoint_kind),
            payload,
            usage: crate::turn_runtime_snapshot::execution_window_usage_snapshot(
                self.crud_store.as_ref(),
                turn_id,
            )
            .await?,
        }))
    }

    async fn prepare_execution_checkpoint_for_recovery(
        &self,
        workspace_id: &str,
        thread_id: &str,
        job: &RecoveryJobRecord,
        now_unix: i64,
    ) -> Result<Option<ExecutionCheckpointContext>> {
        let existing = self
            .execution_checkpoint_context_for_turn(thread_id, job.turn_id.as_str())
            .await?;
        if existing.is_some()
            || job.item_type.is_tool_item()
            || !matches!(
                job.trigger,
                RecoveryTrigger::Timeout
                    | RecoveryTrigger::ProviderError
                    | RecoveryTrigger::ExecutionWindowContinuation
                    | RecoveryTrigger::RuntimeFailure
            )
        {
            return Ok(existing);
        }

        let Some(snapshot) = self
            .crud_store
            .get_turn_runtime_snapshot(job.turn_id.as_str())
            .await?
        else {
            return Ok(None);
        };
        if snapshot.workspace_id != workspace_id || snapshot.thread_id != thread_id {
            return Ok(None);
        }
        let input = serde_json::from_str::<Vec<UserInput>>(snapshot.input_json.as_str())?;
        let reason = if job.trigger == RecoveryTrigger::ProviderError {
            ExecutionWindowExhaustionReason::ProviderFailureContinuation
        } else {
            ExecutionWindowExhaustionReason::RuntimeShutdownContinuation
        };
        let interrupted_by =
            if reason == ExecutionWindowExhaustionReason::ProviderFailureContinuation {
                "provider_failure_recovery"
            } else {
                "runtime_failure_recovery"
            };
        let terminal_reason = job
            .last_error
            .as_deref()
            .or(job.reason.as_deref())
            .unwrap_or("recoverable turn execution failure");

        self.checkpoint_running_execution_window(
            workspace_id,
            thread_id,
            job.turn_id.as_str(),
            input.as_slice(),
            snapshot.model.as_str(),
            snapshot.provider_name.as_str(),
            now_unix,
            reason,
            TurnExecutionCheckpointKind::WindowExhausted,
            interrupted_by,
            terminal_reason,
        )
        .await?;

        self.execution_checkpoint_context_for_turn(thread_id, job.turn_id.as_str())
            .await
    }

    async fn restored_recovery_turn_request(
        &self,
        thread_id: &str,
        turn_id: &str,
        now_unix: i64,
    ) -> Result<RestoredRecoveryTurnRequestLookup> {
        let Some((workspace_id, turn)) = self.crud_store.get_turn(thread_id, turn_id).await? else {
            return Ok(RestoredRecoveryTurnRequestLookup::Unavailable(
                RestoredRecoveryTurnUnavailable::TurnNotFound,
            ));
        };
        if turn.status != TurnStatus::InProgress {
            return Ok(RestoredRecoveryTurnRequestLookup::Unavailable(
                RestoredRecoveryTurnUnavailable::TurnNotInProgress,
            ));
        }

        let Some(snapshot) = self.crud_store.get_turn_runtime_snapshot(turn_id).await? else {
            return Ok(RestoredRecoveryTurnRequestLookup::Unavailable(
                RestoredRecoveryTurnUnavailable::MissingRuntimeSnapshot,
            ));
        };
        if snapshot.thread_id != thread_id || snapshot.workspace_id != workspace_id {
            warn!(
                thread_id,
                turn_id,
                workspace_id,
                snapshot_thread_id = snapshot.thread_id,
                snapshot_workspace_id = snapshot.workspace_id,
                "turn runtime snapshot does not match recovery target"
            );
            return Ok(RestoredRecoveryTurnRequestLookup::Unavailable(
                RestoredRecoveryTurnUnavailable::SnapshotMismatch,
            ));
        }

        if let Err(error) = self
            .revalidate_persisted_turn_execution_authorization(
                workspace_id.as_str(),
                thread_id,
                turn_id,
            )
            .await
        {
            return Ok(RestoredRecoveryTurnRequestLookup::Unavailable(
                RestoredRecoveryTurnUnavailable::SnapshotInvalid {
                    error: format!(
                        "failed to revalidate current skill projection before recovery: {error:#}"
                    ),
                },
            ));
        }

        let agent_skill_overlay =
            match crate::turn_runtime_snapshot::restore_agent_skill_overlay_from_snapshot(
                self.crud_store.as_ref(),
                workspace_id.as_str(),
                &snapshot,
            )
            .await
            {
                Ok(overlay) => overlay,
                Err(error) => {
                    return Ok(RestoredRecoveryTurnRequestLookup::Unavailable(
                        RestoredRecoveryTurnUnavailable::SnapshotInvalid {
                            error: format!(
                                "failed to restore exact pinned Agent skill versions: {error:#}"
                            ),
                        },
                    ));
                }
            };

        let mut request =
            match crate::turn_runtime_snapshot::restored_recovery_turn_request_from_snapshot(
                self.crud_store.as_ref(),
                &snapshot,
                turn.permission_profile,
                match self
                    .crud_store
                    .get_turn_execution_security_snapshot(turn_id)
                    .await
                {
                    Ok(Some(security_snapshot)) => security_snapshot.snapshot,
                    Ok(None) => {
                        return Ok(RestoredRecoveryTurnRequestLookup::Unavailable(
                            RestoredRecoveryTurnUnavailable::MissingExecutionSecuritySnapshot,
                        ));
                    }
                    Err(error) => {
                        return Ok(RestoredRecoveryTurnRequestLookup::Unavailable(
                            RestoredRecoveryTurnUnavailable::SnapshotInvalid {
                                error: format!("{error:#}"),
                            },
                        ));
                    }
                },
                agent_skill_overlay,
            )
            .await
            {
                Ok(request) => request,
                Err(error) => {
                    return Ok(RestoredRecoveryTurnRequestLookup::Unavailable(
                        RestoredRecoveryTurnUnavailable::SnapshotInvalid {
                            error: format!("{error:#}"),
                        },
                    ));
                }
            };
        let skills_context =
            match crate::message::skills::workspace::skills_runtime_context_from_config(
                &self.tool_loop_config,
                workspace_id.as_str(),
            ) {
                Ok(context) => context,
                Err(error) => {
                    return Ok(RestoredRecoveryTurnRequestLookup::Unavailable(
                        RestoredRecoveryTurnUnavailable::SnapshotInvalid {
                            error: format!("failed to resolve recovery skills context: {error:#}"),
                        },
                    ));
                }
            };
        request.skill_catalog =
            match crate::message::skills::workspace::load_skills_catalog_from_store(
                self.crud_store.as_ref(),
                workspace_id.as_str(),
                &skills_context,
            )
            .await
            {
                Ok(catalog) => catalog,
                Err(error) => {
                    return Ok(RestoredRecoveryTurnRequestLookup::Unavailable(
                        RestoredRecoveryTurnUnavailable::SnapshotInvalid {
                            error: format!("failed to load recovery skill catalog: {error:#}"),
                        },
                    ));
                }
            };
        self.checkpoint_running_execution_window(
            workspace_id.as_str(),
            thread_id,
            request.turn_id.as_str(),
            request.input.as_slice(),
            request.model.as_str(),
            request.provider_name.as_str(),
            now_unix,
            ExecutionWindowExhaustionReason::RuntimeShutdownContinuation,
            TurnExecutionCheckpointKind::StartupRecovery,
            "startup_recovery",
            "agent loop was restored after process loss",
        )
        .await?;
        match self
            .execution_window_continuation_admission_for_turn(
                request.turn_id.as_str(),
                Some(request.execution_window_index),
            )
            .await?
        {
            ExecutionWindowContinuationAdmission::Open { window_index } => {
                request.execution_window_index = window_index;
            }
            ExecutionWindowContinuationAdmission::Block {
                reason,
                stop_reason,
                ..
            } => {
                return Ok(RestoredRecoveryTurnRequestLookup::Unavailable(
                    RestoredRecoveryTurnUnavailable::ExecutionWindowContinuationBlocked {
                        reason,
                        stop_reason,
                    },
                ));
            }
        }
        Ok(RestoredRecoveryTurnRequestLookup::Available(request))
    }

    async fn revalidate_persisted_turn_execution_authorization(
        &self,
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
    ) -> Result<()> {
        let context = crate::authorization::ExecutionAuthorizationContext::load_for_turn(
            self.crud_store.as_ref(),
            turn_id,
        )
        .await
        .context("failed to load persisted execution authorization")?;
        let revalidated = self
            .execution_leases
            .revalidate_for_turn(
                self.crud_store.as_ref(),
                &context,
                workspace_id,
                thread_id,
                turn_id,
                crate::authorization::ResourceAction::AgentTurnStart,
                self.authorization_invalidation_hub
                    .current_revision()
                    .await
                    .context("recovery policy generation is unavailable")?,
            )
            .await
            .context("current execution authorization no longer permits recovery")?;

        let bindings = self
            .crud_store
            .find_turn_skill_bindings(turn_id)
            .await
            .context("failed to load persisted recovery skill bindings")?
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
        if context.skill_projection().is_some() || !bindings.is_empty() {
            context
                .verify_skill_projection(workspace_id, bindings.as_slice())
                .context("persisted recovery skill projection is stale or unbound")?;
        }

        if revalidated.resource_boundary()
            == crate::authorization::ExecutionResourceBoundary::RootThreadCapsule
        {
            let action_gate = crate::authorization::AuthorizationService::new().authorize_action(
                revalidated.principal()?.kind,
                revalidated.principal()?.role_key.as_ref(),
                crate::authorization::ResourceAction::SkillUse,
            );
            let resolver =
                crate::authorization::AuthorizationResolver::new(self.crud_store.as_ref().clone());
            let database = self.crud_store.database_connection();
            let active_learned = self
                .crud_store
                .list_active_agent_skill_versions(workspace_id)
                .await?
                .into_iter()
                .map(|version| (version.skill_id.clone(), version))
                .collect::<HashMap<_, _>>();
            for binding in &bindings {
                let authorization = resolver
                    .authorize_persisted_capability(
                        revalidated.principal()?,
                        &action_gate,
                        crate::authorization::ResourceAction::SkillUse,
                        workspace_id,
                        crate::authorization::CapabilityKind::Skill,
                        binding.skill_id.as_str(),
                    )
                    .await?;
                if !matches!(
                    authorization,
                    crate::authorization::ProofResolution::Authorized(_)
                ) {
                    bail!("current workspace policy no longer permits a projected recovery skill");
                }
                if binding.source_kind == "agent" {
                    let active = active_learned
                        .get(&binding.skill_id)
                        .context("projected learned recovery skill is no longer active")?;
                    if active.version.fingerprint != binding.fingerprint
                        || pioneer_crud::derive_member_learned_version_eligibility(
                            &database,
                            workspace_id,
                            active.version.id.as_str(),
                        )
                        .await?
                            != pioneer_crud::MemberLearnedVersionEligibility::Eligible
                    {
                        bail!("projected learned recovery skill is no longer eligible");
                    }
                }
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn checkpoint_running_execution_window(
        &self,
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
        input: &[UserInput],
        model: &str,
        provider_name: &str,
        now_unix: i64,
        reason: ExecutionWindowExhaustionReason,
        checkpoint_kind: TurnExecutionCheckpointKind,
        interrupted_by: &str,
        terminal_reason: &str,
    ) -> Result<()> {
        let completed_at = chrono::DateTime::<chrono::Utc>::from_timestamp(now_unix, 0)
            .map(|timestamp| timestamp.fixed_offset())
            .unwrap_or_else(|| chrono::Utc::now().fixed_offset());
        let window = match self
            .crud_store
            .latest_turn_execution_window(turn_id)
            .await?
        {
            Some(window) => window,
            None => {
                self.crud_store
                    .create_turn_execution_window(
                        NewTurnExecutionWindowRecord {
                            workspace_id: workspace_id.to_owned(),
                            thread_id: thread_id.to_owned(),
                            turn_id: turn_id.to_owned(),
                            window_index: 1,
                            status: ExecutionWindowStatus::Running,
                            exhaustion_reason: None,
                            agent_round_count: 0,
                            tool_call_count: 0,
                            provider_token_count: 0,
                            metadata_json: serde_json::json!({
                                "runtimeWindowId": format!("{turn_id}:window:1"),
                                "recoveredFromMissingWindow": true,
                            }),
                            started_at: completed_at,
                        },
                        completed_at,
                        completed_at,
                    )
                    .await?
            }
        };

        if window.status != ExecutionWindowStatus::Running {
            return Ok(());
        }

        let window_items = self
            .crud_store
            .list_turn_execution_window_items(turn_id, window.started_at.clone())
            .await?;
        let terminal_counts = self
            .crud_store
            .count_turn_execution_window_terminal_items_since(turn_id, window.started_at.clone())
            .await?;
        let agent_round_count = window
            .agent_round_count
            .max(terminal_counts.agent_round_count);
        let tool_summary = build_execution_checkpoint_tool_summary(
            window_items.as_slice(),
            EXECUTION_CHECKPOINT_DEFAULT_TOOL_DETAIL_LIMIT,
        );
        let tool_call_count = window.tool_call_count.max(
            terminal_counts
                .tool_call_count
                .max(tool_summary.requested_count),
        );
        let provider_token_count =
            (window.provider_token_count > 0).then_some(window.provider_token_count);
        // The provider-facing checkpoint payload carries the logical runtime
        // window identity. `window.id` is only the database row key used by
        // the checkpoint foreign key and must never cross the recovery
        // protocol boundary. Legacy rows without metadata get the same
        // deterministic identity used when a missing window is materialized.
        let runtime_window_id = window
            .metadata_json
            .get("runtimeWindowId")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned)
            .unwrap_or_else(|| format!("{turn_id}:window:{}", window.window_index));
        let payload = build_execution_checkpoint_payload(
            workspace_id,
            thread_id,
            turn_id,
            build_execution_checkpoint_original_request_summary(input),
            ExecutionCheckpointWindowSummary {
                window_id: Some(runtime_window_id),
                window_index: window.window_index,
                started_at_unix_ms: Some(window.started_at.timestamp_millis()),
                completed_at_unix_ms: Some(completed_at.timestamp_millis()),
                agent_round_count,
                tool_call_count,
                provider_token_count,
                exhaustion_reason: Some(reason),
            },
            build_execution_checkpoint_provider_budget_summary(
                ExecutionCheckpointProviderBudgetInput {
                    model: Some(model.to_owned()),
                    model_provider: Some(provider_name.to_owned()),
                    agent_round_count,
                    tool_call_count,
                    provider_token_count,
                    exhaustion_reason: Some(reason),
                    exhausted_limit: None,
                    exhausted_observed: None,
                },
            ),
            tool_summary,
            Vec::new(),
        );
        let mut metadata_json = window.metadata_json.clone();
        match metadata_json.as_object_mut() {
            Some(metadata) => {
                metadata.insert(
                    "interruptedBy".to_owned(),
                    serde_json::Value::String(interrupted_by.to_owned()),
                );
                metadata.insert(
                    "terminalReason".to_owned(),
                    serde_json::Value::String(terminal_reason.to_owned()),
                );
            }
            None => {
                metadata_json = serde_json::json!({
                    "interruptedBy": interrupted_by,
                    "terminalReason": terminal_reason,
                });
            }
        }

        let checkpoint_exists = self
            .crud_store
            .list_turn_execution_checkpoints_for_window(window.id.as_str())
            .await?
            .iter()
            .any(|checkpoint| checkpoint.checkpoint_kind == checkpoint_kind);
        if !checkpoint_exists {
            self.crud_store
                .save_turn_execution_checkpoint(NewTurnExecutionCheckpointRecord {
                    id: None,
                    window_id: window.id.clone(),
                    workspace_id: workspace_id.to_owned(),
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    checkpoint_kind,
                    payload_json: serde_json::to_value(payload)?,
                    created_at: completed_at.clone(),
                })
                .await?;
        }
        self.crud_store
            .mark_turn_execution_window_exhausted(
                window.id.as_str(),
                reason,
                pioneer_crud::TurnExecutionWindowStatsRecord {
                    agent_round_count,
                    tool_call_count,
                    provider_token_count: window.provider_token_count,
                    metadata_json,
                    completed_at: completed_at.clone(),
                    updated_at: completed_at.clone(),
                },
            )
            .await?;
        self.crud_store
            .mark_turn_execution_window_checkpointed(window.id.as_str(), completed_at)
            .await?;

        Ok(())
    }

    async fn execution_window_admission_for_turn(
        &self,
        turn_id: &str,
        observed_window_index: Option<u32>,
    ) -> Result<ExecutionWindowAdmissionDecision> {
        let stored_window_index = self
            .crud_store
            .latest_turn_execution_window(turn_id)
            .await?
            .map(|window| window.window_index);
        let legacy_cli_window_index =
            if stored_window_index.is_none() && observed_window_index.is_none() {
                let has_cli_execution = self
                    .crud_store
                    .latest_cli_runtime_turn_attempt(turn_id)
                    .await?
                    .is_some()
                    || self
                        .crud_store
                        .get_cli_runtime_turn_binding_control(turn_id)
                        .await?
                        .is_some();
                has_cli_execution.then_some(1)
            } else {
                None
            };
        let latest_window_index = [
            observed_window_index,
            stored_window_index,
            legacy_cli_window_index,
        ]
        .into_iter()
        .flatten()
        .filter(|index| *index > 0)
        .max();

        Ok(decide_execution_window_admission(
            latest_window_index,
            self.tool_loop_config
                .execution_windows
                .total
                .max_windows_per_turn,
        ))
    }

    async fn execution_window_continuation_admission_for_turn(
        &self,
        turn_id: &str,
        observed_window_index: Option<u32>,
    ) -> Result<ExecutionWindowContinuationAdmission> {
        match self
            .execution_window_admission_for_turn(turn_id, observed_window_index)
            .await?
        {
            ExecutionWindowAdmissionDecision::Open { window_index } => {
                let usage = crate::turn_runtime_snapshot::execution_window_usage_snapshot(
                    self.crud_store.as_ref(),
                    turn_id,
                )
                .await?;
                let total_budget = &self.tool_loop_config.execution_windows.total;
                if let Some(limit) = total_budget.max_tool_calls_per_turn
                    && usage.total_tool_calls >= u64::from(limit)
                {
                    return Ok(ExecutionWindowContinuationAdmission::Block {
                        stop_reason: None,
                        total_windows: usage.total_windows,
                        reason: format!(
                            "max_total_tool_calls_per_turn reached: limit={limit}, observed={}",
                            usage.total_tool_calls
                        ),
                    });
                }
                if let Some(limit) = total_budget.max_wall_clock_ms_per_turn
                    && usage.total_wall_clock_ms >= limit
                {
                    return Ok(ExecutionWindowContinuationAdmission::Block {
                        stop_reason: None,
                        total_windows: usage.total_windows,
                        reason: format!(
                            "max_total_wall_clock_ms_per_turn reached: limit={limit}, observed={}",
                            usage.total_wall_clock_ms
                        ),
                    });
                }
                if let Some(limit) = total_budget.max_provider_tokens_per_turn
                    && !usage.provider_token_usage_unknown
                    && usage.total_provider_tokens >= limit
                {
                    return Ok(ExecutionWindowContinuationAdmission::Block {
                        stop_reason: None,
                        total_windows: usage.total_windows,
                        reason: format!(
                            "max_total_provider_tokens_per_turn reached: limit={limit}, observed={}",
                            usage.total_provider_tokens
                        ),
                    });
                }
                let limit = self
                    .tool_loop_config
                    .execution_windows
                    .total
                    .max_consecutive_no_progress_windows
                    .max(1);
                if usage.consecutive_no_progress_windows >= limit {
                    return Ok(ExecutionWindowContinuationAdmission::Block {
                        stop_reason: Some(pioneer_protocol::RecoveryStopReason::NoProgress),
                        total_windows: usage.total_windows,
                        reason: execution_window_no_progress_reason(
                            limit,
                            usage.consecutive_no_progress_windows,
                        ),
                    });
                }
                Ok(ExecutionWindowContinuationAdmission::Open { window_index })
            }
            ExecutionWindowAdmissionDecision::Block {
                total_windows,
                max_windows_per_turn,
            } => Ok(ExecutionWindowContinuationAdmission::Block {
                stop_reason: None,
                total_windows,
                reason: execution_window_limit_reason(total_windows, max_windows_per_turn),
            }),
        }
    }

    async fn prepare_recovery_execution_window(
        &self,
        turn_id: &str,
        now_unix: i64,
        interrupted_by: &str,
        terminal_reason: &str,
    ) -> Result<ExecutionWindowContinuationAdmission> {
        let mut window = self
            .crud_store
            .latest_turn_execution_window(turn_id)
            .await?;
        if window.is_none() {
            let has_cli_execution = self
                .crud_store
                .latest_cli_runtime_turn_attempt(turn_id)
                .await?
                .is_some()
                || self
                    .crud_store
                    .get_cli_runtime_turn_binding_control(turn_id)
                    .await?
                    .is_some();
            if has_cli_execution
                && let Some((thread_id, workspace_id)) =
                    self.crud_store.get_turn_location(turn_id).await?
            {
                let completed_at = chrono::DateTime::<chrono::Utc>::from_timestamp(now_unix, 0)
                    .map(|timestamp| timestamp.fixed_offset())
                    .unwrap_or_else(|| chrono::Utc::now().fixed_offset());
                window = Some(
                    self.crud_store
                        .create_turn_execution_window(
                            NewTurnExecutionWindowRecord {
                                workspace_id,
                                thread_id,
                                turn_id: turn_id.to_owned(),
                                window_index: 1,
                                status: ExecutionWindowStatus::Running,
                                exhaustion_reason: None,
                                agent_round_count: 0,
                                tool_call_count: 0,
                                provider_token_count: 0,
                                metadata_json: serde_json::json!({
                                    "interruptedBy": interrupted_by,
                                    "terminalReason": terminal_reason,
                                    "recoveredFromMissingWindow": true,
                                }),
                                started_at: completed_at,
                            },
                            completed_at,
                            completed_at,
                        )
                        .await?,
                );
            }
        }

        if let Some(window) = window
            && window.status == ExecutionWindowStatus::Running
        {
            let Some((thread_id, workspace_id)) =
                self.crud_store.get_turn_location(turn_id).await?
            else {
                return self
                    .execution_window_continuation_admission_for_turn(turn_id, None)
                    .await;
            };
            let snapshot = self.crud_store.get_turn_runtime_snapshot(turn_id).await?;
            let binding = self
                .crud_store
                .get_cli_runtime_turn_binding_control(turn_id)
                .await?;
            let input = snapshot
                .as_ref()
                .and_then(|snapshot| {
                    serde_json::from_str::<Vec<UserInput>>(snapshot.input_json.as_str()).ok()
                })
                .unwrap_or_default();
            let model = snapshot
                .as_ref()
                .map(|snapshot| snapshot.model.clone())
                .or_else(|| binding.as_ref().and_then(|binding| binding.model.clone()))
                .unwrap_or_else(|| "native-cli".to_owned());
            let provider_name = snapshot
                .as_ref()
                .map(|snapshot| snapshot.provider_name.clone())
                .or_else(|| binding.as_ref().map(|binding| binding.runtime_kind.clone()))
                .unwrap_or_else(|| "native-cli".to_owned());

            self.checkpoint_running_execution_window(
                workspace_id.as_str(),
                thread_id.as_str(),
                turn_id,
                input.as_slice(),
                model.as_str(),
                provider_name.as_str(),
                now_unix,
                ExecutionWindowExhaustionReason::RuntimeShutdownContinuation,
                TurnExecutionCheckpointKind::WindowExhausted,
                interrupted_by,
                terminal_reason,
            )
            .await?;
        }

        self.execution_window_continuation_admission_for_turn(turn_id, None)
            .await
    }
}

fn checkpoint_kind_label(kind: pioneer_crud::TurnExecutionCheckpointKind) -> String {
    serde_json::to_value(kind)
        .ok()
        .and_then(|value| value.as_str().map(str::to_owned))
        .unwrap_or_else(|| "unknown".to_owned())
}

impl RecoveryCoordinator {
    async fn policy_for_timeout_candidate(
        &self,
        candidate: &TimeoutCandidate,
    ) -> Result<TimeoutRecoveryPolicyDecision> {
        // Rehydrating an already-started native CLI turn is observation, not
        // replay. Prefer its durable binding over the tool replay policy so a
        // missing or non-idempotent tool snapshot cannot hide an execution
        // that Codex/Claude may still be running.
        if candidate.execution_class == pioneer_protocol::TurnItemExecutionClass::Standard
            && candidate.item_type == TurnItemType::CommandExecution
            && let Some(binding) = self
                .crud_store
                .get_cli_runtime_turn_binding_control(candidate.turn_id.as_str())
                .await?
            && matches!(
                binding.status.as_str(),
                crate::cli_runtime::turn_binding::CLI_RUNTIME_TURN_STATUS_STARTING
                    | crate::cli_runtime::turn_binding::CLI_RUNTIME_TURN_STATUS_RUNNING
            )
            && binding
                .native_turn_id
                .as_deref()
                .is_some_and(|native_turn_id| !native_turn_id.trim().is_empty())
        {
            return Ok(TimeoutRecoveryPolicyDecision {
                policy: RecoveryPolicy {
                    action: RecoveryAction::RehydrateTurnState,
                    max_attempts: 3,
                    base_backoff_secs: 2,
                    max_wall_clock_secs: TURN_RECOVERY_MAX_WALL_CLOCK_SECS,
                    no_progress_limit: 3,
                },
                policy_source: TimeoutRecoveryPolicySource::CliRuntimeBinding,
                tool_snapshot: None,
            });
        }

        let base_policy = self
            .policy_registry
            .policy_for_item_type(candidate.item_type);

        if !candidate.item_type.is_tool_item() {
            return Ok(TimeoutRecoveryPolicyDecision {
                policy: base_policy,
                policy_source: TimeoutRecoveryPolicySource::ItemTypeRegistry,
                tool_snapshot: None,
            });
        }

        let Some(item) = self
            .crud_store
            .get_turn_item(candidate.turn_id.as_str(), candidate.item_id.as_str())
            .await?
        else {
            return Ok(TimeoutRecoveryPolicyDecision {
                policy: conservative_missing_tool_snapshot_policy(base_policy),
                policy_source: TimeoutRecoveryPolicySource::ToolItemMissingSnapshot,
                tool_snapshot: None,
            });
        };

        if let Some(snapshot) = item.recovery_policy() {
            let mut policy = policy_from_tool_snapshot(snapshot);
            // The recovery metadata is descriptive; it is not an operation
            // ledger.  Until a tool is explicitly backed by a durable
            // idempotency record, replaying a partially completed
            // RequiresKey/SessionBound side effect is unsafe.  Preserve the
            // checkpoint and let the resumable path await reconciliation rather
            // than silently issuing the side effect twice.
            if matches!(
                snapshot.idempotency_mode,
                ToolRecoveryIdempotencyMode::RequiresKey
                    | ToolRecoveryIdempotencyMode::SessionBound
            ) {
                policy.action = RecoveryAction::BlockResumable;
                policy.max_attempts = 0;
                policy.base_backoff_secs = 0;
            }
            return Ok(TimeoutRecoveryPolicyDecision {
                policy,
                policy_source: TimeoutRecoveryPolicySource::ToolItemSnapshot,
                tool_snapshot: Some(snapshot.clone()),
            });
        }

        Ok(TimeoutRecoveryPolicyDecision {
            policy: conservative_missing_tool_snapshot_policy(base_policy),
            policy_source: TimeoutRecoveryPolicySource::ToolItemMissingSnapshot,
            tool_snapshot: None,
        })
    }

    async fn backfill_timeout_jobs(
        &self,
        now_unix: i64,
        limit: u64,
    ) -> Result<SupervisionAuditBatch> {
        let mut errors = Vec::new();
        let (after, mut upper) = self.timeout_backfill_scan.lock().await.clone();
        if upper.is_none() {
            upper = self.crud_store.control_turn_item_attempt_upper_id().await?;
            self.timeout_backfill_scan.lock().await.1 = upper.clone();
        }
        let Some(upper) = upper.as_deref() else {
            return Ok(SupervisionAuditBatch {
                events: Vec::new(),
                has_more: false,
                errors,
            });
        };
        let (candidates, next) = self
            .crud_store
            .list_unqueued_timeout_candidate_page(limit, after.as_deref(), Some(upper))
            .await?;
        let has_more = next.is_some();
        let mut events = Vec::new();

        for candidate in candidates {
            let result: Result<()> = async {
                let liveness = self
                    .crud_store
                    .get_turn_liveness(candidate.turn_id.as_str())
                    .await?;
                if let TimeoutRecoveryClassification::SuppressRecoveryBecauseTurnProgressed {
                    liveness,
                } = classify_timeout_candidate_liveness(&candidate, liveness.as_ref())
                {
                    let context = timeout_recovery_suppression_context(&candidate, &liveness);
                    let _ = self
                        .crud_store
                        .suppress_timeout_candidate_recovery(
                            &candidate,
                            TIMEOUT_RECOVERY_SUPPRESSED_TURN_PROGRESS,
                            context,
                            now_unix,
                        )
                        .await?;
                    return Ok(());
                }

                if self
                    .suppress_timeout_recovery_if_turn_not_in_progress(&candidate, now_unix)
                    .await?
                {
                    return Ok(());
                }

                match self
                    .record_recovery_timeout_failure(&candidate, now_unix)
                    .await?
                {
                    RecoveryTimeoutOutcome::Recorded(_, active_events) => {
                        events.extend(active_events)
                    }
                    RecoveryTimeoutOutcome::Stale => {}
                    RecoveryTimeoutOutcome::NoActiveRecovery => {
                        let outcome = self.enqueue_timeout_job(&candidate, now_unix).await?;
                        events.push(recovery_enqueue_event_from_outcome(
                            &candidate,
                            RecoveryTrigger::Timeout,
                            outcome,
                        ));
                    }
                }
                Ok(())
            }
            .await;
            if let Err(error) = result {
                errors.push(format!("timeout backfill candidate: {error:#}"));
            }
        }

        *self.timeout_backfill_scan.lock().await = (next, has_more.then(|| upper.to_owned()));
        Ok(SupervisionAuditBatch {
            events,
            has_more,
            errors,
        })
    }

    async fn policy_for_recovery_job(&self, job: &RecoveryJobRecord) -> Result<RecoveryPolicy> {
        Ok(RecoveryPolicy {
            action: job.action,
            max_attempts: job.max_attempts,
            base_backoff_secs: policy_snapshot_u64(job, "base_backoff_secs").unwrap_or(1),
            // Legacy snapshots predate the single hour-long compaction/retry
            // operation. Preserve their admission time, never restart the clock.
            max_wall_clock_secs: if job.action == RecoveryAction::CompactHistory
                && matches!(
                    job.error_class,
                    Some(
                        ProviderFailureClass::ContextTooLarge | ProviderFailureClass::PromptTooLong
                    )
                ) {
                pioneer_compaction::OPERATION_MILLIS / 1000
            } else {
                policy_snapshot_u64(job, "max_wall_clock_secs").unwrap_or(60)
            },
            no_progress_limit: policy_snapshot_i64(job, "no_progress_limit")
                .unwrap_or(job.max_attempts),
        })
    }

    pub(crate) async fn retained_provider_history_for_turn(
        &self,
        turn_id: &str,
    ) -> Result<Vec<RetainedProviderHistoryMessage>> {
        use pioneer_agent::compaction::thread_pages;
        use pioneer_crud::compaction::PagedSource;
        let store = self.crud_store.with_maintenance_access();
        let (thread, workspace) = store
            .get_turn_location(turn_id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("retained history scope is missing"))?;
        let high_water = store
            .compaction_source_high_water(
                &workspace,
                &thread,
                turn_id,
                PagedSource::ProviderContext,
            )
            .await?;
        let mut after = 0;
        let mut rows = Vec::new();
        let mut sources = HashMap::new();
        let mut presentations = HashMap::new();
        let mut replays = HashMap::new();
        let mut dispatched_page_rounds = HashSet::new();
        while after < high_water {
            let page = store
                .compaction_source_metadata_page(
                    &workspace,
                    &thread,
                    turn_id,
                    PagedSource::ProviderContext,
                    after,
                )
                .await?;
            anyhow::ensure!(
                page.next_sequence > after,
                "retained history source disappeared"
            );
            after = page.next_sequence;
            for row in page.entries.into_iter().filter(|row| {
                row.sequence <= high_water
                    && pioneer_crud::compaction::model_history_context_source(&row.source_type)
            }) {
                if row.source_type == "runtime_context_v1"
                    && let Some(unit) = row
                        .item_id
                        .as_deref()
                        .and_then(thread_pages::dispatch_target)
                {
                    dispatched_page_rounds.insert(unit.to_owned());
                    continue;
                }
                if let Some(item) = crate::compaction::thread_pages::replay_target(
                    &row.source_type,
                    row.item_id.as_deref(),
                ) {
                    anyhow::ensure!(
                        replays.insert(item.to_owned(), row.reference).is_none(),
                        "duplicate tool replay record"
                    );
                    continue;
                }
                if let Some(item) = crate::compaction::thread_pages::presentation_target(
                    &row.source_type,
                    row.item_id.as_deref(),
                ) {
                    anyhow::ensure!(
                        presentations
                            .insert(item.to_owned(), row.reference)
                            .is_none(),
                        "duplicate retained thread page presentation"
                    );
                    continue;
                }
                let payload = match row.payload {
                    Some(payload) => payload,
                    None => store
                        .compaction_reference_payload(&workspace, &thread, &row.reference)
                        .await?
                        .ok_or_else(|| anyhow::anyhow!("retained source revision disappeared"))?,
                };
                sources.insert(row.sequence, row.reference);
                rows.push(RetainedProviderHistoryRow {
                    sequence: row.sequence,
                    source: row.source_type,
                    item_id: row.item_id,
                    #[cfg(test)]
                    tool_name: row.tool_name,
                    payload,
                });
            }
        }
        let last_assistant_sequence = rows
            .iter()
            .filter(|row| row.source == "assistant_round")
            .map(|row| row.sequence)
            .max();
        // Legacy assistant calls cannot be replayed with their cleanup-eligible
        // tool_result rows. Dropping that sequence is safe only when durable
        // terminal item state proves every call completed. Never inspect the
        // excluded tool_result payload to make this decision.
        let mut verified_legacy = HashSet::new();
        for row in rows.iter().filter(|row| row.source == "assistant_round") {
            if serde_json::from_str::<pioneer_provider::CanonicalProviderRoundEnvelope>(
                &row.payload,
            )
            .is_ok()
            {
                continue;
            }
            let legacy: ChatMessage = serde_json::from_str(&row.payload)?;
            let calls = validated_legacy_assistant_calls(turn_id, &legacy)?;
            for call in calls {
                anyhow::ensure!(
                    crate::compaction::retained_shell_outcome(
                        &store, &workspace, &thread, turn_id, &call.id, &call.id, &call.name,
                    )
                    .await?
                    .is_some(),
                    "incomplete legacy tool outcome for call `{}`",
                    call.id
                );
            }
            verified_legacy.insert(row.sequence);
        }
        rows.retain(|row| !verified_legacy.contains(&row.sequence));
        // Capture the exact round/item mapping before the existing recovery
        // assembler orders results and synthesizes safe interrupted observations.
        let origins = hydrated_retained_history_origins(
            &store, &workspace, &thread, turn_id, &rows, &sources,
        )
        .await?;
        // A terminal shell item is acknowledged before the replay row. Recover
        // that known outcome if the process stopped between the two appends.
        let recorded_items = rows
            .iter()
            .filter(|row| row.source == "tool_result_v2")
            .filter_map(|row| row.item_id.as_deref())
            .collect::<HashSet<_>>();
        let mut recovered = HashMap::new();
        let mut recovered_sources = HashMap::new();
        for row in rows.iter().filter(|row| row.source == "assistant_round") {
            let Ok(envelope) = serde_json::from_str::<
                pioneer_provider::CanonicalProviderRoundEnvelope,
            >(&row.payload) else {
                continue;
            };
            for identity in &envelope.calls {
                if recorded_items.contains(identity.turn_item_id.as_str()) {
                    continue;
                }
                let call = envelope
                    .message
                    .tool_calls
                    .as_ref()
                    .and_then(|calls| calls.get(identity.ordinal as usize))
                    .ok_or_else(|| anyhow::anyhow!("canonical call ordinal is missing"))?;
                anyhow::ensure!(
                    call.id == identity.provider_call_id,
                    "canonical call identity mismatch"
                );
                if let Some((source, message)) =
                    crate::compaction::recover_undelivered_shell_outcome(
                        &store,
                        &workspace,
                        &thread,
                        turn_id,
                        &identity.turn_item_id,
                        &identity.provider_call_id,
                        &call.name,
                    )
                    .await?
                {
                    anyhow::ensure!(
                        recovered
                            .insert(identity.turn_item_id.clone(), message)
                            .is_none(),
                        "terminal item belongs to multiple rounds"
                    );
                    recovered_sources.insert(identity.turn_item_id.clone(), source);
                }
            }
        }
        let mut pending_approvals = HashMap::new();
        if let Some(round) = last_assistant_sequence.and_then(|sequence| origins.get(&sequence)) {
            let missing = round
                .tools
                .values()
                .filter(|tool| tool.provenance.is_none() && !recovered.contains_key(&tool.item_id))
                .map(|tool| tool.item_id.as_str())
                .collect::<HashSet<_>>();
            if !missing.is_empty() {
                pending_approvals =
                    undelivered_command_approvals(&store, &workspace, &thread, turn_id, &missing)
                        .await?;
            }
        }
        let mut resumable_item_ids = HashSet::new();
        for tool in origins.values().flat_map(|round| round.tools.values()) {
            if tool.provenance.is_some()
                || recovered.contains_key(&tool.item_id)
                || pending_approvals.contains_key(&tool.item_id)
            {
                continue;
            }
            if crate::compaction::retained_tool_policy(
                &store,
                &workspace,
                &thread,
                turn_id,
                &tool.item_id,
            )
            .await?
            .is_some_and(|policy| {
                policy.can_resume && policy.idempotency_mode == ToolRecoveryIdempotencyMode::Safe
            }) {
                resumable_item_ids.insert(tool.item_id.clone());
            }
        }
        let runtime_replays = rows
            .iter()
            .filter(|row| row.source == "runtime_context_v1")
            .filter_map(|row| Some((row.sequence, replays.get(row.item_id.as_ref()?)?)))
            .collect::<HashMap<_, _>>();
        let mut retained = assemble_retained_provider_history_with_outcomes(
            turn_id,
            rows,
            &resumable_item_ids,
            &recovered,
            &pending_approvals,
        )?;
        let mut round = None;
        let mut can_complete_page_selection = false;
        for entry in &mut retained {
            if entry.message.role == Role::Assistant {
                round = origins.get(&entry.sequence);
                // Only a complete latest round recorded by the fenced writer
                // can have pending pages. Every earlier send remains fixed.
                can_complete_page_selection = last_assistant_sequence == Some(entry.sequence)
                    && round.is_some_and(|origin| {
                        !dispatched_page_rounds.contains(&origin.assistant.unit_id)
                    });
                if let Some(origin) = round {
                    entry.message.provenance = Some(origin.assistant.clone());
                }
            } else if entry.message.role == Role::User {
                if let Some(origin) = origins.get(&entry.sequence) {
                    entry.message.provenance = Some(origin.assistant.clone());
                }
                if let Some(source) = runtime_replays.get(&entry.sequence) {
                    let replay = crate::compaction::thread_pages::read_replay(
                        &store,
                        &workspace,
                        &thread,
                        Some(*source),
                    )
                    .await?;
                    let Some(thread_pages::ResultReplay::Task { outcomes }) = replay else {
                        anyhow::bail!("task notice has an invalid replay record");
                    };
                    pioneer_agent::task_observation::save_observations(
                        &mut entry.message,
                        &outcomes,
                    );
                }
                round = None;
            } else if entry.message.role == Role::Tool {
                let origin = round.and_then(|round| {
                    entry
                        .message
                        .tool_call_id
                        .as_ref()
                        .and_then(|id| round.tools.get(id))
                });
                let Some(origin) = origin else {
                    if let Some(item) = entry.message.tool_call_id.as_ref() {
                        let reference = serde_json::json!({"workspace_id": workspace, "thread_id": thread, "turn_id": turn_id, "item_id": item}).to_string();
                        entry.message = pioneer_agent::compaction::restored_tool_result_message(
                            &entry.message,
                            &reference,
                        )?;
                    }
                    continue;
                };
                // Synthetic interrupted observations have no retained outcome;
                // leave them protected and do not fabricate a durable source.
                let Some(mut provenance) = origin.provenance.clone().or_else(|| {
                    recovered_sources.get(&origin.item_id).and_then(|source| {
                        round.map(|round| {
                            let mut provenance = round.assistant.clone();
                            provenance.sources = vec![pioneer_provider::MessageSourceRef {
                                scope: source.scope.clone(),
                                id: source.id.clone(),
                                version: source.version.clone(),
                            }];
                            provenance
                        })
                    })
                }) else {
                    continue;
                };
                if let Some(full) = store
                    .compaction_tool_item_reference(&workspace, &thread, turn_id, &origin.item_id)
                    .await?
                {
                    provenance.sources = vec![pioneer_provider::MessageSourceRef {
                        scope: full.scope,
                        id: full.id,
                        version: full.version,
                    }];
                }
                entry.message.provenance = Some(provenance);
                let reference = serde_json::json!({"workspace_id": workspace, "thread_id": thread, "turn_id": turn_id, "item_id": origin.item_id});
                let presentation = presentations.get(&origin.item_id);
                let replay = crate::compaction::thread_pages::read_replay(
                    &store,
                    &workspace,
                    &thread,
                    replays.get(&origin.item_id),
                )
                .await?;
                let deferrable = can_complete_page_selection
                    && presentation.is_none()
                    && origin.provenance.is_some()
                    && matches!(&replay, Some(thread_pages::ResultReplay::Page { page }) if page.deferrable);
                entry.message =
                    if replay.is_none() && thread_pages::is_thread_reader(&entry.message) {
                        // Old active rounds stored the raw body after sending its
                        // framed view. Completed-history snapshots keep their own
                        // already recorded representation.
                        thread_pages::restore_frame(&entry.message, None)?
                    } else {
                        crate::compaction::thread_pages::restore_tool_result(
                            &store,
                            &entry.message,
                            &reference.to_string(),
                            presentation,
                            replay.as_ref(),
                        )
                        .await?
                    };
                if deferrable {
                    thread_pages::mark_recovered(&mut entry.message, reference);
                }
                if let Some(thread_pages::ResultReplay::Task { outcomes }) = replay {
                    pioneer_agent::task_observation::save_observations(
                        &mut entry.message,
                        &outcomes,
                    );
                } else {
                    restore_legacy_task_observations(
                        &store,
                        turn_id,
                        &origin.item_id,
                        &mut entry.message,
                    )
                    .await?;
                }
            }
        }
        if crate::compaction::legacy_task_notices::restore(
            &store,
            &workspace,
            &thread,
            turn_id,
            &mut retained,
        )
        .await
        .is_err()
        {
            tracing::debug!("exact legacy task notice proof unavailable during recovery");
        }
        Ok(retained)
    }

    async fn cancel_other_open_jobs_after_terminal_recovery(
        &self,
        turn_id: &str,
        terminal_job_id: &str,
        now_unix: i64,
    ) -> Result<()> {
        let _ = self
            .crud_store
            .cancel_open_recovery_jobs_for_turn(
                turn_id,
                Some(terminal_job_id),
                Some("terminal recovery outcome; pending recovery jobs cancelled".to_owned()),
                now_unix,
            )
            .await?;
        Ok(())
    }

    async fn active_recovery_exists_for_turn(&self, turn_id: &str) -> Result<bool> {
        Ok(!self
            .crud_store
            .find_recovery_jobs_by_turn_and_status(turn_id, RecoveryJobStatus::Active)
            .await?
            .is_empty())
    }

    async fn turn_accepts_recovery(&self, turn_id: &str) -> Result<bool> {
        let Some((thread_id, _workspace_id)) = self.crud_store.get_turn_location(turn_id).await?
        else {
            return Ok(false);
        };
        let Some((_workspace_id, turn)) = self
            .crud_store
            .get_turn(thread_id.as_str(), turn_id)
            .await?
        else {
            return Ok(false);
        };
        Ok(turn.status == TurnStatus::InProgress)
    }

    pub async fn suppress_timeout_recovery_if_turn_not_in_progress(
        &self,
        candidate: &TimeoutCandidate,
        now_unix: i64,
    ) -> Result<bool> {
        if self
            .turn_accepts_recovery(candidate.turn_id.as_str())
            .await?
        {
            return Ok(false);
        }

        let _ = self
            .crud_store
            .mark_attempt_recovery_action(
                candidate.attempt_id.as_str(),
                RecoveryAction::MarkFailed,
                now_unix,
            )
            .await?;
        Ok(true)
    }

    async fn open_recovery_for_turn(&self, turn_id: &str) -> Result<Option<RecoveryJobRecord>> {
        self.crud_store
            .find_unresolved_recovery_job_for_turn(turn_id)
            .await
    }

    async fn build_attempt_plan(
        &self,
        job: &RecoveryJobRecord,
        attempt_number: u32,
    ) -> Result<RecoveryAttemptPlan> {
        if job.trigger != RecoveryTrigger::ProviderError {
            return Ok(RecoveryAttemptPlan::default());
        }

        if let Some(failure) = job
            .diagnostic
            .as_ref()
            .and_then(|diagnostic| diagnostic.last_failure.as_ref())
            .filter(|failure| failure.http_status == Some(403))
        {
            // The latest structured failure survives reload and can differ
            // from the admission class. Keep the persisted episode budgets,
            // but never apply class-based request mutations to an HTTP 403.
            // Legacy prose alone is not evidence of an HTTP response status.
            // This flag overwrites the execution option, so preserve the
            // last actual transport rather than re-enabling streaming.
            return Ok(RecoveryAttemptPlan {
                force_non_stream: failure.transport
                    == pioneer_protocol::ProviderTransportKind::NonStream,
                ..Default::default()
            });
        }

        let class = job.error_class.unwrap_or(ProviderFailureClass::Unknown);

        let mut plan = RecoveryAttemptPlan::default();

        match class {
            ProviderFailureClass::NetworkTransient
            | ProviderFailureClass::RateLimit
            | ProviderFailureClass::Provider5xx
            | ProviderFailureClass::EmptyResponse => {}
            ProviderFailureClass::StreamStall | ProviderFailureClass::StreamTruncated => {
                if attempt_number >= STREAM_TO_NON_STREAM_FALLBACK_ATTEMPT {
                    plan.force_non_stream = true;
                }
            }
            ProviderFailureClass::ResponseProtocol => {
                if attempt_number == 1
                    && job.action == RecoveryAction::DisableStreaming
                    && matches!(
                        job.transport_stage,
                        Some(ProviderFailureStage::MidStream | ProviderFailureStage::Finalize)
                    )
                    && provider_snapshot_field(job, "transport") == Some("stream")
                    && job.policy_snapshot["is_recoverable_hint"].as_bool() == Some(true)
                {
                    plan.force_non_stream = true;
                } else {
                    plan.terminal_reason =
                        Some("provider response protocol fallback is unavailable".to_owned());
                }
            }
            ProviderFailureClass::UnsupportedStreaming => {
                if provider_snapshot_field(job, "transport") == Some("stream") {
                    plan.force_non_stream = true;
                } else {
                    plan.terminal_reason = Some(
                        "provider rejected a non-stream request as unsupported streaming; no deterministic request change is available"
                            .to_owned(),
                    );
                }
            }
            ProviderFailureClass::AuthExpired
            | ProviderFailureClass::AuthOrPermission
            | ProviderFailureClass::PermissionDenied => {
                plan.refresh_provider_auth = true;
            }
            ProviderFailureClass::ModelNotFound => {
                plan.model_override = self.select_fallback_model(job).await?;
                if plan.model_override.is_none() {
                    plan.terminal_reason =
                        Some("model_not_found recovery has no fallback model".to_owned());
                }
            }
            ProviderFailureClass::PromptTooLong | ProviderFailureClass::ContextTooLarge => {
                plan.compact_history = true;
            }
            ProviderFailureClass::MaxOutputTokens => {
                plan.continue_generation = true;
            }
            ProviderFailureClass::UnsupportedParameter => {
                plan.terminal_reason = Some(
                    "provider rejected an unsupported parameter, but no adapter-supplied deterministic parameter removal is available"
                        .to_owned(),
                );
            }
            ProviderFailureClass::MalformedProviderRequest
            | ProviderFailureClass::ProviderRejected
            | ProviderFailureClass::InvalidRequest => {
                plan.terminal_reason = Some(
                    "provider rejected the request; unchanged invalid request will not be sent again"
                        .to_owned(),
                );
            }
            ProviderFailureClass::UnsupportedCapability => {
                plan.terminal_reason = Some(
                    "provider rejected an unspecified capability; no deterministic request change is available"
                        .to_owned(),
                );
            }
            ProviderFailureClass::UnsupportedToolCalling => {
                if provider_snapshot_field(job, "transport") == Some("stream") {
                    plan.force_non_stream = true;
                }
                plan.disable_tool_calling = true;
            }
            ProviderFailureClass::UnsupportedImageInput => {
                if provider_snapshot_field(job, "transport") == Some("stream") {
                    plan.force_non_stream = true;
                }
                plan.disable_image_input = true;
            }
            ProviderFailureClass::Unknown => {
                plan.terminal_reason = Some(
                    "provider failure is not classified as transient and has no deterministic recovery action"
                        .to_owned(),
                );
            }
        }

        Ok(plan)
    }

    async fn select_fallback_model(&self, job: &RecoveryJobRecord) -> Result<Option<String>> {
        if let Some(configured) = provider_snapshot_field(job, "fallback_model")
            && !configured.trim().is_empty()
        {
            return Ok(Some(configured.to_owned()));
        }

        Ok(None)
    }
}

fn provider_snapshot_field<'a>(job: &'a RecoveryJobRecord, key: &str) -> Option<&'a str> {
    job.policy_snapshot.get(key)?.as_str()
}

async fn restore_legacy_task_observations(
    store: &pioneer_crud::CrudStore,
    turn: &str,
    item: &str,
    message: &mut ChatMessage,
) -> Result<()> {
    use pioneer_agent::task_observation;
    let Some(name) = message
        .name
        .as_deref()
        .filter(|name| task_observation::reports_terminal_outcome(name))
    else {
        return Ok(());
    };
    let outcomes = task_observation::observed_terminal_task_outcomes_from_message(message);
    if !outcomes.is_empty()
        && matches!(
            store.get_turn_item(turn, item).await?,
            Some(pioneer_protocol::TurnItem::DynamicToolCall {
                tool_name, status: pioneer_protocol::ToolCallStatus::Completed,
                success: Some(true), ..
            }) if tool_name == name
        )
    {
        task_observation::save_observations(message, &outcomes);
    }
    Ok(())
}

struct RetainedRoundOrigins {
    assistant: pioneer_provider::MessageProvenance,
    tools: HashMap<String, RetainedToolOrigin>,
}
struct RetainedToolOrigin {
    item_id: String,
    provenance: Option<pioneer_provider::MessageProvenance>,
}

async fn hydrated_retained_history_origins(
    store: &pioneer_crud::CrudStore,
    workspace: &str,
    thread: &str,
    turn: &str,
    rows: &[RetainedProviderHistoryRow],
    sources: &HashMap<i64, pioneer_compaction::SourceRef>,
) -> Result<HashMap<i64, RetainedRoundOrigins>> {
    let mut origins = retained_history_origins(workspace, thread, turn, rows, sources)?;
    for row in rows.iter().filter(|row| row.source == "assistant_round") {
        let Ok(envelope) =
            serde_json::from_str::<pioneer_provider::CanonicalProviderRoundEnvelope>(&row.payload)
        else {
            continue;
        };
        if let (Some(round), Some(source)) =
            (origins.get_mut(&row.sequence), sources.get(&row.sequence))
        {
            let evidence = crate::compaction::provider_round_aliases(
                store,
                workspace,
                thread,
                turn,
                source,
                &envelope,
                row.item_id.as_deref(),
            )
            .await?;
            round.assistant.source_aliases = evidence.aliases;
            round.assistant.complete &= evidence.ready;
        }
    }
    Ok(origins)
}

// Uses the same durable hydration as recovery, without starting a coordinator,
// provider or recovery runner in the regression fixture.
#[cfg(test)]
pub(crate) async fn recovered_final_origin_for_test(
    store: &pioneer_crud::CrudStore,
    workspace: &str,
    thread: &str,
    turn: &str,
    row: &pioneer_crud::TurnLlmContextEntry,
    source: &pioneer_compaction::SourceRef,
) -> Result<pioneer_provider::MessageProvenance> {
    let row = RetainedProviderHistoryRow {
        sequence: row.sequence,
        source: row.source.clone(),
        item_id: row.item_id.clone(),
        tool_name: row.tool_name.clone(),
        payload: row.payload.clone(),
    };
    let sequence = row.sequence;
    let mut origins = hydrated_retained_history_origins(
        &store.with_maintenance_access(),
        workspace,
        thread,
        turn,
        &[row],
        &HashMap::from([(sequence, source.clone())]),
    )
    .await?;
    Ok(origins
        .remove(&sequence)
        .ok_or_else(|| anyhow::anyhow!("final origin missing"))?
        .assistant)
}

fn retained_history_origins(
    workspace: &str,
    thread: &str,
    turn: &str,
    rows: &[RetainedProviderHistoryRow],
    sources: &HashMap<i64, pioneer_compaction::SourceRef>,
) -> Result<HashMap<i64, RetainedRoundOrigins>> {
    use pioneer_provider::{MessageProvenance, MessageSourceRef};
    let provenance = |unit: &str, source: &pioneer_compaction::SourceRef| MessageProvenance {
        logical_turn_id: None,
        workspace_id: workspace.into(),
        thread_id: thread.into(),
        context_thread: None,
        unit_id: format!("{turn}:{unit}"),
        sources: vec![MessageSourceRef {
            scope: source.scope.clone(),
            id: source.id.clone(),
            version: source.version.clone(),
        }],
        source_aliases: vec![],
        ambiguous_input_aliases: vec![],
        complete: true,
        protected_input: false,
        inherited: false,
    };
    let mut result = HashMap::<i64, RetainedRoundOrigins>::new();
    let mut current = None;
    for row in rows {
        if row.source == "assistant_round" {
            current = None;
            if let Ok(envelope) = serde_json::from_str::<
                pioneer_provider::CanonicalProviderRoundEnvelope,
            >(&row.payload)
            {
                let source = sources
                    .get(&row.sequence)
                    .ok_or_else(|| anyhow::anyhow!("canonical round source missing"))?;
                result.insert(
                    row.sequence,
                    RetainedRoundOrigins {
                        assistant: provenance(&envelope.round_id, source),
                        tools: envelope
                            .calls
                            .into_iter()
                            .map(|call| {
                                (
                                    call.provider_call_id,
                                    RetainedToolOrigin {
                                        item_id: call.turn_item_id,
                                        provenance: None,
                                    },
                                )
                            })
                            .collect(),
                    },
                );
                current = Some((row.sequence, envelope.round_id));
            }
        } else if row.source == "tool_result_v2"
            && let Some((sequence, unit)) = &current
        {
            let source = sources
                .get(&row.sequence)
                .ok_or_else(|| anyhow::anyhow!("canonical result source missing"))?;
            if let Some(tool) = result.get_mut(sequence).and_then(|round| {
                round
                    .tools
                    .values_mut()
                    .find(|tool| Some(&tool.item_id) == row.item_id.as_ref())
            }) {
                tool.provenance = Some(provenance(unit, source));
            }
        }
    }
    Ok(result)
}

/// An unanswered primary shell approval is durable evidence that the handler
/// has not run. Match the original broker identity, including the item id and
/// scope. Sandbox extensions, nested tools and forms are not dispatch proofs.
async fn undelivered_command_approvals(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    turn: &str,
    missing: &HashSet<&str>,
) -> Result<HashMap<String, pioneer_agent::PendingToolApproval>> {
    let records = store
        .list_cli_runtime_pending_requests(pioneer_crud::CliRuntimePendingRequestListFilter {
            runtime_id: Some(
                pioneer_protocol::constants::runtime_ids::NATIVE_PERMISSION.to_owned(),
            ),
            turn_id: Some(turn.to_owned()),
            open_only: true,
            ..Default::default()
        })
        .await?;
    let requests = records
        .iter()
        .filter_map(crate::message::undelivered_native_approval)
        .filter(|r| {
            r.workspace_id == workspace
                && r.thread_id == thread
                && r.turn_id == turn
                && r.tool_name == "exec_command"
                && r.action == pioneer_protocol::TurnPermissionActionKind::ShellCommand
        })
        .collect::<Vec<_>>();
    let mut pending = HashMap::new();
    if requests.is_empty() {
        return Ok(pending);
    }
    let (owner, snapshot) = store
        .get_turn(thread, turn)
        .await?
        .context("missing permission turn")?;
    anyhow::ensure!(owner == workspace, "permission turn workspace mismatch");
    let context = pioneer_tools::PermissionEvaluationContext::for_turn(
        workspace,
        thread,
        turn,
        snapshot.permission_profile,
    );
    for request in requests {
        let key = pioneer_tools::PermissionRequestKey {
            turn_id: turn.to_owned(),
            tool_name: request.tool_name,
            profile_mode: context.permission_profile.mode,
            action: request.action,
            normalized_scope_hash: request.scope_hash,
        };
        let Some(&item) = missing.iter().find(|item| {
            crate::permissions::deterministic_native_permission_request_id(
                &context,
                item,
                &key.tool_name,
                &key,
            ) == request.request_id
        }) else {
            continue;
        };
        if let Some(pioneer_protocol::TurnItem::CommandExecution {
            tool_name,
            status: pioneer_protocol::ToolCallStatus::InProgress,
            success: None,
            outcome: None,
            observation: Some(observation),
            ..
        }) = store.get_turn_item(turn, item).await?
            && tool_name == key.tool_name
            && observation.turn_id == turn
            && observation.tool_call_id == item
            && observation.attempt_id == 1
        {
            // The observation ledger keeps immutable ownership across a
            // process restart. Preserve the original causal parent exactly.
            let approval = pioneer_agent::PendingToolApproval {
                key,
                parent_operation_id: observation
                    .parent_operation_id
                    .unwrap_or_else(|| format!("turn:{turn}")),
            };
            anyhow::ensure!(
                pending.insert(item.to_owned(), approval).is_none(),
                "ambiguous pending command approval"
            );
        }
    }
    Ok(pending)
}

#[cfg(test)]
fn assemble_retained_provider_history(
    turn_id: &str,
    rows: Vec<RetainedProviderHistoryRow>,
) -> Result<Vec<RetainedProviderHistoryMessage>> {
    assemble_retained_provider_history_with_outcomes(
        turn_id,
        rows,
        &HashSet::new(),
        &HashMap::new(),
        &HashMap::new(),
    )
}

fn assemble_retained_provider_history_with_outcomes(
    turn_id: &str,
    mut rows: Vec<RetainedProviderHistoryRow>,
    resumable_item_ids: &HashSet<String>,
    recovered: &HashMap<String, ChatMessage>,
    pending_approvals: &HashMap<String, pioneer_agent::PendingToolApproval>,
) -> Result<Vec<RetainedProviderHistoryMessage>> {
    rows.retain(|row| pioneer_crud::compaction::model_history_context_source(&row.source));
    rows.sort_by_key(|row| row.sequence);
    let mut canonical_rows = Vec::with_capacity(rows.len());
    for row in rows {
        if row.source == "assistant_round"
            && serde_json::from_str::<pioneer_provider::CanonicalProviderRoundEnvelope>(
                &row.payload,
            )
            .is_err()
        {
            // The coordinator must establish durable terminal outcomes before
            // removing legacy calls. This assembler has no such evidence.
            let legacy: ChatMessage = serde_json::from_str(&row.payload).map_err(|error| {
                anyhow::anyhow!("invalid retained assistant round for turn `{turn_id}`: {error}")
            })?;
            validated_legacy_assistant_calls(turn_id, &legacy)?;
            anyhow::bail!("incomplete legacy tool outcome for turn `{turn_id}`");
        }
        canonical_rows.push(row);
    }
    assemble_canonical_provider_history(
        turn_id,
        canonical_rows,
        resumable_item_ids,
        recovered,
        pending_approvals,
    )
}

fn validated_legacy_assistant_calls<'a>(
    turn_id: &str,
    message: &'a ChatMessage,
) -> Result<&'a [pioneer_provider::ProviderToolCall]> {
    anyhow::ensure!(
        message.role == Role::Assistant,
        "retained provider history for turn `{turn_id}` contains a non-assistant round"
    );
    let calls = message.tool_calls.as_ref().ok_or_else(|| {
        anyhow::anyhow!("retained assistant round for turn `{turn_id}` has no tool calls")
    })?;
    anyhow::ensure!(
        !calls.is_empty(),
        "retained assistant round for turn `{turn_id}` has an empty tool-call list"
    );
    let mut identities = HashSet::new();
    for call in calls {
        anyhow::ensure!(
            identities.insert(call.id.as_str()),
            "retained assistant round for turn `{turn_id}` contains duplicate tool call `{}`",
            call.id
        );
    }
    Ok(calls)
}

fn assemble_canonical_provider_history(
    turn_id: &str,
    rows: Vec<RetainedProviderHistoryRow>,
    resumable_item_ids: &HashSet<String>,
    recovered: &HashMap<String, ChatMessage>,
    pending_approvals: &HashMap<String, pioneer_agent::PendingToolApproval>,
) -> Result<Vec<RetainedProviderHistoryMessage>> {
    use pioneer_provider::{CanonicalProviderRoundEnvelope, ProviderTermination};

    struct PendingRound {
        sequence: i64,
        envelope: CanonicalProviderRoundEnvelope,
        results: HashMap<String, ChatMessage>,
    }

    fn flush_round(
        turn_id: &str,
        mut pending: PendingRound,
        resumable_item_ids: &HashSet<String>,
        recovered: &HashMap<String, ChatMessage>,
        pending_approvals: Option<&HashMap<String, pioneer_agent::PendingToolApproval>>,
        retained: &mut Vec<RetainedProviderHistoryMessage>,
    ) -> Result<()> {
        if pending.envelope.version != 1 {
            bail!(
                "retained provider round `{}` for turn `{turn_id}` has unsupported version {}",
                pending.envelope.round_id,
                pending.envelope.version
            );
        }
        if pending.envelope.round_id.trim().is_empty() {
            bail!("retained provider round for turn `{turn_id}` has an empty round identity");
        }
        if pending.envelope.message.role != Role::Assistant {
            bail!(
                "retained provider round `{}` for turn `{turn_id}` is not an assistant message",
                pending.envelope.round_id
            );
        }
        if pending
            .envelope
            .message
            .tool_calls
            .as_ref()
            .is_none_or(|calls| calls.is_empty())
        {
            anyhow::ensure!(
                pending.envelope.termination == ProviderTermination::Complete
                    && pending.envelope.calls.is_empty()
                    && pending.results.is_empty(),
                "invalid retained canonical assistant response"
            );
            retained.push(RetainedProviderHistoryMessage {
                pending_approval: None,
                sequence: pending.sequence,
                message: pending.envelope.message,
            });
            return Ok(());
        }
        if pending.envelope.termination != ProviderTermination::ToolCalls {
            bail!(
                "retained provider round `{}` for turn `{turn_id}` has non-tool terminal semantics",
                pending.envelope.round_id
            );
        }

        let calls = pending
            .envelope
            .message
            .tool_calls
            .as_ref()
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "retained provider round `{}` for turn `{turn_id}` has no tool calls",
                    pending.envelope.round_id
                )
            })?;
        if calls.len() != pending.envelope.calls.len() || calls.is_empty() {
            bail!(
                "retained provider round `{}` for turn `{turn_id}` has inconsistent call identity metadata",
                pending.envelope.round_id
            );
        }

        let mut identities = pending.envelope.calls.clone();
        identities.sort_by_key(|identity| identity.ordinal);
        let mut provider_ids = HashSet::new();
        let mut item_ids = HashSet::new();
        for (expected_ordinal, identity) in identities.iter().enumerate() {
            let expected_ordinal = u32::try_from(expected_ordinal).unwrap_or(u32::MAX);
            if identity.ordinal != expected_ordinal
                || identity.provider_call_id.trim().is_empty()
                || identity.turn_item_id.trim().is_empty()
                || !provider_ids.insert(identity.provider_call_id.clone())
                || !item_ids.insert(identity.turn_item_id.clone())
                || calls.get(expected_ordinal as usize).is_none_or(|call| {
                    call.id != identity.provider_call_id
                        || call.name.trim().is_empty()
                        || serde_json::from_str::<serde_json::Value>(call.arguments.as_str())
                            .is_err()
                })
            {
                bail!(
                    "retained provider round `{}` for turn `{turn_id}` has invalid or duplicate call identities",
                    pending.envelope.round_id
                );
            }
        }

        for identity in &identities {
            if !pending.results.contains_key(&identity.turn_item_id)
                && let Some(message) = recovered.get(&identity.turn_item_id)
            {
                pending
                    .results
                    .insert(identity.turn_item_id.clone(), message.clone());
            }
        }
        let resumptions = identities
            .iter()
            .filter(|identity| {
                !pending.results.contains_key(identity.turn_item_id.as_str())
                    && resumable_item_ids.contains(identity.turn_item_id.as_str())
            })
            .filter_map(|identity| {
                calls
                    .get(identity.ordinal as usize)
                    .map(|call| (identity.clone(), call.name.clone()))
            })
            .collect::<Vec<_>>();
        for (identity, tool_name) in resumptions {
            let provider_call_id = identity.provider_call_id;
            let turn_item_id = identity.turn_item_id;
            let message =
                resumable_tool_interruption_message(provider_call_id.as_str(), tool_name.as_str());
            pending.results.insert(turn_item_id, message);
        }

        let missing = identities
            .iter()
            .filter(|identity| !pending.results.contains_key(identity.turn_item_id.as_str()))
            .map(|identity| identity.turn_item_id.clone())
            .collect::<Vec<_>>();
        let mut requests = HashMap::new();
        for identity in &identities {
            if let Some(approval) =
                pending_approvals.and_then(|keys| keys.get(&identity.turn_item_id))
                && !pending.results.contains_key(&identity.turn_item_id)
                && approval.key.tool_name == calls[identity.ordinal as usize].name
                && approval.key.turn_id == turn_id
            {
                requests.insert(identity.turn_item_id.clone(), approval.clone());
            }
        }
        if requests.len() != missing.len() {
            bail!(
                "retained provider round `{}` for turn `{turn_id}` requires side-effect reconciliation; missing durable results for Turn items: {}",
                pending.envelope.round_id,
                missing.join(", ")
            );
        }

        for identity in &identities {
            let Some(message) = pending.results.get(&identity.turn_item_id) else {
                continue;
            };
            anyhow::ensure!(
                !pioneer_agent::compaction::thread_pages::is_thread_reader(message)
                    || calls.get(identity.ordinal as usize).is_some_and(|call| {
                        message.name.as_deref() == Some(call.name.as_str())
                    }),
                "retained thread page does not match its canonical call"
            );
        }
        retained.push(RetainedProviderHistoryMessage {
            pending_approval: (!requests.is_empty()).then(|| pioneer_agent::PendingApprovalRound {
                round_id: pending.envelope.round_id.clone(),
                requests,
            }),
            sequence: pending.sequence,
            message: pending.envelope.message,
        });
        for (offset, identity) in identities.into_iter().enumerate() {
            let Some(message) = pending.results.remove(&identity.turn_item_id) else {
                continue;
            };
            if message.role != Role::Tool
                || message.tool_call_id.as_deref() != Some(identity.provider_call_id.as_str())
            {
                bail!(
                    "retained result `{}` for provider round `{}` has mismatched provider identity",
                    identity.turn_item_id,
                    pending.envelope.round_id
                );
            }
            retained.push(RetainedProviderHistoryMessage {
                pending_approval: None,
                sequence: pending.sequence.saturating_add(offset as i64 + 1),
                message,
            });
        }
        Ok(())
    }

    let mut retained = Vec::new();
    let mut pending: Option<PendingRound> = None;
    for row in rows {
        match row.source.as_str() {
            "system_snapshot_v1" | "turn_input_projection_v1" | "runtime_context_v1" => {
                if let Some(previous) = pending.take() {
                    flush_round(
                        turn_id,
                        previous,
                        resumable_item_ids,
                        recovered,
                        None,
                        &mut retained,
                    )?;
                }
                let view: pioneer_tools::ToolResultView = serde_json::from_str(&row.payload)?;
                let pioneer_tools::ToolResultView::Json {
                    value,
                    truncated: false,
                } = view
                else {
                    bail!("incomplete retained runtime context")
                };
                let mut message: ChatMessage = serde_json::from_value(value)?;
                if row.source == "system_snapshot_v1" {
                    let metadata = message
                        .application_context
                        .as_ref()
                        .ok_or_else(|| anyhow::anyhow!("system snapshot metadata missing"))?;
                    anyhow::ensure!(
                        metadata.get("kind").and_then(serde_json::Value::as_str)
                            == Some("system_snapshot"),
                        "invalid system snapshot kind"
                    );
                    let _: pioneer_provider::CompiledPromptPayload = serde_json::from_value(
                        metadata
                            .get("system")
                            .ok_or_else(|| anyhow::anyhow!("system snapshot payload missing"))?
                            .clone(),
                    )?;
                }
                if let Some(origin) = message
                    .application_context
                    .as_ref()
                    .and_then(|metadata| metadata.get("origin"))
                {
                    message.provenance = serde_json::from_value(origin.clone())?;
                }
                anyhow::ensure!(
                    message.role == Role::User,
                    "retained runtime context must be user-level"
                );
                retained.push(RetainedProviderHistoryMessage {
                    pending_approval: None,
                    sequence: row.sequence,
                    message,
                });
            }
            "assistant_round" => {
                if let Some(previous) = pending.take() {
                    flush_round(
                        turn_id,
                        previous,
                        resumable_item_ids,
                        recovered,
                        None,
                        &mut retained,
                    )?;
                }
                let envelope =
                    serde_json::from_str::<CanonicalProviderRoundEnvelope>(row.payload.as_str())
                        .map_err(|error| {
                            anyhow::anyhow!(
                                "invalid canonical provider round for turn `{turn_id}`: {error}"
                            )
                        })?;
                pending = Some(PendingRound {
                    sequence: row.sequence,
                    envelope,
                    results: HashMap::new(),
                });
            }
            "tool_result_v2" => {
                let pending = pending.as_mut().ok_or_else(|| anyhow::anyhow!(
                    "exact provider result for turn `{turn_id}` has no preceding canonical round"
                ))?;
                let item_id = row.item_id.ok_or_else(|| anyhow::anyhow!(
                    "exact provider result for turn `{turn_id}` is missing its Turn item identity"
                ))?;
                let view =
                    serde_json::from_str::<pioneer_tools::ToolResultView>(row.payload.as_str())?;
                let pioneer_tools::ToolResultView::Json {
                    value,
                    truncated: false,
                } = view
                else {
                    bail!(
                        "exact provider result `{item_id}` for turn `{turn_id}` is not an untruncated canonical message"
                    );
                };
                let message = serde_json::from_value::<ChatMessage>(value).map_err(|error| {
                    anyhow::anyhow!(
                        "invalid exact provider result `{item_id}` for turn `{turn_id}`: {error}"
                    )
                })?;
                if pending.results.insert(item_id.clone(), message).is_some() {
                    bail!(
                        "canonical provider round `{}` for turn `{turn_id}` has duplicate result for Turn item `{item_id}`",
                        pending.envelope.round_id
                    );
                }
            }
            source => bail!(
                "canonical provider history for turn `{turn_id}` contains incompatible source `{source}`"
            ),
        }
    }
    if let Some(pending) = pending {
        flush_round(
            turn_id,
            pending,
            resumable_item_ids,
            recovered,
            Some(pending_approvals),
            &mut retained,
        )?;
    }
    Ok(retained)
}

fn resumable_tool_interruption_message(provider_call_id: &str, tool_name: &str) -> ChatMessage {
    let payload = serde_json::json!({
        "status": "observation_interrupted",
        "resumable": true,
        "retryRecommended": true,
        "message": "The prior observation ended before its result was durably recorded. Reissue this safe tool call to resume from its durable targets and current state."
    });
    ModelInputItem::tool_result(
        provider_call_id,
        tool_name,
        payload.to_string(),
        Some(payload),
    )
    .into_chat_message()
}

fn policy_snapshot_i64(job: &RecoveryJobRecord, key: &str) -> Option<i64> {
    let value = job
        .policy_snapshot
        .get(key)
        .or_else(|| job.policy_json.get(key))?;
    value
        .as_i64()
        .or_else(|| value.as_u64().and_then(|value| i64::try_from(value).ok()))
}

fn policy_snapshot_u64(job: &RecoveryJobRecord, key: &str) -> Option<u64> {
    let value = job
        .policy_snapshot
        .get(key)
        .or_else(|| job.policy_json.get(key))?;
    value
        .as_u64()
        .or_else(|| value.as_i64().and_then(|value| u64::try_from(value).ok()))
}

fn recovery_enqueue_event_from_outcome(
    candidate: &TimeoutCandidate,
    trigger: RecoveryTrigger,
    outcome: RecoveryJobEnqueueOutcome,
) -> RecoveryCoordinatorEvent {
    let next_attempt_number = outcome.next_attempt_number();
    match outcome {
        RecoveryJobEnqueueOutcome::Created(job) => RecoveryCoordinatorEvent::RecoveryOpened {
            job_id: job.id,
            turn_id: candidate.turn_id.clone(),
            item_id: candidate.item_id.clone(),
            item_type: candidate.item_type,
            trigger: job.trigger,
            action: job.action,
            attempt_number: next_attempt_number,
        },
        RecoveryJobEnqueueOutcome::Reused(job) => RecoveryCoordinatorEvent::RecoveryAttached {
            job_id: job.id,
            turn_id: candidate.turn_id.clone(),
            item_id: candidate.item_id.clone(),
            item_type: candidate.item_type,
            recovery_item_id: job.item_id,
            recovery_item_type: job.item_type,
            trigger,
            action: job.action,
            existing_status: job.status,
            next_attempt_number,
        },
    }
}

fn policy_from_tool_snapshot(snapshot: &ToolRecoveryPolicySnapshot) -> RecoveryPolicy {
    RecoveryPolicy {
        action: snapshot.resolved_action,
        max_attempts: i64::from(snapshot.max_attempts),
        base_backoff_secs: snapshot.base_backoff_secs,
        max_wall_clock_secs: snapshot.max_wall_clock_secs,
        no_progress_limit: snapshot.no_progress_limit,
    }
}

fn conservative_missing_tool_snapshot_policy(mut base: RecoveryPolicy) -> RecoveryPolicy {
    base.action = RecoveryAction::BlockResumable;
    base.max_attempts = 0;
    base.base_backoff_secs = 0;
    base.no_progress_limit = 0;
    base
}

fn recovery_trigger_name(trigger: RecoveryTrigger) -> &'static str {
    match trigger {
        RecoveryTrigger::Timeout => "timeout",
        RecoveryTrigger::ProviderError => "provider_error",
        RecoveryTrigger::TurnStart => "turn_start",
        RecoveryTrigger::TurnDispatch => "turn_dispatch",
        RecoveryTrigger::ProjectionFailure => "projection_failure",
        RecoveryTrigger::ExecutionWindowContinuation => "execution_window_continuation",
        RecoveryTrigger::ArtifactFinalization => "artifact_finalization",
        RecoveryTrigger::TaskDispatch => "task_dispatch",
        RecoveryTrigger::RuntimeFailure => "runtime_failure",
        RecoveryTrigger::Unknown => "unknown",
    }
}

fn policy_action_name(action: RecoveryAction) -> &'static str {
    match action {
        RecoveryAction::RetryAttempt => "retry_attempt",
        RecoveryAction::RetryWithBackoff => "retry_with_backoff",
        RecoveryAction::RestartTurn => "restart_turn",
        RecoveryAction::ReplayDurableEvent => "replay_durable_event",
        RecoveryAction::RehydrateTurnState => "rehydrate_turn_state",
        RecoveryAction::OpenNextExecutionWindow => "open_next_execution_window",
        RecoveryAction::AdaptProviderRequest => "adapt_provider_request",
        RecoveryAction::RefreshProviderAuth => "refresh_provider_auth",
        RecoveryAction::CompactHistory => "compact_history",
        RecoveryAction::DisableStreaming => "disable_streaming",
        RecoveryAction::DisableUnsupportedCapability => "disable_unsupported_capability",
        RecoveryAction::RepairArtifactFinalization => "repair_artifact_finalization",
        RecoveryAction::RequeueTaskDispatch => "requeue_task_dispatch",
        RecoveryAction::BlockResumable => "block_resumable",
        RecoveryAction::Fallback => "fallback",
        RecoveryAction::MarkFailed => "mark_failed",
    }
}

pub(crate) fn provider_failure_class_name(class: ProviderFailureClass) -> &'static str {
    match class {
        ProviderFailureClass::NetworkTransient => "network_transient",
        ProviderFailureClass::RateLimit => "rate_limit",
        ProviderFailureClass::Provider5xx => "provider_5xx",
        ProviderFailureClass::AuthExpired => "auth_expired",
        ProviderFailureClass::AuthOrPermission => "auth_or_permission",
        ProviderFailureClass::ModelNotFound => "model_not_found",
        ProviderFailureClass::PromptTooLong => "prompt_too_long",
        ProviderFailureClass::ContextTooLarge => "context_too_large",
        ProviderFailureClass::MaxOutputTokens => "max_output_tokens",
        ProviderFailureClass::StreamStall => "stream_stall",
        ProviderFailureClass::StreamTruncated => "stream_truncated",
        ProviderFailureClass::ResponseProtocol => "response_protocol",
        ProviderFailureClass::EmptyResponse => "empty_response",
        ProviderFailureClass::ProviderRejected => "provider_rejected",
        ProviderFailureClass::UnsupportedParameter => "unsupported_parameter",
        ProviderFailureClass::UnsupportedCapability => "unsupported_capability",
        ProviderFailureClass::UnsupportedImageInput => "unsupported_image_input",
        ProviderFailureClass::UnsupportedToolCalling => "unsupported_tool_calling",
        ProviderFailureClass::UnsupportedStreaming => "unsupported_streaming",
        ProviderFailureClass::MalformedProviderRequest => "malformed_provider_request",
        ProviderFailureClass::InvalidRequest => "invalid_request",
        ProviderFailureClass::PermissionDenied => "permission_denied",
        ProviderFailureClass::Unknown => "unknown",
    }
}

fn block_resumable_policy_message(job: &RecoveryJobRecord) -> String {
    let base = match job.error_class {
        Some(class) => format!(
            "recovery is blocked and requires user/operator action: {}",
            provider_failure_class_name(class)
        ),
        None => format!(
            "recovery is blocked and requires user/operator action: {}",
            recovery_trigger_name(job.trigger)
        ),
    };
    match job
        .reason
        .as_deref()
        .map(str::trim)
        .filter(|reason| !reason.is_empty())
    {
        Some(reason) => format!("{base}: {reason}"),
        None => base,
    }
}

fn tool_retry_class_name(retry_class: ToolRecoveryRetryClass) -> &'static str {
    match retry_class {
        ToolRecoveryRetryClass::Never => "never",
        ToolRecoveryRetryClass::Transient => "transient",
        ToolRecoveryRetryClass::Arguments => "arguments",
        ToolRecoveryRetryClass::Session => "session",
        ToolRecoveryRetryClass::Network => "network",
    }
}

fn tool_idempotency_mode_name(idempotency_mode: ToolRecoveryIdempotencyMode) -> &'static str {
    match idempotency_mode {
        ToolRecoveryIdempotencyMode::None => "none",
        ToolRecoveryIdempotencyMode::Safe => "safe",
        ToolRecoveryIdempotencyMode::RequiresKey => "requires_key",
        ToolRecoveryIdempotencyMode::SessionBound => "session_bound",
    }
}

fn backoff_deadline(
    now_unix: i64,
    base_backoff_secs: u64,
    run_count: i64,
    seed: &str,
    retry_after_ms: Option<i64>,
) -> i64 {
    if let Some(retry_after_ms) = retry_after_ms {
        let retry_secs = retry_after_ms.saturating_add(999).saturating_div(1000);
        return now_unix.saturating_add(retry_secs.max(1));
    }

    let exponent = u32::try_from(run_count.max(0)).unwrap_or(0).min(8);
    let multiplier = 1u64.checked_shl(exponent).unwrap_or(u64::MAX);
    let base_delay = base_backoff_secs.max(1).saturating_mul(multiplier);
    let jitter = deterministic_jitter_secs(seed, base_delay);
    let delay = base_delay.saturating_add(jitter);
    now_unix.saturating_add(i64::try_from(delay).unwrap_or(i64::MAX))
}

fn attempt_number_for_job(job: &RecoveryJobRecord) -> u32 {
    if job.trigger == RecoveryTrigger::ProviderError {
        u32::try_from(job.provider_attempt_number.saturating_add(1)).unwrap_or(u32::MAX)
    } else {
        u32::try_from(job.run_count.saturating_add(1).max(0)).unwrap_or(u32::MAX)
    }
}

fn deterministic_jitter_secs(seed: &str, base_delay_secs: u64) -> u64 {
    let hash = seed.bytes().fold(0u64, |acc, value| {
        acc.wrapping_mul(131).wrapping_add(value as u64)
    });
    let spread = (base_delay_secs / 4).max(1);
    hash % spread
}

#[cfg(test)]
mod tests {
    use super::{
        ProviderFailureCandidate, RecoveryCoordinator, RecoveryCoordinatorEvent,
        RecoveryJobEnqueueOutcome, RecoveryPolicyRegistry, RecoveryTimeoutOutcome,
        RetainedProviderHistoryRow, RuntimeFailureCandidate, TURN_RECOVERY_MAX_WALL_CLOCK_SECS,
        assemble_retained_provider_history, is_causal_recovery_progress, terminal_diagnostic,
    };
    use pioneer_agent::{
        AgentManager, AgentTurnHookRuntimeContext, ResolvedArtifactInput,
        SkillsDependenciesLoopConfig, SkillsLoopConfig, SkillsRuntimeLoopConfig,
        SkillsSecurityLoopConfig, SkillsValidationLoopConfig, ToolLoopConfig, WorkspaceSkillPolicy,
    };
    use pioneer_crud::{
        ClaimedRecoveryActivation, CrudStore, NewCliRuntimeTurnBinding,
        NewTurnExecutionCheckpointRecord, NewTurnExecutionWindowRecord, NewTurnLlmContextEntry,
        NewTurnRuntimeSnapshot, RecoveryJobRecord, SkillInstallationRecord,
        SkillPackInstallationRecord, TimeoutCandidate, TurnExecutionCheckpointKind,
        TurnExecutionStatus, TurnExecutionWindowStatsRecord, TurnExecutorKind,
    };
    use pioneer_entity::{turn, turn_execution, workspace};
    use pioneer_protocol::{
        AgentMessagePhase, ExecutionWindowExhaustionReason, ExecutionWindowStatus,
        ItemCompletedNotification, ItemStartedNotification, ProviderFailureClass,
        ProviderFailureDetails, ProviderFailureStage, ProviderTransportKind, RecoveryAction,
        RecoveryAttemptContext, RecoveryJobStatus, RecoveryTrigger, SandboxMode, Thread,
        ThreadMode, ThreadOriginKind, ThreadSidebarVisibility, ThreadStatus, ToolCallStatus,
        ToolDisplayPayload, ToolOutputPolicySnapshot, ToolRecoveryIdempotencyMode,
        ToolRecoveryPolicySnapshot, ToolRecoveryRetryClass, ToolStoragePayload, TurnCapability,
        TurnCapabilityKind, TurnCompletedNotification, TurnExecutionSecuritySnapshot,
        TurnFilesystemAccess, TurnFilesystemSandboxEntry, TurnItem, TurnItemTimeoutReason,
        TurnItemType, TurnPermissionMode, TurnPermissionProfileSnapshot,
        TurnPermissionProfileSource, TurnSandboxMode, TurnStatus, UserInput,
        build_execution_checkpoint_payload,
    };
    use pioneer_provider::{
        CanonicalProviderRoundEnvelope, ChatMessage, InputContentType, MessageAttachment,
        ProviderCallIdentity, ProviderRegistry, ProviderReplayState, ProviderTermination,
        ProviderToolCall, providers::EchoProvider,
    };
    use pioneer_skills::{SkillPolicyKey, SkillTrustLevel};
    use pioneer_tools::{
        ComputerUseToolsConfig, ExecutionWindowsConfig, ToolLoopBudgetConfig,
        ToolRetryBudgetConfig, WebToolsConfig,
    };
    use sea_orm::{ActiveModelTrait, ConnectionTrait, EntityTrait, Set};
    use std::collections::HashMap;
    use std::sync::Arc;

    fn retained_history_row(
        sequence: i64,
        source: &str,
        item_id: Option<&str>,
        tool_name: Option<&str>,
        payload: String,
    ) -> RetainedProviderHistoryRow {
        RetainedProviderHistoryRow {
            sequence,
            source: source.to_owned(),
            item_id: item_id.map(str::to_owned),
            tool_name: tool_name.map(str::to_owned),
            payload,
        }
    }

    #[test]
    fn recovery_preserves_saved_input_and_runtime_context_in_chronological_order() {
        let mut input = ChatMessage::user(
            "<pioneer_turn_context>\nDate: 2026-11-01\n</pioneer_turn_context>\n\noriginal input",
        );
        let origin = pioneer_agent::compaction::history::pending_origin(
            "workspace",
            "thread",
            "turn",
            "turn-input-projection",
            pioneer_agent::compaction::history::PendingOriginKind::TurnInputProjection,
            "turn-input-projection",
        );
        input.application_context = Some(serde_json::json!({"kind":"turn_input","origin":origin}));
        let event = ChatMessage::user("Retry budget exhausted: prepare final answer.");
        let payload = |message: &ChatMessage| {
            serde_json::to_string(&pioneer_tools::ToolResultView::Json {
                value: serde_json::to_value(message).unwrap(),
                truncated: false,
            })
            .unwrap()
        };
        let rows = vec![
            retained_history_row(
                20,
                "runtime_context_v1",
                Some("retry-1"),
                None,
                payload(&event),
            ),
            retained_history_row(
                10,
                "turn_input_projection_v1",
                Some("turn-input-projection"),
                None,
                payload(&input),
            ),
        ];
        let restored = assemble_retained_provider_history("turn", rows).unwrap();
        assert_eq!(restored.len(), 2);
        assert_eq!(restored[0].message.content, input.content);
        assert_eq!(restored[0].message.provenance, Some(origin));
        assert_eq!(
            restored[0].message.application_context,
            input.application_context
        );
        assert_eq!(restored[1].message.content, event.content);
        assert_eq!(restored[0].sequence, 10);
        assert_eq!(restored[1].sequence, 20);
        let malformed = retained_history_row(
            30,
            "runtime_context_v1",
            Some("retry-2"),
            None,
            serde_json::to_string(&pioneer_tools::ToolResultView::Json {
                value: serde_json::to_value(&event).unwrap(),
                truncated: true,
            })
            .unwrap(),
        );
        assert!(assemble_retained_provider_history("turn", vec![malformed]).is_err());
    }

    #[test]
    fn resumed_no_tool_response_keeps_native_state() {
        let mut message = ChatMessage::assistant("answer");
        message.provider_replay_state = Some(ProviderReplayState::for_model(
            "anthropic",
            "fixture",
            serde_json::json!({"schema_version":2,"blocks":[{"type":"text","text":"answer"}]}),
        ));
        let envelope = CanonicalProviderRoundEnvelope {
            ui_copies: None,
            version: 1,
            round_id: "final".into(),
            termination: ProviderTermination::Complete,
            message: message.clone(),
            calls: vec![],
        };
        let rows = vec![retained_history_row(
            10,
            "assistant_round",
            Some("final"),
            None,
            serde_json::to_string(&envelope).unwrap(),
        )];
        let restored = assemble_retained_provider_history("turn", rows).unwrap();
        assert_eq!(restored.len(), 1);
        assert_eq!(restored[0].message, message);
    }

    #[test]
    fn legacy_tool_result_without_assistant_round_is_excluded() {
        let rows = vec![retained_history_row(
            1,
            "tool_result",
            Some("call_legacy"),
            Some("read_file"),
            serde_json::to_string(&pioneer_tools::ToolResultView::Empty).unwrap(),
        )];

        assert!(
            assemble_retained_provider_history("turn_legacy", rows)
                .unwrap()
                .is_empty()
        );
    }

    fn canonical_round_row(
        sequence: i64,
        round_id: &str,
        provider_call_id: &str,
        item_id: &str,
    ) -> RetainedProviderHistoryRow {
        let message = ChatMessage::assistant_tool_calls(
            None::<String>,
            vec![ProviderToolCall {
                id: provider_call_id.to_owned(),
                name: "read_file".to_owned(),
                arguments: "{}".to_owned(),
            }],
        );
        retained_history_row(
            sequence,
            "assistant_round",
            Some(round_id),
            None,
            serde_json::to_string(&CanonicalProviderRoundEnvelope {
                ui_copies: None,
                version: 1,
                round_id: round_id.to_owned(),
                termination: ProviderTermination::ToolCalls,
                message,
                calls: vec![ProviderCallIdentity {
                    provider_call_id: provider_call_id.to_owned(),
                    turn_item_id: item_id.to_owned(),
                    ordinal: 0,
                }],
            })
            .unwrap(),
        )
    }

    fn exact_result_row(
        sequence: i64,
        item_id: &str,
        provider_call_id: &str,
        text: &str,
    ) -> RetainedProviderHistoryRow {
        let message = ChatMessage::tool_result(provider_call_id, "read_file", text);
        retained_history_row(
            sequence,
            "tool_result_v2",
            Some(item_id),
            Some("read_file"),
            serde_json::to_string(&pioneer_tools::ToolResultView::Json {
                value: serde_json::to_value(message).unwrap(),
                truncated: false,
            })
            .unwrap(),
        )
    }

    #[test]
    fn failed_partial_observation_is_excluded_without_replaying_its_calls() {
        let mut partial = ChatMessage::assistant("unfinished answer");
        partial.tool_calls = Some(vec![ProviderToolCall {
            id: "already-called".into(),
            name: "read_file".into(),
            arguments: "{}".into(),
        }]);
        let observation = retained_history_row(
            3,
            "provider_observation",
            Some("failed-round"),
            None,
            serde_json::to_string(&CanonicalProviderRoundEnvelope {
                ui_copies: None,
                version: 1,
                round_id: "failed-round".into(),
                termination: ProviderTermination::ProviderError,
                message: partial,
                calls: Vec::new(),
            })
            .unwrap(),
        );
        let restored = assemble_retained_provider_history(
            "turn",
            vec![
                canonical_round_row(1, "successful-round", "already-called", "item"),
                exact_result_row(2, "item", "already-called", "completed outcome"),
                observation,
            ],
        )
        .unwrap();
        assert_eq!(restored.len(), 2);
        assert_eq!(
            restored
                .iter()
                .filter(|entry| entry.message.tool_calls.is_some())
                .count(),
            1
        );
    }

    fn assert_duplicate_recovery(error: &anyhow::Error) {
        assert!(
            matches!(
                error.downcast_ref::<sea_orm::DbErr>().and_then(sea_orm::DbErr::sql_err),
                Some(sea_orm::SqlErr::UniqueConstraintViolation(message))
                    if message.contains("uq_recovery_job_unresolved_turn")
            ),
            "expected the unresolved turn constraint, got {error:#}"
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn compaction_restore_bounds_full_results_and_keeps_round_scoped_sources() {
        let (store, _, coordinator) = setup_coordinator_with_agent().await;
        let workspace = "ws_restore_bounded";
        let thread = "thr_restore_bounded";
        let turn = "turn_restore_bounded";
        materialize_turn_with_tool_item(store.as_ref(), workspace, thread, turn, "item_one", None)
            .await;
        let rows = vec![
            canonical_round_row(1, "round_one", "reused_call", "item_one"),
            exact_result_row(
                2,
                "item_one",
                "reused_call",
                &"large retained result 🦀\n".repeat(20000),
            ),
            canonical_round_row(3, "round_two", "reused_call", "item_two"),
            exact_result_row(4, "item_two", "reused_call", "second outcome"),
        ];
        for row in rows {
            store
                .insert_turn_llm_context(NewTurnLlmContextEntry {
                    turn_id: turn.into(),
                    item_id: row.item_id,
                    attempt_id: None,
                    sequence: row.sequence,
                    source: row.source,
                    tool_name: row.tool_name,
                    payload: row.payload,
                    output_policy_snapshot: "{}".into(),
                    created_at: chrono::Utc::now().fixed_offset(),
                    expires_at: None,
                })
                .await
                .unwrap();
        }
        for (sequence, source) in [
            (5, "provider_observation"),
            (6, "tool_result"),
            (7, "unknown_future_source"),
        ] {
            store
                .insert_turn_llm_context(NewTurnLlmContextEntry {
                    turn_id: turn.into(),
                    item_id: None,
                    attempt_id: None,
                    sequence,
                    source: source.into(),
                    tool_name: None,
                    payload: "{broken payload".into(),
                    output_policy_snapshot: "{}".into(),
                    created_at: chrono::Utc::now().fixed_offset(),
                    expires_at: None,
                })
                .await
                .unwrap();
        }
        let messages = coordinator
            .retained_provider_history_for_turn(turn)
            .await
            .unwrap();
        assert_eq!(messages.len(), 4);
        assert_eq!(
            store.delete_turn_llm_context_for_turn(turn).await.unwrap(),
            3
        );
        let after_cleanup = coordinator
            .retained_provider_history_for_turn(turn)
            .await
            .unwrap();
        assert_eq!(after_cleanup.len(), messages.len());
        for (before, after) in messages.iter().zip(after_cleanup) {
            assert_eq!(before.message, after.message);
        }
        for pair in messages.chunks_exact(2) {
            assert_eq!(pair[0].message.role, pioneer_provider::Role::Assistant);
            assert_eq!(pair[1].message.role, pioneer_provider::Role::Tool);
            assert_eq!(pair[1].message.tool_call_id.as_deref(), Some("reused_call"));
            let assistant = pair[0].message.provenance.as_ref().unwrap();
            let tool = pair[1].message.provenance.as_ref().unwrap();
            assert_eq!(assistant.unit_id, tool.unit_id);
            assert_eq!(tool.workspace_id, workspace);
            assert_eq!(tool.thread_id, thread);
            assert_ne!(assistant.sources, tool.sources);
            let wire = serde_json::to_string(&pair[1].message).unwrap();
            assert!(wire.len() <= pioneer_compaction::RESULT_BYTES);
            assert!(pioneer_compaction::text_tokens(&wire) <= pioneer_compaction::RESULT_TOKENS);
        }
        assert_ne!(
            messages[1].message.provenance.as_ref().unwrap().sources,
            messages[3].message.provenance.as_ref().unwrap().sources
        );
        assert!(messages[1].message.content.contains("item_one"));
        assert_eq!(messages[3].message.content, "second outcome");
        // Restore is a projection: it cannot rewrite the retained original.
        let full = store.list_turn_llm_context(turn).await.unwrap();
        assert!(
            full.iter()
                .find(|row| row.sequence == 2)
                .unwrap()
                .payload
                .len()
                > 256 * 1024
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn compaction_restore_uses_acknowledged_shell_outcome_without_replay_row() {
        let (store, _, coordinator) = setup_coordinator_with_agent().await;
        let (workspace, thread, turn, item) = (
            "ws_terminal_restore",
            "thr_terminal_restore",
            "turn_terminal_restore",
            "shell_terminal",
        );
        let legacy_item = "legacy_shell_terminal";
        materialize_turn_with_tool_item(
            store.as_ref(),
            workspace,
            thread,
            turn,
            "unrelated_item",
            None,
        )
        .await;
        let mut row = canonical_round_row(3, "shell_round", "provider_shell", item);
        let mut envelope: pioneer_provider::CanonicalProviderRoundEnvelope =
            serde_json::from_str(&row.payload).unwrap();
        envelope.message.tool_calls.as_mut().unwrap()[0].name = "exec_command".into();
        row.payload = serde_json::to_string(&envelope).unwrap();
        store
            .insert_turn_llm_context(NewTurnLlmContextEntry {
                turn_id: turn.into(),
                item_id: row.item_id,
                attempt_id: None,
                sequence: row.sequence,
                source: row.source,
                tool_name: None,
                payload: row.payload,
                output_policy_snapshot: "{}".into(),
                created_at: chrono::Utc::now().fixed_offset(),
                expires_at: None,
            })
            .await
            .unwrap();
        let shell = TurnItem::CommandExecution {
            id: item.into(),
            tool_name: "exec_command".into(),
            arguments: serde_json::json!({"command":"fixture-only"}),
            status: ToolCallStatus::Completed,
            recovery_policy: None,
            output_policy: ToolOutputPolicySnapshot::for_tool_name("exec_command"),
            display: ToolDisplayPayload::Hidden,
            storage: ToolStoragePayload::Shell {
                stdout: Some("retained terminal output".into()),
                stderr: Some(String::new()),
                aggregated_output: Some("retained terminal output".into()),
                exit_code: Some(0),
                duration_ms: Some(1),
                timed_out: Some(false),
                truncated: false,
            },
            recovery: None,
            command: vec!["fixture-only".into()],
            cwd: None,
            success: Some(true),
            outcome: None,
            observation: None,
        };
        store.insert_turn_llm_context(NewTurnLlmContextEntry {
            turn_id:turn.into(),item_id:Some(item.into()),attempt_id:None,sequence:0,
            source:"shell_control_v1".into(),tool_name:Some("exec_command".into()),
            payload:serde_json::to_string(&pioneer_tools::ToolResultView::Json {
                value:serde_json::json!({"session_id":27,"output_stats":{"full_output_available":false}}),truncated:false }).unwrap(),
            output_policy_snapshot:serde_json::to_string(&ToolOutputPolicySnapshot::for_tool_name("exec_command")).unwrap(),
            created_at:chrono::Utc::now().fixed_offset(),expires_at:None,
        }).await.unwrap();
        assert_eq!(
            store.delete_turn_llm_context_for_turn(turn).await.unwrap(),
            0,
            "unsettled controls survive cleanup"
        );
        store
            .materialize_item_completed(
                pioneer_protocol::ItemCompletedNotification {
                    workspace_id: workspace.into(),
                    thread_id: thread.into(),
                    turn_id: turn.into(),
                    item: shell.clone(),
                },
                chrono::Utc::now().timestamp(),
            )
            .await
            .unwrap();
        let canonical_source = store
            .compaction_tool_item_reference(workspace, thread, turn, item)
            .await
            .unwrap()
            .unwrap();
        // A completed legacy round can be discarded using the terminal item;
        // its old result bytes are ignored, while the following canonical
        // round keeps its own call/result identity.
        let legacy = ChatMessage::assistant_tool_calls(
            None::<String>,
            vec![ProviderToolCall {
                id: legacy_item.into(),
                name: "exec_command".into(),
                arguments: "{}".into(),
            }],
        );
        store
            .insert_turn_llm_context(NewTurnLlmContextEntry {
                turn_id: turn.into(),
                item_id: Some("legacy_shell_round".into()),
                attempt_id: None,
                sequence: 1,
                source: "assistant_round".into(),
                tool_name: None,
                payload: serde_json::to_string(&legacy).unwrap(),
                output_policy_snapshot: "{}".into(),
                created_at: chrono::Utc::now().fixed_offset(),
                expires_at: None,
            })
            .await
            .unwrap();
        store
            .insert_turn_llm_context(NewTurnLlmContextEntry {
                turn_id: turn.into(),
                item_id: Some(legacy_item.into()),
                attempt_id: None,
                sequence: 2,
                source: "tool_result".into(),
                tool_name: Some("exec_command".into()),
                payload: "{broken".into(),
                output_policy_snapshot: "{}".into(),
                created_at: chrono::Utc::now().fixed_offset(),
                expires_at: None,
            })
            .await
            .unwrap();
        let unknown = coordinator
            .retained_provider_history_for_turn(turn)
            .await
            .unwrap_err();
        assert!(
            unknown
                .to_string()
                .contains("incomplete legacy tool outcome")
        );
        let mut legacy_shell = shell.clone();
        if let TurnItem::CommandExecution { id, .. } = &mut legacy_shell {
            *id = legacy_item.into();
        }
        store
            .materialize_item_completed(
                pioneer_protocol::ItemCompletedNotification {
                    workspace_id: workspace.into(),
                    thread_id: thread.into(),
                    turn_id: turn.into(),
                    item: legacy_shell,
                },
                chrono::Utc::now().timestamp(),
            )
            .await
            .unwrap();
        let completed_legacy_source = store
            .compaction_tool_item_reference(workspace, thread, turn, legacy_item)
            .await
            .unwrap()
            .unwrap();
        let (old_source, old_message) = crate::compaction::retained_shell_outcome(
            &store,
            workspace,
            thread,
            turn,
            item,
            "provider_shell",
            "exec_command",
        )
        .await
        .unwrap()
        .unwrap();
        assert!(old_message.content.contains("aggregated_output"));
        use sha2::{Digest, Sha256};
        let mut frozen = pioneer_compaction::frozen::FrozenMessageRef {
            logical_turn_id: None,
            source_thread: thread.into(),
            context_thread: None,
            unit_id: "shell_round".into(),
            sources: vec![old_source.clone()],
            event_input_role: None,
            source_aliases: vec![],
            ambiguous_input_aliases: vec![],
            publication_aliases: None,
            inherited: false,
            complete: true,
            protected_input: false,
            wire_sha256: hex::encode(Sha256::digest(serde_json::to_vec(&old_message).unwrap())),
            replay_source: None,
            tool_item_id: Some(item.into()),
            tool_call_id: Some("provider_shell".into()),
            tool_name: Some("exec_command".into()),
        };
        let old_frozen =
            crate::compaction::frozen::restore_reference_for_test(&store, workspace, &frozen)
                .await
                .unwrap();
        assert_eq!(old_frozen.content, old_message.content);
        // A stale prepared source cannot commit a result. Preparation/JSON work
        // happened outside the writer; the revision is revalidated in the commit.
        let mut stale_source = old_source.clone();
        stale_source.version.push_str("-stale");
        let rejected = pioneer_crud::NewTurnLlmContextEntry {
            turn_id: turn.into(),
            item_id: Some(item.into()),
            attempt_id: None,
            sequence: 0,
            source: "tool_result_v2".into(),
            tool_name: Some("exec_command".into()),
            payload: "{}".into(),
            output_policy_snapshot: "{}".into(),
            created_at: chrono::Utc::now().fixed_offset(),
            expires_at: None,
        };
        assert!(
            store
                .commit_recovered_shell_result(
                    workspace,
                    thread,
                    turn,
                    item,
                    &stale_source,
                    rejected
                )
                .await
                .is_err()
        );
        assert_eq!(store.list_turn_llm_context(turn).await.unwrap().len(), 4);
        let restored = coordinator
            .retained_provider_history_for_turn(turn)
            .await
            .unwrap();
        assert_eq!(restored.len(), 2);
        assert_eq!(
            restored[0].message.tool_calls.as_ref().unwrap()[0].id,
            "provider_shell"
        );
        assert_eq!(
            restored[1].message.tool_call_id.as_deref(),
            Some("provider_shell")
        );
        assert!(
            restored[1]
                .message
                .content
                .contains("retained terminal output")
        );
        assert!(!restored[1].message.content.contains("Reissue"));
        let restored_source = &restored[1].message.provenance.as_ref().unwrap().sources[0];
        assert_eq!(restored_source.scope, canonical_source.scope);
        assert_eq!(restored_source.id, canonical_source.id);
        assert_eq!(restored_source.version, canonical_source.version);
        assert_ne!(restored_source.id, completed_legacy_source.id);
        assert_eq!(
            store.list_turn_llm_context(turn).await.unwrap().len(),
            5,
            "reconciliation must commit one exact canonical result"
        );
        assert_eq!(
            store
                .compaction_tool_item_reference(workspace, thread, turn, legacy_item)
                .await
                .unwrap(),
            Some(completed_legacy_source),
            "recovery history preparation must not reexecute the completed legacy call"
        );
        let compact: serde_json::Value =
            serde_json::from_str(&restored[1].message.content).unwrap();
        assert_eq!(compact["stdout"], "retained terminal output");
        assert_eq!(compact["session_id"], 27);
        assert_eq!(compact["output_stats"]["full_output_available"], false);
        assert!(compact.get("aggregated_output").is_none());
        let persisted = store
            .list_turn_llm_context(turn)
            .await
            .unwrap()
            .into_iter()
            .find(|row| row.source == "tool_result_v2" && row.item_id.as_deref() == Some(item))
            .unwrap();
        let persisted_view: pioneer_tools::ToolResultView =
            serde_json::from_str(&persisted.payload).unwrap();
        let pioneer_tools::ToolResultView::Json { value, .. } = persisted_view else {
            panic!("canonical view");
        };
        let persisted_message: ChatMessage = serde_json::from_value(value).unwrap();
        assert_eq!(persisted_message.content, restored[1].message.content);
        let again = coordinator
            .retained_provider_history_for_turn(turn)
            .await
            .unwrap();
        assert_eq!(again.len(), restored.len());
        for (before, after) in restored.iter().zip(&again) {
            assert_eq!(before.message, after.message);
        }
        assert_eq!(store.list_turn_llm_context(turn).await.unwrap().len(), 5);
        let (one, two) = tokio::join!(
            crate::compaction::recover_undelivered_shell_outcome(
                &store,
                workspace,
                thread,
                turn,
                item,
                "provider_shell",
                "exec_command"
            ),
            crate::compaction::recover_undelivered_shell_outcome(
                &store,
                workspace,
                thread,
                turn,
                item,
                "provider_shell",
                "exec_command"
            )
        );
        assert_eq!(one.unwrap().unwrap().1.content, persisted_message.content);
        assert_eq!(two.unwrap().unwrap().1.content, persisted_message.content);
        assert_eq!(store.list_turn_llm_context(turn).await.unwrap().len(), 5);
        let old_again =
            crate::compaction::frozen::restore_reference_for_test(&store, workspace, &frozen)
                .await
                .unwrap();
        assert_eq!(old_again.content, old_frozen.content);
        assert_eq!(old_again.provenance, old_frozen.provenance);
        frozen.replay_source = store
            .compaction_context_reference_for_item(workspace, thread, turn, item, "tool_result_v2")
            .await
            .unwrap();
        assert!(frozen.replay_source.is_some());
        frozen.wire_sha256 = hex::encode(Sha256::digest(
            serde_json::to_vec(&persisted_message).unwrap(),
        ));
        let new_frozen =
            crate::compaction::frozen::restore_reference_for_test(&store, workspace, &frozen)
                .await
                .unwrap();
        assert_eq!(new_frozen.content, persisted_message.content);
        let legacy_row_id = store
            .list_turn_llm_context(turn)
            .await
            .unwrap()
            .into_iter()
            .find(|row| row.item_id.as_deref() == Some("legacy_shell_round"))
            .unwrap()
            .id;
        let mut wrong_role = ChatMessage::user("invalid assistant role");
        wrong_role.tool_calls = legacy.tool_calls.clone();
        let mut empty_calls = ChatMessage::assistant("empty calls");
        empty_calls.tool_calls = Some(Vec::new());
        let mut duplicate_calls = legacy.clone();
        let repeated_call = duplicate_calls.tool_calls.as_ref().unwrap()[0].clone();
        duplicate_calls
            .tool_calls
            .as_mut()
            .unwrap()
            .push(repeated_call);
        for (invalid, expected) in [
            (wrong_role, "non-assistant round"),
            (ChatMessage::assistant("no calls"), "has no tool calls"),
            (empty_calls, "empty tool-call list"),
            (duplicate_calls, "duplicate tool call"),
        ] {
            store
                .database_connection()
                .execute_raw(sea_orm::Statement::from_sql_and_values(
                    sea_orm::DbBackend::Postgres,
                    "UPDATE turn_llm_context SET payload=$1 WHERE id=$2",
                    [
                        serde_json::to_string(&invalid).unwrap().into(),
                        legacy_row_id.clone().into(),
                    ],
                ))
                .await
                .unwrap();
            let error = coordinator
                .retained_provider_history_for_turn(turn)
                .await
                .unwrap_err();
            assert!(error.to_string().contains(expected), "{error:#}");
        }
        store
            .database_connection()
            .execute_raw(sea_orm::Statement::from_sql_and_values(
                sea_orm::DbBackend::Postgres,
                "UPDATE turn_llm_context SET payload=$1 WHERE id=$2",
                [
                    serde_json::to_string(&legacy).unwrap().into(),
                    legacy_row_id.into(),
                ],
            ))
            .await
            .unwrap();
        // Explicit failure is still a known outcome, never a reason to repeat.
        let mut failed = shell;
        if let TurnItem::CommandExecution {
            status, success, ..
        } = &mut failed
        {
            *status = ToolCallStatus::Failed;
            *success = Some(false);
        }
        store
            .materialize_item_completed(
                pioneer_protocol::ItemCompletedNotification {
                    workspace_id: workspace.into(),
                    thread_id: thread.into(),
                    turn_id: turn.into(),
                    item: failed,
                },
                chrono::Utc::now().timestamp() + 1,
            )
            .await
            .unwrap();
        let restored = coordinator
            .retained_provider_history_for_turn(turn)
            .await
            .unwrap();
        // A later item edit cannot rewrite an already fixed canonical delivery.
        assert_eq!(restored[1].message.content, persisted_message.content);
        let failed_observation = crate::compaction::retained_shell_outcome(
            &store,
            workspace,
            thread,
            turn,
            item,
            "provider_shell",
            "exec_command",
        )
        .await
        .unwrap()
        .unwrap();
        assert!(failed_observation.1.content.contains("failed"));
        assert_eq!(
            store.delete_turn_llm_context_for_turn(turn).await.unwrap(),
            2,
            "settled control receipt and legacy result can be released"
        );
        assert!(
            store
                .shell_control_receipt(workspace, thread, turn, item)
                .await
                .unwrap()
                .is_none()
        );
        let after_cleanup = coordinator
            .retained_provider_history_for_turn(turn)
            .await
            .unwrap();
        assert_eq!(after_cleanup[1].message.content, persisted_message.content);
        assert!(
            crate::compaction::retained_shell_outcome(
                &store,
                "foreign",
                thread,
                turn,
                item,
                "provider_shell",
                "exec_command"
            )
            .await
            .unwrap()
            .is_none()
        );
        assert!(
            crate::compaction::retained_shell_outcome(
                &store,
                workspace,
                thread,
                turn,
                item,
                "provider_shell",
                "another_tool"
            )
            .await
            .is_err()
        );
    }

    #[test]
    fn canonical_provider_history_reports_reconciliation_for_partial_round() {
        let error = assemble_retained_provider_history(
            "turn_partial",
            vec![canonical_round_row(
                1,
                "round_partial",
                "provider_call",
                "turn_item_missing",
            )],
        )
        .unwrap_err();

        let message = error.to_string();
        assert!(message.contains("requires side-effect reconciliation"));
        assert!(message.contains("turn_item_missing"));
    }

    #[test]
    fn only_the_last_pending_command_can_resume_and_never_with_a_durable_result() {
        let key = pioneer_tools::PermissionRequestKey {
            turn_id: "turn".into(),
            tool_name: "exec_command".into(),
            profile_mode: pioneer_protocol::TurnPermissionMode::Supervised,
            action: pioneer_tools::PermissionActionKind::ShellCommand,
            normalized_scope_hash: "scope".into(),
        };
        let assemble = |rows, item: &str| {
            super::assemble_retained_provider_history_with_outcomes(
                "turn",
                rows,
                &Default::default(),
                &Default::default(),
                &[(
                    item.to_owned(),
                    pioneer_agent::PendingToolApproval {
                        key: key.clone(),
                        parent_operation_id: "provider:turn:attempt".into(),
                    },
                )]
                .into(),
            )
        };
        let shell = || {
            let mut row = canonical_round_row(1, "round", "call", "item");
            let mut envelope: CanonicalProviderRoundEnvelope =
                serde_json::from_str(&row.payload).unwrap();
            envelope.message.tool_calls.as_mut().unwrap()[0].name = "exec_command".into();
            row.payload = serde_json::to_string(&envelope).unwrap();
            row
        };
        let resumed = assemble(vec![shell()], "item").unwrap();
        assert_eq!(resumed.len(), 1);
        assert_eq!(
            resumed[0].pending_approval.as_ref().unwrap().requests["item"].key,
            key
        );
        assert!(assemble(vec![shell()], "another").is_err());
        assert!(
            assemble(
                vec![shell(), canonical_round_row(2, "later", "call", "other")],
                "item"
            )
            .is_err()
        );
        let mut result = exact_result_row(2, "item", "call", "done");
        result.payload = result.payload.replace("read_file", "exec_command");
        result.tool_name = Some("exec_command".into());
        let completed = assemble(vec![shell(), result], "item").unwrap();
        assert!(
            completed
                .iter()
                .all(|entry| entry.pending_approval.is_none())
        );
        assert_eq!(completed[1].message.content, "done");
    }

    #[test]
    fn repeated_provider_call_ids_across_rounds_keep_distinct_turn_items() {
        let retained = assemble_retained_provider_history(
            "turn_reused_provider_id",
            vec![
                canonical_round_row(1, "round_1", "call_1", "turn_item_1"),
                exact_result_row(2, "turn_item_1", "call_1", "first"),
                canonical_round_row(3, "round_2", "call_1", "turn_item_2"),
                exact_result_row(4, "turn_item_2", "call_1", "second"),
            ],
        )
        .unwrap();

        assert_eq!(retained.len(), 4);
        assert_eq!(retained[1].message.content, "first");
        assert_eq!(retained[3].message.content, "second");
        assert_eq!(retained[1].message.tool_call_id.as_deref(), Some("call_1"));
        assert_eq!(retained[3].message.tool_call_id.as_deref(), Some("call_1"));
    }

    #[test]
    fn command_execution_recovery_wall_clock_uses_config() {
        let registry = RecoveryPolicyRegistry::with_command_execution_timeout_config(
            pioneer_config::GatewayCommandExecutionTimeoutConfig {
                lease_secs: 60,
                idle_secs: 120,
                hard_secs: 300,
                recovery_max_wall_clock_secs: 900,
            },
        );

        let policy = registry.policy_for_item_type(TurnItemType::CommandExecution);

        assert_eq!(policy.max_wall_clock_secs, 900);
    }

    #[pioneer_postgres_test::postgres_test]
    async fn compaction_legacy_recovery_policy_preserves_admission_and_one_retry() {
        let (_store, coordinator) = setup_coordinator().await;
        let mut job = coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: "turn_legacy_compaction_budget".into(),
                    item_id: "reasoning_legacy".into(),
                    item_type: TurnItemType::Reasoning,
                    failure: provider_failure(ProviderFailureClass::ContextTooLarge, "capacity"),
                },
                1_700_000_000,
            )
            .await
            .unwrap()
            .into_job();
        // A persisted pre-proposal job carries the old nested 120s policy.
        job.policy_snapshot["max_wall_clock_secs"] = serde_json::json!(120);
        let admission = job.scheduled_at_unix;
        let policy = coordinator.policy_for_recovery_job(&job).await.unwrap();
        assert_eq!(
            policy.max_wall_clock_secs,
            pioneer_compaction::OPERATION_MILLIS / 1000
        );
        assert_eq!(policy.max_attempts, 1);
        assert_eq!(job.scheduled_at_unix, admission);
        job.action = RecoveryAction::DisableStreaming;
        job.error_class = Some(ProviderFailureClass::UnsupportedStreaming);
        assert_eq!(
            coordinator
                .policy_for_recovery_job(&job)
                .await
                .unwrap()
                .max_wall_clock_secs,
            120
        );
    }

    #[test]
    fn recoverable_provider_failures_use_fifteen_minute_job_budget() {
        let registry = RecoveryPolicyRegistry::default();

        for class in [
            ProviderFailureClass::NetworkTransient,
            ProviderFailureClass::RateLimit,
            ProviderFailureClass::Provider5xx,
            ProviderFailureClass::ContextTooLarge,
            ProviderFailureClass::PromptTooLong,
        ] {
            assert_eq!(
                registry
                    .policy_for_provider_failure(class)
                    .max_wall_clock_secs,
                TURN_RECOVERY_MAX_WALL_CLOCK_SECS
            );
        }
    }

    #[pioneer_postgres_test::postgres_test]
    async fn primary_chat_requires_provider_owned_overflow_before_durable_compaction() {
        use anyhow::Result;
        use pioneer_protocol::AgentDurableEvent;
        use pioneer_provider::{
            ChatRequest, ChatResponse, Provider, ProviderFailureClassification, StreamChunk,
        };

        struct Rejected {
            message: &'static str,
            classification: Option<ProviderFailureClassification>,
        }
        #[async_trait::async_trait]
        impl Provider for Rejected {
            fn name(&self) -> &str {
                "overflow-fixture"
            }
            fn classify_failure(&self, _: &anyhow::Error) -> Option<ProviderFailureClassification> {
                self.classification.clone()
            }
            async fn chat(&self, _: ChatRequest) -> Result<ChatResponse> {
                anyhow::bail!(self.message)
            }
            async fn stream_chat(
                &self,
                _: ChatRequest,
            ) -> Result<futures_util::stream::BoxStream<'static, Result<StreamChunk>>> {
                anyhow::bail!(self.message)
            }
        }

        let (store, coordinator) = setup_coordinator().await;
        let misleading = "maximum context length exceeded";
        let display_only_unavailable = "API error (503 Service Unavailable): unavailable";
        let cases = [
            (
                misleading,
                None,
                None,
                ProviderFailureClass::Unknown,
                RecoveryAction::MarkFailed,
            ),
            (
                "API error (413 Payload Too Large): context length exceeded",
                None,
                None,
                ProviderFailureClass::Unknown,
                RecoveryAction::MarkFailed,
            ),
            (
                "context length exceeded: 503 tokens requested",
                Some(ProviderFailureClass::ContextTooLarge),
                None,
                ProviderFailureClass::ContextTooLarge,
                RecoveryAction::CompactHistory,
            ),
            (
                "API error (401 Unauthorized): context length exceeded",
                Some(ProviderFailureClass::ContextTooLarge),
                None,
                ProviderFailureClass::ContextTooLarge,
                RecoveryAction::CompactHistory,
            ),
            (
                "API error (401 Unauthorized): context length exceeded",
                None,
                None,
                ProviderFailureClass::Unknown,
                RecoveryAction::MarkFailed,
            ),
            (
                "opaque rejection",
                Some(ProviderFailureClass::PromptTooLong),
                Some(413),
                ProviderFailureClass::PromptTooLong,
                RecoveryAction::CompactHistory,
            ),
            (
                misleading,
                Some(ProviderFailureClass::Unknown),
                None,
                ProviderFailureClass::Unknown,
                RecoveryAction::MarkFailed,
            ),
            (
                misleading,
                Some(ProviderFailureClass::AuthExpired),
                Some(401),
                ProviderFailureClass::AuthExpired,
                RecoveryAction::RefreshProviderAuth,
            ),
            (
                misleading,
                Some(ProviderFailureClass::RateLimit),
                Some(429),
                ProviderFailureClass::RateLimit,
                RecoveryAction::RetryWithBackoff,
            ),
            (
                misleading,
                Some(ProviderFailureClass::Provider5xx),
                Some(503),
                ProviderFailureClass::Provider5xx,
                RecoveryAction::RetryWithBackoff,
            ),
            (
                misleading,
                Some(ProviderFailureClass::ContextTooLarge),
                Some(401),
                ProviderFailureClass::AuthExpired,
                RecoveryAction::RefreshProviderAuth,
            ),
            (
                misleading,
                Some(ProviderFailureClass::ContextTooLarge),
                Some(403),
                ProviderFailureClass::AuthOrPermission,
                RecoveryAction::RetryWithBackoff,
            ),
            (
                misleading,
                Some(ProviderFailureClass::ContextTooLarge),
                Some(408),
                ProviderFailureClass::NetworkTransient,
                RecoveryAction::RetryWithBackoff,
            ),
            (
                misleading,
                Some(ProviderFailureClass::ContextTooLarge),
                Some(425),
                ProviderFailureClass::NetworkTransient,
                RecoveryAction::RetryWithBackoff,
            ),
            (
                misleading,
                Some(ProviderFailureClass::ContextTooLarge),
                Some(429),
                ProviderFailureClass::RateLimit,
                RecoveryAction::RetryWithBackoff,
            ),
            (
                misleading,
                Some(ProviderFailureClass::PromptTooLong),
                Some(503),
                ProviderFailureClass::Provider5xx,
                RecoveryAction::RetryWithBackoff,
            ),
            (
                "connection reset by peer",
                None,
                None,
                ProviderFailureClass::NetworkTransient,
                RecoveryAction::RetryWithBackoff,
            ),
            (
                "API error (429 Too Many Requests): rate limit",
                None,
                None,
                ProviderFailureClass::RateLimit,
                RecoveryAction::RetryWithBackoff,
            ),
            (
                display_only_unavailable,
                None,
                None,
                ProviderFailureClass::Provider5xx,
                RecoveryAction::RetryWithBackoff,
            ),
        ];
        for redacted in [false, true] {
            for (index, (message, typed_class, status, expected_class, expected_action)) in
                cases.iter().copied().enumerate()
            {
                // Endpoint redaction keeps typed HTTP facts, not a status
                // written only in Display text. The public legacy path can
                // still infer a transient hint from that text.
                let (expected_class, expected_action) =
                    if redacted && message == display_only_unavailable {
                        (ProviderFailureClass::Unknown, RecoveryAction::MarkFailed)
                    } else {
                        (expected_class, expected_action)
                    };
                // Use the real scoped registry, including custom-endpoint error
                // redaction. Its fallback must not masquerade as typed evidence.
                let registry = Arc::new(
                    ProviderRegistry::new_scoped_fallible_with_timeout_policy_proxy_and_base_url(
                        |_, _| Ok(String::new()),
                        |_, _| Ok(None),
                        move |_, _| Ok(redacted.then(|| "https://fixture.invalid/private".into())),
                        pioneer_provider::ProviderTimeoutPolicy::default(),
                    ),
                );
                registry
                    .insert(
                        "overflow-fixture",
                        Arc::new(Rejected {
                            message,
                            classification: typed_class.map(|class| {
                                let mut classification = ProviderFailureClassification::new(class);
                                classification.http_status = status;
                                classification
                            }),
                        }),
                    )
                    .unwrap();
                let manager = AgentManager::new(registry, test_tool_loop_config());
                let thread = format!("thr_overflow_{redacted}_{index}");
                let turn = format!("turn_overflow_{redacted}_{index}");
                manager.ensure_thread(&thread, "ws_overflow").await.unwrap();
                let mut receiver = manager.take_durable_receiver(&thread).await.unwrap();
                manager
                    .start_turn_with_hook_context_permission_profile_and_security_snapshot(
                        &thread,
                        &turn,
                        ThreadMode::Chat,
                        pioneer_agent::AgentTurnHookRuntimeContext::default(),
                        "fixture",
                        "overflow-fixture",
                        HashMap::new(),
                        pioneer_skills::SkillCatalogSnapshot {
                            version: 1,
                            generated_at_unix: 0,
                            skills: Vec::new(),
                        },
                        vec![UserInput::Text {
                            text: "hello".into(),
                            text_elements: Vec::new(),
                        }],
                        Vec::new(),
                        Vec::new(),
                        HashMap::new(),
                        Vec::new(),
                        pioneer_protocol::default_turn_permission_profile_snapshot(),
                        TurnExecutionSecuritySnapshot::unrestricted_full_access(
                            std::env::temp_dir().display().to_string(),
                            1,
                        ),
                    )
                    .await
                    .unwrap();
                let candidate = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    loop {
                        let event = receiver.recv().await.expect("primary failure event");
                        // This fixture collects the agent output; the recovery
                        // job below is persisted by the real coordinator/store.
                        receiver.acknowledge_last(Ok(()));
                        match event {
                            AgentDurableEvent::ProviderFailureDetected {
                                turn_id,
                                item_id,
                                item_type,
                                failure,
                                ..
                            } => {
                                break ProviderFailureCandidate {
                                    turn_id,
                                    item_id,
                                    item_type,
                                    failure,
                                };
                            }
                            AgentDurableEvent::TurnFailed { .. }
                            | AgentDurableEvent::TurnCompleted { .. } => {
                                panic!("expected provider failure")
                            }
                            _ => {}
                        }
                    }
                })
                .await
                .expect("primary failure must reach durable admission");
                assert_eq!(
                    candidate.failure.class, expected_class,
                    "redacted={redacted}, case={index}"
                );
                if typed_class == Some(ProviderFailureClass::ContextTooLarge) && status.is_none() {
                    assert_eq!(candidate.failure.http_status, None);
                }
                let job = coordinator
                    .enqueue_provider_failure_job(&candidate, 1_700_000_000)
                    .await
                    .unwrap()
                    .into_job();
                let persisted = store.get_recovery_job(&job.id).await.unwrap().unwrap();
                assert_eq!(persisted.error_class, Some(expected_class));
                assert_eq!(persisted.action, expected_action);
                let plan = coordinator.build_attempt_plan(&persisted, 1).await.unwrap();
                assert_eq!(
                    plan.compact_history,
                    expected_action == RecoveryAction::CompactHistory
                );
                assert_eq!(
                    plan.refresh_provider_auth,
                    expected_action == RecoveryAction::RefreshProviderAuth
                );
                assert_eq!(
                    plan.terminal_reason.is_some(),
                    expected_action == RecoveryAction::MarkFailed
                );
                if expected_action == RecoveryAction::CompactHistory {
                    assert_eq!(persisted.max_attempts, 1);
                }
                manager.remove_thread(&thread).await;
            }
        }
    }

    fn test_tool_loop_config() -> ToolLoopConfig {
        ToolLoopConfig {
            provider: pioneer_provider::ProviderTimeoutPolicy::default(),
            web: WebToolsConfig {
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
            },
            computer_use: ComputerUseToolsConfig {
                runtime_home_dir: std::env::temp_dir().join("pioneer-recovery-tests"),
                ..ComputerUseToolsConfig::default()
            },
            skills: SkillsLoopConfig {
                enabled: true,
                max_skills_per_source: 256,
                max_skill_file_bytes: 1024 * 1024,
                prompt_max_chars: 24_000,
                allow_implicit_invocation: false,
                system_roots: Vec::new(),
                user_roots: vec!["/tmp/pioneer-recovery-user-skills".to_owned()],
                registry_roots: vec!["/tmp/pioneer-recovery-registry-skills".to_owned()],
                system_import_roots: Vec::new(),
                user_import_roots: Vec::new(),
                registry_import_roots: Vec::new(),
                validation: SkillsValidationLoopConfig {
                    strict_agentskills: true,
                    accept_openclaw_profile: true,
                },
                security: SkillsSecurityLoopConfig {
                    allow_untrusted_install: false,
                    min_trust_for_shell_tools: SkillTrustLevel::Verified,
                    min_trust_for_http_tools: SkillTrustLevel::Community,
                    min_trust_for_function_proxy_tools: SkillTrustLevel::Community,
                    max_install_archive_bytes: 10 * 1024 * 1024,
                    max_install_archive_compressed_bytes: 10 * 1024 * 1024,
                    max_install_archive_uncompressed_bytes: 50 * 1024 * 1024,
                    max_install_archive_entries: 2048,
                    max_install_file_bytes: 1024 * 1024,
                    upload_ttl_secs: 3600,
                    upload_recommended_chunk_size_bytes: 256 * 1024,
                    upload_max_chunk_size_bytes: 1024 * 1024,
                },
                dependencies: SkillsDependenciesLoopConfig {
                    preflight_on_resolve: true,
                    runtime_recheck_on_tool_call: true,
                },
                runtime: SkillsRuntimeLoopConfig {
                    enable_dynamic_tools: true,
                    enable_read_skill: true,
                    max_dynamic_tools_per_skill: 64,
                    read_skill_max_chars: 72_000,
                    compact_mode_threshold: 6,
                    allow_shell_tools: true,
                    allow_http_tools: true,
                    allow_function_proxy_tools: true,
                },
            },
            memory: pioneer_memory::hooks::MemoryLoopConfig::default(),
            budget: ToolLoopBudgetConfig::default(),
            execution_windows: ExecutionWindowsConfig::default(),
            retry: ToolRetryBudgetConfig::default(),
        }
    }

    async fn setup_coordinator_with_tool_loop_config(
        tool_loop_config: ToolLoopConfig,
    ) -> (Arc<CrudStore>, Arc<AgentManager>, RecoveryCoordinator) {
        let fixture = pioneer_postgres_test::scoped_database().await.unwrap();
        let reader = fixture.connect_read_only().await.unwrap();
        let database =
            pioneer_postgres_pools::PostgresDatabase::new(reader, fixture.connection().clone());
        let crud_store = Arc::new(CrudStore::new(database));
        crate::session::test_support::ensure_test_superuser_execution_authority(
            crud_store.as_ref(),
        )
        .await;
        let provider_registry = Arc::new(ProviderRegistry::with_provider(
            "echo",
            Arc::new(EchoProvider::new()),
        ));
        let agent_manager = Arc::new(AgentManager::new(
            provider_registry.clone(),
            tool_loop_config.clone(),
        ));
        let coordinator = RecoveryCoordinator::new(
            crud_store.clone(),
            agent_manager.clone(),
            provider_registry,
            RecoveryPolicyRegistry::default(),
            tool_loop_config.normalized(),
        );
        let listener_manager = agent_manager.clone();
        coordinator
            .set_listener_starter(Arc::new(move |thread_id| {
                let listener_manager = listener_manager.clone();
                Box::pin(async move {
                    let Some(mut receiver) = listener_manager
                        .take_durable_receiver(thread_id.as_str())
                        .await
                    else {
                        // A prior recovery attempt already owns the single
                        // durable receiver for this test thread.
                        return Ok(());
                    };
                    tokio::spawn(async move {
                        while receiver.recv().await.is_some() {
                            receiver.acknowledge_last(Ok(()));
                        }
                    });
                    Ok(())
                })
            }))
            .await;
        (crud_store, agent_manager, coordinator)
    }

    async fn setup_coordinator_with_agent()
    -> (Arc<CrudStore>, Arc<AgentManager>, RecoveryCoordinator) {
        setup_coordinator_with_tool_loop_config(test_tool_loop_config()).await
    }

    async fn setup_coordinator() -> (Arc<CrudStore>, RecoveryCoordinator) {
        let (crud_store, _agent_manager, coordinator) = setup_coordinator_with_agent().await;
        (crud_store, coordinator)
    }

    async fn insert_test_turn_execution(
        crud_store: &CrudStore,
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
        owner_id: &str,
        executor_kind: TurnExecutorKind,
        lease_until_unix: i64,
    ) {
        let created_at = chrono::DateTime::from_timestamp(1_700_000_000, 0)
            .expect("test execution timestamp should be valid")
            .fixed_offset();
        let lease_until = chrono::DateTime::from_timestamp(lease_until_unix, 0)
            .expect("test execution lease should be valid")
            .fixed_offset();
        turn_execution::ActiveModel {
            turn_id: Set(turn_id.to_owned()),
            thread_id: Set(thread_id.to_owned()),
            workspace_id: Set(workspace_id.to_owned()),
            executor_kind: Set(executor_kind.as_str().to_owned()),
            executor_key: Set(Some("test-executor".to_owned())),
            status: Set(TurnExecutionStatus::Starting.as_str().to_owned()),
            owner_id: Set(owner_id.to_owned()),
            owner_generation: Set(1),
            lease_until: Set(lease_until),
            heartbeat_at: Set(created_at),
            started_at: Set(None),
            completed_at: Set(None),
            created_at: Set(created_at),
            updated_at: Set(created_at),
        }
        .insert(&crud_store.database_connection())
        .await
        .expect("test Turn execution should persist");
    }

    #[pioneer_postgres_test::postgres_test]
    async fn live_gateway_owner_never_recovers_its_normal_prebinding_turns() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let now_unix = 1_700_000_200;
        for (suffix, executor_kind) in [
            ("native", TurnExecutorKind::NativeAgent),
            ("api", TurnExecutorKind::ApiProvider),
            ("cli", TurnExecutorKind::CliRuntime),
            ("acp", TurnExecutorKind::AcpRuntime),
        ] {
            let workspace_id = format!("ws_live_owner_{suffix}");
            let thread_id = format!("thr_live_owner_{suffix}");
            let turn_id = format!("turn_live_owner_{suffix}");
            materialize_turn_with_tool_item(
                crud_store.as_ref(),
                workspace_id.as_str(),
                thread_id.as_str(),
                turn_id.as_str(),
                format!("item_live_owner_{suffix}").as_str(),
                None,
            )
            .await;
            insert_test_turn_execution(
                crud_store.as_ref(),
                workspace_id.as_str(),
                thread_id.as_str(),
                turn_id.as_str(),
                coordinator.turn_execution_owner_id.as_ref(),
                executor_kind,
                now_unix - 100,
            )
            .await;

            coordinator
                .reconcile_orphan_turn_executions(now_unix, 64)
                .await
                .expect("live owner reconciliation should succeed");
            assert!(
                coordinator
                    .open_recovery_for_turn(turn_id.as_str())
                    .await
                    .expect("recovery lookup should succeed")
                    .is_none(),
                "a Turn owned by the running Gateway must never be declared orphaned"
            );
            let execution = crud_store
                .get_turn_execution(turn_id.as_str())
                .await
                .expect("execution lookup should succeed")
                .expect("execution should exist");
            assert_eq!(execution.owner_generation, 1);
            assert_eq!(execution.status, TurnExecutionStatus::Starting);
        }
    }

    #[pioneer_postgres_test::postgres_test]
    async fn expired_foreign_prebinding_cli_turn_is_claimed_by_kind_not_binding_absence() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let workspace_id = "ws_expired_cli_owner";
        let thread_id = "thr_expired_cli_owner";
        let turn_id = "turn_expired_cli_owner";
        let now_unix = 1_700_000_200;
        materialize_turn_with_tool_item(
            crud_store.as_ref(),
            workspace_id,
            thread_id,
            turn_id,
            "item_expired_cli_owner",
            None,
        )
        .await;
        insert_test_turn_execution(
            crud_store.as_ref(),
            workspace_id,
            thread_id,
            turn_id,
            "gateway-turn-owner-replaced",
            TurnExecutorKind::CliRuntime,
            now_unix - 1,
        )
        .await;

        coordinator
            .reconcile_orphan_turn_executions(now_unix, 64)
            .await
            .expect("expired owner reconciliation should succeed");

        let execution = crud_store
            .get_turn_execution(turn_id)
            .await
            .expect("execution lookup should succeed")
            .expect("execution should exist");
        assert_eq!(
            execution.owner_id.as_str(),
            coordinator.turn_execution_owner_id.as_ref()
        );
        assert_eq!(execution.owner_generation, 2);
        assert_eq!(execution.status, TurnExecutionStatus::Recovering);
        let recovery = coordinator
            .open_recovery_for_turn(turn_id)
            .await
            .expect("recovery lookup should succeed")
            .expect("expired foreign owner should open recovery");
        assert_eq!(recovery.action, RecoveryAction::BlockResumable);
        assert!(
            recovery
                .reason
                .as_deref()
                .is_some_and(|reason| reason.contains("cli_runtime"))
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn owned_recovering_execution_retries_job_creation_after_claim_crash() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let now = 1_700_000_200;
        for (suffix, kind) in [
            ("native", TurnExecutorKind::NativeAgent),
            ("api", TurnExecutorKind::ApiProvider),
        ] {
            let workspace_id = format!("ws_claim_crash_{suffix}");
            let thread_id = format!("thr_claim_crash_{suffix}");
            let turn_id = format!("turn_claim_crash_{suffix}");
            materialize_turn_with_tool_item(
                &crud_store,
                &workspace_id,
                &thread_id,
                &turn_id,
                &format!("item_claim_crash_{suffix}"),
                None,
            )
            .await;
            persist_test_runtime_snapshot(&crud_store, &workspace_id, &thread_id, &turn_id).await;
            insert_test_turn_execution(
                &crud_store,
                &workspace_id,
                &thread_id,
                &turn_id,
                "replaced-owner",
                kind,
                now - 1,
            )
            .await;
            let previous = crud_store
                .get_turn_execution(&turn_id)
                .await
                .unwrap()
                .unwrap();
            let claimed = crud_store
                .claim_expired_turn_execution(
                    &previous,
                    coordinator.turn_execution_owner_id.as_ref(),
                    now,
                    now + 45,
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(claimed.owner_generation, 2);
            assert_eq!(claimed.status, TurnExecutionStatus::Recovering);
            assert!(
                coordinator
                    .open_recovery_for_turn(&turn_id)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(
                !crud_store
                    .mark_turn_execution_running_owned(
                        &turn_id,
                        "replaced-owner",
                        now + 1,
                        now + 46,
                    )
                    .await
                    .unwrap(),
                "the replaced owner must remain fenced"
            );
            assert!(
                crud_store
                    .claim_expired_turn_execution(&previous, "competing-owner", now + 1, now + 46,)
                    .await
                    .unwrap()
                    .is_none(),
                "a stale candidate cannot claim again"
            );

            // Model loss of the job-creation step after a durable CAS. This
            // fresh handle has no process-local record of the claimed row.
            let restarted =
                CrudStore::new(crud_store.database_connection()).with_maintenance_access();
            assert!(
                restarted
                    .list_expired_foreign_turn_executions(
                        coordinator.turn_execution_owner_id.as_ref(),
                        now + 1,
                        64,
                    )
                    .await
                    .unwrap()
                    .is_empty()
            );
            assert!(
                restarted
                    .list_owned_recovering_turn_executions(
                        coordinator.turn_execution_owner_id.as_ref(),
                        64,
                    )
                    .await
                    .unwrap()
                    .iter()
                    .any(|row| row == &claimed)
            );
            coordinator
                .reconcile_orphan_turn_executions(now + 1, 64)
                .await
                .unwrap();
            let job = coordinator
                .open_recovery_for_turn(&turn_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(job.action, RecoveryAction::RestartTurn);
            coordinator
                .reconcile_orphan_turn_executions(now + 2, 64)
                .await
                .unwrap();
            assert_eq!(
                coordinator
                    .open_recovery_for_turn(&turn_id)
                    .await
                    .unwrap()
                    .unwrap()
                    .id,
                job.id
            );
            assert_eq!(
                crud_store
                    .get_turn_execution(&turn_id)
                    .await
                    .unwrap()
                    .unwrap(),
                claimed
            );
        }
    }

    #[pioneer_postgres_test::postgres_test]
    async fn orphan_repair_finishes_its_pass_before_a_new_suffix() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let now = 1_700_000_200;
        for turn_id in ["turn_finite_a", "turn_finite_b", "turn_finite_z"] {
            materialize_turn_with_tool_item(
                &crud_store,
                "ws_finite_orphan",
                "thr_finite_orphan",
                turn_id,
                &format!("item_{turn_id}"),
                None,
            )
            .await;
            persist_test_runtime_snapshot(
                &crud_store,
                "ws_finite_orphan",
                "thr_finite_orphan",
                turn_id,
            )
            .await;
            if turn_id != "turn_finite_z" {
                insert_test_turn_execution(
                    &crud_store,
                    "ws_finite_orphan",
                    "thr_finite_orphan",
                    turn_id,
                    "replaced-owner",
                    TurnExecutorKind::NativeAgent,
                    now - 1,
                )
                .await;
            }
        }
        assert!(
            coordinator
                .reconcile_orphan_turn_executions(now, 1)
                .await
                .unwrap()
        );
        // Appending work after the first quantum must not enlarge this pass.
        insert_test_turn_execution(
            &crud_store,
            "ws_finite_orphan",
            "thr_finite_orphan",
            "turn_finite_z",
            "replaced-owner",
            TurnExecutorKind::NativeAgent,
            now - 1,
        )
        .await;
        assert!(
            !coordinator
                .reconcile_orphan_turn_executions(now, 1)
                .await
                .unwrap()
        );
        assert!(
            coordinator
                .open_recovery_for_turn("turn_finite_b")
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            coordinator
                .open_recovery_for_turn("turn_finite_z")
                .await
                .unwrap()
                .is_none()
        );
        // A subsequent source pass still discovers the appended obligation.
        for _ in 0..4 {
            if !coordinator
                .reconcile_orphan_turn_executions(now, 1)
                .await
                .unwrap()
            {
                break;
            }
        }
        assert!(
            coordinator
                .open_recovery_for_turn("turn_finite_z")
                .await
                .unwrap()
                .is_some()
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn provider_start_transition_fences_a_recovery_candidate_selected_before_cas() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let workspace_id = "ws_start_recovery_race";
        let thread_id = "thr_start_recovery_race";
        let turn_id = "turn_start_recovery_race";
        let previous_owner = "gateway-turn-owner-still-starting";
        let now_unix = 1_700_000_200;
        materialize_turn_with_tool_item(
            crud_store.as_ref(),
            workspace_id,
            thread_id,
            turn_id,
            "item_start_recovery_race",
            None,
        )
        .await;
        insert_test_turn_execution(
            crud_store.as_ref(),
            workspace_id,
            thread_id,
            turn_id,
            previous_owner,
            TurnExecutorKind::CliRuntime,
            now_unix - 1,
        )
        .await;

        let selected = crud_store
            .list_expired_foreign_turn_executions(
                coordinator.turn_execution_owner_id.as_ref(),
                now_unix,
                1,
            )
            .await
            .expect("expired candidate selection should succeed")
            .pop()
            .expect("expired candidate should be selected");
        assert!(
            crud_store
                .mark_turn_execution_running_owned(
                    turn_id,
                    previous_owner,
                    now_unix,
                    now_unix + 45,
                )
                .await
                .expect("provider start transition should commit")
        );

        assert!(
            crud_store
                .claim_expired_turn_execution(
                    &selected,
                    coordinator.turn_execution_owner_id.as_ref(),
                    now_unix,
                    now_unix + 45,
                )
                .await
                .expect("stale recovery CAS should evaluate")
                .is_none(),
            "recovery must recheck status, owner generation, and lease atomically"
        );
        let execution = crud_store
            .get_turn_execution(turn_id)
            .await
            .expect("execution lookup should succeed")
            .expect("execution should exist");
        assert_eq!(execution.owner_id, previous_owner);
        assert_eq!(execution.owner_generation, 1);
        assert_eq!(execution.status, TurnExecutionStatus::Running);
    }

    fn provider_failure(class: ProviderFailureClass, message: &str) -> ProviderFailureDetails {
        ProviderFailureDetails {
            raw_response: None,
            error_reason: None,
            request_id: None,
            provider: "test-provider".to_owned(),
            model: "test-model".to_owned(),
            transport: ProviderTransportKind::NonStream,
            class,
            stage: ProviderFailureStage::Finalize,
            http_status: None,
            provider_code: None,
            retry_after_ms: None,
            is_recoverable_hint: true,
            message: Some(message.to_owned()),
        }
    }

    fn timeout_candidate(
        attempt_id: &str,
        turn_id: &str,
        item_id: &str,
        item_type: TurnItemType,
    ) -> TimeoutCandidate {
        TimeoutCandidate {
            attempt_id: attempt_id.to_owned(),
            turn_id: turn_id.to_owned(),
            item_id: item_id.to_owned(),
            item_type,
            execution_class: pioneer_protocol::TurnItemExecutionClass::Standard,
            attempt_number: 1,
            timeout_reason: TurnItemTimeoutReason::IdleDeadlineExceeded,
            started_at_unix: 1_700_000_000,
            started_event_sequence: Some(2),
            last_heartbeat_at_unix: Some(1_700_000_000),
            lease_expires_at_unix: Some(1_700_000_001),
            idle_deadline_at_unix: Some(1_700_000_001),
            hard_deadline_at_unix: Some(1_700_000_001),
        }
    }

    fn provider_plan_job(class: ProviderFailureClass, transport: &str) -> RecoveryJobRecord {
        RecoveryJobRecord {
            last_failure_attempt_id: None,
            diagnostic: None,
            id: format!("job_plan_{}", super::provider_failure_class_name(class)),
            turn_id: "turn_plan".to_owned(),
            item_id: "reasoning_plan".to_owned(),
            item_type: TurnItemType::Reasoning,
            source_attempt_id: None,
            status: RecoveryJobStatus::Pending,
            trigger: RecoveryTrigger::ProviderError,
            action: RecoveryAction::RetryWithBackoff,
            reason: None,
            error_class: Some(class),
            transport_stage: Some(ProviderFailureStage::Finalize),
            retry_after_ms: None,
            provider_attempt_number: 1,
            policy_json: serde_json::json!({}),
            policy_snapshot: serde_json::json!({ "transport": transport }),
            last_error: None,
            run_count: 0,
            max_attempts: 2,
            scheduled_at_unix: 1_700_000_000,
            next_run_at_unix: 1_700_000_000,
            updated_at_unix: 1_700_000_000,
            claim_token: None,
            active_attempt_id: None,
            active_attempt_started_at_unix: None,
            resolution_pending: true,
        }
    }

    fn tool_snapshot(
        retry_class: ToolRecoveryRetryClass,
        idempotency_mode: ToolRecoveryIdempotencyMode,
        max_attempts: u8,
        action: RecoveryAction,
    ) -> ToolRecoveryPolicySnapshot {
        ToolRecoveryPolicySnapshot {
            retry_class,
            idempotency_mode,
            max_attempts,
            can_resume: true,
            resolved_action: action,
            base_backoff_secs: 7,
            max_wall_clock_secs: 777,
            no_progress_limit: 9,
        }
    }

    async fn materialize_turn_with_tool_item(
        crud_store: &CrudStore,
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
        item_id: &str,
        recovery_policy: Option<ToolRecoveryPolicySnapshot>,
    ) {
        materialize_turn_with_tool_item_and_permission_profile(
            crud_store,
            workspace_id,
            thread_id,
            turn_id,
            item_id,
            pioneer_protocol::default_turn_permission_profile_snapshot(),
            recovery_policy,
        )
        .await;
    }

    async fn materialize_turn_with_tool_item_and_permission_profile(
        crud_store: &CrudStore,
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
        item_id: &str,
        permission_profile: TurnPermissionProfileSnapshot,
        recovery_policy: Option<ToolRecoveryPolicySnapshot>,
    ) {
        crate::session::test_support::ensure_test_superuser_execution_authority(crud_store).await;
        crate::workspace::WorkspaceManager::new(crud_store.database_connection())
            .create_workspace(workspace_id, Some("Recovery test workspace"))
            .await
            .expect("recovery test workspace should materialize");
        let timestamp = 1_700_000_000;
        let thread = Thread {
            context_window: None,
            service_mode: None,
            context_authority: None,
            workspace_id: workspace_id.to_owned(),
            id: thread_id.to_owned(),
            name: None,
            preview: String::new(),
            preview_author: None,
            mode: ThreadMode::Agent,
            model: "test-model".to_owned(),
            model_provider: "echo".to_owned(),
            reasoning_effort: None,
            created_at: timestamp,
            updated_at: timestamp,
            status: ThreadStatus::Active,
            origin_kind: ThreadOriginKind::User,
            sidebar_visibility: ThreadSidebarVisibility::Visible,
            agent_nickname: None,
            agent_role: None,
            visibility: None,
            turns: Vec::new(),
        };
        let turn = pioneer_protocol::Turn {
            work_owner: Default::default(),
            id: turn_id.to_owned(),
            status: TurnStatus::InProgress,
            turn_kind: Default::default(),
            origin: Default::default(),
            mode: Default::default(),
            author: None,
            reply_to_turn_id: None,
            mentions: Vec::new(),
            message_revision: 0,
            message_deleted: false,
            error: None,
            prompt_manifest: None,
            permission_profile,
        };

        let principal = crate::session::test_support::authenticated_test_superuser();
        crud_store
            .materialize_turn_start(
                &thread,
                SandboxMode::FullAccess,
                &turn,
                &[UserInput::Text {
                    text: "run tool".to_owned(),
                    text_elements: Vec::new(),
                }],
                pioneer_protocol::PersistedActorRef::Principal(principal.principal_id.clone()),
            )
            .await
            .expect("turn start should persist");
        let persisted = turn::Entity::find_by_id(turn_id)
            .one(&crud_store.database_connection())
            .await
            .expect("recovery turn provenance query should succeed")
            .expect("recovery turn should exist");
        assert_eq!(
            persisted.initiated_by_actor_kind.as_deref(),
            Some("principal"),
            "resilience recovery fixtures must retain initiating authority"
        );
        assert_eq!(
            persisted.initiated_by_actor_id.as_deref(),
            Some(principal.principal_id.as_str())
        );
        let context = crate::authorization::ExecutionAuthorizationContext::for_test(
            principal.as_ref(),
            workspace_id,
            thread_id,
            &turn.permission_profile,
            None,
        );
        let encoded = context
            .to_persisted_json()
            .expect("recovery test execution authorization should serialize");
        assert!(
            crud_store
                .set_turn_execution_authorization_context(turn_id, encoded.as_str())
                .await
                .expect("recovery test execution authorization should persist")
        );
        crud_store
            .materialize_item_started(
                ItemStartedNotification {
                    workspace_id: workspace_id.to_owned(),
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    item: TurnItem::WebFetch {
                        id: item_id.to_owned(),
                        tool_name: "web_fetch".to_owned(),
                        arguments: serde_json::json!({"url": "https://example.com"}),
                        status: ToolCallStatus::InProgress,
                        recovery_policy,
                        output_policy: ToolOutputPolicySnapshot::for_tool_name("web_fetch"),
                        display: ToolDisplayPayload::Hidden,
                        storage: ToolStoragePayload::Metadata {
                            metadata: pioneer_protocol::ToolMetadata::from_json(
                                serde_json::json!({
                                    "url": "https://example.com"
                                }),
                            ),
                        },
                        recovery: None,
                        url: Some("https://example.com".to_owned()),
                        final_url: None,
                        status_code: None,
                        content_type: None,
                        extract_mode: None,
                        resolved_mode: None,
                        bytes_received: None,
                        elapsed_ms: None,
                        truncated: None,
                        title: None,
                        word_count: None,
                        links: Vec::new(),
                        success: None,
                        outcome: None,
                        observation: None,
                    },
                },
                timestamp + 1,
            )
            .await
            .expect("tool item should persist");
    }

    async fn persist_test_runtime_snapshot(
        crud_store: &CrudStore,
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
    ) {
        persist_test_runtime_snapshot_only(crud_store, workspace_id, thread_id, turn_id).await;
        persist_test_execution_security_snapshot(crud_store, thread_id, turn_id).await;
    }

    async fn persist_test_runtime_snapshot_only(
        crud_store: &CrudStore,
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
    ) {
        let mut workspace_skill_policies = HashMap::new();
        let writer_skill_id =
            pioneer_protocol::SkillId::new("WWWWWWWWWWWWWWWWWWWWW").expect("valid writer SkillId");
        workspace_skill_policies.insert(
            SkillPolicyKey::new(writer_skill_id.clone()),
            WorkspaceSkillPolicy {
                enabled: Some(true),
                allow_implicit_invocation: Some(false),
            },
        );
        let capabilities = vec![TurnCapability {
            id: format!("skill:{writer_skill_id}"),
            kind: TurnCapabilityKind::Skill {
                skill_id: writer_skill_id,
                pack_id: None,
            },
            label: Some("Writer".to_owned()),
        }];
        let resolved_artifacts = vec![ResolvedArtifactInput {
            artifact_id: "artifact_snapshot".to_owned(),
            version_id: Some("version_snapshot".to_owned()),
            content_type: InputContentType::File,
            attachment: MessageAttachment::from_path("/tmp/snapshot.txt", "text/plain"),
        }];
        let runtime_environment = HashMap::from([(
            "PIONEER_ARTIFACT_OUTPUT_DIR".to_owned(),
            "/tmp/pioneer-snapshot-output".to_owned(),
        )]);
        let history = vec![
            ChatMessage::user("previous user message"),
            ChatMessage::assistant("previous assistant message"),
        ];
        let input = vec![UserInput::Text {
            text: "run tool".to_owned(),
            text_elements: Vec::new(),
        }];
        let hook_runtime_context = AgentTurnHookRuntimeContext::task("task_snapshot");

        let snapshot = crate::turn_runtime_snapshot::new_turn_runtime_snapshot(
            thread_id,
            workspace_id,
            turn_id,
            ThreadMode::Agent,
            &hook_runtime_context,
            "test-model",
            "echo",
            None,
            &workspace_skill_policies,
            input.as_slice(),
            capabilities.as_slice(),
            resolved_artifacts.as_slice(),
            &runtime_environment,
            history.as_slice(),
            &[],
        )
        .expect("runtime snapshot should serialize");
        crud_store
            .upsert_turn_runtime_snapshot(snapshot)
            .await
            .expect("runtime snapshot should persist");
    }

    async fn persist_test_execution_security_snapshot(
        crud_store: &CrudStore,
        thread_id: &str,
        turn_id: &str,
    ) {
        let (_, turn) = crud_store
            .get_turn(thread_id, turn_id)
            .await
            .expect("turn should load for security snapshot")
            .expect("turn should exist for security snapshot");
        let snapshot = test_execution_security_snapshot(turn.permission_profile);
        crud_store
            .set_turn_execution_security_snapshot(turn_id, &snapshot)
            .await
            .expect("security snapshot should persist");
    }

    fn test_execution_security_snapshot(
        permission_profile: TurnPermissionProfileSnapshot,
    ) -> TurnExecutionSecuritySnapshot {
        let workspace_root = "/tmp/pioneer-recovery-security";
        TurnExecutionSecuritySnapshot::workspace_write(
            permission_profile,
            workspace_root,
            vec![TurnFilesystemSandboxEntry::workspace_root(
                TurnFilesystemAccess::Write,
                workspace_root,
            )],
            1_700_000_000_000,
        )
    }

    #[pioneer_postgres_test::postgres_test]
    async fn restored_recovery_turn_request_uses_runtime_snapshot() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let workspace_id = "ws_restore_snapshot";
        let thread_id = "thr_restore_snapshot";
        let turn_id = "turn_restore_snapshot";
        let permission_profile = TurnPermissionProfileSnapshot::from_mode(
            TurnPermissionMode::Supervised,
            TurnPermissionProfileSource::Composer,
        );
        materialize_turn_with_tool_item_and_permission_profile(
            crud_store.as_ref(),
            workspace_id,
            thread_id,
            turn_id,
            "tool_restore_snapshot",
            permission_profile.clone(),
            None,
        )
        .await;
        let skill_dir = std::env::temp_dir().join(format!("pioneer-recovery-skill-{turn_id}"));
        std::fs::create_dir_all(&skill_dir).expect("recovery skill directory should exist");
        std::fs::write(
            skill_dir.join("SKILL.md"),
            "---\nname: Writer\nslug: writer\ndescription: Recovery writer skill\n---\nWrite carefully.",
        )
        .expect("recovery skill package should exist");
        let writer_skill_id =
            pioneer_protocol::SkillId::new("WWWWWWWWWWWWWWWWWWWWW").expect("valid writer SkillId");
        let pack_id =
            pioneer_protocol::SkillPackId::new("PPPPPPPPPPPPPPPPPPPPP").expect("valid pack id");
        crud_store
            .insert_skill_pack_installation_with_children(
                &SkillPackInstallationRecord {
                    pack_id: pack_id.clone(),
                    name: "Recovery Pack".to_owned(),
                    scope_key: workspace_id.to_owned(),
                    source_kind: "user".to_owned(),
                    created_at_unix: 1,
                    updated_at_unix: 1,
                },
                &[SkillInstallationRecord {
                    skill_id: writer_skill_id.clone(),
                    owner: Some("tests".to_owned()),
                    slug: "writer".to_owned(),
                    version: None,
                    source_kind: "user".to_owned(),
                    scope_key: workspace_id.to_owned(),
                    source_ref: "test:recovery:writer".to_owned(),
                    install_path: skill_dir.display().to_string(),
                    trust_level: "verified".to_owned(),
                    fingerprint: "recovery-writer-fingerprint".to_owned(),
                    updated_at_unix: 1,
                    pack_id: Some(pack_id.clone()),
                    pack_member_key: Some("writer".to_owned()),
                }],
            )
            .await
            .expect("recovery skill installation should persist");
        persist_test_runtime_snapshot(crud_store.as_ref(), workspace_id, thread_id, turn_id).await;
        let stored_snapshot = crud_store
            .get_turn_runtime_snapshot(turn_id)
            .await
            .expect("runtime snapshot should query")
            .expect("runtime snapshot should exist");
        assert!(!stored_snapshot.capabilities_json.contains("packId"));
        assert!(!stored_snapshot.capabilities_json.contains("skillPack"));

        assert!(
            crud_store
                .update_skill_pack_installation_name(
                    workspace_id,
                    &pack_id,
                    "Renamed Recovery Pack",
                    2,
                )
                .await
                .expect("pack rename should succeed")
        );
        std::fs::write(
            skill_dir.join("SKILL.md"),
            "---\nname: Writer\nslug: writer\ndescription: Updated recovery writer skill\n---\nWrite with current content.",
        )
        .expect("updated recovery skill package should exist");
        assert!(
            crud_store
                .delete_skill_pack_installation_with_children(workspace_id, &pack_id)
                .await
                .expect("pack removal should succeed")
        );
        crud_store
            .insert_skill_installation(
                &SkillInstallationRecord {
                    skill_id: writer_skill_id.clone(),
                    owner: Some("tests".to_owned()),
                    slug: "writer".to_owned(),
                    version: None,
                    source_kind: "user".to_owned(),
                    scope_key: workspace_id.to_owned(),
                    source_ref: "test:recovery:writer-current".to_owned(),
                    install_path: skill_dir.display().to_string(),
                    trust_level: "verified".to_owned(),
                    fingerprint: "recovery-writer-current-fingerprint".to_owned(),
                    updated_at_unix: 3,
                    pack_id: None,
                    pack_member_key: None,
                },
                3,
            )
            .await
            .expect("retained SkillId should remain available independently of deleted parent");
        assert!(
            crud_store
                .find_skill_pack_installation(workspace_id, &pack_id)
                .await
                .expect("deleted parent lookup")
                .is_none()
        );

        let restored = coordinator
            .restored_recovery_turn_request(thread_id, turn_id, 1_700_000_000)
            .await
            .expect("restored request should load")
            .into_available()
            .expect("runtime snapshot should be restorable");

        assert_eq!(restored.turn_id, turn_id);
        assert_eq!(restored.execution_window_index, 2);
        assert_eq!(restored.provider_name, "echo");
        assert_eq!(
            restored.hook_runtime_context.task_id.as_deref(),
            Some("task_snapshot")
        );
        assert_eq!(restored.workspace_skill_policies.len(), 1);
        assert_eq!(restored.capabilities.len(), 1);
        let restored_skill_id = writer_skill_id;
        assert!(
            restored
                .workspace_skill_policies
                .contains_key(&SkillPolicyKey::new(restored_skill_id.clone()))
        );
        assert!(matches!(
            &restored.capabilities[0].kind,
            TurnCapabilityKind::Skill { skill_id, .. } if skill_id == &restored_skill_id
        ));
        assert_eq!(
            restored.capabilities[0].id,
            format!("skill:{restored_skill_id}")
        );
        let restored_skill = restored
            .skill_catalog
            .skills
            .iter()
            .find(|skill| skill.identity.skill_id == restored_skill_id)
            .expect("frozen SkillId should resolve without its former parent");
        assert_eq!(restored_skill.identity.owner.as_deref(), Some("tests"));
        assert_eq!(restored_skill.identity.slug, "writer");
        assert_eq!(
            restored_skill.instructions.body.trim(),
            "Write with current content."
        );
        assert_eq!(restored.resolved_artifacts.len(), 1);
        assert_eq!(
            restored
                .runtime_environment
                .get("PIONEER_ARTIFACT_OUTPUT_DIR")
                .map(String::as_str),
            Some("/tmp/pioneer-snapshot-output")
        );
        assert_eq!(restored.history.len(), 2);
        assert_eq!(restored.permission_profile, permission_profile);
        let security_snapshot = restored
            .execution_security_snapshot
            .expect("restored request should carry persisted security snapshot");
        assert_eq!(security_snapshot.permission_profile, permission_profile);
        assert_eq!(
            security_snapshot.sandbox.mode,
            TurnSandboxMode::WorkspaceWrite
        );
        assert!(
            crud_store
                .delete_skill_installation(&restored_skill_id)
                .await
                .expect("selected skill removal should succeed")
        );
        let restored_missing = coordinator
            .restored_recovery_turn_request(thread_id, turn_id, 1_700_000_001)
            .await
            .expect("missing-skill recovery request should load")
            .into_available()
            .expect("runtime snapshot remains the authoritative identity set");
        assert!(matches!(
            &restored_missing.capabilities[0].kind,
            TurnCapabilityKind::Skill { skill_id, .. } if skill_id == &restored_skill_id
        ));
        assert!(
            restored_missing
                .skill_catalog
                .skills
                .iter()
                .all(|skill| skill.identity.skill_id != restored_skill_id),
            "removed frozen child must remain missing instead of being replaced"
        );
        let _ = std::fs::remove_dir_all(skill_dir);
    }

    #[pioneer_postgres_test::postgres_test]
    async fn cli_runtime_recovery_routes_through_native_attempt_without_runtime_snapshot() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let workspace_id = "ws_cli_native_recovery";
        let thread_id = "thr_cli_native_recovery";
        let turn_id = "turn_cli_native_recovery";
        materialize_turn_with_tool_item(
            crud_store.as_ref(),
            workspace_id,
            thread_id,
            turn_id,
            "tool_cli_native_recovery",
            None,
        )
        .await;
        let timestamp = chrono::Utc::now().fixed_offset();
        crud_store
            .upsert_cli_runtime_turn_binding(NewCliRuntimeTurnBinding {
                turn_id: turn_id.to_owned(),
                thread_id: thread_id.to_owned(),
                continuation_thread_id: thread_id.to_owned(),
                workspace_id: workspace_id.to_owned(),
                runtime_id: "codex".to_owned(),
                runtime_kind: "codex".to_owned(),
                native_thread_id: "native-thread-cli-recovery".to_owned(),
                native_turn_id: Some("native-turn-cli-recovery-1".to_owned()),
                request_id: None,
                status: crate::cli_runtime::turn_binding::CLI_RUNTIME_TURN_STATUS_RUNNING
                    .to_owned(),
                model: Some("gpt-5".to_owned()),
                cwd: Some("/tmp/project".to_owned()),
                sandbox_json: None,
                approval_policy: Some("on-request".to_owned()),
                input_mapping_json: "{}".to_owned(),
                created_at: timestamp,
                updated_at: timestamp,
            })
            .await
            .expect("CLI runtime binding should persist");
        let first_window = crud_store
            .create_turn_execution_window(
                NewTurnExecutionWindowRecord {
                    workspace_id: workspace_id.to_owned(),
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    window_index: 1,
                    status: ExecutionWindowStatus::Running,
                    exhaustion_reason: None,
                    agent_round_count: 1,
                    tool_call_count: 1,
                    provider_token_count: 0,
                    metadata_json: serde_json::json!({"runtimeWindowId": "cli_window_1"}),
                    started_at: timestamp,
                },
                timestamp,
                timestamp,
            )
            .await
            .expect("initial CLI execution window should persist");
        assert!(
            crud_store
                .get_turn_runtime_snapshot(turn_id)
                .await
                .expect("runtime snapshot lookup should succeed")
                .is_none(),
            "CLI-backed turns must not require an API-agent runtime snapshot"
        );
        let job = coordinator
            .enqueue_runtime_failure_job(
                &RuntimeFailureCandidate {
                    turn_id: turn_id.to_owned(),
                    item_id: "runtime:runtime_failure".to_owned(),
                    item_type: TurnItemType::SystemEvent,
                    trigger: RecoveryTrigger::RuntimeFailure,
                    action: RecoveryAction::RestartTurn,
                    reason: "native CLI turn interrupted".to_owned(),
                    base_backoff_secs: 0,
                    max_attempts: 3,
                    max_wall_clock_secs: 180,
                    no_progress_limit: 3,
                    metadata: pioneer_protocol::ToolMetadata::default(),
                },
                1_700_000_010,
            )
            .await
            .expect("CLI runtime recovery job should enqueue")
            .into_job();

        let events = coordinator
            .run_ready_jobs(1_700_000_011, 1)
            .await
            .expect("CLI runtime recovery job should run");
        let [RecoveryCoordinatorEvent::CliRuntimeRetryAttemptRequested(request)] =
            events.as_slice()
        else {
            panic!("expected one CLI runtime recovery request, got {events:?}");
        };
        assert_eq!(request.job_id, job.id);
        assert_eq!(request.turn_id, turn_id);
        assert_eq!(request.attempt_number, 1);
        assert_eq!(request.execution_window_index, 2);
        assert_eq!(
            request.binding.native_thread_id,
            "native-thread-cli-recovery"
        );
        let active_job = crud_store
            .get_recovery_job(job.id.as_str())
            .await
            .expect("active recovery job should load")
            .expect("active recovery job should exist");
        assert_eq!(active_job.status, RecoveryJobStatus::Active);
        assert_eq!(
            active_job.active_attempt_id.as_deref(),
            Some(request.recovery_attempt_id.as_str())
        );
        let checkpointed = crud_store
            .get_turn_execution_window(first_window.id.as_str())
            .await
            .expect("first execution window should load")
            .expect("first execution window should exist");
        assert_eq!(checkpointed.status, ExecutionWindowStatus::Checkpointed);
        assert_eq!(
            checkpointed
                .metadata_json
                .get("interruptedBy")
                .and_then(serde_json::Value::as_str),
            Some("cli_runtime_recovery")
        );
        assert_eq!(
            crud_store
                .list_turn_execution_checkpoints_for_window(first_window.id.as_str())
                .await
                .expect("CLI recovery checkpoint should load")
                .len(),
            1
        );

        let failure_events = coordinator
            .record_cli_runtime_attempt_failure(
                request.job_id.as_str(),
                request.recovery_attempt_id.as_str(),
                "replacement native turn disconnected".to_owned(),
                1_700_000_012,
                None,
            )
            .await
            .expect("native CLI recovery failure should return to coordinator policy");
        assert!(matches!(
            failure_events.as_slice(),
            [RecoveryCoordinatorEvent::RetryScheduled { .. }]
        ));
        let pending_job = crud_store
            .get_recovery_job(request.job_id.as_str())
            .await
            .expect("retrying recovery job should load")
            .expect("retrying recovery job should exist");
        assert_eq!(pending_job.status, RecoveryJobStatus::Pending);
        assert_eq!(pending_job.run_count, 1);
    }

    #[pioneer_postgres_test::postgres_test]
    async fn legacy_cli_recovery_backfills_window_one_before_opening_window_two() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let workspace_id = "ws_cli_legacy_window";
        let thread_id = "thr_cli_legacy_window";
        let turn_id = "turn_cli_legacy_window";
        materialize_turn_with_tool_item(
            crud_store.as_ref(),
            workspace_id,
            thread_id,
            turn_id,
            "tool_cli_legacy_window",
            None,
        )
        .await;
        let timestamp = chrono::Utc::now().fixed_offset();
        crud_store
            .upsert_cli_runtime_turn_binding(NewCliRuntimeTurnBinding {
                turn_id: turn_id.to_owned(),
                thread_id: thread_id.to_owned(),
                continuation_thread_id: thread_id.to_owned(),
                workspace_id: workspace_id.to_owned(),
                runtime_id: "codex".to_owned(),
                runtime_kind: "codex".to_owned(),
                native_thread_id: "native-thread-cli-legacy".to_owned(),
                native_turn_id: Some("native-turn-cli-legacy".to_owned()),
                request_id: None,
                status: crate::cli_runtime::turn_binding::CLI_RUNTIME_TURN_STATUS_RUNNING
                    .to_owned(),
                model: Some("gpt-5".to_owned()),
                cwd: Some("/tmp/project".to_owned()),
                sandbox_json: None,
                approval_policy: Some("on-request".to_owned()),
                input_mapping_json: "{}".to_owned(),
                created_at: timestamp,
                updated_at: timestamp,
            })
            .await
            .expect("legacy CLI binding should persist");

        let admission = coordinator
            .prepare_recovery_execution_window(
                turn_id,
                1_700_000_010,
                "cli_runtime_recovery",
                "legacy native CLI turn was replaced",
            )
            .await
            .expect("legacy CLI recovery window should be prepared");

        assert_eq!(
            admission,
            super::ExecutionWindowContinuationAdmission::Open { window_index: 2 }
        );
        let windows = crud_store
            .list_turn_execution_windows(turn_id)
            .await
            .expect("backfilled execution window should load");
        assert_eq!(windows.len(), 1);
        assert_eq!(windows[0].window_index, 1);
        assert_eq!(windows[0].status, ExecutionWindowStatus::Checkpointed);
        assert_eq!(
            windows[0]
                .metadata_json
                .get("recoveredFromMissingWindow")
                .and_then(serde_json::Value::as_bool),
            Some(true)
        );
        assert_eq!(
            crud_store
                .list_turn_execution_checkpoints_for_window(windows[0].id.as_str())
                .await
                .expect("backfilled CLI recovery checkpoint should load")
                .len(),
            1
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn cli_recovery_checkpoint_counts_progress_only_in_the_current_window() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let workspace_id = "ws_cli_current_window_progress";
        let thread_id = "thr_cli_current_window_progress";
        let turn_id = "turn_cli_current_window_progress";
        materialize_turn_with_tool_item(
            crud_store.as_ref(),
            workspace_id,
            thread_id,
            turn_id,
            "tool_before_current_window",
            None,
        )
        .await;
        let timestamp = chrono::Utc::now().fixed_offset();
        crud_store
            .upsert_cli_runtime_turn_binding(NewCliRuntimeTurnBinding {
                turn_id: turn_id.to_owned(),
                thread_id: thread_id.to_owned(),
                continuation_thread_id: thread_id.to_owned(),
                workspace_id: workspace_id.to_owned(),
                runtime_id: "claude".to_owned(),
                runtime_kind: "claude".to_owned(),
                native_thread_id: "native-thread-current-window".to_owned(),
                native_turn_id: Some("native-turn-current-window".to_owned()),
                request_id: None,
                status: crate::cli_runtime::turn_binding::CLI_RUNTIME_TURN_STATUS_RUNNING
                    .to_owned(),
                model: Some("claude-sonnet".to_owned()),
                cwd: Some("/tmp/project".to_owned()),
                sandbox_json: None,
                approval_policy: Some("on-request".to_owned()),
                input_mapping_json: "{}".to_owned(),
                created_at: timestamp,
                updated_at: timestamp,
            })
            .await
            .expect("CLI runtime binding should persist");
        crud_store
            .create_turn_execution_window(
                NewTurnExecutionWindowRecord {
                    workspace_id: workspace_id.to_owned(),
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    window_index: 1,
                    status: ExecutionWindowStatus::Checkpointed,
                    exhaustion_reason: Some(
                        ExecutionWindowExhaustionReason::MaxWallClockMsPerWindow,
                    ),
                    agent_round_count: 5,
                    tool_call_count: 7,
                    provider_token_count: 100,
                    metadata_json: serde_json::json!({}),
                    started_at: timestamp - chrono::Duration::hours(1),
                },
                timestamp,
                timestamp,
            )
            .await
            .expect("prior progress window should persist");
        let current = crud_store
            .create_turn_execution_window(
                NewTurnExecutionWindowRecord {
                    workspace_id: workspace_id.to_owned(),
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    window_index: 2,
                    status: ExecutionWindowStatus::Running,
                    exhaustion_reason: None,
                    agent_round_count: 0,
                    tool_call_count: 0,
                    provider_token_count: 0,
                    metadata_json: serde_json::json!({}),
                    started_at: timestamp + chrono::Duration::seconds(1),
                },
                timestamp,
                timestamp,
            )
            .await
            .expect("current empty window should persist");

        assert_eq!(
            coordinator
                .prepare_recovery_execution_window(
                    turn_id,
                    timestamp.timestamp().saturating_add(2),
                    "cli_runtime_recovery",
                    "runtime exited before producing progress",
                )
                .await
                .expect("current CLI window should checkpoint"),
            super::ExecutionWindowContinuationAdmission::Open { window_index: 3 }
        );

        let current = crud_store
            .get_turn_execution_window(current.id.as_str())
            .await
            .expect("current window should load")
            .expect("current window should exist");
        assert_eq!(current.status, ExecutionWindowStatus::Checkpointed);
        assert_eq!(current.agent_round_count, 0);
        assert_eq!(current.tool_call_count, 0);
        let usage = crud_store
            .aggregate_turn_execution_window_usage(turn_id)
            .await
            .expect("window usage should aggregate");
        assert_eq!(usage.total_agent_rounds, 5);
        assert_eq!(usage.total_tool_calls, 7);
        assert_eq!(usage.consecutive_no_progress_windows, 1);
    }

    #[pioneer_postgres_test::postgres_test]
    async fn virtual_week_with_causal_progress_survives_windows_and_coordinator_restart() {
        let (crud_store, agent_manager, coordinator) = setup_coordinator_with_agent().await;
        let timestamp = chrono::DateTime::from_timestamp(1_700_000_000, 0)
            .expect("fixed virtual-week timestamp should be valid")
            .fixed_offset();
        let turn_id = "turn_virtual_week_progress";
        let virtual_week_windows = 7 * 24;
        for window_index in 1..=virtual_week_windows {
            let window_started_at = timestamp + chrono::Duration::hours(i64::from(window_index));
            crud_store
                .create_turn_execution_window(
                    NewTurnExecutionWindowRecord {
                        workspace_id: "ws_virtual_week_progress".to_owned(),
                        thread_id: "thr_virtual_week_progress".to_owned(),
                        turn_id: turn_id.to_owned(),
                        window_index,
                        status: ExecutionWindowStatus::Checkpointed,
                        exhaustion_reason: Some(
                            ExecutionWindowExhaustionReason::MaxWallClockMsPerWindow,
                        ),
                        agent_round_count: 1,
                        tool_call_count: 1,
                        provider_token_count: 10,
                        metadata_json: serde_json::json!({
                            "runtimeWindowId": format!("{turn_id}:window:{window_index}"),
                        }),
                        started_at: window_started_at,
                    },
                    window_started_at,
                    window_started_at,
                )
                .await
                .expect("healthy execution window should persist");
        }

        drop(coordinator);
        let restarted = RecoveryCoordinator::new(
            crud_store.clone(),
            agent_manager,
            Arc::new(ProviderRegistry::with_provider(
                "echo",
                Arc::new(EchoProvider::new()),
            )),
            RecoveryPolicyRegistry::default(),
            test_tool_loop_config().normalized(),
        );

        assert_eq!(
            restarted
                .execution_window_continuation_admission_for_turn(turn_id, None)
                .await
                .expect("a virtual week of durable causal progress should survive restart"),
            super::ExecutionWindowContinuationAdmission::Open {
                window_index: virtual_week_windows + 1,
            }
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn persisted_no_progress_windows_trip_recovery_circuit_breaker_after_coordinator_restart()
    {
        let (crud_store, agent_manager, coordinator) = setup_coordinator_with_agent().await;
        let timestamp = chrono::Utc::now().fixed_offset();
        let turn_id = "turn_recovery_no_progress";
        for window_index in 1..=3 {
            crud_store
                .create_turn_execution_window(
                    NewTurnExecutionWindowRecord {
                        workspace_id: "ws_recovery_no_progress".to_owned(),
                        thread_id: "thr_recovery_no_progress".to_owned(),
                        turn_id: turn_id.to_owned(),
                        window_index,
                        status: ExecutionWindowStatus::Interrupted,
                        exhaustion_reason: Some(
                            ExecutionWindowExhaustionReason::RuntimeShutdownContinuation,
                        ),
                        agent_round_count: 0,
                        tool_call_count: 0,
                        provider_token_count: 0,
                        metadata_json: serde_json::json!({
                            "interruptedBy": "cli_runtime_recovery",
                            "terminalReason": "native runtime exited before producing output",
                        }),
                        started_at: timestamp,
                    },
                    timestamp,
                    timestamp,
                )
                .await
                .expect("no-progress execution window should persist");
        }

        drop(coordinator);
        let restarted = RecoveryCoordinator::new(
            crud_store.clone(),
            agent_manager,
            Arc::new(ProviderRegistry::with_provider(
                "echo",
                Arc::new(EchoProvider::new()),
            )),
            RecoveryPolicyRegistry::default(),
            test_tool_loop_config().normalized(),
        );

        let admission = restarted
            .execution_window_continuation_admission_for_turn(turn_id, None)
            .await
            .expect("no-progress admission should be evaluated");
        assert!(matches!(
            admission,
            super::ExecutionWindowContinuationAdmission::Block {
                total_windows: 3,
                stop_reason: Some(pioneer_protocol::RecoveryStopReason::NoProgress),
                ref reason,
            } if reason.contains("max_consecutive_no_progress_windows")
        ));
    }

    #[pioneer_postgres_test::postgres_test]
    async fn durable_progress_resets_persisted_recovery_circuit_breaker() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let timestamp = chrono::Utc::now().fixed_offset();
        let turn_id = "turn_recovery_progress_reset";
        for window_index in 1..=2 {
            crud_store
                .create_turn_execution_window(
                    NewTurnExecutionWindowRecord {
                        workspace_id: "ws_recovery_progress_reset".to_owned(),
                        thread_id: "thr_recovery_progress_reset".to_owned(),
                        turn_id: turn_id.to_owned(),
                        window_index,
                        status: ExecutionWindowStatus::Interrupted,
                        exhaustion_reason: Some(
                            ExecutionWindowExhaustionReason::ProviderFailureContinuation,
                        ),
                        agent_round_count: 0,
                        tool_call_count: 0,
                        provider_token_count: 0,
                        metadata_json: serde_json::json!({}),
                        started_at: timestamp,
                    },
                    timestamp,
                    timestamp,
                )
                .await
                .expect("no-progress execution window should persist");
        }
        crud_store
            .create_turn_execution_window(
                NewTurnExecutionWindowRecord {
                    workspace_id: "ws_recovery_progress_reset".to_owned(),
                    thread_id: "thr_recovery_progress_reset".to_owned(),
                    turn_id: turn_id.to_owned(),
                    window_index: 3,
                    status: ExecutionWindowStatus::Interrupted,
                    exhaustion_reason: Some(
                        ExecutionWindowExhaustionReason::RuntimeShutdownContinuation,
                    ),
                    agent_round_count: 1,
                    tool_call_count: 0,
                    provider_token_count: 10,
                    metadata_json: serde_json::json!({}),
                    started_at: timestamp,
                },
                timestamp,
                timestamp,
            )
            .await
            .expect("progress execution window should persist");

        assert_eq!(
            coordinator
                .execution_window_continuation_admission_for_turn(turn_id, None)
                .await
                .expect("progress should reset the recovery circuit breaker"),
            super::ExecutionWindowContinuationAdmission::Open { window_index: 4 }
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn cli_runtime_recovery_blocks_before_exceeding_the_shared_window_limit() {
        let mut tool_loop_config = test_tool_loop_config();
        tool_loop_config
            .execution_windows
            .total
            .max_windows_per_turn = Some(1);
        let (crud_store, _agent_manager, coordinator) =
            setup_coordinator_with_tool_loop_config(tool_loop_config).await;
        let workspace_id = "ws_cli_window_limit";
        let thread_id = "thr_cli_window_limit";
        let turn_id = "turn_cli_window_limit";
        materialize_turn_with_tool_item(
            crud_store.as_ref(),
            workspace_id,
            thread_id,
            turn_id,
            "tool_cli_window_limit",
            None,
        )
        .await;
        let timestamp = chrono::Utc::now().fixed_offset();
        crud_store
            .upsert_cli_runtime_turn_binding(NewCliRuntimeTurnBinding {
                turn_id: turn_id.to_owned(),
                thread_id: thread_id.to_owned(),
                continuation_thread_id: thread_id.to_owned(),
                workspace_id: workspace_id.to_owned(),
                runtime_id: "codex".to_owned(),
                runtime_kind: "codex".to_owned(),
                native_thread_id: "native-thread-cli-window-limit".to_owned(),
                native_turn_id: Some("native-turn-cli-window-limit".to_owned()),
                request_id: None,
                status: crate::cli_runtime::turn_binding::CLI_RUNTIME_TURN_STATUS_RUNNING
                    .to_owned(),
                model: Some("gpt-5".to_owned()),
                cwd: Some("/tmp/project".to_owned()),
                sandbox_json: None,
                approval_policy: Some("on-request".to_owned()),
                input_mapping_json: "{}".to_owned(),
                created_at: timestamp,
                updated_at: timestamp,
            })
            .await
            .expect("CLI runtime binding should persist");
        let first_window = crud_store
            .create_turn_execution_window(
                NewTurnExecutionWindowRecord {
                    workspace_id: workspace_id.to_owned(),
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    window_index: 1,
                    status: ExecutionWindowStatus::Running,
                    exhaustion_reason: None,
                    agent_round_count: 1,
                    tool_call_count: 0,
                    provider_token_count: 0,
                    metadata_json: serde_json::json!({"runtimeWindowId": "cli_window_1"}),
                    started_at: timestamp,
                },
                timestamp,
                timestamp,
            )
            .await
            .expect("initial CLI execution window should persist");
        let job = coordinator
            .enqueue_runtime_failure_job(
                &RuntimeFailureCandidate {
                    turn_id: turn_id.to_owned(),
                    item_id: "runtime:cli_window_limit".to_owned(),
                    item_type: TurnItemType::SystemEvent,
                    trigger: RecoveryTrigger::RuntimeFailure,
                    action: RecoveryAction::RestartTurn,
                    reason: "native CLI turn interrupted".to_owned(),
                    base_backoff_secs: 0,
                    max_attempts: 3,
                    max_wall_clock_secs: 180,
                    no_progress_limit: 3,
                    metadata: pioneer_protocol::ToolMetadata::default(),
                },
                1_700_000_010,
            )
            .await
            .expect("CLI runtime recovery job should enqueue")
            .into_job();

        let events = coordinator
            .run_ready_jobs(1_700_000_011, 1)
            .await
            .expect("CLI runtime recovery limit should be evaluated");

        assert!(matches!(
            events.as_slice(),
            [RecoveryCoordinatorEvent::RecoveryBlocked {
                job_id,
                turn_id: event_turn_id,
                reason,
            }] if job_id == &job.id
                && event_turn_id == turn_id
                && reason.contains("limit=1, observed=1")
        ));
        let blocked_job = crud_store
            .get_recovery_job(job.id.as_str())
            .await
            .expect("blocked recovery job should load")
            .expect("blocked recovery job should exist");
        assert_eq!(blocked_job.status, RecoveryJobStatus::Blocked);
        let checkpointed_window = crud_store
            .get_turn_execution_window(first_window.id.as_str())
            .await
            .expect("first window should load")
            .expect("first window should exist");
        assert_eq!(
            checkpointed_window.status,
            ExecutionWindowStatus::Checkpointed
        );
        assert_eq!(
            crud_store
                .list_turn_execution_windows(turn_id)
                .await
                .expect("execution windows should load")
                .len(),
            1
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn native_recovery_blocks_before_exceeding_the_shared_window_limit() {
        let mut tool_loop_config = test_tool_loop_config();
        tool_loop_config
            .execution_windows
            .total
            .max_windows_per_turn = Some(1);
        let (crud_store, _agent_manager, coordinator) =
            setup_coordinator_with_tool_loop_config(tool_loop_config).await;
        let workspace_id = "ws_native_window_limit";
        let thread_id = "thr_native_window_limit";
        let turn_id = "turn_native_window_limit";
        materialize_turn_with_tool_item(
            crud_store.as_ref(),
            workspace_id,
            thread_id,
            turn_id,
            "tool_native_window_limit",
            None,
        )
        .await;
        persist_test_runtime_snapshot(crud_store.as_ref(), workspace_id, thread_id, turn_id).await;
        let timestamp = chrono::Utc::now().fixed_offset();
        let first_window = crud_store
            .create_turn_execution_window(
                NewTurnExecutionWindowRecord {
                    workspace_id: workspace_id.to_owned(),
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    window_index: 1,
                    status: ExecutionWindowStatus::Running,
                    exhaustion_reason: None,
                    agent_round_count: 1,
                    tool_call_count: 1,
                    provider_token_count: 0,
                    metadata_json: serde_json::json!({"runtimeWindowId": "native_window_1"}),
                    started_at: timestamp,
                },
                timestamp,
                timestamp,
            )
            .await
            .expect("initial native execution window should persist");
        let job = coordinator
            .enqueue_runtime_failure_job(
                &RuntimeFailureCandidate {
                    turn_id: turn_id.to_owned(),
                    item_id: "runtime:native_window_limit".to_owned(),
                    item_type: TurnItemType::SystemEvent,
                    trigger: RecoveryTrigger::RuntimeFailure,
                    action: RecoveryAction::RestartTurn,
                    reason: "native API turn interrupted".to_owned(),
                    base_backoff_secs: 0,
                    max_attempts: 3,
                    max_wall_clock_secs: 180,
                    no_progress_limit: 3,
                    metadata: pioneer_protocol::ToolMetadata::default(),
                },
                1_700_000_010,
            )
            .await
            .expect("native recovery job should enqueue")
            .into_job();

        let events = coordinator
            .run_ready_jobs(1_700_000_011, 1)
            .await
            .expect("native recovery limit should be evaluated");

        assert!(matches!(
            events.as_slice(),
            [RecoveryCoordinatorEvent::RecoveryBlocked {
                job_id,
                turn_id: event_turn_id,
                reason,
            }] if job_id == &job.id
                && event_turn_id == turn_id
                && reason.contains("limit=1, observed=1")
        ));
        let checkpointed_window = crud_store
            .get_turn_execution_window(first_window.id.as_str())
            .await
            .expect("first window should load")
            .expect("first window should exist");
        assert_eq!(
            checkpointed_window.status,
            ExecutionWindowStatus::Checkpointed
        );
        assert_eq!(
            crud_store
                .list_turn_execution_windows(turn_id)
                .await
                .expect("execution windows should load")
                .len(),
            1
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn restored_recovery_turn_request_checkpoints_stale_window_and_advances_index() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let workspace_id = "ws_restore_running_window";
        let thread_id = "thr_restore_running_window";
        let turn_id = "turn_restore_running_window";
        materialize_turn_with_tool_item(
            crud_store.as_ref(),
            workspace_id,
            thread_id,
            turn_id,
            "tool_restore_running_window",
            None,
        )
        .await;
        persist_test_runtime_snapshot(crud_store.as_ref(), workspace_id, thread_id, turn_id).await;

        let timestamp = chrono::Utc::now().fixed_offset();
        let window = crud_store
            .create_turn_execution_window(
                NewTurnExecutionWindowRecord {
                    workspace_id: workspace_id.to_owned(),
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    window_index: 1,
                    status: ExecutionWindowStatus::Running,
                    exhaustion_reason: None,
                    agent_round_count: 1,
                    tool_call_count: 1,
                    provider_token_count: 0,
                    metadata_json: serde_json::json!({"runtimeWindowId": "stale_window_1"}),
                    started_at: timestamp,
                },
                timestamp,
                timestamp,
            )
            .await
            .expect("running window should persist");

        let restored = coordinator
            .restored_recovery_turn_request(thread_id, turn_id, 1_700_000_010)
            .await
            .expect("restored request should load")
            .into_available()
            .expect("runtime snapshot should be restorable");
        assert_eq!(restored.execution_window_index, 2);

        let checkpointed = crud_store
            .get_turn_execution_window(window.id.as_str())
            .await
            .expect("window read should succeed")
            .expect("window should exist");
        assert_eq!(checkpointed.status, ExecutionWindowStatus::Checkpointed);
        assert_eq!(
            checkpointed.exhaustion_reason,
            Some(ExecutionWindowExhaustionReason::RuntimeShutdownContinuation)
        );
        assert_eq!(
            checkpointed
                .metadata_json
                .get("interruptedBy")
                .and_then(serde_json::Value::as_str),
            Some("startup_recovery")
        );
        let checkpoints = crud_store
            .list_turn_execution_checkpoints_for_window(window.id.as_str())
            .await
            .expect("startup checkpoint should load");
        assert_eq!(checkpoints.len(), 1);
        assert_eq!(
            checkpoints[0].checkpoint_kind,
            TurnExecutionCheckpointKind::StartupRecovery
        );
        let payload: pioneer_protocol::ExecutionCheckpointPayload =
            serde_json::from_value(checkpoints[0].payload_json.clone())
                .expect("startup checkpoint payload should decode");
        assert_eq!(
            payload.window.exhaustion_reason,
            Some(ExecutionWindowExhaustionReason::RuntimeShutdownContinuation)
        );
        assert_eq!(payload.provider_budget.exhausted_limit, None);
        assert_eq!(payload.provider_budget.exhausted_observed, None);
    }

    #[pioneer_postgres_test::postgres_test]
    async fn startup_recovery_refuses_to_create_a_window_past_the_shared_limit() {
        let mut tool_loop_config = test_tool_loop_config();
        tool_loop_config
            .execution_windows
            .total
            .max_windows_per_turn = Some(1);
        let (crud_store, _agent_manager, coordinator) =
            setup_coordinator_with_tool_loop_config(tool_loop_config).await;
        let workspace_id = "ws_startup_window_limit";
        let thread_id = "thr_startup_window_limit";
        let turn_id = "turn_startup_window_limit";
        materialize_turn_with_tool_item(
            crud_store.as_ref(),
            workspace_id,
            thread_id,
            turn_id,
            "tool_startup_window_limit",
            None,
        )
        .await;
        persist_test_runtime_snapshot(crud_store.as_ref(), workspace_id, thread_id, turn_id).await;
        let timestamp = chrono::Utc::now().fixed_offset();
        crud_store
            .create_turn_execution_window(
                NewTurnExecutionWindowRecord {
                    workspace_id: workspace_id.to_owned(),
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    window_index: 1,
                    status: ExecutionWindowStatus::Running,
                    exhaustion_reason: None,
                    agent_round_count: 1,
                    tool_call_count: 0,
                    provider_token_count: 0,
                    metadata_json: serde_json::json!({"runtimeWindowId": "startup_window_1"}),
                    started_at: timestamp,
                },
                timestamp,
                timestamp,
            )
            .await
            .expect("initial startup execution window should persist");

        let restored = coordinator
            .restored_recovery_turn_request(thread_id, turn_id, 1_700_000_010)
            .await
            .expect("startup recovery lookup should succeed");

        assert!(matches!(
            restored,
            super::RestoredRecoveryTurnRequestLookup::Unavailable(
                super::RestoredRecoveryTurnUnavailable::ExecutionWindowContinuationBlocked {
                    ref reason,
                    ..
                }
            ) if reason.contains("limit=1, observed=1")
        ));
        assert_eq!(
            crud_store
                .list_turn_execution_windows(turn_id)
                .await
                .expect("execution windows should load")
                .len(),
            1
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn runtime_recovery_checkpoints_running_window_before_restart() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let workspace_id = "ws_runtime_checkpoint";
        let thread_id = "thr_runtime_checkpoint";
        let turn_id = "turn_runtime_checkpoint";
        materialize_turn_with_tool_item(
            crud_store.as_ref(),
            workspace_id,
            thread_id,
            turn_id,
            "tool_runtime_checkpoint",
            None,
        )
        .await;
        persist_test_runtime_snapshot(crud_store.as_ref(), workspace_id, thread_id, turn_id).await;

        let timestamp = chrono::Utc::now().fixed_offset();
        let window = crud_store
            .create_turn_execution_window(
                NewTurnExecutionWindowRecord {
                    workspace_id: workspace_id.to_owned(),
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    window_index: 1,
                    status: ExecutionWindowStatus::Running,
                    exhaustion_reason: None,
                    agent_round_count: 0,
                    tool_call_count: 0,
                    provider_token_count: 0,
                    metadata_json: serde_json::json!({"runtimeWindowId": "runtime_window_1"}),
                    started_at: timestamp,
                },
                timestamp,
                timestamp,
            )
            .await
            .expect("running window should persist");
        let job = coordinator
            .enqueue_runtime_failure_job(
                &RuntimeFailureCandidate {
                    turn_id: turn_id.to_owned(),
                    item_id: "runtime:panic".to_owned(),
                    item_type: TurnItemType::SystemEvent,
                    trigger: RecoveryTrigger::RuntimeFailure,
                    action: RecoveryAction::RestartTurn,
                    reason: "agent turn task panicked".to_owned(),
                    base_backoff_secs: 0,
                    max_attempts: 3,
                    max_wall_clock_secs: 180,
                    no_progress_limit: 3,
                    metadata: pioneer_protocol::ToolMetadata::default(),
                },
                timestamp.timestamp(),
            )
            .await
            .expect("runtime recovery job should enqueue")
            .into_job();

        let context = coordinator
            .prepare_execution_checkpoint_for_recovery(
                workspace_id,
                thread_id,
                &job,
                timestamp.timestamp().saturating_add(1),
            )
            .await
            .expect("runtime checkpoint preparation should succeed")
            .expect("runtime recovery should receive a checkpoint");
        assert_eq!(context.window_id, "runtime_window_1");
        assert_eq!(context.window_index, 1);
        assert_eq!(context.next_window_index(), 2);
        assert_eq!(context.checkpoint_kind, "window_exhausted");
        assert_eq!(
            context.payload.window.exhaustion_reason,
            Some(ExecutionWindowExhaustionReason::RuntimeShutdownContinuation)
        );

        let checkpointed = crud_store
            .get_turn_execution_window(window.id.as_str())
            .await
            .expect("window read should succeed")
            .expect("window should exist");
        assert_eq!(checkpointed.status, ExecutionWindowStatus::Checkpointed);
        assert_eq!(
            checkpointed
                .metadata_json
                .get("interruptedBy")
                .and_then(serde_json::Value::as_str),
            Some("runtime_failure_recovery")
        );
        let checkpoints = crud_store
            .list_turn_execution_checkpoints_for_window(window.id.as_str())
            .await
            .expect("runtime checkpoint should load");
        assert_eq!(checkpoints.len(), 1);
        assert_eq!(
            checkpoints[0].checkpoint_kind,
            TurnExecutionCheckpointKind::WindowExhausted
        );

        let second_timestamp = timestamp + chrono::Duration::seconds(2);
        let second_window = crud_store
            .create_turn_execution_window(
                NewTurnExecutionWindowRecord {
                    workspace_id: workspace_id.to_owned(),
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    window_index: 2,
                    status: ExecutionWindowStatus::Running,
                    exhaustion_reason: None,
                    agent_round_count: 0,
                    tool_call_count: 0,
                    provider_token_count: 0,
                    metadata_json: serde_json::json!({"runtimeWindowId": "runtime_window_2"}),
                    started_at: second_timestamp,
                },
                second_timestamp,
                second_timestamp,
            )
            .await
            .expect("second running window should persist");
        let second_context = coordinator
            .prepare_execution_checkpoint_for_recovery(
                workspace_id,
                thread_id,
                &job,
                second_timestamp.timestamp().saturating_add(1),
            )
            .await
            .expect("second runtime checkpoint preparation should succeed")
            .expect("second runtime recovery should receive the current checkpoint");
        assert_eq!(second_context.window_id, "runtime_window_2");
        assert_eq!(second_context.window_index, 2);
        assert_eq!(second_context.next_window_index(), 3);
        assert_eq!(
            crud_store
                .get_turn_execution_window(second_window.id.as_str())
                .await
                .expect("second window read should succeed")
                .expect("second window should exist")
                .status,
            ExecutionWindowStatus::Checkpointed
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn restored_recovery_turn_request_does_not_close_stale_window_for_invalid_snapshot() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let workspace_id = "ws_restore_invalid_snapshot";
        let thread_id = "thr_restore_invalid_snapshot";
        let turn_id = "turn_restore_invalid_snapshot";
        materialize_turn_with_tool_item(
            crud_store.as_ref(),
            workspace_id,
            thread_id,
            turn_id,
            "tool_restore_invalid_snapshot",
            None,
        )
        .await;

        let timestamp = chrono::Utc::now().fixed_offset();
        crud_store
            .upsert_turn_runtime_snapshot(NewTurnRuntimeSnapshot {
                turn_id: turn_id.to_owned(),
                thread_id: thread_id.to_owned(),
                workspace_id: workspace_id.to_owned(),
                mode: pioneer_protocol::ThreadMode::Agent,
                model: "test-model".to_owned(),
                provider_name: "echo".to_owned(),
                reasoning_effort: None,
                agent_skill_versions_json: None,
                hook_runtime_context_json: "{}".to_owned(),
                workspace_skill_policies_json: "[]".to_owned(),
                input_json: r#"{"invalid":"expected a list"}"#.to_owned(),
                capabilities_json: "[]".to_owned(),
                resolved_artifacts_json: "[]".to_owned(),
                runtime_environment_json: "{}".to_owned(),
                history_json: "[]".to_owned(),
                created_at: timestamp,
                updated_at: timestamp,
            })
            .await
            .expect("invalid runtime snapshot should persist");
        persist_test_execution_security_snapshot(crud_store.as_ref(), thread_id, turn_id).await;
        let window = crud_store
            .create_turn_execution_window(
                NewTurnExecutionWindowRecord {
                    workspace_id: workspace_id.to_owned(),
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    window_index: 1,
                    status: ExecutionWindowStatus::Running,
                    exhaustion_reason: None,
                    agent_round_count: 1,
                    tool_call_count: 1,
                    provider_token_count: 0,
                    metadata_json: serde_json::json!({"runtimeWindowId": "stale_window_1"}),
                    started_at: timestamp,
                },
                timestamp,
                timestamp,
            )
            .await
            .expect("running window should persist");

        let lookup = coordinator
            .restored_recovery_turn_request(thread_id, turn_id, 1_700_000_010)
            .await
            .expect("restored request lookup should evaluate");
        assert!(matches!(
            lookup,
            super::RestoredRecoveryTurnRequestLookup::Unavailable(
                super::RestoredRecoveryTurnUnavailable::SnapshotInvalid { .. }
            )
        ));

        let still_running = crud_store
            .get_turn_execution_window(window.id.as_str())
            .await
            .expect("window read should succeed")
            .expect("window should exist");
        assert_eq!(still_running.status, ExecutionWindowStatus::Running);
    }

    #[pioneer_postgres_test::postgres_test]
    async fn restored_recovery_turn_request_rejects_missing_security_snapshot() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let workspace_id = "ws_restore_missing_security";
        let thread_id = "thr_restore_missing_security";
        let turn_id = "turn_restore_missing_security";
        materialize_turn_with_tool_item(
            crud_store.as_ref(),
            workspace_id,
            thread_id,
            turn_id,
            "tool_restore_missing_security",
            None,
        )
        .await;
        persist_test_runtime_snapshot_only(crud_store.as_ref(), workspace_id, thread_id, turn_id)
            .await;

        let timestamp = chrono::Utc::now().fixed_offset();
        let window = crud_store
            .create_turn_execution_window(
                NewTurnExecutionWindowRecord {
                    workspace_id: workspace_id.to_owned(),
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    window_index: 1,
                    status: ExecutionWindowStatus::Running,
                    exhaustion_reason: None,
                    agent_round_count: 1,
                    tool_call_count: 1,
                    provider_token_count: 0,
                    metadata_json: serde_json::json!({"runtimeWindowId": "stale_window_1"}),
                    started_at: timestamp,
                },
                timestamp,
                timestamp,
            )
            .await
            .expect("running window should persist");

        let lookup = coordinator
            .restored_recovery_turn_request(thread_id, turn_id, 1_700_000_010)
            .await
            .expect("restored request lookup should evaluate");
        assert!(matches!(
            lookup,
            super::RestoredRecoveryTurnRequestLookup::Unavailable(
                super::RestoredRecoveryTurnUnavailable::MissingExecutionSecuritySnapshot
            )
        ));

        let still_running = crud_store
            .get_turn_execution_window(window.id.as_str())
            .await
            .expect("window read should succeed")
            .expect("window should exist");
        assert_eq!(still_running.status, ExecutionWindowStatus::Running);
    }

    #[pioneer_postgres_test::postgres_test]
    async fn tool_item_recovery_restores_turn_from_runtime_snapshot_when_loop_missing() {
        let (crud_store, _agent_manager, coordinator) = setup_coordinator_with_agent().await;
        let workspace_id = "ws_tool_restore";
        let thread_id = "thr_tool_restore";
        let turn_id = "turn_tool_restore";
        let item_id = "tool_restore";
        materialize_turn_with_tool_item(
            crud_store.as_ref(),
            workspace_id,
            thread_id,
            turn_id,
            item_id,
            None,
        )
        .await;
        persist_test_runtime_snapshot(crud_store.as_ref(), workspace_id, thread_id, turn_id).await;
        let job = crud_store
            .enqueue_recovery_job(
                turn_id.to_owned(),
                item_id.to_owned(),
                TurnItemType::WebFetch,
                None,
                RecoveryTrigger::Timeout,
                RecoveryAction::RetryAttempt,
                Some("tool idle timeout".to_owned()),
                None,
                None,
                None,
                0,
                2,
                serde_json::json!({}),
                serde_json::json!({
                    "base_backoff_secs": 0,
                    "max_wall_clock_secs": 60,
                    "no_progress_limit": 3,
                }),
                1_700_000_010,
            )
            .await
            .expect("tool recovery job should enqueue");

        let events = coordinator
            .run_ready_jobs(1_700_000_011, 1)
            .await
            .expect("tool recovery should run");

        assert!(matches!(
            events.as_slice(),
            [RecoveryCoordinatorEvent::RetryAttemptStarted {
                job_id,
                turn_id: event_turn_id,
                item_id: event_item_id,
                item_type,
                attempt_number,
            }] if job_id == &job.id
                && event_turn_id == turn_id
                && event_item_id == item_id
                && *item_type == TurnItemType::WebFetch
                && *attempt_number == 1
        ));
        let reloaded = crud_store
            .get_recovery_job(job.id.as_str())
            .await
            .expect("job should reload")
            .expect("job should exist");
        assert_eq!(reloaded.status, RecoveryJobStatus::Active);
    }

    #[pioneer_postgres_test::postgres_test]
    async fn incomplete_in_flight_tool_history_blocks_before_restored_provider_execution() {
        let (crud_store, agent_manager, coordinator) = setup_coordinator_with_agent().await;
        let workspace_id = "ws_tool_uncertain";
        let thread_id = "thr_tool_uncertain";
        let turn_id = "turn_tool_uncertain";
        let item_id = "tool_uncertain";
        materialize_turn_with_tool_item(
            crud_store.as_ref(),
            workspace_id,
            thread_id,
            turn_id,
            item_id,
            None,
        )
        .await;
        persist_test_runtime_snapshot(crud_store.as_ref(), workspace_id, thread_id, turn_id).await;

        let assistant_round = ChatMessage::assistant_tool_calls_with_provider_state(
            None::<String>,
            Some("reasoning that produced the side effect"),
            vec![ProviderToolCall {
                id: item_id.to_owned(),
                name: "web_fetch".to_owned(),
                arguments: r#"{"url":"https://example.com"}"#.to_owned(),
            }],
            Some(ProviderReplayState::new(
                "deepseek",
                serde_json::json!({"reasoning_content": "reasoning that produced the side effect"}),
            )),
        );
        crud_store
            .insert_turn_llm_context(NewTurnLlmContextEntry {
                turn_id: turn_id.to_owned(),
                item_id: Some("reasoning_uncertain".to_owned()),
                attempt_id: None,
                sequence: 1,
                source: "assistant_round".to_owned(),
                tool_name: None,
                payload: serde_json::to_string(&assistant_round).unwrap(),
                output_policy_snapshot: serde_json::json!({}).to_string(),
                created_at: chrono::Utc::now().fixed_offset(),
                expires_at: None,
            })
            .await
            .expect("in-flight assistant round should persist");

        // An old result row is cleanup-eligible and cannot prove that the
        // side effect completed. Its payload must not be parsed in recovery.
        crud_store
            .insert_turn_llm_context(NewTurnLlmContextEntry {
                turn_id: turn_id.to_owned(),
                item_id: Some(item_id.to_owned()),
                attempt_id: None,
                sequence: 2,
                source: "tool_result".to_owned(),
                tool_name: Some("web_fetch".to_owned()),
                payload: "{broken".to_owned(),
                output_policy_snapshot: serde_json::json!({}).to_string(),
                created_at: chrono::Utc::now().fixed_offset(),
                expires_at: None,
            })
            .await
            .expect("legacy result should persist");

        let job = crud_store
            .enqueue_recovery_job(
                turn_id.to_owned(),
                item_id.to_owned(),
                TurnItemType::WebFetch,
                None,
                RecoveryTrigger::Timeout,
                RecoveryAction::RetryAttempt,
                Some("tool outcome became uncertain during process loss".to_owned()),
                None,
                None,
                None,
                0,
                2,
                serde_json::json!({}),
                serde_json::json!({
                    "base_backoff_secs": 0,
                    "max_wall_clock_secs": 60,
                    "no_progress_limit": 3,
                }),
                1_700_000_010,
            )
            .await
            .expect("tool recovery job should enqueue");

        let events = coordinator
            .run_ready_jobs(1_700_000_011, 1)
            .await
            .expect("unsafe recovery should be handled deterministically");

        assert!(matches!(
            events.as_slice(),
            [RecoveryCoordinatorEvent::RecoveryBlocked {
                job_id,
                turn_id: event_turn_id,
                reason,
            }] if job_id == &job.id
                && event_turn_id == turn_id
                && reason.contains("provider history")
                && reason.contains("incomplete")
        ));
        assert!(
            !agent_manager.has_thread(thread_id).await,
            "an incomplete in-flight tool round must be blocked before a provider loop can restart it"
        );
        let reloaded = crud_store
            .get_recovery_job(job.id.as_str())
            .await
            .expect("job should reload")
            .expect("job should exist");
        assert_eq!(reloaded.status, RecoveryJobStatus::Blocked);
    }

    #[pioneer_postgres_test::postgres_test]
    async fn tool_item_recovery_blocks_when_loop_missing_and_runtime_snapshot_missing() {
        let (crud_store, _agent_manager, coordinator) = setup_coordinator_with_agent().await;
        let workspace_id = "ws_tool_missing_snapshot";
        let thread_id = "thr_tool_missing_snapshot";
        let turn_id = "turn_tool_missing_snapshot";
        let item_id = "tool_missing_snapshot";
        materialize_turn_with_tool_item(
            crud_store.as_ref(),
            workspace_id,
            thread_id,
            turn_id,
            item_id,
            None,
        )
        .await;
        let job = crud_store
            .enqueue_recovery_job(
                turn_id.to_owned(),
                item_id.to_owned(),
                TurnItemType::WebFetch,
                None,
                RecoveryTrigger::Timeout,
                RecoveryAction::RetryAttempt,
                Some("tool idle timeout".to_owned()),
                None,
                None,
                None,
                0,
                2,
                serde_json::json!({}),
                serde_json::json!({
                    "base_backoff_secs": 0,
                    "max_wall_clock_secs": 60,
                    "no_progress_limit": 3,
                }),
                1_700_000_010,
            )
            .await
            .expect("tool recovery job should enqueue");

        let events = coordinator
            .run_ready_jobs(1_700_000_011, 1)
            .await
            .expect("tool recovery should block without a restorable snapshot");

        assert!(matches!(
            events.as_slice(),
            [RecoveryCoordinatorEvent::RecoveryBlocked {
                job_id,
                turn_id: event_turn_id,
                reason,
            }] if job_id == &job.id
                && event_turn_id == turn_id
                && reason.contains("runtime snapshot is missing")
        ));
        let reloaded = crud_store
            .get_recovery_job(job.id.as_str())
            .await
            .expect("job should reload")
            .expect("job should exist");
        assert_eq!(reloaded.status, RecoveryJobStatus::Blocked);
        assert!(reloaded.active_attempt_id.is_none());
        assert!(
            reloaded
                .last_error
                .as_deref()
                .unwrap_or_default()
                .contains("runtime snapshot is missing")
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn startup_recovery_context_loads_latest_checkpoint_for_in_progress_turn() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let workspace_id = "ws_startup_checkpoint";
        let thread_id = "thr_startup_checkpoint";
        let turn_id = "turn_startup_checkpoint";
        let item_id = "item_startup_checkpoint";
        materialize_turn_with_tool_item(
            crud_store.as_ref(),
            workspace_id,
            thread_id,
            turn_id,
            item_id,
            None,
        )
        .await;

        let timestamp = chrono::Utc::now().fixed_offset();
        let first_window = crud_store
            .create_turn_execution_window(
                NewTurnExecutionWindowRecord {
                    workspace_id: workspace_id.to_owned(),
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    window_index: 1,
                    status: ExecutionWindowStatus::Running,
                    exhaustion_reason: None,
                    agent_round_count: 0,
                    tool_call_count: 0,
                    provider_token_count: 0,
                    metadata_json: serde_json::json!({"runtimeWindowId": "runtime_window_1"}),
                    started_at: timestamp,
                },
                timestamp,
                timestamp,
            )
            .await
            .expect("first window should persist");
        crud_store
            .mark_turn_execution_window_exhausted(
                first_window.id.as_str(),
                ExecutionWindowExhaustionReason::MaxToolCallsPerWindow,
                TurnExecutionWindowStatsRecord {
                    agent_round_count: 3,
                    tool_call_count: 5,
                    provider_token_count: 8,
                    metadata_json: serde_json::json!({}),
                    completed_at: timestamp + chrono::Duration::seconds(1),
                    updated_at: timestamp + chrono::Duration::seconds(1),
                },
            )
            .await
            .expect("window should mark exhausted");

        let payload = build_execution_checkpoint_payload(
            workspace_id.to_owned(),
            thread_id.to_owned(),
            turn_id.to_owned(),
            pioneer_protocol::ExecutionCheckpointOriginalRequestSummary {
                input_count: 1,
                text_preview: Some("startup recovery request".to_owned()),
                text_truncated: false,
                attachment_count: 0,
                attachment_kinds: Vec::new(),
            },
            pioneer_protocol::ExecutionCheckpointWindowSummary {
                window_id: Some("runtime_window_1".to_owned()),
                window_index: 1,
                started_at_unix_ms: Some(1_000),
                completed_at_unix_ms: Some(2_000),
                agent_round_count: 3,
                tool_call_count: 5,
                provider_token_count: Some(8),
                exhaustion_reason: Some(ExecutionWindowExhaustionReason::MaxToolCallsPerWindow),
            },
            pioneer_protocol::ExecutionCheckpointProviderBudgetSummary {
                model: Some("test-model".to_owned()),
                model_provider: Some("echo".to_owned()),
                agent_round_count: 3,
                tool_call_count: 5,
                provider_token_count: Some(8),
                provider_usage_available: true,
                exhaustion_reason: Some(ExecutionWindowExhaustionReason::MaxToolCallsPerWindow),
                exhausted_limit: Some(4),
                exhausted_observed: Some(5),
            },
            pioneer_protocol::ExecutionCheckpointToolSummary {
                requested_count: 5,
                executed_count: 5,
                unexecuted_count: 0,
                total_count: 5,
                succeeded_count: 4,
                failed_count: 1,
                in_progress_count: 0,
                detail_limit: 0,
                details_truncated: false,
                details: Vec::new(),
            },
            Vec::new(),
        );
        let checkpoint = crud_store
            .save_turn_execution_checkpoint(NewTurnExecutionCheckpointRecord {
                id: None,
                window_id: first_window.id.clone(),
                workspace_id: workspace_id.to_owned(),
                thread_id: thread_id.to_owned(),
                turn_id: turn_id.to_owned(),
                checkpoint_kind: TurnExecutionCheckpointKind::WindowExhausted,
                payload_json: serde_json::to_value(&payload).expect("checkpoint should serialize"),
                created_at: timestamp + chrono::Duration::seconds(2),
            })
            .await
            .expect("checkpoint should persist");
        crud_store
            .mark_turn_execution_window_checkpointed(
                first_window.id.as_str(),
                timestamp + chrono::Duration::seconds(3),
            )
            .await
            .expect("window should mark checkpointed");

        let context = coordinator
            .execution_checkpoint_context_for_turn(thread_id, turn_id)
            .await
            .expect("checkpoint context lookup should succeed")
            .expect("checkpoint context should exist");
        assert_eq!(context.window_id, "runtime_window_1");
        assert_eq!(context.window_index, 1);
        assert_eq!(context.next_window_index(), 2);
        assert_eq!(context.checkpoint_id, checkpoint.id);
        assert_eq!(context.checkpoint_kind, "window_exhausted");
        assert_eq!(context.payload.turn_id, turn_id);

        let missing_context = coordinator
            .execution_checkpoint_context_for_turn(thread_id, "missing_turn")
            .await
            .expect("missing checkpoint context lookup should not fail");
        assert!(missing_context.is_none());

        let no_checkpoint_turn_id = "turn_startup_no_checkpoint";
        materialize_turn_with_tool_item(
            crud_store.as_ref(),
            workspace_id,
            thread_id,
            no_checkpoint_turn_id,
            "item_startup_no_checkpoint",
            None,
        )
        .await;
        let no_checkpoint_window = crud_store
            .create_turn_execution_window(
                NewTurnExecutionWindowRecord {
                    workspace_id: workspace_id.to_owned(),
                    thread_id: thread_id.to_owned(),
                    turn_id: no_checkpoint_turn_id.to_owned(),
                    window_index: 1,
                    status: ExecutionWindowStatus::Running,
                    exhaustion_reason: None,
                    agent_round_count: 0,
                    tool_call_count: 0,
                    provider_token_count: 0,
                    metadata_json: serde_json::json!({}),
                    started_at: timestamp,
                },
                timestamp,
                timestamp,
            )
            .await
            .expect("window without checkpoint should persist");
        crud_store
            .mark_turn_execution_window_exhausted(
                no_checkpoint_window.id.as_str(),
                ExecutionWindowExhaustionReason::MaxAgentRoundsPerWindow,
                TurnExecutionWindowStatsRecord {
                    agent_round_count: 2,
                    tool_call_count: 0,
                    provider_token_count: 0,
                    metadata_json: serde_json::json!({}),
                    completed_at: timestamp + chrono::Duration::seconds(4),
                    updated_at: timestamp + chrono::Duration::seconds(4),
                },
            )
            .await
            .expect("window without checkpoint should mark exhausted");
        let missing_checkpoint_context = coordinator
            .execution_checkpoint_context_for_turn(thread_id, no_checkpoint_turn_id)
            .await
            .expect("missing checkpoint for latest window should not fail");
        assert!(missing_checkpoint_context.is_none());
    }

    #[pioneer_postgres_test::postgres_test]
    async fn startup_recovery_job_starts_restored_turn_from_checkpoint() {
        let (crud_store, agent_manager, coordinator) = setup_coordinator_with_agent().await;
        let workspace_id = "ws_startup_restore";
        let thread_id = "thr_startup_restore";
        let turn_id = "turn_startup_restore";
        materialize_turn_with_tool_item(
            crud_store.as_ref(),
            workspace_id,
            thread_id,
            turn_id,
            "item_startup_restore",
            None,
        )
        .await;
        persist_test_runtime_snapshot(crud_store.as_ref(), workspace_id, thread_id, turn_id).await;

        let timestamp = chrono::Utc::now().fixed_offset();
        let window = crud_store
            .create_turn_execution_window(
                NewTurnExecutionWindowRecord {
                    workspace_id: workspace_id.to_owned(),
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    window_index: 1,
                    status: ExecutionWindowStatus::Running,
                    exhaustion_reason: None,
                    agent_round_count: 0,
                    tool_call_count: 0,
                    provider_token_count: 0,
                    metadata_json: serde_json::json!({}),
                    started_at: timestamp,
                },
                timestamp,
                timestamp,
            )
            .await
            .expect("window should persist");
        crud_store
            .mark_turn_execution_window_exhausted(
                window.id.as_str(),
                ExecutionWindowExhaustionReason::MaxToolCallsPerWindow,
                TurnExecutionWindowStatsRecord {
                    agent_round_count: 1,
                    tool_call_count: 1,
                    provider_token_count: 1,
                    metadata_json: serde_json::json!({}),
                    completed_at: timestamp + chrono::Duration::seconds(1),
                    updated_at: timestamp + chrono::Duration::seconds(1),
                },
            )
            .await
            .expect("window should mark exhausted");
        let payload = build_execution_checkpoint_payload(
            workspace_id.to_owned(),
            thread_id.to_owned(),
            turn_id.to_owned(),
            pioneer_protocol::ExecutionCheckpointOriginalRequestSummary {
                input_count: 1,
                text_preview: Some("restore".to_owned()),
                text_truncated: false,
                attachment_count: 0,
                attachment_kinds: Vec::new(),
            },
            pioneer_protocol::ExecutionCheckpointWindowSummary {
                window_id: Some("restore_window_1".to_owned()),
                window_index: 1,
                started_at_unix_ms: Some(1),
                completed_at_unix_ms: Some(2),
                agent_round_count: 1,
                tool_call_count: 1,
                provider_token_count: Some(1),
                exhaustion_reason: Some(ExecutionWindowExhaustionReason::MaxToolCallsPerWindow),
            },
            pioneer_protocol::ExecutionCheckpointProviderBudgetSummary {
                model: Some("test-model".to_owned()),
                model_provider: Some("echo".to_owned()),
                agent_round_count: 1,
                tool_call_count: 1,
                provider_token_count: Some(1),
                provider_usage_available: true,
                exhaustion_reason: Some(ExecutionWindowExhaustionReason::MaxToolCallsPerWindow),
                exhausted_limit: Some(1),
                exhausted_observed: Some(1),
            },
            pioneer_protocol::ExecutionCheckpointToolSummary {
                requested_count: 1,
                executed_count: 1,
                unexecuted_count: 0,
                total_count: 1,
                succeeded_count: 1,
                failed_count: 0,
                in_progress_count: 0,
                detail_limit: 0,
                details_truncated: false,
                details: Vec::new(),
            },
            Vec::new(),
        );
        crud_store
            .save_turn_execution_checkpoint(NewTurnExecutionCheckpointRecord {
                id: None,
                window_id: window.id.clone(),
                workspace_id: workspace_id.to_owned(),
                thread_id: thread_id.to_owned(),
                turn_id: turn_id.to_owned(),
                checkpoint_kind: TurnExecutionCheckpointKind::WindowExhausted,
                payload_json: serde_json::to_value(&payload).expect("checkpoint should serialize"),
                created_at: timestamp + chrono::Duration::seconds(2),
            })
            .await
            .expect("checkpoint should persist");
        crud_store
            .mark_turn_execution_window_checkpointed(
                window.id.as_str(),
                timestamp + chrono::Duration::seconds(3),
            )
            .await
            .expect("window should mark checkpointed");
        coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: turn_id.to_owned(),
                    item_id: "reasoning_startup_restore".to_owned(),
                    item_type: TurnItemType::Reasoning,
                    failure: provider_failure(
                        ProviderFailureClass::MaxOutputTokens,
                        "window exhausted before restart",
                    ),
                },
                1_700_000_000,
            )
            .await
            .expect("provider failure job should enqueue");

        let events = coordinator
            .run_ready_jobs(1_700_000_001, 1)
            .await
            .expect("startup recovery job should run");

        assert!(events.iter().any(|event| matches!(
            event,
            RecoveryCoordinatorEvent::RetryAttemptStarted {
                turn_id: started_turn_id,
                item_type: TurnItemType::Reasoning,
                ..
            } if started_turn_id == turn_id
        )));
        assert!(
            agent_manager.has_thread(thread_id).await,
            "restored recovery should create the agent thread after restart"
        );
    }

    async fn claim_and_activate(crud_store: &CrudStore, job_id: &str) -> String {
        let active_attempt_id = "recovery_attempt_1".to_owned();
        let claimed = crud_store
            .claim_due_recovery_jobs(1_700_000_001, 45, 1)
            .await
            .expect("job should claim");
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].id, job_id);
        let claim_token = claimed[0]
            .claim_token
            .as_deref()
            .expect("claimed job should have claim token");
        assert!(matches!(
            crud_store
                .mark_claimed_recovery_job_active(
                    job_id,
                    claim_token,
                    active_attempt_id.as_str(),
                    1_700_000_001,
                )
                .await
                .expect("job should enter active recovery"),
            ClaimedRecoveryActivation::Activated
        ));
        active_attempt_id
    }

    fn recovery_context(job_id: &str, attempt_id: &str) -> RecoveryAttemptContext {
        RecoveryAttemptContext {
            job_id: job_id.to_owned(),
            attempt_id: attempt_id.to_owned(),
        }
    }

    #[pioneer_postgres_test::postgres_test]
    async fn time_and_no_progress_stops_preserve_last_provider_fact() {
        for (max_wall_clock_secs, no_progress_limit, stop_reason) in [
            (
                0,
                9,
                pioneer_protocol::RecoveryStopReason::WallClockExhausted,
            ),
            (900, 1, pioneer_protocol::RecoveryStopReason::NoProgress),
        ] {
            let (store, coordinator) = setup_coordinator().await;
            let job = coordinator
                .enqueue_runtime_failure_job(
                    &RuntimeFailureCandidate {
                        turn_id: "turn_stop_fact".to_owned(),
                        item_id: "reasoning_stop_fact".to_owned(),
                        item_type: TurnItemType::Reasoning,
                        trigger: RecoveryTrigger::RuntimeFailure,
                        action: RecoveryAction::RestartTurn,
                        reason: "raw initial runtime failure".to_owned(),
                        base_backoff_secs: 1,
                        max_attempts: 10,
                        max_wall_clock_secs,
                        no_progress_limit,
                        metadata: pioneer_protocol::ToolMetadata::default(),
                    },
                    1_700_000_000,
                )
                .await
                .unwrap()
                .into_job();
            let attempt = claim_and_activate(&store, &job.id).await;
            let mut failure =
                provider_failure(ProviderFailureClass::AuthOrPermission, "raw last failure");
            failure.http_status = Some(403);
            let events = coordinator
                .record_recovery_provider_failure(
                    &job.id,
                    &attempt,
                    failure.clone(),
                    1_700_000_003,
                    None,
                )
                .await
                .unwrap();
            let [RecoveryCoordinatorEvent::RecoveryExhausted(outcome)] = events.as_slice() else {
                panic!("budget stop expected");
            };
            let saved = store.get_recovery_job(&job.id).await.unwrap().unwrap();
            let diagnostic = saved.diagnostic.unwrap();
            assert_eq!(diagnostic.stop_reason, Some(stop_reason));
            assert_eq!(
                diagnostic.last_failure,
                Some(pioneer_protocol::RecoveryProviderFailure::from(&failure))
            );
            assert_eq!(outcome.error_message, diagnostic.public_message());
            assert_eq!(saved.action, job.action);
            assert_eq!(saved.error_class, job.error_class);
            let mut saved_policy = saved.policy_snapshot.clone();
            saved_policy
                .as_object_mut()
                .unwrap()
                .remove("active_attempt_start_sequence");
            assert_eq!(saved_policy, job.policy_snapshot);
            assert_eq!(saved.run_count, 1);
        }
    }

    #[pioneer_postgres_test::postgres_test]
    async fn provider_http_403_reloads_as_bounded_unchanged_request_retry() {
        let (store, coordinator) = setup_coordinator().await;
        let restarted = CrudStore::new(store.database_connection());
        for class in [
            ProviderFailureClass::AuthOrPermission,
            ProviderFailureClass::AuthExpired,
            ProviderFailureClass::PermissionDenied,
            ProviderFailureClass::Unknown,
            ProviderFailureClass::ModelNotFound,
            ProviderFailureClass::ContextTooLarge,
            ProviderFailureClass::PromptTooLong,
            ProviderFailureClass::MaxOutputTokens,
            ProviderFailureClass::StreamStall,
            ProviderFailureClass::StreamTruncated,
            ProviderFailureClass::UnsupportedStreaming,
            ProviderFailureClass::UnsupportedToolCalling,
            ProviderFailureClass::UnsupportedImageInput,
            ProviderFailureClass::UnsupportedParameter,
            ProviderFailureClass::UnsupportedCapability,
            ProviderFailureClass::MalformedProviderRequest,
            ProviderFailureClass::ProviderRejected,
            ProviderFailureClass::InvalidRequest,
            ProviderFailureClass::NetworkTransient,
            ProviderFailureClass::RateLimit,
            ProviderFailureClass::Provider5xx,
            ProviderFailureClass::EmptyResponse,
        ] {
            let mut failure = provider_failure(class, "provider denied the request");
            if matches!(
                class,
                ProviderFailureClass::StreamStall
                    | ProviderFailureClass::StreamTruncated
                    | ProviderFailureClass::UnsupportedStreaming
            ) {
                failure.transport = ProviderTransportKind::Stream;
            }
            failure.http_status = Some(403);
            failure.is_recoverable_hint = false;
            let job = coordinator
                .enqueue_provider_failure_job(
                    &ProviderFailureCandidate {
                        turn_id: format!("turn_http_403_{class:?}"),
                        item_id: "reasoning_403".into(),
                        item_type: TurnItemType::Reasoning,
                        failure: failure.clone(),
                    },
                    1_700_000_000,
                )
                .await
                .unwrap()
                .into_job();
            let reloaded = restarted.get_recovery_job(&job.id).await.unwrap().unwrap();
            let policy = coordinator
                .policy_for_recovery_job(&reloaded)
                .await
                .unwrap();
            assert_eq!(policy.action, RecoveryAction::RetryWithBackoff, "{class:?}");
            assert_eq!(policy.max_attempts, 3);
            assert_eq!(policy.base_backoff_secs, 2);
            assert_eq!(policy.max_wall_clock_secs, 900);
            assert_eq!(policy.no_progress_limit, 3);
            assert_eq!(reloaded.error_class, Some(class));
            assert_eq!(reloaded.policy_snapshot["class"], serde_json::json!(class));
            assert_eq!(reloaded.policy_snapshot["is_recoverable_hint"], false);
            assert_eq!(
                reloaded.diagnostic,
                Some(pioneer_protocol::RecoveryDiagnostic::provider(&failure))
            );
            for attempt_number in 1..=3 {
                let plan = coordinator
                    .build_attempt_plan(&reloaded, attempt_number)
                    .await
                    .unwrap();
                assert!(!plan.refresh_provider_auth, "{class:?}");
                assert_eq!(
                    plan.force_non_stream,
                    failure.transport == ProviderTransportKind::NonStream,
                    "{class:?}: retry must preserve the last actual transport"
                );
                assert!(!plan.disable_tool_calling, "{class:?}");
                assert!(!plan.disable_image_input, "{class:?}");
                assert!(!plan.compact_history, "{class:?}");
                assert!(!plan.continue_generation, "{class:?}");
                assert!(plan.model_override.is_none(), "{class:?}");
                assert!(plan.terminal_reason.is_none(), "{class:?}");
            }
        }
    }

    #[pioneer_postgres_test::postgres_test]
    async fn non_403_auth_and_local_failures_keep_existing_policy() {
        let (_store, coordinator) = setup_coordinator().await;
        for (class, status, hint, action, max_attempts) in [
            (
                ProviderFailureClass::AuthExpired,
                Some(401),
                true,
                RecoveryAction::RefreshProviderAuth,
                1,
            ),
            (
                ProviderFailureClass::AuthOrPermission,
                Some(401),
                true,
                RecoveryAction::RefreshProviderAuth,
                1,
            ),
            (
                ProviderFailureClass::AuthOrPermission,
                None,
                true,
                RecoveryAction::RefreshProviderAuth,
                1,
            ),
            (
                ProviderFailureClass::PermissionDenied,
                None,
                true,
                RecoveryAction::RefreshProviderAuth,
                1,
            ),
            (
                ProviderFailureClass::PermissionDenied,
                None,
                false,
                RecoveryAction::MarkFailed,
                0,
            ),
            (
                ProviderFailureClass::Unknown,
                None,
                false,
                RecoveryAction::MarkFailed,
                0,
            ),
        ] {
            // Neither legacy prose nor a public error code establishes an HTTP status.
            let mut failure = provider_failure(class, "Unavailable: HTTP 403");
            failure.http_status = status;
            failure.is_recoverable_hint = hint;
            let policy = coordinator.provider_recovery_policy(&failure);
            assert_eq!(policy.action, action);
            assert_eq!(policy.max_attempts, max_attempts);
            let mut job = provider_plan_job(class, "stream");
            job.reason = failure.message.clone();
            job.diagnostic = Some(pioneer_protocol::RecoveryDiagnostic::provider(&failure));
            let plan = coordinator.build_attempt_plan(&job, 2).await.unwrap();
            if class == ProviderFailureClass::Unknown {
                assert!(plan.terminal_reason.is_some());
            } else {
                assert!(plan.refresh_provider_auth);
            }
        }
    }

    #[pioneer_postgres_test::postgres_test]
    async fn last_provider_failure_is_durable_without_replacing_initial_policy() {
        let (store, coordinator) = setup_coordinator().await;
        let mut initial =
            provider_failure(ProviderFailureClass::StreamTruncated, "raw stream secret");
        initial.transport = ProviderTransportKind::Stream;
        let job = coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: "turn_last_failure".to_owned(),
                    item_id: "reasoning_last_failure".to_owned(),
                    item_type: TurnItemType::Reasoning,
                    failure: initial.clone(),
                },
                1_700_000_000,
            )
            .await
            .unwrap()
            .into_job();
        assert_eq!(
            job.diagnostic,
            Some(pioneer_protocol::RecoveryDiagnostic::provider(&initial))
        );
        let attempt = claim_and_activate(&store, &job.id).await;
        let mut last = provider_failure(
            ProviderFailureClass::AuthOrPermission,
            "HTTP 401 raw response https://secret.example/token /private/key",
        );
        last.http_status = Some(403);
        last.is_recoverable_hint = false;
        last.stage = ProviderFailureStage::Connect;
        last.provider_code = Some("credential=secret".to_owned());
        let events = coordinator
            .record_recovery_provider_failure(&job.id, &attempt, last.clone(), 1_700_000_002, None)
            .await
            .unwrap();
        assert!(matches!(
            events.as_slice(),
            [RecoveryCoordinatorEvent::RetryScheduled { .. }]
        ));
        let pending = store.get_recovery_job(&job.id).await.unwrap().unwrap();
        assert_eq!(
            pending.error_class,
            Some(ProviderFailureClass::StreamTruncated)
        );
        assert_eq!(pending.transport_stage, Some(initial.stage));
        assert_eq!(pending.action, job.action);
        let mut saved_policy = pending.policy_snapshot.clone();
        saved_policy
            .as_object_mut()
            .unwrap()
            .remove("active_attempt_start_sequence");
        assert_eq!(saved_policy, job.policy_snapshot);
        assert_eq!(
            pending.diagnostic.as_ref().unwrap().last_failure,
            Some(pioneer_protocol::RecoveryProviderFailure::from(&last))
        );
        let plan = coordinator.build_attempt_plan(&pending, 2).await.unwrap();
        assert!(
            plan.force_non_stream,
            "latest NonStream HTTP 403 must remain NonStream"
        );
        assert!(!plan.refresh_provider_auth);
        assert!(plan.terminal_reason.is_none());
        let claimed = store
            .claim_due_recovery_jobs(pending.next_run_at_unix, 45, 1)
            .await
            .unwrap();
        assert_eq!(claimed.len(), 1);
        let attempt2 = "last_failure_attempt2";
        assert!(matches!(
            store
                .mark_claimed_recovery_job_active(
                    &job.id,
                    claimed[0].claim_token.as_deref().unwrap(),
                    attempt2,
                    pending.next_run_at_unix
                )
                .await
                .unwrap(),
            ClaimedRecoveryActivation::Activated
        ));
        assert!(
            coordinator
                .record_recovery_provider_failure(
                    &job.id,
                    &attempt,
                    provider_failure(ProviderFailureClass::Unknown, "stale"),
                    pending.next_run_at_unix,
                    None,
                )
                .await
                .unwrap()
                .is_empty()
        );
        let events = coordinator
            .record_recovery_provider_failure(
                &job.id,
                attempt2,
                last.clone(),
                pending.next_run_at_unix + 1,
                None,
            )
            .await
            .unwrap();
        let [RecoveryCoordinatorEvent::RecoveryExhausted(outcome)] = events.as_slice() else {
            panic!("terminal outcome expected");
        };
        let restarted = CrudStore::new(store.database_connection());
        let terminal = restarted.get_recovery_job(&job.id).await.unwrap().unwrap();
        let diagnostic = terminal.diagnostic.unwrap();
        assert_eq!(
            diagnostic.last_failure,
            Some(pioneer_protocol::RecoveryProviderFailure::from(&last))
        );
        assert_eq!(
            diagnostic.stop_reason,
            Some(pioneer_protocol::RecoveryStopReason::AttemptsExhausted)
        );
        assert_eq!(diagnostic.public_message(), outcome.error_message);
        assert!(outcome.error_message.contains("HTTP 403"));
        assert!(!outcome.error_message.contains("secret"));
        assert_eq!(terminal.run_count, 2);
        assert_eq!(terminal.last_failure_attempt_id.as_deref(), Some(attempt2));
        assert!(
            coordinator
                .record_recovery_provider_failure(
                    &job.id,
                    attempt2,
                    last,
                    pending.next_run_at_unix + 2,
                    None,
                )
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            restarted
                .claim_due_recovery_terminalizations(pending.next_run_at_unix + 2, 45, 10)
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn provider_failure_inside_recovery_requeues_same_job() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let turn_id = "turn_same_recovery_job";
        let job = coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: turn_id.to_owned(),
                    item_id: "reasoning_1".to_owned(),
                    item_type: TurnItemType::Reasoning,
                    failure: provider_failure(ProviderFailureClass::NetworkTransient, "first"),
                },
                1_700_000_000,
            )
            .await
            .expect("initial provider failure should enqueue")
            .into_job();
        let active_attempt_id = claim_and_activate(crud_store.as_ref(), job.id.as_str()).await;

        let events = coordinator
            .record_recovery_provider_failure(
                job.id.as_str(),
                active_attempt_id.as_str(),
                provider_failure(
                    ProviderFailureClass::NetworkTransient,
                    "failed inside recovery",
                ),
                1_700_000_002,
                None,
            )
            .await
            .expect("active recovery failure should be recorded");

        assert_eq!(
            crud_store
                .count_recovery_jobs_for_turn(turn_id)
                .await
                .unwrap(),
            1
        );
        assert!(matches!(
            events.as_slice(),
            [RecoveryCoordinatorEvent::RetryScheduled { job_id, .. }] if job_id == &job.id
        ));
        let reloaded = crud_store
            .get_recovery_job(job.id.as_str())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reloaded.status, RecoveryJobStatus::Pending);
        assert_eq!(reloaded.run_count, 1);
    }

    #[pioneer_postgres_test::postgres_test]
    async fn provider_http_403_cooldown_replay_and_reload_preserve_attempt_budget() {
        let (store, coordinator) = setup_coordinator().await;
        let now = 1_700_000_000;
        let mut failure = provider_failure(ProviderFailureClass::AuthOrPermission, "forbidden");
        failure.http_status = Some(403);
        failure.is_recoverable_hint = false;
        failure.retry_after_ms = Some(1_501);
        let candidate = ProviderFailureCandidate {
            turn_id: "turn_http_403_budget".into(),
            item_id: "reasoning_403_budget".into(),
            item_type: TurnItemType::Reasoning,
            failure,
        };
        let mut job = coordinator
            .enqueue_provider_failure_job(&candidate, now)
            .await
            .unwrap()
            .into_job();
        assert_eq!(job.next_run_at_unix, now + 2);
        assert_eq!(job.scheduled_at_unix, now + 2);
        let initial_policy = job.policy_snapshot.clone();
        let restarted = Arc::new(CrudStore::new(store.database_connection()));
        for run in 1..=3 {
            // Recreate the coordinator between attempts: only durable state
            // may carry the consumed budget and the provider status forward.
            let coordinator = RecoveryCoordinator::new(
                restarted.clone(),
                coordinator.agent_manager.clone(),
                Arc::new(ProviderRegistry::with_provider(
                    "echo",
                    Arc::new(EchoProvider::new()),
                )),
                RecoveryPolicyRegistry::default(),
                test_tool_loop_config().normalized(),
            );
            let due = job.next_run_at_unix;
            assert!(
                restarted
                    .claim_due_recovery_jobs(due - 1, 45, 1)
                    .await
                    .unwrap()
                    .is_empty()
            );
            let claimed = restarted.claim_due_recovery_jobs(due, 45, 1).await.unwrap();
            assert_eq!(claimed.len(), 1);
            assert_eq!(claimed[0].id, job.id);
            let attempt = format!("http_403_attempt_{run}");
            assert!(matches!(
                restarted
                    .mark_claimed_recovery_job_active(
                        &job.id,
                        claimed[0].claim_token.as_deref().unwrap(),
                        &attempt,
                        due,
                    )
                    .await
                    .unwrap(),
                ClaimedRecoveryActivation::Activated
            ));
            let mut renewed = candidate.failure.clone();
            renewed.retry_after_ms = Some(3_201);
            let events = coordinator
                .record_recovery_provider_failure(&job.id, &attempt, renewed.clone(), due + 1, None)
                .await
                .unwrap();
            let saved = restarted.get_recovery_job(&job.id).await.unwrap().unwrap();
            assert_eq!(saved.run_count, run);
            assert_eq!(saved.provider_attempt_number, run);
            assert_eq!(saved.max_attempts, 3);
            let mut saved_policy = saved.policy_snapshot.clone();
            saved_policy
                .as_object_mut()
                .unwrap()
                .remove("active_attempt_start_sequence");
            assert_eq!(saved_policy, initial_policy);
            assert_eq!(
                saved.diagnostic.as_ref().unwrap().last_failure,
                Some(pioneer_protocol::RecoveryProviderFailure::from(&renewed))
            );
            assert!(
                coordinator
                    .record_recovery_provider_failure(&job.id, &attempt, renewed, due + 2, None,)
                    .await
                    .unwrap()
                    .is_empty(),
                "duplicate failure must not consume budget twice"
            );
            if run < 3 {
                assert!(matches!(
                    events.as_slice(),
                    [RecoveryCoordinatorEvent::RetryScheduled { .. }]
                ));
                assert_eq!(saved.next_run_at_unix, due + 5);
                assert_eq!(
                    saved.scheduled_at_unix,
                    job.scheduled_at_unix + 4,
                    "cooldown pauses the budget without discarding consumed time"
                );
                let reused = coordinator
                    .enqueue_provider_failure_job(&candidate, due + 2)
                    .await
                    .unwrap();
                assert!(!reused.is_created());
                let reused = reused.into_job();
                assert_eq!(reused.id, job.id);
                assert_eq!(reused.run_count, run);
                assert_eq!(reused.scheduled_at_unix, saved.scheduled_at_unix);
                assert_eq!(reused.next_run_at_unix, saved.next_run_at_unix);
            } else {
                assert!(matches!(
                    events.as_slice(),
                    [RecoveryCoordinatorEvent::RecoveryExhausted(_)]
                ));
                assert_eq!(saved.status, RecoveryJobStatus::Exhausted);
                assert_eq!(
                    saved.diagnostic.as_ref().unwrap().stop_reason,
                    Some(pioneer_protocol::RecoveryStopReason::AttemptsExhausted)
                );
                assert!(
                    restarted
                        .claim_due_recovery_jobs(due + 100, 45, 1)
                        .await
                        .unwrap()
                        .is_empty()
                );
            }
            job = saved;
        }
        assert_eq!(
            restarted
                .count_recovery_jobs_for_turn(&candidate.turn_id)
                .await
                .unwrap(),
            1
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn provider_cooldown_defers_initial_recovery_until_declared_reset() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let now_unix = 1_700_000_000;
        let cooldown_ms = 23_460_000;
        let mut failure = provider_failure(ProviderFailureClass::RateLimit, "provider quota reset");
        failure.retry_after_ms = Some(cooldown_ms);

        let job = coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: "turn_provider_cooldown".to_owned(),
                    item_id: "reasoning_provider_cooldown".to_owned(),
                    item_type: TurnItemType::Reasoning,
                    failure,
                },
                now_unix,
            )
            .await
            .expect("provider cooldown should enqueue")
            .into_job();
        let eligible_at_unix = now_unix + 23_460;
        assert_eq!(job.scheduled_at_unix, eligible_at_unix);
        assert_eq!(job.next_run_at_unix, eligible_at_unix);
        assert!(
            crud_store
                .claim_due_recovery_jobs(now_unix + 60, 45, 1)
                .await
                .expect("early recovery claim should evaluate")
                .is_empty(),
            "provider cooldown must not consume an immediate recovery attempt"
        );
        assert_eq!(
            crud_store
                .claim_due_recovery_jobs(eligible_at_unix, 45, 1)
                .await
                .expect("eligible recovery should claim")
                .len(),
            1
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn renewed_provider_cooldown_suspends_recovery_wall_clock_budget() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let now_unix = 1_700_000_000;
        let job = coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: "turn_renewed_provider_cooldown".to_owned(),
                    item_id: "reasoning_renewed_provider_cooldown".to_owned(),
                    item_type: TurnItemType::Reasoning,
                    failure: provider_failure(ProviderFailureClass::RateLimit, "initial failure"),
                },
                now_unix,
            )
            .await
            .expect("initial provider failure should enqueue")
            .into_job();
        let active_attempt_id = claim_and_activate(crud_store.as_ref(), job.id.as_str()).await;
        let failure_at_unix = now_unix + 2;
        let cooldown_secs = 6 * 60 * 60;
        let mut renewed =
            provider_failure(ProviderFailureClass::RateLimit, "quota still exhausted");
        renewed.retry_after_ms = Some((cooldown_secs * 1_000) as u64);

        let events = coordinator
            .record_recovery_provider_failure(
                job.id.as_str(),
                active_attempt_id.as_str(),
                renewed,
                failure_at_unix,
                None,
            )
            .await
            .expect("renewed provider cooldown should requeue");
        let eligible_at_unix = failure_at_unix + cooldown_secs;
        assert!(matches!(
            events.as_slice(),
            [RecoveryCoordinatorEvent::RetryScheduled { next_run_at_unix, .. }]
                if *next_run_at_unix == eligible_at_unix
        ));
        let reloaded = crud_store
            .get_recovery_job(job.id.as_str())
            .await
            .expect("recovery job should reload")
            .expect("recovery job should exist");
        assert_eq!(
            reloaded.scheduled_at_unix,
            eligible_at_unix - 2,
            "provider cooldown must pause rather than reset consumed recovery budget"
        );
        assert_eq!(reloaded.next_run_at_unix, eligible_at_unix);

        let resumed = coordinator
            .run_ready_jobs(eligible_at_unix, 1)
            .await
            .expect("recovery should resume after the provider cooldown");
        assert!(
            !resumed
                .iter()
                .any(|event| matches!(event, RecoveryCoordinatorEvent::RecoveryExhausted(_))),
            "provider-imposed waiting time must not exhaust the recovery wall-clock budget"
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn new_failure_reuses_existing_open_recovery_for_turn() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let turn_id = "turn_reuses_open_recovery";
        let first_outcome = coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: turn_id.to_owned(),
                    item_id: "reasoning_1".to_owned(),
                    item_type: TurnItemType::Reasoning,
                    failure: provider_failure(ProviderFailureClass::NetworkTransient, "first"),
                },
                1_700_000_000,
            )
            .await
            .expect("first provider failure should enqueue");
        assert!(matches!(
            first_outcome,
            RecoveryJobEnqueueOutcome::Created(_)
        ));
        let first = first_outcome.into_job();

        let second_outcome = coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: turn_id.to_owned(),
                    item_id: "reasoning_2".to_owned(),
                    item_type: TurnItemType::Reasoning,
                    failure: provider_failure(ProviderFailureClass::Provider5xx, "second"),
                },
                1_700_000_001,
            )
            .await
            .expect("second provider failure should reuse open recovery");
        assert!(matches!(
            second_outcome,
            RecoveryJobEnqueueOutcome::Reused(_)
        ));
        let second = second_outcome.into_job();

        assert_eq!(second.id, first.id);
        assert_eq!(
            crud_store
                .count_recovery_jobs_for_turn(turn_id)
                .await
                .unwrap(),
            1
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn timeout_reuses_existing_open_recovery_for_turn() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let turn_id = "turn_timeout_reuses_open_recovery";
        let first = coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: turn_id.to_owned(),
                    item_id: "reasoning_1".to_owned(),
                    item_type: TurnItemType::Reasoning,
                    failure: provider_failure(ProviderFailureClass::NetworkTransient, "first"),
                },
                1_700_000_000,
            )
            .await
            .expect("first provider failure should enqueue")
            .into_job();

        let second_outcome = coordinator
            .enqueue_timeout_job(
                &timeout_candidate(
                    "attempt_timeout_reuse",
                    turn_id,
                    "reasoning_2",
                    TurnItemType::Reasoning,
                ),
                1_700_000_001,
            )
            .await
            .expect("timeout should reuse open recovery");

        assert!(matches!(
            second_outcome,
            RecoveryJobEnqueueOutcome::Reused(_)
        ));
        assert_eq!(second_outcome.into_job().id, first.id);
        assert_eq!(
            crud_store
                .count_recovery_jobs_for_turn(turn_id)
                .await
                .unwrap(),
            1
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn tool_timeout_recovery_uses_persisted_tool_policy_snapshot() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let turn_id = "turn_tool_policy_snapshot";
        let item_id = "web_fetch_tool_policy";
        let snapshot = tool_snapshot(
            ToolRecoveryRetryClass::Network,
            ToolRecoveryIdempotencyMode::Safe,
            6,
            RecoveryAction::RetryWithBackoff,
        );
        materialize_turn_with_tool_item(
            crud_store.as_ref(),
            "ws_tool_policy_snapshot",
            "thr_tool_policy_snapshot",
            turn_id,
            item_id,
            Some(snapshot.clone()),
        )
        .await;

        let job = coordinator
            .enqueue_timeout_job(
                &timeout_candidate(
                    "attempt_tool_policy_snapshot",
                    turn_id,
                    item_id,
                    TurnItemType::WebFetch,
                ),
                1_700_000_010,
            )
            .await
            .expect("timeout should enqueue recovery")
            .into_job();

        assert_eq!(job.action, RecoveryAction::RetryWithBackoff);
        assert_eq!(job.max_attempts, 6);
        assert_eq!(
            job.policy_snapshot
                .get("policy_source")
                .and_then(|value| value.as_str()),
            Some("tool_item_snapshot")
        );
        assert_eq!(
            job.policy_snapshot
                .get("retry_class")
                .and_then(|value| value.as_str()),
            Some("network")
        );
        assert_eq!(
            job.policy_snapshot
                .get("idempotency_mode")
                .and_then(|value| value.as_str()),
            Some("safe")
        );
        assert_eq!(
            job.policy_snapshot
                .get("base_backoff_secs")
                .and_then(|value| value.as_u64()),
            Some(7)
        );
        assert_eq!(
            job.policy_snapshot
                .get("max_wall_clock_secs")
                .and_then(|value| value.as_u64()),
            Some(777)
        );
        assert_eq!(
            job.policy_snapshot
                .get("no_progress_limit")
                .and_then(|value| value.as_i64()),
            Some(9)
        );
        assert_eq!(
            job.policy_snapshot
                .get("tool_recovery_policy")
                .and_then(|value| value.get("maxAttempts"))
                .and_then(|value| value.as_u64()),
            Some(6)
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn tool_timeout_without_snapshot_uses_deterministic_conservative_policy() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let turn_id = "turn_tool_missing_policy_snapshot";
        let item_id = "web_fetch_missing_policy";
        materialize_turn_with_tool_item(
            crud_store.as_ref(),
            "ws_tool_missing_policy_snapshot",
            "thr_tool_missing_policy_snapshot",
            turn_id,
            item_id,
            None,
        )
        .await;

        let job = coordinator
            .enqueue_timeout_job(
                &timeout_candidate(
                    "attempt_tool_missing_policy",
                    turn_id,
                    item_id,
                    TurnItemType::WebFetch,
                ),
                1_700_000_010,
            )
            .await
            .expect("timeout should enqueue conservative recovery")
            .into_job();

        assert_eq!(job.action, RecoveryAction::BlockResumable);
        assert_eq!(job.max_attempts, 0);
        assert_eq!(
            job.policy_snapshot
                .get("policy_source")
                .and_then(|value| value.as_str()),
            Some("tool_item_missing_snapshot")
        );
        assert!(job.policy_snapshot.get("retry_class").is_none());
        assert_eq!(
            job.policy_snapshot
                .get("max_wall_clock_secs")
                .and_then(|value| value.as_u64()),
            Some(240)
        );
        assert_eq!(
            job.policy_snapshot
                .get("no_progress_limit")
                .and_then(|value| value.as_i64()),
            Some(0)
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn cli_binding_rehydration_precedes_missing_tool_replay_snapshot() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let workspace_id = "ws_cli_timeout_rehydrate";
        let thread_id = "thr_cli_timeout_rehydrate";
        let turn_id = "turn_cli_timeout_rehydrate";
        let item_id = "command_cli_timeout_rehydrate";
        materialize_turn_with_tool_item(
            crud_store.as_ref(),
            workspace_id,
            thread_id,
            turn_id,
            "setup_web_fetch_cli_timeout_rehydrate",
            None,
        )
        .await;
        crud_store
            .materialize_item_started(
                ItemStartedNotification {
                    workspace_id: workspace_id.to_owned(),
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    item: TurnItem::CommandExecution {
                        id: item_id.to_owned(),
                        tool_name: "shell".to_owned(),
                        arguments: serde_json::json!({"cmd": "cargo test"}),
                        status: ToolCallStatus::InProgress,
                        recovery_policy: None,
                        output_policy: ToolOutputPolicySnapshot::for_tool_name("shell"),
                        display: ToolDisplayPayload::Hidden,
                        storage: ToolStoragePayload::Metadata {
                            metadata: pioneer_protocol::ToolMetadata::empty(),
                        },
                        recovery: None,
                        command: vec!["cargo".to_owned(), "test".to_owned()],
                        cwd: Some("/tmp/project".to_owned()),
                        success: None,
                        outcome: None,
                        observation: None,
                    },
                },
                1_700_000_001,
            )
            .await
            .expect("CLI command item should materialize");
        let timestamp = chrono::Utc::now().fixed_offset();
        crud_store
            .upsert_cli_runtime_turn_binding(NewCliRuntimeTurnBinding {
                turn_id: turn_id.to_owned(),
                thread_id: thread_id.to_owned(),
                continuation_thread_id: thread_id.to_owned(),
                workspace_id: workspace_id.to_owned(),
                runtime_id: "codex".to_owned(),
                runtime_kind: "codex".to_owned(),
                native_thread_id: "native-thread-timeout-rehydrate".to_owned(),
                native_turn_id: Some("native-turn-timeout-rehydrate".to_owned()),
                request_id: None,
                status: crate::cli_runtime::turn_binding::CLI_RUNTIME_TURN_STATUS_RUNNING
                    .to_owned(),
                model: Some("gpt-5".to_owned()),
                cwd: Some("/tmp/project".to_owned()),
                sandbox_json: None,
                approval_policy: Some("on-request".to_owned()),
                input_mapping_json: "{}".to_owned(),
                created_at: timestamp,
                updated_at: timestamp,
            })
            .await
            .expect("CLI runtime binding should persist");

        let job = coordinator
            .enqueue_timeout_job(
                &timeout_candidate(
                    "attempt_cli_timeout_rehydrate",
                    turn_id,
                    item_id,
                    TurnItemType::CommandExecution,
                ),
                1_700_000_010,
            )
            .await
            .expect("timeout should enqueue native state rehydration")
            .into_job();

        assert_eq!(job.action, RecoveryAction::RehydrateTurnState);
        assert_eq!(job.max_attempts, 3);
        assert_eq!(
            job.policy_snapshot
                .get("policy_source")
                .and_then(|value| value.as_str()),
            Some("cli_runtime_binding")
        );
        assert!(job.policy_snapshot.get("tool_recovery_policy").is_none());
    }

    #[pioneer_postgres_test::postgres_test]
    async fn backfill_does_not_enqueue_recovery_for_terminal_turn() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let timestamp = 1_700_000_000;
        workspace::ActiveModel {
            id: Set("ws_terminal_backfill".to_owned()),
            name: Set("Terminal backfill".to_owned()),
            is_active: Set(true),
            is_current: Set(false),
            ..Default::default()
        }
        .insert(&crud_store.database_connection())
        .await
        .expect("workspace should persist");
        let thread = Thread {
            context_window: None,
            service_mode: None,
            context_authority: None,
            workspace_id: "ws_terminal_backfill".to_owned(),
            id: "thr_terminal_backfill".to_owned(),
            name: None,
            preview: String::new(),
            preview_author: None,
            mode: ThreadMode::Agent,
            model: "test-model".to_owned(),
            model_provider: "echo".to_owned(),
            reasoning_effort: None,
            created_at: timestamp,
            updated_at: timestamp,
            status: ThreadStatus::Active,
            origin_kind: ThreadOriginKind::User,
            sidebar_visibility: ThreadSidebarVisibility::Visible,
            agent_nickname: None,
            agent_role: None,
            visibility: None,
            turns: Vec::new(),
        };
        let turn = pioneer_protocol::Turn {
            work_owner: Default::default(),
            id: "turn_terminal_backfill".to_owned(),
            status: TurnStatus::InProgress,
            turn_kind: Default::default(),
            origin: Default::default(),
            mode: Default::default(),
            author: None,
            reply_to_turn_id: None,
            mentions: Vec::new(),
            message_revision: 0,
            message_deleted: false,
            error: None,
            prompt_manifest: None,
            permission_profile: pioneer_protocol::default_turn_permission_profile_snapshot(),
        };
        let item_id = "reasoning_terminal_backfill";

        crud_store
            .materialize_turn_start(
                &thread,
                SandboxMode::FullAccess,
                &turn,
                &[UserInput::Text {
                    text: "hello".to_owned(),
                    text_elements: Vec::new(),
                }],
                pioneer_protocol::PersistedActorRef::System,
            )
            .await
            .expect("turn start should persist");
        crud_store
            .materialize_item_started(
                ItemStartedNotification {
                    workspace_id: thread.workspace_id.clone(),
                    thread_id: thread.id.clone(),
                    turn_id: turn.id.clone(),
                    item: TurnItem::Reasoning {
                        id: item_id.to_owned(),
                        summary: Vec::new(),
                        content: Vec::new(),
                    },
                },
                timestamp + 1,
            )
            .await
            .expect("item start should create running attempt");
        crud_store
            .configure_turn_item_attempt_deadlines(
                turn.id.as_str(),
                item_id,
                timestamp + 1,
                Some(timestamp + 2),
                Some(timestamp + 2),
                Some(timestamp + 2),
            )
            .await
            .expect("deadlines should be configured");

        let candidates = crud_store
            .list_timeout_candidates(timestamp + 3, 1)
            .await
            .expect("timeout candidate query should succeed");
        assert_eq!(candidates.len(), 1);
        assert!(
            crud_store
                .transition_timeout_candidate(&candidates[0], timestamp + 3)
                .await
                .expect("timeout transition should succeed")
        );

        crud_store
            .materialize_turn_completed(
                TurnCompletedNotification {
                    workspace_id: thread.workspace_id.clone(),
                    thread_id: thread.id.clone(),
                    turn: pioneer_protocol::Turn {
                        work_owner: Default::default(),
                        id: turn.id.clone(),
                        status: TurnStatus::Completed,
                        turn_kind: Default::default(),
                        origin: Default::default(),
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
                },
                timestamp + 4,
            )
            .await
            .expect("turn completion should persist");

        let events = coordinator
            .run_ready_jobs(timestamp + 5, 64)
            .await
            .expect("recovery worker should run");

        assert!(events.is_empty());
        assert_eq!(
            crud_store
                .count_recovery_jobs_for_turn(turn.id.as_str())
                .await
                .unwrap(),
            0
        );
        assert!(
            crud_store
                .list_unqueued_timeout_candidates(64)
                .await
                .expect("backfill candidates should reload")
                .is_empty(),
            "terminal-turn timeout should be marked non-recoverable"
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn timeout_backfill_suppresses_recovery_when_turn_progressed_after_item() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let timestamp = 1_700_000_000;
        let thread = Thread {
            context_window: None,
            service_mode: None,
            context_authority: None,
            workspace_id: "ws_timeout_liveness".to_owned(),
            id: "thr_timeout_liveness".to_owned(),
            name: None,
            preview: String::new(),
            preview_author: None,
            mode: ThreadMode::Agent,
            model: "test-model".to_owned(),
            model_provider: "echo".to_owned(),
            reasoning_effort: None,
            created_at: timestamp,
            updated_at: timestamp,
            status: ThreadStatus::Active,
            origin_kind: ThreadOriginKind::User,
            sidebar_visibility: ThreadSidebarVisibility::Visible,
            agent_nickname: None,
            agent_role: None,
            visibility: None,
            turns: Vec::new(),
        };
        let turn = pioneer_protocol::Turn {
            work_owner: Default::default(),
            id: "turn_timeout_liveness".to_owned(),
            status: TurnStatus::InProgress,
            turn_kind: Default::default(),
            origin: Default::default(),
            mode: Default::default(),
            author: None,
            reply_to_turn_id: None,
            mentions: Vec::new(),
            message_revision: 0,
            message_deleted: false,
            error: None,
            prompt_manifest: None,
            permission_profile: pioneer_protocol::default_turn_permission_profile_snapshot(),
        };
        let stale_item_id = "reasoning_stale_frontier";
        let later_item_id = "agent_message_after_stale_reasoning";

        {
            use sea_orm::EntityTrait;
            pioneer_entity::workspace::Entity::insert(pioneer_entity::workspace::ActiveModel {
                id: sea_orm::Set(thread.workspace_id.clone()),
                name: sea_orm::Set("Observation fixture".to_owned()),
                is_active: sea_orm::Set(true),
                is_current: sea_orm::Set(false),
                ..Default::default()
            })
            .exec(&crud_store.database_connection())
            .await
            .expect("observation workspace should exist");
        }
        crud_store
            .materialize_turn_start(
                &thread,
                SandboxMode::FullAccess,
                &turn,
                &[UserInput::Text {
                    text: "continue".to_owned(),
                    text_elements: Vec::new(),
                }],
                pioneer_protocol::PersistedActorRef::System,
            )
            .await
            .expect("turn start should persist");
        crud_store
            .materialize_item_started(
                ItemStartedNotification {
                    workspace_id: thread.workspace_id.clone(),
                    thread_id: thread.id.clone(),
                    turn_id: turn.id.clone(),
                    item: TurnItem::Reasoning {
                        id: stale_item_id.to_owned(),
                        summary: Vec::new(),
                        content: Vec::new(),
                    },
                },
                timestamp + 1,
            )
            .await
            .expect("stale item start should persist");
        crud_store
            .configure_turn_item_attempt_deadlines(
                turn.id.as_str(),
                stale_item_id,
                timestamp + 1,
                Some(timestamp + 2),
                Some(timestamp + 2),
                Some(timestamp + 2),
            )
            .await
            .expect("deadlines should be configured");
        let later_item = TurnItem::AgentMessage {
            id: later_item_id.to_owned(),
            text: "still working".to_owned(),
            phase: AgentMessagePhase::FinalAnswer,
            markdown: None,
            markdown_version: None,
        };
        crud_store
            .materialize_item_started(
                ItemStartedNotification {
                    workspace_id: thread.workspace_id.clone(),
                    thread_id: thread.id.clone(),
                    turn_id: turn.id.clone(),
                    item: later_item.clone(),
                },
                timestamp + 10,
            )
            .await
            .expect("later item start should persist");
        crud_store
            .materialize_item_completed(
                ItemCompletedNotification {
                    workspace_id: thread.workspace_id.clone(),
                    thread_id: thread.id.clone(),
                    turn_id: turn.id.clone(),
                    item: later_item,
                },
                timestamp + 11,
            )
            .await
            .expect("later item completion should persist");

        let candidates = crud_store
            .list_timeout_candidates(timestamp + 12, 8)
            .await
            .expect("timeout candidate query should succeed");
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].item_id, stale_item_id);
        assert!(
            crud_store
                .transition_timeout_candidate(&candidates[0], timestamp + 12)
                .await
                .expect("timeout transition should succeed")
        );

        let events = coordinator
            .run_ready_jobs(timestamp + 13, 64)
            .await
            .expect("recovery worker should run");

        assert!(
            events.is_empty(),
            "live turn item timeout must not enqueue recovery"
        );
        assert_eq!(
            crud_store
                .count_recovery_jobs_for_turn(turn.id.as_str())
                .await
                .unwrap(),
            0
        );
        assert!(
            crud_store
                .list_unqueued_timeout_candidates(64)
                .await
                .expect("backfill candidates should reload")
                .is_empty(),
            "suppressed timeout should not be backfilled into recovery later"
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn late_provider_failure_after_timeout_is_stale_noop() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let turn_id = "turn_late_provider_failure";
        let workspace = "late-timeout-workspace";
        let thread = "late-timeout-thread";
        materialize_turn_with_tool_item(
            &crud_store,
            workspace,
            thread,
            turn_id,
            "fixture-tool",
            None,
        )
        .await;
        let start_reasoning = |id: &'static str| {
            let store = crud_store.clone();
            async move {
                store
                    .materialize_item_started_with_attempt_deadlines(
                        ItemStartedNotification {
                            workspace_id: workspace.into(),
                            thread_id: thread.into(),
                            turn_id: turn_id.into(),
                            item: TurnItem::Reasoning {
                                id: id.into(),
                                summary: vec![],
                                content: vec![],
                            },
                        },
                        1_700_000_001,
                        pioneer_crud::TurnItemAttemptDeadlines {
                            hard_deadline_at_unix: Some(1_700_000_003),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
            }
        };
        start_reasoning("previous_reasoning").await;
        let job = coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: turn_id.to_owned(),
                    item_id: "original_reasoning".to_owned(),
                    item_type: TurnItemType::Reasoning,
                    failure: provider_failure(ProviderFailureClass::NetworkTransient, "first"),
                },
                1_700_000_000,
            )
            .await
            .expect("initial provider failure should enqueue")
            .into_job();
        let active_attempt_id = claim_and_activate(crud_store.as_ref(), job.id.as_str()).await;
        start_reasoning("recovery_reasoning").await;
        let candidates = crud_store
            .list_timeout_candidates(1_700_000_004, 8)
            .await
            .unwrap();
        let old = candidates
            .iter()
            .find(|candidate| candidate.item_id == "previous_reasoning")
            .unwrap();
        let current = candidates
            .iter()
            .find(|candidate| candidate.item_id == "recovery_reasoning")
            .unwrap();
        assert_eq!(old.started_at_unix, current.started_at_unix);
        for candidate in [old, current] {
            assert!(
                crud_store
                    .transition_timeout_candidate(candidate, 1_700_000_004)
                    .await
                    .unwrap()
            );
        }
        assert!(matches!(
            coordinator
                .record_recovery_timeout_failure(old, 1_700_000_004)
                .await
                .unwrap(),
            RecoveryTimeoutOutcome::Stale
        ));
        let still_active = crud_store.get_recovery_job(&job.id).await.unwrap().unwrap();
        assert_eq!(
            still_active.active_attempt_id.as_deref(),
            Some(active_attempt_id.as_str())
        );
        assert_eq!(still_active.run_count, 0);

        let RecoveryTimeoutOutcome::Recorded(job_id, timeout_events) = coordinator
            .record_recovery_timeout_failure(current, 1_700_000_004)
            .await
            .expect("timeout inside active recovery should be recorded")
        else {
            panic!("active recovery job should be used");
        };
        assert_eq!(job_id, job.id);
        assert_eq!(
            crud_store
                .count_recovery_jobs_for_turn(turn_id)
                .await
                .unwrap(),
            1
        );
        let immediate = crud_store
            .get_recovery_job(job.id.as_str())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(immediate.status, RecoveryJobStatus::Pending);
        assert_eq!(immediate.run_count, 1);
        assert!(matches!(
            timeout_events.as_slice(),
            [RecoveryCoordinatorEvent::RetryScheduled { job_id, .. }] if job_id.as_str() == job.id.as_str()
        ));

        let late_events = coordinator
            .record_recovery_provider_failure(
                job.id.as_str(),
                active_attempt_id.as_str(),
                provider_failure(
                    ProviderFailureClass::NetworkTransient,
                    "late provider failure after timeout",
                ),
                1_700_000_005,
                None,
            )
            .await
            .expect("late stale provider failure should not error");
        assert!(late_events.is_empty());

        let reloaded = crud_store
            .get_recovery_job(job.id.as_str())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reloaded.status, RecoveryJobStatus::Pending);
        assert_eq!(reloaded.run_count, 1);
        assert!(reloaded.active_attempt_id.is_none());
    }

    #[pioneer_postgres_test::postgres_test]
    async fn unavailable_cli_runtime_reconciliation_requeues_without_consuming_an_attempt() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let job = coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: "turn_cli_runtime_temporarily_unavailable".to_owned(),
                    item_id: "reasoning_1".to_owned(),
                    item_type: TurnItemType::Reasoning,
                    failure: provider_failure(ProviderFailureClass::NetworkTransient, "first"),
                },
                1_700_000_000,
            )
            .await
            .expect("initial recovery should enqueue")
            .into_job();
        let active_attempt_id = claim_and_activate(crud_store.as_ref(), job.id.as_str()).await;

        let events = coordinator
            .defer_cli_runtime_attempt_unavailable(
                job.id.as_str(),
                active_attempt_id.as_str(),
                "runtime process is restarting".to_owned(),
                1_700_000_010,
            )
            .await
            .expect("temporary unavailability should defer recovery");
        assert!(events.is_empty());

        let deferred = crud_store
            .get_recovery_job(job.id.as_str())
            .await
            .expect("deferred recovery should load")
            .expect("deferred recovery should exist");
        assert_eq!(deferred.status, RecoveryJobStatus::Pending);
        assert_eq!(deferred.run_count, 0);
        assert_eq!(
            deferred.provider_attempt_number,
            job.provider_attempt_number
        );
        assert!(deferred.active_attempt_id.is_none());
        assert_eq!(deferred.next_run_at_unix, 1_700_000_015);

        let stale_events = coordinator
            .defer_cli_runtime_attempt_unavailable(
                job.id.as_str(),
                active_attempt_id.as_str(),
                "late duplicate".to_owned(),
                1_700_000_011,
            )
            .await
            .expect("late duplicate should be an idempotent no-op");
        assert!(stale_events.is_empty());
    }

    #[pioneer_postgres_test::postgres_test]
    async fn active_recovery_watchdog_does_not_use_hidden_three_minute_ceiling() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let turn_id = "turn_active_recovery_watchdog";
        let job = coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: turn_id.to_owned(),
                    item_id: "reasoning_1".to_owned(),
                    item_type: TurnItemType::Reasoning,
                    failure: provider_failure(ProviderFailureClass::NetworkTransient, "first"),
                },
                1_700_000_000,
            )
            .await
            .expect("initial provider failure should enqueue")
            .into_job();
        let active_attempt_id = claim_and_activate(crud_store.as_ref(), job.id.as_str()).await;

        // The provider-failure policy allows a 15-minute recovery episode.
        // Crossing the historical three-minute implementation detail must not
        // retry or terminalize a still-owned attempt by itself.
        let events = coordinator
            .run_ready_jobs(1_700_000_182, 64)
            .await
            .expect("active watchdog should inspect the still-live attempt");

        assert!(events.is_empty());
        let reloaded = crud_store
            .get_recovery_job(job.id.as_str())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reloaded.status, RecoveryJobStatus::Active);
        assert_eq!(reloaded.run_count, 0);
        assert_eq!(
            reloaded.active_attempt_id.as_deref(),
            Some(active_attempt_id.as_str())
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn due_drain_does_not_expire_active_episode_but_audit_does() {
        let (store, coordinator) = setup_coordinator().await;
        let job = coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: "turn_split_audit".into(),
                    item_id: "reasoning".into(),
                    item_type: TurnItemType::Reasoning,
                    failure: provider_failure(ProviderFailureClass::NetworkTransient, "failure"),
                },
                1_700_000_000,
            )
            .await
            .unwrap()
            .into_job();
        claim_and_activate(store.as_ref(), &job.id).await;
        assert!(
            coordinator
                .run_due_jobs(1_700_000_901, 64)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store
                .get_recovery_job(&job.id)
                .await
                .unwrap()
                .unwrap()
                .status,
            RecoveryJobStatus::Active
        );
        assert!(matches!(
            coordinator
                .run_supervision_audits(1_700_000_901, 64)
                .await
                .unwrap()
                .as_slice(),
            [RecoveryCoordinatorEvent::RecoveryExhausted(_)]
        ));
    }

    #[pioneer_postgres_test::postgres_test]
    async fn watchdog_commit_rejects_progress_after_preparation_and_retains_episode() {
        let (store, coordinator) = setup_coordinator().await;
        let turn_id = "turn_watchdog_progress_race";
        materialize_turn_with_tool_item(
            store.as_ref(),
            "ws_watchdog_race",
            "thr_watchdog_race",
            turn_id,
            "tool",
            None,
        )
        .await;
        let now = chrono::Utc::now().timestamp();
        let job = coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: turn_id.into(),
                    item_id: "reasoning".into(),
                    item_type: TurnItemType::Reasoning,
                    failure: provider_failure(ProviderFailureClass::NetworkTransient, "failure"),
                },
                now - 1_000,
            )
            .await
            .unwrap()
            .into_job();
        let claimed = store
            .claim_due_recovery_jobs(now - 999, 45, 1)
            .await
            .unwrap();
        assert!(matches!(
            store
                .mark_claimed_recovery_job_active(
                    &job.id,
                    claimed[0].claim_token.as_deref().unwrap(),
                    "watchdog_attempt",
                    now - 999
                )
                .await
                .unwrap(),
            ClaimedRecoveryActivation::Activated
        ));
        let prepared = store.get_recovery_job(&job.id).await.unwrap().unwrap();
        let observed = store.get_turn_liveness(turn_id).await.unwrap();
        assert!(
            store
                .observe_turn_runtime_activity(turn_id, "item/confirmed_external_activity", now + 1)
                .await
                .unwrap()
        );
        assert!(
            !store
                .apply_recovery_watchdog_failure(
                    &prepared,
                    RecoveryJobStatus::Exhausted,
                    None,
                    Some("stale watchdog".into()),
                    None,
                    now,
                    observed.as_ref()
                )
                .await
                .unwrap()
        );
        let retained = store.get_recovery_job(&job.id).await.unwrap().unwrap();
        assert_eq!(retained.status, RecoveryJobStatus::Active);
        assert_eq!(retained.claim_token, prepared.claim_token);
        assert_eq!(retained.run_count, prepared.run_count);
        assert!(
            coordinator
                .run_supervision_audits(now, 64)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn watchdog_preserves_strict_budget_and_backwards_clock_retry() {
        let (store, coordinator) = setup_coordinator().await;
        let start = 1_700_000_000;
        let job = coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: "turn_watchdog_clock".into(),
                    item_id: "reasoning".into(),
                    item_type: TurnItemType::Reasoning,
                    failure: provider_failure(ProviderFailureClass::NetworkTransient, "failure"),
                },
                start,
            )
            .await
            .unwrap()
            .into_job();
        claim_and_activate(store.as_ref(), &job.id).await;
        assert_eq!(
            coordinator.next_supervision_deadline(start).await.unwrap(),
            Some(start + 901),
            "strict watchdog expiry must not be rounded to a periodic control cadence"
        );
        for now in [start - 3600, start + 900] {
            assert!(
                coordinator
                    .run_supervision_audits(now, 64)
                    .await
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(
                store
                    .get_recovery_job(&job.id)
                    .await
                    .unwrap()
                    .unwrap()
                    .status,
                RecoveryJobStatus::Active
            );
        }
        assert!(
            !coordinator
                .run_supervision_audits(start + 901, 64)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            coordinator
                .next_supervision_deadline(start + 901)
                .await
                .unwrap(),
            None,
            "a terminal episode no longer owns a watchdog deadline"
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn active_scan_advances_through_healthy_and_legacy_raw_poison_values() {
        let (store, coordinator) = setup_coordinator().await;
        let now = chrono::Utc::now().timestamp();
        for index in 0..5 {
            let job = coordinator
                .enqueue_provider_failure_job(
                    &ProviderFailureCandidate {
                        turn_id: format!("turn_scan_{index}"),
                        item_id: "reasoning".into(),
                        item_type: TurnItemType::Reasoning,
                        failure: provider_failure(
                            ProviderFailureClass::NetworkTransient,
                            "failure",
                        ),
                    },
                    now - 1000,
                )
                .await
                .unwrap()
                .into_job();
            let claimed = store
                .claim_due_recovery_jobs(now - 999, 45, 1)
                .await
                .unwrap();
            assert!(matches!(
                store
                    .mark_claimed_recovery_job_active(
                        &job.id,
                        claimed[0].claim_token.as_deref().unwrap(),
                        &format!("attempt_{index}"),
                        now - 999
                    )
                    .await
                    .unwrap(),
                ClaimedRecoveryActivation::Activated
            ));
        }
        // Use the same SQL ordering as the watchdog. Native locale ordering
        // can differ from Rust's bytewise comparison of mixed-case IDs.
        let upper = store.active_recovery_job_upper_id().await.unwrap().unwrap();
        let jobs = store
            .list_active_recovery_job_page(None, &upper, 5)
            .await
            .unwrap();
        assert_eq!(jobs.len(), 5);
        materialize_turn_with_tool_item(
            store.as_ref(),
            "ws_scan",
            "thr_scan",
            &jobs[0].turn_id,
            "tool",
            None,
        )
        .await;
        assert!(
            store
                .observe_turn_runtime_activity(&jobs[0].turn_id, "Runtime/activity", now + 1)
                .await
                .unwrap()
        );
        // The schema enforces valid JSON. A value with the wrong policy shape
        // must still let later rows progress through the active scan.
        let row = pioneer_entity::recovery_job::Entity::find_by_id(jobs[1].id.clone())
            .one(&store.database_connection())
            .await
            .unwrap()
            .unwrap();
        let mut row: pioneer_entity::recovery_job::ActiveModel = row.into();
        row.policy_snapshot = Set(serde_json::json!("invalid policy shape").to_string());
        row.update(&store.database_connection()).await.unwrap();
        for (index, unknown_action) in [(2, true), (3, false)] {
            let row = pioneer_entity::recovery_job::Entity::find_by_id(jobs[index].id.clone())
                .one(&store.database_connection())
                .await
                .unwrap()
                .unwrap();
            let mut row: pioneer_entity::recovery_job::ActiveModel = row.into();
            if unknown_action {
                row.action = Set("unknown_legacy_action".into());
            } else {
                row.error_class = Set(Some("unknown_legacy_class".into()));
            }
            row.update(&store.database_connection()).await.unwrap();
        }

        assert!(
            coordinator
                .expire_active_recovery_jobs(now, 1)
                .await
                .unwrap()
                .is_empty()
        );
        for _ in 0..4 {
            assert!(
                !coordinator
                    .expire_active_recovery_jobs(now, 1)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
        assert_eq!(
            store
                .get_recovery_job(&jobs[0].id)
                .await
                .unwrap()
                .unwrap()
                .status,
            RecoveryJobStatus::Active
        );
        for job in &jobs[1..] {
            assert_eq!(
                store
                    .get_recovery_job(&job.id)
                    .await
                    .unwrap()
                    .unwrap()
                    .status,
                RecoveryJobStatus::Exhausted
            );
        }
    }

    #[pioneer_postgres_test::postgres_test]
    async fn supervision_storage_error_does_not_hide_independent_due_terminal_job() {
        let (store, coordinator) = setup_coordinator().await;
        let active = coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: "turn_audit_error".into(),
                    item_id: "reasoning".into(),
                    item_type: TurnItemType::Reasoning,
                    failure: provider_failure(ProviderFailureClass::NetworkTransient, "transient"),
                },
                1_700_000_000,
            )
            .await
            .unwrap()
            .into_job();
        claim_and_activate(store.as_ref(), &active.id).await;
        let terminal = coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: "turn_independent_due".into(),
                    item_id: "reasoning".into(),
                    item_type: TurnItemType::Reasoning,
                    failure: provider_failure(
                        ProviderFailureClass::UnsupportedParameter,
                        "permanent",
                    ),
                },
                1_700_000_000,
            )
            .await
            .unwrap()
            .into_job();
        // Deliberate storage-failure fixture, not an alternate application path.
        store
            .database_connection()
            .execute_unprepared("DROP TABLE turn_liveness")
            .await
            .unwrap();
        let events = coordinator.run_ready_jobs(1_700_000_011, 64).await.unwrap();
        assert!(events.iter().any(|event| matches!(event,
            RecoveryCoordinatorEvent::RecoveryExhausted(value) if value.job_id == terminal.id)));
        assert_eq!(
            store
                .get_recovery_job(&active.id)
                .await
                .unwrap()
                .unwrap()
                .status,
            RecoveryJobStatus::Active
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn changed_policy_rejects_prepared_watchdog_and_next_audit_uses_new_budget() {
        let (store, coordinator) = setup_coordinator().await;
        let start = 1_700_000_000;
        let job = coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: "turn_policy_race".into(),
                    item_id: "reasoning".into(),
                    item_type: TurnItemType::Reasoning,
                    failure: provider_failure(ProviderFailureClass::NetworkTransient, "failure"),
                },
                start,
            )
            .await
            .unwrap()
            .into_job();
        claim_and_activate(store.as_ref(), &job.id).await;
        let prepared = store.get_recovery_job(&job.id).await.unwrap().unwrap();
        let row = pioneer_entity::recovery_job::Entity::find_by_id(job.id.clone())
            .one(&store.database_connection())
            .await
            .unwrap()
            .unwrap();
        let mut policy = prepared.policy_snapshot.clone();
        policy["max_wall_clock_secs"] = serde_json::json!(3600);
        let mut row: pioneer_entity::recovery_job::ActiveModel = row.into();
        row.policy_snapshot = Set(policy.to_string());
        row.update(&store.database_connection()).await.unwrap();
        assert!(
            !store
                .apply_recovery_watchdog_failure(
                    &prepared,
                    RecoveryJobStatus::Exhausted,
                    None,
                    Some("old budget".into()),
                    None,
                    start + 901,
                    None
                )
                .await
                .unwrap()
        );
        assert!(
            coordinator
                .expire_active_recovery_jobs(start + 901, 64)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store
                .get_recovery_job(&job.id)
                .await
                .unwrap()
                .unwrap()
                .status,
            RecoveryJobStatus::Active
        );
    }

    #[test]
    fn periodic_item_heartbeat_is_not_recovery_progress() {
        assert!(!is_causal_recovery_progress("item/heartbeat"));
        assert!(!is_causal_recovery_progress("runtime/observed_in_progress"));
        assert!(is_causal_recovery_progress(
            "item/confirmed_external_activity"
        ));
        assert!(is_causal_recovery_progress("item/snapshot_updated"));
        assert!(is_causal_recovery_progress(
            "turn/execution_window_continued"
        ));
    }

    #[pioneer_postgres_test::postgres_test]
    async fn terminal_active_recovery_exhausts_after_duplicate_pending_job_is_rejected() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let turn_id = "turn_terminal_active_cancels_pending";
        let active_job = coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: turn_id.to_owned(),
                    item_id: "reasoning_1".to_owned(),
                    item_type: TurnItemType::Reasoning,
                    failure: provider_failure(ProviderFailureClass::NetworkTransient, "first"),
                },
                1_700_000_000,
            )
            .await
            .expect("initial provider failure should enqueue")
            .into_job();
        let _active_attempt_id =
            claim_and_activate(crud_store.as_ref(), active_job.id.as_str()).await;
        let duplicate_error = crud_store
            .enqueue_recovery_job(
                turn_id.to_owned(),
                "reasoning_duplicate".to_owned(),
                TurnItemType::Reasoning,
                None,
                RecoveryTrigger::ProviderError,
                RecoveryAction::RetryWithBackoff,
                Some("duplicate pending".to_owned()),
                Some(ProviderFailureClass::NetworkTransient),
                None,
                None,
                0,
                3,
                serde_json::json!({}),
                serde_json::json!({}),
                1_700_000_000,
            )
            .await
            .expect_err("a second unresolved recovery episode must be rejected");
        assert_duplicate_recovery(&duplicate_error);

        let events = coordinator
            .run_ready_jobs(1_700_000_901, 64)
            .await
            .expect("active watchdog should expire the recovery job");

        assert!(matches!(
            events.as_slice(),
            [RecoveryCoordinatorEvent::RecoveryExhausted(outcome)]
                if outcome.job_id == active_job.id && outcome.status == RecoveryJobStatus::Exhausted
        ));
        let active = crud_store
            .get_recovery_job(active_job.id.as_str())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(active.status, RecoveryJobStatus::Exhausted);
        assert_eq!(
            active.diagnostic,
            Some(terminal_diagnostic(
                &active_job,
                pioneer_protocol::RecoveryStopReason::WallClockExhausted,
            ))
        );
        assert_eq!(active.run_count, 1);
        assert!(active.active_attempt_id.is_none());
        assert_eq!(
            crud_store
                .count_recovery_jobs_for_turn(turn_id)
                .await
                .unwrap(),
            1
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn duplicate_terminal_job_is_rejected_while_turn_has_active_recovery() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let turn_id = "turn_pending_waits_for_active_recovery";
        let active_job = coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: turn_id.to_owned(),
                    item_id: "reasoning_active".to_owned(),
                    item_type: TurnItemType::Reasoning,
                    failure: provider_failure(ProviderFailureClass::NetworkTransient, "first"),
                },
                1_700_000_000,
            )
            .await
            .expect("initial provider failure should enqueue")
            .into_job();
        let active_attempt_id =
            claim_and_activate(crud_store.as_ref(), active_job.id.as_str()).await;
        let duplicate_error = crud_store
            .enqueue_recovery_job(
                turn_id.to_owned(),
                "reasoning_terminal_duplicate".to_owned(),
                TurnItemType::Reasoning,
                None,
                RecoveryTrigger::ProviderError,
                RecoveryAction::MarkFailed,
                Some("duplicate terminal pending".to_owned()),
                Some(ProviderFailureClass::InvalidRequest),
                None,
                None,
                0,
                0,
                serde_json::json!({}),
                serde_json::json!({}),
                1_700_000_001,
            )
            .await
            .expect_err("a second unresolved terminal episode must be rejected");
        assert_duplicate_recovery(&duplicate_error);

        let events = coordinator
            .run_ready_jobs(1_700_000_002, 64)
            .await
            .expect("pending job should wait behind active recovery");

        assert!(events.is_empty());
        let active = crud_store
            .get_recovery_job(active_job.id.as_str())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(active.status, RecoveryJobStatus::Active);
        assert_eq!(
            active.active_attempt_id.as_deref(),
            Some(active_attempt_id.as_str())
        );
        assert_eq!(
            crud_store
                .count_recovery_jobs_for_turn(turn_id)
                .await
                .unwrap(),
            1
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn provider_failure_inside_recovery_exhausts_same_job_when_attempts_are_spent() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let job = coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: "turn_exhaust_recovery_job".to_owned(),
                    item_id: "reasoning_1".to_owned(),
                    item_type: TurnItemType::Reasoning,
                    failure: provider_failure(ProviderFailureClass::ModelNotFound, "missing"),
                },
                1_700_000_000,
            )
            .await
            .expect("initial provider failure should enqueue")
            .into_job();
        let active_attempt_id = claim_and_activate(crud_store.as_ref(), job.id.as_str()).await;

        let events = coordinator
            .record_recovery_provider_failure(
                job.id.as_str(),
                active_attempt_id.as_str(),
                provider_failure(ProviderFailureClass::ModelNotFound, "still missing"),
                1_700_000_002,
                None,
            )
            .await
            .expect("active recovery failure should be recorded");

        assert!(matches!(
            events.as_slice(),
            [RecoveryCoordinatorEvent::RecoveryExhausted(outcome)] if outcome.job_id == job.id
        ));
        let reloaded = crud_store
            .get_recovery_job(job.id.as_str())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reloaded.status, RecoveryJobStatus::Exhausted);
        assert_eq!(reloaded.run_count, 1);
        assert_eq!(reloaded.provider_attempt_number, 1);
    }

    #[pioneer_postgres_test::postgres_test]
    async fn tool_recovery_success_closes_job_before_turn_completion() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let turn_id = "turn_tool_recovery_success";
        let job = coordinator
            .enqueue_timeout_job(
                &timeout_candidate(
                    "attempt_tool_timeout",
                    turn_id,
                    "tool_1",
                    TurnItemType::DynamicToolCall,
                ),
                1_700_000_000,
            )
            .await
            .expect("timeout should enqueue recovery")
            .into_job();
        let active_attempt_id = claim_and_activate(crud_store.as_ref(), job.id.as_str()).await;
        let recovery = recovery_context(job.id.as_str(), active_attempt_id.as_str());

        let events = coordinator
            .succeed_active_recovery_attempt(turn_id, &recovery, 1_700_000_002)
            .await
            .expect("tool recovery success should close active job");

        assert!(matches!(
            events.as_slice(),
            [RecoveryCoordinatorEvent::RecoverySucceeded { job_id, .. }] if job_id == &job.id
        ));
        let reloaded = crud_store
            .get_recovery_job(job.id.as_str())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reloaded.status, RecoveryJobStatus::Succeeded);
        assert!(reloaded.active_attempt_id.is_none());

        let next = coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: turn_id.to_owned(),
                    item_id: "reasoning_after_tool_recovery".to_owned(),
                    item_type: TurnItemType::Reasoning,
                    failure: provider_failure(ProviderFailureClass::NetworkTransient, "new"),
                },
                1_700_000_003,
            )
            .await
            .expect("new failure should create a fresh recovery job");

        assert!(matches!(next, RecoveryJobEnqueueOutcome::Created(_)));
        assert_eq!(
            crud_store
                .count_recovery_jobs_for_turn(turn_id)
                .await
                .unwrap(),
            2
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn turn_completion_succeeds_after_duplicate_pending_recovery_is_rejected() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let turn_id = "turn_completion_cancels_pending";
        let active_job = coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: turn_id.to_owned(),
                    item_id: "reasoning_1".to_owned(),
                    item_type: TurnItemType::Reasoning,
                    failure: provider_failure(ProviderFailureClass::NetworkTransient, "first"),
                },
                1_700_000_000,
            )
            .await
            .expect("initial provider failure should enqueue")
            .into_job();
        let active_attempt_id =
            claim_and_activate(crud_store.as_ref(), active_job.id.as_str()).await;

        let duplicate_error = crud_store
            .enqueue_recovery_job(
                turn_id.to_owned(),
                "reasoning_stale".to_owned(),
                TurnItemType::Reasoning,
                None,
                RecoveryTrigger::ProviderError,
                RecoveryAction::RetryWithBackoff,
                Some("stale duplicate".to_owned()),
                None,
                None,
                None,
                0,
                3,
                serde_json::json!({}),
                serde_json::json!({}),
                1_700_000_001,
            )
            .await
            .expect_err("a second unresolved recovery episode must be rejected");
        assert_duplicate_recovery(&duplicate_error);

        let recovery = recovery_context(active_job.id.as_str(), active_attempt_id.as_str());
        let events = coordinator
            .complete_active_recovery_for_turn(turn_id, Some(&recovery), 1_700_000_002)
            .await
            .expect("turn completion should complete active recovery");
        assert!(matches!(
            events.as_slice(),
            [RecoveryCoordinatorEvent::RecoverySucceeded { job_id, .. }] if job_id == &active_job.id
        ));

        let active = crud_store
            .get_recovery_job(active_job.id.as_str())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(active.status, RecoveryJobStatus::Succeeded);
        assert_eq!(active.run_count, 1);
        assert_eq!(active.provider_attempt_number, 1);
        assert_eq!(
            crud_store
                .count_recovery_jobs_for_turn(turn_id)
                .await
                .unwrap(),
            1
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn turn_block_marks_active_recovery_blocked_without_exhausted_event() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let turn_id = "turn_block_blocks_recovery";
        let active_job = coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: turn_id.to_owned(),
                    item_id: "reasoning_1".to_owned(),
                    item_type: TurnItemType::Reasoning,
                    failure: provider_failure(ProviderFailureClass::NetworkTransient, "first"),
                },
                1_700_000_000,
            )
            .await
            .expect("initial provider failure should enqueue")
            .into_job();
        let active_attempt_id =
            claim_and_activate(crud_store.as_ref(), active_job.id.as_str()).await;

        let duplicate_error = crud_store
            .enqueue_recovery_job(
                turn_id.to_owned(),
                "reasoning_stale".to_owned(),
                TurnItemType::Reasoning,
                None,
                RecoveryTrigger::ProviderError,
                RecoveryAction::RetryWithBackoff,
                Some("stale duplicate".to_owned()),
                None,
                None,
                None,
                0,
                3,
                serde_json::json!({}),
                serde_json::json!({}),
                1_700_000_001,
            )
            .await
            .expect_err("a second unresolved recovery episode must be rejected");
        assert_duplicate_recovery(&duplicate_error);

        let recovery = recovery_context(active_job.id.as_str(), active_attempt_id.as_str());
        let events = coordinator
            .block_active_recoveries_for_turn(
                turn_id,
                Some(&recovery),
                "total window budget exhausted",
                1_700_000_002,
            )
            .await
            .expect("turn block should close active recovery");
        assert!(
            events.is_empty(),
            "blocked recovery must not emit failed/exhausted recovery events"
        );

        let active = crud_store
            .get_recovery_job(active_job.id.as_str())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(active.status, RecoveryJobStatus::Blocked);
        assert_eq!(
            active.last_error.as_deref(),
            Some("total window budget exhausted")
        );
        assert!(active.active_attempt_id.is_none());

        assert_eq!(
            crud_store
                .count_recovery_jobs_for_turn(turn_id)
                .await
                .unwrap(),
            1
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn active_transient_recovery_uses_persisted_policy_snapshot() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let turn_id = "turn_persisted_policy_snapshot";
        let job = crud_store
            .enqueue_recovery_job(
                turn_id.to_owned(),
                "reasoning_1".to_owned(),
                TurnItemType::Reasoning,
                None,
                RecoveryTrigger::ProviderError,
                RecoveryAction::RetryWithBackoff,
                Some("persisted policy regression".to_owned()),
                Some(ProviderFailureClass::NetworkTransient),
                None,
                None,
                0,
                5,
                serde_json::json!({
                    "base_backoff_secs": 7,
                    "max_attempts": 5,
                    "max_wall_clock_secs": 300,
                    "no_progress_limit": 5,
                }),
                serde_json::json!({
                    "base_backoff_secs": 7,
                    "max_attempts": 5,
                    "max_wall_clock_secs": 300,
                    "no_progress_limit": 5,
                }),
                1_700_000_000,
            )
            .await
            .expect("job should enqueue with persisted policy");
        let active_attempt_id = claim_and_activate(crud_store.as_ref(), job.id.as_str()).await;

        let events = coordinator
            .record_recovery_provider_failure(
                job.id.as_str(),
                active_attempt_id.as_str(),
                provider_failure(ProviderFailureClass::NetworkTransient, "connection reset"),
                1_700_000_002,
                None,
            )
            .await
            .expect("active recovery failure should use persisted policy");

        assert!(matches!(
            events.as_slice(),
            [RecoveryCoordinatorEvent::RetryScheduled { job_id, .. }] if job_id == &job.id
        ));
        let reloaded = crud_store
            .get_recovery_job(job.id.as_str())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reloaded.status, RecoveryJobStatus::Pending);
        assert_eq!(reloaded.run_count, 1);
    }

    #[pioneer_postgres_test::postgres_test]
    async fn non_retryable_provider_failure_inside_active_recovery_is_not_rescheduled() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let job = coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: "turn_active_then_invalid".to_owned(),
                    item_id: "reasoning_1".to_owned(),
                    item_type: TurnItemType::Reasoning,
                    failure: provider_failure(
                        ProviderFailureClass::NetworkTransient,
                        "connection reset",
                    ),
                },
                1_700_000_000,
            )
            .await
            .expect("transient provider failure should enqueue")
            .into_job();
        let active_attempt_id = claim_and_activate(crud_store.as_ref(), job.id.as_str()).await;

        let events = coordinator
            .record_recovery_provider_failure(
                job.id.as_str(),
                active_attempt_id.as_str(),
                provider_failure(
                    ProviderFailureClass::ProviderRejected,
                    "HTTP 400 unchanged request",
                ),
                1_700_000_002,
                None,
            )
            .await
            .expect("request rejection should terminalize active recovery");

        assert!(matches!(
            events.as_slice(),
            [RecoveryCoordinatorEvent::RecoveryExhausted(outcome)]
                if outcome.job_id == job.id
                    && outcome.status == RecoveryJobStatus::Failed
                    && outcome.error_message.contains("final under the recovery policy")
        ));
        let reloaded = crud_store
            .get_recovery_job(job.id.as_str())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reloaded.status, RecoveryJobStatus::Failed);
        assert_eq!(reloaded.run_count, 1);
    }

    #[pioneer_postgres_test::postgres_test]
    async fn invalid_request_provider_policy_marks_failed_without_retry() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let job = coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: "turn_invalid_request_recovery_job".to_owned(),
                    item_id: "reasoning_1".to_owned(),
                    item_type: TurnItemType::Reasoning,
                    failure: provider_failure(ProviderFailureClass::InvalidRequest, "bad request"),
                },
                1_700_000_000,
            )
            .await
            .expect("initial provider failure should enqueue")
            .into_job();
        assert_eq!(job.action, RecoveryAction::MarkFailed);
        assert_eq!(job.max_attempts, 0);

        let events = coordinator
            .run_ready_jobs(1_700_000_001, 1)
            .await
            .expect("invalid-request recovery job should run");

        assert!(matches!(
            events.as_slice(),
            [RecoveryCoordinatorEvent::RecoveryExhausted(outcome)]
                if outcome.job_id == job.id && outcome.status == RecoveryJobStatus::Failed
        ));
        let reloaded = crud_store
            .get_recovery_job(job.id.as_str())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reloaded.status, RecoveryJobStatus::Failed);
        assert_eq!(reloaded.run_count, 0);
    }

    #[pioneer_postgres_test::postgres_test]
    async fn provider_rejected_policy_marks_failed_without_retry() {
        let (_crud_store, coordinator) = setup_coordinator().await;
        let job = coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: "turn_provider_rejected_fallback".to_owned(),
                    item_id: "reasoning_provider_rejected".to_owned(),
                    item_type: TurnItemType::Reasoning,
                    failure: provider_failure(
                        ProviderFailureClass::ProviderRejected,
                        "provider rejected request",
                    ),
                },
                1_700_000_000,
            )
            .await
            .expect("provider rejection should enqueue terminal recovery")
            .into_job();

        assert_eq!(job.action, RecoveryAction::MarkFailed);
        assert_eq!(job.max_attempts, 0);
        assert_eq!(job.status, RecoveryJobStatus::Pending);
    }

    #[test]
    fn request_rejections_without_deterministic_mutation_are_non_retryable() {
        let registry = RecoveryPolicyRegistry::default();

        for class in [
            ProviderFailureClass::ProviderRejected,
            ProviderFailureClass::InvalidRequest,
            ProviderFailureClass::MalformedProviderRequest,
            ProviderFailureClass::UnsupportedParameter,
            ProviderFailureClass::UnsupportedCapability,
            ProviderFailureClass::Unknown,
        ] {
            let policy = registry.policy_for_provider_failure(class);
            assert_eq!(policy.action, RecoveryAction::MarkFailed);
            assert_eq!(policy.max_attempts, 0);
        }
    }

    #[pioneer_postgres_test::postgres_test]
    async fn persisted_legacy_retry_policy_cannot_replay_rejected_request() {
        let (_crud_store, coordinator) = setup_coordinator().await;

        for class in [
            ProviderFailureClass::ProviderRejected,
            ProviderFailureClass::InvalidRequest,
            ProviderFailureClass::MalformedProviderRequest,
            ProviderFailureClass::UnsupportedParameter,
            ProviderFailureClass::UnsupportedCapability,
            ProviderFailureClass::Unknown,
        ] {
            let mut job = provider_plan_job(class, "stream");
            job.reason = Some("legacy HTTP 403 without structured status".into());
            let plan = coordinator
                .build_attempt_plan(&job, 1)
                .await
                .expect("legacy provider plan should build");
            assert!(
                plan.terminal_reason.is_some(),
                "{class:?} must stop before provider execution"
            );
            assert!(!plan.force_non_stream);
            assert!(!plan.disable_tool_calling);
            assert!(!plan.disable_image_input);
            assert!(!plan.compact_history);
        }
    }

    #[test]
    fn deterministic_request_remediations_allow_only_one_attempt() {
        let registry = RecoveryPolicyRegistry::default();

        for class in [
            ProviderFailureClass::AuthExpired,
            ProviderFailureClass::AuthOrPermission,
            ProviderFailureClass::PromptTooLong,
            ProviderFailureClass::ContextTooLarge,
            ProviderFailureClass::UnsupportedStreaming,
            ProviderFailureClass::UnsupportedImageInput,
            ProviderFailureClass::UnsupportedToolCalling,
            ProviderFailureClass::PermissionDenied,
        ] {
            let policy = registry.policy_for_provider_failure(class);
            assert_ne!(policy.action, RecoveryAction::MarkFailed);
            assert_eq!(
                policy.max_attempts, 1,
                "{class:?} must get exactly one changed-request attempt"
            );
        }
    }

    #[pioneer_postgres_test::postgres_test]
    async fn response_protocol_recovery_admits_one_non_stream_attempt_and_persists_class() {
        let (store, coordinator) = setup_coordinator().await;
        for (index, transport, hint) in [
            (0, ProviderTransportKind::Stream, true),
            (1, ProviderTransportKind::Stream, false),
            (2, ProviderTransportKind::NonStream, true),
        ] {
            let mut failure = provider_failure(
                ProviderFailureClass::ResponseProtocol,
                "unexpected provider response event",
            );
            failure.transport = transport;
            failure.stage = ProviderFailureStage::MidStream;
            failure.is_recoverable_hint = hint;
            let turn_id = format!("turn_response_protocol_{index}");
            let job = coordinator
                .enqueue_provider_failure_job(
                    &ProviderFailureCandidate {
                        turn_id,
                        item_id: "reasoning".into(),
                        item_type: TurnItemType::Reasoning,
                        failure,
                    },
                    1_700_000_000,
                )
                .await
                .unwrap()
                .into_job();
            let reloaded = store.get_recovery_job(&job.id).await.unwrap().unwrap();
            assert_eq!(
                reloaded.error_class,
                Some(ProviderFailureClass::ResponseProtocol)
            );
            assert!(
                reloaded
                    .diagnostic
                    .as_ref()
                    .unwrap()
                    .public_message()
                    .contains("received a response that did not match the provider protocol")
            );
            let admitted = index == 0;
            assert_eq!(reloaded.max_attempts, i64::from(admitted));
            assert_eq!(
                reloaded.action,
                if admitted {
                    RecoveryAction::DisableStreaming
                } else {
                    RecoveryAction::MarkFailed
                }
            );
            let first = coordinator.build_attempt_plan(&reloaded, 1).await.unwrap();
            assert_eq!(first.force_non_stream, admitted);
            assert_eq!(first.terminal_reason.is_none(), admitted);
            let second = coordinator.build_attempt_plan(&reloaded, 2).await.unwrap();
            assert!(!second.force_non_stream);
            assert!(second.terminal_reason.is_some());

            if admitted {
                let active_attempt = claim_and_activate(&store, &job.id).await;
                let final_failure = provider_failure(
                    ProviderFailureClass::ResponseProtocol,
                    "invalid non-stream response",
                );
                coordinator
                    .record_recovery_provider_failure(
                        &job.id,
                        &active_attempt,
                        final_failure,
                        1_700_000_002,
                        None,
                    )
                    .await
                    .unwrap();
                let final_job = store.get_recovery_job(&job.id).await.unwrap().unwrap();
                assert_eq!(final_job.status, RecoveryJobStatus::Failed);
                let final_diagnostic = final_job.diagnostic.unwrap();
                let last = final_diagnostic.last_failure.unwrap();
                assert_eq!(last.transport, ProviderTransportKind::NonStream);
                assert_eq!(last.class, ProviderFailureClass::ResponseProtocol);
            }
        }
    }

    #[pioneer_postgres_test::postgres_test]
    async fn unsupported_streaming_requires_an_actual_transport_change() {
        let (_crud_store, coordinator) = setup_coordinator().await;

        let stream_plan = coordinator
            .build_attempt_plan(
                &provider_plan_job(ProviderFailureClass::UnsupportedStreaming, "stream"),
                1,
            )
            .await
            .expect("stream remediation plan should build");
        assert!(stream_plan.force_non_stream);
        assert!(stream_plan.terminal_reason.is_none());

        let non_stream_plan = coordinator
            .build_attempt_plan(
                &provider_plan_job(ProviderFailureClass::UnsupportedStreaming, "non_stream"),
                1,
            )
            .await
            .expect("non-stream remediation plan should build");
        assert!(!non_stream_plan.force_non_stream);
        assert!(non_stream_plan.terminal_reason.is_some());
    }

    #[pioneer_postgres_test::postgres_test]
    async fn unsupported_tool_calling_plan_disables_tools_without_terminal_reason() {
        let (_crud_store, coordinator) = setup_coordinator().await;
        let job = provider_plan_job(ProviderFailureClass::UnsupportedToolCalling, "stream");

        let plan = coordinator
            .build_attempt_plan(&job, 1)
            .await
            .expect("unsupported tool-calling plan should build");

        assert!(plan.disable_tool_calling);
        assert!(plan.force_non_stream);
        assert!(!plan.disable_image_input);
        assert!(plan.terminal_reason.is_none());
    }

    #[pioneer_postgres_test::postgres_test]
    async fn unsupported_image_input_plan_removes_images_without_terminal_reason() {
        let (_crud_store, coordinator) = setup_coordinator().await;
        let job = provider_plan_job(ProviderFailureClass::UnsupportedImageInput, "non_stream");

        let plan = coordinator
            .build_attempt_plan(&job, 1)
            .await
            .expect("unsupported image-input plan should build");

        assert!(plan.disable_image_input);
        assert!(!plan.disable_tool_calling);
        assert!(!plan.force_non_stream);
        assert!(plan.terminal_reason.is_none());
    }

    #[pioneer_postgres_test::postgres_test]
    async fn model_not_found_without_explicit_fallback_blocks_recovery_instead_of_failing() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let job = coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: "turn_model_not_found_blocks".to_owned(),
                    item_id: "reasoning_model_missing".to_owned(),
                    item_type: TurnItemType::Reasoning,
                    failure: provider_failure(ProviderFailureClass::ModelNotFound, "missing"),
                },
                1_700_000_000,
            )
            .await
            .expect("model-not-found should enqueue blocked recovery")
            .into_job();

        assert_eq!(job.action, RecoveryAction::BlockResumable);

        let events = coordinator
            .run_ready_jobs(1_700_000_001, 1)
            .await
            .expect("model-not-found recovery job should block");

        assert!(matches!(
            events.as_slice(),
            [RecoveryCoordinatorEvent::RecoveryBlocked { job_id, reason, .. }]
                if job_id == &job.id && reason.contains("model_not_found")
        ));
        let reloaded = crud_store
            .get_recovery_job(job.id.as_str())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reloaded.status, RecoveryJobStatus::Blocked);
        assert!(
            reloaded
                .last_error
                .as_deref()
                .unwrap_or_default()
                .contains("model_not_found")
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn explicit_resume_requeues_blocked_turn_recovery_for_same_turn() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let workspace_id = "ws_resume_blocked";
        let thread_id = "thr_resume_blocked";
        let turn_id = "turn_resume_blocked";
        materialize_turn_with_tool_item(
            crud_store.as_ref(),
            workspace_id,
            thread_id,
            turn_id,
            "tool_resume_blocked",
            None,
        )
        .await;
        insert_test_turn_execution(
            &crud_store,
            workspace_id,
            thread_id,
            turn_id,
            "previous-blocked-owner",
            TurnExecutorKind::NativeAgent,
            1_700_000_045,
        )
        .await;
        crud_store
            .update_turn_status(
                thread_id,
                turn_id,
                TurnStatus::Blocked,
                Some("model unavailable"),
                1_700_000_010,
            )
            .await
            .expect("turn should be marked blocked");
        let job = crud_store
            .enqueue_recovery_job(
                turn_id.to_owned(),
                "reasoning_resume_blocked".to_owned(),
                TurnItemType::Reasoning,
                None,
                RecoveryTrigger::ProviderError,
                RecoveryAction::BlockResumable,
                Some("model_not_found recovery has no fallback model".to_owned()),
                Some(ProviderFailureClass::ModelNotFound),
                Some(ProviderFailureStage::Finalize),
                None,
                1,
                0,
                serde_json::json!({}),
                serde_json::json!({
                    "base_backoff_secs": 0,
                    "max_wall_clock_secs": 10,
                    "no_progress_limit": 0,
                }),
                1_700_000_011,
            )
            .await
            .expect("blocked recovery job should enqueue");
        crud_store
            .mark_recovery_job_terminal(
                job.id.as_str(),
                RecoveryJobStatus::Blocked,
                Some("waiting for model config".to_owned()),
                1_700_000_012,
            )
            .await
            .expect("recovery job should be marked blocked");

        let resumed = coordinator
            .resume_blocked_turn(thread_id, turn_id, Some(job.id.as_str()), 1_700_000_020)
            .await
            .expect("blocked turn resume should succeed")
            .expect("blocked recovery job should resume");
        assert_eq!(resumed.recent_workspace_id.as_deref(), Some(workspace_id));
        assert_eq!(
            crud_store
                .thread_activity_candidates(workspace_id, None, None, Some(&[thread_id.to_owned()]))
                .await
                .unwrap(),
            vec![(thread_id.to_owned(), Some(1_700_000_020))]
        );
        let resumed = resumed.job;

        let receipt = crud_store
            .get_turn_execution(turn_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            receipt.owner_id.as_str(),
            coordinator.turn_execution_owner_id.as_ref()
        );
        assert_eq!(receipt.owner_generation, 2);
        assert_eq!(receipt.status, TurnExecutionStatus::Starting);
        assert!(receipt.completed_at.is_none());
        assert_eq!(resumed.id, job.id);
        assert_eq!(resumed.status, RecoveryJobStatus::Pending);
        assert_eq!(resumed.action, RecoveryAction::RestartTurn);
        assert!(resumed.max_attempts >= 1);
        let (_, turn) = crud_store
            .get_turn(thread_id, turn_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(turn.status, TurnStatus::InProgress);
        assert_eq!(turn.error, None);
    }

    #[pioneer_postgres_test::postgres_test]
    async fn explicit_resume_requeues_blocked_tool_recovery_with_runtime_snapshot() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let workspace_id = "ws_resume_blocked_tool";
        let thread_id = "thr_resume_blocked_tool";
        let turn_id = "turn_resume_blocked_tool";
        let item_id = "tool_resume_blocked";
        materialize_turn_with_tool_item(
            crud_store.as_ref(),
            workspace_id,
            thread_id,
            turn_id,
            item_id,
            None,
        )
        .await;
        persist_test_runtime_snapshot(crud_store.as_ref(), workspace_id, thread_id, turn_id).await;
        crud_store
            .update_turn_status(
                thread_id,
                turn_id,
                TurnStatus::Blocked,
                Some("tool recovery requires resume"),
                1_700_000_010,
            )
            .await
            .expect("turn should be marked blocked");
        let job = crud_store
            .enqueue_recovery_job(
                turn_id.to_owned(),
                item_id.to_owned(),
                TurnItemType::WebFetch,
                None,
                RecoveryTrigger::Timeout,
                RecoveryAction::BlockResumable,
                Some("tool recovery blocked".to_owned()),
                None,
                None,
                None,
                0,
                0,
                serde_json::json!({}),
                serde_json::json!({
                    "base_backoff_secs": 0,
                    "max_wall_clock_secs": 60,
                    "no_progress_limit": 3,
                }),
                1_700_000_011,
            )
            .await
            .expect("blocked tool recovery job should enqueue");
        crud_store
            .mark_recovery_job_terminal(
                job.id.as_str(),
                RecoveryJobStatus::Blocked,
                Some("waiting for operator resume".to_owned()),
                1_700_000_012,
            )
            .await
            .expect("recovery job should be marked blocked");

        let resumed = coordinator
            .resume_blocked_turn(thread_id, turn_id, Some(job.id.as_str()), 1_700_000_020)
            .await
            .expect("blocked tool turn resume should succeed")
            .expect("blocked tool recovery job should resume")
            .job;

        assert_eq!(resumed.id, job.id);
        assert_eq!(resumed.status, RecoveryJobStatus::Pending);
        assert_eq!(resumed.action, RecoveryAction::RestartTurn);
        let (_, turn) = crud_store
            .get_turn(thread_id, turn_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(turn.status, TurnStatus::InProgress);
    }

    #[pioneer_postgres_test::postgres_test]
    async fn due_pending_mark_failed_repair_terminalizes_without_claim() {
        let (crud_store, coordinator) = setup_coordinator().await;
        let job = coordinator
            .enqueue_provider_failure_job(
                &ProviderFailureCandidate {
                    turn_id: "turn_due_pending_mark_failed".to_owned(),
                    item_id: "reasoning_due_pending".to_owned(),
                    item_type: TurnItemType::Reasoning,
                    failure: provider_failure(ProviderFailureClass::InvalidRequest, "bad request"),
                },
                1_700_000_000,
            )
            .await
            .expect("initial provider failure should enqueue")
            .into_job();

        let pending = crud_store
            .get_recovery_job(job.id.as_str())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pending.status, RecoveryJobStatus::Pending);
        assert!(pending.claim_token.is_none());

        let events = coordinator
            .repair_due_terminal_recovery_jobs(1_700_000_001, 64)
            .await
            .expect("terminal repair should run");

        assert!(matches!(
            events.as_slice(),
            [RecoveryCoordinatorEvent::RecoveryExhausted(outcome)]
                if outcome.job_id == job.id
                    && outcome.status == RecoveryJobStatus::Failed
                    && outcome.error_message == terminal_diagnostic(
                        &job, pioneer_protocol::RecoveryStopReason::PolicyRejected,
                    ).public_message()
        ));
        let reloaded = crud_store
            .get_recovery_job(job.id.as_str())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reloaded.status, RecoveryJobStatus::Failed);
        assert_eq!(
            reloaded.diagnostic,
            Some(terminal_diagnostic(
                &job,
                pioneer_protocol::RecoveryStopReason::PolicyRejected,
            ))
        );
        assert_eq!(reloaded.run_count, 0);
        assert!(reloaded.claim_token.is_none());
    }
}

fn budget_stop_reason(
    wall_clock_exceeded: bool,
    attempts_exhausted: bool,
) -> pioneer_protocol::RecoveryStopReason {
    if wall_clock_exceeded {
        pioneer_protocol::RecoveryStopReason::WallClockExhausted
    } else if attempts_exhausted {
        pioneer_protocol::RecoveryStopReason::AttemptsExhausted
    } else {
        pioneer_protocol::RecoveryStopReason::NoProgress
    }
}

fn terminal_diagnostic(
    job: &RecoveryJobRecord,
    stop_reason: pioneer_protocol::RecoveryStopReason,
) -> pioneer_protocol::RecoveryDiagnostic {
    let mut diagnostic = job.diagnostic.clone().unwrap_or_default();
    diagnostic.stop_reason = Some(stop_reason);
    diagnostic
}
