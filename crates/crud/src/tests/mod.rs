mod fixtures;
use super::{
    AtomicRecoveryJobEnqueueOutcome, BLOCK_KIND_USER_MESSAGE, BlockedTurnRecoveryResumeOutcome,
    CanonicalTurnEventPayload, ClaimedRecoveryActivation, CliRuntimeTurnAttemptStatus,
    CliRuntimeTurnMcpMetadata, CompletedMessageTurnWrite, CrudStore, DeleteTurnMessageRequest,
    EditTurnMessageRequest, NativeExecutionWindowTransition, NewCliRuntimeTurnBinding,
    NewExecutionAdmissionLease, NewMemberPrincipalRow, NewTaskExecutionAdmission,
    NewTurnExecutionCheckpointRecord, NewTurnExecutionWindowRecord, NewTurnLlmContextEntry,
    NewWorkspaceMembership, PrepareTurnFinalizationOutcome, ProjectionPageAnchor,
    RecoveryJobRecord, RecoveryTerminalCleanupPlan, RecoveryTerminalizationApplyOutcome,
    RecoveryTerminalizationClaimDisposition, RestoreTurnProjectionStreamOutcome,
    TURN_EXECUTION_CHECKPOINT_PAYLOAD_MAX_BYTES, TaskEventPayload, TaskOwnedTurnResumeOutcome,
    TaskRunOccurrenceReconcileCandidate, TaskRunOccurrenceTerminalizationOutcome,
    ThreadEpisodicItemStatus, TurnExecutionCheckpointKind, TurnExecutionWindowStatsRecord,
    TurnFinalizationCommitOutcome, TurnItemAttemptDeadlines, TurnMcpBindingRecord,
    TurnMcpProjectionRecord, TurnMcpProjectionReplacement, TurnMessageMutationFailure,
    TurnProjectionStreamHealth, TurnSkillBindingRecord, TurnWorkItemProjectionRecord,
    TurnWorkOwner, WORK_ITEM_STATUS_COMPLETED, WORK_ITEM_STATUS_RUNNING, WORK_VISIBILITY_VISIBLE,
    create_gateway_singleton, create_member_principal, create_superuser,
    delete_workspace_membership, insert_workspace_membership,
    message_mutation_actor_current_thread_write_kind, principal_current_thread_access_kind,
    work_item_projection_id,
};
use crate::{
    NewTurnExecution, SkillUploadSessionRecord, THREAD_EPISODIC_PROJECTION_CHANGED_ERROR,
    THREAD_EPISODIC_SOURCE_VERSION_SUPERSEDED_ERROR, ThreadEpisodicIndexAttemptOutcome,
    ThreadEpisodicIndexJobRecord, ThreadEpisodicIndexJobStatus, TurnEventDeliveryOutcome,
    TurnEventDeliverySettlement, TurnEventPayload, TurnExecutionStatus, TurnExecutorKind,
    turn_execution, utc_now,
};
pub(crate) use fixtures::postgres_store_with_workspace;
use fixtures::*;
use migration::{Migrator, MigratorTrait};
use pioneer_crud_execution::attempt_values::ATTEMPT_STATUS_COMPLETED;
use pioneer_crud_execution::time::unix_to_datetime;
use pioneer_crud_execution::{event_append as turn_event, native_terminal_effect_outbox};
pub(crate) use pioneer_crud_tasks::test_support::task_projection::{
    sample_task, sample_task_run, sample_task_trigger,
};
use pioneer_protocol::{
    AgentMessagePhase, ExecutionWindowExhaustionReason, ExecutionWindowStatus, GatewayId,
    ItemCompletedNotification, ItemRecoveryAttachedNotification, ItemRecoveryExhaustedNotification,
    ItemRecoveryOpenedNotification, ItemRecoverySucceededNotification,
    ItemRetryAttemptStartedNotification, ItemRetryScheduledNotification, ItemStartedNotification,
    ItemTimeoutDetectedNotification, ItemToolRetryExhaustedNotification,
    ItemToolRetryResolvedNotification, ItemToolRetryScheduledNotification, ItemUpdatedNotification,
    PermissionBehavior, PersistedActorRef, PrincipalId, RecoveryAction, RecoveryJobStatus,
    RecoveryTrigger, RoleKey, SandboxMode, SkillId, SystemEventLevel, Task, TaskAttachmentMode,
    TaskCompletionBehavior, TaskLifecyclePolicy, TaskOccurrenceContract, TaskOccurrenceStatus,
    TaskParentTerminalAction, TaskResult, TaskResultCandidate, TaskResultCandidateStatus,
    TaskResultReviewDecision, TaskResultReviewEvent, TaskResultReviewEventKind,
    TaskResultReviewerKind, TaskRun, TaskRunStatus, TaskRunTurn, TaskRunTurnKind,
    TaskRunTurnStatus, TaskStatus, TaskTriggerStatus, Thread, ThreadHistoryEventPayload,
    ThreadMode, ThreadOriginKind, ThreadSidebarVisibility, ThreadStatus, ToolCallStatus,
    ToolDisplayPayload, ToolLoopBudgetAction, ToolLoopBudgetLimitKind, ToolMetadata,
    ToolOutputPolicySnapshot, ToolPermissionPolicySnapshot, ToolRecoveryIdempotencyMode,
    ToolRecoveryPolicySnapshot, ToolRecoveryRetryClass, ToolRetryBudgetKind, ToolRetryBudgetUsage,
    ToolRetryErrorClass, ToolRetryExhaustionKind, ToolRetryResolution, ToolStoragePayload, Turn,
    TurnBlockedResumeMetadata, TurnCompletedNotification, TurnExecutionSecuritySnapshot,
    TurnExecutionWindowCheckpointedNotification, TurnExecutionWindowContinuedNotification,
    TurnExecutionWindowExhaustedNotification, TurnExecutionWindowStartedNotification,
    TurnFailedNotification, TurnItem, TurnItemEventPayload, TurnItemTimeoutReason, TurnItemType,
    TurnKind, TurnMention, TurnOrigin, TurnPermissionAuditEventKind, TurnPermissionMode,
    TurnPermissionProfileSnapshot, TurnPermissionProfileSource, TurnSandboxMode, TurnStatus,
    TurnToolLoopBudgetExceededNotification, UserInput,
};
use sea_orm::sea_query::Expr;
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseBackend, EntityTrait, PaginatorTrait, QueryFilter,
    QueryOrder, QuerySelect, Set, Statement, TransactionTrait,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

mod attempt_projection;
mod canonical_delivery;
mod canonical_projection;
mod connection_scope;
mod context_retention;
mod episodic_projection;
mod execution_windows;
mod gateway_control;
mod message_transactions;
mod read_cursors;
mod recovery_history;
mod recovery_terminalization;
mod skill_mcp;
mod task_turns;
mod terminal_effects;
mod timeline_state;
mod turn_authorization;
mod turn_finalization;
mod turn_start;

mod execution_observability;

mod task_child_discovery;
mod task_child_portable_producers;
mod task_child_producers;

mod unread_start;

mod cli_runtime_active_bindings;

mod finalization_wakes;
#[path = "task_run_occurrence.rs"]
mod occurrence_tracker;
mod projection_recovery;

#[path = "native_terminal_effect_gates.rs"]
mod terminal_effect_gates;

mod episodic_delivery_tests;

// Transcript identity tests do not observe background consumers. Protect
// the semantic wake boundary here, through the public store write APIs.

mod native_cancellation_tests;

// Exercise the durable dispatcher boundary, including claim, decode and ACK.
// Callers can park after draining setup, then prove a custom publisher alone
// wakes the consumer and makes its newly committed events deliverable.

mod history_order;
