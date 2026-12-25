mod actor_contract;
mod admission;
mod closing_observer;
mod error;
mod event_bus;
mod executor;
mod invariant;
mod notifications;
mod policy;
mod ports;
mod projector;
mod reconciliation;
mod review;
mod scheduler;
mod service;
/// Wake the existing wait on a committed projection or accepted same-Turn input.
pub type TaskWaitChanges = (String, tokio::sync::broadcast::Receiver<(String, bool)>);
mod start_failure;
mod task_boundary;
mod trigger;
mod wait;

#[cfg(test)]
mod tests;

pub use actor_contract::{build_occurrence_contract, build_task_actor_contract};
pub use admission::{MAX_TASK_TITLE_BYTES, TaskContractLimit};
pub use error::{PartialTaskStartup, TaskOperationError, TaskRuntimeError, TaskRuntimeResult};
pub use event_bus::{
    TaskEventBus, TaskEventFilter, TaskEventSubscription, TaskEventWake, TaskEventWakeDelivery,
};
pub use executor::{
    TaskExecutionContext, TaskExecutionHandle, TaskExecutor, TaskExecutorRecoveryOutcome,
    TaskExecutorRegistry, TaskExecutorStartOutcome,
};
pub use invariant::{
    TaskRuntimeChildLinkRef, TaskRuntimeInvariantReport, TaskRuntimeInvariantScanner,
    TaskRuntimeInvariantSeverity, TaskRuntimeInvariantViolation, TaskRuntimeInvariantViolationKind,
};
pub use notifications::TaskNotificationMapper;
pub use policy::{
    LinkedReview, TaskAgentAuthorizationGrantSeed, TaskCreateContext, TaskExecutionAdmissionSeed,
    TaskMutationContext, TaskRunConversationSnapshotSeed, TaskWaitActivityObserver,
    TaskWaitContext, default_delivery_policy, default_delivery_policy_for_trigger,
    default_lifecycle_policy, default_lifecycle_policy_for_trigger, valid_linked_lifecycle,
};
pub use projector::TaskProjector;
pub use reconciliation::{ReconciliationReport, TaskStartupReconciler};
pub use review::{
    CreateTaskResultReviewerContextParams, RecordTaskResultReviewEventParams,
    RecordUserTaskResultReviewEventParams, TaskResultReviewActor, TaskResultReviewBlockReason,
    TaskResultReviewCandidateResolution, TaskResultReviewFinalActor,
    TaskResultReviewRecordResponse, TaskResultReviewResolutionState, TaskResultReviewerContext,
    evaluate_task_result_review_resolution, stable_review_thread_id, stable_review_turn_id,
    task_result_reviewer_spec_key,
};
pub use scheduler::{TASK_EXECUTION_LEASE_SECONDS, TaskScheduler, TaskSchedulerHandle};
pub use service::{
    PreparedComposerTask, TaskDeliveryRecoveryResult, TaskReviewRuntimeConfig, TaskRuntime,
    TaskRuntimeConfig, TaskService, WriteLockDecision, auto_accepted_candidate_id,
    task_review_wait_item,
};
pub use trigger::TaskTriggerCalculator;

pub use start_failure::{
    AcpProbeStep, TaskStartCause, TaskStartFailure, TaskStartFailureDescriptor, TaskStartReason,
    TaskStartReporting, TaskStartStage,
};
