use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::MarkdownDocument;
use crate::TurnPermissionAuditEvent;
use crate::thread_agents_doc::ThreadAgentsDocSummary;
use crate::turn::{
    ItemDeltaStream, RecoveryAction, RecoveryJobStatus, RecoveryTrigger, ToolLoopBudgetAction,
    ToolLoopBudgetLimitKind, ToolRetryBudgetUsage, ToolRetryErrorClass, ToolRetryExhaustionKind,
    ToolRetryResolution, Turn, TurnAuthorSnapshot, TurnBlockedResumeMetadata,
    TurnExecutionWindowBlockedNotification, TurnExecutionWindowCheckpointedNotification,
    TurnExecutionWindowContinuedNotification, TurnExecutionWindowExhaustedNotification,
    TurnExecutionWindowStartedNotification, TurnItem, TurnItemTimeoutReason, TurnItemType,
    UserInput,
};

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
pub enum SandboxMode {
    FullAccess,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ThreadMode {
    Message,
    /// Compatibility default for pre-Epic-6 persisted and wire values. New
    /// user-thread creation selects `Message` explicitly.
    #[default]
    Chat,
    Agent,
    Image,
    Video,
    Speech,
}

impl ThreadMode {
    pub const fn is_media(self) -> bool {
        matches!(self, Self::Image | Self::Video | Self::Speech)
    }

    /// Message has no model call and keeps the text picker's selection.
    pub const fn model_purpose(self) -> crate::ModelPurpose {
        match self {
            Self::Message | Self::Agent | Self::Chat => crate::ModelPurpose::Chat,
            Self::Image => crate::ModelPurpose::Image,
            Self::Video => crate::ModelPurpose::Video,
            Self::Speech => crate::ModelPurpose::Speech,
        }
    }

    /// Only dialogue operations require a text model and its token limits.
    pub const fn uses_text_model(self) -> bool {
        matches!(self, Self::Agent | Self::Chat)
    }

    pub const fn updates_conversation_model(self) -> bool {
        self.uses_text_model()
    }

    pub const fn is_tool_free(self) -> bool {
        matches!(self, Self::Chat | Self::Image | Self::Video | Self::Speech)
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ThreadOriginKind {
    /// A user-visible collaborative thread whose Composer submissions execute
    /// asynchronously in detached task children.
    Collaborative,
    /// A one-to-one conversation whose Composer submissions execute
    /// synchronously in the thread itself.
    DirectMessage,
    /// Compatibility value for threads created before execution semantics were
    /// made explicit. It retains foreground Composer behavior.
    User,
    TaskRun,
    System,
    // Gateway-provisioned personal thread. Only its owner can access it.
    Pioneer,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ThreadComposerExecutionMode {
    DetachedTask,
    ForegroundTurn,
}

impl ThreadComposerExecutionMode {
    /// The persisted admission fact is authoritative, including for historical
    /// foreground turns in a thread whose launch policy has since changed.
    pub fn is_detached_admission(self, turn: &Turn) -> bool {
        turn.work_owner == crate::TurnWorkOwner::DetachedTask
    }
}

impl ThreadOriginKind {
    pub const fn user() -> Self {
        Self::User
    }

    /// Central product policy for Composer admission. Shells must not infer
    /// execution behavior independently from visibility or lineage.
    pub const fn composer_execution_mode(self) -> ThreadComposerExecutionMode {
        match self {
            Self::Collaborative | Self::Pioneer => ThreadComposerExecutionMode::DetachedTask,
            Self::DirectMessage | Self::User | Self::TaskRun | Self::System => {
                ThreadComposerExecutionMode::ForegroundTurn
            }
        }
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ThreadSidebarVisibility {
    Visible,
    Hidden,
}

impl ThreadSidebarVisibility {
    pub const fn visible() -> Self {
        Self::Visible
    }
}

/// User-selectable visibility for ordinary user threads.
///
/// Internal task/system threads deliberately have no public selectable value.
#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum ThreadVisibility {
    Private,
    Workspace,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
pub struct ThreadStartParams {
    pub thread_id: String,
    pub workspace_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox: Option<SandboxMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<ThreadMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_kind: Option<ThreadOriginKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sidebar_visibility: Option<ThreadSidebarVisibility>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub visibility: Option<ThreadVisibility>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_nickname: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_role: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
pub struct SandboxPolicy {
    pub mode: SandboxMode,
}

impl SandboxPolicy {
    pub fn from_mode(mode: SandboxMode) -> Self {
        Self { mode }
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
pub struct ThreadStartResponse {
    pub thread: Thread,
    pub sandbox: SandboxPolicy,
    /// Authorized collaboration root for a child thread, regardless of depth.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_thread_id: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq, Default)]
pub struct ThreadTreeParams {
    pub workspace_id: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq, Default)]
pub struct ThreadUpdateParams {
    pub workspace_id: String,
    pub thread_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub visibility: Option<ThreadVisibility>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archived: Option<bool>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
pub struct ThreadUpdateResponse {
    pub thread: Thread,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
pub struct ThreadParticipantsListParams {
    pub workspace_id: String,
    pub thread_id: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
pub struct ThreadParticipantMutationParams {
    pub workspace_id: String,
    pub thread_id: String,
    pub principal_id: crate::PrincipalId,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
pub struct ThreadParticipantSummary {
    pub principal_id: crate::PrincipalId,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
pub struct ThreadParticipantsResponse {
    pub workspace_id: String,
    pub thread_id: String,
    /// Compatibility list retained for clients predating participant summary
    /// DTOs.
    #[serde(default)]
    pub participant_ids: Vec<crate::PrincipalId>,
    #[serde(default)]
    pub participants: Vec<ThreadParticipantSummary>,
    #[serde(default)]
    pub changed: bool,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ThreadParticipantChangeKind {
    Added,
    Removed,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
pub struct ThreadParticipantsChangedNotification {
    pub workspace_id: String,
    pub thread_id: String,
    pub change: ThreadParticipantChangeKind,
    pub principal_id: crate::PrincipalId,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
pub struct PioneerAvatar {
    pub static_revision: String,
    pub animated_revision: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rest_frame: Option<PioneerAvatarFrame>,
}

// Both WebPs share this placement. The full image size and its top-left
// offset are expressed in thousandths of the resting avatar's square.
#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
pub struct PioneerAvatarFrame {
    pub scale_milli: u16,
    pub offset_x_milli: i16,
    pub offset_y_milli: i16,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
pub struct ThreadTreeResponse {
    /// Authenticated viewer's immutable Pioneer images in this workspace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pioneer_avatar: Option<PioneerAvatar>,
    /// Authorized visible threads with at least one Starting or Running TaskRun.
    #[serde(default)]
    pub running_task_thread_ids: Vec<String>,
    pub workspace_id: String,
    #[serde(default)]
    pub threads: Vec<Thread>,
    #[serde(default)]
    pub unread: Vec<ThreadUnreadSummary>,
    #[serde(default)]
    pub folders: Vec<ThreadFolder>,
    #[serde(default)]
    pub placements: Vec<ThreadPlacement>,
    #[serde(default)]
    pub agents_docs: Vec<ThreadAgentsDocSummary>,
}

impl ThreadTreeResponse {
    /// Normalize only the directory boundary. Canonical Thread/get and stored
    /// messages retain their full preview. Unnamed previews remain intact for
    /// fallback titles (including name clearing) and first-message/draft flows.
    pub fn into_directory_summary(mut self) -> Self {
        self.threads = self
            .threads
            .into_iter()
            .map(Thread::into_directory_summary)
            .collect();
        self
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
pub struct ThreadUnreadSummary {
    pub thread_id: String,
    pub unread_count: u64,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
pub struct ThreadFolder {
    pub id: String,
    pub workspace_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_folder_id: Option<String>,
    pub name: String,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
pub struct ThreadPlacement {
    pub thread_id: String,
    pub workspace_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub folder_id: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq, Default)]
pub struct ThreadFolderCreateParams {
    pub workspace_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_folder_id: Option<String>,
    pub name: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
pub struct ThreadFolderCreateResponse {
    pub folder: ThreadFolder,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq, Default)]
pub struct ThreadFolderDeleteParams {
    pub workspace_id: String,
    pub folder_id: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
pub struct ThreadFolderDeleteResponse {
    pub deleted: bool,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq, Default)]
pub struct ThreadMoveParams {
    pub workspace_id: String,
    pub thread_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub folder_id: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
pub struct ThreadMoveResponse {
    pub moved: bool,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq, Default)]
pub struct ThreadFolderMoveParams {
    pub workspace_id: String,
    pub folder_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_folder_id: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
pub struct ThreadFolderMoveResponse {
    pub moved: bool,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq, Default)]
pub struct ThreadGetParams {
    pub thread_id: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
pub struct ThreadGetResponse {
    pub thread: Thread,
    #[serde(default)]
    pub unread_count: u64,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum ThreadHistoryEventPayload {
    #[serde(rename_all = "camelCase")]
    TurnStarted {
        workspace_id: String,
        thread_id: String,
        turn: Turn,
        #[serde(default)]
        input: Vec<UserInput>,
    },
    #[serde(rename_all = "camelCase")]
    ItemStarted {
        workspace_id: String,
        thread_id: String,
        turn_id: String,
        item: TurnItem,
    },
    #[serde(rename_all = "camelCase")]
    ItemDelta {
        workspace_id: String,
        thread_id: String,
        turn_id: String,
        item_id: String,
        delta: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        stream: Option<ItemDeltaStream>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        payload: Option<serde_json::Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        markdown: Option<MarkdownDocument>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        markdown_version: Option<u16>,
    },
    #[serde(rename_all = "camelCase")]
    ItemCompleted {
        workspace_id: String,
        thread_id: String,
        turn_id: String,
        item: TurnItem,
    },
    #[serde(rename_all = "camelCase")]
    ItemUpdated {
        workspace_id: String,
        thread_id: String,
        turn_id: String,
        item: TurnItem,
    },
    #[serde(rename_all = "camelCase")]
    ItemTimeoutDetected {
        workspace_id: String,
        thread_id: String,
        turn_id: String,
        item_id: String,
        item_type: TurnItemType,
        attempt_number: u32,
        reason: TurnItemTimeoutReason,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        recovery_job_id: Option<String>,
    },
    #[serde(rename_all = "camelCase")]
    ItemRecoveryOpened {
        workspace_id: String,
        thread_id: String,
        turn_id: String,
        item_id: String,
        item_type: TurnItemType,
        recovery_job_id: String,
        trigger: RecoveryTrigger,
        action: RecoveryAction,
        attempt_number: u32,
    },
    #[serde(rename_all = "camelCase")]
    ItemRecoveryAttached {
        workspace_id: String,
        thread_id: String,
        turn_id: String,
        item_id: String,
        item_type: TurnItemType,
        recovery_job_id: String,
        recovery_item_id: String,
        recovery_item_type: TurnItemType,
        trigger: RecoveryTrigger,
        action: RecoveryAction,
        existing_status: RecoveryJobStatus,
        next_attempt_number: u32,
    },
    #[serde(rename_all = "camelCase")]
    ItemRetryScheduled {
        workspace_id: String,
        thread_id: String,
        turn_id: String,
        item_id: String,
        item_type: TurnItemType,
        recovery_job_id: String,
        attempt_number: u32,
        next_run_at_unix: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    #[serde(rename_all = "camelCase")]
    ItemRetryAttemptStarted {
        workspace_id: String,
        thread_id: String,
        turn_id: String,
        item_id: String,
        item_type: TurnItemType,
        recovery_job_id: String,
        attempt_number: u32,
    },
    #[serde(rename_all = "camelCase")]
    ItemRecoverySucceeded {
        workspace_id: String,
        thread_id: String,
        turn_id: String,
        item_id: String,
        item_type: TurnItemType,
        recovery_job_id: String,
        attempt_number: u32,
    },
    #[serde(rename_all = "camelCase")]
    ItemRecoveryExhausted {
        workspace_id: String,
        thread_id: String,
        turn_id: String,
        item_id: String,
        item_type: TurnItemType,
        recovery_job_id: String,
        attempt_number: u32,
        status: RecoveryJobStatus,
        error_message: String,
    },
    #[serde(rename_all = "camelCase")]
    ItemToolRetryScheduled {
        workspace_id: String,
        thread_id: String,
        turn_id: String,
        item_id: String,
        item_type: TurnItemType,
        tool_retry_episode_id: String,
        tool_name: String,
        attempt_number: u32,
        error_class: ToolRetryErrorClass,
        retry_hint: String,
        budgets: Vec<ToolRetryBudgetUsage>,
        failure_signature_fingerprint: String,
        reason: String,
    },
    #[serde(rename_all = "camelCase")]
    ItemToolRetryResolved {
        workspace_id: String,
        thread_id: String,
        turn_id: String,
        item_id: String,
        item_type: TurnItemType,
        tool_retry_episode_id: String,
        tool_name: String,
        attempt_number: u32,
        resolution: ToolRetryResolution,
        budgets: Vec<ToolRetryBudgetUsage>,
        reason: String,
    },
    #[serde(rename_all = "camelCase")]
    ItemToolRetryExhausted {
        workspace_id: String,
        thread_id: String,
        turn_id: String,
        item_id: String,
        item_type: TurnItemType,
        tool_retry_episode_id: String,
        tool_name: String,
        attempt_number: u32,
        error_class: ToolRetryErrorClass,
        exhaustion_kind: ToolRetryExhaustionKind,
        budgets: Vec<ToolRetryBudgetUsage>,
        failure_signature_fingerprint: String,
        reason: String,
    },
    #[serde(rename_all = "camelCase")]
    TurnToolLoopBudgetExceeded {
        workspace_id: String,
        thread_id: String,
        turn_id: String,
        limit_kind: ToolLoopBudgetLimitKind,
        limit: u32,
        observed: u32,
        action: ToolLoopBudgetAction,
        reason: String,
    },
    #[serde(rename_all = "camelCase")]
    TurnExecutionWindowStarted(TurnExecutionWindowStartedNotification),
    #[serde(rename_all = "camelCase")]
    TurnExecutionWindowExhausted(TurnExecutionWindowExhaustedNotification),
    #[serde(rename_all = "camelCase")]
    TurnExecutionWindowCheckpointed(TurnExecutionWindowCheckpointedNotification),
    #[serde(rename_all = "camelCase")]
    TurnExecutionWindowContinued(TurnExecutionWindowContinuedNotification),
    #[serde(rename_all = "camelCase")]
    TurnExecutionWindowBlocked(TurnExecutionWindowBlockedNotification),
    #[serde(rename_all = "camelCase")]
    TurnPermissionAudit(TurnPermissionAuditEvent),
    #[serde(rename_all = "camelCase")]
    TurnCompleted {
        workspace_id: String,
        thread_id: String,
        turn: Turn,
    },
    #[serde(rename_all = "camelCase")]
    TurnFailed {
        workspace_id: String,
        thread_id: String,
        turn: Turn,
    },
    #[serde(rename_all = "camelCase")]
    TurnBlocked {
        workspace_id: String,
        thread_id: String,
        turn: Turn,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        resume: Option<TurnBlockedResumeMetadata>,
    },
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
pub struct ThreadHistoryEvent {
    pub turn_id: String,
    pub sequence: i64,
    pub created_at: i64,
    pub payload: ThreadHistoryEventPayload,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ThreadUnsubscribeParams {
    pub thread_id: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
pub struct ThreadUnsubscribeResponse {
    pub status: ThreadUnsubscribeStatus,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum ThreadUnsubscribeStatus {
    NotLoaded,
    NotSubscribed,
    Unsubscribed,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
pub struct Thread {
    /// Manual Native/API choice from this thread's latest admitted conversation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_mode: Option<crate::NativeServiceModeSelection>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_authority: Option<String>,
    pub workspace_id: String,
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub preview: String,
    /// Immutable author of the Turn that owns `preview`. Thread trees and
    /// notifications must not pair preview text with the latest responding
    /// execution or reconstruct this value from mutable agent settings.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview_author: Option<TurnAuthorSnapshot>,
    pub mode: ThreadMode,
    pub model: String,
    pub model_provider: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
    pub status: ThreadStatus,
    #[serde(default = "ThreadOriginKind::user")]
    pub origin_kind: ThreadOriginKind,
    #[serde(default = "ThreadSidebarVisibility::visible")]
    pub sidebar_visibility: ThreadSidebarVisibility,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_nickname: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub visibility: Option<ThreadVisibility>,
    pub turns: Vec<Turn>,
}

impl Thread {
    /// Directory metadata is also used for Composer defaults: preserve every
    /// field and the latest turn marker. Named rows only need a short preview;
    /// keep an exact Unicode prefix so normalization is idempotent.
    pub fn into_directory_summary(mut self) -> Self {
        if self
            .name
            .as_deref()
            .is_some_and(|name| !name.trim().is_empty())
        {
            if let Some((end, _)) = self.preview.char_indices().nth(160) {
                let prefix = &self.preview[..end];
                // First-message admission also uses trim().is_empty(). A long
                // whitespace prefix must not turn an existing message into an
                // empty draft. Keep that exceptional preview intact.
                if !prefix.trim().is_empty() || self.preview.trim().is_empty() {
                    // Release the original large buffer in retained summaries.
                    // Canonical owners are untouched.
                    self.preview = prefix.to_owned();
                }
            }
        }
        self.turns = self.turns.into_iter().next_back().into_iter().collect();
        self
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThreadStatus {
    Active,
    Idle,
    Closed,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
pub struct ThreadStartedNotification {
    pub thread: Thread,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ThreadClosedNotification {
    pub workspace_id: String,
    pub thread_id: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ThreadUpdatedNotification {
    pub thread: Thread,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement: Option<ThreadPlacement>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
pub struct ThreadTreeChangedNotification {
    pub workspace_id: String,
}

#[cfg(test)]
mod tests {
    use super::{
        Thread, ThreadClosedNotification, ThreadMode, ThreadOriginKind,
        ThreadParticipantChangeKind, ThreadParticipantMutationParams, ThreadParticipantSummary,
        ThreadParticipantsChangedNotification, ThreadParticipantsListParams,
        ThreadParticipantsResponse, ThreadSidebarVisibility, ThreadStartParams, ThreadStatus,
        ThreadTreeResponse, ThreadUnsubscribeParams, ThreadUnsubscribeStatus, ThreadUpdateParams,
        ThreadVisibility,
    };
    use crate::{ThreadAgentsDocStatus, ThreadAgentsDocSummary};
    use serde_json::json;

    #[test]
    fn thread_start_params_preserve_explicit_null_mode() {
        let params: ThreadStartParams = serde_json::from_value(json!({
            "thread_id": "thr_123",
            "workspace_id": "ws_123",
            "mode": null
        }))
        .expect("params should decode");

        assert_eq!(params.mode, None);

        let encoded = serde_json::to_value(params).expect("params should encode");
        assert_eq!(encoded.get("mode"), None);
    }

    #[test]
    fn thread_mode_serializes_as_plain_enum_value() {
        let encoded = serde_json::to_value(ThreadMode::Chat).expect("mode should encode");
        assert_eq!(encoded, json!("Chat"));

        let encoded = serde_json::to_value(ThreadMode::Agent).expect("mode should encode");
        assert_eq!(encoded, json!("Agent"));
    }

    #[test]
    fn composer_execution_policy_is_owned_by_thread_product_kind() {
        use super::ThreadComposerExecutionMode;

        assert_eq!(
            ThreadOriginKind::Collaborative.composer_execution_mode(),
            ThreadComposerExecutionMode::DetachedTask
        );
        assert_eq!(
            ThreadOriginKind::Pioneer.composer_execution_mode(),
            ThreadComposerExecutionMode::DetachedTask
        );
        for kind in [
            ThreadOriginKind::DirectMessage,
            ThreadOriginKind::TaskRun,
            ThreadOriginKind::System,
            ThreadOriginKind::User,
        ] {
            assert_eq!(
                kind.composer_execution_mode(),
                ThreadComposerExecutionMode::ForegroundTurn
            );
        }
    }

    #[test]
    fn thread_tree_response_defaults_agents_docs_and_omits_content_in_summaries() {
        let decoded: ThreadTreeResponse = serde_json::from_value(json!({
            "workspace_id": "ws_123",
            "threads": [],
            "folders": [],
            "placements": []
        }))
        .expect("thread tree response should decode without agents_docs");
        assert!(decoded.agents_docs.is_empty());
        assert!(decoded.running_task_thread_ids.is_empty());

        let encoded = serde_json::to_value(ThreadTreeResponse {
            pioneer_avatar: None,
            running_task_thread_ids: Vec::new(),
            workspace_id: "ws_123".to_owned(),
            threads: Vec::new(),
            unread: Vec::new(),
            folders: Vec::new(),
            placements: Vec::new(),
            agents_docs: vec![ThreadAgentsDocSummary {
                id: "doc_123".to_owned(),
                workspace_id: "ws_123".to_owned(),
                folder_id: None,
                status: ThreadAgentsDocStatus::Active,
                content_sha256: "hash".to_owned(),
                version: 2,
                char_count: 12,
                updated_at: 10,
            }],
        })
        .expect("thread tree response should encode");
        let summary = encoded
            .get("agents_docs")
            .and_then(serde_json::Value::as_array)
            .and_then(|items| items.first())
            .expect("summary should be present");
        assert!(summary.get("content").is_none());
        assert_eq!(summary.get("char_count"), Some(&json!(12)));
    }

    #[test]
    fn thread_origin_and_visibility_default_for_decoding() {
        let thread: Thread = serde_json::from_value(json!({
            "workspace_id": "ws_123",
            "id": "thr_123",
            "preview": "",
            "mode": "Chat",
            "model": "gpt-5.4",
            "model_provider": "openai",
            "created_at": 1,
            "updated_at": 1,
            "status": "Idle",
            "turns": []
        }))
        .expect("thread should decode with origin defaults");

        assert_eq!(thread.origin_kind, ThreadOriginKind::User);
        assert_eq!(thread.sidebar_visibility, ThreadSidebarVisibility::Visible);
        assert_eq!(thread.visibility, None);
        assert_eq!(thread.status, ThreadStatus::Idle);
    }

    #[test]
    fn thread_unsubscribe_params_use_thread_id_camel_case() {
        let params: ThreadUnsubscribeParams = serde_json::from_value(json!({
            "threadId": "thr_123"
        }))
        .expect("params should decode");
        assert_eq!(params.thread_id, "thr_123");

        let encoded = serde_json::to_value(params).expect("params should encode");
        assert_eq!(encoded, json!({"threadId": "thr_123"}));
    }

    #[test]
    fn thread_unsubscribe_status_uses_camel_case() {
        let encoded =
            serde_json::to_value(ThreadUnsubscribeStatus::NotSubscribed).expect("status encode");
        assert_eq!(encoded, json!("notSubscribed"));
    }

    #[test]
    fn thread_closed_notification_uses_thread_id_camel_case() {
        let notification = ThreadClosedNotification {
            workspace_id: "ws_123".to_owned(),
            thread_id: "thr_123".to_owned(),
        };
        let encoded = serde_json::to_value(notification).expect("notification should encode");
        assert_eq!(
            encoded,
            json!({"workspaceId": "ws_123", "threadId": "thr_123"})
        );
    }

    #[test]
    fn thread_visibility_exposes_only_user_selectable_values() {
        assert_eq!(
            serde_json::to_value(ThreadVisibility::Private).unwrap(),
            serde_json::json!("private")
        );
        assert_eq!(
            serde_json::from_value::<ThreadVisibility>(serde_json::json!("workspace")).unwrap(),
            ThreadVisibility::Workspace
        );
        assert!(serde_json::from_value::<ThreadVisibility>(serde_json::json!("internal")).is_err());
    }

    #[test]
    fn visibility_fields_are_additive_and_internal_is_not_selectable() {
        let start: ThreadStartParams = serde_json::from_value(json!({
            "workspace_id": "ws_123",
            "thread_id": "thr_123",
            "visibility": "private"
        }))
        .expect("start visibility should decode");
        assert_eq!(start.visibility, Some(ThreadVisibility::Private));

        let update: ThreadUpdateParams = serde_json::from_value(json!({
            "workspace_id": "ws_123",
            "thread_id": "thr_123",
            "visibility": "workspace",
            "archived": false
        }))
        .expect("update visibility should decode");
        assert_eq!(update.visibility, Some(ThreadVisibility::Workspace));
        assert_eq!(update.archived, Some(false));

        assert!(
            serde_json::from_value::<ThreadUpdateParams>(json!({
                "workspace_id": "ws_123",
                "thread_id": "thr_123",
                "visibility": "internal"
            }))
            .is_err()
        );
    }

    #[test]
    fn participant_contract_round_trips_only_safe_identifiers() {
        let principal_id =
            crate::PrincipalId::new("P00000000000000000001").expect("valid principal");
        let list = ThreadParticipantsListParams {
            workspace_id: "ws_123".to_owned(),
            thread_id: "thr_123".to_owned(),
        };
        assert_eq!(
            serde_json::to_value(&list).expect("list should encode"),
            json!({"workspace_id": "ws_123", "thread_id": "thr_123"})
        );

        let mutation = ThreadParticipantMutationParams {
            workspace_id: list.workspace_id.clone(),
            thread_id: list.thread_id.clone(),
            principal_id: principal_id.clone(),
        };
        let mutation_value = serde_json::to_value(&mutation).expect("mutation should encode");
        assert_eq!(mutation_value["principal_id"], json!(principal_id.as_str()));

        let response = ThreadParticipantsResponse {
            workspace_id: list.workspace_id,
            thread_id: list.thread_id,
            participant_ids: vec![principal_id.clone()],
            participants: vec![ThreadParticipantSummary {
                principal_id: principal_id.clone(),
            }],
            changed: true,
        };
        assert_eq!(
            serde_json::from_value::<ThreadParticipantsResponse>(
                serde_json::to_value(&response).expect("response should encode")
            )
            .expect("response should decode"),
            response
        );

        let changed = ThreadParticipantsChangedNotification {
            workspace_id: "ws_123".to_owned(),
            thread_id: "thr_123".to_owned(),
            change: ThreadParticipantChangeKind::Removed,
            principal_id,
        };
        let changed_value = serde_json::to_value(changed).expect("notification should encode");
        assert_eq!(changed_value["change"], json!("removed"));
        for protected in ["display_name", "nickname", "role_key", "membership"] {
            assert!(changed_value.get(protected).is_none());
        }
    }

    #[test]
    fn thread_start_params_require_explicit_identifiers() {
        for (input, rejection_message, expected_field) in [
            (
                json!({"thread_id": "thr_123"}),
                "workspace_id is required",
                "workspace_id",
            ),
            (
                json!({"workspace_id": "ws_123"}),
                "thread_id is required",
                "thread_id",
            ),
        ] {
            let error =
                serde_json::from_value::<ThreadStartParams>(input).expect_err(rejection_message);
            assert!(error.to_string().contains(expected_field));
        }
    }

    #[test]
    fn thread_start_params_round_trip_workspace_and_thread_ids() {
        let params: ThreadStartParams = serde_json::from_value(json!({
            "thread_id": "thr_123",
            "workspace_id": "ws_123"
        }))
        .expect("params should decode");
        assert_eq!(params.workspace_id, "ws_123");
        assert_eq!(params.thread_id, "thr_123");
        let encoded = serde_json::to_value(params).expect("params should encode");
        assert_eq!(
            encoded,
            json!({"thread_id": "thr_123", "workspace_id": "ws_123"})
        );
    }
}
