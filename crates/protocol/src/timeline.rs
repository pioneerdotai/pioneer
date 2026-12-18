use crate::{
    CLIRuntimePendingRequest, CLIRuntimePendingRequestStatus, MarkdownDocument, TaskTurnItem,
    ThreadMode, TurnAuthorSnapshot, TurnItem, TurnItemType, TurnMention, UserInput,
    UserMessageAttachment,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TimelineCursor {
    pub value: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq, Default)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TimelinePageAnchor {
    #[default]
    Newest,
    Oldest,
    Before {
        cursor: TimelineCursor,
    },
    After {
        cursor: TimelineCursor,
    },
    Around {
        cursor: TimelineCursor,
    },
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct TimelinePageInfo {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before_cursor: Option<TimelineCursor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_cursor: Option<TimelineCursor>,
    pub has_more_before: bool,
    pub has_more_after: bool,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum TurnWorkPresentation {
    ExpandedLive,
    CollapsedAfterFinal,
    ExpandedTerminalNoFinal,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum TurnWorkState {
    Starting,
    Running,
    WaitingForApproval,
    Stalled,
    Completed,
    Blocked,
    Failed,
    Interrupted,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TurnWorkBlock {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub html_publications: Vec<crate::HtmlPublication>,
    pub turn_id: String,
    pub presentation: TurnWorkPresentation,
    pub state: TurnWorkState,
    /// Server-owned aggregate state for the root Agent work graph bound to
    /// this Turn. Descendant Turns do not repeat the graph projection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_work_graph: Option<crate::AgentWorkGraphProjection>,
    /// Exact execution whose work this row presents. This is separate from
    /// the Turn input author and is required for stable Agent attribution.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<TurnAuthorSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at_unix_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at_unix_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elapsed_ms: Option<u64>,
    pub work_count: u64,
    pub visible_work_count: u64,
    pub hidden_work_count: u64,
    pub has_more_before: bool,
    pub has_more_after: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before_cursor: Option<TimelineCursor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_cursor: Option<TimelineCursor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_work_item_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_work_item_id: Option<String>,
}

/// Read-only presentation of a canonical Codex retry notice owned by a Task's
/// hidden execution. This never becomes a canonical event in the viewing thread.
#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CodexRetryNotice {
    pub source_thread_id: String,
    pub source_turn_id: String,
    pub item_id: String,
    pub message: String,
    pub occurred_at_unix_ms: i64,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TimelineBlockKind {
    #[serde(rename_all = "camelCase")]
    UserMessage {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        item_id: Option<String>,
        #[serde(default)]
        inputs: Vec<UserInput>,
        #[serde(default)]
        text: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        attachments: Vec<UserMessageAttachment>,
        #[serde(default)]
        mode: ThreadMode,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        author: Option<TurnAuthorSnapshot>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        route: Option<crate::SafeRouteProvenance>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reply: Option<TimelineReplySummary>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        mentions: Vec<TurnMention>,
        #[serde(default)]
        revision: u64,
        #[serde(default)]
        edited: bool,
        #[serde(default)]
        deleted: bool,
    },
    #[serde(rename_all = "camelCase")]
    TurnWork { work: TurnWorkBlock },
    #[serde(rename_all = "camelCase")]
    DetachedTaskRun {
        task: TaskTurnItem,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        codex_retry_notices: Vec<CodexRetryNotice>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        author: Option<TurnAuthorSnapshot>,
    },
    #[serde(rename_all = "camelCase")]
    AssistantMessage {
        /// Ordered, version-pinned outputs of this exact final answer.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        outputs: Vec<crate::ArtifactRef>,
        /// Exact HTML content of this canonical response; source ownership is unchanged.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        html_publications: Vec<crate::HtmlPublication>,
        item_id: String,
        text: String,
        #[serde(default = "completed_turn_work_item_status")]
        status: TurnWorkItemStatus,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        markdown: Option<MarkdownDocument>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        author: Option<TurnAuthorSnapshot>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        route: Option<crate::SafeRouteProvenance>,
    },
    #[serde(rename_all = "camelCase")]
    TurnState {
        state: TurnWorkState,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message: Option<String>,
        /// Exact responding execution whose work this lifecycle row describes.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        author: Option<TurnAuthorSnapshot>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        route: Option<crate::SafeRouteProvenance>,
    },
    #[serde(rename_all = "camelCase")]
    PendingRequest {
        runtime_id: String,
        request_id: String,
        status: CLIRuntimePendingRequestStatus,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        item_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        author: Option<TurnAuthorSnapshot>,
        request: CLIRuntimePendingRequest,
    },
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TimelineReplySummary {
    pub turn_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<TurnAuthorSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(default)]
    pub deleted: bool,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TimelineBlock {
    pub workspace_id: String,
    pub thread_id: String,
    pub block_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    pub sort_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at_unix_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at_unix_ms: Option<i64>,
    pub kind: TimelineBlockKind,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ThreadTimelinePageParams {
    pub thread_id: String,
    #[serde(default)]
    pub anchor: TimelinePageAnchor,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ThreadTimelinePageResponse {
    pub workspace_id: String,
    pub thread_id: String,
    pub projection_version: i64,
    #[serde(default)]
    pub blocks: Vec<TimelineBlock>,
    pub page: TimelinePageInfo,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum TurnWorkItemStatus {
    Running,
    Completed,
    Blocked,
    Failed,
    Cancelled,
}

fn completed_turn_work_item_status() -> TurnWorkItemStatus {
    TurnWorkItemStatus::Completed
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TurnWorkItem {
    pub work_item_id: String,
    pub item_id: String,
    pub turn_id: String,
    pub order_key: String,
    #[serde(default)]
    pub source_sequence: i64,
    #[serde(default)]
    pub source_updated_at_unix_micros: i64,
    pub item_type: TurnItemType,
    pub status: TurnWorkItemStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at_unix_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at_unix_ms: Option<i64>,
    pub item: TurnItem,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<JsonValue>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TurnWorkPageParams {
    pub thread_id: String,
    pub turn_id: String,
    #[serde(default)]
    pub anchor: TimelinePageAnchor,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TurnWorkPageResponse {
    pub workspace_id: String,
    pub thread_id: String,
    pub turn_id: String,
    pub projection_version: i64,
    #[serde(default)]
    pub source_high_watermark: i64,
    #[serde(default)]
    pub projection_updated_at_unix_micros: i64,
    /// `None` is an authoritative tombstone: the Turn exists, but it does not
    /// own a work projection (for example, a detached Task owns the work).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work: Option<TurnWorkBlock>,
    #[serde(default)]
    pub items: Vec<TurnWorkItem>,
    pub page: TimelinePageInfo,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TurnWorkTombstone {
    pub turn_id: String,
    pub block_id: String,
    #[serde(default)]
    pub source_high_watermark: i64,
    #[serde(default)]
    pub projection_updated_at_unix_micros: i64,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TurnWorkItemsGetParams {
    pub thread_id: String,
    pub turn_id: String,
    pub work_item_ids: Vec<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TurnWorkItemsGetResponse {
    pub workspace_id: String,
    pub thread_id: String,
    pub turn_id: String,
    pub projection_version: i64,
    #[serde(default)]
    pub source_high_watermark: i64,
    #[serde(default)]
    pub projection_updated_at_unix_micros: i64,
    #[serde(default)]
    pub items: Vec<TurnWorkItem>,
    #[serde(default)]
    pub removed_work_item_ids: Vec<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum TimelineChangeReason {
    Backfill,
    LiveEvent,
    StateChanged,
    PageInvalidated,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ThreadTimelineBlocksChangedNotification {
    pub workspace_id: String,
    pub thread_id: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub changed_block_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed_block_ids: Vec<String>,
    /// Revisioned removals prevent delayed pages or state notifications from
    /// resurrecting a work row after its authoritative projection disappeared.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub turn_work_tombstones: Vec<TurnWorkTombstone>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before_cursor: Option<TimelineCursor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_cursor: Option<TimelineCursor>,
    pub reason: TimelineChangeReason,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TurnWorkItemsChangedNotification {
    pub workspace_id: String,
    pub thread_id: String,
    pub turn_id: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub changed_work_item_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed_work_item_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before_cursor: Option<TimelineCursor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_cursor: Option<TimelineCursor>,
    pub reason: TimelineChangeReason,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TurnWorkStateChangedNotification {
    pub workspace_id: String,
    pub thread_id: String,
    pub turn_id: String,
    #[serde(default)]
    pub source_high_watermark: i64,
    #[serde(default)]
    pub projection_updated_at_unix_micros: i64,
    pub work: TurnWorkBlock,
    pub reason: TimelineChangeReason,
}
