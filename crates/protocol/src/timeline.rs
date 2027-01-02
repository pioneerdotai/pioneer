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
    /// Subset explicitly opened by the reader. Other rows are headers only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub detail_ids: Vec<String>,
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

impl TurnItemType {
    /// Messages render inline. Task anchors navigate directly to a thread.
    pub fn has_work_detail(self) -> bool {
        !matches!(self, Self::AgentMessage | Self::UserMessage | Self::Task)
    }
}

/// Only the fields needed to label a file operation. Never carry file contents,
/// continuation tokens or arbitrary arguments into a collapsed item.
#[derive(Debug, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct FileToolPreview {
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pattern: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start_line: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end_line: Option<u64>,
}

impl FileToolPreview {
    fn from_fields<'a>(
        name: &str,
        arguments: &'a JsonValue,
        metadata: impl Fn(&str) -> Option<&'a str>,
    ) -> Option<Self> {
        if !matches!(name, "read_file" | "grep_files" | "list_dir") {
            return None;
        }
        let text = |key: &str| {
            arguments[key]
                .as_str()
                .filter(|s| !s.is_empty())
                .or_else(|| metadata(key))
        };
        let short = |s: &str| {
            s.chars()
                .take(160)
                .collect::<String>()
                .replace(['\r', '\n', '\t'], " ")
        };
        let path = text("path");
        let mut preview = Self::default();
        match name {
            "read_file" => {
                let file = path?.rsplit(['/', '\\']).next().filter(|s| !s.is_empty())?;
                preview.path = short(file);
                // The requested limit may exceed EOF or the byte budget.
                if let (Some(start), Some(end)) = (
                    metadata("startLine").and_then(|s| s.parse::<u64>().ok()),
                    metadata("endLine").and_then(|s| s.parse::<u64>().ok()),
                ) && start > 0
                    && end >= start
                {
                    preview.start_line = Some(start);
                    preview.end_line = Some(end);
                }
            }
            "grep_files" => {
                preview.path = short(path.unwrap_or("."));
                preview.pattern = Some(short(text("pattern")?));
            }
            _ => preview.path = short(path.or_else(|| metadata("root")).unwrap_or(".")),
        }
        Some(preview)
    }
}

impl TurnItem {
    // A collapsed change keeps just the first basename and the total, never the other paths.
    fn changed_file_name(path: &str) -> Option<String> {
        let file = path.rsplit(['/', '\\']).next()?.trim();
        if file.is_empty() {
            return None;
        }
        Some(
            file.chars()
                .take(160)
                .collect::<String>()
                .replace(['\r', '\n', '\t'], " "),
        )
    }

    pub fn file_change_preview(&self) -> Option<(String, usize)> {
        let Self::FileChange {
            changed_files,
            changed_file_count,
            ..
        } = self
        else {
            return None;
        };
        let file = Self::changed_file_name(changed_files.first()?)?;
        let count = changed_file_count.unwrap_or(changed_files.len()).max(1);
        Some((file, count))
    }

    pub fn file_tool_preview(&self) -> Option<FileToolPreview> {
        let Self::DynamicToolCall {
            tool_name,
            arguments,
            storage,
            ..
        } = self
        else {
            return None;
        };
        FileToolPreview::from_fields(tool_name, arguments, |key| {
            let crate::ToolStoragePayload::Metadata { metadata } = storage else {
                return None;
            };
            match metadata.get(key)? {
                crate::ToolMetadataValue::String { value }
                | crate::ToolMetadataValue::Number { value } => Some(value),
                _ => None,
            }
        })
    }
}

impl TurnItem {
    fn work_files(header: &mut JsonValue, count: usize, first: Option<&str>) {
        header["changedFileCount"] = serde_json::json!(count);
        if let Some(file) = first.and_then(Self::changed_file_name) {
            header["changedFiles"] = serde_json::json!([file]);
        }
    }

    fn work_command<'a>(parts: impl Iterator<Item = &'a str>, arguments: &JsonValue) -> JsonValue {
        // Some providers supply the command only as a tool argument.
        let mut parts = parts.filter(|v| !v.trim().is_empty()).peekable();
        let fallback = ["cmd", "command"].into_iter().find_map(|key| {
            arguments
                .get(key)
                .and_then(JsonValue::as_str)
                .filter(|cmd| !cmd.trim().is_empty())
        });
        let mut budget = 240;
        let mut bounded = |part: &str| {
            let value: String = part.chars().take(budget).collect();
            budget -= value.chars().count();
            (!value.is_empty()).then_some(value)
        };
        let command = if parts.peek().is_some() {
            parts.take(32).filter_map(bounded).collect::<Vec<_>>()
        } else if let Some(cmd) = fallback {
            bounded(cmd).into_iter().collect()
        } else {
            arguments
                .get("command")
                .and_then(JsonValue::as_array)
                .into_iter()
                .flatten()
                .take(32)
                .filter_map(JsonValue::as_str)
                .filter_map(bounded)
                .collect()
        };
        serde_json::json!(command)
    }

    /// Only bounded fields used by the collapsed row belong in the projection.
    pub fn work_header_fields(payload: &JsonValue) -> JsonValue {
        use serde_json::json;
        let mut header = json!({});
        for key in [
            "toolName", "query", "url", "title", "path", "message", "code", "level", "status",
        ] {
            if let Some(value) = payload.get(key).and_then(JsonValue::as_str) {
                header[key] = json!(value.chars().take(240).collect::<String>());
            }
        }
        for key in ["resultCount", "success", "exitCode", "statusCode"] {
            if let Some(value) = payload.get(key).filter(|v| v.is_number() || v.is_boolean()) {
                header[key] = value.clone();
            }
        }
        if payload["type"] == "dynamicToolCall"
            && let Some(preview) = FileToolPreview::from_fields(
                payload["toolName"].as_str().unwrap_or_default(),
                &payload["arguments"],
                |key| payload["storage"]["metadata"][key]["value"].as_str(),
            )
        {
            header["filePreview"] = json!(preview);
        }
        if payload["type"] == "commandExecution" {
            header["command"] = Self::work_command(
                payload["command"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(JsonValue::as_str),
                &payload["arguments"],
            );
        }
        if payload["type"] == "fileChange" {
            let files = payload["changedFiles"].as_array();
            let count = payload["changedFileCount"]
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
                .unwrap_or_else(|| files.map_or(0, Vec::len));
            Self::work_files(
                &mut header,
                count,
                files.and_then(|v| v.first()).and_then(JsonValue::as_str),
            );
        }
        for key in ["status", "nativeMethod"] {
            if let Some(value) = payload["details"].get(key).and_then(JsonValue::as_str) {
                header["details"][key] = json!(value.chars().take(120).collect::<String>());
            }
        }
        header
    }

    pub fn work_header(
        kind: TurnItemType,
        id: &str,
        status: TurnWorkItemStatus,
        header: &JsonValue,
    ) -> serde_json::Result<Self> {
        use serde_json::json;
        let mut value = if header.is_object() {
            header.clone()
        } else {
            json!({})
        };
        value["id"] = json!(id);
        let tag = match kind {
            TurnItemType::Reasoning => {
                return Ok(Self::Reasoning {
                    id: id.to_owned(),
                    summary: vec![],
                    content: vec![],
                });
            }
            TurnItemType::SystemEvent => {
                if value["message"].is_null() {
                    value["message"] = json!("System event");
                }
                if value["level"].is_null() {
                    value["level"] = json!("info");
                }
                value["type"] = json!("systemEvent");
                return serde_json::from_value(value);
            }
            TurnItemType::CommandExecution => "commandExecution",
            TurnItemType::FileChange => "fileChange",
            TurnItemType::WebSearch => "webSearch",
            TurnItemType::WebFetch => "webFetch",
            TurnItemType::Download => "download",
            TurnItemType::DynamicToolCall => "dynamicToolCall",
            _ => return Err(serde::de::Error::custom("inline row cannot be collapsed")),
        };
        value["type"] = json!(tag);
        let name = value["toolName"]
            .as_str()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(match kind {
                TurnItemType::CommandExecution => "exec_command",
                TurnItemType::FileChange => "apply_patch",
                TurnItemType::WebSearch => "web_search",
                TurnItemType::WebFetch => "web_fetch",
                TurnItemType::DynamicToolCall => "Tool",
                _ => tag,
            })
            .to_owned();
        value["outputPolicy"] = json!(crate::ToolOutputPolicySnapshot::for_tool_name(&name));
        value["toolName"] = json!(name);
        value["arguments"] = json!({});
        value["storage"] = json!({"kind":"none"});
        if kind == TurnItemType::DynamicToolCall
            && matches!(name.as_str(), "read_file" | "grep_files" | "list_dir")
            && let Ok(preview) =
                serde_json::from_value::<FileToolPreview>(value["filePreview"].take())
        {
            value["storage"] = json!(crate::ToolStoragePayload::Metadata {
                metadata: crate::ToolMetadata::from_json(json!(preview)),
            });
        }
        value["display"] = json!({"kind":"hidden"});
        if value["status"].is_null() {
            value["status"] = json!(match status {
                TurnWorkItemStatus::Running => "in_progress",
                TurnWorkItemStatus::Completed => "completed",
                _ => "failed",
            });
        }
        serde_json::from_value(value)
    }
}

impl TurnItem {
    pub fn collapsed_work_item(&self, status: TurnWorkItemStatus) -> serde_json::Result<Self> {
        // Build the header directly. Never serialize outputs, observations, tool arguments or reasoning.
        use serde_json::json;
        let mut v = json!({});
        let short = |s: &str| s.chars().take(240).collect::<String>();
        match self {
            Self::SystemEvent {
                level,
                message,
                code,
                details,
                ..
            } => {
                v = json!({"level":level,"message":short(message),"code":code});
                if let Some(details) = details {
                    for key in ["status", "nativeMethod"] {
                        if let Some(value) = details[key].as_str() {
                            v["details"][key] = json!(short(value));
                        }
                    }
                }
            }
            Self::CommandExecution {
                command, arguments, ..
            } => {
                v["command"] = Self::work_command(command.iter().map(String::as_str), arguments);
            }
            Self::FileChange {
                changed_files,
                changed_file_count,
                exit_code,
                ..
            } => {
                Self::work_files(
                    &mut v,
                    changed_file_count.unwrap_or(changed_files.len()),
                    changed_files.first().map(String::as_str),
                );
                v["exitCode"] = json!(exit_code);
            }
            Self::WebSearch {
                query,
                result_count,
                ..
            } => {
                v["query"] = json!(query.as_deref().map(short));
                v["resultCount"] = json!(result_count);
            }
            Self::WebFetch {
                url,
                title,
                status_code,
                ..
            } => {
                v["url"] = json!(url.as_deref().map(short));
                v["title"] = json!(title.as_deref().map(short));
                v["statusCode"] = json!(status_code);
            }
            Self::Download { url, path, .. } => {
                v["url"] = json!(url.as_deref().map(short));
                v["path"] = json!(path.as_deref().map(short));
            }
            Self::DynamicToolCall { .. } => {
                if let Some(preview) = self.file_tool_preview() {
                    v["filePreview"] = json!(preview);
                }
            }
            Self::Reasoning { .. } => {}
            _ => return Ok(self.clone()),
        }
        match self {
            Self::CommandExecution {
                tool_name,
                status,
                success,
                ..
            }
            | Self::FileChange {
                tool_name,
                status,
                success,
                ..
            }
            | Self::WebSearch {
                tool_name,
                status,
                success,
                ..
            }
            | Self::WebFetch {
                tool_name,
                status,
                success,
                ..
            }
            | Self::Download {
                tool_name,
                status,
                success,
                ..
            }
            | Self::DynamicToolCall {
                tool_name,
                status,
                success,
                ..
            } => {
                v["toolName"] = json!(short(tool_name));
                v["status"] = json!(status);
                v["success"] = json!(success);
            }
            _ => {}
        }
        Self::work_header(self.item_type(), self.item_id(), status, &v)
    }
}

impl TurnWorkItem {
    pub fn collapse_detail(&mut self) {
        if self.detail_state() == Some("open") {
            if let Ok(header) = self.item.collapsed_work_item(self.status) {
                self.item = header;
            }
        }
        if matches!(self.detail_state(), Some("loading" | "open")) {
            self.set_detail_state("collapsed");
        }
    }

    pub fn detail_state(&self) -> Option<&str> {
        self.metadata.as_ref()?.get("workDetail")?.as_str()
    }
    pub fn set_detail_state(&mut self, state: &str) {
        self.metadata.get_or_insert_with(|| serde_json::json!({}))["workDetail"] =
            serde_json::json!(state);
    }
}

#[cfg(test)]
mod file_preview_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn file_change_header_keeps_only_the_first_name_and_total() {
        let status = TurnWorkItemStatus::Completed;
        let item = TurnItem::work_header(
            TurnItemType::FileChange,
            "edit",
            status,
            &json!({
                "toolName": "apply_patch",
                "changedFiles": [r"private\src\main.rs", "private/lib.rs", "private/mod.rs"]
            }),
        )
        .unwrap();
        let fields = TurnItem::work_header_fields(&json!(item));
        assert!(!fields.to_string().contains("private"));
        let header = TurnItem::work_header(item.item_type(), "edit", status, &fields).unwrap();
        assert_eq!(header.file_change_preview(), Some(("main.rs".into(), 3)));
        assert_eq!(TurnItem::work_header_fields(&json!(header)), fields);
        assert_eq!(json!(header)["changedFiles"], json!(["main.rs"]));
        assert_eq!(header, item.collapsed_work_item(status).unwrap());
        assert_eq!(header, header.collapsed_work_item(status).unwrap());
    }

    #[test]
    fn file_headers_survive_replay_and_collapse_without_arguments_or_output() {
        let status = TurnWorkItemStatus::Completed;
        for (tool, args, expected) in [
            (
                "read_file",
                json!({"path": "src/main.rs", "max_lines": 200, "cursor": "private"}),
                json!({"path": "main.rs", "startLine": 120, "endLine": 132}),
            ),
            (
                "grep_files",
                json!({"path": "src", "pattern": "one\ntwo", "glob": "private"}),
                json!({"path": "src", "pattern": "one two"}),
            ),
            (
                "list_dir",
                json!({"path": "crates"}),
                json!({"path": "crates"}),
            ),
        ] {
            let mut item = TurnItem::work_header(
                TurnItemType::DynamicToolCall,
                "call",
                status,
                &json!({"toolName": tool}),
            )
            .unwrap();
            let TurnItem::DynamicToolCall {
                arguments, storage, ..
            } = &mut item
            else {
                unreachable!()
            };
            *arguments = args;
            *storage = crate::ToolStoragePayload::Metadata {
                metadata: crate::ToolMetadata::from_json(json!({
                    "startLine": 120, "endLine": 132, "continuation": "private"
                })),
            };
            let fields = TurnItem::work_header_fields(&json!(item));
            assert_eq!(fields["filePreview"], expected);
            let header = TurnItem::work_header(item.item_type(), "call", status, &fields).unwrap();
            assert_eq!(header, item.collapsed_work_item(status).unwrap());
            assert_eq!(header, header.collapsed_work_item(status).unwrap());
            assert_eq!(json!(header)["arguments"], json!({}));
            assert_eq!(json!(header)["display"]["kind"], "hidden");
            assert!(!json!(header).to_string().contains("private"));
        }
    }
}
