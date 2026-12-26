//! Private, operation-specific payloads on an authenticated Gateway link.
//! Neither peer's local pairing key, database credentials nor session cross it.
use crate::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LinkedTaskTarget {
    pub gateway_id: String,
    pub publication_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LinkedTaskView {
    pub reference_id: String,
    pub gateway_name: String,
    pub run_id: Option<String>,
}

// The local link identity is supplied by the authenticated session. Request
// ids and consumer grants are only meaningful inside that particular link.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TaskAddress {
    pub request_id: String,
    pub grant_id: String,
    pub publication: String,
    pub scope_id: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskLaunch {
    pub initiator: PrincipalId,
    pub source_session: AuthSessionId,
    pub source_root: String,
    pub actions: Vec<String>,
    pub params: TaskCreateParams,
    pub creator: AgentPresentationSnapshot,
    /// Attribution on the source only. The destination admits a separate graph.
    pub creator_graph_root: AgentExecutionId,
    pub source_depth: i64,
    pub context: Vec<serde_json::Value>,
    pub source_permissions: TurnPermissionProfileSnapshot,
    pub backend: Option<AgentExecutionBackend>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskRequest {
    pub address: TaskAddress,
    pub operation: TaskOperation,
}

#[derive(Serialize, Deserialize)]
#[serde(
    rename_all = "snake_case",
    tag = "kind",
    content = "payload",
    deny_unknown_fields
)]
pub enum TaskOperation {
    Create(Box<TaskLaunch>),
    State,
    /// Resolve an ambiguous dispatch and close admission if it never committed.
    ResolveAttached,
    Detach,
    CancelAttached,
    Terminal {
        delivery_id: String,
        state: Box<TaskState>,
    },
    RunNow {
        action_id: String,
    },
    Review {
        reviewer: Box<AgentPresentationSnapshot>,
        thread_id: String,
        turn_id: String,
        operation: Box<ReviewOperation>,
    },
    Cancel {
        run_id: Option<String>,
    },
    Revoke,
    Observe {
        run_id: String,
        subscribe: bool,
    },
    Pending {
        run_id: String,
    },
    Timeline {
        run_id: String,
        page: ThreadTimelinePageParams,
    },
    Work {
        run_id: String,
        page: TurnWorkPageParams,
    },
    Items {
        run_id: String,
        page: TurnWorkItemsGetParams,
    },
    Permission {
        actor: ReplyActor,
        run_id: String,
        response: TurnPermissionRequestRespondParams,
    },
    CliPermission {
        actor: ReplyActor,
        run_id: String,
        response: CLIRuntimeRequestRespondParams,
    },
    Update {
        run_id: String,
        update: Box<TaskUpdate>,
    },
    ReadTurn {
        run_id: String,
        turn_id: String,
    },
    StopTurn {
        run_id: String,
        turn_id: String,
    },
    Changed {
        run_id: Option<String>,
    },
    Deliver(Box<LinkedTaskResult>),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LinkedTaskResult {
    pub run_anchor: Option<TaskTurnItem>,
    pub delivery_id: String,
    pub run_id: String,
    pub result: Option<TaskResult>,
    pub error: Option<TaskError>,
}

/// The public projection of one immediate Task. Result bodies are read via
/// Review::Read. A review embeds its own item, never a second copy.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum AttachedObservation {
    Item {
        item: PublicTaskWaitItem,
        accepted: Option<String>,
    },
    Review(Box<PublicTaskWaitReviewItem>),
}

impl AttachedObservation {
    pub fn item(&self) -> &PublicTaskWaitItem {
        match self {
            Self::Item { item, .. } => item,
            Self::Review(review) => &review.item,
        }
    }
    pub fn candidate(&self) -> Option<&str> {
        match self {
            Self::Item { accepted, .. } => accepted.as_deref(),
            Self::Review(review) => Some(&review.candidate.id),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observation: Option<Box<AttachedObservation>>,
    pub run_status: Option<TaskStatus>,
    pub task_id: String,
    pub revision: i64,
    pub anchor: TaskTurnItem,
    pub webhook_url: Option<String>,
    pub candidate_id: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(
    rename_all = "snake_case",
    tag = "kind",
    content = "payload",
    deny_unknown_fields
)]
pub enum ReviewOperation {
    Read {
        candidate_id: String,
        cursor: Option<String>,
        max_bytes: usize,
    },
    Accept(TaskAcceptParams),
    Revise(TaskReviseParams),
}

#[derive(Serialize, Deserialize)]
#[serde(
    rename_all = "snake_case",
    tag = "kind",
    content = "payload",
    deny_unknown_fields
)]
pub enum TaskReply {
    AdmissionClosed,
    Accepted(Box<TaskState>),
    State(Box<TaskState>),
    Open(Box<Thread>),
    Turn(Box<Turn>),
    Run(String),
    Candidate(Box<PublicTaskResultReadResponse>),
    Timeline(Box<ThreadTimelinePageResponse>),
    Work(Box<TurnWorkPageResponse>),
    Items(Box<TurnWorkItemsGetResponse>),
    Permission(Box<TurnPermissionRequestRespondResponse>),
    CliPermission(Box<CLIRuntimeRequestRespondResponse>),
    Pending {
        native: Vec<TurnPermissionRequestOpenedNotification>,
        cli: Vec<CLIRuntimeRequestOpenedNotification>,
    },
    Delivered(String),
    Ack,
}

#[derive(Serialize, Deserialize)]
#[serde(
    rename_all = "snake_case",
    tag = "kind",
    content = "payload",
    deny_unknown_fields
)]
pub enum TaskUpdate {
    Turn(Box<Turn>),
    NativeOpened(TurnPermissionRequestOpenedNotification),
    NativeClosed(TurnPermissionRequestResolvedNotification),
    CliOpened(CLIRuntimeRequestOpenedNotification),
    CliClosed(CLIRuntimeRequestResolvedNotification),
    Blocks(ThreadTimelineBlocksChangedNotification),
    Items(TurnWorkItemsChangedNotification),
    Work(TurnWorkStateChangedNotification),
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplyActor {
    pub principal_id: PrincipalId,
    pub session_id: AuthSessionId,
    pub request: RequestId,
}
