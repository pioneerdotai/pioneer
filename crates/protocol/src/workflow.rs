use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkflowGetParams {
    pub workspace_id: String,
    pub thread_id: String,
    pub workflow_id: String,
    pub revision: i64,
}

/// The immutable authoring document and compiler-resolved data paths.
/// No run input, journal entries or secret values are resolved for this read.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkflowGetResponse {
    pub workflow_id: String,
    pub head_revision: i64,
    pub revision: i64,
    pub definition: Value,
    pub connections: Vec<Value>,
    /// Resolved at publication. A bundled reference may omit its revision.
    #[serde(default)]
    pub pinned_revisions: std::collections::BTreeMap<String, i64>,
    #[serde(default)]
    pub tool_effects: std::collections::BTreeMap<String, String>,
    pub step_outputs: std::collections::BTreeMap<String, Value>,
    /// Current calendar bindings pinned to this revision, separate from the saved graph.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub schedules: Vec<WorkflowSchedule>,
}

/// Only display fields may cross this boundary. In particular this omits
/// launch arguments, subscription details, credentials and run history.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkflowSchedule {
    pub title: Option<String>,
    pub state: String,
    pub timer: WorkflowTimer,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WorkflowTimer {
    ScheduledAt {
        at: i64,
        timezone: Option<String>,
    },
    Interval {
        seconds: i64,
        overlap: WorkflowOverlapPolicy,
    },
    Cron {
        expression: String,
        timezone: String,
        overlap: WorkflowOverlapPolicy,
    },
}

// Bindings persisted before the policy existed permitted concurrent runs.
// New recurring schedules explicitly select Skip when created.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowOverlapPolicy {
    #[default]
    Allow,
    Skip,
    QueueLatest,
}
