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
}
