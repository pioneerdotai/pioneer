//! Agent operation arguments. Workspace and owner always come from the current turn.
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Prepare {
    pub request_id: String,
    pub source_path: String,
    pub env_id: Option<String>,
    pub generation: Option<i64>,
    pub project_id: Option<String>,
    pub revision_id: Option<String>,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UploadStart {
    pub request_id: String,
    pub compressed_size_bytes: u64,
    pub sha256: String,
    pub proof_sha256: String,
    pub project_id: Option<String>,
    pub revision_id: Option<String>,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UploadFinish {
    pub package_id: String,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Get {
    pub package_id: String,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Discard {
    pub package_id: String,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Preview {
    pub package_id: String,
    pub app_id: Option<String>,
    pub expected_revision: Option<i64>,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Install {
    pub package_id: String,
    pub expected_fingerprint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tested_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tested_revision: Option<i64>,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Start {
    pub app_id: String,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Open {
    pub app_id: String,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Update {
    pub app_id: String,
    pub expected_revision: i64,
    pub package_id: String,
    pub expected_fingerprint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tested_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tested_revision: Option<i64>,
    #[serde(default)]
    pub confirm_changes: bool,
    #[serde(default)]
    pub apply_when_idle: bool,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReleasesList {
    pub app_id: String,
    pub before_revision: Option<i64>,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReleaseGet {
    pub app_id: String,
    pub release_id: String,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UpdatesList {
    pub app_id: Option<String>,
    pub after: Option<i64>,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UpdateGet {
    pub update_id: String,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UpdateCancel {
    pub update_id: String,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UpdateResume {
    pub update_id: String,
    pub app_id: String,
    pub expected_revision: i64,
    pub expected_fingerprint: String,
    #[serde(default)]
    pub confirm_changes: bool,
}
