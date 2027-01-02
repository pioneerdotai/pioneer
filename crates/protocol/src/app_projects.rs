//! Agent operation arguments. Workspace and owner always come from the current turn.
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct List {
    pub after: Option<String>,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Get {
    pub after_release: Option<String>,
    pub project_id: String,
    /// Compare this working copy with its saved base.
    pub copy_id: Option<String>,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Create {
    pub request_id: String,
    pub name: String,
    pub description: Option<String>,
    /// Omit for a managed project. Otherwise an absolute, accessible Gateway directory.
    pub directory: Option<String>,
    /// For a local Git checkout, supply the full current commit hash.
    pub git_commit: Option<String>,
    /// Relative to the Git repository root.
    pub subdirectory: Option<String>,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Open {
    pub project_id: String,
    /// A fresh key creates an isolated working copy. Reuse it only for retries.
    pub request_id: String,
    /// Use a specific saved revision instead of the current head.
    pub revision_id: Option<String>,
    /// Resume an existing draft without rewriting files.
    pub copy_id: Option<String>,
    /// Request a local directory only if the agent shares the Gateway filesystem.
    pub local: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub managed: Option<bool>,
    /// Explicit source files for an import from a connected directory or checkout.
    pub import_files: Option<Vec<String>>,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct History {
    pub project_id: String,
    pub after: Option<String>,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Read {
    pub project_id: String,
    /// Choose either a portable draft or a saved revision.
    pub copy_id: Option<String>,
    pub revision_id: Option<String>,
    /// Omit to list the source tree.
    pub path: Option<String>,
    /// File byte offset or listing index.
    pub offset: Option<usize>,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Edit {
    pub project_id: String,
    pub copy_id: String,
    pub request_id: String,
    pub generation: i64,
    pub path: String,
    /// Replace a file with UTF-8 text or a base64-encoded binary.
    pub text: Option<String>,
    pub base64: Option<String>,
    pub executable: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_sha256: Option<String>,
    pub delete: Option<bool>,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Save {
    pub project_id: String,
    pub copy_id: String,
    pub request_id: String,
    pub generation: i64,
    pub message: String,
    /// Complete selection of relative file paths. Required for local working copies.
    pub files: Option<Vec<String>>,
    /// Managed copies only. Path to a JSON array of relative file names on the stopped project volume.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file_manifest: Option<String>,
    /// Acknowledge a newer head after integrating its changes, or deliberately restore an older tree.
    pub expected_head: Option<String>,
    /// Keep the project's current head when developing an older active release.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub preserve_head: bool,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Close {
    pub project_id: String,
    pub copy_id: String,
    pub generation: i64,
    /// Keep a draft by default. True permanently removes only this Pioneer working copy.
    pub discard: bool,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Detach {
    pub project_id: String,
}
