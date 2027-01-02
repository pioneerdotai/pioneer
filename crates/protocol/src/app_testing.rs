//! Private test installation requests. Authority and workspace come from the turn.
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Create {
    pub request_id: String,
    pub package_id: Option<String>,
    pub expected_fingerprint: Option<String>,
    pub app_id: Option<String>,
    pub expected_revision: Option<i64>,
    #[serde(default)]
    pub copy_data_and_pause: bool,
    /// Relative UTF-8 file names and contents for an otherwise clean APP_DATA.
    pub fixtures: Option<std::collections::BTreeMap<String, String>>,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct List {
    pub after: Option<String>,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Get {
    pub test_id: String,
}
pub type Open = Get;

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Update {
    pub test_id: String,
    pub expected_revision: i64,
    pub package_id: String,
    pub expected_fingerprint: String,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Reset {
    pub test_id: String,
    pub expected_revision: i64,
}
pub type Remove = Reset;
pub type Restart = Reset;

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Component {
    pub test_id: String,
    pub expected_revision: i64,
    pub component: String,
    pub tool: Option<String>,
    pub arguments: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Probe {
    pub test_id: String,
    pub expected_revision: i64,
    pub path: String,
    pub method: String,
    pub body: Option<String>,
    pub content_type: Option<String>,
}
