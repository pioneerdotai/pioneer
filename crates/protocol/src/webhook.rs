//! Common HTTP input. The original body is always retained, even for JSON.
pub use crate::task::TaskRunInputEncoding as WebhookEncoding;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy)]
pub enum WebhookTarget {
    Task,
    Workflow,
}

#[derive(Serialize, Deserialize, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WebhookInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    pub encoding: WebhookEncoding,
    pub body: String,
}
impl std::fmt::Debug for WebhookInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("WebhookInput([redacted])")
    }
}
impl From<WebhookInput> for crate::TaskRunTriggerInput {
    fn from(input: WebhookInput) -> Self {
        Self {
            task_event: None,
            scheduled_at: None,
            content_type: input.content_type,
            encoding: input.encoding,
            body: input.body,
        }
    }
}
