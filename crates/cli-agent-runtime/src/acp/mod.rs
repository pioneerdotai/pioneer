//! Shared ACP v1 client for local CLI agents.

pub use agent_client_protocol::v1::schema::{
    CreateTerminalRequest, ReadTextFileRequest, WriteTextFileRequest,
};
mod transport;
pub use transport::{AcpClient, AcpRequestFrame, AcpRequestTooLarge, AcpRpcError};

use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::time::Duration;

#[derive(Debug, Clone, Default)]
pub struct AcpCapabilities {
    pub image: bool,
    pub embedded_context: bool,
    pub audio: bool,
    pub system_prompt: bool,
    pub auth_status: bool,
    /// Stdio is part of the v1 baseline. Missing HTTP/SSE flags do not
    /// imply a lack of stdio support. Respect an explicit opt-out only.
    pub declines_stdio_mcp: bool,
}

impl AcpCapabilities {
    /// Previously saved choices may contain the provider's full variant ID.
    /// Let the agent validate that opaque ID using its original picker mode.
    pub fn parameterized_model_picker(model: Option<&str>) -> bool {
        !model.is_some_and(|id| {
            id.strip_suffix(']')
                .and_then(|id| id.rsplit_once('['))
                .is_some_and(|(base, params)| {
                    !base.is_empty()
                        && params.split(',').all(|p| {
                            p.split_once('=')
                                .is_some_and(|(key, value)| !key.is_empty() && !value.is_empty())
                        })
                })
        })
    }

    pub async fn initialize(client: &AcpClient, timeout: Duration) -> Result<(Self, Value)> {
        Self::initialize_with(client, json!({}), true, timeout).await
    }

    pub async fn initialize_with(
        client: &AcpClient,
        mut capabilities: Value,
        parameterized_model_picker: bool,
        timeout: Duration,
    ) -> Result<(Self, Value)> {
        if parameterized_model_picker {
            capabilities["_meta"]["parameterizedModelPicker"] = json!(true);
        }
        let response = client
            .request(
                "initialize",
                json!({
                    "protocolVersion": 1,
                    "clientInfo": {"name": "pioneer", "version": env!("CARGO_PKG_VERSION")},
                    "clientCapabilities": capabilities,
                }),
                timeout,
            )
            .await?;
        ensure!(
            response["protocolVersion"] == 1,
            "agent did not negotiate ACP v1"
        );
        Ok((Self::from_initialize(&response), response))
    }

    pub fn from_initialize(response: &Value) -> Self {
        let agent = &response["agentCapabilities"];
        let prompt = &agent["promptCapabilities"];
        let advertised = |value: &Value| value.is_object() || value == true;
        Self {
            image: prompt["image"] == true,
            embedded_context: prompt["embeddedContext"] == true,
            audio: prompt["audio"] == true,
            system_prompt: advertised(&agent["sessionCapabilities"]["systemPrompt"]),
            auth_status: advertised(&agent["auth"]["status"]),
            declines_stdio_mcp: agent["mcpCapabilities"]["stdio"] == false,
        }
    }
}

impl AcpClient {
    pub async fn new_session(
        &self,
        cwd: &str,
        mcp_servers: &[Value],
        metadata: Option<&Value>,
        timeout: Duration,
    ) -> Result<Value> {
        let params = Self::new_session_params(cwd, mcp_servers, metadata)?;
        let result = self.request("session/new", params, timeout).await?;
        result["sessionId"]
            .as_str()
            .filter(|id| !id.is_empty())
            .context("missing ACP session ID")?;
        Ok(result)
    }

    fn new_session_params(
        cwd: &str,
        mcp_servers: &[Value],
        metadata: Option<&Value>,
    ) -> Result<Value> {
        let mut params = json!({"cwd": cwd, "mcpServers": mcp_servers});
        if let Some(metadata) = metadata {
            ensure!(
                metadata.is_object(),
                "ACP session metadata must be an object"
            );
            params
                .as_object_mut()
                .unwrap()
                .extend(metadata.as_object().unwrap().clone());
        }
        Ok(params)
    }
}

pub fn text(value: impl Into<String>) -> Value {
    json!({"type":"text", "text": value.into()})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn discovery_treats_missing_optional_fields_as_a_text_only_agent() {
        let minimal = AcpCapabilities::from_initialize(&json!({"protocolVersion":1}));
        assert!(!minimal.image && !minimal.audio && !minimal.embedded_context);
        assert!(!minimal.auth_status && !minimal.system_prompt && !minimal.declines_stdio_mcp);
        let full = AcpCapabilities::from_initialize(&json!({"agentCapabilities":{
            "promptCapabilities":{"image":true,"audio":true,"embeddedContext":true},
            "sessionCapabilities":{"systemPrompt":{}}, "auth":{"status":{}},
            "mcpCapabilities":{"http":false,"sse":false},
        }}));
        assert!(full.image && full.audio && full.embedded_context);
        assert!(full.auth_status && full.system_prompt && !full.declines_stdio_mcp);
    }

    #[test]
    fn new_session_preserves_instructions_and_mcp() {
        let metadata = json!({"_meta":{"vendor":{"instructions":"example"}}});
        let servers = [json!({"name":"pioneer","command":"/bridge","args":[],"env":[]})];
        let params = AcpClient::new_session_params("/project", &servers, Some(&metadata)).unwrap();
        assert_eq!(
            params,
            json!({"cwd":"/project","mcpServers":servers,"_meta":metadata["_meta"]})
        );
    }
}
