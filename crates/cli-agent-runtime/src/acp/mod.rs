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
        let agent = &response["agentCapabilities"];
        let prompt = &agent["promptCapabilities"];
        let supported = |value: &Value| value.as_bool().unwrap_or_default();
        Ok((
            Self {
                image: supported(&prompt["image"]),
                embedded_context: supported(&prompt["embeddedContext"]),
                audio: supported(&prompt["audio"]),
            },
            response,
        ))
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
