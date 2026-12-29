//! Device-scoped push only uses an already verified connection. Never replay
//! a capability through a newly selected endpoint after a reconnect.
use crate::{
    core::ClientCore,
    rpc::{self, JsonRpcResponseError},
};
use pioneer_protocol::{
    constants::methods,
    push::{Bind, Status, Unbind},
};
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PushRequest {
    pub connection_id: u64,
    pub gateway_id: String,
    pub principal_id: String,
    pub device_id: String,
    pub session_id: String,
    pub action: PushAction,
}
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
#[serde(
    tag = "kind",
    content = "params",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum PushAction {
    Status,
    Bind(Bind),
    Unbind(Unbind),
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Serialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum PushReply {
    Status(Status),
    Unsupported,
    Conflict,
    Denied,
    Unavailable,
    Stale,
}

impl ClientCore {
    pub fn push_subscription(&self, request: PushRequest) -> PushReply {
        let valid = || {
            !self.is_stopped()
                && self.current_auth_ticket().1 == Some(request.connection_id)
                && self.current_auth().is_some_and(|auth| {
                    auth.gateway.id.as_str() == request.gateway_id
                        && auth.principal.id.as_str() == request.principal_id
                        && auth.device.id.as_str() == request.device_id
                        && auth.session.id.as_str() == request.session_id
                })
        };
        if !valid() {
            return PushReply::Stale;
        }
        let sender = self.transport_runtime().ws_command_sender();
        let transport = sender.requests_for_connection(request.connection_id);
        let timeout = Duration::from_secs(20);
        let response: anyhow::Result<Status> = match &request.action {
            PushAction::Status => rpc::send_json_rpc_request_typed(
                &transport,
                methods::PUSH_STATUS,
                &serde_json::json!({}),
                timeout,
            ),
            PushAction::Bind(params) => {
                rpc::send_json_rpc_request_typed(&transport, methods::PUSH_BIND, params, timeout)
            }
            PushAction::Unbind(params) => {
                rpc::send_json_rpc_request_typed(&transport, methods::PUSH_UNBIND, params, timeout)
            }
        };
        if !valid() {
            return PushReply::Stale;
        }
        match response {
            Ok(status) if status.version == 1 => PushReply::Status(status),
            Ok(_) => PushReply::Unsupported,
            Err(error) => match rpc::json_rpc_response_error(&error) {
                Some(JsonRpcResponseError::Server {
                    code: Some(pioneer_protocol::METHOD_NOT_FOUND_CODE),
                    ..
                }) => PushReply::Unsupported,
                Some(JsonRpcResponseError::Server {
                    code: Some(-32009), ..
                }) => PushReply::Conflict,
                Some(JsonRpcResponseError::Server {
                    code: Some(-32043 | -32602),
                    ..
                }) => PushReply::Denied,
                _ => PushReply::Unavailable,
            },
        }
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn push_notification_bridge_requires_complete_identity() {
        let mut wire = serde_json::json!({"gateway_id":"g","principal_id":"p","device_id":"d","session_id":"s","connection_id":5,"action":{"kind":"unbind","params":{"subscriptionId":"id","expectedRevision":7}}});
        assert!(serde_json::from_value::<super::PushRequest>(wire.clone()).is_ok());
        wire.as_object_mut().unwrap().remove("session_id");
        assert!(serde_json::from_value::<super::PushRequest>(wire).is_err());
    }
}
