//! Shared by the desktop settings surface and the mobile settings binding.
use super::runtime::SettingsEpoch;
use crate::core::{ClientCore, ClientDemand, ClientScope};
use pioneer_protocol::{
    constants::methods,
    gateway_links::{Command, Problem, Reply},
};
use std::time::Duration;

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, serde::Serialize)]
pub struct SavedAddress {
    pub name: String,
    pub address: String,
}

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, serde::Serialize)]
pub struct GatewayLinksPublication {
    pub request_id: String,
    pub reply: Reply,
    pub saved: Vec<SavedAddress>,
}

impl ClientCore {
    pub(crate) fn execute_links(
        &self,
        epoch: &SettingsEpoch,
        request_id: String,
        command: Command,
    ) {
        let sender = self.transport_runtime().ws_command_sender();
        let connection = sender
            .current_gateway_http_access()
            .ok()
            .map(|a| a.generation);
        let allowed = self
            .authorization_snapshot(None, None)
            .is_some_and(|s| s.global.can_manage_gateway_settings);
        let valid = || {
            let owner = self
                .identity_authorization
                .lock()
                .expect("identity owner poisoned");
            epoch.matches_owner(&owner, self.settings_workspace())
                && owner.connection_matches(connection)
        };
        if !valid() {
            return;
        }
        let reply = if !allowed {
            Reply::Failed {
                problem: Problem::Forbidden,
            }
        } else if let Some(connection) = connection {
            crate::rpc::send_json_rpc_request_typed(
                &sender.requests_for_connection(connection),
                methods::GATEWAY_LINKS,
                &command,
                Duration::from_secs(30),
            )
            .unwrap_or_else(|error| {
                let problem = if crate::rpc::json_rpc_authorization_failure(&error).is_some() {
                    Problem::Forbidden
                } else {
                    Problem::Unreachable
                };
                Reply::Failed { problem }
            })
        } else {
            Reply::Failed {
                problem: Problem::Unreachable,
            }
        };
        let mut saved = vec![];
        if let Reply::Overview { overview } = &reply
            && let Some(registry) = self.gateway_registry()
        {
            for gateway in registry.remotes {
                if Some(&gateway.id) != registry.active_gateway_id.as_ref()
                    && gateway.server_gateway_id.as_ref().map(|id| id.as_str())
                        != Some(&overview.local.id)
                {
                    saved.push(SavedAddress {
                        name: gateway.name,
                        address: gateway.gateway_base_url.as_str().to_owned(),
                    });
                }
            }
        }
        let owner = self
            .identity_authorization
            .lock()
            .expect("identity owner poisoned");
        if epoch.matches_owner(&owner, self.settings_workspace())
            && owner.connection_matches(connection)
            && self.current_scope_demand(&ClientScope::GatewayLinks)
                != Some(ClientDemand::Suspended)
            && !self.is_stopped()
        {
            let refresh_targets = matches!(
                command,
                Command::ToggleAccess { .. }
                    | Command::Pair { .. }
                    | Command::Pause { .. }
                    | Command::Retry { .. }
                    | Command::Unlink { .. }
                    | Command::Routes { .. }
            ) && !matches!(reply, Reply::Failed { .. });
            self.publish_settings_value(
                ClientScope::GatewayLinks,
                GatewayLinksPublication {
                    request_id,
                    reply,
                    saved,
                },
            );
            drop(owner);
            if refresh_targets {
                self.refresh_composer_targets(None);
            }
        }
    }
}
