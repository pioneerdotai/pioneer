use anyhow::{Context, Result};
use pioneer_crud::CliRuntimeIdentitySeed;

pub(crate) fn from_effective_settings(
    configured: Vec<pioneer_config::EffectiveGatewayCliAgentRuntimeInstanceConfig>,
    identity_settings: &pioneer_protocol::GatewayCliRuntimeSettings,
) -> Result<Vec<CliRuntimeIdentitySeed>> {
    configured
        .into_iter()
        .map(|mut instance| {
            let settings = identity_settings
                .instances
                .iter()
                .find(|row| row.id == instance.id);
            let enabled_automatically = settings.is_some_and(|row| row.enabled_automatically);
            let enabled = instance.enabled;
            // Installing an executable changes availability without changing the configured identity.
            if enabled_automatically {
                instance.enabled = false;
            }
            let source_revision_material = serde_json::to_string(&instance)
                .context("failed to fingerprint canonical CLI runtime settings")?;
            Ok(CliRuntimeIdentitySeed {
                nickname: settings
                    .map(|configured| configured.nickname.clone())
                    .unwrap_or_else(|| instance.id.clone()),
                avatar_revision: match instance.kind {
                    pioneer_config::GatewayCliAgentRuntimeKindConfig::Acp => {
                        pioneer_protocol::AcpAgent::for_instance(
                            &instance.id,
                            Some(&instance.binary_path),
                        )
                        .map(|agent| agent.avatar_revision(false).to_owned())
                    }
                    _ => None,
                },
                id: instance.id,
                kind: match instance.kind {
                    pioneer_config::GatewayCliAgentRuntimeKindConfig::Codex => "codex".to_owned(),
                    pioneer_config::GatewayCliAgentRuntimeKindConfig::Claude => "claude".to_owned(),
                    pioneer_config::GatewayCliAgentRuntimeKindConfig::Acp => "acp".to_owned(),
                    pioneer_config::GatewayCliAgentRuntimeKindConfig::OpenCode => {
                        "opencode".to_owned()
                    }
                },
                display_name: instance.display_name,
                enabled,
                enabled_automatically,
                source_revision_material,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    #[test]
    fn automatic_installation_changes_availability_without_invalidating_identity() {
        let config = crate::isolated_test_app_config().unwrap();
        let mut gateway = config.gateway;
        gateway.cli_agent_runtime.enabled = true;
        let mut instance = gateway.effective_cli_agent_runtime_instances().remove(0);
        let mut settings = pioneer_protocol::GatewayCliRuntimeSettings::default();
        settings
            .instances
            .iter_mut()
            .find(|row| row.id == instance.id)
            .unwrap()
            .enabled_automatically = true;
        instance.enabled = false;
        let absent = super::from_effective_settings(vec![instance.clone()], &settings)
            .unwrap()
            .remove(0);
        instance.enabled = true;
        let installed = super::from_effective_settings(vec![instance.clone()], &settings)
            .unwrap()
            .remove(0);
        assert!(!absent.enabled && installed.enabled);
        let fingerprint = pioneer_crud::cli_runtime_identity_fingerprint;
        assert_eq!(fingerprint(&absent), fingerprint(&installed));
        settings
            .instances
            .iter_mut()
            .find(|row| row.id == instance.id)
            .unwrap()
            .enabled_automatically = false;
        let manual = super::from_effective_settings(vec![instance], &settings)
            .unwrap()
            .remove(0);
        assert_ne!(fingerprint(&manual), fingerprint(&installed));
    }
}
