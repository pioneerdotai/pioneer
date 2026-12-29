use anyhow::{Context, Result, bail};
use pioneer_config::{
    AppConfig, GatewayCliAgentRuntimeInstanceConfig, GatewayCliAgentRuntimeInstancesConfig,
    GatewayCliAgentRuntimeKindConfig, GatewayConfig, GatewayMemoryConfig,
    GatewayMemoryModelSelectionConfig,
    GatewayMemoryModelSelectionSource as ConfigGatewayMemoryModelSelectionSource,
    GatewayRemoteAccessConfig, GatewaySelfImprovementConfig,
    GatewaySelfImprovementModelSelectionConfig, GatewayThreadEpisodicConfig,
    GatewayThreadEpisodicVectorProviderConfig, GatewayThreadEpisodicVectorSearchConfig,
    GatewayVoiceConfig, GatewayVoiceInputProviderConfig,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::{Component, Path};

use crate::helpers::normalize_non_empty;
use pioneer_provider::providers::local_transcription_model_info;

#[derive(Debug, Clone, Serialize)]
#[serde(deny_unknown_fields)]
pub struct GatewaySettings {
    version: u32,
    #[serde(default, skip_serializing_if = "GatewayGeneralSettings::is_default")]
    general: GatewayGeneralSettings,
    secrets: GatewaySecretsSettings,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    memory: Option<GatewayMemorySettingsOverride>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    thread_episodic: Option<GatewayThreadEpisodicSettingsOverride>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    workspaces: BTreeMap<String, GatewayWorkspaceSettingsOverride>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cli_runtimes: Option<GatewayCliRuntimeSettingsOverride>,
    #[serde(
        default,
        skip_serializing_if = "GatewayRemoteAccessSettingsOverride::is_default"
    )]
    remote_access: GatewayRemoteAccessSettingsOverride,
    #[serde(
        default,
        skip_serializing_if = "GatewayVoiceInputSettingsOverride::is_default"
    )]
    voice_input: GatewayVoiceInputSettingsOverride,
    #[serde(skip)]
    migrated: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GatewaySettingsWire {
    version: u32,
    #[serde(default)]
    general: GatewayGeneralSettings,
    secrets: GatewaySecretsSettings,
    #[serde(default)]
    memory: Option<GatewayMemorySettingsOverride>,
    #[serde(default)]
    self_improvement: Option<GatewaySelfImprovementConfig>,
    #[serde(default)]
    thread_episodic: Option<GatewayThreadEpisodicSettingsOverride>,
    #[serde(default)]
    workspaces: BTreeMap<String, GatewayWorkspaceSettingsOverride>,
    #[serde(default)]
    cli_runtimes: Option<GatewayCliRuntimeSettingsOverride>,
    #[serde(default)]
    remote_access: GatewayRemoteAccessSettingsOverride,
    #[serde(default)]
    voice_input: GatewayVoiceInputSettingsOverride,
}

impl<'de> Deserialize<'de> for GatewaySettings {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        // Retire only known removed settings before strict validation of the wire.
        let mut value = toml::Value::deserialize(deserializer)?;
        let mut retired = false;
        for (section, keys) in [
            ("general", &["preflight_model"][..]),
            (
                "memory",
                &[
                    "deterministic_recall_enabled",
                    "active_recall_enabled",
                    "active_recall_model",
                ][..],
            ),
        ] {
            if let Some(table) = value.get_mut(section).and_then(toml::Value::as_table_mut) {
                for key in keys {
                    retired |= table.remove(*key).is_some();
                }
            }
        }
        let wire: GatewaySettingsWire = value.try_into().map_err(serde::de::Error::custom)?;
        let migrated_legacy_self_improvement = wire.self_improvement.is_some();
        let mut settings = Self {
            version: wire.version,
            general: wire.general,
            secrets: wire.secrets,
            memory: wire.memory,
            thread_episodic: wire.thread_episodic,
            workspaces: wire.workspaces,
            cli_runtimes: wire.cli_runtimes,
            remote_access: wire.remote_access,
            voice_input: wire.voice_input,
            migrated: migrated_legacy_self_improvement || retired,
        };
        if settings.cli_runtimes.as_ref().is_some_and(|runtimes| {
            !runtimes.instances_authoritative && runtimes.acp_registry_version == 0
        }) {
            settings.migrate_default_claude_cli_runtime_instance();
            settings.migrate_default_opencode_cli_runtime_instance();
            if let Some(runtimes) = &mut settings.cli_runtimes {
                runtimes.instances_authoritative = true;
            }
        }
        settings.migrate_acp_registry();
        Ok(settings)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct GatewayGeneralSettings {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    keepawake: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    telemetry_enabled: Option<bool>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct GatewayVoiceInputSettingsOverride {
    #[serde(default)]
    enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    transcribe_while_recording: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    provider: Option<GatewayVoiceInputProviderConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    model: Option<String>,
}

impl GatewayVoiceInputSettingsOverride {
    fn is_default(&self) -> bool {
        self == &Self::default()
    }

    fn apply_to_voice_config(&self, mut config: GatewayVoiceConfig) -> GatewayVoiceConfig {
        config.enabled = self.enabled;
        if let Some(enabled) = self.transcribe_while_recording {
            config.transcribe_while_recording = enabled;
        }
        config.provider = self.provider;
        config.model.clone_from(&self.model);
        config
    }

    fn apply_protocol_update(
        &mut self,
        update: pioneer_protocol::GatewayVoiceInputSettingsUpdate,
    ) -> Result<GatewayVoiceInputChangeSet> {
        let previous = self.clone();
        let mut next = self.clone();
        let selection_changed = update.provider.is_some() || update.model.is_some();
        if let Some(enabled) = update.enabled {
            next.enabled = enabled;
        }
        if let Some(enabled) = update.transcribe_while_recording {
            next.transcribe_while_recording = Some(enabled);
        }
        if let Some(provider) = update.provider {
            next.provider = provider.map(voice_input_provider_from_protocol);
        }
        if let Some(model) = update.model {
            next.model = match model {
                Some(model) => Some(normalize_non_empty(
                    model.as_str(),
                    "voice input model must not be empty",
                )?),
                None => None,
            };
        }
        if (next.enabled || selection_changed || update.retry_install)
            && let Some(model) = next.model.as_deref()
        {
            if next.provider != Some(GatewayVoiceInputProviderConfig::Local) {
                bail!("local voice input models require the local provider");
            }
            if local_transcription_model_info(model).is_none() {
                bail!("unknown local transcription model `{model}`");
            }
        }
        if update.retry_install {
            if !next.enabled {
                bail!("voice input must be enabled to retry the selected model install");
            }
            if next.provider != Some(GatewayVoiceInputProviderConfig::Local) {
                bail!("a local voice input provider must be selected before retry");
            }
            next.model
                .as_deref()
                .context("a local voice input model must be selected before retry")?;
        }
        *self = next;

        Ok(GatewayVoiceInputChangeSet {
            changed: *self != previous,
            reconfigure: self.enabled != previous.enabled
                || self.provider != previous.provider
                || self.model != previous.model,
            retry_install: update.retry_install,
        })
    }
}

impl GatewayGeneralSettings {
    fn is_default(&self) -> bool {
        self == &Self::default()
    }

    fn effective(&self, config: &GatewayConfig) -> pioneer_protocol::GatewayGeneralSettings {
        pioneer_protocol::GatewayGeneralSettings {
            decision_model: Default::default(),
            compaction_model: legacy_model_selection(
                config.thread.summary_model_provider.as_deref(),
                config.thread.summary_model.as_deref(),
            ),
            keepawake: self.keepawake.unwrap_or(config.keepawake),
            telemetry_enabled: self.telemetry_enabled.unwrap_or(config.telemetry.enabled),
            model_catalog: Default::default(),
        }
    }

    fn apply_protocol_update(
        &mut self,
        update: pioneer_protocol::GatewayGeneralSettingsUpdate,
    ) -> GatewayGeneralSettingsChangeSet {
        let mut changes = GatewayGeneralSettingsChangeSet::default();
        if let Some(keepawake) = update.keepawake {
            self.keepawake = Some(keepawake);
            changes.keepawake = Some(keepawake);
        }
        if let Some(telemetry_enabled) = update.telemetry_enabled {
            self.telemetry_enabled = Some(telemetry_enabled);
            changes.telemetry_enabled = Some(telemetry_enabled);
        }
        changes
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct GatewaySecretsSettings {
    backend: GatewaySecretsBackend,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum GatewaySecretsBackend {
    Keystore,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GatewayMemorySettings {
    pub enabled: bool,
    pub tools_enabled: bool,
    pub proactive_writes_enabled: bool,
    pub background_extraction_enabled: bool,
    #[serde(default)]
    pub proactive_writes_model: GatewayMemoryModelSelectionConfig,
    pub debug_trace_enabled: bool,
    pub strict_diagnostics_enabled: bool,
}

impl Default for GatewayMemorySettings {
    fn default() -> Self {
        Self::from_gateway_memory_config(&GatewayMemoryConfig::default())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct GatewayMemorySettingsOverride {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tools_enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    proactive_writes_enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    background_extraction_enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    proactive_writes_model: Option<GatewayMemoryModelSelectionConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    debug_trace_enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    strict_diagnostics_enabled: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GatewayThreadEpisodicSettings {
    pub enabled: bool,
    pub indexing_enabled: bool,
    pub recall_enabled: bool,
    pub default_prompt_chars: u32,
    pub max_prompt_chars: u32,
    pub max_hit_chars: u32,
    pub default_max_candidates: u32,
    pub max_candidate_work: u32,
    pub min_relevancy: f32,
    pub min_results: u32,
    pub snippet_chars: u32,
    pub index_batch_limit: u32,
    pub retry_base_delay_secs: i64,
    pub retry_max_delay_secs: i64,
    pub max_attempts: i64,
    pub vector_search: GatewayThreadEpisodicVectorSearchConfig,
}

impl Default for GatewayThreadEpisodicSettings {
    fn default() -> Self {
        Self::from_gateway_thread_episodic_config(&GatewayThreadEpisodicConfig::default())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct GatewayThreadEpisodicSettingsOverride {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    indexing_enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    recall_enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    default_prompt_chars: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_prompt_chars: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_hit_chars: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    default_max_candidates: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_candidate_work: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    min_relevancy: Option<f32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    min_results: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    snippet_chars: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    index_batch_limit: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retry_base_delay_secs: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retry_max_delay_secs: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_attempts: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    vector_search: Option<GatewayThreadEpisodicVectorSearchConfig>,
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct GatewayWorkspaceSettingsOverride {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    decision_model: Option<pioneer_protocol::GatewayModelSelection>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    app_idle_timeout_secs: Option<std::num::NonZeroU32>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeSet::is_empty")]
    apps_with_auto_unload_disabled: std::collections::BTreeSet<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    compaction_model: Option<pioneer_protocol::GatewayModelSelection>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    cli_compaction_models: BTreeMap<String, pioneer_protocol::GatewayModelSelection>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    self_improvement: Option<GatewaySelfImprovementConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    thread_episodic: Option<GatewayWorkspaceThreadEpisodicSettingsOverride>,
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct GatewayWorkspaceThreadEpisodicSettingsOverride {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    vector_search: Option<GatewayThreadEpisodicVectorSearchConfig>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct GatewayCliRuntimeSettingsOverride {
    /// Only unmarked lists are eligible for the legacy Claude and OpenCode
    /// migrations. The ACP registry has its own version marker.
    #[serde(default)]
    instances_authoritative: bool,
    /// Once the registry is offered, a missing entry means the user removed it.
    #[serde(default)]
    acp_registry_version: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    instances: Vec<GatewayCliRuntimeInstanceSettingsOverride>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct GatewayCliRuntimeInstanceSettingsOverride {
    id: String,
    kind: GatewayCliAgentRuntimeKindConfig,
    display_name: String,
    #[serde(default)]
    nickname: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    enabled: Option<bool>,
    binary_path: String,
    home_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    shadow_home_path: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct GatewayRemoteAccessSettingsOverride {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    public_base_url: Option<pioneer_protocol::GatewayBaseUrl>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    server: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    service_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    transport: Option<GatewayRemoteAccessTransportConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    secret_ref: Option<String>,
}

impl GatewayRemoteAccessSettingsOverride {
    const DEFAULT_SECRET_REF: &'static str = "remote_access";

    fn is_default(&self) -> bool {
        self == &Self::default()
    }

    fn secret_ref(&self) -> &str {
        self.secret_ref
            .as_deref()
            .unwrap_or(Self::DEFAULT_SECRET_REF)
    }

    fn service_name(&self, config: &GatewayRemoteAccessConfig) -> String {
        self.service_name
            .clone()
            .unwrap_or_else(|| config.service_name.clone())
    }

    fn apply_protocol_update(
        &mut self,
        update: pioneer_protocol::GatewayRemoteAccessSettingsUpdate,
    ) -> Result<GatewayRemoteAccessChangeSet> {
        let mut changes = GatewayRemoteAccessChangeSet {
            changed: true,
            secret_ref: self.secret_ref().to_owned(),
            ..GatewayRemoteAccessChangeSet::default()
        };

        if let Some(enabled) = update.enabled {
            self.enabled = Some(enabled);
            changes.enabled = Some(enabled);
        }

        if let Some(server) = update.server {
            self.server = normalize_remote_access_optional_text(
                "remote access server",
                server.as_str(),
                512,
            )?;
            changes.server_changed = true;
        }

        if let Some(key) = update.key {
            let key =
                normalize_remote_access_required_text("remote access key", key.as_str(), 4096)?;
            self.secret_ref = Some(changes.secret_ref.clone());
            changes.key = Some(key);
            changes.clear_key = false;
        } else if update.clear_key.unwrap_or(false) {
            changes.clear_key = true;
        }

        if changes.key.is_some()
            || changes.clear_key
            || changes.server_changed
            || changes.enabled == Some(false)
        {
            self.public_base_url = None;
        }
        Ok(changes)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum GatewayRemoteAccessTransportConfig {
    #[default]
    Tcp,
    Tls,
    Noise,
    Websocket,
}

impl GatewayRemoteAccessTransportConfig {
    fn to_protocol(self) -> pioneer_protocol::GatewayRemoteAccessTransport {
        match self {
            Self::Tcp => pioneer_protocol::GatewayRemoteAccessTransport::Tcp,
            Self::Tls => pioneer_protocol::GatewayRemoteAccessTransport::Tls,
            Self::Noise => pioneer_protocol::GatewayRemoteAccessTransport::Noise,
            Self::Websocket => pioneer_protocol::GatewayRemoteAccessTransport::Websocket,
        }
    }
}

impl Default for GatewaySecretsSettings {
    fn default() -> Self {
        Self {
            backend: GatewaySecretsBackend::Keystore,
        }
    }
}

impl GatewaySettings {
    pub fn voice_input_update_would_reconfigure(
        &self,
        update: &pioneer_protocol::GatewayVoiceInputSettingsUpdate,
    ) -> Result<bool> {
        let mut candidate = self.voice_input.clone();
        let changes = candidate.apply_protocol_update(update.clone())?;
        Ok(changes.reconfigure || changes.retry_install)
    }

    pub fn effective_general_settings(
        &self,
        config: &GatewayConfig,
    ) -> pioneer_protocol::GatewayGeneralSettings {
        self.general.effective(config)
    }

    pub fn secrets_backend(&self) -> GatewaySecretsBackend {
        self.secrets.backend
    }

    pub fn has_memory_settings(&self) -> bool {
        self.memory.is_some()
    }

    pub fn effective_memory_settings(&self, config: &GatewayMemoryConfig) -> GatewayMemorySettings {
        let settings = GatewayMemorySettings::from_gateway_memory_config(config);
        if let Some(memory) = &self.memory {
            memory.apply_to_memory_settings(settings)
        } else {
            settings
        }
    }

    pub fn effective_self_improvement_settings_for_workspace(
        &self,
        workspace_id: Option<&str>,
    ) -> GatewaySelfImprovementConfig {
        self.workspace_self_improvement_override(workspace_id)
            .cloned()
            .unwrap_or_default()
    }

    pub fn workspace_self_improvement_configs(
        &self,
    ) -> BTreeMap<String, GatewaySelfImprovementConfig> {
        self.workspaces
            .iter()
            .filter_map(|(workspace_id, workspace)| {
                workspace
                    .self_improvement
                    .as_ref()
                    .map(|config| (workspace_id.clone(), config.clone()))
            })
            .collect()
    }

    pub fn effective_thread_episodic_settings(
        &self,
        config: &GatewayThreadEpisodicConfig,
    ) -> GatewayThreadEpisodicSettings {
        let settings = GatewayThreadEpisodicSettings::from_gateway_thread_episodic_config(config);
        if let Some(thread_episodic) = &self.thread_episodic {
            thread_episodic.apply_to_thread_episodic_settings(settings)
        } else {
            settings
        }
    }

    pub fn effective_thread_episodic_settings_for_workspace(
        &self,
        config: &GatewayThreadEpisodicConfig,
        workspace_id: Option<&str>,
    ) -> GatewayThreadEpisodicSettings {
        let mut settings = self.effective_thread_episodic_settings(config);
        if let Some(vector_search) = self.workspace_vector_search_override(workspace_id) {
            settings.vector_search = vector_search.clone();
        }
        settings
    }

    pub fn workspace_thread_episodic_vector_search_configs(
        &self,
    ) -> BTreeMap<String, GatewayThreadEpisodicVectorSearchConfig> {
        self.workspaces
            .iter()
            .filter_map(|(workspace_id, workspace)| {
                workspace
                    .thread_episodic
                    .as_ref()
                    .and_then(|thread_episodic| thread_episodic.vector_search.as_ref())
                    .map(|vector_search| (workspace_id.clone(), vector_search.clone()))
            })
            .collect()
    }

    pub fn effective_cli_runtime_settings(
        &self,
        config: &GatewayConfig,
    ) -> pioneer_protocol::GatewayCliRuntimeSettings {
        cli_runtime_settings_from_gateway_config(
            &self.apply_to_gateway_config(config.clone()),
            self.cli_runtimes.as_ref(),
        )
    }

    /// Compare normalized common settings by stable ID. List order and
    /// workspace compaction overrides do not change CLI probe configuration.
    pub(crate) fn changed_cli_runtime_ids(
        &self,
        previous: &Self,
        config: &GatewayConfig,
    ) -> std::collections::BTreeSet<String> {
        let by_id = |settings: &Self| {
            let effective = settings.apply_to_gateway_config(config.clone());
            let mut launch = effective
                .effective_cli_agent_runtime_instances()
                .into_iter()
                .map(|instance| (instance.id.clone(), instance))
                .collect::<BTreeMap<_, _>>();
            cli_runtime_settings_from_gateway_config(&effective, settings.cli_runtimes.as_ref())
                .instances
                .into_iter()
                .map(|instance| {
                    let id = instance.id.clone();
                    let effective = launch.remove(&id);
                    (id, (instance, effective))
                })
                .collect::<BTreeMap<_, _>>()
        };
        let before = by_id(previous);
        let after = by_id(self);
        before
            .keys()
            .chain(after.keys())
            .filter(|id| before.get(*id) != after.get(*id))
            .cloned()
            .collect()
    }

    /// Runtime discovery, never a caller-supplied remote access setting.
    pub(crate) fn set_remote_access_public_base_url(
        &mut self,
        public_base_url: Option<pioneer_protocol::GatewayBaseUrl>,
    ) -> bool {
        if self.remote_access.public_base_url == public_base_url {
            return false;
        }
        self.remote_access.public_base_url = public_base_url;
        true
    }

    pub fn remote_access_secret_ref(&self) -> Option<&str> {
        if self.remote_access.enabled.unwrap_or(false)
            || self.remote_access.server.is_some()
            || self.remote_access.secret_ref.is_some()
        {
            Some(
                self.remote_access
                    .secret_ref
                    .as_deref()
                    .unwrap_or(GatewayRemoteAccessSettingsOverride::DEFAULT_SECRET_REF),
            )
        } else {
            None
        }
    }

    pub fn effective_remote_access_settings(
        &self,
        config: &GatewayRemoteAccessConfig,
        has_key: bool,
        status: pioneer_protocol::GatewayRemoteAccessStatusSnapshot,
    ) -> pioneer_protocol::GatewayRemoteAccessSettings {
        pioneer_protocol::GatewayRemoteAccessSettings {
            enabled: self.remote_access.enabled.unwrap_or(false),
            server: Some(config.relay_addr.clone()),
            service_name: Some(self.remote_access.service_name(config)),
            transport: self
                .remote_access
                .transport
                .unwrap_or_default()
                .to_protocol(),
            has_key,
            status,
        }
    }

    pub fn effective_voice_input_config(&self, config: &GatewayVoiceConfig) -> GatewayVoiceConfig {
        self.voice_input.apply_to_voice_config(config.clone())
    }

    pub fn effective_voice_input_settings(
        &self,
        config: &GatewayVoiceConfig,
    ) -> pioneer_protocol::GatewayVoiceInputSettings {
        let effective = self.effective_voice_input_config(config);
        pioneer_protocol::GatewayVoiceInputSettings {
            enabled: effective.enabled,
            transcribe_while_recording: effective.transcribe_while_recording,
            provider: effective.provider.map(voice_input_provider_to_protocol),
            model: effective.model,
            runtime: pioneer_protocol::GatewayVoiceInputRuntimeSnapshot::default(),
        }
    }

    pub fn set_memory_settings(&mut self, memory: GatewayMemorySettings) {
        self.memory = Some(GatewayMemorySettingsOverride::from_memory_settings(memory));
    }

    fn set_self_improvement_settings(
        &mut self,
        workspace_id: &str,
        settings: pioneer_protocol::GatewaySelfImprovementSettings,
    ) -> Result<()> {
        let mut normalized = self_improvement_settings_from_protocol(settings)?;
        let workspace = self.workspaces.entry(workspace_id.to_owned()).or_default();
        if !normalized.enabled {
            let stored = workspace.self_improvement.as_ref();
            if normalized.default_model.is_none() {
                normalized.default_model = stored.and_then(|value| value.default_model.clone());
            }
            if normalized.reviewer_model.is_none() {
                normalized.reviewer_model = stored.and_then(|value| value.reviewer_model.clone());
            }
        }
        workspace.self_improvement = Some(normalized);
        Ok(())
    }

    pub fn set_thread_episodic_settings(&mut self, thread_episodic: GatewayThreadEpisodicSettings) {
        self.thread_episodic = Some(
            GatewayThreadEpisodicSettingsOverride::from_thread_episodic_settings(thread_episodic),
        );
    }

    #[cfg(test)]
    pub(crate) fn set_cli_runtime_settings_for_tests(
        &mut self,
        cli_runtimes: pioneer_protocol::GatewayCliRuntimeSettings,
    ) -> Result<()> {
        self.cli_runtimes = Some(GatewayCliRuntimeSettingsOverride::from_protocol(
            cli_runtimes,
        )?);
        Ok(())
    }

    pub fn snapshot(&self, config: &GatewayConfig) -> pioneer_protocol::GatewaySettingsSnapshot {
        self.snapshot_with_remote_access_status(
            config,
            false,
            pioneer_protocol::GatewayRemoteAccessStatusSnapshot::default(),
        )
    }

    pub fn snapshot_with_remote_access_status(
        &self,
        config: &GatewayConfig,
        has_remote_access_key: bool,
        remote_access_status: pioneer_protocol::GatewayRemoteAccessStatusSnapshot,
    ) -> pioneer_protocol::GatewaySettingsSnapshot {
        self.snapshot_with_remote_access_status_for_workspace(
            config,
            None,
            has_remote_access_key,
            remote_access_status,
        )
    }

    pub fn snapshot_with_remote_access_status_for_workspace(
        &self,
        config: &GatewayConfig,
        workspace_id: Option<&str>,
        has_remote_access_key: bool,
        remote_access_status: pioneer_protocol::GatewayRemoteAccessStatusSnapshot,
    ) -> pioneer_protocol::GatewaySettingsSnapshot {
        let general = self.effective_general_settings_for_workspace(config, workspace_id);
        pioneer_protocol::GatewaySettingsSnapshot {
            self_improvement_status: None,
            general,
            memory: self.effective_memory_settings(&config.memory).to_protocol(),
            self_improvement: self_improvement_settings_to_protocol(
                &self.effective_self_improvement_settings_for_workspace(workspace_id),
            ),
            thread_episodic: self
                .effective_thread_episodic_settings_for_workspace(
                    &config.thread_episodic,
                    workspace_id,
                )
                .to_protocol(),
            cli_runtimes: self.effective_cli_runtime_settings_for_workspace(config, workspace_id),
            remote_access: self.effective_remote_access_settings(
                &config.remote_access,
                has_remote_access_key,
                remote_access_status,
            ),
            voice_input: self.effective_voice_input_settings(&config.voice),
        }
    }

    pub fn apply_protocol_update(
        &mut self,
        update: pioneer_protocol::GatewaySettingsUpdate,
    ) -> Result<GatewaySettingsChangeSet> {
        self.apply_protocol_update_for_workspace(update, None)
    }

    pub fn apply_protocol_update_for_workspace(
        &mut self,
        update: pioneer_protocol::GatewaySettingsUpdate,
        workspace_id: Option<&str>,
    ) -> Result<GatewaySettingsChangeSet> {
        let mut changes = GatewaySettingsChangeSet::default();
        let normalized_workspace_id = normalize_workspace_settings_key(workspace_id);
        if let Some(mut general) = update.general {
            if let Some(selection) = general.decision_model.take() {
                let id = normalized_workspace_id
                    .as_deref()
                    .context("workspace required for Decision settings")?;
                let selected = selection.normalized().map_err(anyhow::Error::msg)?;
                self.workspaces.entry(id.into()).or_default().decision_model = match selected {
                    pioneer_protocol::GatewayModelSelection::Inherit => None,
                    model => Some(model),
                };
            }
            if let Some(selection) = general.compaction_model.take() {
                let workspace_id = normalized_workspace_id
                    .as_deref()
                    .context("workspace context is required to update compaction settings")?;
                let selection = selection
                    .normalized_for_compaction()
                    .map_err(anyhow::Error::msg)?;
                self.workspaces
                    .entry(workspace_id.into())
                    .or_default()
                    .compaction_model = Some(selection);
            }
            changes.general = self.general.apply_protocol_update(general);
        }
        if let Some(memory) = update.memory {
            let memory = GatewayMemorySettings::from_protocol(memory);
            self.set_memory_settings(memory);
            changes.memory = true;
        }
        if let Some(self_improvement) = update.self_improvement {
            let workspace_id = normalized_workspace_id
                .as_deref()
                .context("workspace context is required to update self-improvement settings")?;
            self.set_self_improvement_settings(workspace_id, self_improvement)?;
            changes.self_improvement = true;
            changes.self_improvement_workspace_id = Some(workspace_id.to_owned());
        }
        if let Some(thread_episodic) = update.thread_episodic {
            if thread_episodic.vector_search.is_some() && normalized_workspace_id.is_none() {
                bail!(
                    "workspace context is required to update thread episodic vector search settings"
                );
            }
            let previous_vector_identity = self
                .thread_episodic_vector_projection_identity_hash_for_workspace(
                    normalized_workspace_id.as_deref(),
                );
            self.apply_thread_episodic_settings_update(
                thread_episodic,
                normalized_workspace_id.as_deref(),
            );
            changes.thread_episodic = true;
            if normalized_workspace_id.is_some() {
                changes.thread_episodic_vector_projection_workspace_id =
                    normalized_workspace_id.clone();
            }
            changes.thread_episodic_vector_projection_changed = previous_vector_identity
                != self.thread_episodic_vector_projection_identity_hash_for_workspace(
                    normalized_workspace_id.as_deref(),
                );
        }
        if let Some(mut cli_runtimes) = update.cli_runtimes {
            let mut overrides = Vec::new();
            for instance in &mut cli_runtimes.instances {
                if let Some(selection) = instance.compaction_model.take() {
                    let selection = selection
                        .normalized_for_compaction()
                        .map_err(anyhow::Error::msg)?;
                    if let pioneer_protocol::GatewayModelSelection::Explicit {
                        transport,
                        instance: selected_instance,
                        ..
                    } = &selection
                    {
                        let expected = pioneer_protocol::ModelSelectionTransport::for_cli_runtime(
                            instance.kind,
                        );
                        anyhow::ensure!(
                            selected_instance == &instance.id && transport == &expected,
                            "CLI compaction override must select its own instance"
                        );
                    }
                    overrides.push((instance.id.clone(), selection));
                }
            }
            let mut cli_runtimes = GatewayCliRuntimeSettingsOverride::from_protocol(cli_runtimes)?;
            // A full-list save from a stale settings page can carry an automatic
            // row after another client has already made an explicit choice.
            if let Some(stored) = &self.cli_runtimes {
                // An older Gateway must not roll back a newer catalog marker.
                cli_runtimes.acp_registry_version = cli_runtimes
                    .acp_registry_version
                    .max(stored.acp_registry_version);
                for row in &mut cli_runtimes.instances {
                    if row.enabled.is_none() {
                        row.enabled = stored
                            .instances
                            .iter()
                            .find(|entry| entry.id == row.id && entry.kind == row.kind)
                            .and_then(|entry| entry.enabled);
                    }
                }
            }
            if !overrides.is_empty() {
                let workspace_id = normalized_workspace_id
                    .as_deref()
                    .context("workspace context is required to update CLI compaction models")?;
                let workspace = self.workspaces.entry(workspace_id.into()).or_default();
                for (id, selection) in overrides {
                    workspace.cli_compaction_models.insert(id, selection);
                }
            }
            self.cli_runtimes = Some(cli_runtimes);
            changes.cli_runtimes = true;
        }
        if let Some(remote_access) = update.remote_access {
            changes.remote_access = self.remote_access.apply_protocol_update(remote_access)?;
        }
        if let Some(voice_input) = update.voice_input {
            changes.voice_input = self.voice_input.apply_protocol_update(voice_input)?;
        }
        Ok(changes)
    }

    fn apply_thread_episodic_settings_update(
        &mut self,
        mut update: pioneer_protocol::GatewayThreadEpisodicSettingsUpdate,
        workspace_id: Option<&str>,
    ) {
        let vector_update = update.vector_search.take();
        if thread_episodic_settings_update_has_global_fields(&update) {
            self.thread_episodic
                .get_or_insert_with(GatewayThreadEpisodicSettingsOverride::default)
                .apply_protocol_update(update);
        }
        let Some(vector_update) = vector_update else {
            return;
        };

        match workspace_id {
            Some(workspace_id) => {
                let mut vector_search = self
                    .effective_thread_episodic_vector_search_config_for_workspace(Some(
                        workspace_id,
                    ));
                apply_vector_search_protocol_update(&mut vector_search, vector_update);
                self.workspaces
                    .entry(workspace_id.to_owned())
                    .or_default()
                    .thread_episodic
                    .get_or_insert_with(GatewayWorkspaceThreadEpisodicSettingsOverride::default)
                    .vector_search = Some(vector_search);
            }
            None => {
                let mut vector_search =
                    self.effective_thread_episodic_vector_search_config_for_workspace(None);
                apply_vector_search_protocol_update(&mut vector_search, vector_update);
                self.thread_episodic
                    .get_or_insert_with(GatewayThreadEpisodicSettingsOverride::default)
                    .vector_search = Some(vector_search);
            }
        }
    }

    fn thread_episodic_vector_projection_identity_hash_for_workspace(
        &self,
        workspace_id: Option<&str>,
    ) -> String {
        let vector_search =
            self.effective_thread_episodic_vector_search_config_for_workspace(workspace_id);
        thread_episodic_vector_projection_identity_hash(&vector_search)
    }

    fn effective_thread_episodic_vector_search_config_for_workspace(
        &self,
        workspace_id: Option<&str>,
    ) -> GatewayThreadEpisodicVectorSearchConfig {
        self.workspace_vector_search_override(workspace_id)
            .cloned()
            .or_else(|| {
                self.thread_episodic
                    .as_ref()
                    .and_then(|thread_episodic| thread_episodic.vector_search.clone())
            })
            .unwrap_or_default()
    }

    fn workspace_vector_search_override(
        &self,
        workspace_id: Option<&str>,
    ) -> Option<&GatewayThreadEpisodicVectorSearchConfig> {
        let workspace_id = workspace_id?.trim();
        if workspace_id.is_empty() {
            return None;
        }
        self.workspaces
            .get(workspace_id)
            .and_then(|workspace| workspace.thread_episodic.as_ref())
            .and_then(|thread_episodic| thread_episodic.vector_search.as_ref())
    }

    fn workspace_self_improvement_override(
        &self,
        workspace_id: Option<&str>,
    ) -> Option<&GatewaySelfImprovementConfig> {
        let workspace_id = workspace_id?.trim();
        if workspace_id.is_empty() {
            return None;
        }
        self.workspaces
            .get(workspace_id)
            .and_then(|workspace| workspace.self_improvement.as_ref())
    }

    pub fn effective_general_settings_for_workspace(
        &self,
        config: &GatewayConfig,
        workspace_id: Option<&str>,
    ) -> pioneer_protocol::GatewayGeneralSettings {
        let mut general = self.effective_general_settings(config);
        if let Some(workspace) = workspace_id.and_then(|id| self.workspaces.get(id)) {
            general.decision_model = workspace.decision_model.clone().unwrap_or_default();
            if let Some(selection) = &workspace.compaction_model {
                general.compaction_model = if selection.supports_compaction() {
                    selection.clone()
                } else {
                    pioneer_protocol::GatewayModelSelection::Inherit
                };
            }
        }
        general
    }

    pub fn effective_cli_runtime_settings_for_workspace(
        &self,
        config: &GatewayConfig,
        workspace_id: Option<&str>,
    ) -> pioneer_protocol::GatewayCliRuntimeSettings {
        let mut settings = self.effective_cli_runtime_settings(config);
        let overrides = workspace_id.and_then(|id| self.workspaces.get(id));
        for instance in &mut settings.instances {
            instance.compaction_model = Some(
                overrides
                    .and_then(|value| value.cli_compaction_models.get(&instance.id))
                    .filter(|selection| selection.supports_compaction())
                    .cloned()
                    .unwrap_or_default(),
            );
        }
        settings
    }

    pub(crate) fn app_idle_settings(
        &self,
        config: &GatewayConfig,
    ) -> crate::message::AppIdleSettings {
        crate::message::AppIdleSettings {
            default_timeout: config.app_idle_timeout_secs,
            workspace_timeouts: self
                .workspaces
                .iter()
                .filter_map(|(id, settings)| {
                    settings
                        .app_idle_timeout_secs
                        .map(|timeout| (id.clone(), timeout))
                })
                .collect(),
            opted_out: self
                .workspaces
                .iter()
                .filter(|(_, settings)| !settings.apps_with_auto_unload_disabled.is_empty())
                .map(|(id, settings)| (id.clone(), settings.apps_with_auto_unload_disabled.clone()))
                .collect(),
        }
    }

    pub(crate) fn set_app_auto_unload(&mut self, workspace: &str, app: &str, enabled: bool) {
        if enabled {
            if let Some(settings) = self.workspaces.get_mut(workspace) {
                settings.apps_with_auto_unload_disabled.remove(app);
                if *settings == GatewayWorkspaceSettingsOverride::default() {
                    self.workspaces.remove(workspace);
                }
            }
        } else {
            self.workspaces
                .entry(workspace.to_owned())
                .or_default()
                .apps_with_auto_unload_disabled
                .insert(app.to_owned());
        }
    }

    pub(crate) fn workspace_compaction_settings(
        &self,
    ) -> BTreeMap<String, WorkspaceCompactionSettings> {
        self.workspaces
            .iter()
            .map(|(id, value)| {
                (
                    id.clone(),
                    WorkspaceCompactionSettings {
                        compaction_model: value.compaction_model.clone(),
                        cli_overrides: value
                            .cli_compaction_models
                            .iter()
                            .filter_map(|(id, selection)| {
                                compaction_selection(selection).map(|value| (id.clone(), value))
                            })
                            .collect(),
                    },
                )
            })
            .collect()
    }

    pub fn apply_to_gateway_memory_config(
        &self,
        config: GatewayMemoryConfig,
    ) -> GatewayMemoryConfig {
        if let Some(memory) = &self.memory {
            memory.apply_to_gateway_memory_config(config)
        } else {
            config
        }
    }

    pub fn apply_to_gateway_thread_episodic_config(
        &self,
        config: GatewayThreadEpisodicConfig,
    ) -> GatewayThreadEpisodicConfig {
        if let Some(thread_episodic) = &self.thread_episodic {
            thread_episodic.apply_to_gateway_thread_episodic_config(config)
        } else {
            config
        }
    }

    pub fn apply_to_gateway_config(&self, mut config: GatewayConfig) -> GatewayConfig {
        let general = self.effective_general_settings(&config);
        config.keepawake = general.keepawake;
        config.telemetry.enabled = general.telemetry_enabled;
        config.memory = self.apply_to_gateway_memory_config(config.memory);
        config.thread_episodic =
            self.apply_to_gateway_thread_episodic_config(config.thread_episodic);
        config.voice = self.effective_voice_input_config(&config.voice);
        if let Some(cli_runtimes) = &self.cli_runtimes {
            // Settings expose only presentation, paths and enabled. Preserve
            // the native launch fields of matching configured instances so a
            // full-list save does not silently change their probe/session spec.
            if config.cli_agent_runtimes.is_empty() {
                config.cli_agent_runtime.enabled = true;
            }
            let inherited = config.effective_cli_agent_runtime_instances();
            config.cli_agent_runtime.enabled = false;
            config.cli_agent_runtimes =
                cli_runtimes.to_gateway_cli_agent_runtime_instances_config(&inherited);
        } else if config.cli_agent_runtimes.is_empty() && !config.cli_agent_runtime.enabled {
            config.cli_agent_runtime.enabled = true;
        }
        config
    }

    pub fn apply_to_app_config(&self, mut config: AppConfig) -> AppConfig {
        config.gateway = self.apply_to_gateway_config(config.gateway);
        config
    }

    fn migrate_acp_registry(&mut self) {
        use pioneer_protocol::{AcpAgent, GatewayCliRuntimeSettings};

        let Some(runtimes) = &mut self.cli_runtimes else {
            return;
        };
        // An explicit empty list disables all providers. Otherwise the saved
        // catalog version alone determines which agents are new.
        if runtimes.instances.is_empty()
            || runtimes.acp_registry_version >= AcpAgent::catalog_version()
        {
            return;
        }
        let additions = GatewayCliRuntimeSettings {
            instances: AcpAgent::added_since(runtimes.acp_registry_version)
                .map(AcpAgent::settings)
                .collect(),
        };
        let Ok(additions) = GatewayCliRuntimeSettingsOverride::from_protocol(additions) else {
            return;
        };
        for row in additions.instances {
            if !runtimes.instances.iter().any(|existing| {
                existing.id == row.id
                    || existing.nickname.eq_ignore_ascii_case(&row.nickname)
                    || existing
                        .display_name
                        .eq_ignore_ascii_case(&row.display_name)
                    || (existing.kind == row.kind
                        && AcpAgent::from_executable(&existing.binary_path)
                            .is_some_and(|agent| agent.id() == row.id))
            }) {
                runtimes.instances.push(row);
            }
        }
        runtimes.acp_registry_version = additions.acp_registry_version;
        self.migrated = true;
    }

    fn migrate_default_opencode_cli_runtime_instance(&mut self) -> bool {
        let legacy_count = 2;
        let Some(runtimes) = &mut self.cli_runtimes else {
            return false;
        };
        let Ok(defaults) = GatewayCliRuntimeSettingsOverride::default_supported() else {
            return false;
        };
        let Some(default_instance) = defaults.instances.get(legacy_count) else {
            return false;
        };
        if runtimes.instances.len() != legacy_count
            || !defaults
                .instances
                .iter()
                .take(legacy_count)
                .all(|expected| {
                    runtimes.instances.iter().any(|instance| {
                        instance.id == expected.id
                            && instance.kind == expected.kind
                            && (instance.enabled.is_none() || instance.enabled == expected.enabled)
                            && instance.binary_path == expected.binary_path
                            && instance.home_path == expected.home_path
                            && instance.shadow_home_path.is_none()
                            && (instance.nickname.is_empty()
                                || instance.nickname == expected.nickname)
                            && (instance.display_name == expected.display_name
                                || instance.display_name
                                    == format!("{} CLI", expected.display_name))
                    })
                })
        {
            return false;
        }
        let mut instance = default_instance.clone();
        instance.enabled = None;
        runtimes.instances.push(instance);
        self.migrated = true;
        true
    }

    fn migrate_default_claude_cli_runtime_instance(&mut self) -> bool {
        let Some(cli_runtimes) = &mut self.cli_runtimes else {
            return false;
        };
        if !cli_runtime_settings_look_like_legacy_default_codex_only(cli_runtimes) {
            return false;
        }

        cli_runtimes
            .instances
            .push(GatewayCliRuntimeInstanceSettingsOverride {
                id: "claude".to_owned(),
                kind: GatewayCliAgentRuntimeKindConfig::Claude,
                display_name: "Claude CLI".to_owned(),
                nickname: "claude".to_owned(),
                enabled: None,
                binary_path: "claude".to_owned(),
                home_path: "~/.claude".to_owned(),
                shadow_home_path: None,
            });
        self.migrated = true;
        true
    }
}

fn cli_runtime_settings_look_like_legacy_default_codex_only(
    cli_runtimes: &GatewayCliRuntimeSettingsOverride,
) -> bool {
    let [instance] = cli_runtimes.instances.as_slice() else {
        return false;
    };

    instance.id == "codex"
        && instance.kind == GatewayCliAgentRuntimeKindConfig::Codex
        && instance.enabled != Some(false)
        && instance.binary_path == "codex"
        && instance.home_path == "~/.codex"
        && instance.shadow_home_path.is_none()
        && (instance.display_name == "Codex" || instance.display_name == "Codex CLI")
}

impl GatewayMemorySettings {
    pub fn from_gateway_memory_config(config: &GatewayMemoryConfig) -> Self {
        Self {
            enabled: config.enabled,
            tools_enabled: config.tools_enabled,
            proactive_writes_enabled: config.proactive_writes_enabled,
            background_extraction_enabled: config.background_extraction_enabled,
            proactive_writes_model: config.proactive_writes_model.clone(),
            debug_trace_enabled: config.debug_trace_enabled,
            strict_diagnostics_enabled: config.strict_diagnostics_enabled,
        }
    }

    pub fn from_protocol(settings: pioneer_protocol::GatewayMemorySettings) -> Self {
        Self {
            enabled: settings.enabled,
            tools_enabled: settings.tools_enabled,
            proactive_writes_enabled: settings.proactive_writes_enabled,
            background_extraction_enabled: settings.background_extraction_enabled,
            proactive_writes_model: model_selection_from_protocol(settings.proactive_writes_model),
            debug_trace_enabled: settings.debug_trace_enabled,
            strict_diagnostics_enabled: settings.strict_diagnostics_enabled,
        }
    }

    pub fn to_protocol(&self) -> pioneer_protocol::GatewayMemorySettings {
        pioneer_protocol::GatewayMemorySettings {
            enabled: self.enabled,
            tools_enabled: self.tools_enabled,
            proactive_writes_enabled: self.proactive_writes_enabled,
            background_extraction_enabled: self.background_extraction_enabled,
            proactive_writes_model: model_selection_to_protocol(&self.proactive_writes_model),
            debug_trace_enabled: self.debug_trace_enabled,
            strict_diagnostics_enabled: self.strict_diagnostics_enabled,
        }
    }
}

impl GatewayThreadEpisodicSettings {
    pub fn from_gateway_thread_episodic_config(config: &GatewayThreadEpisodicConfig) -> Self {
        Self {
            enabled: config.enabled,
            indexing_enabled: config.indexing_enabled,
            recall_enabled: config.recall_enabled,
            default_prompt_chars: config.default_prompt_chars,
            max_prompt_chars: config.max_prompt_chars,
            max_hit_chars: config.max_hit_chars.min(u32::MAX as usize) as u32,
            default_max_candidates: config.default_max_candidates,
            max_candidate_work: config.max_candidate_work,
            min_relevancy: config.min_relevancy,
            min_results: config.min_results,
            snippet_chars: config.snippet_chars,
            index_batch_limit: config.index_batch_limit.min(u32::MAX as u64) as u32,
            retry_base_delay_secs: config.retry_base_delay_secs,
            retry_max_delay_secs: config.retry_max_delay_secs,
            max_attempts: config.max_attempts,
            vector_search: config.vector_search.clone(),
        }
    }

    pub fn from_protocol(settings: pioneer_protocol::GatewayThreadEpisodicSettings) -> Self {
        Self {
            enabled: settings.enabled,
            indexing_enabled: settings.indexing_enabled,
            recall_enabled: settings.recall_enabled,
            default_prompt_chars: settings.default_prompt_chars,
            max_prompt_chars: settings.max_prompt_chars,
            max_hit_chars: settings.max_hit_chars,
            default_max_candidates: settings.default_max_candidates,
            max_candidate_work: settings.max_candidate_work,
            min_relevancy: settings.min_relevancy,
            min_results: settings.min_results,
            snippet_chars: settings.snippet_chars,
            index_batch_limit: settings.index_batch_limit,
            retry_base_delay_secs: settings.retry_base_delay_secs,
            retry_max_delay_secs: settings.retry_max_delay_secs,
            max_attempts: settings.max_attempts,
            vector_search: vector_search_config_from_protocol(settings.vector_search),
        }
    }

    pub fn to_protocol(&self) -> pioneer_protocol::GatewayThreadEpisodicSettings {
        pioneer_protocol::GatewayThreadEpisodicSettings {
            enabled: self.enabled,
            indexing_enabled: self.indexing_enabled,
            recall_enabled: self.recall_enabled,
            default_prompt_chars: self.default_prompt_chars,
            max_prompt_chars: self.max_prompt_chars,
            max_hit_chars: self.max_hit_chars,
            default_max_candidates: self.default_max_candidates,
            max_candidate_work: self.max_candidate_work,
            min_relevancy: self.min_relevancy,
            min_results: self.min_results,
            snippet_chars: self.snippet_chars,
            index_batch_limit: self.index_batch_limit,
            retry_base_delay_secs: self.retry_base_delay_secs,
            retry_max_delay_secs: self.retry_max_delay_secs,
            max_attempts: self.max_attempts,
            vector_search: vector_search_config_to_protocol(&self.vector_search),
        }
    }
}

fn vector_search_config_to_protocol(
    config: &GatewayThreadEpisodicVectorSearchConfig,
) -> pioneer_protocol::GatewayThreadEpisodicVectorSearchSettings {
    let provider = config.provider.map(vector_provider_to_protocol);
    let local_model = if matches!(
        config.provider,
        Some(GatewayThreadEpisodicVectorProviderConfig::Local)
    ) {
        config.local_model.clone().or_else(|| config.model.clone())
    } else {
        config.local_model.clone()
    };
    let mut settings = pioneer_protocol::GatewayThreadEpisodicVectorSearchSettings {
        enabled: config.enabled,
        provider,
        model: config.model.clone(),
        local_model,
        embedding_dimension: resolved_vector_embedding_dimension(config),
        embedding_normalized: config.embedding_normalized,
        use_search_instructions: config.use_search_instructions,
        provider_key: pioneer_protocol::GatewayThreadEpisodicVectorProviderKeyStatus {
            required: config.enabled && config.provider.is_some_and(vector_provider_requires_key),
            present: false,
        },
        refill_status: if config.enabled {
            pioneer_protocol::GatewayThreadEpisodicVectorRefillStatus::Unknown
        } else {
            pioneer_protocol::GatewayThreadEpisodicVectorRefillStatus::Disabled
        },
        local_model_status: if config.enabled
            && matches!(
                config.provider,
                Some(GatewayThreadEpisodicVectorProviderConfig::Local)
            ) {
            pioneer_protocol::GatewayThreadEpisodicVectorLocalModelStatus::Unknown
        } else {
            pioneer_protocol::GatewayThreadEpisodicVectorLocalModelStatus::NotSelected
        },
        downloaded_bytes: None,
        total_bytes: None,
    };
    apply_thread_episodic_vector_search_status(&mut settings);
    settings
}

fn vector_search_config_from_protocol(
    settings: pioneer_protocol::GatewayThreadEpisodicVectorSearchSettings,
) -> GatewayThreadEpisodicVectorSearchConfig {
    GatewayThreadEpisodicVectorSearchConfig {
        enabled: settings.enabled,
        provider: settings.provider.map(vector_provider_from_protocol),
        model: settings.model,
        local_model: settings.local_model,
        embedding_normalized: settings.embedding_normalized,
        use_search_instructions: settings.use_search_instructions,
    }
}

pub fn thread_episodic_vector_projection_identity_hash(
    config: &GatewayThreadEpisodicVectorSearchConfig,
) -> String {
    let provider = if config.enabled {
        config
            .provider
            .map(vector_provider_identity_name)
            .unwrap_or("missing")
    } else {
        "disabled"
    };
    let model = if !config.enabled {
        ""
    } else if matches!(
        config.provider,
        Some(GatewayThreadEpisodicVectorProviderConfig::Local)
    ) {
        selected_local_vector_model(config).unwrap_or("")
    } else {
        config.model.as_deref().map(str::trim).unwrap_or("")
    };
    thread_episodic_vector_projection_identity_hash_for_parts(
        config.enabled,
        provider,
        model,
        resolved_vector_embedding_dimension(config),
        config.enabled && config.embedding_normalized,
    )
}

pub(crate) fn thread_episodic_vector_projection_identity_hash_for_parts(
    enabled: bool,
    provider: &str,
    model: &str,
    dimension: Option<u32>,
    normalized: bool,
) -> String {
    let dimension = if enabled {
        dimension
            .map(|dimension| dimension.to_string())
            .unwrap_or_else(|| "unknown".to_owned())
    } else {
        "none".to_owned()
    };
    let normalized = if enabled && normalized {
        "true"
    } else {
        "false"
    };
    let mut identity = format!(
        "thread_episodic_vector_projection_v1\nenabled={}\nprovider={provider}\nmodel={model}\ndimension={dimension}\nnormalized={normalized}\n",
        enabled
    );
    if enabled
        && provider == "local"
        && let Some(version) = pioneer_provider::providers::local_embedding_model_info(model)
            .and_then(|info| info.preparation_version())
    {
        identity.push_str(&format!("preparation={version}\n"));
    }
    let digest = Sha256::digest(identity.as_bytes());
    hex_lower(digest.as_slice())
}

pub fn apply_thread_episodic_vector_search_status(
    vector_search: &mut pioneer_protocol::GatewayThreadEpisodicVectorSearchSettings,
) {
    let config = vector_search_config_from_protocol(vector_search.clone());
    vector_search.provider_key.required =
        vector_search.enabled && config.provider.is_some_and(vector_provider_requires_key);
    if !vector_search.provider_key.required {
        vector_search.provider_key.present = false;
    }

    if !vector_search.enabled {
        vector_search.refill_status =
            pioneer_protocol::GatewayThreadEpisodicVectorRefillStatus::Disabled;
        vector_search.local_model_status =
            pioneer_protocol::GatewayThreadEpisodicVectorLocalModelStatus::NotSelected;
        return;
    }

    let dimension = resolved_vector_embedding_dimension(&config);
    vector_search.embedding_dimension = dimension;

    if dimension.is_none() && !vector_provider_allows_runtime_dimension_probe(&config) {
        vector_search.refill_status =
            pioneer_protocol::GatewayThreadEpisodicVectorRefillStatus::Required;
        if matches!(
            config.provider,
            Some(GatewayThreadEpisodicVectorProviderConfig::Local)
        ) {
            vector_search.local_model_status =
                pioneer_protocol::GatewayThreadEpisodicVectorLocalModelStatus::Missing;
        }
        return;
    }

    if config.provider.is_some_and(vector_provider_requires_key)
        && !vector_search.provider_key.present
    {
        vector_search.refill_status =
            pioneer_protocol::GatewayThreadEpisodicVectorRefillStatus::Required;
        vector_search.local_model_status =
            pioneer_protocol::GatewayThreadEpisodicVectorLocalModelStatus::NotSelected;
        return;
    }

    if matches!(
        config.provider,
        Some(GatewayThreadEpisodicVectorProviderConfig::Local)
    ) {
        vector_search.local_model_status =
            pioneer_protocol::GatewayThreadEpisodicVectorLocalModelStatus::Missing;
        vector_search.refill_status =
            pioneer_protocol::GatewayThreadEpisodicVectorRefillStatus::Required;
        return;
    }

    vector_search.local_model_status =
        pioneer_protocol::GatewayThreadEpisodicVectorLocalModelStatus::NotSelected;
    vector_search.refill_status =
        pioneer_protocol::GatewayThreadEpisodicVectorRefillStatus::Required;
}

pub fn mark_thread_episodic_vector_refill_running_if_ready(
    vector_search: &mut pioneer_protocol::GatewayThreadEpisodicVectorSearchSettings,
) {
    if !vector_search.enabled
        || vector_search.refill_status
            != pioneer_protocol::GatewayThreadEpisodicVectorRefillStatus::Required
    {
        return;
    }
    if !thread_episodic_vector_refill_is_startable(vector_search) {
        return;
    }

    vector_search.refill_status =
        pioneer_protocol::GatewayThreadEpisodicVectorRefillStatus::Running;
    if vector_search.provider == Some(pioneer_protocol::GatewayThreadEpisodicVectorProvider::Local)
        && vector_search.local_model_status
            != pioneer_protocol::GatewayThreadEpisodicVectorLocalModelStatus::Installed
    {
        vector_search.local_model_status =
            pioneer_protocol::GatewayThreadEpisodicVectorLocalModelStatus::Downloading;
        vector_search.downloaded_bytes.get_or_insert(0);
        vector_search.total_bytes = None;
    }
}

pub fn thread_episodic_vector_refill_is_startable(
    vector_search: &pioneer_protocol::GatewayThreadEpisodicVectorSearchSettings,
) -> bool {
    if !vector_search.enabled {
        return true;
    }
    if vector_search.provider_key.required && !vector_search.provider_key.present {
        return false;
    }

    match vector_search.provider {
        Some(pioneer_protocol::GatewayThreadEpisodicVectorProvider::OpenAi)
        | Some(pioneer_protocol::GatewayThreadEpisodicVectorProvider::OpenRouter)
        | Some(pioneer_protocol::GatewayThreadEpisodicVectorProvider::VercelAiGateway) => {
            if vector_search
                .model
                .as_deref()
                .map(str::trim)
                .filter(|model| !model.is_empty())
                .is_none()
            {
                return false;
            }
        }
        Some(pioneer_protocol::GatewayThreadEpisodicVectorProvider::Local) => {
            if vector_search
                .model
                .as_deref()
                .or(vector_search.local_model.as_deref())
                .map(str::trim)
                .filter(|model| !model.is_empty())
                .is_none()
            {
                return false;
            }
        }
        None => return false,
    }

    true
}

fn apply_vector_search_protocol_update(
    config: &mut GatewayThreadEpisodicVectorSearchConfig,
    update: pioneer_protocol::GatewayThreadEpisodicVectorSearchSettingsUpdate,
) {
    if let Some(enabled) = update.enabled {
        config.enabled = enabled;
    }
    if let Some(provider) = update.provider {
        config.provider = provider.map(vector_provider_from_protocol);
    }
    if let Some(model) = update.model {
        config.model = model;
    }
    if let Some(local_model) = update.local_model {
        config.local_model = local_model;
    }
    if let Some(embedding_normalized) = update.embedding_normalized {
        config.embedding_normalized = embedding_normalized;
    }
    if let Some(use_search_instructions) = update.use_search_instructions {
        config.use_search_instructions = use_search_instructions;
    }
}

fn normalize_workspace_settings_key(workspace_id: Option<&str>) -> Option<String> {
    workspace_id
        .map(str::trim)
        .filter(|workspace_id| !workspace_id.is_empty())
        .map(ToOwned::to_owned)
}

fn thread_episodic_settings_update_has_global_fields(
    update: &pioneer_protocol::GatewayThreadEpisodicSettingsUpdate,
) -> bool {
    update.enabled.is_some()
        || update.indexing_enabled.is_some()
        || update.recall_enabled.is_some()
        || update.default_prompt_chars.is_some()
        || update.max_prompt_chars.is_some()
        || update.max_hit_chars.is_some()
        || update.default_max_candidates.is_some()
        || update.max_candidate_work.is_some()
        || update.min_relevancy.is_some()
        || update.min_results.is_some()
        || update.snippet_chars.is_some()
        || update.index_batch_limit.is_some()
        || update.retry_base_delay_secs.is_some()
        || update.retry_max_delay_secs.is_some()
        || update.max_attempts.is_some()
}

fn vector_provider_to_protocol(
    provider: GatewayThreadEpisodicVectorProviderConfig,
) -> pioneer_protocol::GatewayThreadEpisodicVectorProvider {
    match provider {
        GatewayThreadEpisodicVectorProviderConfig::OpenAi => {
            pioneer_protocol::GatewayThreadEpisodicVectorProvider::OpenAi
        }
        GatewayThreadEpisodicVectorProviderConfig::OpenRouter => {
            pioneer_protocol::GatewayThreadEpisodicVectorProvider::OpenRouter
        }
        GatewayThreadEpisodicVectorProviderConfig::VercelAiGateway => {
            pioneer_protocol::GatewayThreadEpisodicVectorProvider::VercelAiGateway
        }
        GatewayThreadEpisodicVectorProviderConfig::Local => {
            pioneer_protocol::GatewayThreadEpisodicVectorProvider::Local
        }
    }
}

fn vector_provider_from_protocol(
    provider: pioneer_protocol::GatewayThreadEpisodicVectorProvider,
) -> GatewayThreadEpisodicVectorProviderConfig {
    match provider {
        pioneer_protocol::GatewayThreadEpisodicVectorProvider::OpenAi => {
            GatewayThreadEpisodicVectorProviderConfig::OpenAi
        }
        pioneer_protocol::GatewayThreadEpisodicVectorProvider::OpenRouter => {
            GatewayThreadEpisodicVectorProviderConfig::OpenRouter
        }
        pioneer_protocol::GatewayThreadEpisodicVectorProvider::VercelAiGateway => {
            GatewayThreadEpisodicVectorProviderConfig::VercelAiGateway
        }
        pioneer_protocol::GatewayThreadEpisodicVectorProvider::Local => {
            GatewayThreadEpisodicVectorProviderConfig::Local
        }
    }
}

fn vector_provider_requires_key(provider: GatewayThreadEpisodicVectorProviderConfig) -> bool {
    matches!(
        provider,
        GatewayThreadEpisodicVectorProviderConfig::OpenAi
            | GatewayThreadEpisodicVectorProviderConfig::OpenRouter
            | GatewayThreadEpisodicVectorProviderConfig::VercelAiGateway
    )
}

pub(crate) fn vector_provider_identity_name(
    provider: GatewayThreadEpisodicVectorProviderConfig,
) -> &'static str {
    match provider {
        GatewayThreadEpisodicVectorProviderConfig::OpenAi => "openai",
        GatewayThreadEpisodicVectorProviderConfig::OpenRouter => "openrouter",
        GatewayThreadEpisodicVectorProviderConfig::VercelAiGateway => "vercel-ai-gateway",
        GatewayThreadEpisodicVectorProviderConfig::Local => "local",
    }
}

pub(crate) fn resolved_vector_embedding_dimension(
    config: &GatewayThreadEpisodicVectorSearchConfig,
) -> Option<u32> {
    match config.provider {
        Some(GatewayThreadEpisodicVectorProviderConfig::OpenAi) => {
            match config.model.as_deref().unwrap_or("").trim() {
                "text-embedding-3-small" | "text-embedding-ada-002" => Some(1536),
                "text-embedding-3-large" => Some(3072),
                _ => None,
            }
        }
        Some(GatewayThreadEpisodicVectorProviderConfig::OpenRouter) => {
            match config.model.as_deref().unwrap_or("").trim() {
                "openai/text-embedding-3-small" => Some(1536),
                "openai/text-embedding-3-large" => Some(3072),
                _ => None,
            }
        }
        Some(GatewayThreadEpisodicVectorProviderConfig::Local) => {
            match selected_local_vector_model(config).unwrap_or("") {
                "bge-small-en-v1.5" => Some(384),
                "bge-base-en-v1.5" | "nomic-embed-text-v1.5" => Some(768),
                "gte-large" => Some(1024),
                _ => None,
            }
        }
        Some(GatewayThreadEpisodicVectorProviderConfig::VercelAiGateway) => None,
        None => None,
    }
}

fn vector_provider_allows_runtime_dimension_probe(
    config: &GatewayThreadEpisodicVectorSearchConfig,
) -> bool {
    matches!(
        config.provider,
        Some(
            GatewayThreadEpisodicVectorProviderConfig::OpenRouter
                | GatewayThreadEpisodicVectorProviderConfig::VercelAiGateway
        )
    ) && config
        .model
        .as_deref()
        .map(str::trim)
        .is_some_and(|model| !model.is_empty())
}

const fn voice_input_provider_to_protocol(
    provider: GatewayVoiceInputProviderConfig,
) -> pioneer_protocol::GatewayVoiceInputProvider {
    match provider {
        GatewayVoiceInputProviderConfig::Local => {
            pioneer_protocol::GatewayVoiceInputProvider::Local
        }
    }
}

const fn voice_input_provider_from_protocol(
    provider: pioneer_protocol::GatewayVoiceInputProvider,
) -> GatewayVoiceInputProviderConfig {
    match provider {
        pioneer_protocol::GatewayVoiceInputProvider::Local => {
            GatewayVoiceInputProviderConfig::Local
        }
    }
}

fn selected_local_vector_model(config: &GatewayThreadEpisodicVectorSearchConfig) -> Option<&str> {
    config
        .model
        .as_deref()
        .or(config.local_model.as_deref())
        .map(str::trim)
        .filter(|model| !model.is_empty())
}

fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
    }
    output
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GatewaySettingsChangeSet {
    pub general: GatewayGeneralSettingsChangeSet,
    pub memory: bool,
    pub self_improvement: bool,
    pub self_improvement_workspace_id: Option<String>,
    pub thread_episodic: bool,
    pub thread_episodic_vector_projection_changed: bool,
    pub thread_episodic_vector_projection_workspace_id: Option<String>,
    pub cli_runtimes: bool,
    pub remote_access: GatewayRemoteAccessChangeSet,
    pub voice_input: GatewayVoiceInputChangeSet,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GatewayVoiceInputChangeSet {
    pub changed: bool,
    /// Only engine selection/enabled changes; mode is captured by new sessions.
    pub reconfigure: bool,
    pub retry_install: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GatewayGeneralSettingsChangeSet {
    pub keepawake: Option<bool>,
    pub telemetry_enabled: Option<bool>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GatewayRemoteAccessChangeSet {
    pub changed: bool,
    pub enabled: Option<bool>,
    pub server_changed: bool,
    pub secret_ref: String,
    pub key: Option<String>,
    pub clear_key: bool,
}

impl GatewayMemorySettingsOverride {
    fn from_memory_settings(settings: GatewayMemorySettings) -> Self {
        Self {
            enabled: Some(settings.enabled),
            tools_enabled: Some(settings.tools_enabled),
            proactive_writes_enabled: Some(settings.proactive_writes_enabled),
            background_extraction_enabled: Some(settings.background_extraction_enabled),
            proactive_writes_model: Some(settings.proactive_writes_model),
            debug_trace_enabled: Some(settings.debug_trace_enabled),
            strict_diagnostics_enabled: Some(settings.strict_diagnostics_enabled),
        }
    }

    fn apply_to_memory_settings(
        &self,
        mut settings: GatewayMemorySettings,
    ) -> GatewayMemorySettings {
        if let Some(enabled) = self.enabled {
            settings.enabled = enabled;
        }
        if let Some(tools_enabled) = self.tools_enabled {
            settings.tools_enabled = tools_enabled;
        }
        if let Some(proactive_writes_enabled) = self.proactive_writes_enabled {
            settings.proactive_writes_enabled = proactive_writes_enabled;
        }
        if let Some(background_extraction_enabled) = self.background_extraction_enabled {
            settings.background_extraction_enabled = background_extraction_enabled;
        }
        if let Some(proactive_writes_model) = &self.proactive_writes_model {
            settings.proactive_writes_model = proactive_writes_model.clone();
        }
        if let Some(debug_trace_enabled) = self.debug_trace_enabled {
            settings.debug_trace_enabled = debug_trace_enabled;
        }
        if let Some(strict_diagnostics_enabled) = self.strict_diagnostics_enabled {
            settings.strict_diagnostics_enabled = strict_diagnostics_enabled;
        }
        settings
    }

    fn apply_to_gateway_memory_config(
        &self,
        mut config: GatewayMemoryConfig,
    ) -> GatewayMemoryConfig {
        if let Some(enabled) = self.enabled {
            config.enabled = enabled;
        }
        if let Some(tools_enabled) = self.tools_enabled {
            config.tools_enabled = tools_enabled;
        }
        if let Some(proactive_writes_enabled) = self.proactive_writes_enabled {
            config.proactive_writes_enabled = proactive_writes_enabled;
        }
        if let Some(background_extraction_enabled) = self.background_extraction_enabled {
            config.background_extraction_enabled = background_extraction_enabled;
        }
        if let Some(proactive_writes_model) = &self.proactive_writes_model {
            config.proactive_writes_model = proactive_writes_model.clone();
        }
        if let Some(debug_trace_enabled) = self.debug_trace_enabled {
            config.debug_trace_enabled = debug_trace_enabled;
        }
        if let Some(strict_diagnostics_enabled) = self.strict_diagnostics_enabled {
            config.strict_diagnostics_enabled = strict_diagnostics_enabled;
        }
        config
    }
}

impl GatewayThreadEpisodicSettingsOverride {
    fn from_thread_episodic_settings(settings: GatewayThreadEpisodicSettings) -> Self {
        Self {
            enabled: Some(settings.enabled),
            indexing_enabled: Some(settings.indexing_enabled),
            recall_enabled: Some(settings.recall_enabled),
            default_prompt_chars: Some(settings.default_prompt_chars),
            max_prompt_chars: Some(settings.max_prompt_chars),
            max_hit_chars: Some(settings.max_hit_chars),
            default_max_candidates: Some(settings.default_max_candidates),
            max_candidate_work: Some(settings.max_candidate_work),
            min_relevancy: Some(settings.min_relevancy),
            min_results: Some(settings.min_results),
            snippet_chars: Some(settings.snippet_chars),
            index_batch_limit: Some(settings.index_batch_limit),
            retry_base_delay_secs: Some(settings.retry_base_delay_secs),
            retry_max_delay_secs: Some(settings.retry_max_delay_secs),
            max_attempts: Some(settings.max_attempts),
            vector_search: Some(settings.vector_search),
        }
    }

    fn apply_to_thread_episodic_settings(
        &self,
        mut settings: GatewayThreadEpisodicSettings,
    ) -> GatewayThreadEpisodicSettings {
        if let Some(enabled) = self.enabled {
            settings.enabled = enabled;
        }
        if let Some(indexing_enabled) = self.indexing_enabled {
            settings.indexing_enabled = indexing_enabled;
        }
        if let Some(recall_enabled) = self.recall_enabled {
            settings.recall_enabled = recall_enabled;
        }
        if let Some(default_prompt_chars) = self.default_prompt_chars {
            settings.default_prompt_chars = default_prompt_chars;
        }
        if let Some(max_prompt_chars) = self.max_prompt_chars {
            settings.max_prompt_chars = max_prompt_chars;
        }
        if let Some(max_hit_chars) = self.max_hit_chars {
            settings.max_hit_chars = max_hit_chars;
        }
        if let Some(default_max_candidates) = self.default_max_candidates {
            settings.default_max_candidates = default_max_candidates;
        }
        if let Some(max_candidate_work) = self.max_candidate_work {
            settings.max_candidate_work = max_candidate_work;
        }
        if let Some(min_relevancy) = self.min_relevancy {
            settings.min_relevancy = min_relevancy;
        }
        if let Some(min_results) = self.min_results {
            settings.min_results = min_results;
        }
        if let Some(snippet_chars) = self.snippet_chars {
            settings.snippet_chars = snippet_chars;
        }
        if let Some(index_batch_limit) = self.index_batch_limit {
            settings.index_batch_limit = index_batch_limit;
        }
        if let Some(retry_base_delay_secs) = self.retry_base_delay_secs {
            settings.retry_base_delay_secs = retry_base_delay_secs;
        }
        if let Some(retry_max_delay_secs) = self.retry_max_delay_secs {
            settings.retry_max_delay_secs = retry_max_delay_secs;
        }
        if let Some(max_attempts) = self.max_attempts {
            settings.max_attempts = max_attempts;
        }
        if let Some(vector_search) = &self.vector_search {
            settings.vector_search = vector_search.clone();
        }
        settings
    }

    fn apply_protocol_update(
        &mut self,
        update: pioneer_protocol::GatewayThreadEpisodicSettingsUpdate,
    ) {
        if let Some(enabled) = update.enabled {
            self.enabled = Some(enabled);
        }
        if let Some(indexing_enabled) = update.indexing_enabled {
            self.indexing_enabled = Some(indexing_enabled);
        }
        if let Some(recall_enabled) = update.recall_enabled {
            self.recall_enabled = Some(recall_enabled);
        }
        if let Some(default_prompt_chars) = update.default_prompt_chars {
            self.default_prompt_chars = Some(default_prompt_chars);
        }
        if let Some(max_prompt_chars) = update.max_prompt_chars {
            self.max_prompt_chars = Some(max_prompt_chars);
        }
        if let Some(max_hit_chars) = update.max_hit_chars {
            self.max_hit_chars = Some(max_hit_chars);
        }
        if let Some(default_max_candidates) = update.default_max_candidates {
            self.default_max_candidates = Some(default_max_candidates);
        }
        if let Some(max_candidate_work) = update.max_candidate_work {
            self.max_candidate_work = Some(max_candidate_work);
        }
        if let Some(min_relevancy) = update.min_relevancy {
            self.min_relevancy = Some(min_relevancy);
        }
        if let Some(min_results) = update.min_results {
            self.min_results = Some(min_results);
        }
        if let Some(snippet_chars) = update.snippet_chars {
            self.snippet_chars = Some(snippet_chars);
        }
        if let Some(index_batch_limit) = update.index_batch_limit {
            self.index_batch_limit = Some(index_batch_limit);
        }
        if let Some(retry_base_delay_secs) = update.retry_base_delay_secs {
            self.retry_base_delay_secs = Some(retry_base_delay_secs);
        }
        if let Some(retry_max_delay_secs) = update.retry_max_delay_secs {
            self.retry_max_delay_secs = Some(retry_max_delay_secs);
        }
        if let Some(max_attempts) = update.max_attempts {
            self.max_attempts = Some(max_attempts);
        }
        if let Some(vector_update) = update.vector_search {
            let mut vector_search = self.vector_search.clone().unwrap_or_default();
            apply_vector_search_protocol_update(&mut vector_search, vector_update);
            self.vector_search = Some(vector_search);
        }
    }

    fn apply_to_gateway_thread_episodic_config(
        &self,
        mut config: GatewayThreadEpisodicConfig,
    ) -> GatewayThreadEpisodicConfig {
        let settings = self.apply_to_thread_episodic_settings(
            GatewayThreadEpisodicSettings::from_gateway_thread_episodic_config(&config),
        );
        config.enabled = settings.enabled;
        config.indexing_enabled = settings.indexing_enabled;
        config.recall_enabled = settings.recall_enabled;
        config.default_prompt_chars = settings.default_prompt_chars;
        config.max_prompt_chars = settings.max_prompt_chars;
        config.max_hit_chars = settings.max_hit_chars as usize;
        config.default_max_candidates = settings.default_max_candidates;
        config.max_candidate_work = settings.max_candidate_work;
        config.min_relevancy = settings.min_relevancy;
        config.min_results = settings.min_results;
        config.snippet_chars = settings.snippet_chars;
        config.index_batch_limit = settings.index_batch_limit as u64;
        config.retry_base_delay_secs = settings.retry_base_delay_secs;
        config.retry_max_delay_secs = settings.retry_max_delay_secs;
        config.max_attempts = settings.max_attempts;
        config.vector_search = settings.vector_search;
        config
    }
}

impl GatewayCliRuntimeSettingsOverride {
    fn default_supported() -> Result<Self> {
        Self::from_protocol(pioneer_protocol::GatewayCliRuntimeSettings::default())
    }

    fn from_protocol(settings: pioneer_protocol::GatewayCliRuntimeSettings) -> Result<Self> {
        let mut normalized_instances = Vec::with_capacity(settings.instances.len());
        let mut ids = HashSet::new();
        let mut display_names = HashSet::new();
        let mut nicknames = HashSet::new();

        for instance in settings.instances {
            let id = normalize_cli_runtime_instance_id(instance.id.as_str())?;
            if !ids.insert(id.clone()) {
                bail!("duplicate CLI runtime instance id `{id}`");
            }

            let display_name =
                normalize_cli_runtime_display_name(instance.display_name.as_str(), id.as_str())?;
            let display_name_key = display_name.to_ascii_lowercase();
            if !display_names.insert(display_name_key) {
                bail!("duplicate CLI runtime display name `{display_name}`");
            }

            let nickname = normalize_cli_runtime_nickname(instance.nickname.as_str(), id.as_str())?;
            if !nicknames.insert(nickname.clone()) {
                bail!("duplicate CLI runtime nickname `{nickname}`");
            }

            let binary_path =
                normalize_cli_runtime_required_path("binary_path", instance.binary_path.as_str())?;
            let home_path =
                normalize_cli_runtime_required_path("home_path", instance.home_path.as_str())?;
            let shadow_home_path = normalize_cli_runtime_optional_path(
                "shadow_home_path",
                instance.shadow_home_path.as_deref(),
            )?;
            if shadow_home_path.as_deref() == Some(home_path.as_str()) {
                bail!("shadow_home_path must differ from home_path for CLI runtime `{id}`");
            }

            normalized_instances.push(GatewayCliRuntimeInstanceSettingsOverride {
                id,
                kind: cli_runtime_kind_from_protocol(instance.kind)?,
                display_name,
                nickname,
                enabled: (!instance.enabled_automatically).then_some(instance.enabled),
                binary_path,
                home_path,
                shadow_home_path,
            });
        }

        Ok(Self {
            instances_authoritative: true,
            acp_registry_version: pioneer_protocol::AcpAgent::catalog_version(),
            instances: normalized_instances,
        })
    }

    fn to_gateway_cli_agent_runtime_instances_config(
        &self,
        inherited: &[pioneer_config::EffectiveGatewayCliAgentRuntimeInstanceConfig],
    ) -> GatewayCliAgentRuntimeInstancesConfig {
        let inherited = inherited
            .iter()
            .map(|instance| (instance.id.as_str(), instance))
            .collect::<BTreeMap<_, _>>();
        let instances = self
            .instances
            .iter()
            .map(|instance| {
                let base = inherited
                    .get(instance.id.as_str())
                    .filter(|base| base.kind == instance.kind);
                (
                    instance.id.clone(),
                    GatewayCliAgentRuntimeInstanceConfig {
                        id: instance.id.clone(),
                        kind: instance.kind,
                        display_name: Some(instance.display_name.clone()),
                        enabled: instance.enabled,
                        binary_path: Some(instance.binary_path.clone()),
                        home_path: Some(instance.home_path.clone()),
                        shadow_home_path: instance.shadow_home_path.clone(),
                        custom_models: base
                            .map(|base| base.custom_models.clone())
                            .unwrap_or_default(),
                        app_server_args: base
                            .map(|base| base.app_server_args.clone())
                            .unwrap_or_default(),
                        startup_probe_timeout_ms: base.map(|base| base.startup_probe_timeout_ms),
                        request_timeout_ms: base.map(|base| base.request_timeout_ms),
                        idle_session_ttl_secs: base.map(|base| base.idle_session_ttl_secs),
                        event_channel_capacity: base.map(|base| base.event_channel_capacity),
                        stderr_ring_lines: base.map(|base| base.stderr_ring_lines),
                        debug_native_events: base.map(|base| base.debug_native_events),
                    },
                )
            })
            .collect::<BTreeMap<_, _>>();
        GatewayCliAgentRuntimeInstancesConfig { instances }
    }
}

fn cli_runtime_settings_from_gateway_config(
    config: &GatewayConfig,
    overrides: Option<&GatewayCliRuntimeSettingsOverride>,
) -> pioneer_protocol::GatewayCliRuntimeSettings {
    pioneer_protocol::GatewayCliRuntimeSettings {
        instances: config
            .effective_cli_agent_runtime_instances()
            .into_iter()
            .map(|instance| {
                let instance_id = instance.id.clone();
                pioneer_protocol::GatewayCliRuntimeInstanceSettings {
                    enabled_automatically: config
                        .cli_agent_runtimes
                        .instances
                        .get(&instance_id)
                        .and_then(|raw| raw.enabled)
                        .is_none(),
                    compaction_model: None,
                    id: instance_id.clone(),
                    kind: cli_runtime_kind_to_protocol(instance.kind),
                    display_name: instance.display_name,
                    nickname: overrides
                        .and_then(|settings| {
                            settings
                                .instances
                                .iter()
                                .find(|configured| configured.id == instance_id)
                        })
                        .map(|configured| configured.nickname.clone())
                        .filter(|nickname| !nickname.is_empty())
                        .unwrap_or_else(|| instance.id.clone()),
                    enabled: instance.enabled,
                    binary_path: instance.binary_path,
                    home_path: instance.home_path,
                    shadow_home_path: instance.shadow_home_path,
                }
            })
            .collect(),
    }
}

fn cli_runtime_kind_to_protocol(
    kind: GatewayCliAgentRuntimeKindConfig,
) -> pioneer_protocol::CLIAgentRuntimeKind {
    match kind {
        GatewayCliAgentRuntimeKindConfig::Codex => pioneer_protocol::CLIAgentRuntimeKind::Codex,
        GatewayCliAgentRuntimeKindConfig::Claude => pioneer_protocol::CLIAgentRuntimeKind::Claude,
        GatewayCliAgentRuntimeKindConfig::OpenCode => {
            pioneer_protocol::CLIAgentRuntimeKind::OpenCode
        }
        GatewayCliAgentRuntimeKindConfig::Acp => pioneer_protocol::CLIAgentRuntimeKind::Acp,
    }
}

fn cli_runtime_kind_from_protocol(
    kind: pioneer_protocol::CLIAgentRuntimeKind,
) -> Result<GatewayCliAgentRuntimeKindConfig> {
    match kind {
        pioneer_protocol::CLIAgentRuntimeKind::Codex => Ok(GatewayCliAgentRuntimeKindConfig::Codex),
        pioneer_protocol::CLIAgentRuntimeKind::Claude => {
            Ok(GatewayCliAgentRuntimeKindConfig::Claude)
        }
        pioneer_protocol::CLIAgentRuntimeKind::OpenCode => {
            Ok(GatewayCliAgentRuntimeKindConfig::OpenCode)
        }
        pioneer_protocol::CLIAgentRuntimeKind::Acp => Ok(GatewayCliAgentRuntimeKindConfig::Acp),
    }
}

fn model_selection_from_protocol(
    selection: pioneer_protocol::GatewayMemoryModelSelection,
) -> GatewayMemoryModelSelectionConfig {
    let source = match selection.source {
        pioneer_protocol::GatewayMemoryModelSelectionSource::Thread => {
            ConfigGatewayMemoryModelSelectionSource::Thread
        }
        pioneer_protocol::GatewayMemoryModelSelectionSource::Custom => {
            ConfigGatewayMemoryModelSelectionSource::Custom
        }
    };
    GatewayMemoryModelSelectionConfig {
        source,
        model_provider: selection.model_provider,
        model: selection.model,
    }
}

fn model_selection_to_protocol(
    selection: &GatewayMemoryModelSelectionConfig,
) -> pioneer_protocol::GatewayMemoryModelSelection {
    let source = match &selection.source {
        ConfigGatewayMemoryModelSelectionSource::Thread => {
            pioneer_protocol::GatewayMemoryModelSelectionSource::Thread
        }
        ConfigGatewayMemoryModelSelectionSource::Custom => {
            pioneer_protocol::GatewayMemoryModelSelectionSource::Custom
        }
    };
    pioneer_protocol::GatewayMemoryModelSelection {
        source,
        model_provider: selection.model_provider.clone(),
        model: selection.model.clone(),
    }
}

pub(crate) fn self_improvement_settings_from_protocol(
    settings: pioneer_protocol::GatewaySelfImprovementSettings,
) -> Result<GatewaySelfImprovementConfig> {
    Ok(GatewaySelfImprovementConfig {
        enabled: settings.enabled,
        default_model: settings
            .default_model
            .map(|selection| {
                self_improvement_model_selection_from_protocol("default_model", selection)
            })
            .transpose()?,
        reviewer_model: settings
            .reviewer_model
            .map(|selection| {
                self_improvement_model_selection_from_protocol("reviewer_model", selection)
            })
            .transpose()?,
    })
}

fn self_improvement_model_selection_from_protocol(
    field: &str,
    selection: pioneer_protocol::GatewaySelfImprovementModelSelection,
) -> Result<GatewaySelfImprovementModelSelectionConfig> {
    let selection = selection
        .normalized()
        .map_err(anyhow::Error::msg)
        .with_context(|| format!("invalid self-improvement {field}"))?;
    Ok(GatewaySelfImprovementModelSelectionConfig {
        provider: selection.provider,
        model: selection.model,
        reasoning_effort: selection.reasoning_effort,
    })
}

pub(crate) fn self_improvement_settings_to_protocol(
    settings: &GatewaySelfImprovementConfig,
) -> pioneer_protocol::GatewaySelfImprovementSettings {
    pioneer_protocol::GatewaySelfImprovementSettings {
        enabled: settings.enabled,
        default_model: settings
            .default_model
            .as_ref()
            .map(self_improvement_model_selection_to_protocol),
        reviewer_model: settings
            .reviewer_model
            .as_ref()
            .map(self_improvement_model_selection_to_protocol),
    }
}

fn self_improvement_model_selection_to_protocol(
    selection: &GatewaySelfImprovementModelSelectionConfig,
) -> pioneer_protocol::GatewaySelfImprovementModelSelection {
    pioneer_protocol::GatewaySelfImprovementModelSelection {
        provider: selection.provider.clone(),
        model: selection.model.clone(),
        reasoning_effort: selection.reasoning_effort.clone(),
    }
}

fn normalize_cli_runtime_instance_id(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("CLI runtime instance id must not be empty");
    }

    let mut normalized = String::new();
    let mut previous_separator = false;
    for ch in trimmed.chars() {
        if ch.is_ascii_alphanumeric() {
            normalized.push(ch.to_ascii_lowercase());
            previous_separator = false;
        } else if ch == '_' || ch == '-' || ch == '.' || ch.is_ascii_whitespace() {
            if !normalized.is_empty() && !previous_separator {
                normalized.push('_');
                previous_separator = true;
            }
        } else {
            bail!("CLI runtime instance id `{raw}` contains unsupported character `{ch}`");
        }
    }

    let normalized = normalized.trim_matches('_').to_owned();
    if normalized.is_empty() {
        bail!("CLI runtime instance id `{raw}` must contain an ASCII letter or digit");
    }
    if normalized.chars().count() > 64 {
        bail!("CLI runtime instance id `{raw}` must be at most 64 characters");
    }
    Ok(normalized)
}

fn normalize_cli_runtime_display_name(raw: &str, id: &str) -> Result<String> {
    let trimmed = raw.trim();
    let display_name = if trimmed.is_empty() {
        cli_runtime_display_name_from_id(id)
    } else {
        trimmed.to_owned()
    };
    if display_name.chars().count() > 80 {
        bail!("CLI runtime display name `{display_name}` must be at most 80 characters");
    }
    if display_name.chars().any(is_disallowed_settings_text_char) {
        bail!("CLI runtime display name `{display_name}` contains unsupported control characters");
    }
    Ok(display_name)
}

fn normalize_cli_runtime_nickname(raw: &str, id: &str) -> Result<String> {
    let candidate = if raw.trim().is_empty() {
        id
    } else {
        raw.trim()
    };
    pioneer_protocol::AgentNicknameKey::new(candidate.to_owned())
        .map(|nickname| nickname.to_string())
        .map_err(|error| anyhow::anyhow!("invalid CLI runtime nickname `{candidate}`: {error}"))
}

fn normalize_cli_runtime_required_path(field: &str, raw: &str) -> Result<String> {
    let Some(value) = normalize_cli_runtime_optional_path(field, Some(raw))? else {
        bail!("CLI runtime `{field}` must not be empty");
    };
    Ok(value)
}

fn normalize_cli_runtime_optional_path(field: &str, raw: Option<&str>) -> Result<Option<String>> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.chars().count() > 512 {
        bail!("CLI runtime `{field}` must be at most 512 characters");
    }
    if trimmed.chars().any(is_disallowed_settings_text_char) {
        bail!("CLI runtime `{field}` contains unsupported control characters");
    }
    Ok(Some(trimmed.to_owned()))
}

fn normalize_remote_access_required_text(
    field: &str,
    raw: &str,
    max_chars: usize,
) -> Result<String> {
    let Some(value) = normalize_remote_access_optional_text(field, raw, max_chars)? else {
        bail!("{field} must not be empty");
    };
    Ok(value)
}

fn normalize_remote_access_optional_text(
    field: &str,
    raw: &str,
    max_chars: usize,
) -> Result<Option<String>> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.chars().count() > max_chars {
        bail!("{field} must be at most {max_chars} characters");
    }
    if trimmed.chars().any(is_disallowed_settings_text_char) {
        bail!("{field} contains unsupported control characters");
    }
    Ok(Some(trimmed.to_owned()))
}

fn is_disallowed_settings_text_char(ch: char) -> bool {
    ch == '\0' || ch == '\n' || ch == '\r' || ch.is_control()
}

fn cli_runtime_display_name_from_id(id: &str) -> String {
    id.split('_')
        .filter(|part| !part.is_empty())
        .map(|part| {
            let mut chars = part.chars();
            let Some(first) = chars.next() else {
                return String::new();
            };
            let mut word = String::new();
            word.push(first.to_ascii_uppercase());
            word.push_str(chars.as_str());
            word
        })
        .collect::<Vec<_>>()
        .join(" ")
}

pub fn normalize_settings_file_name(value: &str) -> Result<String> {
    let trimmed = normalize_non_empty(value, "settings_file_name must not be empty")?;
    let path = Path::new(trimmed.as_str());

    if path.is_absolute() {
        bail!("settings_file_name must be relative");
    }

    if path.components().any(is_disallowed_component) {
        bail!("settings_file_name must not contain parent or root components");
    }

    Ok(trimmed)
}

pub fn load_or_create_gateway_settings(
    path: &Path,
    expected_version: u32,
    settings_file_name: &str,
) -> Result<GatewaySettings> {
    if path.exists() {
        return load_gateway_settings(path, expected_version, settings_file_name);
    }

    let settings = GatewaySettings {
        version: expected_version,
        general: GatewayGeneralSettings::default(),
        secrets: GatewaySecretsSettings::default(),
        memory: None,
        thread_episodic: None,
        workspaces: BTreeMap::new(),
        cli_runtimes: None,
        remote_access: GatewayRemoteAccessSettingsOverride::default(),
        voice_input: GatewayVoiceInputSettingsOverride::default(),
        migrated: false,
    };

    save_gateway_settings(path, &settings)?;
    Ok(settings)
}

fn load_gateway_settings(
    path: &Path,
    expected_version: u32,
    _settings_file_name: &str,
) -> Result<GatewaySettings> {
    let settings = read_gateway_settings(path, expected_version)?;
    if settings.migrated {
        save_gateway_settings(path, &settings).with_context(|| {
            format!(
                "failed to save migrated gateway settings `{}`",
                path.display()
            )
        })?;
    }
    Ok(settings)
}

/// Read and validate the existing file without creating or rewriting it.
/// Failure reconciliation must observe the writer's actual outcome, including
/// an error returned after rename, without introducing another write attempt.
pub(crate) fn read_gateway_settings(path: &Path, expected_version: u32) -> Result<GatewaySettings> {
    let path_display = path.display().to_string();
    let content = fs::read_to_string(path)
        .with_context(|| format!("failed to read gateway settings `{path_display}`"))?;

    let settings = toml::from_str::<GatewaySettings>(&content)
        .with_context(|| format!("failed to parse gateway settings `{path_display}`"))?;

    if settings.version != expected_version {
        bail!(
            "unsupported gateway settings version `{}` in `{}`; expected `{}`",
            settings.version,
            path.display(),
            expected_version
        );
    }

    if settings.secrets_backend() != GatewaySecretsBackend::Keystore {
        bail!(
            "unsupported gateway secrets backend in `{}`",
            path.display()
        );
    }

    Ok(settings)
}

/// An error can follow a successful rename if the final permissions check
/// fails. Callers must not infer that the previous configuration is still on
/// disk from `Err` alone.
pub fn save_gateway_settings(path: &Path, settings: &GatewaySettings) -> Result<()> {
    let content =
        toml::to_string_pretty(&settings).context("failed to serialize gateway settings")?;
    write_settings_file(path, content.as_str())
}

fn write_settings_file(path: &Path, content: &str) -> Result<()> {
    let path_display = path.display().to_string();
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let file_name = path
        .file_name()
        .map(|name| name.to_string_lossy())
        .unwrap_or_else(|| "gateway-settings.toml".into());
    let now_nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    let temp_path = parent.join(format!(
        ".{file_name}.{}.{}.tmp",
        std::process::id(),
        now_nanos
    ));

    fs::write(&temp_path, content)
        .with_context(|| format!("failed to write `{}`", temp_path.display()))?;
    set_private_permissions(&temp_path)?;
    if let Err(error) = fs::rename(&temp_path, path) {
        let _ = fs::remove_file(&temp_path);
        return Err(error).with_context(|| format!("failed to replace `{path_display}`"));
    }
    set_private_permissions(path)?;
    Ok(())
}

#[cfg(unix)]
fn set_private_permissions(path: &Path) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;

    let mut permissions = fs::metadata(path)
        .with_context(|| format!("failed to read metadata for `{}`", path.display()))?
        .permissions();
    permissions.set_mode(0o600);
    fs::set_permissions(path, permissions)
        .with_context(|| format!("failed to set permissions for `{}`", path.display()))
}

#[cfg(not(unix))]
fn set_private_permissions(_path: &Path) -> Result<()> {
    Ok(())
}

fn is_disallowed_component(component: Component<'_>) -> bool {
    matches!(
        component,
        Component::ParentDir | Component::RootDir | Component::Prefix(_)
    )
}

#[cfg(test)]
mod tests {
    use super::{GatewayMemorySettings, load_or_create_gateway_settings, save_gateway_settings};
    use pioneer_config::{
        GatewayArtifactsConfig, GatewayAuthConfig, GatewayCliAgentRuntimeConfig,
        GatewayCliAgentRuntimeInstancesConfig, GatewayComputerUseToolsConfig, GatewayConfig,
        GatewayDatabaseConfig, GatewayExecutionWindowsConfig, GatewayMemoryConfig,
        GatewayMemoryModelSelectionConfig, GatewayProviderConfig, GatewaySkillsConfig,
        GatewayThreadConfig, GatewayThreadEpisodicConfig,
        GatewayThreadEpisodicVectorProviderConfig, GatewayThreadEpisodicVectorSearchConfig,
        GatewayToolLoopBudgetConfig, GatewayToolRetryBudgetConfig, GatewayToolsConfig,
        GatewayWebToolsConfig,
    };
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn vercel_vector_settings_roundtrip_and_allow_dynamic_dimension() {
        use pioneer_protocol::{
            GatewayThreadEpisodicVectorProvider, GatewayThreadEpisodicVectorSearchSettingsUpdate,
        };
        let mut config = GatewayThreadEpisodicVectorSearchConfig::default();
        super::apply_vector_search_protocol_update(
            &mut config,
            GatewayThreadEpisodicVectorSearchSettingsUpdate {
                enabled: Some(true),
                provider: Some(Some(GatewayThreadEpisodicVectorProvider::VercelAiGateway)),
                model: Some(Some("private/team-embedding".into())),
                ..Default::default()
            },
        );
        let serialized = toml::to_string(&config).expect("serialize Vercel vector config");
        assert!(serialized.contains("vercel-ai-gateway"));
        let restored: GatewayThreadEpisodicVectorSearchConfig =
            toml::from_str(&serialized).expect("restore config");
        assert_eq!(
            super::vector_provider_to_protocol(restored.provider.unwrap()),
            GatewayThreadEpisodicVectorProvider::VercelAiGateway
        );
        assert_eq!(restored.model.as_deref(), Some("private/team-embedding"));
        assert!(super::vector_provider_requires_key(
            restored.provider.unwrap()
        ));
        assert!(super::vector_provider_allows_runtime_dimension_probe(
            &restored
        ));
        assert_eq!(super::resolved_vector_embedding_dimension(&restored), None);
    }

    #[test]
    fn creates_sanitized_gateway_settings_without_jwt_or_provider_secrets() {
        let temp_dir = unique_temp_dir();
        fs::create_dir_all(&temp_dir).expect("create temp dir");
        let path = temp_dir.join("gateway-settings.toml");

        let _settings = load_or_create_gateway_settings(&path, 1, "gateway-settings.toml")
            .expect("settings should be created");
        let content = fs::read_to_string(&path).expect("read settings");

        assert!(!content.contains("[general]"));
        assert!(!content.contains("keepawake"));
        assert!(content.contains("[secrets]"));
        assert!(content.contains("backend = \"keystore\""));
        assert!(!content.contains("jwt_secret"));
        assert!(!content.contains("[providers]"));
        assert!(!content.contains("[providers.keys]"));
        assert!(!content.contains("[mcp]"));
        assert!(!content.contains("[mcp.secrets]"));
        assert!(!content.contains("[memory]"));
        assert!(!content.contains("[thread_episodic]"));
        assert!(!content.contains("[voice_input]"));
        assert!(!content.contains("cli_runtimes"));

        let _ = fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn gateway_voice_settings_legacy_file_defaults_disabled_without_selection() {
        let settings = toml::from_str::<super::GatewaySettings>(
            r#"
version = 1

[secrets]
backend = "keystore"
"#,
        )
        .expect("legacy gateway settings should parse");
        let config = gateway_config_with_keepawake(false);
        let effective = settings.effective_voice_input_config(&config.voice);
        let snapshot = settings.snapshot(&config);

        assert!(!effective.enabled);
        assert_eq!(effective.provider, None);
        assert_eq!(effective.model, None);
        assert!(!snapshot.voice_input.enabled);
        assert_eq!(snapshot.voice_input.provider, None);
        assert_eq!(snapshot.voice_input.model, None);
        assert_eq!(
            snapshot.voice_input.runtime.phase,
            pioneer_protocol::GatewayVoiceInputRuntimePhase::Disabled
        );
    }

    #[test]
    fn gateway_voice_settings_enabled_selection_roundtrips_globally() {
        let temp_dir = unique_temp_dir();
        fs::create_dir_all(&temp_dir).expect("create temp dir");
        let path = temp_dir.join("gateway-settings.toml");
        let mut settings = load_or_create_gateway_settings(&path, 1, "gateway-settings.toml")
            .expect("settings should be created");

        let changes = settings
            .apply_protocol_update_for_workspace(
                pioneer_protocol::GatewaySettingsUpdate {
                    voice_input: Some(pioneer_protocol::GatewayVoiceInputSettingsUpdate {
                        enabled: Some(true),
                        provider: Some(Some(pioneer_protocol::GatewayVoiceInputProvider::Local)),
                        model: Some(Some("parakeet-tdt-0.6b-v3".to_owned())),
                        retry_install: false,
                        transcribe_while_recording: None,
                    }),
                    ..pioneer_protocol::GatewaySettingsUpdate::default()
                },
                Some("workspace-a"),
            )
            .expect("voice settings update should apply");
        assert!(changes.voice_input.changed);
        assert!(!changes.voice_input.retry_install);

        save_gateway_settings(&path, &settings).expect("voice settings should save");
        let content = fs::read_to_string(&path).expect("read settings");
        assert!(content.contains("[voice_input]"));
        assert!(content.contains("enabled = true"));
        assert!(content.contains("provider = \"local\""));
        assert!(content.contains("model = \"parakeet-tdt-0.6b-v3\""));
        assert!(!content.contains("[workspaces.workspace-a.voice_input]"));

        let loaded = load_or_create_gateway_settings(&path, 1, "gateway-settings.toml")
            .expect("voice settings should reload");
        let mut config = gateway_config_with_keepawake(false);
        config.voice.models_dir = "models/custom-voice".to_owned();
        let effective = loaded.apply_to_gateway_config(config).voice;
        assert!(effective.enabled);
        assert_eq!(
            effective.provider,
            Some(pioneer_config::GatewayVoiceInputProviderConfig::Local)
        );
        assert_eq!(effective.model.as_deref(), Some("parakeet-tdt-0.6b-v3"));
        assert_eq!(effective.models_dir, "models/custom-voice");
        assert_eq!(
            effective.transcription_strategy,
            pioneer_config::GatewayVoiceTranscriptionStrategy::BufferedGatewaySession
        );

        let _ = fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn voice_mode_persists_without_engine_changes_and_survives_model_and_partial_updates() {
        let temp_dir = unique_temp_dir();
        fs::create_dir_all(&temp_dir).unwrap();
        let path = temp_dir.join("gateway-settings.toml");
        let mut settings =
            load_or_create_gateway_settings(&path, 1, "gateway-settings.toml").unwrap();
        let mut config = gateway_config_with_keepawake(false);
        assert!(
            settings
                .effective_voice_input_config(&config.voice)
                .transcribe_while_recording
        );
        config.voice.transcribe_while_recording = false;
        assert!(
            !settings
                .effective_voice_input_config(&config.voice)
                .transcribe_while_recording
        );
        config.voice.transcribe_while_recording = true;
        let mode = pioneer_protocol::GatewayVoiceInputSettingsUpdate {
            transcribe_while_recording: Some(false),
            ..Default::default()
        };
        assert!(
            !settings
                .voice_input_update_would_reconfigure(&mode)
                .unwrap()
        );
        let changes = settings
            .apply_protocol_update(pioneer_protocol::GatewaySettingsUpdate {
                voice_input: Some(mode),
                ..Default::default()
            })
            .unwrap();
        assert!(changes.voice_input.changed);
        assert!(!changes.voice_input.reconfigure);
        assert!(!changes.voice_input.retry_install);
        save_gateway_settings(&path, &settings).unwrap();
        assert!(
            fs::read_to_string(&path)
                .unwrap()
                .contains("transcribe_while_recording = false")
        );
        let mut loaded =
            load_or_create_gateway_settings(&path, 1, "gateway-settings.toml").unwrap();
        let snapshot = loaded.snapshot(&config);
        assert!(!snapshot.voice_input.transcribe_while_recording);
        assert!(!snapshot.voice_input.enabled);
        assert_eq!(snapshot.voice_input.provider, None);
        assert_eq!(snapshot.voice_input.model, None);
        for model in ["small", "moonshine-base"] {
            loaded
                .apply_protocol_update(pioneer_protocol::GatewaySettingsUpdate {
                    voice_input: Some(pioneer_protocol::GatewayVoiceInputSettingsUpdate {
                        enabled: Some(true),
                        provider: Some(Some(pioneer_protocol::GatewayVoiceInputProvider::Local)),
                        model: Some(Some(model.into())),
                        ..Default::default()
                    }),
                    ..Default::default()
                })
                .unwrap();
            assert!(
                !loaded
                    .snapshot(&config)
                    .voice_input
                    .transcribe_while_recording
            );
        }
        loaded
            .apply_protocol_update(pioneer_protocol::GatewaySettingsUpdate::default())
            .unwrap();
        save_gateway_settings(&path, &loaded).unwrap();
        let reloaded = load_or_create_gateway_settings(&path, 1, "gateway-settings.toml").unwrap();
        assert!(
            !reloaded
                .snapshot(&config)
                .voice_input
                .transcribe_while_recording
        );
        assert_eq!(
            reloaded.snapshot(&config).voice_input.model.as_deref(),
            Some("moonshine-base")
        );
        let independent =
            load_or_create_gateway_settings(&temp_dir.join("other.toml"), 1, "other.toml").unwrap();
        assert!(
            independent
                .snapshot(&config)
                .voice_input
                .transcribe_while_recording
        );
        let _ = fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn gateway_voice_settings_disable_preserves_selection_and_retry_is_transient() {
        let temp_dir = unique_temp_dir();
        fs::create_dir_all(&temp_dir).expect("create temp dir");
        let path = temp_dir.join("gateway-settings.toml");
        let mut settings = load_or_create_gateway_settings(&path, 1, "gateway-settings.toml")
            .expect("settings should be created");
        settings
            .apply_protocol_update(pioneer_protocol::GatewaySettingsUpdate {
                voice_input: Some(pioneer_protocol::GatewayVoiceInputSettingsUpdate {
                    enabled: Some(true),
                    provider: Some(Some(pioneer_protocol::GatewayVoiceInputProvider::Local)),
                    model: Some(Some("small".to_owned())),
                    retry_install: false,
                    transcribe_while_recording: None,
                }),
                ..pioneer_protocol::GatewaySettingsUpdate::default()
            })
            .expect("initial voice selection should apply");

        let retry = settings
            .apply_protocol_update(pioneer_protocol::GatewaySettingsUpdate {
                voice_input: Some(pioneer_protocol::GatewayVoiceInputSettingsUpdate {
                    retry_install: true,
                    ..pioneer_protocol::GatewayVoiceInputSettingsUpdate::default()
                }),
                ..pioneer_protocol::GatewaySettingsUpdate::default()
            })
            .expect("retry should apply as a transient command");
        assert!(!retry.voice_input.changed);
        assert!(retry.voice_input.retry_install);

        let disable = settings
            .apply_protocol_update(pioneer_protocol::GatewaySettingsUpdate {
                voice_input: Some(pioneer_protocol::GatewayVoiceInputSettingsUpdate {
                    enabled: Some(false),
                    ..pioneer_protocol::GatewayVoiceInputSettingsUpdate::default()
                }),
                ..pioneer_protocol::GatewaySettingsUpdate::default()
            })
            .expect("disable should apply");
        assert!(disable.voice_input.changed);
        assert!(!disable.voice_input.retry_install);

        save_gateway_settings(&path, &settings).expect("disabled selection should save");
        let content = fs::read_to_string(&path).expect("read settings");
        assert!(content.contains("enabled = false"));
        assert!(content.contains("provider = \"local\""));
        assert!(content.contains("model = \"small\""));
        assert!(!content.contains("retry_install"));

        let snapshot = settings.snapshot(&gateway_config_with_keepawake(false));
        assert!(!snapshot.voice_input.enabled);
        assert_eq!(
            snapshot.voice_input.provider,
            Some(pioneer_protocol::GatewayVoiceInputProvider::Local)
        );
        assert_eq!(snapshot.voice_input.model.as_deref(), Some("small"));

        let _ = fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn gateway_voice_settings_retry_requires_enabled_trusted_local_selection() {
        let temp_dir = unique_temp_dir();
        fs::create_dir_all(&temp_dir).expect("create temp dir");
        let path = temp_dir.join("gateway-settings.toml");
        let mut settings = load_or_create_gateway_settings(&path, 1, "gateway-settings.toml")
            .expect("settings should be created");
        let retry = pioneer_protocol::GatewaySettingsUpdate {
            voice_input: Some(pioneer_protocol::GatewayVoiceInputSettingsUpdate {
                retry_install: true,
                ..pioneer_protocol::GatewayVoiceInputSettingsUpdate::default()
            }),
            ..pioneer_protocol::GatewaySettingsUpdate::default()
        };
        assert!(settings.apply_protocol_update(retry.clone()).is_err());

        let invalid = settings.apply_protocol_update(pioneer_protocol::GatewaySettingsUpdate {
            voice_input: Some(pioneer_protocol::GatewayVoiceInputSettingsUpdate {
                enabled: Some(true),
                provider: Some(Some(pioneer_protocol::GatewayVoiceInputProvider::Local)),
                model: Some(Some("not-in-the-catalog".to_owned())),
                retry_install: true,
                transcribe_while_recording: None,
            }),
            ..pioneer_protocol::GatewaySettingsUpdate::default()
        });
        assert!(invalid.is_err());
        assert_eq!(
            settings
                .snapshot(&gateway_config_with_keepawake(false))
                .voice_input,
            pioneer_protocol::GatewayVoiceInputSettings::default()
        );
        let _ = fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn gateway_voice_settings_rejects_untrusted_selection_before_mutation() {
        let temp_dir = unique_temp_dir();
        fs::create_dir_all(&temp_dir).expect("create temp dir");
        let path = temp_dir.join("gateway-settings.toml");
        let mut settings = load_or_create_gateway_settings(&path, 1, "gateway-settings.toml")
            .expect("settings should be created");

        for voice_input in [
            pioneer_protocol::GatewayVoiceInputSettingsUpdate {
                enabled: Some(true),
                provider: Some(Some(pioneer_protocol::GatewayVoiceInputProvider::Local)),
                model: Some(Some("not-in-the-catalog".to_owned())),
                retry_install: false,
                transcribe_while_recording: None,
            },
            pioneer_protocol::GatewayVoiceInputSettingsUpdate {
                enabled: Some(true),
                provider: Some(None),
                model: Some(Some("small".to_owned())),
                retry_install: false,
                transcribe_while_recording: None,
            },
        ] {
            let result = settings.apply_protocol_update(pioneer_protocol::GatewaySettingsUpdate {
                voice_input: Some(voice_input),
                ..pioneer_protocol::GatewaySettingsUpdate::default()
            });
            assert!(result.is_err());
            assert_eq!(
                settings
                    .snapshot(&gateway_config_with_keepawake(false))
                    .voice_input,
                pioneer_protocol::GatewayVoiceInputSettings::default()
            );
        }

        let _ = fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn gateway_voice_settings_semantic_reconfiguration_detection_ignores_noops() {
        let temp_dir = unique_temp_dir();
        fs::create_dir_all(&temp_dir).expect("create temp dir");
        let path = temp_dir.join("gateway-settings.toml");
        let mut settings = load_or_create_gateway_settings(&path, 1, "gateway-settings.toml")
            .expect("settings should be created");
        assert!(
            !settings
                .voice_input_update_would_reconfigure(
                    &pioneer_protocol::GatewayVoiceInputSettingsUpdate::default()
                )
                .expect("empty update")
        );

        let selection = pioneer_protocol::GatewayVoiceInputSettingsUpdate {
            enabled: Some(true),
            provider: Some(Some(pioneer_protocol::GatewayVoiceInputProvider::Local)),
            model: Some(Some("small".to_owned())),
            retry_install: false,
            transcribe_while_recording: None,
        };
        assert!(
            settings
                .voice_input_update_would_reconfigure(&selection)
                .expect("new selection")
        );
        settings
            .apply_protocol_update(pioneer_protocol::GatewaySettingsUpdate {
                voice_input: Some(selection.clone()),
                ..pioneer_protocol::GatewaySettingsUpdate::default()
            })
            .expect("persist selection in memory");
        assert!(
            !settings
                .voice_input_update_would_reconfigure(&selection)
                .expect("same selection")
        );
        assert!(
            settings
                .voice_input_update_would_reconfigure(
                    &pioneer_protocol::GatewayVoiceInputSettingsUpdate {
                        retry_install: true,
                        ..pioneer_protocol::GatewayVoiceInputSettingsUpdate::default()
                    }
                )
                .expect("retry command")
        );
        let _ = fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn gateway_voice_settings_installed_model_directory_does_not_enable_voice() {
        let temp_dir = unique_temp_dir();
        fs::create_dir_all(&temp_dir).expect("create temp dir");
        let path = temp_dir.join("gateway-settings.toml");
        let settings = load_or_create_gateway_settings(&path, 1, "gateway-settings.toml")
            .expect("settings should be created");
        let config = gateway_config_with_keepawake(false);
        let models_root = config
            .voice
            .resolve_models_root(temp_dir.as_path())
            .expect("models root");
        fs::create_dir_all(models_root.join("parakeet-tdt-0.6b-v3-int8"))
            .expect("legacy installed model directory");

        assert!(!settings.effective_voice_input_config(&config.voice).enabled);
        assert!(!settings.snapshot(&config).voice_input.enabled);

        let _ = fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn gateway_settings_memory_overrides_gateway_config_without_owning_storage_fields() {
        let settings = toml::from_str::<super::GatewaySettings>(
            r#"
version = 1

[secrets]
backend = "keystore"

[memory]
enabled = false
debug_trace_enabled = true
proactive_writes_model = { source = "custom", model_provider = "extractor-provider", model = "extractor-model" }
"#,
        )
        .expect("gateway settings should parse");

        let base = GatewayMemoryConfig {
            allow_global_user_by_default: false,
            allow_global_agent_by_default: true,
            tools_enabled: false,
            proactive_writes_enabled: false,
            background_extraction_enabled: false,
            strict_diagnostics_enabled: true,
            ..GatewayMemoryConfig::default()
        };

        let mapped = settings.apply_to_gateway_memory_config(base);

        assert!(!mapped.allow_global_user_by_default);
        assert!(mapped.allow_global_agent_by_default);
        assert!(!mapped.enabled);
        assert!(!mapped.tools_enabled);
        assert!(!mapped.proactive_writes_enabled);
        assert!(!mapped.background_extraction_enabled);
        assert_eq!(
            mapped.proactive_writes_model,
            GatewayMemoryModelSelectionConfig::custom("extractor-provider", "extractor-model")
        );
        assert!(mapped.debug_trace_enabled);
        assert!(mapped.strict_diagnostics_enabled);
    }

    #[test]
    fn gateway_settings_general_overrides_gateway_config() {
        let settings_without_override = toml::from_str::<super::GatewaySettings>(
            r#"
version = 1

[secrets]
backend = "keystore"
"#,
        )
        .expect("gateway settings should parse");
        let mut gateway_config = gateway_config_with_keepawake(false);
        assert!(
            !settings_without_override
                .effective_general_settings(&gateway_config)
                .keepawake
        );
        gateway_config.keepawake = true;
        assert!(
            settings_without_override
                .effective_general_settings(&gateway_config)
                .keepawake
        );

        let settings_with_enabled_override = toml::from_str::<super::GatewaySettings>(
            r#"
version = 1

[general]
keepawake = true

[secrets]
backend = "keystore"
"#,
        )
        .expect("gateway settings should parse");
        assert!(
            settings_with_enabled_override
                .effective_general_settings(&gateway_config_with_keepawake(false))
                .keepawake
        );

        let settings_with_disabled_override = toml::from_str::<super::GatewaySettings>(
            r#"
version = 1

[general]
keepawake = false

[secrets]
backend = "keystore"
"#,
        )
        .expect("gateway settings should parse");
        assert!(
            !settings_with_disabled_override
                .effective_general_settings(&gateway_config_with_keepawake(true))
                .keepawake
        );

        let applied_config = settings_with_disabled_override
            .apply_to_gateway_config(gateway_config_with_keepawake(true));
        assert!(!applied_config.keepawake);
    }

    #[test]
    fn saves_gateway_general_settings_in_gateway_settings_file() {
        let temp_dir = unique_temp_dir();
        fs::create_dir_all(&temp_dir).expect("create temp dir");
        let path = temp_dir.join("gateway-settings.toml");
        let mut settings = load_or_create_gateway_settings(&path, 1, "gateway-settings.toml")
            .expect("settings should be created");

        settings
            .apply_protocol_update(pioneer_protocol::GatewaySettingsUpdate {
                general: Some(pioneer_protocol::GatewayGeneralSettingsUpdate {
                    decision_model: None,
                    compaction_model: None,
                    keepawake: Some(true),
                    telemetry_enabled: Some(false),
                    model_catalog_proxy: Some(pioneer_protocol::GatewayModelCatalogProxyUpdate {
                        proxy_url: Some("http://user:pass@proxy.invalid:8080".to_owned()),
                    }),
                }),
                memory: None,
                self_improvement: None,
                thread_episodic: None,
                cli_runtimes: None,
                remote_access: None,
                voice_input: None,
            })
            .expect("settings update should apply");
        save_gateway_settings(&path, &settings).expect("settings should save");

        let content = fs::read_to_string(&path).expect("read settings");
        assert!(content.contains("[general]"));
        assert!(content.contains("keepawake = true"));
        assert!(content.contains("telemetry_enabled = false"));
        assert!(!content.contains("model_catalog_proxy"));
        assert!(!content.contains("[memory]"));

        let _ = fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn telemetry_consent_falls_back_to_config_and_old_settings_remain_compatible() {
        let settings_without_override = toml::from_str::<super::GatewaySettings>(
            r#"
version = 1

[secrets]
backend = "keystore"
"#,
        )
        .expect("settings created before telemetry consent must still parse");
        let mut config = gateway_config_with_keepawake(false);
        assert!(
            settings_without_override
                .effective_general_settings(&config)
                .telemetry_enabled
        );
        config.telemetry.enabled = false;
        assert!(
            !settings_without_override
                .effective_general_settings(&config)
                .telemetry_enabled
        );

        let settings_with_override = toml::from_str::<super::GatewaySettings>(
            r#"
version = 1

[general]
telemetry_enabled = false

[secrets]
backend = "keystore"
"#,
        )
        .expect("telemetry consent override must parse");
        config.telemetry.enabled = true;
        assert!(
            !settings_with_override
                .effective_general_settings(&config)
                .telemetry_enabled
        );
        assert!(
            !settings_with_override
                .apply_to_gateway_config(config)
                .telemetry
                .enabled
        );
    }

    #[test]
    fn self_improvement_settings_are_default_off_when_section_is_absent() {
        let settings = toml::from_str::<super::GatewaySettings>(
            r#"
version = 1

[secrets]
backend = "keystore"
"#,
        )
        .expect("settings without self-improvement must parse");

        let snapshot = settings.snapshot(&gateway_config_with_keepawake(false));
        assert_eq!(
            snapshot.self_improvement,
            pioneer_protocol::GatewaySelfImprovementSettings::default()
        );
    }

    #[test]
    fn legacy_gateway_wide_self_improvement_is_removed_and_does_not_enable_a_workspace() {
        let temp_dir = unique_temp_dir();
        fs::create_dir_all(&temp_dir).expect("create temp dir");
        let path = temp_dir.join("gateway-settings.toml");
        fs::write(
            &path,
            r#"
version = 1

[secrets]
backend = "keystore"

[self_improvement]
enabled = true

[self_improvement.default_model]
provider = "openai"
model = "gpt-5.4"
"#,
        )
        .expect("write legacy settings");

        let settings = load_or_create_gateway_settings(&path, 1, "gateway-settings.toml")
            .expect("legacy gateway-wide settings should migrate");
        let snapshot = settings.snapshot_with_remote_access_status_for_workspace(
            &gateway_config_with_keepawake(false),
            Some("workspace_a"),
            false,
            pioneer_protocol::GatewayRemoteAccessStatusSnapshot::default(),
        );
        assert_eq!(
            snapshot.self_improvement,
            pioneer_protocol::GatewaySelfImprovementSettings::default()
        );
        assert!(settings.workspace_self_improvement_configs().is_empty());

        let migrated = fs::read_to_string(&path).expect("migrated settings should be readable");
        assert!(!migrated.contains("[self_improvement]"));
        assert!(!migrated.contains("gpt-5.4"));

        let _ = fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn self_improvement_settings_normalize_and_strictly_roundtrip() {
        let temp_dir = unique_temp_dir();
        fs::create_dir_all(&temp_dir).expect("create temp dir");
        let path = temp_dir.join("gateway-settings.toml");
        let mut settings = load_or_create_gateway_settings(&path, 1, "gateway-settings.toml")
            .expect("settings should be created");

        let changes = settings
            .apply_protocol_update_for_workspace(
                pioneer_protocol::GatewaySettingsUpdate {
                    self_improvement: Some(pioneer_protocol::GatewaySelfImprovementSettings {
                        enabled: true,
                        default_model: Some(
                            pioneer_protocol::GatewaySelfImprovementModelSelection {
                                provider: " openai ".to_owned(),
                                model: " gpt-5.4 ".to_owned(),
                                reasoning_effort: None,
                            },
                        ),
                        reviewer_model: Some(
                            pioneer_protocol::GatewaySelfImprovementModelSelection {
                                provider: " anthropic ".to_owned(),
                                model: " claude-sonnet ".to_owned(),
                                reasoning_effort: None,
                            },
                        ),
                    }),
                    ..Default::default()
                },
                Some("workspace_a"),
            )
            .expect("complete self-improvement settings must apply");
        assert!(changes.self_improvement);
        assert_eq!(
            changes.self_improvement_workspace_id.as_deref(),
            Some("workspace_a")
        );

        save_gateway_settings(&path, &settings).expect("settings should save");
        let content = fs::read_to_string(&path).expect("settings should be readable");
        assert!(content.contains("[workspaces.workspace_a.self_improvement]"));
        assert!(content.contains("enabled = true"));
        assert!(content.contains("provider = \"openai\""));
        assert!(content.contains("model = \"gpt-5.4\""));
        assert!(!content.contains(" openai "));

        let reloaded =
            super::load_gateway_settings(&path, 1, "gateway-settings.toml").expect("strict reload");
        let snapshot = reloaded.snapshot_with_remote_access_status_for_workspace(
            &gateway_config_with_keepawake(false),
            Some("workspace_a"),
            false,
            pioneer_protocol::GatewayRemoteAccessStatusSnapshot::default(),
        );
        let persisted = snapshot
            .self_improvement
            .default_model
            .expect("default model must survive");
        assert_eq!(persisted.provider, "openai");
        assert_eq!(persisted.model, "gpt-5.4");
        let reviewer = snapshot
            .self_improvement
            .reviewer_model
            .expect("reviewer model must survive");
        assert_eq!(reviewer.provider, "anthropic");
        assert_eq!(reviewer.model, "claude-sonnet");
        let other_workspace = reloaded.snapshot_with_remote_access_status_for_workspace(
            &gateway_config_with_keepawake(false),
            Some("workspace_b"),
            false,
            pioneer_protocol::GatewayRemoteAccessStatusSnapshot::default(),
        );
        assert_eq!(
            other_workspace.self_improvement,
            pioneer_protocol::GatewaySelfImprovementSettings::default()
        );
        let workspace_configs = reloaded.workspace_self_improvement_configs();
        assert_eq!(workspace_configs.len(), 1);
        assert!(workspace_configs.contains_key("workspace_a"));

        let _ = fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn disabling_self_improvement_preserves_stored_model_selections() {
        let temp_dir = unique_temp_dir();
        fs::create_dir_all(&temp_dir).expect("create temp dir");
        let path = temp_dir.join("gateway-settings.toml");
        let mut settings = load_or_create_gateway_settings(&path, 1, "gateway-settings.toml")
            .expect("settings should be created");

        settings
            .apply_protocol_update_for_workspace(
                pioneer_protocol::GatewaySettingsUpdate {
                    self_improvement: Some(pioneer_protocol::GatewaySelfImprovementSettings {
                        enabled: true,
                        default_model: Some(
                            pioneer_protocol::GatewaySelfImprovementModelSelection {
                                provider: "openai".to_owned(),
                                model: "gpt-5.4".to_owned(),
                                reasoning_effort: None,
                            },
                        ),
                        reviewer_model: Some(
                            pioneer_protocol::GatewaySelfImprovementModelSelection {
                                provider: "anthropic".to_owned(),
                                model: "claude-sonnet".to_owned(),
                                reasoning_effort: None,
                            },
                        ),
                    }),
                    ..Default::default()
                },
                Some("workspace_a"),
            )
            .expect("initial selection must apply");
        settings
            .apply_protocol_update_for_workspace(
                pioneer_protocol::GatewaySettingsUpdate {
                    self_improvement: Some(pioneer_protocol::GatewaySelfImprovementSettings {
                        enabled: false,
                        default_model: None,
                        reviewer_model: None,
                    }),
                    ..Default::default()
                },
                Some("workspace_a"),
            )
            .expect("disable must apply without clearing selections");

        let snapshot = settings.snapshot_with_remote_access_status_for_workspace(
            &gateway_config_with_keepawake(false),
            Some("workspace_a"),
            false,
            pioneer_protocol::GatewayRemoteAccessStatusSnapshot::default(),
        );
        assert!(!snapshot.self_improvement.enabled);
        assert_eq!(
            snapshot
                .self_improvement
                .default_model
                .as_ref()
                .map(|selection| selection.model.as_str()),
            Some("gpt-5.4")
        );
        assert_eq!(
            snapshot
                .self_improvement
                .reviewer_model
                .as_ref()
                .map(|selection| selection.model.as_str()),
            Some("claude-sonnet")
        );

        let _ = fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn self_improvement_settings_accept_incomplete_disabled_or_enabled_state_but_not_partial_pair()
    {
        let temp_dir = unique_temp_dir();
        fs::create_dir_all(&temp_dir).expect("create temp dir");
        let path = temp_dir.join("gateway-settings.toml");
        let mut settings = load_or_create_gateway_settings(&path, 1, "gateway-settings.toml")
            .expect("settings should be created");

        settings
            .apply_protocol_update_for_workspace(
                pioneer_protocol::GatewaySettingsUpdate {
                    self_improvement: Some(pioneer_protocol::GatewaySelfImprovementSettings {
                        enabled: true,
                        default_model: None,
                        reviewer_model: None,
                    }),
                    ..Default::default()
                },
                Some("workspace_a"),
            )
            .expect("enabled without a model is a valid incomplete configuration");

        let error = settings
            .apply_protocol_update_for_workspace(
                pioneer_protocol::GatewaySettingsUpdate {
                    self_improvement: Some(pioneer_protocol::GatewaySelfImprovementSettings {
                        enabled: true,
                        default_model: Some(
                            pioneer_protocol::GatewaySelfImprovementModelSelection {
                                provider: "openai".to_owned(),
                                model: "   ".to_owned(),
                                reasoning_effort: None,
                            },
                        ),
                        reviewer_model: None,
                    }),
                    ..Default::default()
                },
                Some("workspace_a"),
            )
            .expect_err("half-filled pair must be rejected");
        assert!(format!("{error:#}").contains("requires both provider and model"));

        let strict_partial = toml::from_str::<super::GatewaySettings>(
            r#"
version = 1

[secrets]
backend = "keystore"

[self_improvement]
enabled = true

[self_improvement.default_model]
provider = "openai"
"#,
        );
        assert!(strict_partial.is_err());

        let _ = fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn saves_gateway_memory_settings_in_gateway_settings_file() {
        let temp_dir = unique_temp_dir();
        fs::create_dir_all(&temp_dir).expect("create temp dir");
        let path = temp_dir.join("gateway-settings.toml");
        let mut settings = load_or_create_gateway_settings(&path, 1, "gateway-settings.toml")
            .expect("settings should be created");

        settings.set_memory_settings(GatewayMemorySettings {
            enabled: false,
            tools_enabled: false,
            proactive_writes_enabled: false,
            background_extraction_enabled: false,
            proactive_writes_model: GatewayMemoryModelSelectionConfig::thread(),
            debug_trace_enabled: true,
            strict_diagnostics_enabled: true,
        });
        save_gateway_settings(&path, &settings).expect("settings should save");

        let content = fs::read_to_string(&path).expect("read settings");
        assert!(content.contains("[memory]"));
        assert!(content.contains("enabled = false"));
        assert!(content.contains("tools_enabled = false"));
        assert!(content.contains("proactive_writes_enabled = false"));
        assert!(content.contains("background_extraction_enabled = false"));
        assert!(content.contains("proactive_writes_model = \"thread\""));
        assert!(content.contains("debug_trace_enabled = true"));
        assert!(content.contains("strict_diagnostics_enabled = true"));
        assert!(!content.contains("capsules_dir"));
        assert!(!content.contains("allow_global_user_by_default"));
        assert!(!content.contains("allow_global_agent_by_default"));

        let _ = fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn gateway_settings_thread_episodic_overrides_gateway_config_without_storage_fields() {
        let settings = toml::from_str::<super::GatewaySettings>(
            r#"
version = 1

[secrets]
backend = "keystore"

[thread_episodic]
enabled = true
indexing_enabled = false
recall_enabled = false
default_prompt_chars = 1200
max_prompt_chars = 4800
max_hit_chars = 600
default_max_candidates = 12
max_candidate_work = 24
min_relevancy = 0.45
min_results = 2
snippet_chars = 240
index_batch_limit = 4
retry_base_delay_secs = 12
retry_max_delay_secs = 120
max_attempts = 3

[thread_episodic.vector_search]
enabled = true
provider = "openrouter"
model = "openai/text-embedding-3-small"
local_model = "bge-base-en-v1.5"
embedding_dimension = 1536
embedding_normalized = true
use_search_instructions = true
"#,
        )
        .expect("gateway settings should parse");

        let base = GatewayThreadEpisodicConfig {
            enabled: false,
            indexing_enabled: true,
            recall_enabled: true,
            default_prompt_chars: 2400,
            max_prompt_chars: 12_000,
            max_hit_chars: 1_200,
            default_max_candidates: 32,
            max_candidate_work: 128,
            min_relevancy: 0.25,
            min_results: 1,
            snippet_chars: 360,
            index_batch_limit: 16,
            retry_base_delay_secs: 30,
            retry_max_delay_secs: 900,
            max_attempts: 5,
            vector_search: pioneer_config::GatewayThreadEpisodicVectorSearchConfig::default(),
        };

        let mapped = settings.apply_to_gateway_thread_episodic_config(base);

        assert!(mapped.enabled);
        assert!(!mapped.indexing_enabled);
        assert!(!mapped.recall_enabled);
        assert_eq!(mapped.default_prompt_chars, 1200);
        assert_eq!(mapped.max_prompt_chars, 4800);
        assert_eq!(mapped.max_hit_chars, 600);
        assert_eq!(mapped.default_max_candidates, 12);
        assert_eq!(mapped.max_candidate_work, 24);
        assert_eq!(mapped.min_relevancy, 0.45);
        assert_eq!(mapped.min_results, 2);
        assert_eq!(mapped.snippet_chars, 240);
        assert_eq!(mapped.index_batch_limit, 4);
        assert_eq!(mapped.retry_base_delay_secs, 12);
        assert_eq!(mapped.retry_max_delay_secs, 120);
        assert_eq!(mapped.max_attempts, 3);
        assert!(mapped.vector_search.enabled);
        assert_eq!(
            mapped.vector_search.provider,
            Some(pioneer_config::GatewayThreadEpisodicVectorProviderConfig::OpenRouter)
        );
        assert_eq!(
            mapped.vector_search.model.as_deref(),
            Some("openai/text-embedding-3-small")
        );
        assert_eq!(
            mapped.vector_search.local_model.as_deref(),
            Some("bge-base-en-v1.5")
        );
        assert!(mapped.vector_search.embedding_normalized);
        assert!(mapped.vector_search.use_search_instructions);
    }

    #[test]
    fn vector_projection_hash_tracks_active_identity_but_not_disabled_model_fields() {
        let disabled = GatewayThreadEpisodicVectorSearchConfig {
            enabled: false,
            provider: Some(GatewayThreadEpisodicVectorProviderConfig::OpenAi),
            model: Some("text-embedding-3-small".to_owned()),
            local_model: Some("bge-small-en-v1.5".to_owned()),
            embedding_normalized: true,
            use_search_instructions: false,
        };
        let disabled_changed_model = GatewayThreadEpisodicVectorSearchConfig {
            model: Some("text-embedding-3-large".to_owned()),
            provider: Some(GatewayThreadEpisodicVectorProviderConfig::OpenRouter),
            ..disabled.clone()
        };
        assert_eq!(
            super::thread_episodic_vector_projection_identity_hash(&disabled),
            super::thread_episodic_vector_projection_identity_hash(&disabled_changed_model)
        );

        let enabled_openai = GatewayThreadEpisodicVectorSearchConfig {
            enabled: true,
            ..disabled
        };
        let enabled_openrouter = GatewayThreadEpisodicVectorSearchConfig {
            provider: Some(GatewayThreadEpisodicVectorProviderConfig::OpenRouter),
            model: Some("openai/text-embedding-3-small".to_owned()),
            ..enabled_openai.clone()
        };
        assert_ne!(
            super::thread_episodic_vector_projection_identity_hash(&enabled_openai),
            super::thread_episodic_vector_projection_identity_hash(&enabled_openrouter)
        );

        let enabled_openai_with_query_instructions = GatewayThreadEpisodicVectorSearchConfig {
            use_search_instructions: true,
            ..enabled_openai
        };
        assert_eq!(
            super::thread_episodic_vector_projection_identity_hash(
                &enabled_openai_with_query_instructions
            ),
            super::thread_episodic_vector_projection_identity_hash(
                &GatewayThreadEpisodicVectorSearchConfig {
                    enabled: true,
                    provider: Some(GatewayThreadEpisodicVectorProviderConfig::OpenAi),
                    model: Some("text-embedding-3-small".to_owned()),
                    local_model: Some("bge-small-en-v1.5".to_owned()),
                    embedding_normalized: true,
                    use_search_instructions: false,
                }
            )
        );
    }

    #[test]
    fn vector_search_status_marks_missing_provider_key_and_local_model_not_ready() {
        let mut disabled = pioneer_protocol::GatewayThreadEpisodicVectorSearchSettings {
            enabled: false,
            provider: Some(pioneer_protocol::GatewayThreadEpisodicVectorProvider::OpenAi),
            provider_key: pioneer_protocol::GatewayThreadEpisodicVectorProviderKeyStatus {
                required: true,
                present: true,
            },
            local_model_status:
                pioneer_protocol::GatewayThreadEpisodicVectorLocalModelStatus::Missing,
            refill_status: pioneer_protocol::GatewayThreadEpisodicVectorRefillStatus::Required,
            ..Default::default()
        };
        super::apply_thread_episodic_vector_search_status(&mut disabled);
        assert!(!disabled.provider_key.required);
        assert!(!disabled.provider_key.present);
        assert_eq!(
            disabled.local_model_status,
            pioneer_protocol::GatewayThreadEpisodicVectorLocalModelStatus::NotSelected
        );
        assert_eq!(
            disabled.refill_status,
            pioneer_protocol::GatewayThreadEpisodicVectorRefillStatus::Disabled
        );

        let mut openai = pioneer_protocol::GatewayThreadEpisodicVectorSearchSettings {
            enabled: true,
            provider: Some(pioneer_protocol::GatewayThreadEpisodicVectorProvider::OpenAi),
            model: Some("text-embedding-3-small".to_owned()),
            ..Default::default()
        };
        super::apply_thread_episodic_vector_search_status(&mut openai);
        assert!(openai.provider_key.required);
        assert!(!openai.provider_key.present);
        assert_eq!(openai.embedding_dimension, Some(1536));
        assert_eq!(
            openai.refill_status,
            pioneer_protocol::GatewayThreadEpisodicVectorRefillStatus::Required
        );

        openai.provider_key.present = true;
        super::apply_thread_episodic_vector_search_status(&mut openai);
        assert_eq!(
            openai.refill_status,
            pioneer_protocol::GatewayThreadEpisodicVectorRefillStatus::Required
        );

        let mut local = pioneer_protocol::GatewayThreadEpisodicVectorSearchSettings {
            enabled: true,
            provider: Some(pioneer_protocol::GatewayThreadEpisodicVectorProvider::Local),
            local_model: Some("bge-small-en-v1.5".to_owned()),
            ..Default::default()
        };
        super::apply_thread_episodic_vector_search_status(&mut local);
        assert!(!local.provider_key.required);
        assert_eq!(local.embedding_dimension, Some(384));
        assert_eq!(
            local.local_model_status,
            pioneer_protocol::GatewayThreadEpisodicVectorLocalModelStatus::Missing
        );
        assert_eq!(
            local.refill_status,
            pioneer_protocol::GatewayThreadEpisodicVectorRefillStatus::Required
        );
    }

    #[test]
    fn vector_refill_running_status_requires_startable_refill() {
        let enabled_without_model = pioneer_protocol::GatewayThreadEpisodicVectorSearchSettings {
            enabled: true,
            refill_status: pioneer_protocol::GatewayThreadEpisodicVectorRefillStatus::Required,
            ..Default::default()
        };
        assert!(!super::thread_episodic_vector_refill_is_startable(
            &enabled_without_model
        ));

        let remote_without_model = pioneer_protocol::GatewayThreadEpisodicVectorSearchSettings {
            enabled: true,
            provider: Some(pioneer_protocol::GatewayThreadEpisodicVectorProvider::OpenRouter),
            provider_key: pioneer_protocol::GatewayThreadEpisodicVectorProviderKeyStatus {
                required: true,
                present: true,
            },
            refill_status: pioneer_protocol::GatewayThreadEpisodicVectorRefillStatus::Required,
            ..Default::default()
        };
        assert!(!super::thread_episodic_vector_refill_is_startable(
            &remote_without_model
        ));

        let disabled = pioneer_protocol::GatewayThreadEpisodicVectorSearchSettings {
            enabled: false,
            refill_status: pioneer_protocol::GatewayThreadEpisodicVectorRefillStatus::Required,
            ..Default::default()
        };
        assert!(super::thread_episodic_vector_refill_is_startable(&disabled));

        let mut remote_ready = pioneer_protocol::GatewayThreadEpisodicVectorSearchSettings {
            enabled: true,
            provider: Some(pioneer_protocol::GatewayThreadEpisodicVectorProvider::OpenRouter),
            model: Some("openai/text-embedding-3-small".to_owned()),
            provider_key: pioneer_protocol::GatewayThreadEpisodicVectorProviderKeyStatus {
                required: true,
                present: true,
            },
            refill_status: pioneer_protocol::GatewayThreadEpisodicVectorRefillStatus::Required,
            ..Default::default()
        };
        super::mark_thread_episodic_vector_refill_running_if_ready(&mut remote_ready);
        assert_eq!(
            remote_ready.refill_status,
            pioneer_protocol::GatewayThreadEpisodicVectorRefillStatus::Running
        );

        let mut remote_missing_key = pioneer_protocol::GatewayThreadEpisodicVectorSearchSettings {
            provider_key: pioneer_protocol::GatewayThreadEpisodicVectorProviderKeyStatus {
                required: true,
                present: false,
            },
            ..remote_ready.clone()
        };
        remote_missing_key.refill_status =
            pioneer_protocol::GatewayThreadEpisodicVectorRefillStatus::Required;
        super::mark_thread_episodic_vector_refill_running_if_ready(&mut remote_missing_key);
        assert_eq!(
            remote_missing_key.refill_status,
            pioneer_protocol::GatewayThreadEpisodicVectorRefillStatus::Required
        );

        let mut local_missing = pioneer_protocol::GatewayThreadEpisodicVectorSearchSettings {
            enabled: true,
            provider: Some(pioneer_protocol::GatewayThreadEpisodicVectorProvider::Local),
            model: Some("bge-small-en-v1.5".to_owned()),
            local_model_status:
                pioneer_protocol::GatewayThreadEpisodicVectorLocalModelStatus::Missing,
            refill_status: pioneer_protocol::GatewayThreadEpisodicVectorRefillStatus::Required,
            ..Default::default()
        };
        super::mark_thread_episodic_vector_refill_running_if_ready(&mut local_missing);
        assert_eq!(
            local_missing.refill_status,
            pioneer_protocol::GatewayThreadEpisodicVectorRefillStatus::Running
        );
        assert_eq!(
            local_missing.local_model_status,
            pioneer_protocol::GatewayThreadEpisodicVectorLocalModelStatus::Downloading
        );
        assert_eq!(local_missing.downloaded_bytes, Some(0));
        assert_eq!(local_missing.total_bytes, None);

        let mut local_failed = pioneer_protocol::GatewayThreadEpisodicVectorSearchSettings {
            local_model_status:
                pioneer_protocol::GatewayThreadEpisodicVectorLocalModelStatus::Failed,
            refill_status: pioneer_protocol::GatewayThreadEpisodicVectorRefillStatus::Required,
            ..local_missing
        };
        super::mark_thread_episodic_vector_refill_running_if_ready(&mut local_failed);
        assert_eq!(
            local_failed.refill_status,
            pioneer_protocol::GatewayThreadEpisodicVectorRefillStatus::Running
        );
        assert_eq!(
            local_failed.local_model_status,
            pioneer_protocol::GatewayThreadEpisodicVectorLocalModelStatus::Downloading
        );
        assert_eq!(local_failed.downloaded_bytes, Some(0));
    }

    #[test]
    fn vector_disable_settings_change_set_marks_model_change_and_disable_transition() {
        let mut settings = toml::from_str::<super::GatewaySettings>(
            r#"
version = 1

[secrets]
backend = "keystore"

[thread_episodic.vector_search]
enabled = true
provider = "openai"
model = "text-embedding-3-small"
local_model = "bge-small-en-v1.5"
embedding_normalized = true
"#,
        )
        .expect("gateway settings should parse");

        let model_change = settings
            .apply_protocol_update_for_workspace(
                pioneer_protocol::GatewaySettingsUpdate {
                    thread_episodic: Some(pioneer_protocol::GatewayThreadEpisodicSettingsUpdate {
                        vector_search: Some(
                            pioneer_protocol::GatewayThreadEpisodicVectorSearchSettingsUpdate {
                                model: Some(Some("text-embedding-3-large".to_owned())),
                                ..Default::default()
                            },
                        ),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                Some("workspace_a"),
            )
            .expect("model update should apply");
        assert!(model_change.thread_episodic);
        assert!(model_change.thread_episodic_vector_projection_changed);

        let disable = settings
            .apply_protocol_update_for_workspace(
                pioneer_protocol::GatewaySettingsUpdate {
                    thread_episodic: Some(pioneer_protocol::GatewayThreadEpisodicSettingsUpdate {
                        vector_search: Some(
                            pioneer_protocol::GatewayThreadEpisodicVectorSearchSettingsUpdate {
                                enabled: Some(false),
                                ..Default::default()
                            },
                        ),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                Some("workspace_a"),
            )
            .expect("disable update should apply");
        assert!(disable.thread_episodic_vector_projection_changed);

        let already_disabled = settings
            .apply_protocol_update_for_workspace(
                pioneer_protocol::GatewaySettingsUpdate {
                    thread_episodic: Some(pioneer_protocol::GatewayThreadEpisodicSettingsUpdate {
                        vector_search: Some(
                            pioneer_protocol::GatewayThreadEpisodicVectorSearchSettingsUpdate {
                                enabled: Some(false),
                                provider: Some(Some(
                                    pioneer_protocol::GatewayThreadEpisodicVectorProvider::OpenRouter,
                                )),
                                model: Some(Some("different-disabled-model".to_owned())),
                                local_model: Some(Some("different-disabled-local".to_owned())),
                                embedding_normalized: Some(false),
                                use_search_instructions: None,
                            },
                        ),
                        ..Default::default()


}),
                    ..Default::default()
                },
                Some("workspace_a"),
            )
            .expect("already-disabled update should apply");
        assert!(!already_disabled.thread_episodic_vector_projection_changed);
    }

    #[test]
    fn vector_search_instruction_setting_change_does_not_mark_projection_changed() {
        let mut settings = toml::from_str::<super::GatewaySettings>(
            r#"
version = 1

[secrets]
backend = "keystore"

[thread_episodic.vector_search]
enabled = true
provider = "openai"
model = "text-embedding-3-small"
local_model = "bge-small-en-v1.5"
embedding_normalized = true
use_search_instructions = false
"#,
        )
        .expect("gateway settings should parse");

        let changes = settings
            .apply_protocol_update_for_workspace(
                pioneer_protocol::GatewaySettingsUpdate {
                    thread_episodic: Some(pioneer_protocol::GatewayThreadEpisodicSettingsUpdate {
                        vector_search: Some(
                            pioneer_protocol::GatewayThreadEpisodicVectorSearchSettingsUpdate {
                                use_search_instructions: Some(true),
                                ..Default::default()
                            },
                        ),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                Some("workspace_a"),
            )
            .expect("instruction setting update should apply");

        assert!(changes.thread_episodic);
        assert!(!changes.thread_episodic_vector_projection_changed);
        assert!(
            settings
                .effective_thread_episodic_settings_for_workspace(
                    &pioneer_config::GatewayThreadEpisodicConfig::default(),
                    Some("workspace_a"),
                )
                .vector_search
                .use_search_instructions
        );
    }

    #[test]
    fn saves_gateway_thread_episodic_settings_in_gateway_settings_file() {
        let temp_dir = unique_temp_dir();
        fs::create_dir_all(&temp_dir).expect("create temp dir");
        let path = temp_dir.join("gateway-settings.toml");
        let mut settings = load_or_create_gateway_settings(&path, 1, "gateway-settings.toml")
            .expect("settings should be created");

        settings.set_thread_episodic_settings(super::GatewayThreadEpisodicSettings {
            enabled: true,
            indexing_enabled: false,
            recall_enabled: false,
            default_prompt_chars: 1200,
            max_prompt_chars: 4800,
            max_hit_chars: 600,
            default_max_candidates: 12,
            max_candidate_work: 24,
            min_relevancy: 0.45,
            min_results: 2,
            snippet_chars: 240,
            index_batch_limit: 4,
            retry_base_delay_secs: 12,
            retry_max_delay_secs: 120,
            max_attempts: 3,
            vector_search: pioneer_config::GatewayThreadEpisodicVectorSearchConfig::default(),
        });
        save_gateway_settings(&path, &settings).expect("settings should save");

        let content = fs::read_to_string(&path).expect("read settings");
        assert!(content.contains("[thread_episodic]"));
        assert!(content.contains("indexing_enabled = false"));
        assert!(content.contains("recall_enabled = false"));
        assert!(content.contains("default_prompt_chars = 1200"));
        assert!(content.contains("min_relevancy = 0.45"));
        assert!(!content.contains("capsules_dir"));
        assert!(!content.contains("thread_episodic/"));

        let _ = fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn partial_gateway_thread_episodic_update_saves_enabled_without_hidden_fields() {
        let temp_dir = unique_temp_dir();
        fs::create_dir_all(&temp_dir).expect("create temp dir");
        let path = temp_dir.join("gateway-settings.toml");
        let mut settings = load_or_create_gateway_settings(&path, 1, "gateway-settings.toml")
            .expect("settings should be created");

        let changes = settings
            .apply_protocol_update(pioneer_protocol::GatewaySettingsUpdate {
                thread_episodic: Some(
                    pioneer_protocol::GatewayThreadEpisodicSettingsUpdate::enabled(false),
                ),
                ..pioneer_protocol::GatewaySettingsUpdate::default()
            })
            .expect("settings update should apply");
        assert!(changes.thread_episodic);
        save_gateway_settings(&path, &settings).expect("settings should save");

        let content = fs::read_to_string(&path).expect("read settings");
        assert!(content.contains("[thread_episodic]"));
        assert!(content.contains("enabled = false"));
        assert!(!content.contains("indexing_enabled"));
        assert!(!content.contains("recall_enabled"));

        let _ = fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn gateway_thread_episodic_snapshot_exposes_vector_status_without_key_values() {
        let settings = toml::from_str::<super::GatewaySettings>(
            r#"
version = 1

[secrets]
backend = "keystore"
"#,
        )
        .expect("gateway settings should parse");
        let mut config = gateway_config_with_keepawake(false);
        config.thread_episodic.vector_search.enabled = true;
        config.thread_episodic.vector_search.provider =
            Some(pioneer_config::GatewayThreadEpisodicVectorProviderConfig::OpenRouter);
        config.thread_episodic.vector_search.model =
            Some("openai/text-embedding-3-small".to_owned());

        let snapshot = settings.snapshot(&config);

        assert!(snapshot.thread_episodic.vector_search.enabled);
        assert_eq!(
            snapshot.thread_episodic.vector_search.provider,
            Some(pioneer_protocol::GatewayThreadEpisodicVectorProvider::OpenRouter)
        );
        assert_eq!(
            snapshot.thread_episodic.vector_search.model.as_deref(),
            Some("openai/text-embedding-3-small")
        );
        assert_eq!(
            snapshot.thread_episodic.vector_search.embedding_dimension,
            Some(1536)
        );
        assert!(snapshot.thread_episodic.vector_search.provider_key.required);
        assert!(!snapshot.thread_episodic.vector_search.provider_key.present);
        assert_eq!(
            snapshot.thread_episodic.vector_search.refill_status,
            pioneer_protocol::GatewayThreadEpisodicVectorRefillStatus::Required
        );

        let serialized = serde_json::to_string(&snapshot).expect("snapshot serializes");
        assert!(serialized.contains("provider_key"));
        assert!(!serialized.contains("api_key"));
        assert!(!serialized.contains("sk-"));
    }

    #[test]
    fn gateway_thread_episodic_protocol_update_applies_vector_settings_without_secrets() {
        let mut settings = toml::from_str::<super::GatewaySettings>(
            r#"
version = 1

[secrets]
backend = "keystore"
"#,
        )
        .expect("gateway settings should parse");

        let changes = settings
            .apply_protocol_update_for_workspace(
                pioneer_protocol::GatewaySettingsUpdate {
                    thread_episodic: Some(pioneer_protocol::GatewayThreadEpisodicSettingsUpdate {
                        vector_search: Some(
                            pioneer_protocol::GatewayThreadEpisodicVectorSearchSettingsUpdate {
                                enabled: Some(true),
                                provider: Some(Some(
                                    pioneer_protocol::GatewayThreadEpisodicVectorProvider::Local,
                                )),
                                model: Some(Some("bge-base-en-v1.5".to_owned())),
                                local_model: Some(Some("bge-base-en-v1.5".to_owned())),
                                embedding_normalized: Some(true),
                                use_search_instructions: None,
                            },
                        ),
                        ..pioneer_protocol::GatewayThreadEpisodicSettingsUpdate::default()
                    }),
                    ..pioneer_protocol::GatewaySettingsUpdate::default()
                },
                Some("workspace_a"),
            )
            .expect("vector settings update should apply");

        assert!(changes.thread_episodic);
        let config = gateway_config_with_keepawake(false);
        let snapshot = settings.snapshot_with_remote_access_status_for_workspace(
            &config,
            Some("workspace_a"),
            false,
            pioneer_protocol::GatewayRemoteAccessStatusSnapshot::default(),
        );
        let mapped = pioneer_config::GatewayThreadEpisodicVectorSearchConfig::from(
            crate::settings::GatewayThreadEpisodicSettings::from_protocol(snapshot.thread_episodic)
                .vector_search,
        );
        assert!(mapped.enabled);
        assert_eq!(
            mapped.provider,
            Some(pioneer_config::GatewayThreadEpisodicVectorProviderConfig::Local)
        );
        assert_eq!(mapped.model.as_deref(), Some("bge-base-en-v1.5"));
        assert_eq!(mapped.local_model.as_deref(), Some("bge-base-en-v1.5"));

        let serialized = toml::to_string(&settings).expect("settings should serialize");
        assert!(serialized.contains("[workspaces.workspace_a.thread_episodic.vector_search]"));
        assert!(serialized.contains("provider = \"local\""));
        assert!(!serialized.contains("api_key"));
        assert!(!serialized.contains("sk-"));
    }

    #[test]
    fn gateway_thread_episodic_workspace_vector_update_is_workspace_scoped() {
        let mut settings = toml::from_str::<super::GatewaySettings>(
            r#"
version = 1

[secrets]
backend = "keystore"
"#,
        )
        .expect("gateway settings should parse");

        let update = pioneer_protocol::GatewaySettingsUpdate {
            thread_episodic: Some(pioneer_protocol::GatewayThreadEpisodicSettingsUpdate {
                vector_search: Some(
                    pioneer_protocol::GatewayThreadEpisodicVectorSearchSettingsUpdate {
                        enabled: Some(true),
                        provider: Some(Some(
                            pioneer_protocol::GatewayThreadEpisodicVectorProvider::OpenRouter,
                        )),
                        model: Some(Some("openai/text-embedding-3-small".to_owned())),
                        local_model: Some(None),
                        embedding_normalized: Some(true),
                        use_search_instructions: None,
                    },
                ),
                ..pioneer_protocol::GatewayThreadEpisodicSettingsUpdate::default()
            }),
            ..pioneer_protocol::GatewaySettingsUpdate::default()
        };
        let changes = settings
            .apply_protocol_update_for_workspace(update, Some("workspace_a"))
            .expect("workspace vector settings update should apply");

        assert!(changes.thread_episodic);
        assert!(changes.thread_episodic_vector_projection_changed);
        assert_eq!(
            changes
                .thread_episodic_vector_projection_workspace_id
                .as_deref(),
            Some("workspace_a")
        );

        let global = settings.apply_to_gateway_thread_episodic_config(
            pioneer_config::GatewayThreadEpisodicConfig::default(),
        );
        assert!(!global.vector_search.enabled);

        let config = gateway_config_with_keepawake(false);
        let workspace_a = settings.snapshot_with_remote_access_status_for_workspace(
            &config,
            Some("workspace_a"),
            false,
            pioneer_protocol::GatewayRemoteAccessStatusSnapshot::default(),
        );
        let workspace_b = settings.snapshot_with_remote_access_status_for_workspace(
            &config,
            Some("workspace_b"),
            false,
            pioneer_protocol::GatewayRemoteAccessStatusSnapshot::default(),
        );

        assert!(workspace_a.thread_episodic.vector_search.enabled);
        assert_eq!(
            workspace_a.thread_episodic.vector_search.provider,
            Some(pioneer_protocol::GatewayThreadEpisodicVectorProvider::OpenRouter)
        );
        assert_eq!(
            workspace_a.thread_episodic.vector_search.model.as_deref(),
            Some("openai/text-embedding-3-small")
        );
        assert!(!workspace_b.thread_episodic.vector_search.enabled);
        let workspace_configs = settings.workspace_thread_episodic_vector_search_configs();
        assert_eq!(workspace_configs.len(), 1);
        assert!(workspace_configs.contains_key("workspace_a"));
    }

    #[test]
    fn discovered_relay_base_url_survives_settings_reload_and_is_cleared_on_reconfiguration() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("gateway-settings.toml");
        let mut settings =
            load_or_create_gateway_settings(&path, 1, "gateway-settings.toml").unwrap();
        let base =
            pioneer_protocol::GatewayBaseUrl::parse_presentation("https://relay.example/pioneer")
                .unwrap();
        assert!(settings.set_remote_access_public_base_url(Some(base.clone())));
        assert!(!settings.set_remote_access_public_base_url(Some(base.clone())));
        save_gateway_settings(&path, &settings).unwrap();
        let persisted = fs::read_to_string(&path).unwrap();
        assert!(persisted.contains("public_base_url = \"https://relay.example/pioneer/\""));
        let settings = load_or_create_gateway_settings(&path, 1, "gateway-settings.toml").unwrap();
        assert_eq!(settings.remote_access.public_base_url.as_ref(), Some(&base));
        for update in [
            pioneer_protocol::GatewayRemoteAccessSettingsUpdate {
                key: Some("replacement-key".into()),
                ..Default::default()
            },
            pioneer_protocol::GatewayRemoteAccessSettingsUpdate {
                clear_key: Some(true),
                ..Default::default()
            },
            pioneer_protocol::GatewayRemoteAccessSettingsUpdate {
                enabled: Some(false),
                ..Default::default()
            },
            pioneer_protocol::GatewayRemoteAccessSettingsUpdate {
                server: Some("another-relay:2333".into()),
                ..Default::default()
            },
        ] {
            let mut reconfigured = settings.clone();
            reconfigured
                .apply_protocol_update(pioneer_protocol::GatewaySettingsUpdate {
                    remote_access: Some(update),
                    ..Default::default()
                })
                .unwrap();
            save_gateway_settings(&path, &reconfigured).unwrap();
            let reloaded =
                load_or_create_gateway_settings(&path, 1, "gateway-settings.toml").unwrap();
            assert!(reloaded.remote_access.public_base_url.is_none());
        }
    }

    #[test]
    fn gateway_remote_access_update_keeps_key_out_of_settings_file() {
        let temp_dir = unique_temp_dir();
        fs::create_dir_all(&temp_dir).expect("create temp dir");
        let path = temp_dir.join("gateway-settings.toml");
        let mut settings = load_or_create_gateway_settings(&path, 1, "gateway-settings.toml")
            .expect("settings should be created");

        let changes = settings
            .apply_protocol_update(pioneer_protocol::GatewaySettingsUpdate {
                remote_access: Some(pioneer_protocol::GatewayRemoteAccessSettingsUpdate {
                    enabled: Some(true),
                    server: None,
                    key: Some(" tunnel-token ".to_owned()),
                    clear_key: None,
                }),
                ..pioneer_protocol::GatewaySettingsUpdate::default()
            })
            .expect("remote access settings should apply");

        assert!(changes.remote_access.changed);
        assert_eq!(changes.remote_access.secret_ref, "remote_access");
        assert_eq!(changes.remote_access.key.as_deref(), Some("tunnel-token"));

        let snapshot = settings.snapshot_with_remote_access_status(
            &gateway_config_with_keepawake(false),
            true,
            pioneer_protocol::GatewayRemoteAccessStatusSnapshot::default(),
        );
        assert!(snapshot.remote_access.enabled);
        assert_eq!(
            snapshot.remote_access.server.as_deref(),
            Some("relay-eu-west-1.getpioneer.dev:2333")
        );
        assert!(snapshot.remote_access.has_key);

        save_gateway_settings(&path, &settings).expect("settings should save");
        let content = fs::read_to_string(&path).expect("read settings");
        assert!(content.contains("[remote_access]"));
        assert!(content.contains("enabled = true"));
        assert!(!content.contains("server = "));
        assert!(!content.contains("tunnel-token"));

        let _ = fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn gateway_settings_cli_runtimes_override_gateway_config_and_save_cleanly() {
        let temp_dir = unique_temp_dir();
        fs::create_dir_all(&temp_dir).expect("create temp dir");
        let path = temp_dir.join("gateway-settings.toml");
        let mut settings = load_or_create_gateway_settings(&path, 1, "gateway-settings.toml")
            .expect("settings should be created");

        let changes = settings
            .apply_protocol_update(pioneer_protocol::GatewaySettingsUpdate {
                cli_runtimes: Some(pioneer_protocol::GatewayCliRuntimeSettings {
                    instances: vec![
                        pioneer_protocol::GatewayCliRuntimeInstanceSettings {
                            enabled_automatically: false,
                            compaction_model: None,
                            id: "Codex Personal".to_owned(),
                            kind: pioneer_protocol::CLIAgentRuntimeKind::Codex,
                            display_name: "Codex Personal".to_owned(),
                            nickname: "codex-personal".to_owned(),
                            enabled: true,
                            binary_path: "codex".to_owned(),
                            home_path: "~/.codex".to_owned(),
                            shadow_home_path: None,
                        },
                        pioneer_protocol::GatewayCliRuntimeInstanceSettings {
                            enabled_automatically: false,
                            compaction_model: None,
                            id: "codex_work".to_owned(),
                            kind: pioneer_protocol::CLIAgentRuntimeKind::Codex,
                            display_name: "Codex Work".to_owned(),
                            nickname: "codex-work".to_owned(),
                            enabled: false,
                            binary_path: "/opt/homebrew/bin/codex".to_owned(),
                            home_path: "~/.codex-work".to_owned(),
                            shadow_home_path: Some("~/.pioneer/codex-work".to_owned()),
                        },
                    ],
                }),
                ..pioneer_protocol::GatewaySettingsUpdate::default()
            })
            .expect("CLI runtime settings should apply");
        assert!(changes.cli_runtimes);

        let applied = settings.apply_to_gateway_config(gateway_config_with_keepawake(false));
        assert!(!applied.cli_agent_runtime.enabled);
        let instances = applied.effective_cli_agent_runtime_instances();
        assert_eq!(instances.len(), 2);
        assert_eq!(instances[0].id, "codex_personal");
        assert_eq!(instances[0].display_name, "Codex Personal");
        assert_eq!(instances[1].id, "codex_work");
        assert!(!instances[1].enabled);

        let snapshot = settings.snapshot(&gateway_config_with_keepawake(false));
        assert_eq!(snapshot.cli_runtimes.instances.len(), 2);
        assert_eq!(snapshot.cli_runtimes.instances[0].id, "codex_personal");

        save_gateway_settings(&path, &settings).expect("settings should save");
        let content = fs::read_to_string(&path).expect("read settings");
        assert!(content.contains("[[cli_runtimes.instances]]"));
        assert!(content.contains("id = \"codex_personal\""));
        assert!(content.contains("display_name = \"Codex Work\""));
        assert!(!content.contains("startup_probe_timeout_ms"));
        assert!(!content.contains("request_timeout_ms"));

        let _ = fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn gateway_settings_cli_runtimes_empty_override_disables_global_fallback() {
        let mut settings = toml::from_str::<super::GatewaySettings>(
            r#"
version = 1

[secrets]
backend = "keystore"

[cli_runtimes]
"#,
        )
        .expect("gateway settings should parse");
        let mut config = gateway_config_with_keepawake(false);
        config.cli_agent_runtime.enabled = true;
        assert_eq!(
            config.effective_cli_agent_runtime_instances().len(),
            3 + pioneer_protocol::AcpAgent::all().len()
        );

        let snapshot = settings.snapshot(&config);
        assert!(snapshot.cli_runtimes.instances.is_empty());
        let applied = settings.apply_to_gateway_config(config);
        assert!(applied.effective_cli_agent_runtime_instances().is_empty());

        let changes = settings
            .apply_protocol_update(pioneer_protocol::GatewaySettingsUpdate {
                cli_runtimes: Some(pioneer_protocol::GatewayCliRuntimeSettings {
                    instances: Vec::new(),
                }),
                ..pioneer_protocol::GatewaySettingsUpdate::default()
            })
            .expect("empty CLI runtime settings should apply");
        assert!(changes.cli_runtimes);
    }

    #[test]
    fn gateway_settings_without_cli_runtimes_exposes_default_cli_runtimes() {
        let settings = toml::from_str::<super::GatewaySettings>(
            r#"
version = 1

[secrets]
backend = "keystore"
"#,
        )
        .expect("gateway settings should parse");

        let config = gateway_config_with_keepawake(false);
        assert!(config.effective_cli_agent_runtime_instances().is_empty());

        let snapshot = settings.snapshot(&config);
        assert_eq!(
            snapshot.cli_runtimes.instances.len(),
            3 + pioneer_protocol::AcpAgent::all().len()
        );
        assert_eq!(snapshot.cli_runtimes.instances[0].id, "codex");
        assert_eq!(snapshot.cli_runtimes.instances[1].id, "claude");
        let applied = settings.apply_to_gateway_config(config);
        let instances = applied.effective_cli_agent_runtime_instances();
        assert_eq!(instances.len(), snapshot.cli_runtimes.instances.len());
        for (row, instance) in snapshot.cli_runtimes.instances.iter().zip(instances) {
            assert!(row.enabled_automatically);
            assert_eq!(row.id, instance.id);
            assert_eq!(
                row.enabled,
                pioneer_config::cli_runtime_binary_installed(&instance.binary_path)
            );
            assert_eq!(row.enabled, instance.enabled);
        }
    }

    #[test]
    fn installation_controls_automatic_providers_and_preserves_explicit_switches() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("settings.toml");
        let binary = temp
            .path()
            .join(format!("agent{}", std::env::consts::EXE_SUFFIX));
        let config = gateway_config_with_keepawake(false);
        let mut settings = load_or_create_gateway_settings(&path, 1, "settings.toml").unwrap();
        let mut runtimes = settings.effective_cli_runtime_settings(&config);
        for row in &mut runtimes.instances {
            row.binary_path = binary.to_str().unwrap().to_owned();
        }
        let update = |rows| pioneer_protocol::GatewaySettingsUpdate {
            cli_runtimes: Some(rows),
            ..Default::default()
        };
        settings
            .apply_protocol_update(update(runtimes.clone()))
            .unwrap();
        let read = |settings: &super::GatewaySettings| {
            settings.effective_cli_runtime_settings(&config).instances
        };
        assert!(
            read(&settings)
                .iter()
                .all(|row| !row.enabled && row.enabled_automatically)
        );

        // Use the same synthetic executable for all built-in CLI and ACP providers.
        let install = || {
            fs::write(&binary, b"fixture").unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&binary, fs::Permissions::from_mode(0o755)).unwrap();
            }
        };
        install();
        assert!(
            read(&settings)
                .iter()
                .all(|row| row.enabled && row.enabled_automatically)
        );
        let stale = runtimes.clone();
        for (row, enabled) in runtimes.instances.iter_mut().zip([false, true]) {
            row.enabled_automatically = false;
            row.enabled = enabled;
        }
        let off = runtimes.instances[0].id.clone();
        let on = runtimes.instances[1].id.clone();
        settings.apply_protocol_update(update(runtimes)).unwrap();
        settings.apply_protocol_update(update(stale)).unwrap();
        save_gateway_settings(&path, &settings).unwrap();
        let settings = load_or_create_gateway_settings(&path, 1, "settings.toml").unwrap();
        fs::remove_file(&binary).unwrap();
        for installed in [false, true] {
            if installed {
                install();
            }
            for row in read(&settings) {
                assert_eq!(row.enabled_automatically, row.id != off && row.id != on);
                assert_eq!(
                    row.enabled,
                    if row.enabled_automatically {
                        installed
                    } else {
                        row.id == on
                    }
                );
            }
        }
    }

    #[test]
    fn gateway_settings_preserves_custom_codex_display_name() {
        let temp_dir = unique_temp_dir();
        fs::create_dir_all(&temp_dir).expect("create temp dir");
        let path = temp_dir.join("gateway-settings.toml");
        fs::write(
            &path,
            r#"
version = 1

[secrets]
backend = "keystore"

[[cli_runtimes.instances]]
id = "codex"
kind = "codex"
display_name = "Codex"
enabled = true
binary_path = "codex"
home_path = "~/.codex"

[[cli_runtimes.instances]]
id = "codex_work"
kind = "codex"
display_name = "Codex Work"
enabled = true
binary_path = "codex"
home_path = "~/.codex-work"
"#,
        )
        .expect("write settings");

        let settings = load_or_create_gateway_settings(&path, 1, "gateway-settings.toml")
            .expect("settings should load without rewriting the custom display name");
        let snapshot = settings.snapshot(&gateway_config_with_keepawake(false));

        let codex = snapshot
            .cli_runtimes
            .instances
            .iter()
            .find(|instance| instance.id == "codex")
            .expect("Codex runtime should exist");
        assert_eq!(codex.display_name, "Codex");
        let codex_work = snapshot
            .cli_runtimes
            .instances
            .iter()
            .find(|instance| instance.id == "codex_work")
            .expect("custom Codex CLI runtime should exist");
        assert_eq!(codex_work.display_name, "Codex Work");

        save_gateway_settings(&path, &settings)
            .expect("settings should save without rewriting the custom display name");
        let content = fs::read_to_string(&path).expect("read settings");
        assert!(content.contains("display_name = \"Codex\""));
        assert!(content.contains("display_name = \"Codex Work\""));

        let _ = fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn gateway_settings_migrates_default_claude_cli_runtime_instance() {
        let temp_dir = unique_temp_dir();
        fs::create_dir_all(&temp_dir).expect("create temp dir");
        let path = temp_dir.join("gateway-settings.toml");
        fs::write(
            &path,
            r#"
version = 1

[secrets]
backend = "keystore"

[[cli_runtimes.instances]]
id = "codex"
kind = "codex"
display_name = "Codex"
enabled = true
binary_path = "codex"
home_path = "~/.codex"
"#,
        )
        .expect("write settings");

        let settings = load_or_create_gateway_settings(&path, 1, "gateway-settings.toml")
            .expect("settings should load and migrate");
        let snapshot = settings.snapshot(&gateway_config_with_keepawake(false));

        assert_eq!(
            snapshot.cli_runtimes.instances.len(),
            3 + pioneer_protocol::AcpAgent::all().len()
        );
        let codex = snapshot
            .cli_runtimes
            .instances
            .iter()
            .find(|instance| instance.id == "codex")
            .expect("Codex runtime should remain configured");
        assert_eq!(codex.display_name, "Codex");
        let claude = snapshot
            .cli_runtimes
            .instances
            .iter()
            .find(|instance| instance.id == "claude")
            .expect("default Claude CLI runtime should be migrated");
        assert!(
            snapshot
                .cli_runtimes
                .instances
                .iter()
                .any(|i| i.id == "opencode")
        );
        assert_eq!(claude.display_name, "Claude CLI");
        assert!(claude.enabled_automatically);
        assert_eq!(
            claude.enabled,
            pioneer_config::cli_runtime_binary_installed("claude")
        );

        let content = fs::read_to_string(&path).expect("read migrated settings");
        assert!(content.contains("id = \"codex\""));
        assert!(content.contains("id = \"claude\""));
        assert!(content.contains("display_name = \"Codex\""));
        assert!(content.contains("display_name = \"Claude CLI\""));
        assert!(content.contains("binary_path = \"claude\""));
        assert!(content.contains("home_path = \"~/.claude\""));

        let _ = fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn registry_upgrade_fills_an_authoritative_pre_acp_list_once() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("gateway-settings.toml");
        let mut settings =
            load_or_create_gateway_settings(&path, 1, "gateway-settings.toml").unwrap();
        let mut old = super::GatewayCliRuntimeSettingsOverride::default_supported().unwrap();
        old.instances
            .retain(|row| matches!(row.id.as_str(), "codex" | "claude" | "opencode"));
        old.instances.sort_by(|a, b| a.id.cmp(&b.id));
        for row in &mut old.instances {
            row.enabled = Some(row.id == "codex");
        }
        old.acp_registry_version = 0;
        assert!(old.instances_authoritative);
        settings.cli_runtimes = Some(old.clone());
        save_gateway_settings(&path, &settings).unwrap();

        let migrated = load_or_create_gateway_settings(&path, 1, "gateway-settings.toml").unwrap();
        assert!(migrated.migrated);
        let stored = migrated.cli_runtimes.as_ref().unwrap();
        assert_eq!(
            stored.acp_registry_version,
            pioneer_protocol::AcpAgent::catalog_version()
        );
        assert_eq!(&stored.instances[..3], &old.instances);
        let effective =
            migrated.effective_cli_runtime_settings(&gateway_config_with_keepawake(false));
        assert_eq!(
            effective.instances.len(),
            3 + pioneer_protocol::AcpAgent::all().len()
        );
        for agent in pioneer_protocol::AcpAgent::all() {
            assert!(
                effective
                    .instances
                    .iter()
                    .any(|row| row.id == agent.id() && row.enabled_automatically),
                "missing automatic ACP profile for {}",
                agent.id()
            );
        }
        let saved = super::read_gateway_settings(&path, 1).unwrap();
        assert!(!saved.migrated);
        assert_eq!(saved.cli_runtimes, migrated.cli_runtimes);
    }

    #[test]
    fn registry_upgrade_accepts_four_profiles_without_claude_and_keeps_custom_agents() {
        let mut old = super::GatewayCliRuntimeSettingsOverride::default_supported().unwrap();
        old.acp_registry_version = 0;
        old.instances
            .retain(|row| matches!(row.id.as_str(), "codex" | "opencode" | "grok" | "gemini"));
        assert_eq!(old.instances.len(), 4);
        let grok = old
            .instances
            .iter_mut()
            .find(|row| row.id == "grok")
            .unwrap();
        grok.id = "grok_work".into();
        grok.nickname = "grok-work".into();
        grok.display_name = "Grok Work".into();
        grok.binary_path = "/opt/bin/grok".into();
        grok.enabled = Some(false);
        let mut settings: super::GatewaySettings =
            toml::from_str("version = 1\n[secrets]\nbackend = \"keystore\"\n").unwrap();
        settings.cli_runtimes = Some(old.clone());

        let migrated: super::GatewaySettings =
            toml::from_str(&toml::to_string(&settings).unwrap()).unwrap();
        assert!(migrated.migrated);
        let rows = migrated.cli_runtimes.unwrap().instances;
        assert_eq!(&rows[..old.instances.len()], &old.instances);
        assert_eq!(rows.len(), 2 + pioneer_protocol::AcpAgent::all().len());
        assert!(
            !rows
                .iter()
                .any(|row| matches!(row.id.as_str(), "grok" | "claude"))
        );
        assert_eq!(rows.iter().filter(|row| row.id == "gemini").count(), 1);
    }

    #[test]
    fn registry_expansion_keeps_explicit_choices_and_never_resurrects_removed_agents() {
        let mut old = super::GatewayCliRuntimeSettingsOverride::default_supported().unwrap();
        old.instances.truncate(6);
        old.instances[3].enabled = Some(false);
        old.instances[4].enabled = Some(true);
        old.instances[5].home_path = "~/cursor-work".into();
        old.acp_registry_version = 0;
        let mut settings: super::GatewaySettings =
            toml::from_str("version = 1\n[secrets]\nbackend = \"keystore\"\n").unwrap();
        settings.cli_runtimes = Some(old.clone());
        let reload = |settings: &super::GatewaySettings| {
            toml::from_str::<super::GatewaySettings>(&toml::to_string(settings).unwrap()).unwrap()
        };
        let mut migrated = reload(&settings);
        assert!(migrated.migrated);
        let rows = &mut migrated.cli_runtimes.as_mut().unwrap().instances;
        assert_eq!(&rows[..6], &old.instances);
        assert_eq!(rows.len(), 3 + pioneer_protocol::AcpAgent::all().len());
        assert!(rows[6..].iter().all(|row| row.enabled.is_none()));
        rows.truncate(6);
        let saved = reload(&migrated);
        assert!(!saved.migrated);
        assert_eq!(saved.cli_runtimes.unwrap().instances, old.instances);
    }

    #[test]
    fn gateway_settings_migrates_legacy_defaults_but_preserves_an_explicit_three_provider_list() {
        use pioneer_protocol::{GatewayCliRuntimeSettings, GatewaySettingsUpdate};

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("gateway-settings.toml");
        let mut settings =
            load_or_create_gateway_settings(&path, 1, "gateway-settings.toml").unwrap();
        let mut original_defaults = GatewayCliRuntimeSettings::default();
        original_defaults
            .instances
            .retain(|instance| matches!(instance.id.as_str(), "codex" | "claude" | "opencode"));
        // The legacy settings GET derived its order from the instance map.
        original_defaults
            .instances
            .sort_by(|first, second| first.id.cmp(&second.id));
        let update = || GatewaySettingsUpdate {
            cli_runtimes: Some(original_defaults.clone()),
            ..Default::default()
        };

        settings.apply_protocol_update(update()).unwrap();
        let mut legacy: toml::Value = toml::from_str(&toml::to_string(&settings).unwrap()).unwrap();
        let cli = legacy
            .get_mut("cli_runtimes")
            .unwrap()
            .as_table_mut()
            .unwrap();
        assert!(cli.remove("instances_authoritative").is_some());
        assert!(cli.remove("acp_registry_version").is_some());
        fs::write(&path, toml::to_string(&legacy).unwrap()).unwrap();

        let config = gateway_config_with_keepawake(false);
        let mut migrated =
            load_or_create_gateway_settings(&path, 1, "gateway-settings.toml").unwrap();
        assert!(migrated.migrated);
        assert!(!super::read_gateway_settings(&path, 1).unwrap().migrated);
        let effective = migrated.effective_cli_runtime_settings(&config);
        assert_eq!(
            effective.instances.len(),
            3 + pioneer_protocol::AcpAgent::all().len()
        );
        assert!(
            effective
                .instances
                .iter()
                .any(|instance| instance.id == "antigravity" && instance.enabled_automatically)
        );

        migrated.apply_protocol_update(update()).unwrap();
        save_gateway_settings(&path, &migrated).unwrap();
        let saved = fs::read_to_string(&path).unwrap();
        let reloaded = load_or_create_gateway_settings(&path, 1, "gateway-settings.toml").unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), saved);
        assert!(!reloaded.migrated);
        assert_eq!(
            reloaded.effective_cli_runtime_settings(&config),
            original_defaults
        );
    }

    #[test]
    fn gateway_settings_does_not_add_default_claude_to_custom_cli_runtime_list() {
        let temp_dir = unique_temp_dir();
        fs::create_dir_all(&temp_dir).expect("create temp dir");
        let path = temp_dir.join("gateway-settings.toml");
        fs::write(
            &path,
            r#"
version = 1

[secrets]
backend = "keystore"

[[cli_runtimes.instances]]
id = "codex_work"
kind = "codex"
display_name = "Codex Work"
enabled = true
binary_path = "codex"
home_path = "~/.codex"
"#,
        )
        .expect("write settings");

        let settings = load_or_create_gateway_settings(&path, 1, "gateway-settings.toml")
            .expect("settings should load without default Claude migration");
        let snapshot = settings.snapshot(&gateway_config_with_keepawake(false));

        // A custom native profile still receives new ACP agents, without
        // recreating any of the built-in native profiles.
        let mut native = snapshot
            .cli_runtimes
            .instances
            .iter()
            .filter(|row| row.kind != pioneer_protocol::CLIAgentRuntimeKind::Acp);
        assert_eq!(native.next().unwrap().id, "codex_work");
        assert!(native.next().is_none());
        assert_eq!(
            snapshot.cli_runtimes.instances.len(),
            1 + pioneer_protocol::AcpAgent::all().len()
        );
        let content = fs::read_to_string(&path).expect("read settings");
        assert!(!content.contains("id = \"claude\""));

        let _ = fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn gateway_settings_cli_runtimes_reject_duplicate_names_and_invalid_paths() {
        let mut settings = toml::from_str::<super::GatewaySettings>(
            r#"
version = 1

[secrets]
backend = "keystore"
"#,
        )
        .expect("gateway settings should parse");

        let duplicate = settings
            .apply_protocol_update(pioneer_protocol::GatewaySettingsUpdate {
                cli_runtimes: Some(pioneer_protocol::GatewayCliRuntimeSettings {
                    instances: vec![
                        pioneer_protocol::GatewayCliRuntimeInstanceSettings {
                            enabled_automatically: false,
                            compaction_model: None,
                            id: "codex_one".to_owned(),
                            kind: pioneer_protocol::CLIAgentRuntimeKind::Codex,
                            display_name: "Codex CLI".to_owned(),
                            nickname: "codex-one".to_owned(),
                            enabled: true,
                            binary_path: "codex".to_owned(),
                            home_path: "~/.codex".to_owned(),
                            shadow_home_path: None,
                        },
                        pioneer_protocol::GatewayCliRuntimeInstanceSettings {
                            enabled_automatically: false,
                            compaction_model: None,
                            id: "codex_two".to_owned(),
                            kind: pioneer_protocol::CLIAgentRuntimeKind::Codex,
                            display_name: "codex cli".to_owned(),
                            nickname: "codex-two".to_owned(),
                            enabled: true,
                            binary_path: "codex".to_owned(),
                            home_path: "~/.codex-two".to_owned(),
                            shadow_home_path: None,
                        },
                    ],
                }),
                ..pioneer_protocol::GatewaySettingsUpdate::default()
            })
            .expect_err("duplicate display names should be rejected");
        assert!(format!("{duplicate:#}").contains("duplicate CLI runtime display name"));

        let duplicate_nickname = settings
            .apply_protocol_update(pioneer_protocol::GatewaySettingsUpdate {
                cli_runtimes: Some(pioneer_protocol::GatewayCliRuntimeSettings {
                    instances: vec![
                        pioneer_protocol::GatewayCliRuntimeInstanceSettings {
                            enabled_automatically: false,
                            compaction_model: None,
                            id: "codex_one".to_owned(),
                            kind: pioneer_protocol::CLIAgentRuntimeKind::Codex,
                            display_name: "Codex One".to_owned(),
                            nickname: "reviewer".to_owned(),
                            enabled: true,
                            binary_path: "codex".to_owned(),
                            home_path: "~/.codex".to_owned(),
                            shadow_home_path: None,
                        },
                        pioneer_protocol::GatewayCliRuntimeInstanceSettings {
                            enabled_automatically: false,
                            compaction_model: None,
                            id: "codex_two".to_owned(),
                            kind: pioneer_protocol::CLIAgentRuntimeKind::Codex,
                            display_name: "Codex Two".to_owned(),
                            nickname: "REVIEWER".to_owned(),
                            enabled: true,
                            binary_path: "codex".to_owned(),
                            home_path: "~/.codex-two".to_owned(),
                            shadow_home_path: None,
                        },
                    ],
                }),
                ..pioneer_protocol::GatewaySettingsUpdate::default()
            })
            .expect_err("duplicate nicknames should be rejected");
        assert!(format!("{duplicate_nickname:#}").contains("duplicate CLI runtime nickname"));

        let invalid_path = settings
            .apply_protocol_update(pioneer_protocol::GatewaySettingsUpdate {
                cli_runtimes: Some(pioneer_protocol::GatewayCliRuntimeSettings {
                    instances: vec![pioneer_protocol::GatewayCliRuntimeInstanceSettings {
                        enabled_automatically: false,
                        compaction_model: None,
                        id: "codex_bad".to_owned(),
                        kind: pioneer_protocol::CLIAgentRuntimeKind::Codex,
                        display_name: "Codex Bad".to_owned(),
                        nickname: "codex-bad".to_owned(),
                        enabled: true,
                        binary_path: "codex\nbad".to_owned(),
                        home_path: "~/.codex".to_owned(),
                        shadow_home_path: None,
                    }],
                }),
                ..pioneer_protocol::GatewaySettingsUpdate::default()
            })
            .expect_err("invalid path should be rejected");
        assert!(format!("{invalid_path:#}").contains("binary_path"));
    }

    #[test]
    fn retired_recall_settings_are_removed_without_losing_current_settings() {
        let temp_dir = unique_temp_dir();
        fs::create_dir_all(&temp_dir).expect("create temp dir");
        let path = temp_dir.join("gateway-settings.toml");
        let legacy = r#"
version = 1
[secrets]
backend = "keystore"
[general]
keepawake = true
preflight_model = { source = "custom", model_provider = "old", model = "planner" }
[memory]
enabled = true
deterministic_recall_enabled = true
active_recall_enabled = true
active_recall_model = "thread"
proactive_writes_model = { source = "custom", model_provider = "current", model = "extractor" }
"#;
        fs::write(&path, legacy).expect("write legacy settings");
        let settings = load_or_create_gateway_settings(&path, 1, "gateway-settings.toml")
            .expect("load legacy settings");
        assert!(
            settings
                .effective_general_settings(&gateway_config_with_keepawake(false))
                .keepawake
        );
        let memory = settings.apply_to_gateway_memory_config(GatewayMemoryConfig::default());
        assert_eq!(
            memory.proactive_writes_model,
            GatewayMemoryModelSelectionConfig::custom("current", "extractor")
        );
        let rewritten = fs::read_to_string(&path).expect("read migrated file");
        for retired in [
            "preflight_model",
            "deterministic_recall_enabled",
            "active_recall_enabled",
            "active_recall_model",
        ] {
            assert!(!rewritten.contains(retired));
        }
        let restored =
            toml::from_str::<super::GatewaySettings>(&rewritten).expect("read current format");
        assert_eq!(
            restored.apply_to_gateway_memory_config(GatewayMemoryConfig::default()),
            memory
        );
        for unknown in [
            legacy.replace(
                "keepawake = true",
                "keepawake = true\nunknown_general = true",
            ),
            legacy.replace(
                "enabled = true\ndeterministic",
                "unknown_memory = true\nenabled = true\ndeterministic",
            ),
        ] {
            assert!(toml::from_str::<super::GatewaySettings>(&unknown).is_err());
        }
        let _ = fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn gateway_settings_file_rejects_unsupported_and_removed_configuration() {
        for (case, content, write_message, rejection_message, expected_error) in [
            (
                "rejects_gateway_settings_with_unsupported_version",
                r#"
            version = 2

            [secrets]
            backend = "keystore"
            "#,
                "write unsupported-version settings",
                "unsupported settings version should be rejected",
                "unsupported gateway settings version",
            ),
            (
                "rejects_gateway_settings_with_removed_jwt_secret_field",
                r#"
            version = 1
            jwt_secret = "abcd"

            [secrets]
            backend = "keystore"
            "#,
                "write settings with removed jwt field",
                "removed jwt_secret field should be rejected",
                "unknown field `jwt_secret`",
            ),
            (
                "rejects_gateway_settings_with_top_level_keepawake_field",
                r#"
            version = 1
            keepawake = true

            [secrets]
            backend = "keystore"
            "#,
                "write settings with top-level keepawake field",
                "top-level keepawake field should be rejected",
                "unknown field `keepawake`",
            ),
            (
                "rejects_gateway_settings_with_removed_providers_field",
                r#"
            version = 1

            [secrets]
            backend = "keystore"

            [providers.keys]
            openrouter = "sk-test"
            "#,
                "write settings with removed providers field",
                "removed providers field should be rejected",
                "unknown field `providers`",
            ),
            (
                "rejects_gateway_settings_with_removed_mcp_field",
                r#"
            version = 1

            [secrets]
            backend = "keystore"

            [mcp]
            "#,
                "write settings with removed mcp field",
                "removed mcp field should be rejected",
                "unknown field `mcp`",
            ),
            (
                "rejects_gateway_settings_with_removed_mcp_secrets_field",
                r#"
            version = 1

            [secrets]
            backend = "keystore"

            [mcp.secrets]
            token = "secret"
            "#,
                "write settings with removed mcp secrets field",
                "removed mcp secrets field should be rejected",
                "unknown field `mcp`",
            ),
            (
                "rejects_gateway_settings_with_unsupported_secret_backend",
                r#"
            version = 1

            [secrets]
            backend = "db-keystore"
            "#,
                "write settings with unsupported backend",
                "unsupported backend should be rejected",
                "unknown variant `db-keystore`",
            ),
        ] {
            let temp_dir = unique_temp_dir();
            fs::create_dir_all(&temp_dir).expect("create temp dir");
            let path = temp_dir.join("gateway-settings.toml");
            fs::write(&path, content).expect(write_message);

            let error = load_or_create_gateway_settings(&path, 1, "gateway-settings.toml")
                .expect_err(rejection_message);
            assert!(
                format!("{error:#}").contains(expected_error),
                "{case}: unexpected error: {error:#}"
            );

            let _ = fs::remove_dir_all(temp_dir);
        }
    }

    fn unique_temp_dir() -> PathBuf {
        static NEXT_ID: AtomicU64 = AtomicU64::new(1);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock before unix epoch")
            .as_nanos();
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "pioneer-settings-tests-{}-{nanos}-{id}",
            std::process::id()
        ))
    }

    #[test]
    fn cli_full_list_update_preserves_unexposed_launch_settings_and_compares_effective_ids() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("settings.toml");
        let mut settings = load_or_create_gateway_settings(&path, 1, "settings.toml").unwrap();
        // Model a legacy file whose CLI catalog still comes from AppConfig.
        settings.cli_runtimes = None;
        let mut config = gateway_config_with_keepawake(false);
        config.cli_agent_runtimes = toml::from_str(
            r#"
[codex]
kind = "codex"
custom_models = ["private-codex"]
app_server_args = ["--config", "model=private-codex"]
request_timeout_ms = 12345
[claude]
kind = "claude"
custom_models = ["private-claude"]
app_server_args = ["--verbose"]
startup_probe_timeout_ms = 23456
[opencode]
kind = "opencode"
stderr_ring_lines = 73
"#,
        )
        .unwrap();
        let previous = settings.clone();
        let before = settings
            .apply_to_gateway_config(config.clone())
            .effective_cli_agent_runtime_instances();
        let mut runtimes = settings.effective_cli_runtime_settings(&config);
        runtimes.instances.reverse();
        settings
            .apply_protocol_update(pioneer_protocol::GatewaySettingsUpdate {
                cli_runtimes: Some(runtimes.clone()),
                ..Default::default()
            })
            .unwrap();
        assert!(
            settings
                .changed_cli_runtime_ids(&previous, &config)
                .is_empty()
        );
        assert_eq!(
            settings
                .apply_to_gateway_config(config.clone())
                .effective_cli_agent_runtime_instances(),
            before
        );
        let previous = settings.clone();
        let codex = runtimes
            .instances
            .iter_mut()
            .find(|row| row.id == "codex")
            .unwrap();
        codex.enabled_automatically = false;
        codex.enabled = false;
        settings
            .apply_protocol_update(pioneer_protocol::GatewaySettingsUpdate {
                cli_runtimes: Some(runtimes),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(
            settings.changed_cli_runtime_ids(&previous, &config),
            std::collections::BTreeSet::from(["codex".to_owned()])
        );
        let after = settings
            .apply_to_gateway_config(config)
            .effective_cli_agent_runtime_instances();
        for id in ["claude", "opencode"] {
            assert_eq!(
                before.iter().find(|instance| instance.id == id),
                after.iter().find(|instance| instance.id == id)
            );
        }
        assert_eq!(
            before
                .iter()
                .find(|instance| instance.id == "codex")
                .unwrap()
                .app_server_args,
            after
                .iter()
                .find(|instance| instance.id == "codex")
                .unwrap()
                .app_server_args
        );
    }

    #[test]
    fn antigravity_explicit_compaction_reaches_workspace_and_instance_admission() {
        use pioneer_protocol::{
            GatewayCliRuntimeInstanceSettings, GatewayCliRuntimeSettings,
            GatewayGeneralSettingsUpdate, GatewayModelSelection as Selection,
            GatewaySettingsUpdate, ModelSelectionTransport as Transport,
        };
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("settings.toml");
        let mut settings = load_or_create_gateway_settings(&path, 1, "settings.toml").unwrap();
        let config = gateway_config_with_keepawake(false);
        let mut instance = pioneer_protocol::AcpAgent::ANTIGRAVITY.settings();
        let explicit = Selection::Explicit {
            transport: Transport::Acp,
            instance: instance.id.clone(),
            model: "agy-model".into(),
            reasoning_effort: None,
            service_mode: None,
            context_window: None,
            context_authority: None,
        };
        let workspace_update = |selection| GatewaySettingsUpdate {
            general: Some(GatewayGeneralSettingsUpdate {
                compaction_model: Some(selection),
                ..Default::default()
            }),
            ..Default::default()
        };
        settings
            .apply_protocol_update_for_workspace(workspace_update(explicit.clone()), Some("a"))
            .unwrap();

        instance.compaction_model = Some(explicit.clone());
        let instance_update = |instance| GatewaySettingsUpdate {
            cli_runtimes: Some(GatewayCliRuntimeSettings {
                instances: vec![instance],
                ..Default::default()
            }),
            ..Default::default()
        };
        settings
            .apply_protocol_update_for_workspace(instance_update(instance.clone()), Some("a"))
            .unwrap();
        assert_eq!(
            settings
                .effective_general_settings_for_workspace(&config, Some("a"))
                .compaction_model,
            explicit
        );
        let cli = settings.effective_cli_runtime_settings_for_workspace(&config, Some("a"));
        assert_eq!(
            cli.instances
                .iter()
                .find(|runtime| runtime.id == instance.id)
                .unwrap()
                .compaction_model,
            Some(explicit.clone())
        );
        let admitted = settings
            .workspace_compaction_settings()
            .remove("a")
            .unwrap();
        let expected = super::compaction_selection(&explicit).unwrap();
        assert_eq!(expected.transport, pioneer_compaction::Transport::Acp);
        assert_eq!(admitted.cli_overrides.get(&instance.id), Some(&expected));
        assert_eq!(
            admitted.compaction(&Default::default()).selection,
            Some(expected)
        );
    }

    #[test]
    fn workspace_decision_default_is_independent_and_resettable() {
        use pioneer_protocol::{
            GatewayGeneralSettingsUpdate, GatewayModelSelection as Selection,
            GatewaySettingsUpdate, ModelSelectionTransport as Transport,
        };
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("settings.toml");
        let config = gateway_config_with_keepawake(false);
        let mut settings = load_or_create_gateway_settings(&path, 1, "settings.toml").unwrap();
        let model = Selection::Explicit {
            transport: Transport::Api,
            instance: "api".into(),
            model: "triage".into(),
            reasoning_effort: None,
            service_mode: None,
            context_window: None,
            context_authority: None,
        };
        let update = |selection| GatewaySettingsUpdate {
            general: Some(GatewayGeneralSettingsUpdate {
                decision_model: Some(selection),
                ..Default::default()
            }),
            ..Default::default()
        };
        settings
            .apply_protocol_update_for_workspace(update(model.clone()), Some("a"))
            .unwrap();
        save_gateway_settings(&path, &settings).unwrap();
        let mut settings = load_or_create_gateway_settings(&path, 1, "settings.toml").unwrap();
        let a = settings.effective_general_settings_for_workspace(&config, Some("a"));
        let b = settings.effective_general_settings_for_workspace(&config, Some("b"));
        assert_eq!(a.decision_model, model);
        assert_eq!(b.decision_model, Selection::Inherit);
        assert_eq!(a.compaction_model, b.compaction_model);
        settings
            .apply_protocol_update_for_workspace(update(Selection::Inherit), Some("a"))
            .unwrap();
        assert_eq!(
            settings
                .effective_general_settings_for_workspace(&config, Some("a"))
                .decision_model,
            Selection::Inherit
        );
    }

    #[test]
    fn workspace_compaction_settings_roundtrip_reset_and_scope() {
        use pioneer_protocol::{
            GatewayGeneralSettingsUpdate, GatewayModelSelection as Selection,
            GatewaySettingsUpdate, ModelSelectionTransport as Transport,
        };
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("settings.toml");
        let mut settings = load_or_create_gateway_settings(&path, 1, "settings.toml").unwrap();
        let config = gateway_config_with_keepawake(false);
        let selected = Selection::Explicit {
            transport: Transport::Claude,
            instance: "claude".into(),
            model: "claude-selected".into(),
            reasoning_effort: Some("high".into()),
            service_mode: None,
            context_window: None,
            context_authority: None,
        };
        let update = GatewaySettingsUpdate {
            general: Some(GatewayGeneralSettingsUpdate {
                compaction_model: Some(selected.clone()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(settings.apply_protocol_update(update.clone()).is_err());
        settings
            .apply_protocol_update_for_workspace(update, Some("a"))
            .unwrap();
        save_gateway_settings(&path, &settings).unwrap();
        let mut settings = load_or_create_gateway_settings(&path, 1, "settings.toml").unwrap();
        let a = settings.effective_general_settings_for_workspace(&config, Some("a"));
        let b = settings.effective_general_settings_for_workspace(&config, Some("b"));
        assert_eq!(a.compaction_model, selected);
        assert_eq!(b.compaction_model, Selection::Inherit);
        let admitted = settings
            .workspace_compaction_settings()
            .remove("a")
            .unwrap();
        settings
            .apply_protocol_update_for_workspace(
                GatewaySettingsUpdate {
                    general: Some(GatewayGeneralSettingsUpdate {
                        compaction_model: Some(Selection::Inherit),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                Some("a"),
            )
            .unwrap();
        // Already captured operation settings do not change with the admission gate.
        assert_eq!(admitted.compaction_model, Some(selected.clone()));
        assert_eq!(admitted.compaction_model, Some(selected.clone()));
        let reset = settings.effective_general_settings_for_workspace(&config, Some("a"));
        assert_eq!(reset.compaction_model, Selection::Inherit);
        save_gateway_settings(&path, &settings).unwrap();
        let reloaded = load_or_create_gateway_settings(&path, 1, "settings.toml").unwrap();
        assert_eq!(
            reloaded.workspace_compaction_settings()["a"].compaction_model,
            Some(Selection::Inherit)
        );
    }

    #[test]
    fn workspace_cli_compaction_override_requires_own_instance_and_preserves_omissions() {
        use pioneer_protocol::{
            GatewayCliRuntimeSettings, GatewayModelSelection as Selection, GatewaySettingsUpdate,
            ModelSelectionTransport as Transport,
        };
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("settings.toml");
        let mut settings = load_or_create_gateway_settings(&path, 1, "settings.toml").unwrap();
        let config = gateway_config_with_keepawake(false);
        let mut runtimes = GatewayCliRuntimeSettings::default();
        let selected = Selection::Explicit {
            transport: Transport::Codex,
            instance: "codex".into(),
            model: "codex-selected".into(),
            reasoning_effort: Some("high".into()),
            service_mode: None,
            context_window: None,
            context_authority: None,
        };
        runtimes.instances[0].compaction_model = Some(selected.clone());
        let update = GatewaySettingsUpdate {
            cli_runtimes: Some(runtimes.clone()),
            ..Default::default()
        };
        assert!(settings.apply_protocol_update(update.clone()).is_err());
        settings
            .apply_protocol_update_for_workspace(update, Some("a"))
            .unwrap();
        let mut invalid = runtimes;
        invalid.instances[0].compaction_model = Some(Selection::Explicit {
            transport: Transport::Claude,
            instance: "claude".into(),
            model: "other".into(),
            reasoning_effort: None,
            service_mode: None,
            context_window: None,
            context_authority: None,
        });
        assert!(
            settings
                .apply_protocol_update_for_workspace(
                    GatewaySettingsUpdate {
                        cli_runtimes: Some(invalid),
                        ..Default::default()
                    },
                    Some("a")
                )
                .is_err()
        );
        // An older client updating the global instance catalog omits the override.
        settings
            .apply_protocol_update(GatewaySettingsUpdate {
                cli_runtimes: Some(GatewayCliRuntimeSettings::default()),
                ..Default::default()
            })
            .unwrap();
        save_gateway_settings(&path, &settings).unwrap();
        let settings = load_or_create_gateway_settings(&path, 1, "settings.toml").unwrap();
        let a = settings.effective_cli_runtime_settings_for_workspace(&config, Some("a"));
        let b = settings.effective_cli_runtime_settings_for_workspace(&config, Some("b"));
        let codex_a = a
            .instances
            .iter()
            .find(|instance| instance.id == "codex")
            .unwrap();
        let codex_b = b
            .instances
            .iter()
            .find(|instance| instance.id == "codex")
            .unwrap();
        assert_eq!(codex_a.compaction_model, Some(selected));
        assert_eq!(codex_b.compaction_model, Some(Selection::Inherit));
        assert_eq!(
            settings.workspace_compaction_settings()["a"].cli_overrides["codex"].model,
            "codex-selected"
        );
    }

    fn gateway_config_with_keepawake(keepawake: bool) -> GatewayConfig {
        GatewayConfig {
            app_idle_timeout_secs: pioneer_config::DEFAULT_APP_IDLE_TIMEOUT_SECS,
            settings_version: 1,
            settings_file_name: "gateway-settings.toml".to_owned(),
            service_name: "com.pioneer.gateway".to_owned(),
            legacy_service_names: Vec::new(),
            listen_addr: "0.0.0.0:17878".to_owned(),
            trusted_proxy_peers: Vec::new(),
            app_view_domain: None,
            relay_app_views: false,
            outbound_queue_capacity: 128,
            outbound: Default::default(),
            keepawake,
            telemetry: Default::default(),
            thread: GatewayThreadConfig {
                parallel_catalog_reads: pioneer_config::default_parallel_catalog_reads(),
                recent_window_hours: pioneer_config::default_recent_window_hours(),
                default_model: Some("gpt-5.4".to_owned()),
                default_model_provider: Some("openai".to_owned()),
                summary_model: None,
                summary_model_provider: None,
                title_model: None,
                title_model_provider: None,
                max_context_tokens: 128_000,
                response_reserve_tokens: 16_000,
            },
            tools: GatewayToolsConfig {
                web: GatewayWebToolsConfig::default(),
                computer_use: GatewayComputerUseToolsConfig::default(),
                budget: GatewayToolLoopBudgetConfig::default(),
                execution_windows: Some(GatewayExecutionWindowsConfig::default()),
                retry: GatewayToolRetryBudgetConfig::default(),
            },
            tasks: Default::default(),
            skills: GatewaySkillsConfig::default(),
            cli_agent_runtime: GatewayCliAgentRuntimeConfig::default(),
            cli_agent_runtimes: GatewayCliAgentRuntimeInstancesConfig::default(),
            remote_access: Default::default(),
            voice: Default::default(),
            calls: Default::default(),
            provider: GatewayProviderConfig::default(),
            database: GatewayDatabaseConfig {
                index_maintenance: true,
                development_url: None,
                max_connections: 10,
                connect_timeout_ms: 5_000,
                acquire_timeout_ms: 5_000,
                idle_timeout_ms: 30_000,
                sqlx_logging: false,
            },
            memory: GatewayMemoryConfig::default(),
            thread_episodic: GatewayThreadEpisodicConfig::default(),
            hooks: Default::default(),
            artifacts: GatewayArtifactsConfig::default(),
            resilience: Default::default(),
            context_compaction: Default::default(),
            auth: GatewayAuthConfig {
                jwt_issuer: "pioneer".to_owned(),
                jwt_audience: "pioneer-clients".to_owned(),
                secret_size_bytes: 64,
                device_activation_code_ttl_seconds: 600,
                ..GatewayAuthConfig::default()
            },
        }
    }

    #[test]
    fn workspace_specific_settings_updates_require_workspace_context() {
        for (update, rejection_message, expected_error) in [
            (
                pioneer_protocol::GatewaySettingsUpdate {
                    self_improvement: Some(pioneer_protocol::GatewaySelfImprovementSettings {
                        enabled: true,
                        default_model: None,
                        reviewer_model: None,
                    }),
                    ..Default::default()
                },
                "self-improvement update without workspace must fail",
                "workspace context is required to update self-improvement settings",
            ),
            (
                pioneer_protocol::GatewaySettingsUpdate {
                    thread_episodic: Some(pioneer_protocol::GatewayThreadEpisodicSettingsUpdate {
                        vector_search: Some(
                            pioneer_protocol::GatewayThreadEpisodicVectorSearchSettingsUpdate {
                                enabled: Some(true),
                                ..Default::default()
                            },
                        ),
                        ..pioneer_protocol::GatewayThreadEpisodicSettingsUpdate::default()
                    }),
                    ..pioneer_protocol::GatewaySettingsUpdate::default()
                },
                "vector settings update without workspace should fail",
                "workspace context is required to update thread episodic vector search settings",
            ),
        ] {
            let mut settings = toml::from_str::<super::GatewaySettings>(
                r#"
version = 1

[secrets]
backend = "keystore"
"#,
            )
            .expect("gateway settings should parse");

            let error = settings
                .apply_protocol_update(update)
                .expect_err(rejection_message);

            assert!(
                format!("{error:#}").contains(expected_error),
                "{rejection_message}: {error:#}"
            );
        }
    }
}

fn compaction_selection(
    value: &pioneer_protocol::GatewayModelSelection,
) -> Option<pioneer_compaction::ModelSelection> {
    let pioneer_protocol::GatewayModelSelection::Explicit {
        service_mode,
        context_authority,
        context_window,
        transport,
        instance,
        model,
        reasoning_effort,
    } = value
    else {
        return None;
    };
    Some(pioneer_compaction::ModelSelection {
        service_mode: service_mode.clone(),
        context_authority: context_authority.clone(),
        context_window: *context_window,
        transport: match transport {
            pioneer_protocol::ModelSelectionTransport::Api => pioneer_compaction::Transport::Api,
            pioneer_protocol::ModelSelectionTransport::Codex => {
                pioneer_compaction::Transport::Codex
            }
            pioneer_protocol::ModelSelectionTransport::Claude => {
                pioneer_compaction::Transport::Claude
            }
            pioneer_protocol::ModelSelectionTransport::OpenCode => {
                pioneer_compaction::Transport::OpenCode
            }
            pioneer_protocol::ModelSelectionTransport::Acp => pioneer_compaction::Transport::Acp,
        },
        instance: instance.clone(),
        model: model.clone(),
        effort: reasoning_effort.clone(),
    })
}

#[derive(Clone)]
pub(crate) struct WorkspaceCompactionSettings {
    pub compaction_model: Option<pioneer_protocol::GatewayModelSelection>,
    pub cli_overrides: BTreeMap<String, pioneer_compaction::ModelSelection>,
}
impl WorkspaceCompactionSettings {
    pub fn compaction(
        &self,
        legacy: &pioneer_compaction::CompactionSettings,
    ) -> pioneer_compaction::CompactionSettings {
        pioneer_compaction::CompactionSettings {
            selection: match &self.compaction_model {
                Some(value) => compaction_selection(value),
                None => legacy.selection.clone(),
            },
        }
    }
}

fn legacy_model_selection(
    provider: Option<&str>,
    model: Option<&str>,
) -> pioneer_protocol::GatewayModelSelection {
    if provider.is_none() && model.is_none() {
        return pioneer_protocol::GatewayModelSelection::Inherit;
    }
    pioneer_protocol::GatewayModelSelection::Explicit {
        service_mode: None,
        context_authority: None,
        context_window: None,
        transport: pioneer_protocol::ModelSelectionTransport::Api,
        instance: provider.unwrap_or_default().to_owned(),
        model: model.unwrap_or_default().to_owned(),
        reasoning_effort: None,
    }
}

#[cfg(test)]
mod opencode_migration_tests {
    #[test]
    fn default_opencode_migration_is_narrow_and_idempotent() {
        let mut defaults = super::GatewayCliRuntimeSettingsOverride::default_supported().unwrap();
        defaults
            .instances
            .retain(|instance| matches!(instance.id.as_str(), "codex" | "claude"));
        let make = || {
            toml::from_str::<super::GatewaySettings>(
                "version = 1\n[secrets]\nbackend = \"keystore\"\n",
            )
            .unwrap()
        };
        let mut settings = make();
        settings.cli_runtimes = Some(defaults.clone());
        assert!(settings.migrate_default_opencode_cli_runtime_instance());
        assert!(!settings.migrate_default_opencode_cli_runtime_instance());
        assert_eq!(settings.cli_runtimes.as_ref().unwrap().instances.len(), 3);
        for case in 0..5 {
            let mut custom = defaults.clone();
            match case {
                0 => custom.instances.clear(),
                1 => custom.instances[0].enabled = Some(false),
                2 => custom.instances[0].nickname = "work".into(),
                3 => custom.instances[1].home_path = "~/custom-claude".into(),
                _ => custom.instances[1] = defaults.instances[0].clone(),
            }
            let mut settings = make();
            settings.cli_runtimes = Some(custom.clone());
            assert!(!settings.migrate_default_opencode_cli_runtime_instance());
            assert_eq!(settings.cli_runtimes.unwrap(), custom);
        }
    }
}
