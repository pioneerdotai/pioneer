//! Provider list state.

use super::catalog;
#[cfg(test)]
use pioneer_protocol::RuntimeStatus;
use pioneer_protocol::{
    AgentExecutionBackend, CLIAgentRuntimeKind, CLIRuntimeListModelsParams,
    CLIRuntimeListModelsResponse, CLIRuntimeListParams, ModelSelectionTransport,
    ProviderListModelsParams, ProviderListModelsResponse, ProviderListParams, ProviderListResponse,
    ProviderModelCapabilities, ProviderModelInfo, ProviderModelLimits,
    ProviderModelReasoningCapabilities, ProviderSummary, ReasoningCapabilitySource,
    RuntimeModelInfo, RuntimeSummary,
};
use std::collections::{HashMap, HashSet};

pub const CLI_RUNTIME_PROVIDER_PREFIX: &str = "cli_runtime:";

/// Both CLI and ACP use the runtime provider namespace. API availability and
/// model capabilities come from the workspace Gateway.
pub(crate) fn is_api_provider_key(key: &str) -> bool {
    let key = key.trim();
    !key.is_empty() && !key.starts_with(CLI_RUNTIME_PROVIDER_PREFIX)
}

pub fn provider_is_selectable(provider: &ProviderSummary) -> bool {
    provider.available.unwrap_or_else(|| {
        provider.api_key_configured || provider.proxy_url.is_some() || provider.name == "local"
    })
}

pub fn configured_provider_names_from_list(providers: &[ProviderSummary]) -> HashSet<String> {
    providers
        .iter()
        .filter(|provider| provider_is_selectable(provider))
        .map(|provider| catalog::canonical_provider_id(provider.name.as_str()))
        .collect()
}

pub fn provider_proxy_urls_from_list(providers: &[ProviderSummary]) -> HashMap<String, String> {
    providers
        .iter()
        .filter_map(|provider| {
            provider.proxy_url.as_ref().map(|proxy_url| {
                (
                    catalog::canonical_provider_id(provider.name.as_str()),
                    proxy_url.clone(),
                )
            })
        })
        .collect()
}

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub enum ProviderListRefreshUnavailable {
    GatewayNotConnected,
    WorkspaceNotSelected,
}

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct ProviderListRefreshRequest {
    pub connection_id: u64,
    pub params: ProviderListParams,
}

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct CLIRuntimeListRequest {
    pub connection_id: u64,
    pub params: CLIRuntimeListParams,
}

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub enum ProviderListRefreshPlan {
    Send(ProviderListRefreshRequest),
    Unavailable(ProviderListRefreshUnavailable),
}

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub enum CLIRuntimeListPlan {
    Send(CLIRuntimeListRequest),
    Unavailable(ProviderListRefreshUnavailable),
}

pub fn plan_provider_list_refresh(
    gateway_connected: bool,
    connection_id: Option<u64>,
    workspace_id: Option<String>,
) -> ProviderListRefreshPlan {
    let Some(connection_id) = gateway_connected.then_some(connection_id).flatten() else {
        return ProviderListRefreshPlan::Unavailable(
            ProviderListRefreshUnavailable::GatewayNotConnected,
        );
    };
    let Some(workspace_id) = workspace_id else {
        return ProviderListRefreshPlan::Unavailable(
            ProviderListRefreshUnavailable::WorkspaceNotSelected,
        );
    };

    ProviderListRefreshPlan::Send(ProviderListRefreshRequest {
        connection_id,
        params: provider_list_params(workspace_id),
    })
}

pub fn plan_cli_runtime_list(
    gateway_connected: bool,
    connection_id: Option<u64>,
    workspace_id: Option<String>,
) -> CLIRuntimeListPlan {
    let Some(connection_id) = gateway_connected.then_some(connection_id).flatten() else {
        return CLIRuntimeListPlan::Unavailable(
            ProviderListRefreshUnavailable::GatewayNotConnected,
        );
    };
    let Some(workspace_id) = workspace_id else {
        return CLIRuntimeListPlan::Unavailable(
            ProviderListRefreshUnavailable::WorkspaceNotSelected,
        );
    };
    CLIRuntimeListPlan::Send(CLIRuntimeListRequest {
        connection_id,
        params: cli_runtime_list_params(workspace_id),
    })
}

pub fn provider_list_refresh_matches_connection(
    refresh_connection_id: u64,
    current_connection_id: Option<u64>,
) -> bool {
    current_connection_id == Some(refresh_connection_id)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProviderModelSelectorProviderKind {
    Published,
    ApiProvider {
        provider: String,
    },
    CLIRuntime {
        runtime_id: String,
        runtime_kind: CLIAgentRuntimeKind,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProviderModelSelectorProvider {
    pub id: String,
    pub label: String,
    pub kind: ProviderModelSelectorProviderKind,
}

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct ProviderModelSelectorState {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    published: Vec<(String, String)>,
    providers: Vec<ProviderSummary>,
    cli_runtimes: Vec<RuntimeSummary>,
    models: Vec<ProviderModelInfo>,
    selected_provider: Option<String>,
    selected_model: Option<String>,
    mode: ProviderModelSelectorMode,
    loading_providers: bool,
    loading_cli_runtimes: bool,
    loading_models: bool,
    error: Option<String>,
}

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ProviderModelSelectorMode {
    Chat,
    Image,
    Video,
    Speech,
    Compaction,
    /// Chat models used outside the Native turn/compaction execution pipeline.
    AuxiliaryChat,
    SelfImprovement,
    Embeddings,
    Decision,
    Transcription,
}

impl ProviderModelSelectorMode {
    pub(crate) fn has_cli_runtimes(self) -> bool {
        matches!(
            self,
            Self::Chat | Self::Compaction | Self::AuxiliaryChat | Self::Decision
        )
    }

    fn has_native_chat_options(self) -> bool {
        matches!(self, Self::Chat | Self::Compaction)
    }
}

impl ProviderModelSelectorState {
    /// Adapter limitation, not a rewrite of the user's saved effort preference.
    pub fn service_default_reasoning_only(
        &self,
        selected: Option<&pioneer_protocol::NativeServiceModeSelection>,
    ) -> bool {
        if !self.mode.has_native_chat_options()
            || self
                .selected_provider()
                .and_then(runtime_id_from_cli_runtime_provider_key)
                .is_some()
        {
            return false;
        }
        use pioneer_protocol::{ServiceModeParameters, SourceServiceMode, SourceServiceModes};
        let Some(choice) = selected else {
            return false;
        };
        let Some(model) = self.models().iter().find(|model| {
            Some(model.id.as_str()) == self.selected_model()
                && model.context_authority.as_deref() == Some(choice.authority.as_str())
        }) else {
            return false;
        };
        let Some(SourceServiceModes::Known(modes)) = &model.service_modes else {
            return false;
        };
        modes.values().any(|mode| {
            matches!(mode, SourceServiceMode::Parsed { descriptor }
                if descriptor.id == choice.id
                    && matches!(descriptor.parameters, ServiceModeParameters::BedrockNestedUltrafast))
        })
    }

    pub fn service_rows(
        &self,
        selected: Option<&pioneer_protocol::NativeServiceModeSelection>,
    ) -> Vec<super::presentation::ServiceModeRow> {
        if !self.mode.has_native_chat_options()
            || self
                .selected_provider()
                .and_then(runtime_id_from_cli_runtime_provider_key)
                .is_some()
        {
            return vec![];
        }
        match self
            .models()
            .iter()
            .find(|model| Some(model.id.as_str()) == self.selected_model())
        {
            Some(model) => super::presentation::service_mode_rows(model, selected),
            None => selected
                .map(|choice| {
                    vec![super::presentation::ServiceModeRow {
                        id: choice.id.clone(),
                        label: choice.id.clone(),
                        selected: true,
                        available: false,
                    }]
                })
                .unwrap_or_default(),
        }
    }

    pub fn context_rows(
        &self,
        manual: Option<u64>,
        authority: Option<&str>,
    ) -> Vec<super::presentation::ContextWindowRow> {
        if !self.mode.has_native_chat_options()
            || self
                .selected_provider()
                .and_then(runtime_id_from_cli_runtime_provider_key)
                .is_some()
        {
            return vec![];
        }
        self.models()
            .iter()
            .find(|model| Some(model.id.as_str()) == self.selected_model())
            .map(|model| {
                let mut rows = super::presentation::context_window_rows(model, manual);
                if manual.is_some()
                    && (authority.is_none() || authority != model.context_authority.as_deref())
                {
                    for row in &mut rows {
                        row.selected = false;
                    }
                }
                rows
            })
            .unwrap_or_default()
    }

    pub(crate) fn selected_acp_model(&self) -> Option<&str> {
        let runtime = runtime_id_from_cli_runtime_provider_key(self.selected_provider()?)?;
        self.cli_runtimes
            .iter()
            .any(|r| r.runtime_id == runtime && r.kind == CLIAgentRuntimeKind::Acp)
            .then(|| self.selected_model())
            .flatten()
    }

    pub fn cli_runtimes(&self) -> &[RuntimeSummary] {
        &self.cli_runtimes
    }
    pub fn new(selected_provider: Option<String>, selected_model: Option<String>) -> Self {
        Self::new_with_mode(
            selected_provider,
            selected_model,
            ProviderModelSelectorMode::Chat,
        )
    }

    pub fn new_with_mode(
        selected_provider: Option<String>,
        selected_model: Option<String>,
        mode: ProviderModelSelectorMode,
    ) -> Self {
        Self {
            published: Vec::new(),
            providers: Vec::new(),
            cli_runtimes: Vec::new(),
            models: Vec::new(),
            selected_provider,
            selected_model,
            mode,
            loading_providers: false,
            loading_cli_runtimes: false,
            loading_models: false,
            error: None,
        }
    }

    pub fn mode(&self) -> ProviderModelSelectorMode {
        self.mode
    }

    pub fn providers(&self) -> &[ProviderSummary] {
        &self.providers
    }

    pub(crate) fn set_published_providers(&mut self, rows: Vec<(String, String)>) {
        self.published = rows;
    }

    /// A published selection is scoped to an identity. Only the underlying
    /// provider ID belongs in the same catalog lookup as a local selection.
    pub fn provider_catalog_key<'a>(&self, key: &'a str) -> &'a str {
        if !self.published.is_empty()
            && let Some((_, provider)) = key.split_once('/')
        {
            return provider;
        }
        key
    }

    pub fn provider_rows(&self) -> Vec<ProviderModelSelectorProvider> {
        if !self.published.is_empty() {
            return self
                .published
                .iter()
                .map(|(id, label)| ProviderModelSelectorProvider {
                    id: id.clone(),
                    label: label.clone(),
                    kind: ProviderModelSelectorProviderKind::Published,
                })
                .collect();
        }
        let mut rows = self
            .providers
            .iter()
            .filter(|provider| provider_is_selectable(provider))
            .filter(|provider| match self.mode {
                ProviderModelSelectorMode::Chat
                | ProviderModelSelectorMode::Compaction
                | ProviderModelSelectorMode::AuxiliaryChat => provider.name != "local",
                ProviderModelSelectorMode::Image => {
                    provider.capabilities.image_generation && is_api_provider_key(&provider.name)
                }
                ProviderModelSelectorMode::Speech => {
                    provider.capabilities.speech_generation && is_api_provider_key(&provider.name)
                }
                ProviderModelSelectorMode::Video => {
                    provider.capabilities.video_generation && is_api_provider_key(&provider.name)
                }
                ProviderModelSelectorMode::SelfImprovement => {
                    provider.capabilities.self_improvement
                }
                ProviderModelSelectorMode::Embeddings => provider.capabilities.embeddings,
                ProviderModelSelectorMode::Decision => provider.capabilities.decision,
                ProviderModelSelectorMode::Transcription => {
                    provider.name == "local" && provider.capabilities.transcription
                }
            })
            .map(|provider| ProviderModelSelectorProvider {
                id: provider.name.clone(),
                label: provider.name.clone(),
                kind: ProviderModelSelectorProviderKind::ApiProvider {
                    provider: provider.name.clone(),
                },
            })
            .collect::<Vec<_>>();

        if self.mode.has_cli_runtimes() {
            rows.extend(
                self.cli_runtimes
                    .iter()
                    .filter(|runtime| self.includes_cli_runtime(runtime))
                    .filter_map(cli_runtime_provider_row),
            );
        }
        rows
    }

    pub fn models(&self) -> &[ProviderModelInfo] {
        &self.models
    }

    pub fn selected_provider(&self) -> Option<&str> {
        self.selected_provider.as_deref()
    }

    pub fn selected_provider_label(&self) -> Option<String> {
        let selected = self.selected_provider.as_deref()?;
        self.provider_rows()
            .into_iter()
            .find(|row| row.id == selected)
            .map(|row| row.label)
            .or_else(|| {
                self.provider_ready(Some(selected))
                    .then(|| selected.to_owned())
            })
    }

    pub fn selected_model(&self) -> Option<&str> {
        self.selected_model.as_deref()
    }

    pub fn loading_providers(&self) -> bool {
        self.loading_providers || self.loading_cli_runtimes
    }

    pub fn loading_models(&self) -> bool {
        self.loading_models
    }

    pub fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }

    pub fn selection_parts(&self) -> (Option<String>, Option<String>) {
        (self.selected_provider.clone(), self.selected_model.clone())
    }

    pub fn mark_providers_loading(&mut self) {
        self.loading_providers = true;
        self.loading_cli_runtimes = self.mode.has_cli_runtimes();
        self.error = None;
    }

    pub fn apply_provider_list_success(&mut self, response: ProviderListResponse) {
        self.providers = response
            .providers
            .into_iter()
            .map(super::credentials::public_provider_summary)
            .collect();
        self.loading_providers = false;
        self.error = None;
    }

    pub fn apply_provider_list_error(&mut self, error: String) {
        self.loading_providers = false;
        self.error = Some(error);
    }

    #[cfg(test)]
    fn apply_cli_runtime_list_success(
        &mut self,
        response: pioneer_protocol::CLIRuntimeListResponse,
    ) {
        self.sync_cli_runtime_snapshot(response.runtimes);
        self.error = None;
    }

    pub(crate) fn selected_cli_catalog_changed(&self, runtimes: &[RuntimeSummary]) -> bool {
        let Some(id) = self
            .selected_provider
            .as_deref()
            .and_then(runtime_id_from_cli_runtime_provider_key)
        else {
            return false;
        };
        cli_runtime_catalog_changed(
            self.cli_runtimes
                .iter()
                .find(|runtime| runtime.runtime_id == id),
            runtimes.iter().find(|runtime| runtime.runtime_id == id),
        )
    }

    pub fn sync_cli_runtime_snapshot(&mut self, runtimes: Vec<RuntimeSummary>) {
        if self.selected_cli_catalog_changed(&runtimes) {
            // Catalog changes fence requests in the owning controllers. Keep
            // the user's identity while discarding metadata from the old catalog.
            self.models.clear();
            self.loading_models = false;
        }
        self.cli_runtimes = runtimes;
        self.loading_cli_runtimes = false;
    }

    fn includes_cli_runtime(&self, runtime: &RuntimeSummary) -> bool {
        self.mode != ProviderModelSelectorMode::Compaction
            || ModelSelectionTransport::for_cli_runtime(runtime.kind).supports_compaction()
    }

    pub(crate) fn provider_ready(&self, provider: Option<&str>) -> bool {
        let Some(runtime_id) = provider.and_then(runtime_id_from_cli_runtime_provider_key) else {
            return true;
        };
        self.cli_runtimes.iter().any(|runtime| {
            runtime.runtime_id == runtime_id
                && self.includes_cli_runtime(runtime)
                && cli_runtime_visible_in_model_selector(runtime)
        })
    }

    pub fn preload_selected_provider_models(&mut self) -> Option<String> {
        let provider = self.selected_provider.clone()?;
        if !self.provider_ready(Some(provider.as_str())) {
            self.models.clear();
            self.loading_models = false;
            return None;
        }
        self.loading_models = true;
        self.error = None;
        Some(provider)
    }

    pub fn select_provider(&mut self, provider_name: String) -> String {
        self.selected_provider = Some(provider_name.clone());
        self.selected_model = None;
        self.models.clear();
        self.loading_models = true;
        self.error = None;
        provider_name
    }

    pub fn set_selected_model(&mut self, model_id: String) {
        self.selected_model = Some(model_id);
    }

    pub fn apply_provider_models_success(&mut self, response: ProviderListModelsResponse) -> bool {
        if self.selected_provider.as_deref() != Some(response.provider.as_str()) {
            return false;
        }

        self.models = response.models;
        if self.mode == ProviderModelSelectorMode::Transcription {
            order_transcription_selector_models(&mut self.models);
        }
        self.loading_models = false;
        self.error = None;
        true
    }

    pub fn apply_provider_models_error(&mut self, provider_name: &str, error: String) -> bool {
        if self.selected_provider.as_deref() != Some(provider_name) {
            return false;
        }

        self.loading_models = false;
        self.error = Some(error);
        true
    }
}

pub fn order_transcription_selector_models(models: &mut [ProviderModelInfo]) {
    models.sort_by_key(|model| {
        !model
            .transcription
            .as_ref()
            .is_some_and(|metadata| metadata.recommended)
    });
}

/// Missing binary metadata is resolved by the gateway at admission.
pub fn runtime_supports_ask(runtime: &RuntimeSummary) -> bool {
    match runtime.kind {
        CLIAgentRuntimeKind::OpenCode => false,
        CLIAgentRuntimeKind::Acp => pioneer_protocol::AcpAgent::for_instance(
            &runtime.runtime_id,
            runtime.binary_path.as_deref(),
        )
        .is_some_and(|agent| {
            matches!(
                agent,
                pioneer_protocol::AcpAgent::GROK | pioneer_protocol::AcpAgent::ANTIGRAVITY
            )
        }),
        CLIAgentRuntimeKind::Codex | CLIAgentRuntimeKind::Claude => true,
    }
}

pub fn cli_runtime_provider_key(runtime_id: &str) -> String {
    format!("{CLI_RUNTIME_PROVIDER_PREFIX}{runtime_id}")
}

pub fn runtime_id_from_cli_runtime_provider_key(provider_key: &str) -> Option<&str> {
    provider_key.strip_prefix(CLI_RUNTIME_PROVIDER_PREFIX)
}

/// Only catalog/source evidence changes its applicability. Account metadata
/// may be absent in a failed diagnostic response; that absence is not a change
/// of source. The Gateway's catalog timestamp also covers invisible launch args.
pub(crate) fn cli_runtime_catalog_changed(
    previous: Option<&RuntimeSummary>,
    current: Option<&RuntimeSummary>,
) -> bool {
    match (previous, current) {
        (None, None) => false,
        (Some(previous), Some(current)) => {
            previous.enabled != current.enabled
                || previous.kind != current.kind
                || previous.home_path != current.home_path
                || previous.shadow_home_path != current.shadow_home_path
                || previous.binary_path != current.binary_path
                || previous.proxy_url != current.proxy_url
                || previous.models_refreshed_at_unix_ms != current.models_refreshed_at_unix_ms
        }
        _ => true,
    }
}

pub fn provider_ready_for_model_selector(
    provider_key: Option<&str>,
    runtimes: &[RuntimeSummary],
) -> bool {
    let Some(runtime_id) = provider_key.and_then(runtime_id_from_cli_runtime_provider_key) else {
        return true;
    };

    runtimes.iter().any(|runtime| {
        runtime.runtime_id == runtime_id && cli_runtime_visible_in_model_selector(runtime)
    })
}

pub fn resolve_cli_runtime_execution_backend(
    selected_provider: Option<&str>,
    cli_runtimes: &[RuntimeSummary],
) -> Result<Option<AgentExecutionBackend>, String> {
    let Some(provider_key) = selected_provider
        .map(str::trim)
        .filter(|key| !key.is_empty())
    else {
        return Ok(None);
    };
    let Some(runtime_id) = runtime_id_from_cli_runtime_provider_key(provider_key)
        .map(str::trim)
        .filter(|runtime_id| !runtime_id.is_empty())
    else {
        return Ok(None);
    };

    if let Some(runtime) = cli_runtimes
        .iter()
        .find(|runtime| runtime.runtime_id == runtime_id && runtime.enabled)
    {
        return Ok(Some(AgentExecutionBackend::CLIAgentRuntime {
            runtime_id: runtime.runtime_id.clone(),
            runtime_kind: runtime.kind,
        }));
    }

    Err(format!(
        "CLI runtime `{runtime_id}` is missing or disabled for message submission"
    ))
}

pub fn cli_runtime_list_params(workspace_id: impl Into<String>) -> CLIRuntimeListParams {
    CLIRuntimeListParams {
        workspace_id: workspace_id.into(),
    }
}

pub fn cli_runtime_list_models_params(
    workspace_id: impl Into<String>,
    runtime_id: impl Into<String>,
) -> CLIRuntimeListModelsParams {
    CLIRuntimeListModelsParams {
        workspace_id: workspace_id.into(),
        runtime_id: runtime_id.into(),
        model_id: None,
    }
}

pub fn provider_models_from_cli_runtime_models(
    provider_key: &str,
    models: Vec<RuntimeModelInfo>,
) -> Vec<ProviderModelInfo> {
    models
        .into_iter()
        .map(|model| provider_model_from_runtime_model(provider_key, model))
        .collect()
}

pub fn provider_models_response_from_cli_runtime_models_response(
    provider_key: String,
    response: CLIRuntimeListModelsResponse,
) -> ProviderListModelsResponse {
    ProviderListModelsResponse {
        provider: provider_key.clone(),
        models: provider_models_from_cli_runtime_models(provider_key.as_str(), response.models),
    }
}

fn cli_runtime_provider_row(runtime: &RuntimeSummary) -> Option<ProviderModelSelectorProvider> {
    if !cli_runtime_visible_in_model_selector(runtime) {
        return None;
    }

    Some(ProviderModelSelectorProvider {
        id: cli_runtime_provider_key(runtime.runtime_id.as_str()),
        label: runtime.display_name.clone(),
        kind: ProviderModelSelectorProviderKind::CLIRuntime {
            runtime_id: runtime.runtime_id.clone(),
            runtime_kind: runtime.kind,
        },
    })
}

fn cli_runtime_visible_in_model_selector(runtime: &RuntimeSummary) -> bool {
    runtime.enabled
        && runtime.capabilities.supports_threads
        && runtime.capabilities.supports_model_list
}

fn provider_model_from_runtime_model(
    provider_key: &str,
    model: RuntimeModelInfo,
) -> ProviderModelInfo {
    let supports_reasoning = model
        .supports_reasoning
        .or_else(|| (!model.effort_options.is_empty()).then_some(true));
    let reasoning = supports_reasoning.map(|supported| ProviderModelReasoningCapabilities {
        native: Default::default(),
        supported: Some(supported),
        effort_options: model.effort_options.clone(),
        default_effort: None,
        mandatory: None,
        supports_token_budget: None,
        source: Some(ReasoningCapabilitySource::CliMetadata),
    });

    ProviderModelInfo {
        service_modes: None,
        context_authority: None,
        context_tiers: None,
        id: model.id,
        name: model.name,
        description: model.description,
        created: None,
        provider: provider_key.to_owned(),
        owned_by: None,
        limits: ProviderModelLimits {
            max_input_tokens: model.max_input_tokens,
            max_output_tokens: model.max_output_tokens,
            context_window: model.max_input_tokens,
        },
        capabilities: ProviderModelCapabilities {
            chat: None,
            chat_operation: None,
            native_decision: None,
            vision: model.supports_vision,
            tool_calling: None,
            json_output: None,
            streaming: Some(true),
            decision: None,
            question_types: None,
            probability_distribution: None,
            embeddings: None,
            transcription: None,
            thinking: supports_reasoning,
            reasoning,
            fine_tuning: None,
            input_modalities: (!model.input_modalities.is_empty())
                .then_some(model.input_modalities),
            min_input_images: None,
            max_input_images: None,
            video_first_frame: None,
            speech_voices: vec![],
            speech_format: None,
            output_modalities: (!model.output_modalities.is_empty())
                .then_some(model.output_modalities),
        },
        transcription: None,
        pricing: None,
        active: model.active,
        family: model.family,
        lifecycle_status: None,
    }
}

impl Default for ProviderModelSelectorState {
    fn default() -> Self {
        Self::new(None, None)
    }
}

pub fn provider_list_params(workspace_id: impl Into<String>) -> ProviderListParams {
    ProviderListParams {
        workspace_id: workspace_id.into(),
    }
}

pub fn provider_list_models_params(
    workspace_id: impl Into<String>,
    provider: impl Into<String>,
) -> ProviderListModelsParams {
    ProviderListModelsParams {
        purpose: Default::default(),
        workspace_id: workspace_id.into(),
        provider: provider.into(),
    }
}

pub fn provider_list_embedding_models_params(
    workspace_id: impl Into<String>,
    provider: impl Into<String>,
) -> ProviderListModelsParams {
    ProviderListModelsParams {
        purpose: pioneer_protocol::ModelPurpose::Embeddings,
        workspace_id: workspace_id.into(),
        provider: provider.into(),
    }
}

pub fn provider_list_transcription_models_params(
    workspace_id: impl Into<String>,
    provider: impl Into<String>,
) -> ProviderListModelsParams {
    ProviderListModelsParams {
        purpose: pioneer_protocol::ModelPurpose::Transcription,
        workspace_id: workspace_id.into(),
        provider: provider.into(),
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn antigravity_is_available_for_chat_and_compaction() {
        let antigravity = RuntimeSummary {
            kind: CLIAgentRuntimeKind::Acp,
            ..runtime_summary("agy", "Antigravity", RuntimeStatus::Ready)
        };
        let codex = runtime_summary("codex", "Codex", RuntimeStatus::Ready);
        let agy_key = cli_runtime_provider_key("agy");
        let codex_key = cli_runtime_provider_key("codex");
        for mode in [
            ProviderModelSelectorMode::Chat,
            ProviderModelSelectorMode::Compaction,
        ] {
            let mut selector =
                ProviderModelSelectorState::new_with_mode(Some(agy_key.clone()), None, mode);
            selector.sync_cli_runtime_snapshot(vec![codex.clone(), antigravity.clone()]);
            let rows = selector.provider_rows();
            assert!(rows.iter().any(|row| row.id == codex_key));
            assert!(rows.iter().any(|row| row.id == agy_key));
            assert_eq!(
                selector.preload_selected_provider_models().as_deref(),
                Some(agy_key.as_str())
            );
            selector.set_selected_model("model-a".to_owned());
            assert_eq!(selector.selected_acp_model(), Some("model-a"));
            selector.select_provider(codex_key.clone());
            selector.set_selected_model("model-a".to_owned());
            assert_eq!(selector.selected_acp_model(), None);
        }
    }

    #[test]
    fn service_rows_preserve_native_options_for_chat_and_compaction() {
        let model: ProviderModelInfo = serde_json::from_value(serde_json::json!({
            "id":"fixture","provider":"bedrock","limits":{},"capabilities":{},"context_authority":"scope-a",
            "service_modes":{"status":"known","modes":{"ultrafast":{"status":"parsed","descriptor":{"id":"ultrafast","label":"Ultrafast","parameters":{"kind":"bedrock_nested_ultrafast"},"source_provider":"amazon-bedrock","source_model":"fixture","source_api":"bedrock-converse-stream"}}}}
        })).unwrap();
        let choice = pioneer_protocol::NativeServiceModeSelection {
            id: "ultrafast".into(),
            authority: "scope-a".into(),
        };
        for mode in [
            ProviderModelSelectorMode::Chat,
            ProviderModelSelectorMode::Compaction,
            ProviderModelSelectorMode::AuxiliaryChat,
            ProviderModelSelectorMode::Image,
            ProviderModelSelectorMode::Video,
            ProviderModelSelectorMode::Speech,
            ProviderModelSelectorMode::Embeddings,
            ProviderModelSelectorMode::Transcription,
        ] {
            let mut selector = ProviderModelSelectorState::new_with_mode(
                Some("bedrock".into()),
                Some("fixture".into()),
                mode,
            );
            selector.apply_provider_models_success(ProviderListModelsResponse {
                provider: "bedrock".into(),
                models: vec![model.clone()],
            });
            let native = matches!(
                mode,
                ProviderModelSelectorMode::Chat | ProviderModelSelectorMode::Compaction
            );
            assert_eq!(!selector.service_rows(Some(&choice)).is_empty(), native);
            if native {
                assert!(selector.service_default_reasoning_only(Some(&choice)));
                let stale = pioneer_protocol::NativeServiceModeSelection {
                    authority: "scope-b".into(),
                    ..choice.clone()
                };
                let stale_rows = selector.service_rows(Some(&stale));
                assert!(!selector.service_default_reasoning_only(Some(&stale)));
                assert!(!stale_rows.iter().any(|row| row.selected));
                assert_eq!(
                    stale_rows
                        .iter()
                        .filter(|row| row.id == "ultrafast")
                        .count(),
                    1
                );
                assert!(
                    stale_rows
                        .iter()
                        .any(|row| row.id == "ultrafast" && row.available)
                );
            }
        }
    }
    use super::*;
    use pioneer_protocol::CLIRuntimeListResponse;

    fn runtime_summary(id: &str, display_name: &str, status: RuntimeStatus) -> RuntimeSummary {
        RuntimeSummary {
            runtime_id: id.to_owned(),
            kind: CLIAgentRuntimeKind::Codex,
            display_name: display_name.to_owned(),
            enabled: true,
            status,
            capabilities: pioneer_protocol::RuntimeCapabilities {
                supports_threads: true,
                supports_model_list: true,
                ..Default::default()
            },
            account: None,
            version: None,
            binary_path: None,
            home_path: None,
            shadow_home_path: None,
            proxy_url: None,
            debug_native_events_enabled: false,
            models_refreshed_at_unix_ms: None,
            diagnostics: Vec::new(),
            recent_stderr: Vec::new(),
        }
    }

    #[test]
    fn configured_provider_names_are_canonicalized() {
        let providers = vec![
            ProviderSummary {
                name: "AWS_Bedrock".to_owned(),
                capabilities: Default::default(),
                api_key_configured: true,
                proxy_url: None,
                base_url: None,
                available: None,
            },
            ProviderSummary {
                name: "lm_studio".to_owned(),
                capabilities: Default::default(),
                api_key_configured: true,
                proxy_url: None,
                base_url: None,
                available: None,
            },
        ];

        let configured = configured_provider_names_from_list(&providers);

        assert!(configured.contains("bedrock"));
        assert!(configured.contains("lmstudio"));
    }

    #[test]
    fn explicit_gateway_availability_controls_base_url_only_providers() {
        let providers: Vec<ProviderSummary> = serde_json::from_value(serde_json::json!([
            {"name":"vllm", "available":true, "base_url":""},
            {"name":"gemini", "available":false, "base_url":""}
        ]))
        .unwrap();
        let configured = configured_provider_names_from_list(&providers);
        assert!(configured.contains("vllm"));
        assert!(!configured.contains("gemini"));
        let mut selector = ProviderModelSelectorState::new(None, None);
        selector.apply_provider_list_success(ProviderListResponse {
            providers,
            definitions: vec![],
        });
        let rows = selector.provider_rows();
        assert!(rows.iter().any(|row| row.id == "vllm"));
        assert!(!rows.iter().any(|row| row.id == "gemini"));
    }

    #[test]
    fn legacy_proxy_only_provider_remains_selectable_but_explicit_denial_wins() {
        let legacy: ProviderListResponse = serde_json::from_value(serde_json::json!({
            "providers": [{"name":"openai", "proxy_url":"http://127.0.0.1:8080"}]
        }))
        .unwrap();
        assert!(legacy.definitions.is_empty());
        assert_eq!(legacy.providers[0].available, None);
        assert!(configured_provider_names_from_list(&legacy.providers).contains("openai"));
        let mut selector = ProviderModelSelectorState::new(None, None);
        selector.apply_provider_list_success(legacy);
        assert!(
            selector
                .provider_rows()
                .iter()
                .any(|row| row.id == "openai")
        );

        let denied: ProviderListResponse = serde_json::from_value(serde_json::json!({
            "providers": [{"name":"openai", "available":false, "proxy_url":"http://127.0.0.1:8080", "api_key_configured":true}],
            "definitions": []
        })).unwrap();
        assert!(!configured_provider_names_from_list(&denied.providers).contains("openai"));
        selector.apply_provider_list_success(denied);
        assert!(
            !selector
                .provider_rows()
                .iter()
                .any(|row| row.id == "openai")
        );
    }

    #[test]
    fn selector_publication_does_not_retain_raw_base_url() {
        let provider = serde_json::from_value(serde_json::json!({
            "name":"vllm", "available":true,
            "base_url":"https://user:password@example.test/private-key?token=secret#fragment"
        }))
        .unwrap();
        let mut selector = ProviderModelSelectorState::new(None, None);
        selector.apply_provider_list_success(ProviderListResponse {
            providers: vec![provider],
            definitions: vec![],
        });
        let json = serde_json::to_string(&selector).unwrap();
        assert!(!json.contains("password"));
        assert!(!json.contains("private-key"));
        assert!(!json.contains("secret"));
    }

    #[test]
    fn provider_list_refresh_plan_requires_gateway_and_workspace() {
        assert!(matches!(
            plan_provider_list_refresh(false, Some(7), Some("ws".to_owned())),
            ProviderListRefreshPlan::Unavailable(
                ProviderListRefreshUnavailable::GatewayNotConnected
            )
        ));
        assert!(matches!(
            plan_provider_list_refresh(true, None, Some("ws".to_owned())),
            ProviderListRefreshPlan::Unavailable(
                ProviderListRefreshUnavailable::GatewayNotConnected
            )
        ));
        assert!(matches!(
            plan_provider_list_refresh(true, Some(7), None),
            ProviderListRefreshPlan::Unavailable(
                ProviderListRefreshUnavailable::WorkspaceNotSelected
            )
        ));

        let plan = plan_provider_list_refresh(true, Some(7), Some("ws".to_owned()));
        let ProviderListRefreshPlan::Send(request) = plan else {
            panic!("expected send plan");
        };
        assert_eq!(request.connection_id, 7);
        assert_eq!(request.params.workspace_id, "ws");
    }

    #[test]
    fn cli_runtime_list_plan_reads_gateway_snapshot() {
        let plan = plan_cli_runtime_list(true, Some(7), Some("ws".to_owned()));
        let CLIRuntimeListPlan::Send(request) = plan else {
            panic!("expected snapshot list plan");
        };
        assert_eq!(request.connection_id, 7);
        assert_eq!(request.params.workspace_id, "ws");
    }

    #[test]
    fn provider_list_refresh_connection_guard_detects_stale_results() {
        assert!(provider_list_refresh_matches_connection(7, Some(7)));
        assert!(!provider_list_refresh_matches_connection(7, Some(8)));
        assert!(!provider_list_refresh_matches_connection(7, None));
    }

    #[test]
    fn empty_purpose_list_preserves_saved_selection_without_adding_it_as_an_option() {
        let mut state =
            ProviderModelSelectorState::new(Some("openai".into()), Some("saved".into()));
        for _ in 0..2 {
            state.preload_selected_provider_models();
            state.apply_provider_models_success(ProviderListModelsResponse {
                provider: "openai".into(),
                models: vec![],
            });
            assert_eq!(state.selected_model(), Some("saved"));
            assert!(state.models().is_empty());
            assert!(
                super::super::presentation::filter_model_selector_models(state.models(), "saved")
                    .is_empty()
            );
        }
    }

    #[test]
    fn provider_model_selector_tracks_provider_and_model_loading() {
        let mut state = ProviderModelSelectorState::new(None, None);

        state.mark_providers_loading();
        assert!(state.loading_providers());
        assert!(state.error().is_none());

        state.apply_provider_list_success(ProviderListResponse {
            providers: vec![ProviderSummary {
                name: "openai".to_owned(),
                capabilities: Default::default(),
                api_key_configured: true,
                proxy_url: None,
                base_url: None,
                available: None,
            }],
            definitions: vec![],
        });
        assert!(state.loading_providers());
        state.apply_cli_runtime_list_success(CLIRuntimeListResponse {
            revision: 1,
            runtimes: Vec::new(),
        });
        assert!(!state.loading_providers());
        assert_eq!(state.providers().len(), 1);
        assert_eq!(state.provider_rows().len(), 1);

        let provider = state.select_provider("openai".to_owned());
        assert_eq!(provider, "openai");
        assert_eq!(state.selected_provider(), Some("openai"));
        assert_eq!(state.selected_model(), None);
        assert!(state.models().is_empty());
        assert!(state.loading_models());

        let applied = state.apply_provider_models_success(ProviderListModelsResponse {
            provider: "openai".to_owned(),
            models: vec![ProviderModelInfo {
                service_modes: None,
                context_authority: None,
                context_tiers: None,
                id: "gpt-5.4".to_owned(),
                name: Some("GPT 5.4".to_owned()),
                description: None,
                created: None,
                provider: "openai".to_owned(),
                owned_by: None,
                limits: Default::default(),
                capabilities: Default::default(),
                pricing: None,
                active: Some(true),
                family: None,
                lifecycle_status: None,
                transcription: None,
            }],
        });
        assert!(applied);
        assert!(!state.loading_models());
        assert_eq!(state.models().len(), 1);

        state.set_selected_model("gpt-5.4".to_owned());
        assert_eq!(
            state.selection_parts(),
            (Some("openai".to_owned()), Some("gpt-5.4".to_owned()))
        );
    }

    #[test]
    fn provider_model_selector_ignores_stale_model_responses() {
        let mut state = ProviderModelSelectorState::new(Some("openai".to_owned()), None);
        assert_eq!(
            state.preload_selected_provider_models().as_deref(),
            Some("openai")
        );

        state.select_provider("anthropic".to_owned());
        let applied = state.apply_provider_models_success(ProviderListModelsResponse {
            provider: "openai".to_owned(),
            models: Vec::new(),
        });

        assert!(!applied);
        assert_eq!(state.selected_provider(), Some("anthropic"));
        assert!(state.loading_models());

        let applied = state.apply_provider_models_error("openai", "stale load failed".to_owned());
        assert!(!applied);
        assert!(state.error().is_none());
    }

    #[test]
    fn provider_model_selector_exposes_enabled_cli_runtime_rows() {
        let mut state = ProviderModelSelectorState::new(None, None);
        state.apply_provider_list_success(ProviderListResponse {
            providers: vec![ProviderSummary {
                name: "openai".to_owned(),
                capabilities: Default::default(),
                api_key_configured: true,
                proxy_url: None,
                base_url: None,
                available: None,
            }],
            definitions: vec![],
        });
        state.apply_cli_runtime_list_success(CLIRuntimeListResponse {
            revision: 1,
            runtimes: vec![
                runtime_summary("codex_work", "Codex Work", RuntimeStatus::Ready),
                runtime_summary(
                    "claude_degraded",
                    "Claude Degraded",
                    RuntimeStatus::Degraded {
                        message: "not ready".to_owned(),
                    },
                ),
                runtime_summary(
                    "claude_loading",
                    "Claude Loading",
                    RuntimeStatus::Initializing,
                ),
            ],
        });

        let rows = state.provider_rows();
        assert_eq!(rows.len(), 4);
        assert!(rows.iter().any(|row| row.id == "openai"));
        let codex = rows
            .iter()
            .find(|row| row.id == cli_runtime_provider_key("codex_work"))
            .expect("codex runtime row");
        assert_eq!(codex.label, "Codex Work");
        assert_eq!(
            codex.kind,
            ProviderModelSelectorProviderKind::CLIRuntime {
                runtime_id: "codex_work".to_owned(),
                runtime_kind: CLIAgentRuntimeKind::Codex,
            }
        );
        assert!(
            rows.iter()
                .any(|row| row.id == cli_runtime_provider_key("claude_degraded"))
        );
        assert!(
            rows.iter()
                .any(|row| row.id == cli_runtime_provider_key("claude_loading"))
        );
    }

    #[test]
    fn provider_model_selector_keeps_persisted_cli_selection_during_initialization() {
        let provider_key = cli_runtime_provider_key("codex_work");
        let mut state =
            ProviderModelSelectorState::new(Some(provider_key.clone()), Some("gpt-5".to_owned()));
        state.apply_provider_list_success(ProviderListResponse {
            providers: vec![],
            definitions: vec![],
        });
        state.apply_cli_runtime_list_success(CLIRuntimeListResponse {
            revision: 1,
            runtimes: vec![runtime_summary(
                "codex_work",
                "Codex Work",
                RuntimeStatus::Initializing,
            )],
        });

        assert_eq!(
            state.selected_provider_label().as_deref(),
            Some("Codex Work")
        );
        assert_eq!(
            state.preload_selected_provider_models(),
            Some(provider_key.clone())
        );
        assert!(state.loading_models());
        assert_eq!(state.selection_parts().1.as_deref(), Some("gpt-5"));

        state.sync_cli_runtime_snapshot(vec![runtime_summary(
            "codex_work",
            "Codex Work",
            RuntimeStatus::Ready,
        )]);
        assert_eq!(
            state.selected_provider_label().as_deref(),
            Some("Codex Work")
        );
        assert_eq!(
            state.preload_selected_provider_models().as_deref(),
            Some(provider_key.as_str())
        );
    }

    #[test]
    fn self_improvement_selector_uses_gateway_eligibility_and_never_cli_runtimes() {
        let mut state = ProviderModelSelectorState::new_with_mode(
            None,
            None,
            ProviderModelSelectorMode::SelfImprovement,
        );
        state.mark_providers_loading();
        assert!(state.loading_providers());
        state.apply_provider_list_success(ProviderListResponse {
            providers: vec![
                ProviderSummary {
                    name: "openai".to_owned(),
                    capabilities: pioneer_protocol::ProviderSummaryCapabilities {
                        image_generation: false,
                        video_generation: false,
                        speech_generation: false,
                        self_improvement: true,
                        ..Default::default()
                    },
                    api_key_configured: true,
                    proxy_url: None,
                    base_url: None,
                    available: None,
                },
                ProviderSummary {
                    name: "local".to_owned(),
                    capabilities: pioneer_protocol::ProviderSummaryCapabilities {
                        image_generation: false,
                        video_generation: false,
                        speech_generation: false,
                        self_improvement: false,
                        ..Default::default()
                    },
                    api_key_configured: false,
                    proxy_url: None,
                    base_url: None,
                    available: None,
                },
            ],
            definitions: vec![],
        });
        state.apply_cli_runtime_list_success(CLIRuntimeListResponse {
            revision: 1,
            runtimes: vec![runtime_summary(
                "codex_work",
                "Codex Work",
                RuntimeStatus::Ready,
            )],
        });

        let rows = state.provider_rows();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, "openai");
        assert!(matches!(
            rows[0].kind,
            ProviderModelSelectorProviderKind::ApiProvider { .. }
        ));
        assert!(!state.loading_providers());
    }

    #[test]
    fn provider_model_selector_embedding_mode_filters_providers_and_runtimes() {
        let mut state = ProviderModelSelectorState::new_with_mode(
            None,
            None,
            ProviderModelSelectorMode::Embeddings,
        );
        state.mark_providers_loading();
        assert!(state.loading_providers());

        state.apply_provider_list_success(ProviderListResponse {
            providers: vec![
                ProviderSummary {
                    name: "openai".to_owned(),
                    capabilities: pioneer_protocol::ProviderSummaryCapabilities {
                        image_generation: false,
                        video_generation: false,
                        speech_generation: false,
                        embeddings: true,
                        transcription: false,
                        ..Default::default()
                    },
                    api_key_configured: true,
                    proxy_url: None,
                    base_url: None,
                    available: None,
                },
                ProviderSummary {
                    name: "anthropic".to_owned(),
                    capabilities: Default::default(),
                    api_key_configured: true,
                    proxy_url: None,
                    base_url: None,
                    available: None,
                },
            ],
            definitions: vec![],
        });
        assert!(!state.loading_providers());
        state.apply_cli_runtime_list_success(CLIRuntimeListResponse {
            revision: 1,
            runtimes: vec![runtime_summary(
                "codex_work",
                "Codex Work",
                RuntimeStatus::Ready,
            )],
        });

        let rows = state.provider_rows();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, "openai");

        state.select_provider("openai".to_owned());
        let applied = state.apply_provider_models_success(ProviderListModelsResponse {
            provider: "openai".to_owned(),
            models: vec![ProviderModelInfo {
                service_modes: None,
                context_authority: None,
                context_tiers: None,
                id: "text-embedding-3-small".to_owned(),
                name: None,
                description: None,
                created: None,
                provider: "openai".to_owned(),
                owned_by: None,
                limits: Default::default(),
                capabilities: ProviderModelCapabilities {
                    embeddings: Some(true),
                    ..Default::default()
                },
                pricing: None,
                active: Some(true),
                family: None,
                lifecycle_status: None,
                transcription: None,
            }],
        });

        assert!(applied);
        assert_eq!(state.models().len(), 1);
        assert_eq!(state.models()[0].id, "text-embedding-3-small");
    }

    #[test]
    fn provider_model_selector_transcription_mode_exposes_only_local() {
        let mut state = ProviderModelSelectorState::new_with_mode(
            None,
            None,
            ProviderModelSelectorMode::Transcription,
        );
        state.mark_providers_loading();
        assert!(state.loading_providers());

        state.apply_provider_list_success(ProviderListResponse {
            providers: vec![
                ProviderSummary {
                    name: "local".to_owned(),
                    capabilities: pioneer_protocol::ProviderSummaryCapabilities {
                        image_generation: false,
                        video_generation: false,
                        speech_generation: false,
                        embeddings: true,
                        transcription: true,
                        ..Default::default()
                    },
                    api_key_configured: false,
                    proxy_url: None,
                    base_url: None,
                    available: None,
                },
                ProviderSummary {
                    name: "remote-transcription".to_owned(),
                    capabilities: pioneer_protocol::ProviderSummaryCapabilities {
                        image_generation: false,
                        video_generation: false,
                        speech_generation: false,
                        embeddings: false,
                        transcription: true,
                        ..Default::default()
                    },
                    api_key_configured: true,
                    proxy_url: None,
                    base_url: None,
                    available: None,
                },
                ProviderSummary {
                    name: "openai".to_owned(),
                    capabilities: pioneer_protocol::ProviderSummaryCapabilities {
                        image_generation: false,
                        video_generation: false,
                        speech_generation: false,
                        embeddings: true,
                        transcription: false,
                        ..Default::default()
                    },
                    api_key_configured: true,
                    proxy_url: None,
                    base_url: None,
                    available: None,
                },
            ],
            definitions: vec![],
        });
        state.apply_cli_runtime_list_success(CLIRuntimeListResponse {
            revision: 1,
            runtimes: vec![runtime_summary(
                "codex_work",
                "Codex Work",
                RuntimeStatus::Ready,
            )],
        });

        let rows = state.provider_rows();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, "local");
        assert_eq!(
            rows[0].kind,
            ProviderModelSelectorProviderKind::ApiProvider {
                provider: "local".to_owned(),
            }
        );
    }

    #[test]
    fn provider_model_selector_transcription_orders_recommended_first_and_selects_identity_only() {
        let mut state = ProviderModelSelectorState::new_with_mode(
            Some("local".to_owned()),
            None,
            ProviderModelSelectorMode::Transcription,
        );
        let models = (0..16)
            .map(|index| ProviderModelInfo {
                service_modes: None,
                context_authority: None,
                context_tiers: None,
                id: format!("model-{index:02}"),
                name: Some(format!("Model {index:02}")),
                description: Some("Client-safe transcription model".to_owned()),
                created: None,
                provider: "local".to_owned(),
                owned_by: Some("local".to_owned()),
                limits: ProviderModelLimits::default(),
                capabilities: ProviderModelCapabilities {
                    transcription: Some(true),
                    ..ProviderModelCapabilities::default()
                },
                transcription: Some(pioneer_protocol::ProviderTranscriptionModelMetadata {
                    engine: if index < 8 { "engine-a" } else { "engine-b" }.to_owned(),
                    download_size_mb: 100 + index as u64,
                    accuracy_score: 80,
                    speed_score: 80,
                    supports_translation: false,
                    supported_languages: vec!["en".to_owned()],
                    supports_language_selection: false,
                    recommended: index == 6,
                }),
                pricing: None,
                active: Some(true),
                family: None,
                lifecycle_status: None,
            })
            .collect::<Vec<_>>();

        assert!(
            state.apply_provider_models_success(ProviderListModelsResponse {
                provider: "local".to_owned(),
                models,
            })
        );
        assert_eq!(state.models().len(), 16);
        assert_eq!(state.models()[0].id, "model-06");
        assert_eq!(state.models()[1].id, "model-00");
        assert_eq!(state.models()[7].id, "model-07");
        assert_eq!(state.models()[8].id, "model-08");

        state.set_selected_model("model-11".to_owned());
        assert_eq!(
            state.selection_parts(),
            (Some("local".to_owned()), Some("model-11".to_owned()))
        );
    }

    #[test]
    fn provider_model_selector_hides_local_from_chat_and_shows_it_for_embeddings() {
        let providers = vec![
            ProviderSummary {
                name: "openai".to_owned(),
                capabilities: pioneer_protocol::ProviderSummaryCapabilities {
                    image_generation: false,
                    video_generation: false,
                    speech_generation: false,
                    embeddings: true,
                    transcription: false,
                    ..Default::default()
                },
                api_key_configured: true,
                proxy_url: None,
                base_url: None,
                available: None,
            },
            ProviderSummary {
                name: "local".to_owned(),
                capabilities: pioneer_protocol::ProviderSummaryCapabilities {
                    image_generation: false,
                    video_generation: false,
                    speech_generation: false,
                    embeddings: true,
                    transcription: false,
                    ..Default::default()
                },
                api_key_configured: false,
                proxy_url: None,
                base_url: None,
                available: None,
            },
        ];

        let mut chat = ProviderModelSelectorState::new(None, None);
        chat.apply_provider_list_success(ProviderListResponse {
            providers: providers.clone(),
            definitions: vec![],
        });
        let chat_rows = chat.provider_rows();
        assert!(chat_rows.iter().any(|row| row.id == "openai"));
        assert!(!chat_rows.iter().any(|row| row.id == "local"));

        let mut embeddings = ProviderModelSelectorState::new_with_mode(
            None,
            None,
            ProviderModelSelectorMode::Embeddings,
        );
        embeddings.apply_provider_list_success(ProviderListResponse {
            providers,
            definitions: vec![],
        });
        let embedding_rows = embeddings.provider_rows();
        assert!(embedding_rows.iter().any(|row| row.id == "openai"));
        assert!(embedding_rows.iter().any(|row| row.id == "local"));
    }

    #[test]
    fn cli_runtime_models_map_to_provider_model_rows() {
        let provider_key = cli_runtime_provider_key("codex_work");
        let response = provider_models_response_from_cli_runtime_models_response(
            provider_key.clone(),
            CLIRuntimeListModelsResponse {
                runtime_id: "codex_work".to_owned(),
                models: vec![RuntimeModelInfo {
                    id: "gpt-5.4".to_owned(),
                    name: Some("GPT 5.4".to_owned()),
                    description: Some("Reasoning model".to_owned()),
                    family: Some("gpt-5".to_owned()),
                    is_custom: false,
                    active: Some(true),
                    effort_options: vec!["low".to_owned(), "high".to_owned(), "ultra".to_owned()],
                    input_modalities: vec!["text".to_owned()],
                    output_modalities: vec!["text".to_owned()],
                    supports_reasoning: None,
                    supports_vision: Some(false),
                    max_input_tokens: Some(128_000),
                    max_output_tokens: Some(16_000),
                }],
                diagnostics: Vec::new(),
                refreshed_at_unix_ms: Some(1),
            },
        );

        assert_eq!(response.provider, provider_key);
        assert_eq!(response.models.len(), 1);
        assert_eq!(response.models[0].id, "gpt-5.4");
        assert_eq!(
            response.models[0].provider,
            cli_runtime_provider_key("codex_work")
        );
        assert_eq!(response.models[0].name.as_deref(), Some("GPT 5.4"));
        assert_eq!(response.models[0].capabilities.thinking, Some(true));
        let reasoning = response.models[0]
            .capabilities
            .reasoning
            .as_ref()
            .expect("CLI reasoning metadata should be preserved");
        assert_eq!(reasoning.supported, Some(true));
        assert_eq!(
            reasoning.effort_options,
            vec!["low".to_owned(), "high".to_owned(), "ultra".to_owned()]
        );
        assert_eq!(
            reasoning.source,
            Some(ReasoningCapabilitySource::CliMetadata)
        );
    }

    #[test]
    fn selector_preserves_model_and_catalog_on_probe_error_but_drops_invalidated_rows() {
        let provider = cli_runtime_provider_key("cli");
        let mut selector =
            ProviderModelSelectorState::new(Some(provider.clone()), Some("chosen".into()));
        let mut runtime = runtime_summary("cli", "CLI", RuntimeStatus::Ready);
        runtime.models_refreshed_at_unix_ms = Some(100);
        selector.sync_cli_runtime_snapshot(vec![runtime.clone()]);
        selector.apply_provider_models_success(
            provider_models_response_from_cli_runtime_models_response(
                provider.clone(),
                CLIRuntimeListModelsResponse {
                    runtime_id: "cli".into(),
                    models: vec![RuntimeModelInfo {
                        id: "chosen".into(),
                        name: None,
                        description: None,
                        family: None,
                        is_custom: false,
                        active: Some(true),
                        effort_options: vec![],
                        input_modalities: vec![],
                        output_modalities: vec![],
                        supports_reasoning: None,
                        supports_vision: None,
                        max_input_tokens: None,
                        max_output_tokens: None,
                    }],
                    diagnostics: vec![],
                    refreshed_at_unix_ms: Some(100),
                },
            ),
        );
        runtime.status = RuntimeStatus::Error {
            message: "probe failed".into(),
        };
        selector.sync_cli_runtime_snapshot(vec![runtime.clone()]);
        assert_eq!(selector.models().len(), 1);
        assert_eq!(
            selector.selection_parts(),
            (Some(provider.clone()), Some("chosen".into()))
        );
        assert!(provider_ready_for_model_selector(
            Some(&provider),
            &[runtime.clone()]
        ));
        runtime.models_refreshed_at_unix_ms = None;
        selector.sync_cli_runtime_snapshot(vec![runtime]);
        assert!(selector.models().is_empty());
        assert_eq!(selector.selection_parts().1.as_deref(), Some("chosen"));
    }

    #[test]
    fn cli_runtime_backend_resolves_from_runtime_cache() {
        let backend = resolve_cli_runtime_execution_backend(
            Some(cli_runtime_provider_key("codex_work").as_str()),
            &[runtime_summary(
                "codex_work",
                "Codex Work",
                RuntimeStatus::Ready,
            )],
        )
        .expect("CLI runtime provider should resolve")
        .expect("CLI runtime backend should be selected");

        assert_eq!(
            backend,
            AgentExecutionBackend::CLIAgentRuntime {
                runtime_id: "codex_work".to_owned(),
                runtime_kind: CLIAgentRuntimeKind::Codex,
            }
        );
    }

    #[test]
    fn cli_runtime_probe_failure_allows_attempt_but_disabled_and_missing_do_not() {
        for kind in [
            CLIAgentRuntimeKind::Codex,
            CLIAgentRuntimeKind::Claude,
            CLIAgentRuntimeKind::OpenCode,
        ] {
            for status in [
                RuntimeStatus::Initializing,
                RuntimeStatus::NeedsAuth,
                RuntimeStatus::Error {
                    message: "workspace routing discovery failed".into(),
                },
                RuntimeStatus::Degraded {
                    message: "model refresh failed".into(),
                },
            ] {
                let mut runtime = runtime_summary("cli", "CLI", status);
                runtime.kind = kind;
                assert!(provider_ready_for_model_selector(
                    Some("cli_runtime:cli"),
                    &[runtime.clone()]
                ));
                assert!(
                    resolve_cli_runtime_execution_backend(
                        Some("cli_runtime:cli"),
                        &[runtime.clone()]
                    )
                    .unwrap()
                    .is_some()
                );
                runtime.enabled = false;
                assert!(!provider_ready_for_model_selector(
                    Some("cli_runtime:cli"),
                    &[runtime.clone()]
                ));
                assert!(
                    resolve_cli_runtime_execution_backend(Some("cli_runtime:cli"), &[runtime])
                        .is_err()
                );
            }
        }
    }

    #[test]
    fn cli_runtime_backend_rejects_missing_cli_runtime_provider() {
        let error = resolve_cli_runtime_execution_backend(Some("cli_runtime:missing"), &[])
            .expect_err("missing CLI runtime must not fall through to API provider");

        assert!(error.contains("missing"));
    }

    #[test]
    fn provider_model_list_params_preserve_workspace_and_provider() {
        assert_eq!(provider_list_params("ws").workspace_id, "ws");

        let params = provider_list_models_params("ws", "openai");
        assert_eq!(params.workspace_id, "ws");
        assert_eq!(params.provider, "openai");

        let params = provider_list_embedding_models_params("ws", "openrouter");
        assert_eq!(params.workspace_id, "ws");
        assert_eq!(params.provider, "openrouter");

        let params = provider_list_transcription_models_params("ws", "local");
        assert_eq!(params.workspace_id, "ws");
        assert_eq!(params.provider, "local");

        let params = cli_runtime_list_models_params("ws", "codex_work");
        assert_eq!(params.workspace_id, "ws");
        assert_eq!(params.runtime_id, "codex_work");
    }
}
