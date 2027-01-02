//! Draft-owned model selection sessions. Shells retain only controls and overlay state.
use super::{
    capabilities::composer_capability_target_for_provider,
    catalog::{ComposerCatalogRequest, ComposerCatalogRequestState},
    model_selection::ModelSelectorSelection,
    store::{ComposerOperationIdentity, ComposerStore, DraftId},
};
use crate::{
    core::{ClientCore, ClientDemand, ClientMutationAuthority, ClientScope, ClientTransition},
    providers::{
        list::{self, ProviderModelSelectorState},
        presentation,
    },
};
pub use pioneer_protocol::ProviderModelInfo;
use pioneer_protocol::{ProviderListModelsResponse, ProviderListResponse, RuntimeSummary};
use std::sync::{Arc, mpsc};

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct ComposerModelPickerProvider {
    pub id: String,
    pub label: String,
    pub cli_runtime: bool,
    pub capability_target: super::capabilities::ComposerCapabilityTarget,
    pub mcp_readiness_reason: Option<crate::providers::diagnostics::CliRuntimeMcpReadinessReason>,
}
#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct ComposerModelPickerPublication {
    #[serde(default)]
    pub purpose: pioneer_protocol::ModelPurpose,
    pub provider_rows: Vec<ComposerModelPickerProvider>,
    pub reasoning_rows: Vec<presentation::ReasoningEffortRow>,
    pub selected_provider_ready: bool,
    pub identity: ComposerOperationIdentity,
    pub revision: u64,
    pub selector: ProviderModelSelectorState,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub context_rows: Vec<presentation::ContextWindowRow>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub service_rows: Vec<presentation::ServiceModeRow>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub default_reasoning_only: bool,
    pub selected_reasoning_effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected_context_window: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected_service_mode: Option<pioneer_protocol::NativeServiceModeSelection>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected_context_authority: Option<String>,
    pub deferred: bool,
    pub closed: bool,
    pub providers_request: ComposerCatalogRequest,
    pub models_request: ComposerCatalogRequest,
    #[serde(skip)]
    pub models_auth: (u64, Option<u64>),
}
pub(super) fn model_matches_purpose(
    model: &ProviderModelInfo,
    purpose: pioneer_protocol::ModelPurpose,
) -> bool {
    purpose.media_output().is_none_or(|modality| {
        model.active != Some(false)
            && model
                .capabilities
                .output_modalities
                .as_ref()
                .is_some_and(|output| {
                    output
                        .iter()
                        .any(|value| value.eq_ignore_ascii_case(modality))
                })
    })
}

impl ComposerModelPickerPublication {
    fn use_published_models(&mut self, saved: &super::target::SavedTarget) {
        self.selector.set_published_providers(
            saved
                .executors
                .iter()
                .map(|e| {
                    (
                        super::target::provider_key(e),
                        super::target::provider_label(e),
                    )
                })
                .collect(),
        );
        self.providers_request.state = ComposerCatalogRequestState::Ready;
        self.models_request.state = ComposerCatalogRequestState::Ready;
        if let Some(provider) = self.selector.selected_provider().map(str::to_owned)
            && let Some(e) = saved
                .executors
                .iter()
                .find(|e| super::target::provider_key(e) == provider)
        {
            let models = e
                .executor
                .models
                .iter()
                .map(|m| ProviderModelInfo {
                    id: m.id.clone(),
                    name: Some(m.display_name.clone()),
                    provider: provider.clone(),
                    capabilities: pioneer_protocol::ProviderModelCapabilities {
                        reasoning: m.reasoning.clone(),
                        ..Default::default()
                    },
                    limits: Default::default(),
                    active: Some(true),
                    created: None,
                    owned_by: None,
                    service_modes: None,
                    context_authority: None,
                    context_tiers: None,
                    description: m.description.clone(),
                    transcription: None,
                    pricing: None,
                    family: None,
                    lifecycle_status: None,
                })
                .collect();
            self.selector
                .apply_provider_models_success(ProviderListModelsResponse { provider, models });
            self.validate_effort();
        }
    }
    pub fn selection(&self) -> ModelSelectorSelection {
        let (provider, model) = self.selector.selection_parts();
        ModelSelectorSelection {
            provider,
            model,
            selected_reasoning_effort: self.selected_reasoning_effort.clone(),
            selected_context_window: self.selected_context_window.clone(),
            selected_service_mode: self.selected_service_mode.clone(),
            selected_context_authority: self.selected_context_authority.clone(),
        }
    }
    pub fn reasoning_rows(&self) -> Vec<presentation::ReasoningEffortRow> {
        if self.purpose.is_media() {
            return vec![];
        }
        self.selector
            .models()
            .iter()
            .find(|m| Some(m.id.as_str()) == self.selector.selected_model())
            .map(|model| {
                presentation::reasoning_effort_rows_for_model(
                    model,
                    self.selected_reasoning_effort.as_deref(),
                )
            })
            .unwrap_or_default()
    }
    fn validate_effort(&mut self) {
        if self
            .selector
            .models()
            .iter()
            .any(|model| Some(model.id.as_str()) == self.selector.selected_model())
            && self.selected_reasoning_effort.is_some()
            && !self.reasoning_rows().iter().any(|r| r.selected)
        {
            self.selected_reasoning_effort = None;
        }
    }
}
#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ComposerModelPickerIntent {
    Open {
        thread_id: String,
        draft_id: DraftId,
        deferred: bool,
    },
    SelectProvider {
        identity: ComposerOperationIdentity,
        provider: String,
    },
    SelectModel {
        identity: ComposerOperationIdentity,
        model: String,
    },
    SelectServiceMode {
        identity: ComposerOperationIdentity,
        id: String,
    },
    SelectContextWindow {
        identity: ComposerOperationIdentity,
        window: Option<u64>,
    },
    SelectReasoningEffort {
        identity: ComposerOperationIdentity,
        effort: Option<String>,
    },
    RetryProviders {
        identity: ComposerOperationIdentity,
    },
    RetryModels {
        identity: ComposerOperationIdentity,
    },
    Commit {
        identity: ComposerOperationIdentity,
    },
    Close {
        identity: ComposerOperationIdentity,
    },
}
#[derive(Clone)]
enum RequestKind {
    Providers,
    Models(String),
}
#[derive(Clone)]
struct ModelPickerWork {
    purpose: pioneer_protocol::ModelPurpose,
    identity: ComposerOperationIdentity,
    generation: u64,
    workspace: String,
    auth: (u64, Option<u64>),
    kind: RequestKind,
    selected_acp_model: Option<String>,
    refresh: bool,
}
enum ModelPickerResult {
    Providers(Result<ProviderListResponse, String>),
    Models(Result<ProviderListModelsResponse, String>),
}
enum PickerWork {
    Model(ModelPickerWork),
    Target(super::target::TargetWork),
}
#[derive(Default)]
pub(crate) struct ComposerModelPickerController {
    sender: Option<mpsc::SyncSender<PickerWork>>,
    task: Option<std::thread::JoinHandle<()>>,
}
impl ComposerModelPickerController {
    pub(crate) fn stop(&mut self) {
        self.sender.take();
    }
}
impl Drop for ComposerModelPickerController {
    fn drop(&mut self) {
        self.stop();
        if let Some(task) = self.task.take()
            && task.thread().id() != std::thread::current().id()
        {
            let _ = task.join();
        }
    }
}
impl ClientCore {
    pub fn composer_model_picker_snapshot(
        &self,
        thread: &str,
    ) -> Option<Arc<ComposerModelPickerPublication>> {
        self.composer_store
            .lock()
            .expect("composer store poisoned")
            .model_pickers
            .get(thread)
            .cloned()
    }
    fn model_picker_noop(&self) -> ClientTransition {
        self.transition(&ClientMutationAuthority { _private: () }, vec![], vec![])
    }
    fn model_picker_allowed(&self, thread: &str, workspace: &str) -> bool {
        self.thread_capability_snapshot(super::store::composer_target_thread(thread))
            .and_then(|p| p.snapshot.clone())
            .or_else(|| self.authorization_snapshot(Some(workspace), None))
            .is_some_and(|snapshot| {
                let capabilities =
                    crate::authorization::principal_presentation_capabilities(&snapshot);
                capabilities.can_use_providers || capabilities.can_use_cli_runtimes
            })
    }
    pub(super) fn resume_composer_model_picker_models(&self, thread: &str) {
        let Some(current) = self.composer_model_picker_snapshot(thread).filter(|p| {
            !p.closed
                && p.selected_provider_ready
                && p.models_request.state == ComposerCatalogRequestState::Idle
        }) else {
            return;
        };
        if let Some(provider) = current.selector.selected_provider() {
            self.request_composer_model_picker_with_refresh(
                current.identity.clone(),
                RequestKind::Models(provider.to_owned()),
                false,
                false,
            );
        }
    }
    pub(super) fn sync_composer_model_picker_runtimes(
        &self,
        store: &mut ComposerStore,
        thread: &str,
        runtimes: Vec<RuntimeSummary>,
    ) {
        let Some(current) = store
            .model_pickers
            .get(thread)
            .filter(|p| !p.closed && !store.model_picker_suspended.contains(thread))
            .cloned()
        else {
            return;
        };
        if store
            .drafts
            .get(thread)
            .is_some_and(|d| d.targets.saved.is_some())
            || !current.selector.mode().has_cli_runtimes()
            || current.selector.cli_runtimes() == runtimes.as_slice()
        {
            return;
        }
        let mut next = (*current).clone();
        if next.selector.selected_cli_catalog_changed(&runtimes) {
            // Reset both state and identity before accepting another response.
            next.models_request = Default::default();
        }
        next.selector.sync_cli_runtime_snapshot(runtimes);
        self.publish_composer_model_picker(store, next);
    }
    fn publish_composer_model_picker(
        &self,
        store: &mut ComposerStore,
        mut next: ComposerModelPickerPublication,
    ) -> ClientTransition {
        next.provider_rows = next
            .selector
            .provider_rows()
            .into_iter()
            .map(|row| {
                let published = row.kind == list::ProviderModelSelectorProviderKind::Published;
                let runtime_id = list::runtime_id_from_cli_runtime_provider_key(
                    next.selector.provider_catalog_key(&row.id),
                );
                // A remote runtime with the same name must never inherit local readiness.
                let runtime = runtime_id.filter(|_| !published).and_then(|id| {
                    next.selector
                        .cli_runtimes()
                        .iter()
                        .find(|r| r.runtime_id == id)
                });
                ComposerModelPickerProvider {
                    capability_target: composer_capability_target_for_provider(
                        (!published).then_some(row.id.as_str()),
                        next.selector.cli_runtimes(),
                    ),
                    mcp_readiness_reason: runtime
                        .and_then(crate::providers::diagnostics::cli_runtime_mcp_readiness_reason),
                    cli_runtime: runtime.is_some() || (published && runtime_id.is_some()),
                    id: row.id,
                    label: row.label,
                }
            })
            .collect();
        next.service_rows = next
            .selector
            .service_rows(next.selected_service_mode.as_ref());
        next.default_reasoning_only = next
            .selector
            .service_default_reasoning_only(next.selected_service_mode.as_ref());
        next.context_rows = next.selector.context_rows(
            next.selected_context_window,
            next.selected_context_authority.as_deref(),
        );
        next.reasoning_rows = if next.default_reasoning_only {
            vec![]
        } else {
            next.reasoning_rows()
        };
        if next
            .selected_service_mode
            .as_ref()
            .is_some_and(|mode| mode.id == "pro")
        {
            next.reasoning_rows
                .retain(|row| !matches!(row.effort.as_str(), "none" | "off"));
        }
        if next.purpose.is_media() {
            next.default_reasoning_only = false;
            next.reasoning_rows.clear();
            next.context_rows.clear();
            next.service_rows.clear();
            next.selected_reasoning_effort = None;
            next.selected_context_window = None;
            next.selected_context_authority = None;
            next.selected_service_mode = None;
        }
        next.selected_provider_ready = list::provider_ready_for_model_selector(
            next.selector.selected_provider(),
            next.selector.cli_runtimes(),
        );
        if store
            .drafts
            .get(&next.identity.thread_id)
            .is_some_and(|d| d.targets.saved.is_some())
        {
            next.selected_provider_ready = next
                .provider_rows
                .iter()
                .any(|e| Some(e.id.as_str()) == next.selector.selected_provider());
            next.context_rows.clear();
            next.service_rows.clear();
        }
        let scope = ClientScope::ComposerModelPicker {
            thread_id: next.identity.thread_id.clone(),
        };
        next.revision = store
            .model_pickers
            .get(&next.identity.thread_id)
            .map_or_else(
                || {
                    self.snapshot(&scope)
                        .map_or(0, |p| p.revisions().scoped().get())
                },
                |p| p.revision,
            )
            .checked_add(1)
            .expect("composer model picker revision exhausted");
        let revision = next.revision;
        let next = Arc::new(next);
        store
            .model_pickers
            .insert(next.identity.thread_id.clone(), next.clone());
        self.publish(
            &ClientMutationAuthority { _private: () },
            scope,
            crate::threads::registry::revisions(revision),
            next,
            vec![],
        )
    }
    pub fn composer_model_picker_intent(
        &self,
        intent: ComposerModelPickerIntent,
    ) -> ClientTransition {
        if self.is_stopped() {
            return self.reject_intent();
        }
        if let ComposerModelPickerIntent::Open {
            thread_id,
            draft_id,
            deferred,
        } = intent
        {
            let Some(workspace) = self
                .thread_coordinator_snapshot(super::store::composer_target_thread(&thread_id))
                .map(|p| p.workspace_id.clone())
            else {
                return self.reject_intent();
            };
            if !self.model_picker_allowed(&thread_id, &workspace) {
                return self.reject_intent();
            }
            let mut store = self.composer_store.lock().expect("composer store poisoned");
            let Some(draft) = store
                .drafts
                .get(&thread_id)
                .filter(|p| p.draft_id() == draft_id)
                .cloned()
            else {
                return self.model_picker_noop();
            };
            if store.suspended.contains(&thread_id)
                || store.model_picker_suspended.contains(&thread_id)
                || store
                    .model_pickers
                    .get(&thread_id)
                    .is_some_and(|p| !p.closed)
            {
                return self.model_picker_noop();
            }
            store.next_operation = store
                .next_operation
                .checked_add(1)
                .expect("composer operation generation exhausted");
            let identity = ComposerOperationIdentity {
                thread_id: thread_id.clone(),
                draft_id,
                generation: store.next_operation,
            };
            let purpose = draft.domain().selected_mode.model_purpose();
            // Loading and rendering must use the same sources as discovery.
            let mode = if purpose == pioneer_protocol::ModelPurpose::Speech {
                list::ProviderModelSelectorMode::Speech
            } else if purpose == pioneer_protocol::ModelPurpose::Video {
                list::ProviderModelSelectorMode::Video
            } else if purpose == pioneer_protocol::ModelPurpose::Image {
                list::ProviderModelSelectorMode::Image
            } else {
                list::ProviderModelSelectorMode::Chat
            };
            let mut next = ComposerModelPickerPublication {
                purpose,
                context_rows: vec![],
                service_rows: vec![],
                default_reasoning_only: false,
                provider_rows: vec![],
                reasoning_rows: vec![],
                selected_provider_ready: false,
                identity: identity.clone(),
                revision: 0,
                selector: ProviderModelSelectorState::new_with_mode(
                    draft.domain().selected_provider.clone(),
                    draft.domain().selected_model.clone(),
                    mode,
                ),
                selected_reasoning_effort: draft.domain().selected_reasoning_effort.clone(),
                selected_context_window: draft.domain().selected_context_window,
                selected_service_mode: draft.domain().selected_service_mode.clone(),
                selected_context_authority: draft.domain().selected_context_authority.clone(),
                deferred,
                closed: false,
                providers_request: Default::default(),
                models_request: Default::default(),
                models_auth: Default::default(),
            };
            if let Some(saved) = &draft.targets.saved {
                let chosen = saved.destination.as_ref();
                let provider = chosen
                    .and_then(|d| {
                        saved.executors.iter().find(|e| {
                            d.identity == e.identity && d.provider == e.executor.provider_id
                        })
                    })
                    .map(super::target::provider_key);
                next.selector = ProviderModelSelectorState::new_with_mode(
                    provider,
                    chosen.map(|d| d.model.clone()),
                    mode,
                );
                next.selected_reasoning_effort = chosen.and_then(|d| d.effort.clone());
                next.selected_context_window = None;
                next.selected_context_authority = None;
                next.selected_service_mode = None;
                next.use_published_models(saved);
                return self.publish_composer_model_picker(&mut store, next);
            }
            // Let the interactive picker own discovery while it is open.
            // Releasing the background waiter keeps other consumers intact.
            if matches!(
                draft.selected_model_request(),
                Some(super::model_display::ComposerModelDisplayRequestState::Loading)
            ) {
                self.invalidate_composer_model_display(&mut store, &thread_id);
            }
            let transition = self.publish_composer_model_picker(&mut store, next);
            drop(store);
            if mode.has_cli_runtimes() {
                self.observe_composer_runtime(&identity.thread_id, Some(identity.draft_id), true);
            }
            self.request_composer_model_picker(identity, RequestKind::Providers, false);
            return transition;
        }
        let identity = match &intent {
            ComposerModelPickerIntent::SelectProvider { identity, .. }
            | ComposerModelPickerIntent::SelectModel { identity, .. }
            | ComposerModelPickerIntent::SelectServiceMode { identity, .. }
            | ComposerModelPickerIntent::SelectContextWindow { identity, .. }
            | ComposerModelPickerIntent::SelectReasoningEffort { identity, .. }
            | ComposerModelPickerIntent::RetryProviders { identity }
            | ComposerModelPickerIntent::RetryModels { identity }
            | ComposerModelPickerIntent::Commit { identity }
            | ComposerModelPickerIntent::Close { identity } => identity.clone(),
            _ => unreachable!(),
        };
        if matches!(intent, ComposerModelPickerIntent::RetryProviders { .. }) {
            if self
                .composer_model_picker_snapshot(&identity.thread_id)
                .is_some_and(|picker| picker.purpose == pioneer_protocol::ModelPurpose::Chat)
            {
                self.observe_composer_runtime(&identity.thread_id, Some(identity.draft_id), true);
            }
            return self.request_composer_model_picker(identity, RequestKind::Providers, true);
        }
        if matches!(intent, ComposerModelPickerIntent::RetryModels { .. }) {
            let Some(provider) = self
                .composer_model_picker_snapshot(&identity.thread_id)
                .and_then(|p| p.selector.selected_provider().map(str::to_owned))
            else {
                return self.model_picker_noop();
            };
            return self.request_composer_model_picker(
                identity,
                RequestKind::Models(provider),
                true,
            );
        }
        let Some(workspace) = self
            .thread_coordinator_snapshot(super::store::composer_target_thread(&identity.thread_id))
            .map(|p| p.workspace_id.clone())
        else {
            return self.model_picker_noop();
        };
        if !matches!(intent, ComposerModelPickerIntent::Close { .. })
            && !self.model_picker_allowed(&identity.thread_id, &workspace)
        {
            return self.reject_intent();
        }
        let mut store = self.composer_store.lock().expect("composer store poisoned");
        if !model_picker_matches(&store, &identity) {
            return self.model_picker_noop();
        }
        let current = store
            .model_pickers
            .get(&identity.thread_id)
            .expect("matched picker")
            .clone();
        let mut next = (*current).clone();
        let mut request = None;
        let mut apply = !next.deferred;
        match intent {
            ComposerModelPickerIntent::SelectProvider { provider, .. } => {
                if next.selector.selected_provider() == Some(provider.as_str()) {
                    return self.model_picker_noop();
                }
                if !next.provider_rows.iter().any(|p| p.id == provider) {
                    return self.reject_intent();
                }
                next.selector.select_provider(provider.clone());
                next.selected_reasoning_effort = None;
                next.selected_context_window = None;
                next.selected_service_mode = None;
                next.selected_context_authority = None;
                next.models_request = Default::default();
                request = Some(RequestKind::Models(provider));
            }
            ComposerModelPickerIntent::SelectModel { model, .. } => {
                if next.selector.selected_model() == Some(model.as_str()) {
                    return self.model_picker_noop();
                }
                if !next.selector.models().iter().any(|m| m.id == model) {
                    return self.reject_intent();
                }
                next.selector.set_selected_model(model);
                if next.selector.selected_acp_model().is_some() {
                    next.models_request = Default::default();
                    request = next
                        .selector
                        .selected_provider()
                        .map(|p| RequestKind::Models(p.to_owned()));
                }
                next.selected_reasoning_effort = None;
                next.selected_context_window = None;
                next.selected_service_mode = None;
                next.selected_context_authority = None;
            }
            ComposerModelPickerIntent::SelectServiceMode { id, .. } => {
                let Some(model) = next
                    .selector
                    .models()
                    .iter()
                    .find(|model| Some(model.id.as_str()) == next.selector.selected_model())
                else {
                    return self.reject_intent();
                };
                if !next
                    .selector
                    .service_rows(next.selected_service_mode.as_ref())
                    .iter()
                    .any(|row| row.id == id && row.available)
                {
                    return self.reject_intent();
                }
                let Some(choice) = presentation::service_mode_choice(model, &id) else {
                    return self.reject_intent();
                };
                next.selected_service_mode = choice;
            }
            ComposerModelPickerIntent::SelectContextWindow { window, .. } => {
                let rows = next.selector.context_rows(
                    next.selected_context_window,
                    next.selected_context_authority.as_deref(),
                );
                if rows.is_empty() || !rows.iter().any(|row| row.window == window) {
                    return self.reject_intent();
                }
                next.selected_context_authority = window.and_then(|_| {
                    next.selector
                        .models()
                        .iter()
                        .find(|model| Some(model.id.as_str()) == next.selector.selected_model())
                        .and_then(|model| model.context_authority.clone())
                });
                next.selected_context_window = window;
            }
            ComposerModelPickerIntent::SelectReasoningEffort { effort, .. } => {
                if effort.is_some()
                    && next
                        .selector
                        .service_default_reasoning_only(next.selected_service_mode.as_ref())
                {
                    return self.reject_intent();
                }
                if next.selected_reasoning_effort == effort {
                    return self.model_picker_noop();
                }
                if effort.as_ref().is_some_and(|effort| {
                    !next.reasoning_rows().iter().any(|r| &r.effort == effort)
                }) {
                    return self.reject_intent();
                }
                if next
                    .selected_service_mode
                    .as_ref()
                    .is_some_and(|mode| mode.id == "pro")
                    && effort
                        .as_deref()
                        .is_some_and(|effort| matches!(effort, "none" | "off"))
                {
                    return self.reject_intent();
                }
                next.selected_reasoning_effort = effort;
            }
            ComposerModelPickerIntent::Commit { .. } => {
                apply = true;
                next.closed = true;
            }
            ComposerModelPickerIntent::Close { .. } => {
                apply = false;
                next.closed = true;
            }
            _ => unreachable!(),
        }
        let saved = store
            .drafts
            .get(&identity.thread_id)
            .and_then(|d| d.targets.saved.as_ref());
        if let Some(saved) = saved
            && request.is_some()
        {
            next.use_published_models(saved);
            request = None;
        }
        let remote = saved.is_some();
        let closed = next.closed;
        if apply {
            self.apply_composer_model_picker_selection(&mut store, &next, &workspace);
        }
        let transition = self.publish_composer_model_picker(&mut store, next);
        drop(store);
        if let Some(request) = request {
            self.request_composer_model_picker(identity.clone(), request, false);
        }
        if (apply || closed) && !remote {
            // Reconcile the applied provider from the retained runtime snapshot,
            // outside the composer lock and without requesting a runtime refresh.
            self.observe_composer_runtime(&identity.thread_id, None, false);
            self.observe_composer_model_display(&identity.thread_id, None);
        }
        transition
    }
    fn request_composer_model_picker(
        &self,
        identity: ComposerOperationIdentity,
        kind: RequestKind,
        retry: bool,
    ) -> ClientTransition {
        self.request_composer_model_picker_with_refresh(identity, kind, retry, true)
    }
    fn request_composer_model_picker_with_refresh(
        &self,
        identity: ComposerOperationIdentity,
        kind: RequestKind,
        retry: bool,
        refresh: bool,
    ) -> ClientTransition {
        let Some(workspace) = self
            .thread_coordinator_snapshot(super::store::composer_target_thread(&identity.thread_id))
            .map(|p| p.workspace_id.clone())
        else {
            return self.model_picker_noop();
        };
        if self.is_stopped() || !self.model_picker_allowed(&identity.thread_id, &workspace) {
            return self.reject_intent();
        }
        let auth = self.current_auth_ticket();
        let mut store = self.composer_store.lock().expect("composer store poisoned");
        if !model_picker_matches(&store, &identity)
            || store
                .drafts
                .get(&identity.thread_id)
                .is_some_and(|d| d.targets.saved.is_some())
        {
            return self.model_picker_noop();
        }
        let current = store
            .model_pickers
            .get(&identity.thread_id)
            .expect("matched picker");
        let mut next = (**current).clone();
        let request = match &kind {
            RequestKind::Providers => &mut next.providers_request,
            RequestKind::Models(provider) => {
                if next.selector.selected_provider() != Some(provider.as_str()) {
                    return self.model_picker_noop();
                }
                &mut next.models_request
            }
        };
        if request.state == ComposerCatalogRequestState::Loading
            || (!retry && request.state != ComposerCatalogRequestState::Idle)
        {
            return self.model_picker_noop();
        }
        store.next_operation = store
            .next_operation
            .checked_add(1)
            .expect("composer model request generation exhausted");
        let generation = store.next_operation;
        *request = ComposerCatalogRequest {
            generation,
            state: ComposerCatalogRequestState::Loading,
        };
        match &kind {
            RequestKind::Providers => next.selector.mark_providers_loading(),
            RequestKind::Models(_) => {
                next.selector.preload_selected_provider_models();
            }
        }
        let purpose = next.purpose;
        let selected_acp_model = next.selector.selected_acp_model().map(str::to_owned);
        let transition = self.publish_composer_model_picker(&mut store, next);
        drop(store);
        let work = ModelPickerWork {
            purpose,
            selected_acp_model,
            identity,
            generation,
            workspace,
            auth,
            kind,
            refresh,
        };
        if !self
            .composer_model_picker_requests
            .lock()
            .expect("model picker poisoned")
            .sender
            .as_ref()
            .is_some_and(|tx| tx.try_send(PickerWork::Model(work.clone())).is_ok())
        {
            let message = "Model picker request queue unavailable".to_owned();
            let result = match work.kind {
                RequestKind::Providers => ModelPickerResult::Providers(Err(message)),
                RequestKind::Models(_) => ModelPickerResult::Models(Err(message)),
            };
            self.complete_composer_model_picker(work, result);
        }
        transition
    }
    fn model_picker_work_current(&self, work: &ModelPickerWork) -> bool {
        if self.is_stopped() || self.current_auth_ticket() != work.auth {
            return false;
        }
        let store = self.composer_store.lock().expect("composer store poisoned");
        model_picker_work_matches(&store, work) && self.model_picker_catalog_current(&store, work)
    }
    fn model_picker_catalog_current(&self, store: &ComposerStore, work: &ModelPickerWork) -> bool {
        if !matches!(&work.kind, RequestKind::Models(_)) {
            return true;
        }
        store
            .model_pickers
            .get(&work.identity.thread_id)
            .is_some_and(|picker| {
                self.cli_catalog_matches_runtime_publication(
                    &work.workspace,
                    picker.selector.selected_provider(),
                    picker.selector.cli_runtimes(),
                )
            })
    }
    fn complete_composer_model_picker(&self, work: ModelPickerWork, result: ModelPickerResult) {
        if !self.model_picker_work_current(&work) {
            return;
        }
        let mut store = self.composer_store.lock().expect("composer store poisoned");
        if !model_picker_work_matches(&store, &work)
            || !self.model_picker_catalog_current(&store, &work)
        {
            return;
        }
        let mut next = (**store
            .model_pickers
            .get(&work.identity.thread_id)
            .expect("matched picker"))
        .clone();
        let mut model_request = None;
        match result {
            ModelPickerResult::Providers(api) => {
                let mut error = None;
                match api {
                    Ok(mut response) => {
                        if next.purpose.is_media() {
                            response.providers.retain(|provider| {
                                (if next.purpose == pioneer_protocol::ModelPurpose::Speech {
                                    provider.capabilities.speech_generation
                                } else if next.purpose == pioneer_protocol::ModelPurpose::Video {
                                    provider.capabilities.video_generation
                                } else {
                                    provider.capabilities.image_generation
                                }) && list::is_api_provider_key(&provider.name)
                            });
                        }
                        next.selector.apply_provider_list_success(response)
                    }
                    Err(message) => {
                        next.selector.apply_provider_list_error(message.clone());
                        error = Some(message);
                    }
                }
                if next.selector.mode().has_cli_runtimes() {
                    next.selector
                        .sync_cli_runtime_snapshot(Self::composer_runtime_rows(
                            &store,
                            &work.identity.thread_id,
                        ));
                }
                next.providers_request.state = if let Some(message) = error {
                    ComposerCatalogRequestState::Failed { message }
                } else {
                    ComposerCatalogRequestState::Ready
                };
                if (next.purpose == pioneer_protocol::ModelPurpose::Chat
                    || next
                        .selector
                        .selected_provider()
                        .is_some_and(list::is_api_provider_key))
                    && let Some(provider) = next.selector.preload_selected_provider_models()
                {
                    next.models_request = Default::default();
                    model_request = Some(RequestKind::Models(provider));
                }
            }
            ModelPickerResult::Models(result) => match result {
                Ok(mut response) => {
                    if next.purpose.is_media() {
                        response
                            .models
                            .retain(|model| model_matches_purpose(model, next.purpose));
                    }
                    next.selector.apply_provider_models_success(response);
                    next.models_request.state = ComposerCatalogRequestState::Ready;
                    next.models_auth = work.auth;
                    next.validate_effort();
                }
                Err(message) => {
                    if let RequestKind::Models(provider) = &work.kind {
                        next.selector
                            .apply_provider_models_error(provider, message.clone());
                    }
                    next.models_request.state = ComposerCatalogRequestState::Failed { message };
                }
            },
        }
        let apply_effort = !next.deferred
            && store
                .drafts
                .get(&work.identity.thread_id)
                .is_some_and(|draft| {
                    draft.domain().selected_provider.as_deref() == next.selector.selected_provider()
                        && draft.domain().selected_model.as_deref()
                            == next.selector.selected_model()
                        && draft.domain().selected_reasoning_effort
                            != next.selected_reasoning_effort
                });
        if apply_effort {
            self.apply_composer_model_picker_selection(&mut store, &next, &work.workspace);
        }
        self.publish_composer_model_picker(&mut store, next);
        drop(store);
        if apply_effort {
            self.observe_composer_runtime(&work.identity.thread_id, None, false);
            self.observe_composer_model_display(&work.identity.thread_id, None);
        }
        if let Some(kind) = model_request {
            self.request_composer_model_picker(work.identity, kind, false);
        }
    }
    // Teardown can run under the authorization lock. Only dismissal of the
    // picker on a live composer may resume observations that read authorization.
    pub(crate) fn cancel_composer_model_picker(&self, thread: &str) -> bool {
        let mut store = self.composer_store.lock().expect("composer store poisoned");
        if let Some(current) = store.model_pickers.get(thread).cloned() {
            let mut next = (*current).clone();
            next.closed = true;
            next.selector =
                ProviderModelSelectorState::new_with_mode(None, None, next.selector.mode());
            next.selected_reasoning_effort = None;
            next.selected_context_window = None;
            next.selected_service_mode = None;
            next.selected_context_authority = None;
            next.providers_request.state = ComposerCatalogRequestState::Cancelled;
            next.models_request.state = ComposerCatalogRequestState::Cancelled;
            self.publish_composer_model_picker(&mut store, next);
            store.model_pickers.remove(thread);
            return !current.closed && !store.suspended.contains(thread);
        }
        false
    }

    fn dismiss_composer_model_picker(&self, thread: &str) {
        if self.cancel_composer_model_picker(thread) {
            self.observe_composer_runtime(thread, None, false);
            self.observe_composer_model_display(thread, None);
        }
    }

    pub(crate) fn composer_model_picker_subscription_changed(
        &self,
        scope: &ClientScope,
        added: bool,
    ) {
        let ClientScope::ComposerModelPicker { thread_id } = scope else {
            return;
        };
        let mut store = self.composer_store.lock().expect("composer store poisoned");
        if !self.composer_surface_is_open(super::store::ComposerSurface::for_scope(scope)) {
            return;
        }
        let count = store
            .model_picker_subscriptions
            .entry(thread_id.clone())
            .or_default();
        if added {
            *count += 1;
            store.model_picker_suspended.remove(thread_id);
        } else {
            *count = count.saturating_sub(1);
            if *count == 0 {
                store.model_picker_subscriptions.remove(thread_id);
                drop(store);
                self.dismiss_composer_model_picker(thread_id);
            }
        }
    }
    pub(crate) fn composer_model_picker_demand_changed(
        &self,
        scope: &ClientScope,
        demand: ClientDemand,
    ) {
        let ClientScope::ComposerModelPicker { thread_id } = scope else {
            return;
        };
        let mut store = self.composer_store.lock().expect("composer store poisoned");
        if !self.composer_surface_is_open(super::store::ComposerSurface::for_scope(scope)) {
            return;
        }
        if demand != ClientDemand::Suspended {
            store.model_picker_suspended.remove(thread_id);
            return;
        }
        store.model_picker_suspended.insert(thread_id.clone());
        drop(store);
        self.dismiss_composer_model_picker(thread_id);
    }
    pub(super) fn enqueue_target(&self, work: super::target::TargetWork) -> bool {
        self.composer_model_picker_requests
            .lock()
            .expect("model picker poisoned")
            .sender
            .as_ref()
            .is_some_and(|tx| tx.try_send(PickerWork::Target(work)).is_ok())
    }
    pub(crate) fn start_composer_model_picker_controller(self: &Arc<Self>) {
        let (sender, receiver) = mpsc::sync_channel::<PickerWork>(64);
        let weak = Arc::downgrade(self);
        let task = std::thread::Builder::new()
            .name("client-composer-model-picker".into())
            .spawn(move || {
                while let Ok(work) = receiver.recv() {
                    let Some(core) = weak.upgrade() else {
                        return;
                    };
                    let work = match work {
                        PickerWork::Target(query) => {
                            core.load_target(query);
                            continue;
                        }
                        PickerWork::Model(work) => work,
                    };
                    if !core.model_picker_work_current(&work) {
                        continue;
                    }
                    use crate::providers::store::ProviderCollectionKey;
                    let key = match &work.kind {
                        RequestKind::Providers => {
                            ProviderCollectionKey::catalog(work.workspace.clone())
                        }
                        RequestKind::Models(provider) => ProviderCollectionKey::models(
                            work.workspace.clone(),
                            provider.clone(),
                            work.purpose,
                        ),
                    };
                    let read = core.read_provider_collection(key, work.refresh);
                    drop(core);
                    let publication = read.and_then(|read| {
                        read.wait_for_picker(work.selected_acp_model.as_deref(), || {
                            weak.upgrade()
                                .is_some_and(|core| core.model_picker_work_current(&work))
                        })
                    });
                    let result = match &work.kind {
                        RequestKind::Providers => ModelPickerResult::Providers(
                            publication
                                .and_then(|p| p.catalog_response())
                                .map_err(|error| {
                                    pioneer_protocol::sanitize_runtime_diagnostic_line(
                                        &error.to_string(),
                                    )
                                }),
                        ),
                        RequestKind::Models(_) => ModelPickerResult::Models(
                            publication
                                .and_then(|p| p.models_response())
                                .map_err(|error| {
                                    pioneer_protocol::sanitize_runtime_diagnostic_line(
                                        &error.to_string(),
                                    )
                                }),
                        ),
                    };
                    let Some(core) = weak.upgrade() else {
                        return;
                    };
                    core.complete_composer_model_picker(work, result);
                }
            })
            .expect("composer model picker worker could not start");
        let mut owner = self
            .composer_model_picker_requests
            .lock()
            .expect("composer model picker poisoned");
        owner.sender = Some(sender);
        owner.task = Some(task);
    }
}
fn model_picker_matches(store: &ComposerStore, identity: &ComposerOperationIdentity) -> bool {
    !store.suspended.contains(&identity.thread_id)
        && !store.model_picker_suspended.contains(&identity.thread_id)
        && store
            .drafts
            .get(&identity.thread_id)
            .is_some_and(|p| p.draft_id() == identity.draft_id)
        && store
            .model_pickers
            .get(&identity.thread_id)
            .is_some_and(|p| {
                p.identity == *identity
                    && !p.closed
                    && store
                        .drafts
                        .get(&identity.thread_id)
                        .is_some_and(|d| p.purpose == d.domain().selected_mode.model_purpose())
            })
}
fn model_picker_work_matches(store: &ComposerStore, work: &ModelPickerWork) -> bool {
    if !model_picker_matches(store, &work.identity) {
        return false;
    }
    let input = store
        .model_pickers
        .get(&work.identity.thread_id)
        .expect("matched picker");
    let request = match &work.kind {
        RequestKind::Providers => &input.providers_request,
        RequestKind::Models(provider) => {
            if input.selector.selected_provider() != Some(provider.as_str()) {
                return false;
            }
            &input.models_request
        }
    };
    request.generation == work.generation && request.state == ComposerCatalogRequestState::Loading
}

#[cfg(test)]
mod tests {
    use super::super::store::ComposerIntent;
    use super::*;
    use crate::composer::{
        model_display::{ComposerModelDisplayRequestState, test_support::FakeModelDisplay},
        state_machine::ComposerDomainAction,
        store::ComposerPublication,
    };
    use crate::core::ClientTransitionOutcome;
    use pioneer_protocol::*;

    struct ModelRequests(mpsc::Receiver<PickerWork>);

    impl ModelRequests {
        fn try_recv(&self) -> Result<ModelPickerWork, mpsc::TryRecvError> {
            match self.0.try_recv()? {
                PickerWork::Model(work) => Ok(work),
                PickerWork::Target(_) => {
                    panic!("unexpected execution target request in model picker test")
                }
            }
        }
    }

    fn fixture() -> (Arc<ClientCore>, ModelRequests) {
        let core = Arc::new(ClientCore::new());
        ClientMutationAuthority { _private: () }.accept_thread_capabilities_for_test(
            &core,
            AuthorizationCapabilitySnapshot {
                schema_version: AUTHORIZATION_CAPABILITY_SNAPSHOT_SCHEMA_VERSION,
                authorization_revision: 1,
                principal_id: PrincipalId::new("P00000000000000000001").unwrap(),
                role_key: "member".into(),
                role: AuthorizationRolePresentation {
                    key: "member".into(),
                    display_name: "Synthetic".into(),
                    description: String::new(),
                    built_in: false,
                },
                global: Default::default(),
                workspace: Some(AuthorizationWorkspaceCapabilitySnapshot {
                    workspace_id: "ws".into(),
                    capabilities: AuthorizationWorkspaceCapabilities {
                        can_use_providers: true,
                        can_use_cli_runtimes: true,
                        can_use_skills: true,
                        can_use_mcp: true,
                        ..Default::default()
                    },
                    operational_resources: AuthorizationOperationalResourceProjection {
                        providers: AuthorizationResourceSelector {
                            all: true,
                            ids: vec![],
                        },
                        provider_models_all: true,
                        cli_models_all: true,
                        cli_runtimes: AuthorizationResourceSelector {
                            all: true,
                            ids: vec![],
                        },
                        skills: AuthorizationResourceSelector {
                            all: true,
                            ids: vec![],
                        },
                        mcp_servers: AuthorizationResourceSelector {
                            all: true,
                            ids: vec![],
                        },
                        ..Default::default()
                    },
                    execution_draft_policy: AuthorizationExecutionDraftPolicyProjection {
                        fingerprint: "policy".into(),
                        resources: AuthorizationOperationalResourceProjection {
                            provider_models_all: true,
                            cli_models_all: true,
                            cli_runtimes: AuthorizationResourceSelector {
                                all: true,
                                ids: vec![],
                            },
                            providers: AuthorizationResourceSelector {
                                all: true,
                                ids: vec![],
                            },
                            skills: AuthorizationResourceSelector {
                                all: true,
                                ids: vec![],
                            },
                            mcp_servers: AuthorizationResourceSelector {
                                all: true,
                                ids: vec![],
                            },
                            ..Default::default()
                        },
                        permission_options: vec![],
                        can_attach_artifacts: false,
                        mcp_invocation_limits: Default::default(),
                    },
                }),
                thread: Some(AuthorizationThreadCapabilitySnapshot {
                    thread_id: "a".into(),
                    workspace_id: "ws".into(),
                    capabilities: AuthorizationThreadCapabilities {
                        can_start_turn: true,
                        ..Default::default()
                    },
                }),
            },
        );
        let mut capability = core
            .thread_capability_snapshot("a")
            .unwrap()
            .snapshot
            .clone()
            .unwrap();
        let workspace = capability.workspace.as_mut().unwrap();
        workspace.operational_resources = workspace.execution_draft_policy.resources.clone();
        workspace.operational_resources.fingerprint = "synthetic-policy".into();
        workspace.execution_draft_policy.resources = workspace.operational_resources.clone();
        assert_eq!(
            core.accept_authorization_projection(0, None, capability.clone()),
            crate::authorization::AuthorizationProjectionAcceptance::Accepted
        );
        core.upsert_thread(serde_json::from_value(serde_json::json!({
            "workspace_id":"ws", "id":"a", "preview":"", "mode":"Agent", "model":"model", "model_provider":"provider", "created_at":1,"updated_at":1,"status":"Idle","origin_kind":"user","sidebar_visibility":"visible","turns":[]
        })).unwrap());
        ClientMutationAuthority { _private: () }
            .accept_thread_capabilities_for_test(&core, capability);
        core.composer_intent(ComposerIntent::Open {
            thread_id: "a".into(),
            defaults: super::super::state_machine::ComposerDomainState {
                selected_mode: ThreadMode::Agent,
                ..Default::default()
            },
        });
        let (sender, receiver) = mpsc::sync_channel(64);
        core.composer_model_picker_requests.lock().unwrap().sender = Some(sender);
        (core, ModelRequests(receiver))
    }
    fn open(core: &ClientCore, deferred: bool) -> ComposerOperationIdentity {
        let draft_id = core.composer_snapshot("a").unwrap().draft_id();
        assert_eq!(
            core.composer_model_picker_intent(ComposerModelPickerIntent::Open {
                thread_id: "a".into(),
                draft_id,
                deferred
            })
            .outcome(),
            ClientTransitionOutcome::Changed
        );
        core.composer_model_picker_snapshot("a")
            .unwrap()
            .identity
            .clone()
    }
    fn providers() -> ModelPickerResult {
        ModelPickerResult::Providers(Ok(ProviderListResponse {
            providers: vec!["provider", "other"]
                .into_iter()
                .map(|name| {
                    serde_json::from_value(serde_json::json!({"name":name,"available":true,"capabilities":{"image_generation":true}}))
                        .unwrap()
                })
                .collect(),
            definitions: vec![],
        }))
    }
    fn models(provider: &str) -> ModelPickerResult {
        ModelPickerResult::Models(Ok(serde_json::from_value(serde_json::json!({"provider":provider,"models":[{"id":"one", "provider":provider,"name":"One", "limits":{}, "capabilities":{}}]})).unwrap()))
    }
    fn ready(core: &ClientCore, rx: &ModelRequests) {
        while let Ok(work) = rx.try_recv() {
            let result = match &work.kind {
                RequestKind::Providers => providers(),
                RequestKind::Models(provider) => models(provider),
            };
            core.complete_composer_model_picker(work, result);
        }
    }

    fn selection_fixture(
        provider: Option<&str>,
    ) -> (Arc<ClientCore>, ModelRequests, FakeModelDisplay) {
        let (core, rx) = fixture();
        let draft = core.composer_snapshot("a").unwrap();
        core.composer_intent(ComposerIntent::Domain {
            thread_id: "a".into(),
            draft_id: draft.draft_id(),
            action: ComposerDomainAction::SetModelSelectionFromUser {
                provider: provider.map(str::to_owned),
                model: provider.map(|_| "one".into()),
                capability_target: None,
            },
        });
        // Synthetic access only enables the normal display enqueue path. No
        // controller is started; both catalogs are completed through channels.
        core.transport_runtime()
            .ws_command_sender()
            .set_http_session_access_for_test(Some(crate::transport::http::GatewayHttpAccess {
                gateway_base_url: GatewayBaseUrl::parse_presentation("https://example.test")
                    .unwrap(),
                gateway_id: GatewayId::new("GAAAAAAAAAAAAAAAAAAAA").unwrap(),
                session_id: AuthSessionId::new("SAAAAAAAAAAAAAAAAAAAA").unwrap(),
                generation: 7,
                access_expires_at_unix: 1000,
                access_token: AuthSecretString::new("synthetic-token"),
            }));
        let display = FakeModelDisplay::install(&core);
        (core, rx, display)
    }

    fn runtime(id: &str, enabled: bool) -> RuntimeSummary {
        serde_json::from_value(serde_json::json!({
            "runtime_id":id, "kind":id, "display_name":id,
            "enabled":enabled, "status":{"state":"ready"},
            "capabilities":RuntimeCapabilities {
                supports_threads:true, supports_model_list:true, ..Default::default()
            }
        }))
        .unwrap()
    }

    fn ready_runtime_picker(
        core: &ClientCore,
        rx: &ModelRequests,
        deferred: bool,
        runtimes: Vec<RuntimeSummary>,
    ) -> ComposerOperationIdentity {
        ClientMutationAuthority { _private: () }.accept_composer_runtime_for_test(
            core,
            "a",
            CLIRuntimeListResponse {
                revision: 1,
                runtimes: runtimes.clone(),
            },
        );
        let identity = open(core, deferred);
        ready(core, rx);
        // Opening already requests a refresh. Finish it before selecting so an
        // accidental refresh on apply cannot hide behind an in-flight request.
        let request = core.provider_runtime_request_for_test("ws").unwrap();
        core.complete_provider_runtime_for_test(
            request,
            Ok(CLIRuntimeListResponse {
                revision: 2,
                runtimes,
            }),
        );
        assert!(core.provider_runtime_request_for_test("ws").is_none());
        assert!(rx.try_recv().is_err());
        identity
    }

    fn choose(
        core: &ClientCore,
        rx: &ModelRequests,
        identity: &ComposerOperationIdentity,
        provider: &str,
    ) {
        core.composer_model_picker_intent(ComposerModelPickerIntent::SelectProvider {
            identity: identity.clone(),
            provider: provider.into(),
        });
        core.complete_composer_model_picker(rx.try_recv().unwrap(), models(provider));
        core.composer_model_picker_intent(ComposerModelPickerIntent::SelectModel {
            identity: identity.clone(),
            model: "one".into(),
        });
    }

    fn published_selection(
        core: &ClientCore,
        provider: &str,
        ready: bool,
    ) -> Arc<ComposerPublication> {
        let published = core
            .snapshot(&ClientScope::Composer {
                thread_id: "a".into(),
            })
            .unwrap()
            .typed::<ComposerPublication>()
            .unwrap()
            .payload();
        assert!(Arc::ptr_eq(
            &published,
            &core.composer_snapshot("a").unwrap()
        ));
        assert_eq!(
            published.domain().selected_provider.as_deref(),
            Some(provider)
        );
        assert_eq!(published.domain().selected_model.as_deref(), Some("one"));
        assert_eq!(published.selected_provider_ready(), ready);
        assert_eq!(published.has_complete_model_selection(), ready);
        if list::runtime_id_from_cli_runtime_provider_key(provider).is_some() {
            let runtime = published.runtime_selection().unwrap();
            assert_eq!(runtime.identity.thread_id, published.thread_id());
            assert_eq!(runtime.identity.draft_id, published.draft_id());
            assert_eq!(
                runtime.selected_provider,
                published.domain().selected_provider
            );
            assert_eq!(runtime.selected_provider_ready, ready);
        }
        published
    }

    fn model_response(provider: &str) -> ProviderListModelsResponse {
        let ModelPickerResult::Models(Ok(response)) = models(provider) else {
            unreachable!()
        };
        response
    }

    #[test]
    fn published_models_use_provider_order_and_the_same_secondary_text_as_local_models() {
        use crate::composer::target::{SavedTarget, provider_key};
        use crate::providers::presentation::model_selector_model_secondary_text;
        use pioneer_protocol::linked_tasks::{ComposerExecutor, LinkedTaskTarget};

        let (core, _rx) = fixture();
        open(&core, true);
        let mut picker = (*core.composer_model_picker_snapshot("a").unwrap()).clone();
        let executor = ComposerExecutor {
            runtime_tools: None,
            identity: AgentIdentityId::new("A0000000000000000000A").unwrap(),
            name: "Codex".into(),
            executor: AgentToolExecutorModels {
                provider_id: "cli_runtime:codex".into(),
                display_name: "Codex".into(),
                backend: AgentToolBackendKind::Cli,
                models: vec![
                    AgentToolModelOption {
                        id: "z".into(),
                        display_name: "First model".into(),
                        description: Some("Provider description".into()),
                        reasoning: None,
                    },
                    AgentToolModelOption {
                        id: "a".into(),
                        display_name: "Second model".into(),
                        description: None,
                        reasoning: None,
                    },
                ],
                default_model_id: None,
                unavailable_reason: None,
            },
        };
        picker.selector.select_provider(provider_key(&executor));
        picker.use_published_models(&SavedTarget {
            gateway_name: "Remote".into(),
            workspace_name: "Workspace".into(),
            pair: LinkedTaskTarget {
                gateway_id: "remote".into(),
                publication_id: "space".into(),
            },
            executors: vec![executor],
            destination: None,
        });
        assert_eq!(picker.selector.provider_rows()[0].label, "Codex");
        let models = picker.selector.models();
        assert_eq!(models[0].id, "z");
        assert_eq!(
            model_selector_model_secondary_text(&models[0]).as_deref(),
            Some("Provider description")
        );
        assert_eq!(
            model_selector_model_secondary_text(&models[1]).as_deref(),
            Some("a")
        );
    }

    #[test]
    fn image_picker_accepts_new_api_providers_and_requires_verified_output() {
        let (core, rx) = fixture();
        let draft = core.composer_snapshot("a").unwrap();
        core.composer_intent(ComposerIntent::Domain {
            thread_id: "a".into(),
            draft_id: draft.draft_id(),
            action: ComposerDomainAction::SetModeFromUser {
                mode: ThreadMode::Image,
            },
        });
        let identity = open(&core, true);
        let request = rx.try_recv().unwrap();
        assert_eq!(request.purpose, pioneer_protocol::ModelPurpose::Image);
        assert!(
            core.composer_model_picker_snapshot("a")
                .unwrap()
                .selector
                .loading_providers()
        );
        let ModelPickerResult::Providers(Ok(mut catalog)) = providers() else {
            unreachable!()
        };
        catalog.providers[0].capabilities.image_generation = false;
        core.complete_composer_model_picker(request, ModelPickerResult::Providers(Ok(catalog)));
        let picker = core.composer_model_picker_snapshot("a").unwrap();
        assert!(picker.provider_rows.iter().all(|row| row.id != "provider"));
        assert_eq!(
            picker.selector.mode(),
            list::ProviderModelSelectorMode::Image
        );
        assert!(!picker.selector.loading_providers());
        assert!(
            picker
                .selector
                .provider_rows()
                .iter()
                .any(|row| row.id == "other")
        );
        assert!(picker.provider_rows.iter().any(|row| row.id == "other"));
        assert!(picker.provider_rows.iter().all(|row| !row.cli_runtime));
        core.composer_model_picker_intent(ComposerModelPickerIntent::SelectProvider {
            identity: identity.clone(),
            provider: "other".into(),
        });
        let request = rx.try_recv().unwrap();
        assert_eq!(request.purpose, pioneer_protocol::ModelPurpose::Image);
        let mut response = model_response("other");
        let mut generator = response.models[0].clone();
        generator.id = "plain-id".into();
        generator.name = None;
        generator.capabilities.output_modalities = Some(vec!["IMAGE".into()]);
        response.models[0].capabilities.input_modalities = Some(vec!["image".into()]);
        response.models.push(generator);
        core.complete_composer_model_picker(request, ModelPickerResult::Models(Ok(response)));
        let picker = core.composer_model_picker_snapshot("a").unwrap();
        assert_eq!(picker.selector.models().len(), 1);
        assert_eq!(picker.selector.models()[0].id, "plain-id");
        core.composer_model_picker_intent(ComposerModelPickerIntent::SelectModel {
            identity: identity.clone(),
            model: "plain-id".into(),
        });
        core.composer_model_picker_intent(ComposerModelPickerIntent::Commit { identity });
        let saved = core.composer_snapshot("a").unwrap();
        assert!(saved.has_complete_model_selection());
        assert_eq!(
            saved.model_display().unwrap().label.as_deref(),
            Some("plain-id")
        );
    }

    #[test]
    fn agent_send_checks_session_and_policy_without_waiting_for_a_label() {
        use crate::composer::store::ComposerOperationKind;

        let (core, picker, display) = selection_fixture(Some("openai"));
        let draft = core.composer_snapshot("a").unwrap();
        let mut capability = core
            .thread_capability_snapshot("a")
            .unwrap()
            .snapshot
            .clone()
            .unwrap();
        let workspace = capability.workspace.as_mut().unwrap();
        let options = vec![AuthorizationAgentPermissionOption {
            id: "synthetic".into(),
            effective_policy: default_turn_permission_profile_snapshot().effective_policy,
            locked: vec![],
            mode: draft.domain().selected_permission_mode,
            label: "Test".into(),
            description: String::new(),
        }];
        workspace.capabilities.agent_permission_options = options.clone();
        workspace.execution_draft_policy.permission_options = options;
        ClientMutationAuthority { _private: () }
            .accept_thread_capabilities_for_test(&core, capability);
        core.reconcile_composer_authorization("a", draft.draft_id());
        core.observe_composer_model_display("a", None);
        let _pending = display.take();
        core.composer_intent(ComposerIntent::EditText {
            thread_id: "a".into(),
            draft_id: draft.draft_id(),
            text: "Hello".into(),
        });
        core.composer_intent(ComposerIntent::BeginOperation {
            thread_id: "a".into(),
            draft_id: draft.draft_id(),
            operation: ComposerOperationKind::Send,
        });
        let current = core.composer_snapshot("a").unwrap();
        assert_eq!(
            current.selected_model_request(),
            Some(&ComposerModelDisplayRequestState::Loading)
        );
        let mut plan = core
            .composer_operation_plan(&current.operation().unwrap().identity)
            .unwrap();
        core.require_composer_model(&plan).unwrap();
        assert!(picker.try_recv().is_err());
        let policy = plan.authorization_fingerprint.take();
        assert!(core.require_composer_model(&plan).is_err());
        plan.authorization_fingerprint = policy;
        core.transport_runtime()
            .ws_command_sender()
            .set_http_session_access_for_test(None);
        assert!(core.require_composer_model(&plan).is_err());
    }

    #[test]
    fn api_selection_publishes_name_with_draft_without_a_second_catalog_read() {
        for mode in [ThreadMode::Agent, ThreadMode::Chat] {
            for deferred in [true, false] {
                let (core, rx, display) = selection_fixture(None);
                let draft_id = core.composer_snapshot("a").unwrap().draft_id();
                core.composer_intent(ComposerIntent::Domain {
                    thread_id: "a".into(),
                    draft_id,
                    action: ComposerDomainAction::SetModeFromUser { mode },
                });
                let identity = open(&core, deferred);
                ready(&core, &rx);
                choose(&core, &rx, &identity, "other");
                if deferred {
                    assert!(
                        core.composer_snapshot("a")
                            .unwrap()
                            .domain()
                            .selected_model
                            .is_none()
                    );
                    core.composer_model_picker_intent(ComposerModelPickerIntent::Commit {
                        identity: identity.clone(),
                    });
                }
                core.composer_model_picker_intent(ComposerModelPickerIntent::Close { identity });
                let saved = published_selection(&core, "other", true);
                assert_eq!(saved.domain().selected_mode, mode);
                assert!(saved.domain().model_manually_selected);
                let name = saved.model_display().unwrap();
                assert_eq!(name.key.provider, "other");
                assert_eq!(name.key.model, "one");
                assert_eq!(name.label.as_deref(), Some("One"));
                assert_eq!(name.request, ComposerModelDisplayRequestState::Ready);
                assert!(display.is_empty());
            }
        }
    }

    #[test]
    fn switching_to_image_retires_chat_picker_and_provider_retry_does_not_wait_for_cli() {
        let (core, rx) = fixture();
        let old = open(&core, true);
        let late = rx.try_recv().unwrap();
        core.composer_intent(ComposerIntent::Domain {
            thread_id: "a".into(),
            draft_id: old.draft_id,
            action: ComposerDomainAction::SetModeFromUser {
                mode: ThreadMode::Image,
            },
        });
        let identity = open(&core, true);
        core.complete_composer_model_picker(late, providers());
        core.composer_model_picker_intent(ComposerModelPickerIntent::Commit { identity: old });
        let current = core.composer_model_picker_snapshot("a").unwrap();
        assert_eq!(current.identity, identity);
        assert!(current.selector.loading_providers());
        core.complete_composer_model_picker(
            rx.try_recv().unwrap(),
            ModelPickerResult::Providers(Err("catalog unavailable".into())),
        );
        let failed = core.composer_model_picker_snapshot("a").unwrap();
        assert!(!failed.selector.loading_providers());
        assert_eq!(failed.selector.error(), Some("catalog unavailable"));
        core.composer_model_picker_intent(ComposerModelPickerIntent::RetryProviders { identity });
        core.complete_composer_model_picker(rx.try_recv().unwrap(), providers());
        let loaded = core.composer_model_picker_snapshot("a").unwrap();
        assert!(!loaded.selector.loading_providers());
        assert_eq!(loaded.selector.error(), None);
        assert_eq!(loaded.selector.provider_rows().len(), 2);
    }

    #[test]
    fn first_cli_commit_publishes_ready_selection_and_resolves_name_without_reopening() {
        for id in ["codex", "claude", "opencode"] {
            let (core, rx, display) = selection_fixture(None);
            let identity = ready_runtime_picker(&core, &rx, true, vec![runtime(id, true)]);
            core.composer_intent(ComposerIntent::Open {
                thread_id: "b".into(),
                defaults: Default::default(),
            });
            let other_draft = core.composer_snapshot("b").unwrap();
            let before = core.composer_snapshot("a").unwrap();
            assert!(before.domain().selected_provider.is_none());
            assert!(before.domain().selected_model.is_none());
            assert!(
                before
                    .runtime_selection()
                    .unwrap()
                    .selected_provider
                    .is_none()
            );
            let runtime_snapshot = core.provider_runtime_snapshot("ws").unwrap();
            let provider = list::cli_runtime_provider_key(id);
            choose(&core, &rx, &identity, &provider);
            assert!(Arc::ptr_eq(&before, &core.composer_snapshot("a").unwrap()));
            assert!(display.is_empty());
            core.composer_model_picker_intent(ComposerModelPickerIntent::Commit {
                identity: identity.clone(),
            });
            let applied = published_selection(&core, &provider, true);
            assert_eq!(
                applied.model_display().unwrap().request,
                ComposerModelDisplayRequestState::Loading
            );
            display.take().complete(&core, model_response(&provider));
            let resolved = published_selection(&core, &provider, true);
            assert_eq!(
                resolved.model_display().unwrap().request,
                ComposerModelDisplayRequestState::Ready
            );
            assert_eq!(
                resolved.model_display().unwrap().label.as_deref(),
                Some("One")
            );
            assert!(Arc::ptr_eq(
                &runtime_snapshot,
                &core.provider_runtime_snapshot("ws").unwrap()
            ));
            assert!(core.provider_runtime_request_for_test("ws").is_none());
            assert!(rx.try_recv().is_err());
            assert!(display.is_empty());
            assert!(Arc::ptr_eq(
                &other_draft,
                &core.composer_snapshot("b").unwrap()
            ));
            assert_eq!(
                core.composer_model_picker_intent(ComposerModelPickerIntent::Commit {
                    identity: identity.clone()
                })
                .outcome(),
                ClientTransitionOutcome::Noop
            );
            core.composer_model_picker_intent(ComposerModelPickerIntent::Close { identity });
            assert!(Arc::ptr_eq(
                &resolved,
                &core.composer_snapshot("a").unwrap()
            ));
        }
    }

    #[test]
    fn applied_picker_switches_cli_and_api_without_runtime_refresh_or_stale_name() {
        for deferred in [true, false] {
            for (source, target) in [
                ("cli_runtime:codex", "cli_runtime:claude"),
                ("provider", "cli_runtime:opencode"),
                ("cli_runtime:codex", "other"),
                ("provider", "other"),
            ] {
                let (core, rx, display) = selection_fixture(Some(source));
                let identity = ready_runtime_picker(
                    &core,
                    &rx,
                    deferred,
                    vec![
                        runtime("codex", true),
                        runtime("claude", true),
                        runtime("opencode", true),
                    ],
                );
                core.observe_composer_model_display("a", None);
                // Discovering a CLI runtime can already have queued a lookup.
                // Opening the picker invalidates it and can start a fresh one.
                let old_name = display.take();
                let refreshed_name = display.try_take();
                assert!(display.is_empty());
                let before = core.composer_snapshot("a").unwrap();
                let runtime_snapshot = core.provider_runtime_snapshot("ws").unwrap();
                choose(&core, &rx, &identity, target);
                if deferred {
                    assert!(Arc::ptr_eq(&before, &core.composer_snapshot("a").unwrap()));
                    core.composer_model_picker_intent(ComposerModelPickerIntent::Commit {
                        identity: identity.clone(),
                    });
                }
                let applied = published_selection(&core, target, true);
                old_name.complete(&core, model_response(source));
                if let Some(request) = refreshed_name {
                    request.complete(&core, model_response(source));
                }
                assert!(Arc::ptr_eq(&applied, &core.composer_snapshot("a").unwrap()));
                if list::is_api_provider_key(target) {
                    assert!(display.is_empty(), "API label was available in the picker");
                } else {
                    display.take().complete(&core, model_response(target));
                }
                let resolved = published_selection(&core, target, true);
                assert_eq!(resolved.model_display().unwrap().key.provider, target);
                assert_eq!(
                    resolved.model_display().unwrap().label.as_deref(),
                    Some("One")
                );
                assert!(display.is_empty());
                assert!(core.provider_runtime_request_for_test("ws").is_none());
                assert!(Arc::ptr_eq(
                    &runtime_snapshot,
                    &core.provider_runtime_snapshot("ws").unwrap()
                ));
                // Also closes the non-deferred session; apply has already happened.
                core.composer_model_picker_intent(ComposerModelPickerIntent::Close { identity });
                let closed = published_selection(&core, target, true);
                assert!(resolved.has_same_submission_prerequisites(&closed));
                assert_eq!(closed.model_display(), resolved.model_display());
                if list::is_api_provider_key(target) {
                    // Only the open picker needed the CLI runtime snapshot.
                    assert!(closed.runtime_selection().is_none());
                } else {
                    assert!(Arc::ptr_eq(&resolved, &closed));
                }
                assert!(display.is_empty());
                assert!(core.provider_runtime_request_for_test("ws").is_none());
            }
        }
    }

    #[test]
    fn deferred_close_and_replaced_draft_do_not_apply_pending_cli_selection() {
        for replace in [false, true] {
            let (core, rx, display) = selection_fixture(None);
            let identity = ready_runtime_picker(&core, &rx, true, vec![runtime("codex", true)]);
            choose(&core, &rx, &identity, "cli_runtime:codex");
            if replace {
                core.composer_intent(ComposerIntent::Clear {
                    thread_id: "a".into(),
                    draft_id: identity.draft_id,
                });
                assert_ne!(
                    core.composer_snapshot("a").unwrap().draft_id(),
                    identity.draft_id
                );
            } else {
                core.composer_model_picker_intent(ComposerModelPickerIntent::Close {
                    identity: identity.clone(),
                });
            }
            let before = core.composer_snapshot("a").unwrap();
            assert_eq!(
                core.composer_model_picker_intent(ComposerModelPickerIntent::Commit { identity })
                    .outcome(),
                ClientTransitionOutcome::Noop
            );
            assert!(Arc::ptr_eq(&before, &core.composer_snapshot("a").unwrap()));
            assert!(display.is_empty());
        }
    }

    #[test]
    fn committing_cli_that_became_unavailable_does_not_publish_false_readiness() {
        for unavailable in ["disabled", "missing"] {
            let (core, rx, display) = selection_fixture(None);
            let identity = ready_runtime_picker(&core, &rx, true, vec![runtime("codex", true)]);
            choose(&core, &rx, &identity, "cli_runtime:codex");
            let row = runtime("codex", unavailable != "disabled");
            core.provider_runtime_intent(
                crate::providers::runtime::ProviderRuntimeIntent::Refresh {
                    workspace_id: "ws".into(),
                },
            );
            let request = core.provider_runtime_request_for_test("ws").unwrap();
            core.complete_provider_runtime_for_test(
                request,
                Ok(CLIRuntimeListResponse {
                    revision: 3,
                    runtimes: if unavailable == "missing" {
                        vec![]
                    } else {
                        vec![row]
                    },
                }),
            );
            core.composer_model_picker_intent(ComposerModelPickerIntent::Commit { identity });
            published_selection(&core, "cli_runtime:codex", false);
            display
                .take()
                .complete(&core, model_response("cli_runtime:codex"));
            let resolved = published_selection(&core, "cli_runtime:codex", false);
            assert_eq!(
                resolved.model_display().unwrap().label.as_deref(),
                Some("One")
            );
            assert!(core.provider_runtime_request_for_test("ws").is_none());
        }
    }

    #[test]
    fn cli_commit_without_a_ready_snapshot_keeps_submission_blocked_after_name_resolution() {
        let (core, rx, display) = selection_fixture(Some("cli_runtime:codex"));
        let identity = open(&core, true);
        ready(&core, &rx);
        let runtime_snapshot = core.provider_runtime_snapshot("ws").unwrap();
        assert!(runtime_snapshot.runtimes().is_empty());
        core.composer_model_picker_intent(ComposerModelPickerIntent::Commit { identity });
        published_selection(&core, "cli_runtime:codex", false);
        display
            .take()
            .complete(&core, model_response("cli_runtime:codex"));
        published_selection(&core, "cli_runtime:codex", false);
        assert!(Arc::ptr_eq(
            &runtime_snapshot,
            &core.provider_runtime_snapshot("ws").unwrap()
        ));
    }

    #[test]
    fn access_loss_rejects_pending_cli_commit() {
        let (core, rx, display) = selection_fixture(None);
        let identity = ready_runtime_picker(&core, &rx, true, vec![runtime("codex", true)]);
        choose(&core, &rx, &identity, "cli_runtime:codex");
        let mut denied = core
            .thread_capability_snapshot("a")
            .unwrap()
            .snapshot
            .clone()
            .unwrap();
        let capabilities = &mut denied.workspace.as_mut().unwrap().capabilities;
        capabilities.can_use_cli_runtimes = false;
        capabilities.can_use_providers = false;
        ClientMutationAuthority { _private: () }.accept_thread_capabilities_for_test(&core, denied);
        let before = core.composer_snapshot("a").unwrap();
        assert_eq!(
            core.composer_model_picker_intent(ComposerModelPickerIntent::Commit { identity })
                .outcome(),
            ClientTransitionOutcome::Rejected
        );
        assert!(Arc::ptr_eq(&before, &core.composer_snapshot("a").unwrap()));
        assert!(before.domain().selected_provider.is_none());
        assert!(!before.has_complete_model_selection());
        assert!(display.is_empty());
        assert!(core.provider_runtime_request_for_test("ws").is_none());
    }

    #[test]
    fn execution_policy_denied_cli_is_not_applied_even_with_a_ready_snapshot() {
        let (core, rx, display) = selection_fixture(None);
        let identity = ready_runtime_picker(&core, &rx, true, vec![runtime("codex", true)]);
        choose(&core, &rx, &identity, "cli_runtime:codex");
        let mut denied = core
            .thread_capability_snapshot("a")
            .unwrap()
            .snapshot
            .clone()
            .unwrap();
        let policy = &mut denied.workspace.as_mut().unwrap().execution_draft_policy;
        policy.fingerprint = "denied-cli".into();
        policy.resources.cli_runtimes = AuthorizationResourceSelector {
            all: false,
            ids: vec![],
        };
        ClientMutationAuthority { _private: () }.accept_thread_capabilities_for_test(&core, denied);
        core.reconcile_composer_authorization("a", identity.draft_id);
        let runtime_snapshot = core.provider_runtime_snapshot("ws").unwrap();
        core.composer_model_picker_intent(ComposerModelPickerIntent::Commit { identity });
        let published = core
            .snapshot(&ClientScope::Composer {
                thread_id: "a".into(),
            })
            .unwrap()
            .typed::<ComposerPublication>()
            .unwrap()
            .payload();
        assert!(published.domain().selected_provider.is_none());
        assert!(published.domain().selected_model.is_none());
        assert!(!published.has_complete_model_selection());
        assert!(display.is_empty());
        assert!(core.provider_runtime_request_for_test("ws").is_none());
        assert!(Arc::ptr_eq(
            &runtime_snapshot,
            &core.provider_runtime_snapshot("ws").unwrap()
        ));
    }

    #[test]
    fn filtered_model_response_preserves_saved_effort_and_draft_until_user_changes_model() {
        for ids in [vec![], vec!["one"]] {
            let (core, rx) = fixture();
            let draft = core.composer_snapshot("a").unwrap();
            core.composer_intent(ComposerIntent::Domain {
                thread_id: "a".into(),
                draft_id: draft.draft_id(),
                action: ComposerDomainAction::SetModelSelectionFromUser {
                    provider: Some("provider".into()),
                    model: Some("model".into()),
                    capability_target: None,
                },
            });
            core.composer_intent(ComposerIntent::Domain {
                thread_id: "a".into(),
                draft_id: draft.draft_id(),
                action: ComposerDomainAction::SetReasoningEffortFromUser {
                    effort: Some("high".into()),
                },
            });
            let before = core.composer_snapshot("a").unwrap();
            let identity = open(&core, false);
            while let Ok(work) = rx.try_recv() {
                let result = match &work.kind {
                    RequestKind::Providers => providers(),
                    RequestKind::Models(provider) => ModelPickerResult::Models(Ok(serde_json::from_value(serde_json::json!({
                        "provider":provider, "models":ids.iter().map(|id| serde_json::json!({"id":id,"provider":provider,"limits":{},"capabilities":{}})).collect::<Vec<_>>()
                    })).unwrap())),
                };
                core.complete_composer_model_picker(work, result);
            }
            let picker = core.composer_model_picker_snapshot("a").unwrap();
            assert_eq!(
                picker.selection().selected_reasoning_effort.as_deref(),
                Some("high")
            );
            assert_eq!(picker.selector.selected_provider(), Some("provider"));
            assert_eq!(picker.selector.selected_model(), Some("model"));
            assert!(picker.reasoning_rows().is_empty());
            let after = core.composer_snapshot("a").unwrap();
            assert_eq!(after.draft_id(), before.draft_id());
            assert_eq!(after.draft(), before.draft());
            if !ids.is_empty() {
                core.composer_model_picker_intent(ComposerModelPickerIntent::SelectModel {
                    identity,
                    model: "one".into(),
                });
                let changed = core.composer_snapshot("a").unwrap();
                assert_eq!(changed.domain().selected_model.as_deref(), Some("one"));
                assert!(changed.domain().selected_reasoning_effort.is_none());
            }
        }
    }

    #[test]
    fn non_deferred_catalog_validation_applies_reasoning_without_runtime_refresh() {
        let (core, rx, display) = selection_fixture(Some("cli_runtime:codex"));
        let draft = core.composer_snapshot("a").unwrap();
        core.composer_intent(ComposerIntent::Domain {
            thread_id: "a".into(),
            draft_id: draft.draft_id(),
            action: ComposerDomainAction::SetReasoningEffortFromUser {
                effort: Some("high".into()),
            },
        });
        let old_name = display.take();
        let runtimes = vec![runtime("codex", true)];
        ClientMutationAuthority { _private: () }.accept_composer_runtime_for_test(
            &core,
            "a",
            CLIRuntimeListResponse {
                revision: 1,
                runtimes: runtimes.clone(),
            },
        );
        open(&core, false);
        // Runtime reconciliation can enqueue models before the provider catalog.
        // Finish providers first and retain the newest model request generation.
        let mut model_work = None;
        while let Ok(work) = rx.try_recv() {
            match &work.kind {
                RequestKind::Providers => {
                    core.complete_composer_model_picker(work, providers());
                }
                RequestKind::Models(_) => model_work = Some(work),
            }
        }
        let model_work = model_work.expect("model catalog request");
        let request = core.provider_runtime_request_for_test("ws").unwrap();
        core.complete_provider_runtime_for_test(
            request,
            Ok(CLIRuntimeListResponse {
                revision: 2,
                runtimes,
            }),
        );
        let runtime_snapshot = core.provider_runtime_snapshot("ws").unwrap();
        // Catalog arrival refreshes the label for the old reasoning effort.
        // Hold that response too, so validation must fence both stale requests.
        let previous_effort_name = display.take();
        // The returned model has no reasoning options, so the non-deferred
        // response path must clear the previously selected effort.
        core.complete_composer_model_picker(model_work, models("cli_runtime:codex"));
        let applied = published_selection(&core, "cli_runtime:codex", true);
        assert!(applied.domain().selected_reasoning_effort.is_none());
        for stale_name in [old_name, previous_effort_name] {
            stale_name.complete(&core, model_response("cli_runtime:codex"));
            assert!(Arc::ptr_eq(&applied, &core.composer_snapshot("a").unwrap()));
        }
        display
            .take()
            .complete(&core, model_response("cli_runtime:codex"));
        let resolved = published_selection(&core, "cli_runtime:codex", true);
        assert_eq!(
            resolved.model_display().unwrap().label.as_deref(),
            Some("One")
        );
        assert!(core.provider_runtime_request_for_test("ws").is_none());
        assert!(Arc::ptr_eq(
            &runtime_snapshot,
            &core.provider_runtime_snapshot("ws").unwrap()
        ));
        assert!(display.is_empty());
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn runtime_readiness_arriving_after_providers_resumes_the_selected_model_request() {
        let (core, rx) = fixture();
        let draft = core.composer_snapshot("a").unwrap();
        core.composer_intent(ComposerIntent::Domain {
            thread_id: "a".into(),
            draft_id: draft.draft_id(),
            action: super::super::state_machine::ComposerDomainAction::SetModelSelectionFromUser {
                provider: Some("cli_runtime:codex".into()),
                model: Some("model".into()),
                capability_target: None,
            },
        });
        open(&core, true);
        core.complete_composer_model_picker(rx.try_recv().unwrap(), providers());
        assert!(rx.try_recv().is_err());
        let runtime = serde_json::from_value(serde_json::json!({"runtime_id":"codex", "kind":"codex", "display_name":"Codex", "enabled":true, "status":{"state":"ready"}, "capabilities":RuntimeCapabilities { supports_threads:true, supports_model_list:true, ..Default::default() }})).unwrap();
        ClientMutationAuthority { _private: () }.accept_composer_runtime_for_test(
            &core,
            "a",
            CLIRuntimeListResponse {
                revision: 1,
                runtimes: vec![runtime],
            },
        );
        let work = rx.try_recv().unwrap();
        assert!(
            matches!(&work.kind, RequestKind::Models(provider) if provider == "cli_runtime:codex")
        );
        core.complete_composer_model_picker(work, models("cli_runtime:codex"));
        let picker = core.composer_model_picker_snapshot("a").unwrap();
        assert!(picker.selected_provider_ready);
        assert_eq!(picker.selector.models().len(), 1);
        assert!(rx.try_recv().is_err());
    }
    #[test]
    fn open_cli_picker_tracks_catalog_arrival_updates_and_fences_old_responses() {
        let (core, rx) = fixture();
        let draft = core.composer_snapshot("a").unwrap();
        core.composer_intent(ComposerIntent::Domain {
            thread_id: "a".into(),
            draft_id: draft.draft_id(),
            action: super::super::state_machine::ComposerDomainAction::SetModelSelectionFromUser {
                provider: Some("cli_runtime:codex".into()),
                model: Some("model".into()),
                capability_target: None,
            },
        });
        open(&core, true);
        core.complete_composer_model_picker(rx.try_recv().unwrap(), providers());
        let mut runtime: RuntimeSummary = serde_json::from_value(serde_json::json!({
            "runtime_id":"codex", "kind":"codex", "display_name":"Codex", "enabled":true,
            "status":{"state":"initializing"}, "capabilities": pioneer_protocol::RuntimeCapabilities {
                supports_threads: true,
                supports_model_list: true,
                ..Default::default()
            }
        })).unwrap();
        let request = core.provider_runtime_request_for_test("ws").unwrap();
        core.complete_provider_runtime_for_test(
            request,
            Ok(CLIRuntimeListResponse {
                revision: 1,
                runtimes: vec![runtime.clone()],
            }),
        );
        let initial = rx.try_recv().unwrap();
        core.complete_composer_model_picker(
            initial,
            ModelPickerResult::Models(Ok(ProviderListModelsResponse {
                provider: "cli_runtime:codex".into(),
                models: vec![],
            })),
        );
        assert_eq!(
            core.composer_model_picker_snapshot("a")
                .unwrap()
                .models_request
                .state,
            ComposerCatalogRequestState::Ready
        );
        let selection = core
            .composer_model_picker_snapshot("a")
            .unwrap()
            .selection();
        for (revision, timestamp, name) in [(2, Some(10), "First"), (3, Some(20), "Updated")] {
            runtime.models_refreshed_at_unix_ms = timestamp;
            core.observe_provider_runtime_notification(
                &pioneer_protocol::GatewayNotification::CLIRuntimeStatusChanged(
                    pioneer_protocol::CLIRuntimeStatusChangedNotification {
                        workspace_id: "ws".into(),
                        revision,
                        runtime: runtime.clone(),
                        removed: false,
                    },
                ),
            );
            let work = rx
                .try_recv()
                .expect("open picker must refresh automatically");
            assert!(
                !work.refresh,
                "automatic reads use the invalidated shared collection"
            );
            let result = ModelPickerResult::Models(Ok(serde_json::from_value(serde_json::json!({
                "provider":"cli_runtime:codex", "models":[{"id":"model","provider":"cli_runtime:codex","name":name,"limits":{},"capabilities":{}}]
            })).unwrap()));
            core.complete_composer_model_picker(work, result);
            let current = core.composer_model_picker_snapshot("a").unwrap();
            assert_eq!(current.selector.models()[0].name.as_deref(), Some(name));
            assert_eq!(current.selection(), selection);
        }
        runtime.status = pioneer_protocol::RuntimeStatus::Error {
            message: "diagnostic only".into(),
        };
        core.observe_provider_runtime_notification(
            &pioneer_protocol::GatewayNotification::CLIRuntimeStatusChanged(
                pioneer_protocol::CLIRuntimeStatusChangedNotification {
                    workspace_id: "ws".into(),
                    revision: 4,
                    runtime: runtime.clone(),
                    removed: false,
                },
            ),
        );
        assert!(rx.try_recv().is_err());
        assert_eq!(
            core.composer_model_picker_snapshot("a")
                .unwrap()
                .selector
                .models()[0]
                .name
                .as_deref(),
            Some("Updated")
        );
        let identity = core
            .composer_model_picker_snapshot("a")
            .unwrap()
            .identity
            .clone();
        core.composer_model_picker_intent(ComposerModelPickerIntent::RetryModels { identity });
        let stale = rx.try_recv().unwrap();
        runtime.home_path = Some("/different-source".into());
        runtime.models_refreshed_at_unix_ms = None;
        core.observe_provider_runtime_notification(
            &pioneer_protocol::GatewayNotification::CLIRuntimeStatusChanged(
                pioneer_protocol::CLIRuntimeStatusChangedNotification {
                    workspace_id: "ws".into(),
                    revision: 5,
                    runtime,
                    removed: false,
                },
            ),
        );
        let current = rx.try_recv().unwrap();
        assert_ne!(current.generation, stale.generation);
        core.complete_composer_model_picker(stale, models("cli_runtime:codex"));
        assert!(
            core.composer_model_picker_snapshot("a")
                .unwrap()
                .selector
                .models()
                .is_empty()
        );
        core.complete_composer_model_picker(current, models("cli_runtime:codex"));
        assert_eq!(
            core.composer_model_picker_snapshot("a")
                .unwrap()
                .selector
                .models()
                .len(),
            1
        );
    }

    #[test]
    fn deferred_model_session_commits_once_without_editor_echo() {
        let (core, rx) = fixture();
        let identity = open(&core, true);
        ready(&core, &rx);
        let before = core.composer_snapshot("a").unwrap();
        core.composer_model_picker_intent(ComposerModelPickerIntent::SelectProvider {
            identity: identity.clone(),
            provider: "other".into(),
        });
        let work = rx.try_recv().unwrap();
        core.complete_composer_model_picker(work, models("other"));
        core.composer_model_picker_intent(ComposerModelPickerIntent::SelectModel {
            identity: identity.clone(),
            model: "one".into(),
        });
        assert!(Arc::ptr_eq(&before, &core.composer_snapshot("a").unwrap()));
        let selected = core.composer_model_picker_snapshot("a").unwrap();
        assert_eq!(
            core.composer_model_picker_intent(ComposerModelPickerIntent::SelectModel {
                identity: identity.clone(),
                model: "one".into()
            })
            .outcome(),
            ClientTransitionOutcome::Noop
        );
        assert!(Arc::ptr_eq(
            &selected,
            &core.composer_model_picker_snapshot("a").unwrap()
        ));
        assert_eq!(
            core.composer_model_picker_intent(ComposerModelPickerIntent::Commit {
                identity: identity.clone()
            })
            .outcome(),
            ClientTransitionOutcome::Changed
        );
        let after = core.composer_snapshot("a").unwrap();
        assert_eq!(after.domain().selected_provider.as_deref(), Some("other"));
        assert_eq!(after.domain().selected_model.as_deref(), Some("one"));
        assert_eq!(
            core.composer_model_picker_intent(ComposerModelPickerIntent::Commit { identity })
                .outcome(),
            ClientTransitionOutcome::Noop
        );
        assert!(Arc::ptr_eq(&after, &core.composer_snapshot("a").unwrap()));
        // A new thread must still accept and publish typing after choosing its model.
        core.remember_thread_draft("workspace", Some("a".into()));
        assert_eq!(
            core.composer_intent(ComposerIntent::EditText {
                thread_id: "a".into(),
                draft_id: after.draft_id(),
                text: "first message".into(),
            })
            .outcome(),
            ClientTransitionOutcome::Changed
        );
        let edited = core.composer_snapshot("a").unwrap();
        let published = core
            .snapshot(&ClientScope::Composer {
                thread_id: "a".into(),
            })
            .unwrap()
            .typed::<super::super::store::ComposerPublication>()
            .unwrap()
            .payload();
        assert!(
            Arc::ptr_eq(&edited, &published),
            "typing after model selection must reach Desktop/Mobile"
        );
        assert_eq!(published.draft().text, "first message");
        assert_eq!(
            core.composer_intent(ComposerIntent::BeginOperation {
                thread_id: "a".into(),
                draft_id: published.draft_id(),
                operation: super::super::store::ComposerOperationKind::Send,
            })
            .outcome(),
            ClientTransitionOutcome::Changed
        );
    }
    #[test]
    fn repeated_provider_identity_does_not_accept_an_older_request() {
        let (core, rx) = fixture();
        let identity = open(&core, false);
        ready(&core, &rx);
        let select = |provider: &str| {
            core.composer_model_picker_intent(ComposerModelPickerIntent::SelectProvider {
                identity: identity.clone(),
                provider: provider.into(),
            })
        };
        select("other");
        let first = rx.try_recv().unwrap();
        select("provider");
        let second = rx.try_recv().unwrap();
        select("other");
        let third = rx.try_recv().unwrap();
        let pending = core.composer_model_picker_snapshot("a").unwrap();
        core.complete_composer_model_picker(first, models("other"));
        core.complete_composer_model_picker(second, models("provider"));
        assert!(Arc::ptr_eq(
            &pending,
            &core.composer_model_picker_snapshot("a").unwrap()
        ));
        core.complete_composer_model_picker(third.clone(), models("other"));
        let ready = core.composer_model_picker_snapshot("a").unwrap();
        core.complete_composer_model_picker(
            third,
            ModelPickerResult::Models(Err("duplicate".into())),
        );
        assert!(Arc::ptr_eq(
            &ready,
            &core.composer_model_picker_snapshot("a").unwrap()
        ));
        core.composer_model_picker_intent(ComposerModelPickerIntent::SelectModel {
            identity,
            model: "one".into(),
        });
        assert_eq!(
            core.composer_snapshot("a")
                .unwrap()
                .domain()
                .selected_model
                .as_deref(),
            Some("one")
        );
    }
    #[test]
    fn persistent_failure_has_explicit_retry_and_matching_generation() {
        let (core, rx) = fixture();
        let identity = open(&core, true);
        let first = rx.try_recv().unwrap();
        core.complete_composer_model_picker(
            first.clone(),
            ModelPickerResult::Providers(Err("persistent".into())),
        );
        let failed = core.composer_model_picker_snapshot("a").unwrap();
        for _ in 0..100 {
            assert!(Arc::ptr_eq(
                &failed,
                &core.composer_model_picker_snapshot("a").unwrap()
            ));
        }
        assert!(rx.try_recv().is_err());
        core.composer_model_picker_intent(ComposerModelPickerIntent::RetryProviders {
            identity: identity.clone(),
        });
        let retry = rx.try_recv().unwrap();
        assert_ne!(retry.generation, first.generation);
        assert_eq!(
            core.composer_model_picker_intent(ComposerModelPickerIntent::RetryProviders {
                identity
            })
            .outcome(),
            ClientTransitionOutcome::Noop
        );
        core.complete_composer_model_picker(first, providers());
        assert_eq!(
            core.composer_model_picker_snapshot("a")
                .unwrap()
                .providers_request
                .state,
            ComposerCatalogRequestState::Loading
        );
        core.complete_composer_model_picker(retry, providers());
        assert_eq!(
            core.composer_model_picker_snapshot("a")
                .unwrap()
                .providers_request
                .state,
            ComposerCatalogRequestState::Ready
        );
    }
    #[test]
    fn close_draft_replacement_access_loss_and_drop_reject_late_results() {
        for scenario in 0..8 {
            let (core, rx) = fixture();
            let scope = ClientScope::ComposerModelPicker {
                thread_id: "a".into(),
            };
            let lease = core.subscribe(scope.clone(), std::num::NonZeroUsize::new(8).unwrap());
            let identity = open(&core, true);
            let work = rx.try_recv().unwrap();
            match scenario {
                0 => {
                    core.composer_model_picker_intent(ComposerModelPickerIntent::Close {
                        identity: identity.clone(),
                    });
                }
                1 => {
                    core.composer_intent(ComposerIntent::Clear {
                        thread_id: "a".into(),
                        draft_id: identity.draft_id,
                    });
                }
                2 => drop(lease),
                3 => core.composer_model_picker_demand_changed(&scope, ClientDemand::Suspended),
                4 => core.clear_authorization_projections(),
                5 => core.remove_thread_store("a"),
                6 => {
                    core.composer_intent(ComposerIntent::ClearAll);
                }
                _ => core.shutdown(),
            }
            let before = core
                .composer_model_picker_snapshot("a")
                .map(|p| serde_json::to_value(p.as_ref()).unwrap());
            core.complete_composer_model_picker(work, providers());
            assert_eq!(
                before,
                core.composer_model_picker_snapshot("a")
                    .map(|p| serde_json::to_value(p.as_ref()).unwrap()),
                "scenario {scenario}"
            );
            assert_eq!(
                core.composer_model_picker_intent(ComposerModelPickerIntent::SelectModel {
                    identity,
                    model: "one".into()
                })
                .outcome(),
                if scenario == 7 {
                    ClientTransitionOutcome::Rejected
                } else {
                    ClientTransitionOutcome::Noop
                }
            );
        }
    }
    #[test]
    fn context_picker_commits_authority_reopens_resets_and_drops_override_on_model_change() {
        let (core, rx) = fixture();
        let identity = open(&core, false);
        core.complete_composer_model_picker(rx.try_recv().unwrap(), providers());
        assert_eq!(
            core.composer_model_picker_intent(ComposerModelPickerIntent::SelectProvider {
                identity: identity.clone(),
                provider: "provider".into(),
            })
            .outcome(),
            ClientTransitionOutcome::Changed
        );
        while let Ok(work) = rx.try_recv() {
            let result = match &work.kind {
                RequestKind::Providers => providers(),
                RequestKind::Models(provider) => ModelPickerResult::Models(Ok(serde_json::from_value(serde_json::json!({"provider":provider,"models":(["one","two"].iter().map(|id| serde_json::json!({
                    "id":id,"provider":provider,"limits":{"context_window":1050000},"capabilities":{},
                    "service_modes":{"status":"known","modes":{"pro":{"status":"parsed","descriptor":{"id":"pro","label":"Pro","parameters":{"kind":"open_ai_pro"},"source_provider":"openai","source_model":id,"source_api":"openai-responses"}}}},
                    "context_authority":"account-a", "context_tiers":{"status":"tiered","windows":[272000,1050000],"price_order_confirmed":true}
                })).collect::<Vec<_>>())})).unwrap())),
            };
            core.complete_composer_model_picker(work, result);
        }
        core.composer_model_picker_intent(ComposerModelPickerIntent::SelectModel {
            identity: identity.clone(),
            model: "one".into(),
        });
        core.composer_model_picker_intent(ComposerModelPickerIntent::SelectContextWindow {
            identity: identity.clone(),
            window: Some(1050000),
        });
        core.composer_model_picker_intent(ComposerModelPickerIntent::SelectServiceMode {
            identity: identity.clone(),
            id: "pro".into(),
        });
        let selected = core.composer_snapshot("a").unwrap();
        assert_eq!(selected.domain().selected_context_window, Some(1050000));
        assert_eq!(
            selected.domain().selected_context_authority.as_deref(),
            Some("account-a")
        );
        let restored: super::super::state_machine::ComposerDomainState =
            serde_json::from_str(&serde_json::to_string(selected.domain()).unwrap()).unwrap();
        assert_eq!(restored.selected_context_window, Some(1050000));
        assert_eq!(
            restored
                .selected_service_mode
                .as_ref()
                .map(|mode| mode.id.as_str()),
            Some("pro")
        );
        core.composer_model_picker_intent(ComposerModelPickerIntent::Close { identity });
        let identity = open(&core, false);
        assert_eq!(
            core.composer_model_picker_snapshot("a")
                .unwrap()
                .selected_context_window,
            Some(1050000)
        );
        assert_eq!(
            core.composer_model_picker_snapshot("a")
                .unwrap()
                .selected_service_mode
                .as_ref()
                .map(|mode| mode.id.as_str()),
            Some("pro")
        );
        // Reopening already preserves the choice before discovery arrives.
        // Complete the new snapshot using the existing metadata owner.
        while let Ok(work) = rx.try_recv() {
            let result = match &work.kind {
                RequestKind::Providers => providers(),
                RequestKind::Models(provider) => ModelPickerResult::Models(Ok(serde_json::from_value(serde_json::json!({"provider":provider,"models":(["one","two"].iter().map(|id| serde_json::json!({
                    "id":id,"provider":provider,"limits":{"context_window":1050000},"capabilities":{},
                    "service_modes":{"status":"known","modes":{"pro":{"status":"parsed","descriptor":{"id":"pro","label":"Pro","parameters":{"kind":"open_ai_pro"},"source_provider":"openai","source_model":id,"source_api":"openai-responses"}}}},
                    "context_authority":"account-a", "context_tiers":{"status":"tiered","windows":[272000,1050000],"price_order_confirmed":true}
                })).collect::<Vec<_>>())})).unwrap())),
            };
            core.complete_composer_model_picker(work, result);
        }
        core.composer_model_picker_intent(ComposerModelPickerIntent::SelectServiceMode {
            identity: identity.clone(),
            id: "standard".into(),
        });
        let standard = core.composer_snapshot("a").unwrap();
        assert!(standard.domain().selected_service_mode.is_none());
        assert_eq!(standard.domain().selected_context_window, Some(1050000));
        core.composer_model_picker_intent(ComposerModelPickerIntent::SelectServiceMode {
            identity: identity.clone(),
            id: "pro".into(),
        });
        core.composer_model_picker_intent(ComposerModelPickerIntent::SelectContextWindow {
            identity: identity.clone(),
            window: None,
        });
        assert_eq!(
            core.composer_snapshot("a")
                .unwrap()
                .domain()
                .selected_context_window,
            None
        );
        assert_eq!(
            core.composer_snapshot("a")
                .unwrap()
                .domain()
                .selected_context_authority,
            None
        );
        core.composer_model_picker_intent(ComposerModelPickerIntent::SelectContextWindow {
            identity: identity.clone(),
            window: Some(1050000),
        });
        core.composer_model_picker_intent(ComposerModelPickerIntent::SelectModel {
            identity,
            model: "two".into(),
        });
        assert!(
            core.composer_snapshot("a")
                .unwrap()
                .domain()
                .selected_service_mode
                .is_none()
        );
        assert_eq!(
            core.composer_snapshot("a")
                .unwrap()
                .domain()
                .selected_context_window,
            None
        );
        assert_eq!(
            core.composer_snapshot("a")
                .unwrap()
                .domain()
                .selected_context_authority,
            None
        );
    }
}

#[cfg(any(test, feature = "test-support"))]
impl ClientMutationAuthority {
    pub fn accept_composer_model_picker_for_test(
        &self,
        core: &ClientCore,
        thread: &str,
        providers: ProviderListResponse,
        models: ProviderListModelsResponse,
    ) {
        let auth = core.current_auth_ticket();
        let mut store = core.composer_store.lock().expect("composer store poisoned");
        let current = store
            .model_pickers
            .get(thread)
            .expect("model picker fixture");
        let mut next = (**current).clone();
        next.selector.apply_provider_list_success(providers);
        next.selector.sync_cli_runtime_snapshot(vec![]);
        next.selector.select_provider(models.provider.clone());
        next.selector.apply_provider_models_success(models);
        next.providers_request.state = ComposerCatalogRequestState::Ready;
        next.models_request.state = ComposerCatalogRequestState::Ready;
        next.models_auth = auth;
        core.publish_composer_model_picker(&mut store, next);
    }
}
