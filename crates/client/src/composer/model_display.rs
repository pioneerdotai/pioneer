//! Selected-model metadata requests belong to the draft owner, not a render callback.
use super::store::{ComposerOperationIdentity, ComposerPublication, DraftId};
use crate::{
    core::{ClientCore, ClientMutationAuthority, ClientScope, ClientTransition},
    providers::presentation::{self, ProviderModelDisplayKey},
};
use pioneer_protocol::ProviderListModelsResponse;
use std::sync::{Arc, mpsc};

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ComposerModelDisplayRequestState {
    Loading,
    Ready,
    Failed { message: String },
    Cancelled,
}
#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ComposerModelDisplayPublication {
    // Fence in-flight results and execution metadata, never authorize from a label.
    #[serde(skip)]
    pub(super) auth_ticket: (u64, Option<u64>),
    pub identity: ComposerOperationIdentity,
    pub key: ProviderModelDisplayKey,
    pub reasoning_effort: Option<String>,
    pub request: ComposerModelDisplayRequestState,
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub speech_voices: Vec<String>,
    // Keep the selected operation contract locally for pre-upload checks.
    #[serde(skip)]
    pub(super) image_inputs: Option<pioneer_protocol::ProviderModelCapabilities>,
    pub reasoning_effort_label: Option<String>,
}

// Kept in the composer store so session/authorization fences clear names too.
// Never cache eligibility, capability data, transport failures or draft effort.
#[derive(Default)]
pub(super) struct ModelLabels(std::collections::VecDeque<(ProviderModelDisplayKey, String)>);

impl ModelLabels {
    pub(super) fn remember(&mut self, display: &ComposerModelDisplayPublication) {
        let Some(name) = display
            .label
            .as_deref()
            .map(str::trim)
            .filter(|name| !name.is_empty() && !name.eq_ignore_ascii_case(&display.key.model))
        else {
            return;
        };
        self.0.retain(|(key, _)| key != &display.key);
        self.0.push_front((display.key.clone(), name.to_owned()));
        self.0.truncate(128);
    }

    fn get(&self, key: &ProviderModelDisplayKey) -> Option<String> {
        self.0
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, name)| name.clone())
    }
}

impl ComposerModelDisplayPublication {
    fn finish_label(&mut self, name: Option<String>) {
        self.label = name.filter(|name| !name.trim().is_empty());
        self.reasoning_effort_label = self
            .reasoning_effort
            .as_deref()
            .map(presentation::reasoning_effort_display_label)
            .filter(|label| !label.is_empty());
        self.request = ComposerModelDisplayRequestState::Ready;
    }
}

#[derive(Clone)]
struct ModelRequest {
    label_only: bool,
    purpose: pioneer_protocol::ModelPurpose,
    selected_acp_model: Option<String>,
    retry: bool,
    publication: ComposerModelDisplayPublication,
}
enum ModelWork {
    Resolve(ModelRequest),
    SelectionChanged,
}

#[derive(Default)]
pub(crate) struct ComposerModelDisplayController {
    labels: Option<mpsc::SyncSender<ModelWork>>,
    label_task: Option<std::thread::JoinHandle<()>>,
    sender: Option<mpsc::SyncSender<ModelWork>>,
    selection_pending: bool,
    task: Option<std::thread::JoinHandle<()>>,
}
impl ComposerModelDisplayController {
    pub(crate) fn stop(&mut self) {
        self.labels.take();
        self.sender.take();
    }
}
impl Drop for ComposerModelDisplayController {
    fn drop(&mut self) {
        self.stop();
        for task in [self.task.take(), self.label_task.take()]
            .into_iter()
            .flatten()
        {
            if task.thread().id() != std::thread::current().id() {
                let _ = task.join();
            }
        }
    }
}

impl ClientCore {
    pub(super) fn apply_picker_model_display(
        &self,
        draft: &mut ComposerPublication,
        picker: &super::model_picker::ComposerModelPickerPublication,
        workspace: &str,
    ) {
        let domain = draft.domain();
        let key = presentation::provider_model_display_key(
            Some(workspace),
            domain.selected_provider.as_deref(),
            domain.selected_model.as_deref(),
        );
        // Runtime catalogs have their own freshness and ACP effort checks.
        // Only reuse an API row from the completed request for this selection.
        let selected = key.as_ref().and_then(|key| {
            if !crate::providers::list::is_api_provider_key(&key.provider)
                || picker.purpose != domain.selected_mode.model_purpose()
                || picker.models_request.state != super::catalog::ComposerCatalogRequestState::Ready
                || picker.selector.selected_provider() != Some(key.provider.as_str())
                || picker.selector.selected_model() != Some(key.model.as_str())
            {
                return None;
            }
            picker
                .selector
                .models()
                .iter()
                .find(|row| row.provider == key.provider && row.id == key.model)
        });
        let display = if let (Some(key), Some(row)) = (&key, selected) {
            Some(ComposerModelDisplayPublication {
                auth_ticket: picker.models_auth,
                identity: picker.identity.clone(),
                key: key.clone(),
                reasoning_effort: domain.selected_reasoning_effort.clone(),
                request: ComposerModelDisplayRequestState::Ready,
                label: Some(presentation::model_selector_model_display_name(row)),
                speech_voices: row.capabilities.speech_voices.clone(),
                image_inputs: matches!(
                    picker.purpose,
                    pioneer_protocol::ModelPurpose::Image | pioneer_protocol::ModelPurpose::Video
                )
                .then(|| row.capabilities.clone()),
                reasoning_effort_label: picker
                    .reasoning_rows()
                    .into_iter()
                    .find(|row| row.selected)
                    .map(|row| row.label),
            })
        } else {
            if draft.model_display.as_ref().map(|display| &display.key) == key.as_ref() {
                return;
            }
            None
        };
        draft.model_display = display;
    }

    pub(super) fn observe_composer_model_display(
        &self,
        thread_id: &str,
        retry: Option<DraftId>,
    ) -> Option<ClientTransition> {
        let ticket = self.current_auth_ticket();
        if ticket.1.is_none() {
            return None;
        }
        let workspace = self
            .thread_coordinator_snapshot(super::store::composer_target_thread(thread_id))
            .map(|t| t.workspace_id.clone());
        self.enqueue_composer_model_display(thread_id, workspace.as_deref(), ticket, retry)
    }

    fn enqueue_composer_model_display(
        &self,
        thread_id: &str,
        workspace: Option<&str>,
        ticket: (u64, Option<u64>),
        retry: Option<DraftId>,
    ) -> Option<ClientTransition> {
        let mut store = self.composer_store.lock().expect("composer store poisoned");
        let Some(current) = store.drafts.get(thread_id).cloned() else {
            return None;
        };
        if self.is_stopped()
            || store.suspended.contains(thread_id)
            || store.model_pickers.get(thread_id).is_some_and(|p| {
                use super::catalog::ComposerCatalogRequestState::Loading;
                !p.closed
                    && (p.providers_request.state == Loading || p.models_request.state == Loading)
            })
            || retry.is_some_and(|id| id != current.draft_id())
        {
            return None;
        }
        // Only the selected local route needs discovery. The picker owns
        // browsing, and a saved remote route has its own executor list.
        if !current.domain().mode_policy().uses_model
            || current.domain().workflow_answer().is_some()
        {
            self.invalidate_composer_model_display(&mut store, thread_id);
            return None;
        }
        if current.targets.saved.is_some() {
            if !current.targets.editing && current.targets.discovery_ticket != Some(ticket) {
                let draft = current.draft_id();
                drop(store);
                return Some(self.update_composer_target(thread_id, draft, None));
            }
            return None;
        }
        let key = presentation::provider_model_display_key(
            workspace,
            current.domain().selected_provider.as_deref(),
            current.domain().selected_model.as_deref(),
        );
        let Some(key) = key else {
            if current.model_display.is_none() {
                return None;
            }
            let mut next = (*current).clone();
            next.model_display = None;
            return Some(self.publish_composer_model_display(&mut store, next));
        };
        let effort = current.domain().selected_reasoning_effort.clone();
        if current.model_display.as_ref().is_some_and(|display| {
            display.identity.draft_id == current.draft_id()
                && display.key == key
                && display.reasoning_effort == effort
                && display.request != ComposerModelDisplayRequestState::Cancelled
                && display.auth_ticket == ticket
                && (retry.is_none() || display.request == ComposerModelDisplayRequestState::Loading)
        }) {
            return None;
        }
        store.next_operation = store
            .next_operation
            .checked_add(1)
            .expect("composer model generation exhausted");
        let mut publication = ComposerModelDisplayPublication {
            auth_ticket: ticket,
            identity: ComposerOperationIdentity {
                thread_id: thread_id.into(),
                draft_id: current.draft_id(),
                generation: store.next_operation,
            },
            key,
            reasoning_effort: effort,
            request: ComposerModelDisplayRequestState::Loading,
            label: None,
            speech_voices: vec![],
            image_inputs: None,
            reasoning_effort_label: None,
        };
        let label_only = current.model_display_is_optional();
        if label_only
            && let Some(name) = store
                .model_labels
                .get(&publication.key)
                .or_else(|| self.published_picker_label(&publication.key))
        {
            publication.finish_label(Some(name));
            store.model_labels.remember(&publication);
            let mut next = (*current).clone();
            next.model_display = Some(publication);
            return Some(self.publish_composer_model_display(&mut store, next));
        }
        let selected_acp_model = crate::providers::list::runtime_id_from_cli_runtime_provider_key(
            &publication.key.provider,
        )
        .filter(|runtime| {
            Self::composer_runtime_rows(&store, thread_id)
                .iter()
                .any(|row| {
                    row.runtime_id == *runtime
                        && row.kind == pioneer_protocol::CLIAgentRuntimeKind::Acp
                })
        })
        .and(
            publication
                .reasoning_effort
                .as_ref()
                .map(|_| publication.key.model.clone()),
        );
        let request = ModelRequest {
            label_only,
            purpose: current.domain().selected_mode.model_purpose(),
            selected_acp_model,
            retry: retry.is_some(),
            publication: publication.clone(),
        };
        let mut next = (*current).clone();
        next.model_display = Some(publication);
        let transition = self.publish_composer_model_display(&mut store, next);
        drop(store);
        let queued = {
            let owner = self
                .composer_models
                .lock()
                .expect("composer models poisoned");
            let sender = if label_only {
                &owner.labels
            } else {
                &owner.sender
            };
            sender
                .as_ref()
                .is_some_and(|sender| sender.try_send(ModelWork::Resolve(request.clone())).is_ok())
        };
        if !queued {
            if label_only {
                self.complete_model_label(request, None);
            } else {
                self.complete_composer_model_display(
                    request,
                    Err("Model request queue unavailable".into()),
                );
            }
        }
        Some(transition)
    }

    #[cfg(feature = "test-support")]
    pub fn confirm_selected_model_for_test(&self, thread: &str, workspace: &str) {
        let auth_ticket = self.current_auth_ticket();
        let mut store = self.composer_store.lock().unwrap();
        let mut next = (*store.drafts[thread]).clone();
        let domain = next.domain();
        store.next_operation += 1;
        next.model_display = Some(ComposerModelDisplayPublication {
            auth_ticket,
            identity: ComposerOperationIdentity {
                thread_id: thread.into(),
                draft_id: next.draft_id(),
                generation: store.next_operation,
            },
            key: presentation::provider_model_display_key(
                Some(workspace),
                domain.selected_provider.as_deref(),
                domain.selected_model.as_deref(),
            )
            .unwrap(),
            reasoning_effort: domain.selected_reasoning_effort.clone(),
            request: ComposerModelDisplayRequestState::Ready,
            label: None,
            speech_voices: vec![],
            image_inputs: None,
            reasoning_effort_label: None,
        });
        self.publish_composer_model_display(&mut store, next);
    }

    pub(super) fn publish_composer_model_display(
        &self,
        store: &mut super::store::ComposerStore,
        mut next: ComposerPublication,
    ) -> ClientTransition {
        next.revision = next
            .revision
            .checked_add(1)
            .expect("composer revision exhausted");
        next.refresh_runtime_readiness();
        let next = Arc::new(next);
        store.drafts.insert(next.thread_id().into(), next.clone());
        self.publish(
            &ClientMutationAuthority { _private: () },
            ClientScope::Composer {
                thread_id: next.thread_id().into(),
            },
            crate::core::ClientRevisions::new(
                crate::core::DomainRevision::new(next.revision()),
                crate::core::PresentationRevision::new(next.revision()),
                crate::core::ContentRevision::ZERO,
                crate::core::ScopedRevision::new(next.revision()),
            ),
            next,
            vec![],
        )
    }

    fn composer_model_request_is_current(&self, request: &ModelRequest) -> bool {
        if self.is_stopped() || self.current_auth_ticket() != request.publication.auth_ticket {
            return false;
        }
        let store = self.composer_store.lock().expect("composer store poisoned");
        self.current_model_draft(&store, request).is_some()
    }

    // Use the same ownership checks before starting a read and before applying it.
    fn current_model_draft(
        &self,
        store: &super::store::ComposerStore,
        request: &ModelRequest,
    ) -> Option<Arc<ComposerPublication>> {
        let id = &request.publication.identity;
        if store.suspended.contains(&id.thread_id)
            || !self.cli_catalog_matches_runtime_publication(
                &request.publication.key.workspace_id,
                Some(&request.publication.key.provider),
                &Self::composer_runtime_rows(store, &id.thread_id),
            )
        {
            return None;
        }
        store
            .drafts
            .get(&id.thread_id)
            .filter(|p| {
                p.draft_id() == id.draft_id
                    && p.targets.saved.is_none()
                    && p.domain().workflow_answer().is_none()
                    && p.domain().mode_policy().uses_model
                    && p.model_display_is_optional() == request.label_only
                    && p.domain().selected_mode.model_purpose() == request.purpose
                    && p.domain().selected_provider.as_deref()
                        == Some(request.publication.key.provider.as_str())
                    && p.domain().selected_model.as_deref()
                        == Some(request.publication.key.model.as_str())
                    && p.domain().selected_reasoning_effort == request.publication.reasoning_effort
                    && p.model_display.as_ref().is_some_and(|display| {
                        display.identity == *id
                            && display.auth_ticket == request.publication.auth_ticket
                            && display.request == ComposerModelDisplayRequestState::Loading
                    })
            })
            .cloned()
    }

    // Read only an already-published picker snapshot. Do not acquire a
    // collection lease: that would start provider discovery on a cache miss.
    fn published_picker_label(&self, key: &ProviderModelDisplayKey) -> Option<String> {
        use crate::providers::store::{ProviderCollectionKey, ProviderLoadState};
        let models = self.provider_collection_snapshot(&ProviderCollectionKey::models(
            key.workspace_id.clone(),
            key.provider.clone(),
            pioneer_protocol::ModelPurpose::Chat,
        ))?;
        if models.request() != ProviderLoadState::Ready {
            return None;
        }
        models
            .models()
            .iter()
            .map(|row| row.model())
            .find(|row| row.provider == key.provider && row.id == key.model)?
            .name
            .as_deref()
            .map(str::trim)
            .filter(|name| !name.is_empty() && !name.eq_ignore_ascii_case(&key.model))
            .map(str::to_owned)
    }

    fn complete_model_label(&self, request: ModelRequest, name: Option<String>) {
        if self.is_stopped() || self.current_auth_ticket() != request.publication.auth_ticket {
            return;
        }
        let mut store = self.composer_store.lock().expect("composer store poisoned");
        let Some(current) = self.current_model_draft(&store, &request) else {
            return;
        };
        let mut display = request.publication;
        display.finish_label(name);
        store.model_labels.remember(&display);
        let mut next = (*current).clone();
        next.model_display = Some(display);
        self.publish_composer_model_display(&mut store, next);
    }

    fn complete_composer_model_display(
        &self,
        request: ModelRequest,
        response: Result<ProviderListModelsResponse, String>,
    ) {
        if self.is_stopped() || self.current_auth_ticket() != request.publication.auth_ticket {
            return;
        }
        let mut store = self.composer_store.lock().expect("composer store poisoned");
        let Some(current) = self.current_model_draft(&store, &request) else {
            return;
        };
        let mut display = request.publication;
        let selected = response.and_then(|response| {
            response
                .models
                .into_iter()
                .find(|model| {
                    response.provider == display.key.provider
                        && model.provider == display.key.provider
                        && model.id == display.key.model
                        && super::model_picker::model_matches_purpose(model, request.purpose)
                })
                .ok_or_else(|| "Selected model unavailable".to_owned())
        });
        match selected {
            Ok(model) => {
                display.label = Some(presentation::model_selector_model_display_name(&model));
                display.reasoning_effort_label = presentation::reasoning_effort_rows_for_model(
                    &model,
                    display.reasoning_effort.as_deref(),
                )
                .into_iter()
                .find(|row| row.selected)
                .map(|row| row.label);
                if request.purpose == pioneer_protocol::ModelPurpose::Speech {
                    display.speech_voices = model.capabilities.speech_voices;
                } else if request.purpose.is_media() {
                    display.image_inputs = Some(model.capabilities);
                }
                display.request = ComposerModelDisplayRequestState::Ready;
            }
            Err(message) => display.request = ComposerModelDisplayRequestState::Failed { message },
        }
        let mut next = (*current).clone();
        next.model_display = Some(display);
        self.publish_composer_model_display(&mut store, next);
    }

    pub(super) fn invalidate_composer_model_display(
        &self,
        store: &mut super::store::ComposerStore,
        thread: &str,
    ) {
        if let Some(current) = store
            .drafts
            .get(thread)
            .filter(|draft| draft.model_display.is_some())
            .cloned()
        {
            let mut next = (*current).clone();
            next.model_display = None;
            self.publish_composer_model_display(store, next);
        }
    }

    pub(super) fn cancel_composer_model_display(&self, thread: &str) {
        let mut store = self.composer_store.lock().expect("composer store poisoned");
        let Some(current) = store
            .drafts
            .get(thread)
            .filter(|p| {
                p.model_display.as_ref().is_some_and(|display| {
                    display.request == ComposerModelDisplayRequestState::Loading
                })
            })
            .cloned()
        else {
            return;
        };
        let mut next = (*current).clone();
        next.model_display.as_mut().unwrap().request = ComposerModelDisplayRequestState::Cancelled;
        self.publish_composer_model_display(&mut store, next);
    }

    pub(crate) fn queue_composer_model_selection_refresh(&self) {
        let mut owner = self
            .composer_models
            .lock()
            .expect("composer models poisoned");
        if owner.sender.is_none() || owner.selection_pending {
            return;
        }
        owner.selection_pending = true;
        // A full queue already wakes the worker, which drains this coalesced flag.
        let _ = owner
            .sender
            .as_ref()
            .unwrap()
            .try_send(ModelWork::SelectionChanged);
    }

    fn refresh_composer_model_selections(&self) {
        let pending = {
            let mut owner = self
                .composer_models
                .lock()
                .expect("composer models poisoned");
            std::mem::take(&mut owner.selection_pending)
        };
        if !pending || self.is_stopped() {
            return;
        }
        let drafts = {
            let store = self.composer_store.lock().expect("composer store poisoned");
            store
                .drafts
                .values()
                .filter(|draft| !store.suspended.contains(draft.thread_id()))
                .map(|draft| (draft.thread_id().to_owned(), draft.draft_id()))
                .collect::<Vec<_>>()
        };
        for (thread_id, draft_id) in drafts {
            self.reconcile_composer_authorization(&thread_id, draft_id);
            self.observe_composer_runtime(&thread_id, None, false);
            let selection = self.resolved_composer_model_selection(&thread_id);
            let Some(current) = self.composer_snapshot(&thread_id) else {
                continue;
            };
            let action = super::state_machine::ComposerDomainAction::SyncResolvedModelSelection {
                selection,
                capability_target: None,
            };
            if super::state_machine::reduce_composer_domain_state(current.domain(), action.clone())
                .changed
            {
                self.composer_intent(super::store::ComposerIntent::Domain {
                    thread_id: thread_id.clone(),
                    draft_id,
                    action,
                });
            } else {
                self.observe_composer_model_display(&thread_id, None);
            }
        }
    }

    pub(crate) fn start_composer_model_display_controller(self: &Arc<Self>) {
        // A slow display RPC must not hold up selection reconciliation or
        // execution-critical runtime/media requests on the model worker.
        let (labels, label_rx) = mpsc::sync_channel::<ModelWork>(64);
        let weak = Arc::downgrade(self);
        let label_task = std::thread::Builder::new()
            .name("client-model-label".into())
            .spawn(move || {
                while let Ok(ModelWork::Resolve(request)) = label_rx.recv() {
                    let Some(core) = weak.upgrade() else { return };
                    if !core.composer_model_request_is_current(&request) {
                        continue;
                    }
                    let key = &request.publication.key;
                    // Another draft may have resolved the same key while queued.
                    let cached = core
                        .composer_store
                        .lock()
                        .expect("composer store poisoned")
                        .model_labels
                        .get(key);
                    let sender = core.transport_runtime().ws_command_sender();
                    drop(core);
                    let name = cached.or_else(|| {
                        crate::transport::ws::command_sender::provider_model_display(
                            &sender,
                            pioneer_protocol::ProviderModelDisplayParams {
                                workspace_id: key.workspace_id.clone(),
                                provider: key.provider.clone(),
                                model: key.model.clone(),
                            },
                        )
                        .ok()?
                        .name
                    });
                    let Some(core) = weak.upgrade() else { return };
                    core.complete_model_label(request, name);
                }
            })
            .expect("composer label worker");
        let (sender, receiver) = mpsc::sync_channel::<ModelWork>(64);
        let weak = Arc::downgrade(self);
        let task = std::thread::Builder::new()
            .name("client-composer-model".into())
            .spawn(move || {
                while let Ok(work) = receiver.recv() {
                    if let ModelWork::Resolve(request) = work {
                        let Some(core) = weak.upgrade() else {
                            return;
                        };
                        if core.composer_model_request_is_current(&request) {
                            let key = &request.publication.key;
                            let read = core.read_provider_collection(
                                crate::providers::store::ProviderCollectionKey::models(
                                    key.workspace_id.clone(),
                                    key.provider.clone(),
                                    request.purpose,
                                ),
                                request.retry,
                            );
                            drop(core);
                            let result = read
                                .and_then(|read| {
                                    read.wait_for_picker(
                                        request.selected_acp_model.as_deref(),
                                        || {
                                            weak.upgrade().is_some_and(|core| {
                                                core.composer_model_request_is_current(&request)
                                            })
                                        },
                                    )
                                })
                                .and_then(|p| p.models_response());
                            let Some(core) = weak.upgrade() else {
                                return;
                            };
                            core.complete_composer_model_display(
                                request,
                                result.map_err(|error| format!("{error:#}")),
                            );
                        }
                    }
                    let Some(core) = weak.upgrade() else {
                        return;
                    };
                    core.refresh_composer_model_selections();
                    core.observe_opening_core();
                }
            })
            .expect("composer model worker");
        let mut owner = self
            .composer_models
            .lock()
            .expect("composer models poisoned");
        owner.labels = Some(labels);
        owner.label_task = Some(label_task);
        owner.sender = Some(sender);
        owner.task = Some(task);
    }
}

#[cfg(test)]
pub(super) mod test_support {
    use super::*;

    pub(in crate::composer) struct FakeModelDisplay(mpsc::Receiver<ModelWork>);
    pub(in crate::composer) struct PendingModelDisplay(ModelRequest);

    impl FakeModelDisplay {
        pub(in crate::composer) fn install(core: &ClientCore) -> Self {
            let (sender, receiver) = mpsc::sync_channel(64);
            core.composer_models.lock().unwrap().labels = Some(sender.clone());
            core.composer_models.lock().unwrap().sender = Some(sender);
            Self(receiver)
        }

        pub(in crate::composer) fn take(&self) -> PendingModelDisplay {
            self.try_take().expect("model display request")
        }

        pub(in crate::composer) fn try_take(&self) -> Option<PendingModelDisplay> {
            self.next_request().map(PendingModelDisplay)
        }

        pub(in crate::composer) fn is_empty(&self) -> bool {
            self.next_request().is_none()
        }

        fn next_request(&self) -> Option<ModelRequest> {
            // Discard selection wakes without processing them: a fake must not
            // repair runtime selection through an unrelated background refresh.
            while let Ok(work) = self.0.try_recv() {
                if let ModelWork::Resolve(request) = work {
                    return Some(request);
                }
            }
            None
        }
    }

    impl PendingModelDisplay {
        pub(in crate::composer) fn complete(
            self,
            core: &ClientCore,
            response: ProviderListModelsResponse,
        ) {
            core.complete_composer_model_display(self.0, Ok(response));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        composer::{
            state_machine::{ComposerDomainAction, ComposerDomainState},
            store::ComposerIntent,
        },
        core::{ClientDemand, ClientIntent, ClientTransitionOutcome},
    };

    fn fixture() -> (Arc<ClientCore>, mpsc::Receiver<ModelWork>) {
        fixture_for(pioneer_protocol::ThreadMode::Agent)
    }
    fn fixture_for(
        mode: pioneer_protocol::ThreadMode,
    ) -> (Arc<ClientCore>, mpsc::Receiver<ModelWork>) {
        let core = Arc::new(ClientCore::new());
        let (sender, receiver) = mpsc::sync_channel(64);
        if mode == pioneer_protocol::ThreadMode::Agent {
            core.composer_models.lock().unwrap().labels = Some(sender);
        } else {
            core.composer_models.lock().unwrap().sender = Some(sender);
        }
        for thread_id in ["a", "b"] {
            core.composer_intent(ComposerIntent::Open {
                thread_id: thread_id.into(),
                defaults: ComposerDomainState {
                    selected_mode: mode,
                    mode_manually_selected: true,
                    selected_provider: Some("provider".into()),
                    selected_model: Some("model".into()),
                    selected_reasoning_effort: Some("high".into()),
                    selected_context_window: None,
                    selected_service_mode: None,
                    selected_context_authority: None,
                    ..Default::default()
                },
            });
        }
        (core, receiver)
    }
    fn receive(receiver: &mpsc::Receiver<ModelWork>) -> ModelRequest {
        match receiver.try_recv().unwrap() {
            ModelWork::Resolve(request) => request,
            ModelWork::SelectionChanged => panic!("unexpected selection wake"),
        }
    }
    fn observe(core: &ClientCore, retry: bool) -> ClientTransitionOutcome {
        let draft = core.composer_snapshot("a").unwrap();
        core.enqueue_composer_model_display(
            "a",
            Some("workspace"),
            core.current_auth_ticket(),
            retry.then(|| draft.draft_id()),
        )
        .map_or(ClientTransitionOutcome::Noop, |transition| {
            transition.outcome()
        })
    }
    fn response() -> ProviderListModelsResponse {
        serde_json::from_value(serde_json::json!({"provider": "provider", "models": [{
            "id": "model", "name": "Model display name", "provider": "provider", "limits": {},
            "capabilities": {"reasoning": {"supported": true, "effort_options": ["low", "high"]}}
        }]}))
        .unwrap()
    }

    #[test]
    fn cli_catalog_change_refreshes_saved_display_and_rejects_its_previous_request() {
        use pioneer_protocol::*;
        let core = super::super::runtime_selection::tests::fixture();
        core.transport_runtime()
            .ws_command_sender()
            .set_http_session_access_for_test(Some(crate::transport::http::GatewayHttpAccess {
                gateway_base_url: GatewayBaseUrl::parse_presentation("https://example.test")
                    .unwrap(),
                gateway_id: GatewayId::new("GAAAAAAAAAAAAAAAAAAAA").unwrap(),
                session_id: AuthSessionId::new("SAAAAAAAAAAAAAAAAAAAA").unwrap(),
                generation: 1,
                access_expires_at_unix: u64::MAX,
                access_token: AuthSecretString::new("synthetic"),
            }));
        let (sender, receiver) = mpsc::sync_channel(64);
        core.composer_models.lock().unwrap().sender = Some(sender);
        core.provider_runtime_intent(crate::providers::runtime::ProviderRuntimeIntent::Refresh {
            workspace_id: "ws".into(),
        });
        let mut runtime: RuntimeSummary = serde_json::from_value(serde_json::json!({
            "runtime_id":"codex", "kind":"codex", "display_name":"Codex", "enabled":true,
            "status":{"state":"ready"}, "models_refreshed_at_unix_ms":10,
            "capabilities": pioneer_protocol::RuntimeCapabilities {
                supports_threads: true,
                supports_model_list: true,
                ..Default::default()
            }
        }))
        .unwrap();
        let work = core.provider_runtime_request_for_test("ws").unwrap();
        core.complete_provider_runtime_for_test(
            work,
            Ok(CLIRuntimeListResponse {
                revision: 1,
                runtimes: vec![runtime.clone()],
            }),
        );
        let first = receive(&receiver);
        let response = |name: &str| {
            serde_json::from_value(serde_json::json!({
            "provider":"cli_runtime:codex", "models":[{"id":"model","provider":"cli_runtime:codex","name":name,"limits":{},"capabilities":{}}]
        })).unwrap()
        };
        core.complete_composer_model_display(first, Ok(response("Initial")));
        let before = core.composer_snapshot("a").unwrap();
        assert_eq!(
            before.model_display().unwrap().label.as_deref(),
            Some("Initial")
        );
        core.observe_composer_model_display("a", Some(before.draft_id()));
        let stale = receive(&receiver);
        runtime.models_refreshed_at_unix_ms = Some(20);
        core.observe_provider_runtime_notification(&GatewayNotification::CLIRuntimeStatusChanged(
            CLIRuntimeStatusChangedNotification {
                workspace_id: "ws".into(),
                revision: 2,
                runtime: runtime.clone(),
                removed: false,
            },
        ));
        let current = receive(&receiver);
        assert_ne!(stale.publication.identity, current.publication.identity);
        core.complete_composer_model_display(stale, Ok(response("Obsolete")));
        assert_eq!(
            core.composer_snapshot("a")
                .unwrap()
                .model_display()
                .unwrap()
                .request,
            ComposerModelDisplayRequestState::Loading
        );
        core.complete_composer_model_display(current, Ok(response("Updated")));
        let updated = core.composer_snapshot("a").unwrap();
        assert_eq!(
            updated.model_display().unwrap().label.as_deref(),
            Some("Updated")
        );
        assert_eq!(updated.domain(), before.domain());
        runtime.status = RuntimeStatus::Error {
            message: "diagnostic only".into(),
        };
        core.observe_provider_runtime_notification(&GatewayNotification::CLIRuntimeStatusChanged(
            CLIRuntimeStatusChangedNotification {
                workspace_id: "ws".into(),
                revision: 3,
                runtime,
                removed: false,
            },
        ));
        assert!(receiver.try_recv().is_err());
        assert_eq!(
            core.composer_snapshot("a").unwrap().model_display(),
            updated.model_display()
        );
    }

    #[test]
    fn changed_auth_ticket_replaces_loading_request_without_manual_retry() {
        let (core, receiver) = fixture();
        core.enqueue_composer_model_display("a", Some("workspace"), (999, None), None)
            .unwrap();
        let stale = receive(&receiver);
        assert!(!core.composer_model_request_is_current(&stale));
        assert_eq!(observe(&core, false), ClientTransitionOutcome::Changed);
        let current = receive(&receiver);
        assert_ne!(current.publication.identity, stale.publication.identity);
        let before = core.composer_snapshot("a").unwrap();
        core.complete_model_label(stale, Some("stale".into()));
        assert!(Arc::ptr_eq(&before, &core.composer_snapshot("a").unwrap()));
        core.complete_model_label(current, Some("current".into()));
        assert_eq!(
            core.composer_snapshot("a")
                .unwrap()
                .model_display()
                .unwrap()
                .request,
            ComposerModelDisplayRequestState::Ready
        );
        assert_eq!(observe(&core, false), ClientTransitionOutcome::Noop);
    }

    #[test]
    fn reuse_agent_label_across_reconnect_and_drafts_but_not_workspaces() {
        let (core, receiver) = fixture();
        observe(&core, false);
        core.complete_model_label(receive(&receiver), Some("Model name".into()));
        let ticket = (core.current_auth_ticket().0, Some(42));
        for thread in ["a", "b"] {
            core.enqueue_composer_model_display(thread, Some("workspace"), ticket, None)
                .unwrap();
            let draft = core.composer_snapshot(thread).unwrap();
            assert!(draft.model_ready_for_submission());
            assert_eq!(
                draft.model_display().unwrap().label.as_deref(),
                Some("Model name")
            );
            assert!(receiver.try_recv().is_err());
        }
        core.enqueue_composer_model_display("b", Some("other"), ticket, None)
            .unwrap();
        assert_eq!(receive(&receiver).publication.key.workspace_id, "other");
    }

    #[test]
    fn selected_model_and_reasoning_labels_publish_without_echo_or_repeat_request() {
        let (core, receiver) = fixture();
        assert_eq!(observe(&core, false), ClientTransitionOutcome::Changed);
        let request = receive(&receiver);
        assert!(core.composer_model_request_is_current(&request));
        assert_eq!(observe(&core, false), ClientTransitionOutcome::Noop);
        assert_eq!(observe(&core, true), ClientTransitionOutcome::Noop);
        assert!(receiver.try_recv().is_err());
        let b = core.composer_snapshot("b").unwrap();
        core.complete_model_label(request.clone(), Some("Model display name".into()));
        let current = core.composer_snapshot("a").unwrap();
        let display = current.model_display().unwrap();
        assert_eq!(display.request, ComposerModelDisplayRequestState::Ready);
        assert_eq!(display.label.as_deref(), Some("Model display name"));
        assert_eq!(display.reasoning_effort_label.as_deref(), Some("High"));
        assert!(Arc::ptr_eq(&b, &core.composer_snapshot("b").unwrap()));
        assert_eq!(observe(&core, false), ClientTransitionOutcome::Noop);
        core.complete_model_label(request, None);
        assert!(Arc::ptr_eq(&current, &core.composer_snapshot("a").unwrap()));
        assert_eq!(
            core.composer_intent(ComposerIntent::EditText {
                thread_id: "a".into(),
                draft_id: current.draft_id(),
                text: "next user edit".into()
            })
            .outcome(),
            ClientTransitionOutcome::Changed
        );
        let input = core.composer_snapshot("a").unwrap();
        let delivered = core
            .snapshot(&ClientScope::Composer {
                thread_id: "a".into(),
            })
            .unwrap()
            .typed::<ComposerPublication>()
            .unwrap()
            .payload();
        assert_eq!(delivered, input);
        assert_eq!(delivered.draft().text, "next user edit");
    }

    #[test]
    fn agent_submission_does_not_wait_for_display_or_require_retry() {
        let (core, receiver) = fixture();
        let initial = core.composer_snapshot("a").unwrap();
        assert!(initial.model_ready_for_submission());
        observe(&core, false);
        let loading = core.composer_snapshot("a").unwrap();
        assert!(loading.model_ready_for_submission());
        assert!(loading.has_same_submission_prerequisites(&initial));
        core.complete_model_label(receive(&receiver), None);
        let fallback = core.composer_snapshot("a").unwrap();
        assert!(fallback.model_ready_for_submission());
        assert!(loading.has_same_submission_prerequisites(&fallback));
        assert_eq!(
            fallback.selected_model_request(),
            Some(&ComposerModelDisplayRequestState::Ready)
        );
        assert_eq!(fallback.model_display().unwrap().label, None);
        assert_eq!(
            fallback
                .model_display()
                .unwrap()
                .reasoning_effort_label
                .as_deref(),
            Some("High")
        );
        assert_eq!(observe(&core, false), ClientTransitionOutcome::Noop);
    }

    #[test]
    fn chat_model_must_exist_but_editing_survives_failure_and_retry() {
        let (core, receiver) = fixture_for(pioneer_protocol::ThreadMode::Chat);
        observe(&core, false);
        let draft = core.composer_snapshot("a").unwrap();
        assert!(!draft.model_ready_for_submission());
        core.composer_intent(ComposerIntent::EditText {
            thread_id: "a".into(),
            draft_id: draft.draft_id(),
            text: "keep this".into(),
        });
        let mut missing = response();
        missing.models.clear();
        core.complete_composer_model_display(receive(&receiver), Ok(missing));
        let failed = core.composer_snapshot("a").unwrap();
        assert!(matches!(
            failed.selected_model_request(),
            Some(ComposerModelDisplayRequestState::Failed { .. })
        ));
        assert!(!failed.model_ready_for_submission());
        observe(&core, true);
        core.complete_composer_model_display(receive(&receiver), Ok(response()));
        let ready = core.composer_snapshot("a").unwrap();
        assert!(ready.model_ready_for_submission());
        assert_eq!(ready.draft().text, "keep this");
    }

    #[test]
    fn persistent_failure_waits_for_retry_and_rejects_old_generation() {
        let (core, receiver) = fixture_for(pioneer_protocol::ThreadMode::Chat);
        observe(&core, false);
        let first = receive(&receiver);
        core.complete_composer_model_display(first.clone(), Err("persistent failure".into()));
        let failed = core.composer_snapshot("a").unwrap();
        for _ in 0..16 {
            assert_eq!(observe(&core, false), ClientTransitionOutcome::Noop);
        }
        assert!(receiver.try_recv().is_err());
        assert!(Arc::ptr_eq(&failed, &core.composer_snapshot("a").unwrap()));
        assert_eq!(observe(&core, true), ClientTransitionOutcome::Changed);
        let second = receive(&receiver);
        assert_ne!(
            first.publication.identity.generation,
            second.publication.identity.generation
        );
        let pending = core.composer_snapshot("a").unwrap();
        core.complete_composer_model_display(first, Ok(response()));
        assert!(Arc::ptr_eq(&pending, &core.composer_snapshot("a").unwrap()));
        core.complete_composer_model_display(second, Ok(response()));
        assert_eq!(
            core.composer_snapshot("a")
                .unwrap()
                .model_display()
                .unwrap()
                .request,
            ComposerModelDisplayRequestState::Ready
        );
    }

    #[test]
    fn selection_change_replacement_draft_and_auth_ticket_reject_old_completion() {
        for changed in ["selection", "draft", "auth"] {
            let (core, receiver) = fixture();
            observe(&core, false);
            let mut request = receive(&receiver);
            let draft = core.composer_snapshot("a").unwrap();
            match changed {
                "selection" => {
                    core.composer_intent(ComposerIntent::Domain {
                        thread_id: "a".into(),
                        draft_id: draft.draft_id(),
                        action: ComposerDomainAction::SetModelSelectionFromUser {
                            provider: Some("other".into()),
                            model: Some("other".into()),
                            capability_target: None,
                        },
                    });
                }
                "draft" => {
                    core.composer_intent(ComposerIntent::Clear {
                        thread_id: "a".into(),
                        draft_id: draft.draft_id(),
                    });
                }
                _ => request.publication.auth_ticket.0 += 1,
            }
            let current = core.composer_snapshot("a").unwrap();
            assert!(!core.composer_model_request_is_current(&request));
            core.complete_model_label(request, Some("stale".into()));
            assert!(Arc::ptr_eq(&current, &core.composer_snapshot("a").unwrap()));
        }
    }

    #[test]
    fn binding_drop_suspension_and_shutdown_cancel_late_model_results() {
        for teardown in ["binding", "suspend", "shutdown", "retire"] {
            let (core, receiver) = fixture();
            let scope = ClientScope::Composer {
                thread_id: "a".into(),
            };
            let lease = core.subscribe(scope.clone(), std::num::NonZeroUsize::new(4).unwrap());
            observe(&core, false);
            let request = receive(&receiver);
            match teardown {
                "binding" => drop(lease),
                "suspend" => {
                    core.dispatch(ClientIntent::SetScopeDemand {
                        scope,
                        demand: ClientDemand::Suspended,
                        generation: crate::core::ClientGeneration::new(1),
                    });
                }
                "retire" => core.remove_thread_store("a"),
                _ => core.shutdown(),
            }
            assert!(!core.composer_model_request_is_current(&request));
            let current = core.composer_snapshot("a");
            core.complete_model_label(request, Some("stale".into()));
            assert_eq!(current, core.composer_snapshot("a"));
        }
    }

    #[test]
    fn mismatched_provider_and_full_queue_finish_with_bounded_failure() {
        let (core, receiver) = fixture_for(pioneer_protocol::ThreadMode::Chat);
        observe(&core, false);
        let request = receive(&receiver);
        let mut wrong = response();
        wrong.provider = "other".into();
        core.complete_composer_model_display(request, Ok(wrong));
        assert!(matches!(
            core.composer_snapshot("a")
                .unwrap()
                .model_display()
                .unwrap()
                .request,
            ComposerModelDisplayRequestState::Failed { .. }
        ));
        let (sender, _receiver) = mpsc::sync_channel(0);
        core.composer_models.lock().unwrap().sender = Some(sender);
        observe(&core, true);
        assert!(matches!(
            core.composer_snapshot("a")
                .unwrap()
                .model_display()
                .unwrap()
                .request,
            ComposerModelDisplayRequestState::Failed { .. }
        ));
        assert_eq!(observe(&core, false), ClientTransitionOutcome::Noop);
    }
}
