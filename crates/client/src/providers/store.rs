//! Scoped catalog and model descriptor ownership with coalesced, cancellable reads.
use super::list;
use crate::core::*;
use pioneer_protocol::{
    ProviderDefinition, ProviderListModelsResponse, ProviderListResponse, ProviderModelInfo,
    ProviderSummary,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Weak, mpsc},
};

pub use pioneer_protocol::ModelPurpose as ProviderModelKind;
#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(
    Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ProviderCollection {
    Catalog,
    Models {
        provider: String,
        purpose: ProviderModelKind,
    },
}
#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(
    Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct ProviderCollectionKey {
    workspace_id: String,
    collection: ProviderCollection,
}
impl ProviderCollectionKey {
    pub fn catalog(workspace_id: impl Into<String>) -> Self {
        Self {
            workspace_id: workspace_id.into(),
            collection: ProviderCollection::Catalog,
        }
    }
    pub fn models(
        workspace_id: impl Into<String>,
        provider: impl Into<String>,
        purpose: ProviderModelKind,
    ) -> Self {
        Self {
            workspace_id: workspace_id.into(),
            collection: ProviderCollection::Models {
                provider: provider.into(),
                purpose,
            },
        }
    }
    pub fn workspace_id(&self) -> &str {
        &self.workspace_id
    }
    pub fn collection(&self) -> &ProviderCollection {
        &self.collection
    }
}
#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ProviderCollectionIntent {
    Observe { key: ProviderCollectionKey },
    Release { key: ProviderCollectionKey },
    Refresh { key: ProviderCollectionKey },
}
#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderLoadState {
    #[default]
    Idle,
    Loading,
    Ready,
    Failed,
    Forbidden,
    Cancelled,
}
#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, serde::Serialize)]
pub struct ProviderCatalogRow {
    id: String,
    revision: u64,
    provider: ProviderSummary,
}
impl ProviderCatalogRow {
    pub fn id(&self) -> &str {
        &self.id
    }
    pub fn revision(&self) -> u64 {
        self.revision
    }
    pub fn provider(&self) -> &ProviderSummary {
        &self.provider
    }
}
#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, serde::Serialize)]
pub struct ProviderModelRow {
    id: String,
    revision: u64,
    model: ProviderModelInfo,
}
impl ProviderModelRow {
    pub fn id(&self) -> &str {
        &self.id
    }
    pub fn revision(&self) -> u64 {
        self.revision
    }
    pub fn model(&self) -> &ProviderModelInfo {
        &self.model
    }
}
#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, serde::Serialize)]
pub struct ProviderCollectionPublication {
    key: ProviderCollectionKey,
    revision: u64,
    request: ProviderLoadState,
    #[serde(skip_serializing_if = "Option::is_none")]
    failure: Option<String>,
    providers: Vec<Arc<ProviderCatalogRow>>,
    definitions: Vec<ProviderDefinition>,
    models: Vec<Arc<ProviderModelRow>>,
    #[serde(skip)]
    runtime_models: Option<Arc<pioneer_protocol::CLIRuntimeListModelsResponse>>,
}
impl ProviderCollectionPublication {
    fn apply_models(
        &mut self,
        mut response: ProviderListModelsResponse,
        purpose: ProviderModelKind,
    ) {
        if purpose == ProviderModelKind::Transcription {
            list::order_transcription_selector_models(&mut response.models);
        }
        let mut ids = std::collections::BTreeSet::new();
        if response.models.iter().all(|m| {
            !m.id.is_empty() && m.provider == response.provider && ids.insert(m.id.clone())
        }) {
            self.models = response
                .models
                .into_iter()
                .map(|model| {
                    let previous = self.models.iter().find(|row| row.id == model.id);
                    if let Some(row) = previous.filter(|row| equal(&row.model, &model)) {
                        return row.clone();
                    }
                    Arc::new(ProviderModelRow {
                        id: model.id.clone(),
                        revision: previous.map_or(1, |row| {
                            row.revision
                                .checked_add(1)
                                .expect("model row revision exhausted")
                        }),
                        model,
                    })
                })
                .collect();
            self.request = ProviderLoadState::Ready;
            self.failure = None;
        }
    }

    pub fn key(&self) -> &ProviderCollectionKey {
        &self.key
    }
    pub fn revision(&self) -> u64 {
        self.revision
    }
    pub fn request(&self) -> ProviderLoadState {
        self.request
    }
    pub fn providers(&self) -> &[Arc<ProviderCatalogRow>] {
        &self.providers
    }
    pub fn definitions(&self) -> &[ProviderDefinition] {
        &self.definitions
    }
    pub fn models(&self) -> &[Arc<ProviderModelRow>] {
        &self.models
    }
    pub fn catalog_response(&self) -> anyhow::Result<ProviderListResponse> {
        self.ensure_ready("provider_catalog_unavailable")?;
        anyhow::ensure!(
            matches!(self.key.collection, ProviderCollection::Catalog),
            "provider_catalog_unavailable"
        );
        Ok(ProviderListResponse {
            providers: self
                .providers
                .iter()
                .map(|row| row.provider.clone())
                .collect(),
            definitions: self.definitions.clone(),
        })
    }
    pub fn runtime_models_response(
        &self,
    ) -> anyhow::Result<pioneer_protocol::CLIRuntimeListModelsResponse> {
        self.ensure_ready("provider_models_unavailable")?;
        self.runtime_models
            .as_deref()
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("provider_models_unavailable"))
    }
    pub fn models_response(&self) -> anyhow::Result<ProviderListModelsResponse> {
        self.ensure_ready("provider_models_unavailable")?;
        let ProviderCollection::Models { provider, .. } = &self.key.collection else {
            anyhow::bail!("provider_collection_mismatch")
        };
        Ok(ProviderListModelsResponse {
            provider: provider.clone(),
            models: self.models.iter().map(|row| row.model.clone()).collect(),
        })
    }
    fn ensure_ready(&self, fallback: &str) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.request == ProviderLoadState::Ready,
            "{}",
            self.failure.as_deref().unwrap_or(fallback)
        );
        Ok(())
    }
}
#[derive(Clone, Debug)]
struct Request {
    work_context: pioneer_observability::work::WorkCarrier,
    key: ProviderCollectionKey,
    generation: u64,
    epoch: (u64, u64, Option<u64>),
}
impl PartialEq for Request {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key && self.generation == other.generation && self.epoch == other.epoch
    }
}
impl Eq for Request {}
struct Collection {
    publication: Arc<ProviderCollectionPublication>,
    request: Option<Request>,
    active: Option<crate::rpc::RequestBudget>,
    demand: usize,
    waiters: BTreeMap<u64, mpsc::SyncSender<Arc<ProviderCollectionPublication>>>,
}
impl Collection {
    fn retire(&mut self) {
        self.request = None;
        if let Some(active) = self.active.take() {
            active.cancel();
        }
    }
}

#[derive(Default)]
pub(crate) struct ProviderStore {
    collections: BTreeMap<ProviderCollectionKey, Collection>,
    generation: u64,
    waiter_generation: u64,
    sender: Option<mpsc::SyncSender<Request>>,
    observer: Option<pioneer_observability::queues::QueueObserver>,
    task: Option<std::thread::JoinHandle<()>>,
}
impl ProviderStore {
    pub(crate) fn stop(&mut self) {
        self.sender.take();
        for state in self.collections.values_mut() {
            state.retire();
        }
        self.collections.clear();
    }
}
impl Drop for ProviderStore {
    fn drop(&mut self) {
        self.stop();
        if let Some(task) = self.task.take() {
            if task.thread().id() != std::thread::current().id() {
                let _ = task.join();
            }
        }
    }
}
/// A background consumer's read lease. Dropping it withdraws only that demand.
/// Waiting never retains Client and must not run on a UI thread.
pub struct ProviderRead {
    core: Weak<ClientCore>,
    key: ProviderCollectionKey,
    identity: u64,
    receiver: mpsc::Receiver<Arc<ProviderCollectionPublication>>,
}
impl ProviderRead {
    pub fn wait(self) -> anyhow::Result<Arc<ProviderCollectionPublication>> {
        self.wait_while(|| true)
    }
    pub(crate) fn wait_for_picker(
        self,
        selected_model: Option<&str>,
        current: impl Fn() -> bool,
    ) -> anyhow::Result<Arc<ProviderCollectionPublication>> {
        let owner = self.core.clone();
        let base = self.wait_while(&current)?;
        let Some(model) = selected_model else {
            return Ok(base);
        };
        let ProviderCollection::Models { provider, purpose } = &base.key.collection else {
            return Ok(base);
        };
        let Some(runtime) = list::runtime_id_from_cli_runtime_provider_key(provider) else {
            return Ok(base);
        };
        let Some(selected) = base.models.iter().find(|row| row.id == model) else {
            return Ok(base);
        };
        if base.request != ProviderLoadState::Ready
            || selected
                .model
                .capabilities
                .reasoning
                .as_ref()
                .is_some_and(|r| !r.effort_options.is_empty())
        {
            return Ok(base);
        }
        let core = owner
            .upgrade()
            .ok_or_else(|| anyhow::anyhow!("provider_read_cancelled"))?;
        let epoch = core.provider_runtime_epoch();
        let connection = epoch
            .2
            .ok_or_else(|| anyhow::anyhow!("provider_read_cancelled"))?;
        let sender = core
            .transport_runtime()
            .ws_command_sender()
            .requests_for_connection(connection);
        drop(core);
        let still_current = || {
            current()
                && owner.upgrade().is_some_and(|core| {
                    epoch == core.provider_runtime_epoch()
                        && core.provider_collection_allowed(&base.key)
                })
        };
        anyhow::ensure!(still_current(), "provider_read_cancelled");
        let mut params = list::cli_runtime_list_models_params(&base.key.workspace_id, runtime);
        params.model_id = Some(model.to_owned());
        let mut response = crate::transport::ws::command_sender::cli_runtime_list_models_while(
            &sender,
            params,
            Some(&still_current),
        )
        .map_err(|error| {
            anyhow::anyhow!(
                "{}",
                crate::rpc::json_rpc_response_error(&error)
                    .map(|error| pioneer_protocol::sanitize_runtime_diagnostic_line(
                        &error.to_string()
                    ))
                    .unwrap_or_else(|| "provider_request_failed".into())
            )
        })?;
        sanitize_runtime_model_diagnostics(&mut response);
        let core = owner
            .upgrade()
            .ok_or_else(|| anyhow::anyhow!("provider_read_cancelled"))?;
        anyhow::ensure!(still_current(), "provider_read_cancelled");
        anyhow::ensure!(
            response.runtime_id == runtime,
            "provider_collection_mismatch"
        );
        let mut next = (*base).clone();
        next.request = ProviderLoadState::Failed;
        next.apply_models(
            list::provider_models_response_from_cli_runtime_models_response(
                provider.clone(),
                response.clone(),
            ),
            *purpose,
        );
        next.ensure_ready("provider_models_unavailable")?;
        next.runtime_models = Some(Arc::new(response));
        let mut store = core.provider_store.lock().expect("provider store poisoned");
        let state = store
            .collections
            .get_mut(&base.key)
            .ok_or_else(|| anyhow::anyhow!("provider_read_cancelled"))?;
        if Arc::ptr_eq(&state.publication, &base) && state.request.is_none() {
            core.publish_provider_collection(state, next);
            return Ok(state.publication.clone());
        }
        // A concurrent picker can resolve a different row of the same catalog.
        // Never replace its publication or deliver a retired catalog revision.
        anyhow::ensure!(
            state.publication.request == ProviderLoadState::Ready
                && state
                    .publication
                    .runtime_models
                    .as_ref()
                    .is_some_and(|current| current.refreshed_at_unix_ms.is_some()
                        && current.refreshed_at_unix_ms
                            == next
                                .runtime_models
                                .as_ref()
                                .and_then(|r| r.refreshed_at_unix_ms)),
            "provider_read_cancelled"
        );
        Ok(Arc::new(next))
    }

    pub fn wait_while(
        self,
        current: impl Fn() -> bool,
    ) -> anyhow::Result<Arc<ProviderCollectionPublication>> {
        loop {
            anyhow::ensure!(current(), "provider_read_cancelled");
            match self
                .receiver
                .recv_timeout(std::time::Duration::from_millis(100))
            {
                Ok(publication) => return Ok(publication),
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(_) => anyhow::bail!("provider_read_cancelled"),
            }
        }
    }
}
impl Drop for ProviderRead {
    fn drop(&mut self) {
        if let Some(core) = self.core.upgrade() {
            core.release_provider_read(&self.key, self.identity);
        }
    }
}
enum Response {
    Catalog(ProviderListResponse),
    Models(ProviderListModelsResponse),
    RuntimeModels(pioneer_protocol::CLIRuntimeListModelsResponse),
}
fn response_matches(key: &ProviderCollectionKey, response: &Response) -> bool {
    match (&key.collection, response) {
        (ProviderCollection::Catalog, Response::Catalog(_)) => true,
        (ProviderCollection::Models { provider, .. }, Response::Models(response)) => {
            &response.provider == provider
        }
        (ProviderCollection::Models { provider, .. }, Response::RuntimeModels(response)) => {
            list::runtime_id_from_cli_runtime_provider_key(provider)
                == Some(response.runtime_id.as_str())
        }
        _ => false,
    }
}
fn sanitize_runtime_model_diagnostics(
    response: &mut pioneer_protocol::CLIRuntimeListModelsResponse,
) {
    for diagnostic in &mut response.diagnostics {
        diagnostic.message =
            pioneer_protocol::sanitize_runtime_diagnostic_line(&diagnostic.message);
        diagnostic.code = pioneer_protocol::sanitize_runtime_diagnostic_line(&diagnostic.code);
    }
}

fn equal<T: serde::Serialize>(a: &T, b: &T) -> bool {
    serde_json::to_value(a).expect("provider serialization")
        == serde_json::to_value(b).expect("provider serialization")
}
impl ClientCore {
    pub fn provider_collection_snapshot(
        &self,
        key: &ProviderCollectionKey,
    ) -> Option<Arc<ProviderCollectionPublication>> {
        self.snapshot(&ClientScope::ProviderCollection { key: key.clone() })
            .and_then(|p| p.snapshot().payload())
    }
    fn provider_collection_allowed(&self, key: &ProviderCollectionKey) -> bool {
        let Some(snapshot) = self
            .authorization_snapshot(Some(&key.workspace_id), None)
            .or_else(|| self.authorization_snapshot(None, None))
        else {
            return false;
        };
        let capability = crate::authorization::principal_presentation_capabilities(&snapshot);
        capability.can_manage_capabilities
            || snapshot
                .workspace
                .as_ref()
                .is_some_and(|workspace| match &key.collection {
                    ProviderCollection::Models { provider, .. }
                        if list::runtime_id_from_cli_runtime_provider_key(provider).is_some() =>
                    {
                        workspace.capabilities.can_use_cli_runtimes
                    }
                    _ => workspace.capabilities.can_use_providers,
                })
    }
    fn publish_provider_collection(
        &self,
        state: &mut Collection,
        mut next: ProviderCollectionPublication,
    ) -> ClientTransition {
        next.revision = state.publication.revision;
        if equal(&next, state.publication.as_ref())
            && next.runtime_models == state.publication.runtime_models
        {
            return self.navigation_outcome(ClientTransitionOutcome::Noop);
        }
        let scope = ClientScope::ProviderCollection {
            key: next.key.clone(),
        };
        next.revision = next
            .revision
            .max(
                self.snapshot(&scope)
                    .map_or(0, |p| p.revisions().scoped().get()),
            )
            .checked_add(1)
            .expect("provider revision exhausted");
        state.publication = Arc::new(next);
        let transition = self.publish(
            &ClientMutationAuthority { _private: () },
            scope,
            crate::threads::registry::revisions(state.publication.revision),
            state.publication.clone(),
            vec![],
        );
        if state.publication.request != ProviderLoadState::Loading {
            for (_, waiter) in std::mem::take(&mut state.waiters) {
                let _ = waiter.try_send(state.publication.clone());
            }
        }
        transition
    }
    fn sync_provider_startup(&self, key: &ProviderCollectionKey) {
        use crate::gateway::session_controller::{StartupStage, StartupStageState};
        if !matches!(key.collection, ProviderCollection::Catalog)
            || self.navigation_snapshot().workspace_id() != Some(key.workspace_id.as_str())
        {
            return;
        }
        let Some(publication) = self.provider_collection_snapshot(key) else {
            return;
        };
        let startup = self
            .gateway_session()
            .startup
            .stages
            .get(&StartupStage::Provider)
            .copied();
        if startup.is_none() || startup == Some(StartupStageState::Pending) {
            let stage = match publication.request {
                ProviderLoadState::Loading => StartupStageState::Pending,
                ProviderLoadState::Ready => StartupStageState::Succeeded,
                ProviderLoadState::Failed | ProviderLoadState::Forbidden => {
                    StartupStageState::Failed
                }
                _ => StartupStageState::Cancelled,
            };
            self.update_startup_stage(StartupStage::Provider, stage);
        }
    }
    pub fn provider_collection_intent(&self, intent: ProviderCollectionIntent) -> ClientTransition {
        let key = match &intent {
            ProviderCollectionIntent::Observe { key }
            | ProviderCollectionIntent::Release { key }
            | ProviderCollectionIntent::Refresh { key } => key.clone(),
        };
        let result = self.reduce_provider_collection_intent(intent);
        self.sync_provider_startup(&key);
        result
    }
    fn reduce_provider_collection_intent(
        &self,
        intent: ProviderCollectionIntent,
    ) -> ClientTransition {
        let (key, observe, release) = match intent {
            ProviderCollectionIntent::Observe { key } => (key, true, false),
            ProviderCollectionIntent::Release { key } => (key, false, true),
            ProviderCollectionIntent::Refresh { key } => (key, false, false),
        };
        if self.is_stopped() || key.workspace_id.trim().is_empty() {
            return self.reject_intent();
        }
        let allowed = self.provider_collection_allowed(&key);
        let epoch = self.provider_runtime_epoch();
        let mut owner = self.provider_store.lock().expect("provider store poisoned");
        if release && !owner.collections.contains_key(&key) {
            return self.navigation_outcome(ClientTransitionOutcome::Noop);
        }
        let state = owner
            .collections
            .entry(key.clone())
            .or_insert_with(|| Collection {
                publication: Arc::new(ProviderCollectionPublication {
                    key: key.clone(),
                    revision: 0,
                    request: ProviderLoadState::Idle,
                    failure: None,
                    providers: vec![],
                    definitions: vec![],
                    models: vec![],
                    runtime_models: None,
                }),
                request: None,
                active: None,
                demand: 0,
                waiters: BTreeMap::new(),
            });
        if release {
            state.demand = state.demand.saturating_sub(1);
            return self.cancel_unused_provider_collection(state);
        }
        if observe {
            state.demand = state
                .demand
                .checked_add(1)
                .expect("provider demand exhausted");
        }
        if !allowed {
            state.retire();
            let mut next = (*state.publication).clone();
            next.request = ProviderLoadState::Forbidden;
            next.failure = None;
            next.providers.clear();
            next.definitions.clear();
            next.models.clear();
            next.runtime_models = None;
            return self.publish_provider_collection(state, next);
        }
        if state.request.is_some()
            || observe
                && matches!(
                    state.publication.request,
                    ProviderLoadState::Ready | ProviderLoadState::Failed
                )
        {
            return self.navigation_outcome(ClientTransitionOutcome::Noop);
        }
        owner.generation = owner
            .generation
            .checked_add(1)
            .expect("provider request generation exhausted");
        let request = Request {
            work_context: pioneer_observability::work::WorkCarrier::child(
                pioneer_observability::work::Boundary::StdThread,
                pioneer_observability::work::WorkKind::ClientCommand,
                pioneer_observability::work::Trigger::Event,
                pioneer_observability::work::ExecutorRole::ClientController,
            ),
            key: key.clone(),
            generation: owner.generation,
            epoch,
        };
        let queued = owner.sender.as_ref().is_some_and(|sender| {
            pioneer_observability::queues::observe_try_send(
                owner.observer.as_ref(),
                pioneer_observability::queues::QueueBytes::Unsupported,
                || sender.try_send(request.clone()),
            )
            .is_ok()
        });
        let state = owner
            .collections
            .get_mut(&key)
            .expect("registered collection");
        state.request = queued.then_some(request);
        let mut next = (*state.publication).clone();
        next.request = if queued {
            ProviderLoadState::Loading
        } else {
            ProviderLoadState::Failed
        };
        next.failure = (!queued).then(|| "provider_request_queue_unavailable".into());
        self.publish_provider_collection(state, next)
    }
    fn cancel_unused_provider_collection(&self, state: &mut Collection) -> ClientTransition {
        if state.demand > 0 || !state.waiters.is_empty() || state.request.is_none() {
            return self.navigation_outcome(ClientTransitionOutcome::Noop);
        }
        state.retire();
        let mut next = (*state.publication).clone();
        next.request = ProviderLoadState::Cancelled;
        next.failure = None;
        self.publish_provider_collection(state, next)
    }
    pub fn read_provider_collection(
        self: &Arc<Self>,
        key: ProviderCollectionKey,
        retry: bool,
    ) -> anyhow::Result<ProviderRead> {
        self.provider_collection_intent(ProviderCollectionIntent::Observe { key: key.clone() });
        if retry {
            self.provider_collection_intent(ProviderCollectionIntent::Refresh { key: key.clone() });
        }
        let (sender, receiver) = mpsc::sync_channel(1);
        let mut owner = self.provider_store.lock().expect("provider store poisoned");
        owner.waiter_generation = owner
            .waiter_generation
            .checked_add(1)
            .expect("provider read identity exhausted");
        let identity = owner.waiter_generation;
        let Some(state) = owner.collections.get_mut(&key) else {
            anyhow::bail!("provider_read_unavailable")
        };
        state.demand = state.demand.saturating_sub(1);
        if state.waiters.len() >= 64 {
            self.cancel_unused_provider_collection(state);
            anyhow::bail!("provider_read_overloaded");
        }
        if state.publication.request == ProviderLoadState::Loading {
            state.waiters.insert(identity, sender);
        } else {
            let _ = sender.try_send(state.publication.clone());
        }
        Ok(ProviderRead {
            core: Arc::downgrade(self),
            key,
            identity,
            receiver,
        })
    }
    fn release_provider_read(&self, key: &ProviderCollectionKey, identity: u64) {
        let mut owner = self.provider_store.lock().expect("provider store poisoned");
        if let Some(state) = owner.collections.get_mut(key) {
            state.waiters.remove(&identity);
            self.cancel_unused_provider_collection(state);
        }
    }
    fn begin_provider_collection_rpc(
        &self,
        request: &Request,
    ) -> Option<crate::rpc::RequestBudget> {
        if self.is_stopped() || self.provider_runtime_epoch() != request.epoch {
            return None;
        }
        let mut store = self.provider_store.lock().expect("provider store poisoned");
        let state = store.collections.get_mut(&request.key)?;
        if state.request.as_ref() != Some(request) || state.active.is_some() {
            return None;
        }
        let budget = crate::rpc::RequestBudget::new(
            std::time::Instant::now() + crate::rpc::RPC_REQUEST_TIMEOUT,
        );
        state.active = Some(budget.clone());
        Some(budget)
    }
    fn complete_provider_collection(&self, request: Request, result: anyhow::Result<Response>) {
        if self.is_stopped()
            || self.provider_runtime_epoch() != request.epoch
            || result
                .as_ref()
                .is_ok_and(|response| !response_matches(&request.key, response))
        {
            return;
        }
        let allowed = self.provider_collection_allowed(&request.key);
        let mut owner = self.provider_store.lock().expect("provider store poisoned");
        let Some(state) = owner
            .collections
            .get_mut(&request.key)
            .filter(|state| state.request.as_ref() == Some(&request))
        else {
            return;
        };
        state.active = None;
        state.request = None;
        let mut next = (*state.publication).clone();
        let result = match result {
            Ok(Response::RuntimeModels(mut response)) => {
                let expected = match &request.key.collection {
                    ProviderCollection::Models { provider, .. } => {
                        list::runtime_id_from_cli_runtime_provider_key(provider)
                    }
                    _ => None,
                };
                if expected != Some(response.runtime_id.as_str()) {
                    return;
                }
                sanitize_runtime_model_diagnostics(&mut response);
                let provider = list::cli_runtime_provider_key(&response.runtime_id);
                let models = list::provider_models_response_from_cli_runtime_models_response(
                    provider,
                    response.clone(),
                );
                next.runtime_models = Some(Arc::new(response));
                Ok(Response::Models(models))
            }
            other => other,
        };
        if !allowed {
            next.request = ProviderLoadState::Forbidden;
            next.failure = None;
            next.providers.clear();
            next.definitions.clear();
            next.models.clear();
            next.runtime_models = None;
        } else {
            next.request = ProviderLoadState::Failed;
            next.failure = Some(match result.as_ref() {
                Err(error) => {
                    // Gateway provider errors are already authority-redacted.
                    // Keep the typed public RPC cause; never expose an arbitrary
                    // local error chain or response body to the picker.
                    crate::rpc::json_rpc_response_error(error)
                        .map(|error| {
                            pioneer_protocol::sanitize_runtime_diagnostic_line(&error.to_string())
                        })
                        .unwrap_or_else(|| "provider_request_failed".into())
                }
                Ok(_) => "provider_response_invalid".into(),
            });
            match (result, &request.key.collection) {
                (Ok(Response::Catalog(response)), ProviderCollection::Catalog) => {
                    next.definitions = response.definitions;
                    let mut ids = std::collections::BTreeSet::new();
                    if response
                        .providers
                        .iter()
                        .all(|p| !p.name.is_empty() && ids.insert(p.name.clone()))
                    {
                        next.providers = response
                            .providers
                            .into_iter()
                            .map(|provider| {
                                let provider =
                                    super::credentials::public_provider_summary(provider);
                                let previous =
                                    next.providers.iter().find(|row| row.id == provider.name);
                                if let Some(row) =
                                    previous.filter(|row| equal(&row.provider, &provider))
                                {
                                    return row.clone();
                                }
                                Arc::new(ProviderCatalogRow {
                                    id: provider.name.clone(),
                                    revision: previous.map_or(1, |row| {
                                        row.revision
                                            .checked_add(1)
                                            .expect("provider row revision exhausted")
                                    }),
                                    provider,
                                })
                            })
                            .collect();
                        next.request = ProviderLoadState::Ready;
                        next.failure = None;
                    }
                }
                (
                    Ok(Response::Models(response)),
                    ProviderCollection::Models { provider, purpose },
                ) if &response.provider == provider => {
                    next.apply_models(response, *purpose);
                }
                _ => {}
            }
        }
        self.publish_provider_collection(state, next);
        drop(owner);
        self.sync_provider_startup(&request.key);
    }
    /// Called by the runtime owner before it publishes new catalog evidence.
    /// Removing the request identity fences even an already received old RPC
    /// response. Existing waiters follow the replacement request, not its data.
    pub(super) fn invalidate_cli_runtime_model_collections(
        &self,
        workspace: &str,
        runtime_ids: &[String],
    ) {
        if runtime_ids.is_empty() {
            return;
        }
        let mut owner = self.provider_store.lock().expect("provider store poisoned");
        for (key, state) in &mut owner.collections {
            if key.workspace_id != workspace
                || !matches!(&key.collection,
                ProviderCollection::Models { provider, .. } if list::runtime_id_from_cli_runtime_provider_key(provider)
                    .is_some_and(|id| runtime_ids.iter().any(|changed| changed == id)))
            {
                continue;
            }
            let demanded = state.demand > 0 || !state.waiters.is_empty();
            state.retire();
            let mut next = (*state.publication).clone();
            next.models.clear();
            next.runtime_models = None;
            next.failure = None;
            // Do not release current readers with an obsolete terminal value.
            next.request = if demanded {
                ProviderLoadState::Loading
            } else {
                ProviderLoadState::Idle
            };
            self.publish_provider_collection(state, next);
        }
    }

    /// Resume after releasing the runtime owner: authorization publication
    /// takes identity -> runtime, so runtime -> identity must never be nested.
    pub(crate) fn resume_cli_runtime_model_collections(&self, workspace: &str) {
        let keys = self
            .provider_store
            .lock()
            .expect("provider store poisoned")
            .collections
            .iter()
            .filter(|(key, state)| {
                key.workspace_id == workspace
                    && state.request.is_none()
                    && state.publication.request == ProviderLoadState::Loading
                    && (state.demand > 0 || !state.waiters.is_empty())
                    && matches!(&key.collection, ProviderCollection::Models { provider, .. }
                    if list::runtime_id_from_cli_runtime_provider_key(provider).is_some())
            })
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        for key in keys {
            self.provider_collection_intent(ProviderCollectionIntent::Refresh { key });
        }
    }

    pub(crate) fn invalidate_provider_collections(&self) {
        let mut owner = self.provider_store.lock().expect("provider store poisoned");
        for state in owner.collections.values_mut() {
            state.retire();
            let mut next = (*state.publication).clone();
            next.providers.clear();
            next.definitions.clear();
            next.models.clear();
            next.runtime_models = None;
            next.request = ProviderLoadState::Cancelled;
            next.failure = None;
            self.publish_provider_collection(state, next);
        }
    }
    pub(crate) fn resume_provider_collection_demand(&self) {
        let keys: Vec<_> = self
            .provider_store
            .lock()
            .expect("provider store poisoned")
            .collections
            .iter()
            .filter(|(_, state)| {
                state.demand > 0
                    && matches!(
                        state.publication.request,
                        ProviderLoadState::Cancelled | ProviderLoadState::Forbidden
                    )
            })
            .map(|(key, _)| key.clone())
            .collect();
        for key in keys {
            self.provider_collection_intent(ProviderCollectionIntent::Refresh { key });
        }
    }
    pub(super) fn refresh_provider_models(&self, workspace: &str, provider: &str) {
        let keys: Vec<_> = self.provider_store.lock().expect("provider store poisoned").collections.keys().filter(|key| key.workspace_id == workspace && matches!(&key.collection, ProviderCollection::Models { provider: id, .. } if id == provider)).cloned().collect();
        for key in keys {
            self.provider_collection_intent(ProviderCollectionIntent::Refresh { key });
        }
    }
    pub(crate) fn start_provider_controller(self: &Arc<Self>) {
        let (sender, receiver) = mpsc::sync_channel::<Request>(64);
        let queue_observer = pioneer_observability::queues::QueueObserver::new(
            pioneer_observability::queues::QueueKind::ClientController,
            Some(64),
            "unsupported: controller request payload/shared references are not serialized",
        );
        let worker_queue = queue_observer.clone();
        let weak = Arc::downgrade(self);
        let task = std::thread::Builder::new()
            .name("client-provider-catalog".into())
            .spawn(move || {
                while let Ok(request) = receiver.recv() {
                    worker_queue.dequeued(pioneer_observability::queues::QueueBytes::Unsupported);
                    let mut processing = worker_queue.processing();
                    let carrier = request.work_context.clone().received(
                        pioneer_observability::work::Boundary::StdThread,
                        pioneer_observability::work::WorkKind::ClientCommand,
                        pioneer_observability::work::ExecutorRole::ClientController,
                    );
                    let _scope = carrier.enter();
                    let mut active_work = pioneer_observability::live::WorkGuard::start(
                        pioneer_observability::work::current(),
                        false,
                    );
                    let Some(core) = weak.upgrade() else {
                        return;
                    };
                    use crate::transport::ws::command_sender as rpc;
                    let Some(budget) = core.begin_provider_collection_rpc(&request) else {
                        continue;
                    };
                    let Some(connection) = request.epoch.2 else {
                        core.complete_provider_collection(
                            request,
                            Err(anyhow::anyhow!("provider_read_cancelled")),
                        );
                        processing.processed();
                        active_work.finish(pioneer_observability::work::Outcome::Failed);
                        continue;
                    };
                    let sender = budget.bind(
                        core.transport_runtime()
                            .ws_command_sender()
                            .requests_for_connection(connection),
                    );
                    drop(core);
                    let key = &request.key;
                    let result = match &key.collection {
                        ProviderCollection::Catalog => rpc::provider_list(
                            &sender,
                            list::provider_list_params(&key.workspace_id),
                        )
                        .map(Response::Catalog),
                        ProviderCollection::Models { provider, purpose } => {
                            if purpose.is_media() && !list::is_api_provider_key(provider) {
                                // A stale saved runtime must never trigger CLI/ACP discovery for media generation.
                                Ok(Response::Models(ProviderListModelsResponse {
                                    provider: provider.clone(),
                                    models: Vec::new(),
                                }))
                            } else if let Some(runtime) =
                                list::runtime_id_from_cli_runtime_provider_key(provider)
                            {
                                rpc::cli_runtime_list_models(
                                    &sender,
                                    list::cli_runtime_list_models_params(
                                        &key.workspace_id,
                                        runtime,
                                    ),
                                )
                                .map(Response::RuntimeModels)
                            } else {
                                let mut params =
                                    list::provider_list_models_params(&key.workspace_id, provider);
                                params.purpose = *purpose;
                                match purpose {
                                    ProviderModelKind::Decision => {
                                        rpc::provider_list_decision_models(&sender, params)
                                    }
                                    ProviderModelKind::Embeddings => {
                                        rpc::provider_list_embedding_models(&sender, params)
                                    }
                                    ProviderModelKind::Transcription => {
                                        rpc::provider_list_transcription_models(&sender, params)
                                    }
                                    ProviderModelKind::Chat
                                    | ProviderModelKind::Image
                                    | ProviderModelKind::Video
                                    | ProviderModelKind::Speech => {
                                        rpc::provider_list_models(&sender, params)
                                    }
                                }
                                .map(Response::Models)
                            }
                        }
                    };
                    // A malformed transport reply is an explicit request failure. The reducer
                    // itself rejects misrouted completions without consuming the active request.
                    let result = result.and_then(|response| {
                        anyhow::ensure!(
                            response_matches(key, &response),
                            "provider_response_scope_mismatch"
                        );
                        Ok(response)
                    });
                    let outcome = if result.is_ok() {
                        pioneer_observability::work::Outcome::Completed
                    } else {
                        pioneer_observability::work::Outcome::Failed
                    };
                    if let Some(core) = weak.upgrade() {
                        core.complete_provider_collection(request, result);
                    } else {
                        return;
                    }
                    processing.processed();
                    active_work.finish(outcome);
                }
            })
            .expect("provider catalog worker");
        let mut owner = self.provider_store.lock().expect("provider store poisoned");
        owner.observer = Some(queue_observer);
        owner.sender = Some(sender);
        owner.task = Some(task);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pioneer_protocol::*;
    fn fixture() -> (Arc<ClientCore>, mpsc::Receiver<Request>) {
        let core = Arc::new(ClientCore::new());
        let role = AuthorizationRolePresentation {
            key: "admin".into(),
            display_name: "Administrator".into(),
            description: String::new(),
            built_in: false,
        };
        core.accept_authorization_projection(
            0,
            None,
            AuthorizationCapabilitySnapshot {
                schema_version: AUTHORIZATION_CAPABILITY_SNAPSHOT_SCHEMA_VERSION,
                authorization_revision: 1,
                principal_id: PrincipalId::new("PAAAAAAAAAAAAAAAAAAAA").unwrap(),
                role_key: "admin".into(),
                role,
                global: AuthorizationGlobalCapabilities {
                    can_manage_capabilities: true,
                    ..Default::default()
                },
                workspace: None,
                thread: None,
            },
        );
        let (sender, receiver) = mpsc::sync_channel(64);
        core.provider_store.lock().unwrap().sender = Some(sender);
        (core, receiver)
    }
    fn catalog(names: &[&str]) -> Response {
        Response::Catalog(ProviderListResponse {
            providers: names.iter().map(|name| serde_json::from_value(serde_json::json!({"name": name, "capabilities": {}, "api_key_configured": true})).unwrap()).collect(),
            definitions: vec![],
        })
    }
    fn models(provider: &str, names: &[&str]) -> Response {
        Response::Models(ProviderListModelsResponse { provider: provider.into(), models: names.iter().map(|id| serde_json::from_value(serde_json::json!({"id":id,"name":id,"provider":provider,"limits":{},"capabilities":{}})).unwrap()).collect() })
    }
    #[test]
    fn cli_catalog_update_fences_shared_collection_and_only_refreshes_its_scope() {
        use crate::providers::runtime::ProviderRuntimeIntent;
        let (core, requests) = fixture();
        let key = ProviderCollectionKey::models(
            "workspace",
            "cli_runtime:codex",
            ProviderModelKind::Chat,
        );
        let other = ProviderCollectionKey::models("workspace", "openai", ProviderModelKind::Chat);
        core.provider_collection_intent(ProviderCollectionIntent::Observe { key: other.clone() });
        core.complete_provider_collection(
            requests.try_recv().unwrap(),
            Ok(models("openai", &["untouched"])),
        );
        let other_before = core.provider_collection_snapshot(&other).unwrap();
        let different_workspace = ProviderCollectionKey::models(
            "elsewhere",
            "cli_runtime:codex",
            ProviderModelKind::Chat,
        );
        core.provider_collection_intent(ProviderCollectionIntent::Observe {
            key: different_workspace.clone(),
        });
        core.complete_provider_collection(
            requests.try_recv().unwrap(),
            Ok(models("cli_runtime:codex", &["elsewhere"])),
        );
        let elsewhere_before = core
            .provider_collection_snapshot(&different_workspace)
            .unwrap();
        core.provider_runtime_intent(ProviderRuntimeIntent::Observe {
            workspace_id: "workspace".into(),
        });
        let mut runtime: RuntimeSummary = serde_json::from_value(serde_json::json!({
            "runtime_id":"codex", "kind":"codex", "display_name":"Codex", "enabled":true,
            "status":{"state":"initializing"}, "capabilities": pioneer_protocol::RuntimeCapabilities {
                supports_threads: true,
                supports_model_list: true,
                ..Default::default()
            }
        })).unwrap();
        let initial = core.provider_runtime_request_for_test("workspace").unwrap();
        core.complete_provider_runtime_for_test(
            initial,
            Ok(CLIRuntimeListResponse {
                revision: 1,
                runtimes: vec![runtime.clone()],
            }),
        );
        let read = core.read_provider_collection(key.clone(), false).unwrap();
        let stale = requests.try_recv().unwrap();
        runtime.models_refreshed_at_unix_ms = Some(10);
        core.observe_provider_runtime_notification(&GatewayNotification::CLIRuntimeStatusChanged(
            CLIRuntimeStatusChangedNotification {
                workspace_id: "workspace".into(),
                revision: 2,
                runtime: runtime.clone(),
                removed: false,
            },
        ));
        let current = requests.try_recv().unwrap();
        assert_ne!(stale.generation, current.generation);
        core.complete_provider_collection(stale, Ok(models("cli_runtime:codex", &["obsolete"])));
        assert!(
            core.provider_collection_snapshot(&key)
                .unwrap()
                .models()
                .is_empty()
        );
        core.complete_provider_collection(current, Ok(models("cli_runtime:codex", &["current"])));
        assert_eq!(read.wait().unwrap().models()[0].id(), "current");
        assert!(Arc::ptr_eq(
            &other_before,
            &core.provider_collection_snapshot(&other).unwrap()
        ));
        assert!(Arc::ptr_eq(
            &elsewhere_before,
            &core
                .provider_collection_snapshot(&different_workspace)
                .unwrap()
        ));
        let before = core.provider_collection_snapshot(&key).unwrap();
        runtime.status = RuntimeStatus::Error {
            message: "account/read failed".into(),
        };
        core.observe_provider_runtime_notification(&GatewayNotification::CLIRuntimeStatusChanged(
            CLIRuntimeStatusChangedNotification {
                workspace_id: "workspace".into(),
                revision: 3,
                runtime,
                removed: false,
            },
        ));
        assert!(Arc::ptr_eq(
            &before,
            &core.provider_collection_snapshot(&key).unwrap()
        ));
        assert!(requests.try_recv().is_err());
    }

    fn transcription_model(id: &str, recommended: bool) -> ProviderModelInfo {
        ProviderModelInfo {
            service_modes: None,
            context_authority: None,
            context_tiers: None,
            id: id.to_owned(),
            name: Some(id.to_owned()),
            description: None,
            created: None,
            provider: "local".to_owned(),
            owned_by: None,
            limits: ProviderModelLimits::default(),
            capabilities: ProviderModelCapabilities {
                transcription: Some(true),
                ..Default::default()
            },
            transcription: Some(ProviderTranscriptionModelMetadata {
                engine: "test".to_owned(),
                download_size_mb: 1,
                accuracy_score: 1,
                speed_score: 1,
                supports_translation: false,
                supported_languages: vec!["en".to_owned()],
                supports_language_selection: false,
                recommended,
            }),
            pricing: None,
            active: Some(true),
            family: Some("test".to_owned()),
            lifecycle_status: None,
        }
    }

    #[test]
    fn transcription_collection_preserves_recommended_order_and_safe_public_metadata() {
        let expected_ids = [
            "small",
            "medium",
            "turbo",
            "large",
            "breeze-asr",
            "parakeet-tdt-0.6b-v2",
            "parakeet-tdt-0.6b-v3",
            "moonshine-base",
            "moonshine-tiny-streaming-en",
            "moonshine-small-streaming-en",
            "moonshine-medium-streaming-en",
            "sense-voice-int8",
            "gigaam-v3-e2e-ctc",
            "canary-180m-flash",
            "canary-1b-v2",
            "cohere-int8",
        ];
        let models = expected_ids
            .iter()
            .map(|id| transcription_model(id, *id == "parakeet-tdt-0.6b-v3"))
            .collect();
        let (core, requests) = fixture();
        let key =
            ProviderCollectionKey::models("workspace", "local", ProviderModelKind::Transcription);
        let read = core.read_provider_collection(key, false).unwrap();
        core.complete_provider_collection(
            requests.try_recv().unwrap(),
            Ok(Response::Models(ProviderListModelsResponse {
                provider: "local".into(),
                models,
            })),
        );
        let response = read.wait().unwrap().models_response().unwrap();
        assert_eq!(response.models.len(), expected_ids.len());
        assert_eq!(response.models[0].id, "parakeet-tdt-0.6b-v3");
        let mut actual_ids = response
            .models
            .iter()
            .map(|model| model.id.as_str())
            .collect::<Vec<_>>();
        actual_ids.sort_unstable();
        let mut expected_ids = expected_ids.to_vec();
        expected_ids.sort_unstable();
        assert_eq!(actual_ids, expected_ids);

        let public_json = serde_json::to_string(&response).expect("public catalog JSON");
        for private_field in ["url", "sha256", "checksum", "artifact", "install_dir"] {
            assert!(!public_json.contains(private_field));
        }
    }
    #[test]
    fn wrong_scope_and_duplicate_completion_do_not_consume_the_current_read() {
        let (core, requests) = fixture();
        let key = ProviderCollectionKey::models("workspace", "openai", ProviderModelKind::Chat);
        let read = core.read_provider_collection(key.clone(), false).unwrap();
        let request = requests.try_recv().unwrap();
        let loading = core.provider_collection_snapshot(&key).unwrap();
        core.complete_provider_collection(request.clone(), Ok(models("anthropic", &["other"])));
        assert!(Arc::ptr_eq(
            &loading,
            &core.provider_collection_snapshot(&key).unwrap()
        ));
        assert!(core.begin_provider_collection_rpc(&request).is_some());
        core.complete_provider_collection(request.clone(), Ok(models("openai", &["model"])));
        let ready = read.wait().unwrap();
        core.complete_provider_collection(request, Ok(models("openai", &["other"])));
        assert!(Arc::ptr_eq(
            &ready,
            &core.provider_collection_snapshot(&key).unwrap()
        ));
    }
    #[test]
    fn coalesced_reads_keep_rows_across_equal_replace_and_reordering() {
        let (core, requests) = fixture();
        let key = ProviderCollectionKey::catalog("workspace");
        let first = core.read_provider_collection(key.clone(), false).unwrap();
        let second = core.read_provider_collection(key.clone(), false).unwrap();
        let request = requests.try_recv().unwrap();
        assert!(requests.try_recv().is_err());
        core.complete_provider_collection(request.clone(), Ok(catalog(&["openai", "anthropic"])));
        let ready = first.wait().unwrap();
        assert!(Arc::ptr_eq(&ready, &second.wait().unwrap()));
        core.complete_provider_collection(request, Ok(catalog(&["anthropic"])));
        assert!(Arc::ptr_eq(
            &ready,
            &core.provider_collection_snapshot(&key).unwrap()
        ));
        let retry = core.read_provider_collection(key.clone(), true).unwrap();
        let request = requests.try_recv().unwrap();
        core.complete_provider_collection(request, Ok(catalog(&["anthropic", "openai"])));
        let reordered = retry.wait().unwrap();
        assert!(Arc::ptr_eq(
            &ready.providers()[0],
            &reordered.providers()[1]
        ));
        assert!(Arc::ptr_eq(
            &ready.providers()[1],
            &reordered.providers()[0]
        ));
        let cached = core
            .read_provider_collection(key, false)
            .unwrap()
            .wait()
            .unwrap();
        assert!(Arc::ptr_eq(&cached, &reordered));
        assert!(requests.try_recv().is_err());
    }
    #[test]
    fn last_read_drop_cancels_and_late_completion_cannot_revive_it() {
        let (core, requests) = fixture();
        let key = ProviderCollectionKey::catalog("workspace");
        let first = core.read_provider_collection(key.clone(), false).unwrap();
        let second = core.read_provider_collection(key.clone(), false).unwrap();
        let stale = requests.try_recv().unwrap();
        let budget = core.begin_provider_collection_rpc(&stale).unwrap();
        drop(first);
        assert!(!budget.is_cancelled());
        assert_eq!(
            core.provider_collection_snapshot(&key).unwrap().request(),
            ProviderLoadState::Loading
        );
        drop(second);
        assert!(budget.is_cancelled());
        let cancelled = core.provider_collection_snapshot(&key).unwrap();
        assert_eq!(cancelled.request(), ProviderLoadState::Cancelled);
        core.complete_provider_collection(stale.clone(), Ok(catalog(&["openai"])));
        assert!(Arc::ptr_eq(
            &cancelled,
            &core.provider_collection_snapshot(&key).unwrap()
        ));
        let read = core.read_provider_collection(key.clone(), false).unwrap();
        let current = requests.try_recv().unwrap();
        assert!(current.generation > stale.generation);
        core.complete_provider_collection(current, Ok(catalog(&["anthropic"])));
        assert_eq!(read.wait().unwrap().providers()[0].id(), "anthropic");
    }
    #[test]
    fn failed_read_is_explicit_and_only_retry_starts_another_request() {
        let (core, requests) = fixture();
        let key = ProviderCollectionKey::catalog("workspace");
        let read = core.read_provider_collection(key.clone(), false).unwrap();
        core.complete_provider_collection(
            requests.try_recv().unwrap(),
            Err(anyhow::anyhow!("synthetic transport failure")),
        );
        let failed = read.wait().unwrap();
        assert_eq!(failed.request(), ProviderLoadState::Failed);
        assert!(failed.catalog_response().is_err());
        assert!(Arc::ptr_eq(
            &failed,
            &core
                .read_provider_collection(key.clone(), false)
                .unwrap()
                .wait()
                .unwrap()
        ));
        assert!(requests.try_recv().is_err());
        let retry = core.read_provider_collection(key, true).unwrap();
        core.complete_provider_collection(requests.try_recv().unwrap(), Ok(catalog(&[])));
        assert!(
            retry
                .wait()
                .unwrap()
                .catalog_response()
                .unwrap()
                .providers
                .is_empty()
        );
    }
    #[test]
    fn native_model_failure_keeps_safe_rpc_cause_and_retry_clears_it() {
        for provider in ["deepseek", "openrouter", "openai", "anthropic"] {
            let (core, requests) = fixture();
            let key = ProviderCollectionKey::models("workspace", provider, ProviderModelKind::Chat);
            let read = core.read_provider_collection(key.clone(), false).unwrap();
            let error = crate::rpc::JsonRpcResponseError::server(
                Some(-32000),
                "provider HTTP 401: invalid API key; api_key=fixture-secret",
                None,
            );
            core.complete_provider_collection(requests.try_recv().unwrap(), Err(error.into()));
            let failed = read.wait().unwrap();
            let cause = failed.models_response().unwrap_err().to_string();
            assert!(cause.contains("HTTP 401"));
            assert!(!cause.contains("fixture-secret"));
            assert_ne!(cause, "provider_models_unavailable");
            assert_eq!(failed.failure.as_deref(), Some(cause.as_str()));
            let retry = core.read_provider_collection(key.clone(), true).unwrap();
            assert!(
                core.provider_collection_snapshot(&key)
                    .unwrap()
                    .failure
                    .is_none()
            );
            core.complete_provider_collection(
                requests.try_recv().unwrap(),
                Ok(models(provider, &["native-model"])),
            );
            let ready = retry.wait().unwrap();
            assert!(ready.failure.is_none());
            assert_eq!(
                ready.models_response().unwrap().models[0].id,
                "native-model"
            );
        }
    }
    #[test]
    fn model_purpose_and_workspace_partitions_preserve_sibling_identity() {
        let (core, requests) = fixture();
        let a = ProviderCollectionKey::models("one", "openai", ProviderModelKind::Chat);
        let b = ProviderCollectionKey::models("one", "openai", ProviderModelKind::Embeddings);
        let c = ProviderCollectionKey::models("two", "openai", ProviderModelKind::Chat);
        let d = ProviderCollectionKey::models("one", "openai", ProviderModelKind::Transcription);
        let e = ProviderCollectionKey::models("one", "anthropic", ProviderModelKind::Chat);
        let reads = [a.clone(), b.clone(), c.clone(), d.clone(), e.clone()]
            .map(|key| core.read_provider_collection(key, false).unwrap());
        for _ in 0..5 {
            let request = requests.try_recv().unwrap();
            let ProviderCollection::Models { provider, .. } = &request.key.collection else {
                panic!("expected model request");
            };
            let response = models(provider, &["model"]);
            core.complete_provider_collection(request, Ok(response));
        }
        let [ar, br, cr, dr, er] = reads.map(|r| r.wait().unwrap());
        let refresh = core.read_provider_collection(a, true).unwrap();
        core.complete_provider_collection(
            requests.try_recv().unwrap(),
            Ok(models("openai", &["model", "new"])),
        );
        assert!(Arc::ptr_eq(
            &ar.models()[0],
            &refresh.wait().unwrap().models()[0]
        ));
        assert!(Arc::ptr_eq(
            &br,
            &core.provider_collection_snapshot(&b).unwrap()
        ));
        assert!(Arc::ptr_eq(
            &cr,
            &core.provider_collection_snapshot(&c).unwrap()
        ));
        assert!(Arc::ptr_eq(
            &dr,
            &core.provider_collection_snapshot(&d).unwrap()
        ));
        assert!(Arc::ptr_eq(
            &er,
            &core.provider_collection_snapshot(&e).unwrap()
        ));
    }
    #[test]
    fn connection_change_fences_all_purposes_and_empty_selection_stays_cached() {
        let (core, requests) = fixture();
        let authorization = core.authorization_snapshot(None, None).unwrap();
        let chat = ProviderCollectionKey::models("workspace", "openai", ProviderModelKind::Chat);
        let embeddings =
            ProviderCollectionKey::models("workspace", "openai", ProviderModelKind::Embeddings);
        let reads = [chat.clone(), embeddings.clone()]
            .map(|key| core.read_provider_collection(key, false).unwrap());
        let stale = [requests.try_recv().unwrap(), requests.try_recv().unwrap()];
        core.begin_authorization_epoch(Some(("replacement".into(), 2)));
        for read in reads {
            assert_eq!(read.wait().unwrap().request(), ProviderLoadState::Cancelled);
        }
        for request in stale {
            core.complete_provider_collection(request, Ok(models("openai", &["old-connection"])));
        }
        core.accept_authorization_projection_for_connection("replacement", 2, authorization);
        let read = core.read_provider_collection(chat.clone(), false).unwrap();
        core.complete_provider_collection(requests.try_recv().unwrap(), Ok(models("openai", &[])));
        assert!(read.wait().unwrap().models().is_empty());
        assert!(
            core.read_provider_collection(chat, false)
                .unwrap()
                .wait()
                .unwrap()
                .models()
                .is_empty()
        );
        assert!(requests.try_recv().is_err());
        assert!(
            core.provider_collection_snapshot(&embeddings)
                .is_none_or(|p| p.models().is_empty())
        );
    }
    #[test]
    fn access_fence_wakes_waiters_and_rejects_late_success() {
        let (core, requests) = fixture();
        let key = ProviderCollectionKey::catalog("workspace");
        let read = core.read_provider_collection(key.clone(), false).unwrap();
        let request = requests.try_recv().unwrap();
        core.invalidate_authorization_revision(2);
        assert_eq!(read.wait().unwrap().request(), ProviderLoadState::Cancelled);
        core.complete_provider_collection(request, Ok(catalog(&["openai"])));
        assert!(core.provider_collection_snapshot(&key).is_none());
        assert_eq!(
            core.read_provider_collection(key, false)
                .unwrap()
                .wait()
                .unwrap()
                .request(),
            ProviderLoadState::Forbidden
        );
    }
    #[test]
    fn read_queue_and_waiter_capacity_are_bounded() {
        let (core, requests) = fixture();
        let key = ProviderCollectionKey::catalog("workspace");
        let reads: Vec<_> = (0..64)
            .map(|_| core.read_provider_collection(key.clone(), false).unwrap())
            .collect();
        assert!(core.read_provider_collection(key.clone(), false).is_err());
        assert!(requests.try_recv().is_ok());
        assert!(requests.try_recv().is_err());
        drop(reads);
        assert_eq!(
            core.provider_collection_snapshot(&key).unwrap().request(),
            ProviderLoadState::Cancelled
        );
    }
    #[test]
    fn catalog_projection_does_not_publish_proxy_credentials_or_notify_other_feature_scopes() {
        let (core, requests) = fixture();
        let scopes = [
            ClientScope::AdministrationOperation,
            ClientScope::Navigation,
            ClientScope::Composer {
                thread_id: "thread".into(),
            },
            ClientScope::Settings,
        ];
        let subscriptions: Vec<_> = scopes
            .into_iter()
            .map(|scope| core.subscribe(scope, std::num::NonZeroUsize::new(8).unwrap()))
            .collect();
        let key = ProviderCollectionKey::catalog("workspace");
        let read = core.read_provider_collection(key, false).unwrap();
        let mut provider: ProviderSummary = serde_json::from_value(
            serde_json::json!({"name":"openai", "capabilities":{}, "api_key_configured":true}),
        )
        .unwrap();
        provider.proxy_url = Some("http://synthetic-user:synthetic-password@localhost:8080".into());
        provider.base_url = Some("https://synthetic-user:synthetic-password@api.example.test/private-path?token=synthetic-token#fragment".into());
        core.complete_provider_collection(
            requests.try_recv().unwrap(),
            Ok(Response::Catalog(ProviderListResponse {
                providers: vec![provider],
                definitions: vec![],
            })),
        );
        let json = serde_json::to_string(&read.wait().unwrap()).unwrap();
        assert!(!json.contains("synthetic-user"));
        assert!(!json.contains("synthetic-password"));
        assert!(!json.contains("private-path"));
        assert!(!json.contains("synthetic-token"));
        for subscription in subscriptions {
            assert!(subscription.try_next().is_none());
        }
    }
}

#[cfg(test)]
impl ProviderCollectionPublication {
    pub(crate) fn failed_for_test(key: ProviderCollectionKey, failure: &str) -> Arc<Self> {
        let mut publication = Self::for_test(key, vec![], vec![]);
        let value = Arc::make_mut(&mut publication);
        value.request = ProviderLoadState::Failed;
        value.failure = Some(pioneer_protocol::sanitize_runtime_diagnostic_line(failure));
        publication
    }
    pub(crate) fn for_test(
        key: ProviderCollectionKey,
        providers: Vec<ProviderSummary>,
        models: Vec<ProviderModelInfo>,
    ) -> Arc<Self> {
        Arc::new(Self {
            key,
            revision: 1,
            request: ProviderLoadState::Ready,
            failure: None,
            providers: providers
                .into_iter()
                .map(|provider| {
                    Arc::new(ProviderCatalogRow {
                        id: provider.name.clone(),
                        revision: 1,
                        provider,
                    })
                })
                .collect(),
            definitions: vec![],
            models: models
                .into_iter()
                .map(|model| {
                    Arc::new(ProviderModelRow {
                        id: model.id.clone(),
                        revision: 1,
                        model,
                    })
                })
                .collect(),
            runtime_models: None,
        })
    }
}
