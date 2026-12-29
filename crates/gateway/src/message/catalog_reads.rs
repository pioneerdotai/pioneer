//! A socket keeps workspace selection in arrival order. Only the rest of a
//! validated catalog read may overlap the next subscription or timeline read.
use super::MessageProcessor;
use crate::auth::GatewayAuthService;
use crate::authorization::AuthorizationExternalError;
use crate::request_context::{CanonicalMethod, ConnectionContext, RequestContext};
use crate::session::ConnectionId;
use pioneer_protocol::{JsonRpcRequest, ModelPurpose, ProviderModelInfo, constants::methods};
use pioneer_provider::Provider;
use std::cell::{Cell, OnceCell};
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};

const ACTIVE: usize = 2;
pub(crate) const MAX_OUTSTANDING: usize = 16;
pub(crate) const MAX_FRAME: usize = 64 * 1024;

pub(crate) fn eligible(request: &JsonRpcRequest) -> bool {
    let explicit = |field: &str| {
        request
            .params
            .as_ref()
            .and_then(|p| p.get(field))
            .and_then(|v| v.as_str())
            .is_some_and(|id| !id.trim().is_empty())
    };
    request.jsonrpc == pioneer_protocol::JSONRPC_VERSION
        && explicit("workspace_id")
        && (request.method != methods::CLI_RUNTIME_THREAD_BINDING_GET || explicit("thread_id"))
        && matches!(
            request.method.as_str(),
            methods::PROVIDER_LIST
                | methods::PROVIDER_MODELS_LIST
                | methods::PROVIDER_DECISION_MODELS_LIST
                | methods::PROVIDER_EMBEDDING_MODELS_LIST
                | methods::PROVIDER_TRANSCRIPTION_MODELS_LIST
                | methods::CLI_RUNTIME_LIST
                | methods::CLI_RUNTIME_GET
                | methods::CLI_RUNTIME_STATUS
                // Refresh is a snapshot alias. It does not schedule a probe.
                | methods::CLI_RUNTIME_REFRESH
                | methods::CLI_RUNTIME_THREAD_BINDING_GET
                | methods::CLI_RUNTIME_LIST_MODELS
                | methods::SKILLS_LIST
        )
}

pub(crate) struct Lane {
    slots: Arc<Semaphore>,
    flights: Mutex<Vec<Weak<ModelRead>>>,
}

impl Default for Lane {
    fn default() -> Self {
        Self {
            slots: Arc::new(Semaphore::new(ACTIVE)),
            flights: Mutex::default(),
        }
    }
}

struct ModelRead {
    workspace: String,
    provider: Arc<dyn Provider>,
    purpose: ModelPurpose,
    models: tokio::sync::OnceCell<Vec<ProviderModelInfo>>,
}

impl Lane {
    // Share only the raw selection result. Every RPC still runs its own
    // authorization, model disclosure policy, serialization and delivery.
    fn model_read(
        &self,
        workspace: &str,
        provider: &Arc<dyn Provider>,
        purpose: ModelPurpose,
    ) -> Arc<ModelRead> {
        let mut flights = self.flights.lock().unwrap_or_else(|e| e.into_inner());
        flights.retain(|f| f.strong_count() > 0);
        if let Some(read) = flights.iter().filter_map(Weak::upgrade).find(|f| {
            f.workspace == workspace && Arc::ptr_eq(&f.provider, provider) && f.purpose == purpose
        }) {
            return read;
        }
        let read = Arc::new(ModelRead {
            workspace: workspace.to_owned(),
            provider: provider.clone(),
            purpose,
            models: Default::default(),
        });
        flights.push(Arc::downgrade(&read));
        read
    }
}

struct Access {
    auth: Arc<GatewayAuthService>,
    connection: ConnectionContext,
    request: JsonRpcRequest,
}

struct Ticket {
    lane: Arc<Lane>,
    selected: Cell<Option<oneshot::Sender<()>>>,
    permit: OnceCell<OwnedSemaphorePermit>,
    auth: Arc<GatewayAuthService>,
    access: OnceCell<Arc<Access>>,
}

tokio::task_local! { static CURRENT: Ticket; }

pub(crate) async fn run(
    lane: Arc<Lane>,
    auth: Arc<GatewayAuthService>,
    processor: Arc<MessageProcessor>,
    connection: ConnectionContext,
    payload: String,
    selected: oneshot::Sender<()>,
) {
    let ticket = Ticket {
        lane,
        selected: Cell::new(Some(selected)),
        permit: OnceCell::new(),
        auth,
        access: OnceCell::new(),
    };
    // If dispatch rejects this request before selecting a workspace, dropping
    // the sender releases ingress only after dispatch has finished.
    CURRENT
        .scope(ticket, async {
            processor.process_request(&connection, &payload).await
        })
        .await;
}

// Keep the normalized request that actually passed admission, after the
// dispatcher has removed the wire-only tracing fields.
pub(super) fn admitted(context: &RequestContext, request: &JsonRpcRequest) {
    let _ = CURRENT.try_with(|ticket| {
        ticket.access.get_or_init(|| {
            Arc::new(Access {
                auth: ticket.auth.clone(),
                connection: context.connection().clone(),
                request: request.clone(),
            })
        });
    });
}

impl Access {
    async fn check(&self, processor: &MessageProcessor) -> anyhow::Result<()> {
        let result = Box::pin(self.authorize(processor)).await;
        if result.is_err() {
            // Never return a stale payload or leave a live caller waiting for
            // its ID when the workspace grant changed during discovery.
            let denied = AuthorizationExternalError::Unavailable.response(self.request.id.clone());
            processor
                .session_manager
                .send_text(
                    self.connection.connection_id(),
                    serde_json::to_string(&denied)?,
                )
                .await?;
        }
        result
    }

    async fn authorize(&self, processor: &MessageProcessor) -> anyhow::Result<()> {
        let current = processor
            .session_manager
            .connection_context(self.connection.connection_id())
            .await?;
        let expected = self.connection.principal();
        let principal = current.principal();
        anyhow::ensure!(
            expected.same_subject(principal)
                && expected.kind == principal.kind
                && expected.role_key == principal.role_key,
            "catalog owner changed"
        );
        self.auth
            .validate_session_lease(principal)
            .await
            .map_err(|_| anyhow::anyhow!("catalog lease expired"))?;
        let context = RequestContext::new(
            &current,
            Some(self.request.id.clone()),
            CanonicalMethod::rpc(&self.request.method),
        );
        processor
            .authorize_normal_request(&context, &self.request)
            .await
            .map_err(|_| anyhow::anyhow!("catalog access changed"))?;
        Ok(())
    }
}

/// Called immediately after the handler's last connection selection effect.
/// No ticket is present for calls outside the normal WebSocket pump.
pub(super) async fn selected(processor: &MessageProcessor) -> bool {
    let Some((slots, access)) = CURRENT
        .try_with(|ticket| {
            let access = ticket.access.get()?.clone();
            let signal = ticket.selected.take()?;
            let _ = signal.send(());
            Some((ticket.lane.slots.clone(), access))
        })
        .ok()
        .flatten()
    else {
        return true;
    };
    let permit = match slots.clone().try_acquire_owned() {
        Ok(permit) => permit,
        Err(_) => {
            let wait = pioneer_observability::opening::segment(
                pioneer_observability::opening::Timing::CatalogQueue,
            );
            let permit = slots
                .acquire_owned()
                .await
                .expect("connection-owned semaphore");
            drop(wait);
            if access.check(processor).await.is_err() {
                return false;
            }
            permit
        }
    };
    CURRENT.with(|ticket| {
        let _ = ticket.permit.set(permit);
    });
    true
}

pub(super) async fn models(
    workspace: &str,
    provider: &Arc<dyn Provider>,
    purpose: ModelPurpose,
) -> anyhow::Result<Vec<ProviderModelInfo>> {
    let Ok(read) = CURRENT.try_with(|ticket| ticket.lane.model_read(workspace, provider, purpose))
    else {
        return provider.list_models_for_selection(purpose).await;
    };
    read.models
        .get_or_try_init(|| provider.list_models_for_selection(purpose))
        .await?;
    match Arc::try_unwrap(read) {
        Ok(read) => Ok(read.models.into_inner().expect("initialized model read")),
        Err(read) => Ok(read.models.get().expect("initialized model read").clone()),
    }
}

pub(super) fn in_progress() -> bool {
    CURRENT
        .try_with(|ticket| ticket.permit.get().is_some())
        .unwrap_or(false)
}

pub(super) async fn deliver(
    processor: &MessageProcessor,
    id: ConnectionId,
    payload: String,
) -> anyhow::Result<()> {
    let Some(access) = CURRENT
        .try_with(|ticket| {
            ticket.permit.get()?;
            let access = ticket.access.get()?;
            (access.connection.connection_id() == id).then(|| access.clone())
        })
        .ok()
        .flatten()
    else {
        return processor.session_manager.send_text(id, payload).await;
    };
    let sessions = &processor.session_manager;
    sessions
        .send_catalog_response(id, access.connection.principal(), payload, || {
            access.check(processor)
        })
        .await
}
