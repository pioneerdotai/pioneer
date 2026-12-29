//! A socket keeps workspace selection in arrival order. Only the rest of a
//! validated catalog read may overlap the next subscription or timeline read.
use super::MessageProcessor;
use crate::auth::GatewayAuthService;
use crate::authorization::AuthorizationExternalError;
use crate::request_context::{CanonicalMethod, ConnectionContext, RequestContext};
use crate::session::ConnectionId;
use pioneer_protocol::{JsonRpcRequest, RequestId, constants::methods};
use std::cell::{Cell, OnceCell};
use std::sync::{Arc, Mutex};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};

const ACTIVE: usize = 2;
pub(crate) use pioneer_protocol::constants::MAX_OUTSTANDING_CATALOG_READS as MAX_OUTSTANDING;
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
        && pioneer_protocol::constants::is_catalog_read(&request.method)
}

pub(crate) struct Lane {
    slots: Arc<Semaphore>,
    flights: Mutex<Vec<Flight>>,
}

impl Default for Lane {
    fn default() -> Self {
        Self {
            slots: Arc::new(Semaphore::new(ACTIVE)),
            flights: Mutex::default(),
        }
    }
}

// Parse the body only once when a reply has more than one recipient.
type SharedBody = Arc<serde_json::Map<String, serde_json::Value>>;

#[derive(serde::Serialize)]
struct SharedReply<'a> {
    id: &'a RequestId,
    #[serde(flatten)]
    body: &'a serde_json::Map<String, serde_json::Value>,
}

// Every caller owns an admitted socket task, including followers. Join before
// acquiring a permit so an entire burst uses one slot and one provider call.
struct Flight {
    owner: Arc<Access>,
    owner_live: bool,
    followers: Vec<(RequestId, oneshot::Sender<Option<SharedBody>>)>,
    stop: oneshot::Sender<()>,
}

impl Lane {
    fn join(
        &self,
        access: &Arc<Access>,
        stop: oneshot::Sender<()>,
    ) -> Option<oneshot::Receiver<Option<SharedBody>>> {
        let mut flights = self.flights.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(flight) = flights.iter_mut().find(|f| f.owner.matches(access)) {
            let (tx, rx) = oneshot::channel();
            flight.followers.push((access.request.id.clone(), tx));
            return Some(rx);
        }
        flights.push(Flight {
            owner: access.clone(),
            owner_live: true,
            followers: Vec::new(),
            stop,
        });
        None
    }

    fn take(&self, owner: &Access) -> Option<Flight> {
        let mut flights = self.flights.lock().unwrap_or_else(|e| e.into_inner());
        let index = flights
            .iter()
            .position(|f| std::ptr::eq(f.owner.as_ref(), owner))?;
        Some(flights.swap_remove(index))
    }

    pub(crate) fn cancel(&self, id: &RequestId) -> bool {
        let mut flights = self.flights.lock().unwrap_or_else(|e| e.into_inner());
        for (index, flight) in flights.iter_mut().enumerate() {
            if flight.owner.request.id == *id {
                flight.owner_live = false;
            } else if let Some(i) = flight.followers.iter().position(|(other, _)| other == id) {
                let (_, reply) = flight.followers.swap_remove(i);
                let _ = reply.send(None);
            } else {
                continue;
            }
            if !flight.owner_live && flight.followers.is_empty() {
                let _ = flights.swap_remove(index).stop.send(());
            }
            return true;
        }
        false
    }
}

pub(crate) fn cancellation(text: &str) -> Option<RequestId> {
    if text.len() > 512 || !text.contains(pioneer_protocol::constants::CATALOG_CANCEL) {
        return None;
    }
    let notification: serde_json::Value = serde_json::from_str(text).ok()?;
    if notification["jsonrpc"] != pioneer_protocol::JSONRPC_VERSION
        || notification["method"] != pioneer_protocol::constants::CATALOG_CANCEL
        || notification.get("id").is_some()
    {
        return None;
    }
    RequestId::new(notification["params"]["id"].as_str()?).ok()
}

pub(super) struct Access {
    auth: Arc<GatewayAuthService>,
    connection: ConnectionContext,
    request: JsonRpcRequest,
    revision: u64,
}

struct Ticket {
    lane: Arc<Lane>,
    stop: Cell<Option<oneshot::Sender<()>>>,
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
    let (stop, cancelled) = oneshot::channel();
    let ticket = Ticket {
        stop: Cell::new(Some(stop)),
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
            tokio::select! {
                biased;
                Ok(()) = cancelled => {},
                () = processor.process_request(&connection, &payload) => {},
            }
            // Early exits (including denial after waiting) must wake every follower.
            CURRENT.with(|ticket| {
                if let Some(access) = ticket.access.get() {
                    let _ = ticket.lane.take(access);
                }
            });
        })
        .await;
}

// Keep the normalized request that actually passed admission, after the
// dispatcher has removed the wire-only tracing fields.
pub(super) fn admitted(
    processor: &MessageProcessor,
    context: &RequestContext,
    request: &JsonRpcRequest,
) {
    let _ = CURRENT.try_with(|ticket| {
        ticket.access.get_or_init(|| {
            Arc::new(Access {
                auth: ticket.auth.clone(),
                connection: context.connection().clone(),
                request: request.clone(),
                revision: processor.authorization_invalidation_hub.observed_revision(),
            })
        });
    });
}

impl Access {
    fn matches(&self, other: &Self) -> bool {
        self.revision == other.revision
            && self.connection.principal() == other.connection.principal()
            && self.request.method == other.request.method
            && self.request.params == other.request.params
    }

    pub(super) fn for_reply(id: ConnectionId) -> Option<Arc<Self>> {
        CURRENT
            .try_with(|ticket| {
                ticket.permit.get()?;
                let access = ticket.access.get()?;
                (access.connection.connection_id() == id).then(|| access.clone())
            })
            .ok()
            .flatten()
    }

    pub(super) async fn deliver(
        &self,
        processor: &MessageProcessor,
        payload: String,
    ) -> anyhow::Result<()> {
        let Some(flight) = CURRENT.with(|ticket| ticket.lane.take(self)) else {
            return Ok(());
        };
        if !flight.followers.is_empty() {
            let mut body: serde_json::Map<String, serde_json::Value> =
                serde_json::from_str(&payload)?;
            body.remove("id");
            let shared = Arc::new(body);
            for (_, reply) in flight.followers {
                let _ = reply.send(Some(shared.clone()));
            }
        }
        if !flight.owner_live {
            return Ok(());
        }
        self.send(processor, payload).await
    }

    async fn send(&self, processor: &MessageProcessor, payload: String) -> anyhow::Result<()> {
        processor
            .session_manager
            .send_catalog_response(
                self.connection.connection_id(),
                self.connection.principal(),
                payload,
                || self.check(processor),
            )
            .await
    }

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
        anyhow::ensure!(
            self.revision == processor.authorization_invalidation_hub.observed_revision(),
            "catalog authorization changed"
        );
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
    let Some((slots, access, follower)) = CURRENT
        .try_with(|ticket| {
            let access = ticket.access.get()?.clone();
            let signal = ticket.selected.take()?;
            let follower = ticket
                .lane
                .join(&access, ticket.stop.take().expect("one catalog admission"));
            let _ = signal.send(());
            Some((ticket.lane.slots.clone(), access, follower))
        })
        .ok()
        .flatten()
    else {
        return true;
    };
    if let Some(reply) = follower {
        let id = &access.request.id;
        let payload = match reply.await {
            Ok(None) => return false,
            Ok(Some(body)) => serde_json::to_string(&SharedReply { id, body: &body }),
            Err(_) => {
                serde_json::to_string(&AuthorizationExternalError::Unavailable.response(id.clone()))
            }
        };
        match payload {
            Ok(payload) => {
                if let Err(error) = Box::pin(access.send(processor, payload)).await {
                    tracing::debug!(%error, "catalog follower retired");
                }
            }
            Err(error) => tracing::warn!(%error, "catalog response serialization failed"),
        }
        return false;
    }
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
