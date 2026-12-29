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
    pending: Mutex<Vec<Pending>>,
}

impl Default for Lane {
    fn default() -> Self {
        Self {
            slots: Arc::new(Semaphore::new(ACTIVE)),
            pending: Mutex::default(),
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
struct Pending {
    access: Arc<Access>,
    stop: oneshot::Sender<()>,
    phase: Phase,
}

enum Phase {
    Lookup {
        owner_live: bool,
    },
    Follower {
        owner: Arc<Access>,
        reply: oneshot::Sender<SharedBody>,
    },
    Delivering,
}

impl Pending {
    fn follows(&self, access: &Access) -> bool {
        matches!(&self.phase, Phase::Follower { owner, .. } if std::ptr::eq(owner.as_ref(), access))
    }
}

impl Lane {
    fn join(
        &self,
        access: &Arc<Access>,
        stop: oneshot::Sender<()>,
    ) -> Option<oneshot::Receiver<SharedBody>> {
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        let (phase, receiver) = match pending
            .iter()
            .find(|p| matches!(p.phase, Phase::Lookup { .. }) && p.access.matches(access))
        {
            Some(entry) => {
                let (reply, rx) = oneshot::channel();
                (
                    Phase::Follower {
                        owner: entry.access.clone(),
                        reply,
                    },
                    Some(rx),
                )
            }
            None => (Phase::Lookup { owner_live: true }, None),
        };
        pending.push(Pending {
            access: access.clone(),
            stop,
            phase,
        });
        receiver
    }

    // Stop accepting followers when discovery ends. Each live ID stays
    // cancellable until its own reply enters the socket queue.
    fn begin_delivery(&self, owner: &Access) -> Option<(bool, Vec<oneshot::Sender<SharedBody>>)> {
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        let index = pending
            .iter()
            .position(|p| std::ptr::eq(p.access.as_ref(), owner))?;
        let Phase::Lookup { owner_live } = pending[index].phase else {
            return None;
        };
        if owner_live {
            pending[index].phase = Phase::Delivering;
        } else {
            pending.swap_remove(index);
        }
        let mut replies = Vec::new();
        for entry in pending.iter_mut().filter(|p| p.follows(owner)) {
            if let Phase::Follower { reply, .. } =
                std::mem::replace(&mut entry.phase, Phase::Delivering)
            {
                replies.push(reply);
            }
        }
        Some((owner_live, replies))
    }

    fn finish(&self, access: &Access) {
        // A handler that exited without replying must still wake its followers.
        drop(self.begin_delivery(access));
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        pending.retain(|p| !std::ptr::eq(p.access.as_ref(), access));
    }

    #[cfg(test)]
    pub(crate) fn delivering_count(&self) -> usize {
        self.pending
            .lock()
            .unwrap()
            .iter()
            .filter(|p| matches!(p.phase, Phase::Delivering))
            .count()
    }

    pub(crate) fn cancel(&self, id: &RequestId) -> bool {
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        let Some(index) = pending.iter().position(|p| {
            p.access.request.id == *id && !matches!(p.phase, Phase::Lookup { owner_live: false })
        }) else {
            return false;
        };
        if matches!(pending[index].phase, Phase::Lookup { .. })
            && pending.iter().any(|p| p.follows(&pending[index].access))
        {
            pending[index].phase = Phase::Lookup { owner_live: false };
            return true;
        }
        let entry = pending.swap_remove(index);
        let _ = entry.stop.send(());
        if let Phase::Follower { owner, .. } = entry.phase
            && !pending.iter().any(|p| p.follows(&owner))
            && let Some(index) = pending.iter().position(|p| {
                Arc::ptr_eq(&p.access, &owner)
                    && matches!(p.phase, Phase::Lookup { owner_live: false })
            })
        {
            let _ = pending.swap_remove(index).stop.send(());
        }
        true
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
                    ticket.lane.finish(access);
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
        let Some((owner_live, replies)) = CURRENT.with(|ticket| ticket.lane.begin_delivery(self))
        else {
            return Ok(());
        };
        if !replies.is_empty() {
            let mut body: serde_json::Map<String, serde_json::Value> =
                serde_json::from_str(&payload)?;
            body.remove("id");
            let shared = Arc::new(body);
            for reply in replies {
                let _ = reply.send(shared.clone());
            }
        }
        if !owner_live {
            return Ok(());
        }
        self.send(processor, payload).await
    }

    async fn send(&self, processor: &MessageProcessor, payload: String) -> anyhow::Result<()> {
        use axum::extract::ws::Message;
        use tokio::sync::mpsc::error::TrySendError;

        let sessions = &processor.session_manager;
        let id = self.connection.connection_id();
        let expected = self.connection.principal();
        let sender = sessions
            .with_live_connection(id, expected, Clone::clone)
            .await
            .ok_or_else(|| anyhow::anyhow!("catalog connection retired"))?;
        let lane = CURRENT.with(|ticket| ticket.lane.clone());
        let mut message = Message::Text(payload.into());
        loop {
            let changed = sender.data_capacity_changed().notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            // A capacity wake grants no authority. Recheck before each enqueue.
            let authorized = Box::pin(self.authorize(processor)).await.is_ok();
            let _admission = pioneer_observability::opening::segment(
                pioneer_observability::opening::Timing::ReplyAdmission,
            );
            let admission = sessions
                .with_live_connection(id, expected, |sender| -> anyhow::Result<Option<Message>> {
                    // Cancellation and enqueue share a single synchronous decision.
                    let mut pending = lane.pending.lock().unwrap_or_else(|e| e.into_inner());
                    let Some(index) = pending.iter().position(|p| {
                        std::ptr::eq(p.access.as_ref(), self)
                            && matches!(p.phase, Phase::Delivering)
                    }) else {
                        return Ok(None);
                    };
                    let reply = if authorized
                        && self.revision
                            == processor.authorization_invalidation_hub.observed_revision()
                    {
                        message
                    } else {
                        Message::Text(self.denied()?.into())
                    };
                    match sender.try_send(reply) {
                        Ok(()) => {
                            pending.swap_remove(index);
                            Ok(None)
                        }
                        Err(TrySendError::Full(returned)) => Ok(Some(returned)),
                        Err(TrySendError::Closed(_)) => anyhow::bail!("catalog delivery closed"),
                    }
                })
                .await
                .ok_or_else(|| anyhow::anyhow!("catalog delivery owner retired"))??;
            let Some(returned) = admission else {
                return Ok(());
            };
            message = returned;
            changed.await;
        }
    }

    fn denied(&self) -> serde_json::Result<String> {
        serde_json::to_string(
            &AuthorizationExternalError::Unavailable.response(self.request.id.clone()),
        )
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
            Ok(body) => serde_json::to_string(&SharedReply { id, body: &body }),
            Err(_) => access.denied(),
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
            if Box::pin(access.authorize(processor)).await.is_err() {
                drop(permit);
                if let Ok(denied) = access.denied() {
                    let _ = Box::pin(access.deliver(processor, denied)).await;
                }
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
