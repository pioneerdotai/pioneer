use crate::session::SessionOutbound;
use pioneer_observability::opening::{IngressTiming, method_label};
static NEXT_OBSERVED_SOCKET: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

use std::collections::VecDeque;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use axum::extract::ws::{CloseFrame, Message, WebSocket};
use axum::serve::ListenerExt as _;
use futures_util::{FutureExt, SinkExt, StreamExt};
use pioneer_config::AppConfig;
use pioneer_protocol::{
    AuthAccessExpiringNotification, AuthSessionTerminationReason, GatewayReadinessStatus,
    JsonRpcNotification, constants::events,
};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};
use tokio::task::{JoinHandle, JoinSet};

use super::http::{GatewayHttpState, gateway_router};
use super::restricted::{RestrictedExchangeOutcome, run as run_restricted_exchange};
use super::ws::admission::AdmittedConnection;
use crate::auth::{AuthenticatedSessionPrincipal, GatewayAuthService};
use crate::message::{MessageProcessor, catalog_reads};
use crate::session::SessionManager;

const ACCESS_CLOSE_GRACE: Duration = crate::session::OUTBOUND_CLOSE_GRACE;

// Existing deferred budgets. Check projected bytes before retaining any frame.
const MAX_DEFERRED_FRAMES: usize = 64;
const MAX_DEFERRED_BYTES: usize = 4 * 1024 * 1024;
// Small connection budgets, not throughput tuning. Waits must never occupy Cancel.
const MAX_CANCEL_HANDLERS: usize = 1;
// Same window as DEFAULT_TASK_RESOURCES.max_concurrent_waits; the service's
// per-actor/workspace policy remains authoritative (and may be more restrictive).
const MAX_TASK_WAITERS: usize = 4;
// Independent resource reads share a small connection budget, separate from
// control/wait capacity. Saturation uses the existing deferred FIFO.
const MAX_READ_HANDLERS: usize = 4;
const MAX_INBOX_HANDLERS: usize = 4;

#[derive(Clone, Copy)]
enum ConnectionRequestClass {
    Cancel,
    VoiceCancel,
    TaskWait,
    Inbox,
    Catalog,
    Read,
    AppPackage(usize),
    UploadChunk(usize),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum IngressMode {
    Serial,
    ReadGroup,
    DrainCatalogs,
}

// Subscription operations still run serially with each other and with writes.
// They can pass a validated, explicitly scoped catalog tail. Unrecognized
// methods and changes to settings, access or workspace remain barriers.
fn catalog_barrier(request: Option<&pioneer_protocol::JsonRpcRequest>) -> bool {
    use pioneer_protocol::constants::methods;
    !request.is_some_and(|r| {
        independent_read_request(r)
            || catalog_reads::eligible(r)
            || matches!(
                r.method.as_str(),
                methods::THREAD_OPEN | methods::THREAD_START | methods::AUTH_ACCESS_RENEW
            )
    })
}

// This is an execution allowlist, not an authorization classification. Each
// handler targets an explicit resource and has no selection/subscription/write
// effects. Everything else (including unknown requests and Binary) is a barrier.
fn independent_read_request(request: &pioneer_protocol::JsonRpcRequest) -> bool {
    use pioneer_protocol::constants::methods;
    matches!(
        request.method.as_str(),
        methods::THREAD_GET
            | methods::THREAD_TREE
            | methods::THREAD_EXECUTION_OBSERVABILITY
            | methods::WORKSPACE_EXECUTION_OBSERVABILITY
            | methods::THREAD_TIMELINE_PAGE
            | methods::TURN_WORK_PAGE
            | methods::TURN_WORK_ITEMS_GET
    )
}

fn connection_request_class(
    request: &pioneer_protocol::JsonRpcRequest,
    bytes: usize,
) -> Option<ConnectionRequestClass> {
    use pioneer_protocol::constants::methods;
    match request.method.as_str() {
        methods::TURN_CANCEL => Some(ConnectionRequestClass::Cancel),
        methods::VOICE_SESSION_CANCEL => Some(ConnectionRequestClass::VoiceCancel),
        methods::TASK_COMPLETION_INBOX_LIST
        | methods::TASK_COMPLETION_INBOX_GET
        | methods::TASK_COMPLETION_INBOX_READ
        | methods::TASK_COMPLETION_INBOX_READ_ALL
        | methods::TASK_COMPLETION_INBOX_VIEWED
        | methods::TASK_USER_NOTIFICATION_LIST
        | methods::TASK_USER_NOTIFICATION_ACKNOWLEDGE => Some(ConnectionRequestClass::Inbox),
        methods::TASK_WAIT => Some(ConnectionRequestClass::TaskWait),
        methods::APPS_CATALOG_INSTALL => Some(ConnectionRequestClass::AppPackage(bytes)),
        methods::SKILLS_UPLOAD_START
            if request
                .params
                .as_ref()
                .and_then(|params| params.get("purpose"))
                .and_then(serde_json::Value::as_str)
                == Some(pioneer_protocol::SkillUploadPurpose::App.as_str()) =>
        {
            Some(ConnectionRequestClass::AppPackage(bytes))
        }
        _ => None,
    }
}

/// Own connection-scoped handlers for control, explicit-resource reads and
/// App package transfers. Catalog installs and App upload starts target an
/// explicit workspace and can wait for disk without occupying ordinary ingress.
/// JoinSet aborts on Drop (including an unpolled/unwound pump); normal terminal
/// paths additionally drain joins before connection-owned resources are freed.
#[derive(Default)]
pub(crate) struct ConnectionHandlers {
    // Metadata is added and removed at the exact same FIFO operations as frames.
    ingress_times: VecDeque<IngressTiming>,
    socket_number: u64,
    ordinal: u64,
    head_method: &'static str,
    head_ordinal: u64,
    cancels: JoinSet<()>,
    voice_cancels: JoinSet<()>,
    waits: JoinSet<()>,
    inbox: JoinSet<()>,
    catalogs: JoinSet<()>,
    catalog_reads: Arc<catalog_reads::Lane>,
    reads: JoinSet<()>,
    package_jobs: JoinSet<()>,
    app_package_bytes: Option<Arc<tokio::sync::Semaphore>>,
    upload_chunk_bytes: Option<Arc<tokio::sync::Semaphore>>,
    closed: bool,
    audio: Option<super::voice_ingress::VoiceIngressOwner>,
}

impl ConnectionHandlers {
    fn arrival(&mut self, waiting: bool) -> IngressTiming {
        self.ordinal += 1;
        IngressTiming::received(
            self.socket_number,
            self.ordinal,
            self.ingress_times.len() + usize::from(waiting),
            if waiting { self.head_method } else { "idle" },
            if waiting { self.head_ordinal } else { 0 },
        )
    }
    fn dispatch_context(
        &mut self,
        connection: &crate::request_context::ConnectionContext,
        mut time: IngressTiming,
    ) -> crate::request_context::ConnectionContext {
        let mut context = connection.clone();
        time.admitted();
        context.ingress = Some(Box::new(time));
        context
    }

    pub(crate) fn enable_audio(
        &mut self,
        processor: Arc<MessageProcessor>,
        sessions: Arc<SessionManager>,
        auth: Arc<GatewayAuthService>,
        connection_id: crate::session::ConnectionId,
        outbound: SessionOutbound,
    ) {
        self.audio = Some(super::voice_ingress::VoiceIngressOwner::new(
            processor,
            sessions,
            auth,
            connection_id,
            outbound,
        ));
    }
    #[cfg(test)]
    pub(crate) fn pause_audio_once(
        &self,
        entered: tokio::sync::oneshot::Sender<()>,
        release: tokio::sync::oneshot::Receiver<()>,
    ) {
        self.audio.as_ref().unwrap().pause_once(entered, release);
    }
    fn is_empty(&self) -> bool {
        self.cancels.is_empty()
            && self.voice_cancels.is_empty()
            && self.waits.is_empty()
            && self.inbox.is_empty()
            && self.catalogs.is_empty()
            && self.reads.is_empty()
            && self.package_jobs.is_empty()
            && self.audio.is_none()
    }

    fn reap(&mut self) -> Result<()> {
        if let Some(audio) = &mut self.audio {
            audio.reap()?;
        }
        while let Some(result) = self.voice_cancels.try_join_next() {
            result?;
        }
        while let Some(result) = self.cancels.try_join_next() {
            result?;
        }
        while let Some(result) = self.inbox.try_join_next() {
            result?;
        }
        while let Some(result) = self.waits.try_join_next() {
            result?;
        }
        while let Some(result) = self.catalogs.try_join_next() {
            result?;
        }
        while let Some(result) = self.reads.try_join_next() {
            result?;
        }
        while let Some(result) = self.package_jobs.try_join_next() {
            result?;
        }
        Ok(())
    }

    async fn next(&mut self) -> Result<()> {
        tokio::select! {
            result = async { self.audio.as_mut().expect("audio owner").next().await }, if self.audio.is_some() => { result?; }
            result = self.voice_cancels.join_next(), if !self.voice_cancels.is_empty() => { result.expect("active voice cancel")?; }
            result = self.cancels.join_next(), if !self.cancels.is_empty() => { result.expect("active cancel")?; }
            result = self.inbox.join_next(), if !self.inbox.is_empty() => { result.expect("active inbox")?; }
            result = self.waits.join_next(), if !self.waits.is_empty() => { result.expect("active wait")?; }
            result = self.catalogs.join_next(), if !self.catalogs.is_empty() => { result.expect("active catalog")?; }
            result = self.reads.join_next(), if !self.reads.is_empty() => { result.expect("active read")?; }
            result = self.package_jobs.join_next(), if !self.package_jobs.is_empty() => { result.expect("active package job")?; }
        }
        Ok(())
    }

    fn admit<F>(&mut self, class: ConnectionRequestClass, processing: F) -> Result<()>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        anyhow::ensure!(!self.closed, "connection control admission closed");
        self.reap()?;
        let mut frame_space = None;
        let (tasks, capacity) = match class {
            ConnectionRequestClass::Cancel => (&mut self.cancels, Some(MAX_CANCEL_HANDLERS)),
            ConnectionRequestClass::VoiceCancel => (&mut self.voice_cancels, Some(1)),
            // The shared client serializes inbox operations. Bound custom
            // clients separately so a burst cannot consume thread read slots.
            ConnectionRequestClass::Inbox => (&mut self.inbox, Some(MAX_INBOX_HANDLERS)),
            ConnectionRequestClass::TaskWait => (&mut self.waits, Some(MAX_TASK_WAITERS)),
            ConnectionRequestClass::Catalog => {
                (&mut self.catalogs, Some(catalog_reads::MAX_OUTSTANDING))
            }
            ConnectionRequestClass::Read => (&mut self.reads, Some(MAX_READ_HANDLERS)),
            ConnectionRequestClass::AppPackage(bytes) => {
                // Charge the actual retained ingress bytes with the existing
                // message budget. Package writes have their own disk admission.
                anyhow::ensure!(bytes <= MAX_DEFERRED_BYTES, "app package frame too large");
                let budget = self.app_package_bytes.get_or_insert_with(|| {
                    Arc::new(tokio::sync::Semaphore::new(MAX_DEFERRED_BYTES))
                });
                frame_space = Some(budget.clone().try_acquire_many_owned(bytes as u32)?);
                (&mut self.package_jobs, None)
            }
            ConnectionRequestClass::UploadChunk(bytes) => {
                let max = super::http::header_policy::MAX_WEBSOCKET_MESSAGE_BYTES;
                anyhow::ensure!(bytes <= max, "upload chunk frame too large");
                let budget = self
                    .upload_chunk_bytes
                    .get_or_insert_with(|| Arc::new(tokio::sync::Semaphore::new(max)));
                frame_space = Some(budget.clone().try_acquire_many_owned(bytes as u32)?);
                (&mut self.package_jobs, None)
            }
        };
        anyhow::ensure!(
            capacity.is_none_or(|capacity| tasks.len() < capacity),
            "connection control capacity exhausted"
        );
        tasks.spawn(pioneer_observability::work::inherit(
            pioneer_observability::work::Boundary::MessageFreshTask,
            pioneer_observability::work::WorkKind::Message,
            pioneer_observability::work::ExecutorRole::Gateway,
            async move {
                let _frame_space = frame_space;
                processing.await;
            },
        ));
        Ok(())
    }

    pub(crate) async fn shutdown(&mut self) {
        self.closed = true;
        if let Some(mut audio) = self.audio.take() {
            audio.shutdown().await;
        }
        self.voice_cancels.abort_all();
        self.cancels.abort_all();
        self.inbox.abort_all();
        self.waits.abort_all();
        self.catalogs.abort_all();
        self.reads.abort_all();
        self.package_jobs.abort_all();
        while self.voice_cancels.join_next().await.is_some() {}
        while self.cancels.join_next().await.is_some() {}
        while self.inbox.join_next().await.is_some() {}
        while self.waits.join_next().await.is_some() {}
        while self.catalogs.join_next().await.is_some() {}
        while self.reads.join_next().await.is_some() {}
        while self.package_jobs.join_next().await.is_some() {}
    }
}

/// Only the connection pump publishes leases, after durable admission and principal CAS.
/// Publication and the final expiry check share the watch lock. A lease cannot be
/// published at or after the previous deadline, even if the timer task runs late.
#[derive(Clone)]
pub(crate) struct ConnectionAccessLease {
    pub(crate) principal: AuthenticatedSessionPrincipal,
    deadline: tokio::time::Instant,
}

impl ConnectionAccessLease {
    pub(crate) fn new(principal: AuthenticatedSessionPrincipal, lifetime: Duration) -> Self {
        Self {
            principal,
            deadline: tokio::time::Instant::now() + lifetime,
        }
    }

    fn publish(leases: &watch::Sender<Self>, mut next: Self) -> bool {
        leases.send_if_modified(|lease| {
            if tokio::time::Instant::now() >= lease.deadline {
                return false;
            }
            // An idempotent presentation of the same access credential must
            // retain its original deadline, including across wall-clock drift.
            if next.principal.access_expires_at_unix == lease.principal.access_expires_at_unix {
                next.deadline = lease.deadline;
            }
            *lease = next;
            true
        })
    }
}

type WriterCompletion = std::result::Result<Result<()>, tokio::task::JoinError>;

enum MessageProcessingOutcome {
    Completed,
    SessionTerminated(Option<AuthSessionTerminationReason>),
    ServerShutdown,
    AccessExpired,
    AccessLeaseStopped,
    WriterFinished(WriterCompletion),
}

#[derive(Debug)]
pub struct GatewayServerHandle {
    local_addr: SocketAddr,
    shutdown_tx: watch::Sender<bool>,
    join_handle: JoinHandle<Result<()>>,
    readiness: super::http::ReadinessState,
}

impl GatewayServerHandle {
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn set_readiness(&self, status: GatewayReadinessStatus) {
        self.readiness.set_status(status);
    }

    pub(crate) fn readiness_state(&self) -> super::http::ReadinessState {
        self.readiness.clone()
    }

    pub async fn shutdown(self) -> Result<()> {
        let _ = self.shutdown_tx.send(true);
        self.join_handle
            .await
            .context("gateway server join failed")??;
        Ok(())
    }
}

pub async fn spawn_server(
    config: AppConfig,
    auth: crate::auth::AuthAdmissionService,
    auth_service: Arc<GatewayAuthService>,
    message_processor: Arc<MessageProcessor>,
    session_manager: Arc<SessionManager>,
) -> Result<GatewayServerHandle> {
    let addr = config.gateway.listen_addr.clone();
    let listener = TcpListener::bind(&addr)
        .await
        .with_context(|| format!("failed to bind gateway server to {addr}"))?;
    let local_addr = listener
        .local_addr()
        .context("failed to read bound gateway server address")?;

    message_processor.set_gateway_listen_addr(local_addr);
    let state = GatewayHttpState::new(
        config,
        auth,
        auth_service,
        message_processor,
        session_manager,
    )
    .map_err(|error| anyhow::anyhow!("invalid Gateway HTTP configuration: {error:?}"))?;
    let app = gateway_router(state.clone());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let readiness = state.readiness();
    let join_handle = tokio::spawn(async move {
        // Small interactive WS frames must not wait for TCP coalescing, on
        // either the App proxy connection or the backend Host API connection.
        let listener = listener.tap_io(|socket| {
            if let Err(error) = socket.set_nodelay(true) {
                tracing::warn!(%error, "failed to enable Gateway TCP_NODELAY");
            }
        });
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .with_graceful_shutdown(shutdown_signal(shutdown_rx, state))
        .await
        .context("Axum Gateway server failed")
    });

    Ok(GatewayServerHandle {
        local_addr,
        shutdown_tx,
        join_handle,
        readiness,
    })
}

async fn shutdown_signal(mut shutdown_rx: watch::Receiver<bool>, state: GatewayHttpState) {
    loop {
        if *shutdown_rx.borrow() || shutdown_rx.changed().await.is_err() {
            break;
        }
    }
    state.set_readiness(GatewayReadinessStatus::Starting);
    state.view_grants.begin_shutdown();
    state.http_streams.begin_shutdown();
    state.active_connections.cancel_all().await;
}

pub(super) async fn run_admitted_connection(
    ws: WebSocket,
    state: GatewayHttpState,
    admission: AdmittedConnection,
    mut server_cancellation: watch::Receiver<bool>,
) -> Result<()> {
    match admission {
        AdmittedConnection::Normal(principal) => {
            run_normal_connection(
                ws,
                state.config,
                principal,
                state.auth_service,
                state.message_processor,
                state.session_manager,
                server_cancellation,
            )
            .await
        }
        AdmittedConnection::Restricted { admission, permit } => {
            let deadline =
                Duration::from_secs(state.config.gateway.auth.auth_exchange_timeout_seconds);
            let result = tokio::select! {
                result = run_restricted_exchange(ws, admission, deadline, state.auth_service) => {
                    result.map(Some)
                }
                _ = wait_for_cancellation(&mut server_cancellation) => Ok(None),
            };
            match &result {
                Ok(Some(RestrictedExchangeOutcome::Succeeded)) => {
                    permit.record_success();
                    tracing::debug!(event = "websocket_auth", outcome = "restricted_succeeded",);
                }
                Ok(Some(RestrictedExchangeOutcome::RetryableFailure)) => {
                    tracing::debug!(
                        event = "websocket_auth",
                        outcome = "restricted_retryable_failure",
                    );
                }
                Ok(Some(RestrictedExchangeOutcome::Failed)) | Err(_) => {
                    permit.record_failure();
                    tracing::debug!(event = "websocket_auth", outcome = "restricted_failed",);
                }
                Ok(None) => {
                    tracing::debug!(event = "websocket_auth", outcome = "restricted_cancelled",)
                }
            }
            result.map(|_| ())
        }
    }
}

/// Per-connection deterministic fault synchronization; no runtime policy flag.
#[cfg(test)]
pub(crate) struct NormalConnectionTestHooks {
    pub registered: tokio::sync::oneshot::Sender<(crate::session::ConnectionId, SessionOutbound)>,
    pub writer_start: tokio::sync::oneshot::Receiver<()>,
    pub write_block: Option<tokio::sync::oneshot::Receiver<()>>,
    pub write_entered: Option<tokio::sync::oneshot::Sender<()>>,
}

pub(crate) async fn run_normal_connection(
    ws: WebSocket,
    config: AppConfig,
    principal: Arc<AuthenticatedSessionPrincipal>,
    auth_service: Arc<GatewayAuthService>,
    message_processor: Arc<MessageProcessor>,
    session_manager: Arc<SessionManager>,
    server_cancellation: watch::Receiver<bool>,
) -> Result<()> {
    run_normal_connection_inner(
        ws,
        config,
        principal,
        auth_service,
        message_processor,
        session_manager,
        server_cancellation,
        #[cfg(test)]
        None,
    )
    .await
}

pub(crate) async fn run_normal_connection_inner(
    ws: WebSocket,
    config: AppConfig,
    principal: Arc<AuthenticatedSessionPrincipal>,
    auth_service: Arc<GatewayAuthService>,
    message_processor: Arc<MessageProcessor>,
    session_manager: Arc<SessionManager>,
    mut server_cancellation: watch::Receiver<bool>,
    #[cfg(test)] mut test_hooks: Option<NormalConnectionTestHooks>,
) -> Result<()> {
    config.gateway.validate_outbound()?;
    let (mut ws_writer, mut ws_reader) = ws.split();
    let write_timeout = Duration::from_millis(config.gateway.outbound.write_timeout_ms);
    let (outbound_tx, mut outbound_rx) = SessionOutbound::channel(
        config.gateway.outbound_queue_capacity,
        config.gateway.outbound.payload_bytes,
        config.gateway.outbound.reserved_payload_bytes,
    );
    let connection_id = session_manager
        .register_outbound_connection(outbound_tx.clone(), principal)
        .await?;
    let connection_setup = async {
        let connection_context = session_manager.connection_context(connection_id).await?;
        if let Err(error) = auth_service
            .validate_session_lease(connection_context.principal())
            .await
        {
            anyhow::bail!(
                "auth session became invalid during connection registration ({})",
                error.code().as_str()
            );
        }
        let termination_rx = session_manager
            .connection_termination_receiver(connection_id)
            .await?;
        let now_since_epoch = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .context("system clock is before the Unix epoch")?;
        let access_lifetime = remaining_access_duration(
            connection_context.principal().access_expires_at_unix,
            now_since_epoch,
        )?;
        Ok::<_, anyhow::Error>((connection_context, termination_rx, access_lifetime))
    }
    .await;
    let (mut connection_context, mut termination_rx, access_lifetime) = match connection_setup {
        Ok(setup) => setup,
        Err(error) => {
            session_manager.unregister_connection(connection_id).await;
            return Err(error);
        }
    };

    let (lease_cancel_tx, lease_cancel_rx) = watch::channel(false);
    let (access_expired_tx, mut access_expired_rx) = watch::channel(false);
    let (renewal_tx, renewal_rx) = watch::channel(ConnectionAccessLease::new(
        connection_context.principal().clone(),
        access_lifetime,
    ));
    let access_lease_outbound = outbound_tx.clone();
    let access_lease_leeway = config.gateway.auth.token_refresh_leeway_seconds;
    let access_lease_task = tokio::spawn(async move {
        enforce_access_lease(
            access_lease_outbound,
            access_lease_leeway,
            lease_cancel_rx,
            access_expired_tx,
            renewal_rx,
        )
        .await;
    });

    #[cfg(test)]
    let mut writer_hooks = test_hooks.take().map(|hooks| {
        let _ = hooks.registered.send((connection_id, outbound_tx.clone()));
        (hooks.writer_start, hooks.write_block, hooks.write_entered)
    });
    let writer_outbound = outbound_tx.clone();
    let mut writer_task = tokio::spawn(async move {
        #[cfg(test)]
        if let Some((start, _, _)) = writer_hooks.as_mut() {
            let _ = start.await;
        }
        let mut sealed = false;
        loop {
            let envelope = tokio::select! {
                biased;
                _ = writer_outbound.writer_stopped() => anyhow::bail!("outbound writer retired"),
                _ = writer_outbound.closed(), if !sealed => {
                    outbound_rx.seal();
                    sealed = true;
                    continue;
                }
                envelope = outbound_rx.recv() => envelope,
            };
            let Some(envelope) = envelope else {
                break;
            };
            let crate::session::outbound::OutboundEnvelope {
                item,
                reservation: _reservation,
                mut observation,
                mut update_delivery,
                mut opening,
            } = envelope;
            if let Some(reply) = &mut opening {
                reply.writing();
            }
            let mut queue = item.queue.as_ref().map(|(q, _)| q.processing());
            let (message, work) = item.received(
                pioneer_observability::work::Boundary::EventLane,
                pioneer_observability::work::WorkKind::Event,
                pioneer_observability::work::ExecutorRole::Gateway,
            );
            let startup_output = if let Message::Text(text) = &message {
                if !pioneer_observability::turn_startup::active() {
                    None
                } else {
                    serde_json::from_str::<serde_json::Value>(text)
                        .ok()
                        .and_then(|v| {
                            let params = v.get("params")?;
                            let method = v.get("method")?.as_str()?;
                            let output = pioneer_observability::turn_startup::notification_output(
                                method, params,
                            );
                            let outcome = pioneer_observability::turn_startup::notification_outcome(
                                method, params,
                            );
                            if output.is_none() && outcome.is_none() {
                                return None;
                            }
                            Some((
                                pioneer_observability::turn_startup::request_key(params)?,
                                output,
                                outcome,
                            ))
                        })
                }
            } else {
                None
            };
            let startup_write = startup_output.as_ref().map(|(key, _, _)| {
                pioneer_observability::turn_startup::socket_write_started(key, connection_id);
                pioneer_observability::turn_startup::stage(
                    key,
                    pioneer_observability::turn_startup::Stage::SocketWrite,
                )
            });
            let terminal = matches!(message, Message::Close(_));
            let write_result = work
                .scope_result(pioneer_observability::live::waiting(
                    pioneer_observability::live::WaitKind::Network,
                    write_outbound_bounded(
                        &writer_outbound,
                        if terminal {
                            ACCESS_CLOSE_GRACE
                        } else {
                            write_timeout
                        },
                        async {
                            #[cfg(test)]
                            if let Some((_, block, entered)) = writer_hooks.as_mut() {
                                if let Some(entered) = entered.take() {
                                    let _ = entered.send(());
                                }
                                if let Some(block) = block.take() {
                                    let _ = block.await;
                                }
                            }
                            ws_writer.send(message).await
                        },
                    ),
                ))
                .await;
            if let Some(reply) = opening {
                reply.finish(write_result.is_ok());
            }
            if let Err(error) = write_result {
                observation.finish(pioneer_observability::updates::Fact::WriteFailed);
                if let Some(update) = update_delivery.as_mut() {
                    pioneer_observability::updates::finish_delivery(
                        update,
                        pioneer_observability::updates::DeliveryOutcome::WriteFailed,
                    );
                }
                return Err(error);
            }
            if let Some(queue) = queue.as_mut() {
                queue.processed();
            }
            observation.finish(pioneer_observability::updates::Fact::Written);
            if let Some(update) = update_delivery.as_mut() {
                pioneer_observability::updates::finish_delivery(
                    update,
                    pioneer_observability::updates::DeliveryOutcome::Written,
                );
            }
            drop(startup_write);
            if let Some((key, output, outcome)) = startup_output {
                if output.is_some() {
                    pioneer_observability::turn_startup::sent_on_connection(&key, connection_id);
                }
                if let Some(outcome) = outcome {
                    pioneer_observability::turn_startup::finish_on_connection(
                        &key,
                        connection_id,
                        outcome,
                    );
                }
            }
            if terminal {
                return Ok::<(), anyhow::Error>(());
            }
        }
        tokio::time::timeout(ACCESS_CLOSE_GRACE, ws_writer.close())
            .await
            .context("websocket close deadline exceeded")?
            .context("websocket close failed")?;
        Ok::<(), anyhow::Error>(())
    });
    let mut writer_completion = None;
    let mut deferred_ingress = VecDeque::new();
    let mut handlers = ConnectionHandlers::default();
    handlers.socket_number =
        NEXT_OBSERVED_SOCKET.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    handlers.enable_audio(
        message_processor.clone(),
        session_manager.clone(),
        auth_service.clone(),
        connection_id,
        outbound_tx.clone(),
    );
    let dispatch_owned = |context: crate::request_context::ConnectionContext, message: Message| {
        let processor = message_processor.clone();
        let auth = auth_service.clone();
        let sessions = session_manager.clone();
        let outbound = outbound_tx.clone();
        async move {
            // Use current access on this exact connection (renewal may have won
            // since admission). No old principal is treated as a lasting permit.
            let Ok(mut current) = sessions.connection_context(context.connection_id()).await else {
                return;
            };
            let old = context.principal();
            let new = current.principal();
            if old.gateway_id != new.gateway_id
                || old.principal_id != new.principal_id
                || old.device_id != new.device_id
                || old.session_id != new.session_id
            {
                return;
            }
            let check = std::time::Instant::now();
            if let Some(reason) = normal_ingress_lease_failure(&auth, &current).await {
                send_close_bounded(&outbound, 4401, reason).await;
                sessions
                    .unregister_connection(current.connection_id())
                    .await;
                return;
            }
            current.ingress = context.ingress;
            if let Some(t) = &mut current.ingress {
                t.checked(check.elapsed());
            }
            match message {
                Message::Text(payload) => processor.process_request(&current, &payload).await,
                Message::Binary(payload) => {
                    processor.process_binary_frame(&current, &payload).await
                }
                _ => unreachable!("only text and package chunks use this dispatch"),
            }
        }
    };
    let dispatch_text =
        |context, payload: String| dispatch_owned(context, Message::Text(payload.into()));
    let mut ordinary = None;
    let read_result = std::panic::AssertUnwindSafe(async {
        loop {
            let mut queued = false;
            let payload = tokio::select! {
                termination = termination_rx.changed() => {
                    let reason = termination
                        .is_ok()
                        .then(|| *termination_rx.borrow())
                        .flatten();
                    if let Some(reason) = reason {
                        send_close_bounded(&outbound_tx, 4403, reason.as_str()).await;
                    }
                    break;
                }
                _ = wait_for_cancellation(&mut server_cancellation) => {
                    send_close_bounded(&outbound_tx, 1012, "server_shutdown").await;
                    break;
                }
                changed = access_expired_rx.changed() => {
                    match changed {
                        Ok(()) if *access_expired_rx.borrow() => {
                            send_close_bounded(&outbound_tx, 4401, "access_expired").await;
                            break;
                        }
                        Ok(()) => continue,
                        Err(_) => {
                            return Err(anyhow::anyhow!(
                                "access lease task stopped before connection expiry"
                            ));
                        }
                    }
                }
                result = &mut writer_task => {
                    writer_completion = Some(result);
                    break;
                }
                completed = handlers.next(), if !handlers.is_empty() => {
                    completed?;
                    continue;
                }
                payload = async {
                    if let Some(message) = deferred_ingress.pop_front() {
                        queued = true;
                        Some(Ok(message))
                    } else {
                        ws_reader.next().await
                    }
                } => payload,
            };
            let Some(payload) = payload else {
                break;
            };
            let message = payload.context("websocket read failed")?;
            let mut arrived = if queued { handlers.ingress_times.pop_front() } else { None }
                .unwrap_or_else(|| handlers.arrival(false));
            arrived.admitted();
            handlers.head_ordinal = arrived.sequence();
            handlers.head_method = "binary";

            if let Some(audio) = &handlers.audio {
                match &message {
                    Message::Binary(payload) if audio.admit(&connection_context, payload) => continue,
                    Message::Text(text) => audio.seal(&connection_context, text),
                    _ => {},
                }
            }
            match message {
                Message::Text(payload) => {
                    // This transport control request deliberately bypasses domain dispatch;
                    // auth/refresh remains restricted to credential issuance.
                    let request = serde_json::from_str::<pioneer_protocol::JsonRpcRequest>(&payload).ok();
                    if request.is_none() && let Some(id) = catalog_reads::cancellation(&payload) {
                        handlers.catalog_reads.cancel(&id);
                        continue;
                    }
                    if let Some(class) = request.as_ref().and_then(|request| connection_request_class(request, payload.len())) {
                        let context = if matches!(class, ConnectionRequestClass::Inbox) {
                            handlers.dispatch_context(&connection_context, arrived)
                        } else {
                            connection_context.clone()
                        };
                        if handlers.admit(class, dispatch_text(context, payload.to_string())).is_err() {
                            if matches!(class, ConnectionRequestClass::Inbox) {
                                reject_inbox_capacity(&outbound_tx, request.as_ref().expect("classified request").id.clone());
                                continue;
                            }
                            if matches!(class, ConnectionRequestClass::VoiceCancel) {
                                reject_voice_cancel_capacity(&outbound_tx, request.as_ref().expect("classified request").id.clone());
                                continue;
                            }
                            if matches!(class, ConnectionRequestClass::AppPackage(_)) {
                                reject_app_package_capacity(&outbound_tx, request.as_ref().expect("classified request").id.clone());
                                continue;
                            }
                            send_close_bounded(&outbound_tx, 1013, "connection_control_overloaded").await;
                            break;
                        }
                        continue;
                    }
                    let independent_read = request.as_ref().is_some_and(independent_read_request);
                    handlers.head_method = if independent_read {
                        "read_group"
                    } else {
                        request.as_ref().map_or("other", |r| method_label(&r.method))
                    };
                    let barrier = !handlers.catalogs.is_empty() && catalog_barrier(request.as_ref());
                    let catalog = request.as_ref().filter(|r| catalog_reads::eligible(r));
                    let renewal = request.as_ref().filter(|request| request.method == pioneer_protocol::constants::methods::AUTH_ACCESS_RENEW);
                    let mut renewal_failed = false;
                    let mut ingress_alive = true;
                    let mut ordinary_failed = false;
                    let outcome = await_message_processing(
                        async {
                            if barrier {
                                if !process_with_access_renewals(
                                    std::future::pending(), IngressMode::DrainCatalogs, &mut ws_reader,
                                    &mut deferred_ingress, &auth_service, &session_manager, &mut connection_context,
                                    &renewal_tx, &outbound_tx, &mut handlers, &dispatch_text,
                                ).await {
                                    ingress_alive = false;
                                    return;
                                }
                                arrived.admitted();
                            }
                            let check = std::time::Instant::now();
                            if let Some(reason) = normal_ingress_lease_failure(&auth_service, &connection_context).await {
                                send_close_bounded(&outbound_tx, 4401, reason).await;
                                ingress_alive = false;
                                return;
                            }
                            arrived.checked(check.elapsed());
                            if let Some(request) = renewal {
                                renewal_failed = !renew_normal_access(
                                    request.clone(),
                                    &auth_service,
                                    &session_manager,
                                    &mut connection_context,
                                    &renewal_tx,
                                    &outbound_tx,
                                )
                                .await;
                            } else {
                                let mut catalog_ready = None;
                                let mode = if let Some(request) = catalog {
                                    // Each retained request owns a bounded frame. Never fall back
                                    // to ordinary ingress when the catalog budget is exhausted.
                                    if handlers.reap().is_err() {
                                        ingress_alive = false;
                                        return;
                                    }
                                    if payload.len() > catalog_reads::MAX_FRAME
                                        || handlers.catalogs.len() >= catalog_reads::MAX_OUTSTANDING {
                                        let error = pioneer_protocol::JsonRpcErrorResponse::new(
                                            Some(request.id.clone()), -32029, "catalog.busy",
                                        );
                                        if let Ok(text) = serde_json::to_string(&error)
                                            && outbound_tx.try_send(Message::Text(text.into())).is_ok() {
                                            return;
                                        }
                                        send_close_bounded(&outbound_tx, 1013, "catalog_reply_overloaded").await;
                                        ingress_alive = false;
                                        return;
                                    }
                                    let (selected, ready) = tokio::sync::oneshot::channel();
                                    let mut ctx = connection_context.clone();
                                    ctx.ingress = Some(Box::new(arrived));
                                    let read = catalog_reads::run(
                                        handlers.catalog_reads.clone(), auth_service.clone(), message_processor.clone(),
                                        ctx, payload.to_string(), selected,
                                    );
                                    if handlers.admit(ConnectionRequestClass::Catalog, read).is_err() {
                                        ingress_alive = false;
                                        return;
                                    }
                                    catalog_ready = Some(ready);
                                    IngressMode::Serial
                                } else if independent_read {
                                    if payload.len() > MAX_DEFERRED_BYTES {
                                        send_close_bounded(&outbound_tx, 1009, "ingress_message_too_large").await;
                                        ingress_alive = false;
                                        return;
                                    }
                                    // Return the head to the same bounded FIFO;
                                    // the read pump owns all read admission.
                                    handlers.ingress_times.push_front(arrived);
                                    deferred_ingress.push_front(Message::Text(payload));
                                    IngressMode::ReadGroup
                                } else {
                                    ordinary = Some(Arc::clone(&message_processor)
                                        .start_owned_request(
                                            {
                                                let mut ctx = connection_context.clone();
                                                ctx.ingress = Some(Box::new(arrived));
                                                ctx
                                            },
                                            payload.to_string(),
                                        ));
                                    IngressMode::Serial
                                };
                                ingress_alive = process_with_access_renewals(
                                    async {
                                        if let Some(ready) = catalog_ready {
                                            // Keep processing renewal and cancellation frames while
                                            // the catalog handler authorizes and selects its workspace.
                                            let _ = ready.await;
                                        } else if mode == IngressMode::Serial {
                                            if let Err(error) = ordinary.as_mut().expect("ordinary owner").join().await {
                                                ordinary_failed = true;
                                                tracing::warn!(error = %error, "ordinary RPC handler failed");
                                            }
                                        } else {
                                            std::future::pending::<()>().await;
                                        }
                                    },
                                    mode,
                                    &mut ws_reader,
                                    &mut deferred_ingress,
                                    &auth_service,
                                    &session_manager,
                                    &mut connection_context,
                                    &renewal_tx,
                                    &outbound_tx,
                                    &mut handlers,
                                    &dispatch_text,
                                )
                                .await;
                            }
                        },
                        &mut termination_rx,
                        &mut server_cancellation,
                        &mut access_expired_rx,
                        &mut writer_task,
                    )
                    .await;
                    if let Some(ordinary) = ordinary.as_mut() {
                        ordinary.abort_and_join().await;
                    }
                    if !continue_after_message_processing(
                        outcome,
                        &outbound_tx,
                        &mut writer_completion,
                    )
                    .await?
                    {
                        break;
                    }
                    if ordinary_failed || !ingress_alive { break; }
                    if renewal_failed {
                        send_close_bounded(&outbound_tx, 1012, "access_renewal_unconfirmed").await;
                        break;
                    }
                }
                Message::Binary(payload) if MessageProcessor::is_skill_upload_frame(&payload) => {
                    // Upload state and writes are serialized by the upload ID.
                    // Waiting for disk must not occupy the connection's ordinary lane.
                    let class = ConnectionRequestClass::UploadChunk(payload.len());
                    if handlers.admit(class, dispatch_owned(connection_context.clone(), Message::Binary(payload))).is_err() {
                        send_close_bounded(&outbound_tx, 1013, "connection_control_overloaded").await;
                        break;
                    }
                }
                Message::Binary(payload) => {
                    let mut ingress_alive = true;
                    let outcome = await_message_processing(
                        async {
                            if !handlers.catalogs.is_empty() {
                                if !process_with_access_renewals(
                                    std::future::pending(), IngressMode::DrainCatalogs, &mut ws_reader,
                                    &mut deferred_ingress, &auth_service, &session_manager, &mut connection_context,
                                    &renewal_tx, &outbound_tx, &mut handlers, &dispatch_text,
                                ).await {
                                    ingress_alive = false;
                                    return;
                                }
                            }
                            let processing_context = connection_context.clone();
                            if let Some(reason) = normal_ingress_lease_failure(&auth_service, &processing_context).await {
                                send_close_bounded(&outbound_tx, 4401, reason).await;
                                ingress_alive = false;
                                return;
                            }
                            ingress_alive = process_with_access_renewals(
                                message_processor
                                    .process_binary_frame(&processing_context, payload.as_ref()),
                                IngressMode::Serial,
                                &mut ws_reader,
                                &mut deferred_ingress,
                                &auth_service,
                                &session_manager,
                                &mut connection_context,
                                &renewal_tx,
                                &outbound_tx,
                                &mut handlers,
                                &dispatch_text,
                            )
                            .await;
                        },
                        &mut termination_rx,
                        &mut server_cancellation,
                        &mut access_expired_rx,
                        &mut writer_task,
                    )
                    .await;
                    if !continue_after_message_processing(
                        outcome,
                        &outbound_tx,
                        &mut writer_completion,
                    )
                    .await?
                    {
                        break;
                    }
                    if !ingress_alive {
                        break;
                    }
                }
                // Axum automatically emits Pong for Ping and the close reply for peer Close.
                Message::Ping(_) | Message::Pong(_) => {}
                Message::Close(_) => break,
            }
        }
        Ok(())
    }).catch_unwind().await;

    outbound_tx.close();
    if let Some(ordinary) = ordinary.as_mut() {
        ordinary.abort_and_join().await;
    }
    // Stop admission and join every offloaded handler before unregister/cleanup.
    handlers.shutdown().await;
    let _ = lease_cancel_tx.send(true);
    session_manager.unregister_connection(connection_id).await;
    message_processor.connection_closed(connection_id).await;
    pioneer_observability::turn_startup::connection_lost(connection_id);
    drop(outbound_tx);
    let writer_result = match writer_completion {
        Some(result) => result
            .context("writer task join failed")
            .and_then(|result| result),
        None => match tokio::time::timeout(ACCESS_CLOSE_GRACE, &mut writer_task).await {
            Ok(result) => result
                .context("writer task join failed")
                .and_then(|result| result),
            Err(_) => {
                writer_task.abort();
                let _ = writer_task.await;
                Ok(())
            }
        },
    };
    // Even writer failure must join the lease owner before returning its error.
    let lease_result = access_lease_task
        .await
        .context("access lease task join failed");
    writer_result?;
    lease_result?;

    match read_result {
        Ok(result) => result,
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

/// Cancellation or deadline failure is terminal: caller must drop the socket.
async fn write_outbound_bounded<E: std::error::Error + Send + Sync + 'static>(
    outbound: &SessionOutbound,
    deadline: Duration,
    write: impl Future<Output = std::result::Result<(), E>>,
) -> Result<()> {
    tokio::select! {
        biased;
        _ = outbound.writer_stopped() => anyhow::bail!("outbound retired during write"),
        result = tokio::time::timeout(deadline, write) => {
            result.context("websocket write deadline exceeded")?
                .context("websocket write failed")
        }
    }
}

async fn await_message_processing<F>(
    processing: F,
    termination_rx: &mut watch::Receiver<Option<AuthSessionTerminationReason>>,
    server_cancellation: &mut watch::Receiver<bool>,
    access_expired_rx: &mut watch::Receiver<bool>,
    writer_task: &mut JoinHandle<Result<()>>,
) -> MessageProcessingOutcome
where
    F: Future<Output = ()>,
{
    tokio::pin!(processing);
    loop {
        tokio::select! {
            () = &mut processing => return MessageProcessingOutcome::Completed,
            changed = termination_rx.changed() => {
                let reason = changed
                    .is_ok()
                    .then(|| *termination_rx.borrow())
                    .flatten();
                return MessageProcessingOutcome::SessionTerminated(reason);
            }
            _ = wait_for_cancellation(server_cancellation) => {
                return MessageProcessingOutcome::ServerShutdown;
            }
            changed = access_expired_rx.changed() => {
                match changed {
                    Ok(()) if *access_expired_rx.borrow() => {
                        return MessageProcessingOutcome::AccessExpired;
                    }
                    Ok(()) => continue,
                    Err(_) => return MessageProcessingOutcome::AccessLeaseStopped,
                }
            }
            result = &mut *writer_task => {
                return MessageProcessingOutcome::WriterFinished(result);
            }
        }
    }
}

async fn continue_after_message_processing(
    outcome: MessageProcessingOutcome,
    outbound_tx: &SessionOutbound,
    writer_completion: &mut Option<WriterCompletion>,
) -> Result<bool> {
    match outcome {
        MessageProcessingOutcome::Completed => Ok(true),
        MessageProcessingOutcome::SessionTerminated(reason) => {
            if let Some(reason) = reason {
                send_close_bounded(outbound_tx, 4403, reason.as_str()).await;
            }
            Ok(false)
        }
        MessageProcessingOutcome::ServerShutdown => {
            send_close_bounded(outbound_tx, 1012, "server_shutdown").await;
            Ok(false)
        }
        MessageProcessingOutcome::AccessExpired => {
            send_close_bounded(outbound_tx, 4401, "access_expired").await;
            Ok(false)
        }
        MessageProcessingOutcome::AccessLeaseStopped => Err(anyhow::anyhow!(
            "access lease task stopped before connection expiry"
        )),
        MessageProcessingOutcome::WriterFinished(result) => {
            *writer_completion = Some(result);
            Ok(false)
        }
    }
}

/// Poll serial work or a read group and connection-owned control together. Only
/// the FIFO's read prefix can join the group: a serial frame closes admission
/// until the whole group drains. A full FIFO never disables reading: the first
/// frame that cannot fit closes the socket. No context is captured for deferred
/// work until execution, after every preceding selection/mutation has completed.
pub(crate) async fn process_with_access_renewals<F, D, C>(
    processing: F,
    mode: IngressMode,
    reader: &mut (impl futures_util::Stream<Item = std::result::Result<Message, axum::Error>> + Unpin),
    deferred: &mut VecDeque<Message>,
    auth: &GatewayAuthService,
    sessions: &SessionManager,
    connection: &mut crate::request_context::ConnectionContext,
    renewal_tx: &watch::Sender<ConnectionAccessLease>,
    outbound: &SessionOutbound,
    handlers: &mut ConnectionHandlers,
    dispatch: &D,
) -> bool
where
    F: Future<Output = ()>,
    D: Fn(crate::request_context::ConnectionContext, String) -> C,
    C: Future<Output = ()> + Send + 'static,
{
    // A cancellation can be queued behind the very write that is waiting
    // for this lookup. Only bypass that write for already admitted IDs.
    if mode == IngressMode::DrainCatalogs {
        for index in (0..deferred.len()).rev() {
            if let Message::Text(text) = &deferred[index]
                && let Some(id) = catalog_reads::cancellation(text)
                && handlers.catalog_reads.cancel(&id)
            {
                deferred.remove(index);
                handlers.ingress_times.remove(index);
            }
        }
    }
    let mut deferred_bytes: usize = deferred
        .iter()
        .map(|message| match message {
            Message::Text(payload) => payload.len(),
            Message::Binary(payload) => payload.len(),
            _ => 0,
        })
        .sum();
    tokio::pin!(processing);
    loop {
        if handlers.reap().is_err() {
            return false;
        }
        if mode == IngressMode::DrainCatalogs && handlers.catalogs.is_empty() {
            return true;
        }
        if mode == IngressMode::ReadGroup {
            while handlers.reads.len() < MAX_READ_HANDLERS {
                let Some(Message::Text(payload)) = deferred.front() else {
                    break;
                };
                if !serde_json::from_str::<pioneer_protocol::JsonRpcRequest>(payload)
                    .is_ok_and(|request| independent_read_request(&request))
                {
                    break;
                }
                let Some(Message::Text(payload)) = deferred.pop_front() else {
                    unreachable!()
                };
                deferred_bytes -= payload.len();
                let time = handlers
                    .ingress_times
                    .pop_front()
                    .unwrap_or_else(|| handlers.arrival(true));
                let timed = handlers.dispatch_context(connection, time);
                if handlers
                    .admit(
                        ConnectionRequestClass::Read,
                        dispatch(timed, payload.to_string()),
                    )
                    .is_err()
                {
                    return false;
                }
            }
            if handlers.reads.is_empty() {
                return true;
            }
        }
        tokio::select! {
            // A ready ordinary completion cannot be starved by control traffic.
            biased;
            () = &mut processing => return true,
            completed = handlers.next(), if !handlers.is_empty() => {
                if completed.is_err() { return false; }
            }
            incoming = reader.next() => {
                let message = match incoming {
                    Some(Ok(message)) => message,
                    _ => return false,
                };
                let mut time = handlers.arrival(true);
                let bytes = match &message {
                    Message::Text(payload) => payload.len(),
                    Message::Binary(payload) => payload.len(),
                    Message::Ping(_) | Message::Pong(_) => continue,
                    Message::Close(_) => return false,
                };
                // Also bound a single new payload before JSON parsing/cloning.
                // The WebSocket parser already caps acquisition at 16 MiB.
                if bytes > MAX_DEFERRED_BYTES {
                    send_close_bounded(outbound, 1009, "ingress_message_too_large").await;
                    return false;
                }
                if let Some(audio) = &handlers.audio {
                    match &message {
                        Message::Binary(payload) if audio.admit(connection, payload) => continue,
                        Message::Text(text) => audio.seal(connection, text),
                        _ => {},
                    }
                }
                if let Message::Text(payload) = &message {
                    if let Ok(request) = serde_json::from_str::<pioneer_protocol::JsonRpcRequest>(payload) {
                        if request.method == pioneer_protocol::constants::methods::AUTH_ACCESS_RENEW {
                            let renewal = renew_normal_access(request, auth, sessions, connection, renewal_tx, outbound);
                            tokio::pin!(renewal);
                            let accepted = tokio::select! {
                                accepted = &mut renewal => accepted,
                                () = &mut processing => {
                                    let accepted = renewal.await;
                                    if !accepted { send_close_bounded(outbound, 1012, "access_renewal_unconfirmed").await; }
                                    return accepted;
                                }
                            };
                            if !accepted {
                                send_close_bounded(outbound, 1012, "access_renewal_unconfirmed").await;
                                return false;
                            }
                            continue;
                        }
                        if let Some(class) = connection_request_class(&request, bytes) {
                            let context = if matches!(class, ConnectionRequestClass::Inbox) {
                                time.bypass_queue();
                                handlers.dispatch_context(connection, time)
                            } else {
                                connection.clone()
                            };
                            if handlers.admit(class, dispatch(context, payload.to_string())).is_err() {
                                if matches!(class, ConnectionRequestClass::Inbox) {
                                    reject_inbox_capacity(outbound, request.id.clone());
                                    continue;
                                }
                                if matches!(class, ConnectionRequestClass::VoiceCancel) {
                                    reject_voice_cancel_capacity(outbound, request.id.clone());
                                    continue;
                                }
                                if matches!(class, ConnectionRequestClass::AppPackage(_)) {
                                    reject_app_package_capacity(outbound, request.id);
                                    continue;
                                }
                                send_close_bounded(outbound, 1013, "connection_control_overloaded").await;
                                return false;
                            }
                            continue;
                        }
                        if mode == IngressMode::ReadGroup
                            && deferred.is_empty()
                            && independent_read_request(&request)
                            && handlers.reads.len() < MAX_READ_HANDLERS {
                            time.bypass_queue();
                            let timed = handlers.dispatch_context(connection, time);
                            if handlers.admit(ConnectionRequestClass::Read,
                                dispatch(timed, payload.to_string())).is_err() {
                                return false;
                            }
                            continue;
                        }
                    }
                }
                // Otherwise keep FIFO order so earlier followers can join
                // before the first caller retires.
                if mode == IngressMode::DrainCatalogs
                    && let Message::Text(payload) = &message
                    && let Some(id) = catalog_reads::cancellation(payload)
                    && handlers.catalog_reads.cancel(&id) {
                    continue;
                }
                if deferred.len() >= MAX_DEFERRED_FRAMES
                    || bytes > MAX_DEFERRED_BYTES.saturating_sub(deferred_bytes) {
                    send_close_bounded(outbound, 1013, "ordinary_ingress_overloaded").await;
                    return false;
                }
                deferred_bytes += bytes;
                handlers.ingress_times.push_back(time);
                deferred.push_back(message);
            }
        }
    }
}

async fn renew_normal_access(
    request: pioneer_protocol::JsonRpcRequest,
    auth: &GatewayAuthService,
    sessions: &SessionManager,
    connection: &mut crate::request_context::ConnectionContext,
    renewal_tx: &watch::Sender<ConnectionAccessLease>,
    outbound: &SessionOutbound,
) -> bool {
    let result = async {
        if request.jsonrpc != pioneer_protocol::JSONRPC_VERSION {
            return Err(crate::auth::AuthError::new(
                crate::auth::AuthErrorCode::InvalidCredential,
            ));
        }
        let params = serde_json::from_value::<pioneer_protocol::AuthAccessRenewParams>(
            request.params.unwrap_or(serde_json::Value::Null),
        )
        .map_err(|_| crate::auth::AuthError::new(crate::auth::AuthErrorCode::InvalidCredential))?;
        let next = auth
            .renew_connection_access(connection.principal(), &params)
            .await?;
        let updated = sessions
            .renew_connection_principal(connection.connection_id(), connection.principal(), next)
            .await
            .map_err(|error| crate::auth::AuthError::new(error.auth_code()))?;
        let now = SystemTime::now().duration_since(UNIX_EPOCH).map_err(|_| {
            crate::auth::AuthError::new(crate::auth::AuthErrorCode::TemporarilyUnavailable)
        })?;
        let remaining = remaining_access_duration(updated.principal().access_expires_at_unix, now)
            .map_err(|_| {
                crate::auth::AuthError::new(crate::auth::AuthErrorCode::CredentialExpired)
            })?;
        let next = ConnectionAccessLease::new(updated.principal().clone(), remaining);
        let accepted = ConnectionAccessLease::publish(renewal_tx, next);
        if !accepted {
            return Err(crate::auth::AuthError::new(
                crate::auth::AuthErrorCode::CredentialExpired,
            ));
        }
        *connection = updated;
        Ok::<_, crate::auth::AuthError>(pioneer_protocol::AuthAccessRenewResponse {
            access_expires_at_unix: connection.principal().access_expires_at_unix,
        })
    }
    .await;
    let accepted = result.is_ok();
    let response = match result {
        Ok(response) => pioneer_protocol::JsonRpcResponse::from_result(request.id, &response)
            .ok()
            .and_then(|response| serde_json::to_string(&response).ok()),
        Err(error) => serde_json::to_string(&pioneer_protocol::JsonRpcErrorResponse {
            jsonrpc: pioneer_protocol::JSONRPC_VERSION.to_owned(),
            id: Some(request.id),
            error: pioneer_protocol::JsonRpcError {
                code: -32040,
                message: error.code().as_str().to_owned(),
                data: Some(serde_json::json!({"code": error.code().as_str()})),
            },
        })
        .ok(),
    };
    if let Some(response) = response {
        // No database resources are retained across this bounded send.
        if !matches!(
            tokio::time::timeout(
                ACCESS_CLOSE_GRACE,
                outbound.send(Message::Text(response.into()))
            )
            .await,
            Ok(Ok(()))
        ) {
            return false;
        }
    } else {
        return false;
    }
    accepted
}

async fn enforce_access_lease(
    outbound_tx: SessionOutbound,
    refresh_leeway_seconds: u64,
    mut cancellation_rx: watch::Receiver<bool>,
    access_expired_tx: watch::Sender<bool>,
    mut renewal_rx: watch::Receiver<ConnectionAccessLease>,
) {
    let mut warned_deadline = None;
    loop {
        let lease = renewal_rx.borrow_and_update().clone();
        let now = tokio::time::Instant::now();
        let warning = now
            + remaining_access_warning_duration(
                lease.deadline.saturating_duration_since(now),
                refresh_leeway_seconds,
            );
        tokio::select! {
            biased;
            _ = wait_for_cancellation(&mut cancellation_rx) => return,
            _ = tokio::time::sleep_until(lease.deadline) => {
                // The publisher rejects an already expired old lease under the
                // same watch lock. Observe a timely publication before expiring,
                // even when both the old timer and changed() are ready.
                let current = renewal_rx.borrow_and_update();
                if current.deadline != lease.deadline { continue; }
                let _ = access_expired_tx.send(true);
                tracing::info!(event = "auth_access_expired", outcome = "connection_closed", reason_code = "access_expired");
                return;
            }
            changed = renewal_rx.changed() => {
                if changed.is_err() { return; }
            }
            _ = tokio::time::sleep_until(warning), if warned_deadline != Some(lease.deadline) => {
                warned_deadline = Some(lease.deadline);
                if let Ok(notification) = JsonRpcNotification::from_params(
                    events::AUTH_ACCESS_EXPIRING,
                    &AuthAccessExpiringNotification {
                        session_id: lease.principal.session_id.clone(),
                        access_expires_at_unix: lease.principal.access_expires_at_unix,
                    },
                ).and_then(|notification| serde_json::to_string(&notification)) {
                    if matches!(outbound_tx.try_send(Message::Text(notification.into())),
                        Err(mpsc::error::TrySendError::Full(_))) {
                        record_outbound_queue_saturation("access_expiry_warning");
                    }
                }
            }
        }
    }
}

async fn wait_for_cancellation(cancellation_rx: &mut watch::Receiver<bool>) {
    loop {
        if *cancellation_rx.borrow() || cancellation_rx.changed().await.is_err() {
            return;
        }
    }
}

fn remaining_access_duration(expires_at_unix: u64, now_since_epoch: Duration) -> Result<Duration> {
    Duration::from_secs(expires_at_unix)
        .checked_sub(now_since_epoch)
        .filter(|duration| !duration.is_zero())
        .context("access credential is already expired")
}

fn remaining_access_warning_duration(access_lifetime: Duration, leeway_seconds: u64) -> Duration {
    access_lifetime.saturating_sub(Duration::from_secs(leeway_seconds))
}

async fn normal_ingress_lease_failure(
    auth_service: &GatewayAuthService,
    connection: &crate::request_context::ConnectionContext,
) -> Option<&'static str> {
    auth_service
        .validate_session_lease(connection.principal())
        .await
        .err()
        .map(|error| match error.code() {
            crate::auth::AuthErrorCode::CredentialExpired => "access_expired",
            code => code.as_str(),
        })
}

fn reject_inbox_capacity(outbound: &SessionOutbound, id: pioneer_protocol::RequestId) {
    let error = pioneer_protocol::JsonRpcErrorResponse::new(Some(id), -32029, "inbox.busy");
    if let Ok(text) = serde_json::to_string(&error) {
        let _ = outbound.try_send(Message::Text(text.into()));
    }
}

fn reject_voice_cancel_capacity(outbound: &SessionOutbound, id: pioneer_protocol::RequestId) {
    let response = pioneer_protocol::JsonRpcErrorResponse {
        jsonrpc: pioneer_protocol::JSONRPC_VERSION.into(),
        id: Some(id),
        error: pioneer_protocol::JsonRpcError {
            code: -32029,
            message: "voice control capacity exhausted".into(),
            data: None,
        },
    };
    if let Ok(text) = serde_json::to_string(&response) {
        // An untrusted request id must not retire the audio lane through its
        // oversized-message guard while reporting a rejected control request.
        if text.len() > 8 * 1024 {
            record_outbound_queue_saturation("voice_cancel_rejection_deadline_outcome");
            return;
        }
        // Nonblocking and recording-control scoped. A hostile duplicate stream
        // cannot spend the turn Cancel slot or evict the socket on Full.
        match outbound.try_send_audio(Message::Text(text.into()), true) {
            Ok(()) => {}
            Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                // The request was not admitted. Delivery cannot be promised
                // after its own terminal reserve is exhausted: bounded clients
                // retain their original RPC deadline and retire their waiter.
                record_outbound_queue_saturation("voice_cancel_unadmitted_deadline_outcome");
            }
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {}
        }
    }
}

fn reject_app_package_capacity(outbound: &SessionOutbound, id: pioneer_protocol::RequestId) {
    let response =
        pioneer_protocol::JsonRpcErrorResponse::new(Some(id), -32029, "apps.install_busy");
    if let Ok(text) = serde_json::to_string(&response)
        && text.len() <= 8 * 1024
    {
        let _ = outbound.try_send_data(Message::Text(text.into()));
    }
}

async fn send_close_bounded(sender: &SessionOutbound, code: u16, reason: &'static str) {
    if sender.capacity() == 0 {
        record_outbound_queue_saturation("close_waited");
    }
    let _ = tokio::time::timeout(
        ACCESS_CLOSE_GRACE,
        sender.send(Message::Close(Some(CloseFrame {
            code,
            reason: reason.into(),
        }))),
    )
    .await;
}

fn record_outbound_queue_saturation(reason_code: &'static str) {
    tracing::debug!(
        event = "websocket_outbound_queue",
        outcome = "saturated",
        reason_code,
    );
}

#[cfg(test)]
mod tests {
    use futures_util::FutureExt;

    use super::*;

    struct DropNotifier(Option<tokio::sync::oneshot::Sender<()>>);

    impl Drop for DropNotifier {
        fn drop(&mut self) {
            if let Some(sender) = self.0.take() {
                let _ = sender.send(());
            }
        }
    }

    #[tokio::test]
    async fn saturated_voice_cancel_rejection_keeps_other_rpc_capacity_and_drain() {
        let (outbound, mut receiver) = SessionOutbound::channel(8, 100, 20);
        for _ in 0..128 {
            outbound
                .try_send_audio(Message::Text("a".into()), false)
                .unwrap();
        }
        for _ in 0..2 {
            outbound
                .try_send_audio(Message::Text("t".into()), true)
                .unwrap();
        }
        reject_voice_cancel_capacity(
            &outbound,
            pioneer_protocol::RequestId::new("R00000000000000000001").unwrap(),
        );
        assert!(outbound.closed().now_or_never().is_none());
        outbound.send(Message::Text("rpc".into())).await.unwrap();
        let envelope = receiver.recv().await.unwrap();
        assert!(matches!(envelope.item.value, Message::Text(text) if text == "rpc"));
        drop(envelope.reservation);
        receiver.seal();
        let mut drained = 0;
        while receiver.recv().await.is_some() {
            drained += 1;
        }
        assert_eq!(
            drained, 130,
            "rejected request promises deadline failure, not a delivered error frame"
        );
    }

    #[test]
    fn inbox_uses_its_own_budget_outside_the_thread_barrier() {
        use pioneer_protocol::constants::methods;
        for method in [
            methods::TASK_COMPLETION_INBOX_LIST,
            methods::TASK_COMPLETION_INBOX_GET,
            methods::TASK_COMPLETION_INBOX_READ,
            methods::TASK_COMPLETION_INBOX_READ_ALL,
            methods::TASK_COMPLETION_INBOX_VIEWED,
            methods::TASK_USER_NOTIFICATION_LIST,
            methods::TASK_USER_NOTIFICATION_ACKNOWLEDGE,
        ] {
            let request = pioneer_protocol::JsonRpcRequest {
                jsonrpc: pioneer_protocol::JSONRPC_VERSION.into(),
                id: pioneer_protocol::RequestId::new("R00000000000000000001").unwrap(),
                method: method.into(),
                params: None,
            };
            assert!(matches!(
                connection_request_class(&request, 1024),
                Some(ConnectionRequestClass::Inbox)
            ));
            assert!(!independent_read_request(&request));
        }
    }

    #[tokio::test]
    async fn saturated_inbox_keeps_the_entire_thread_read_budget_available() {
        let mut handlers = ConnectionHandlers::default();
        for _ in 0..MAX_INBOX_HANDLERS {
            handlers
                .admit(ConnectionRequestClass::Inbox, std::future::pending())
                .unwrap();
        }
        assert!(
            handlers
                .admit(ConnectionRequestClass::Inbox, async {})
                .is_err()
        );
        for _ in 0..MAX_READ_HANDLERS {
            handlers
                .admit(ConnectionRequestClass::Read, std::future::pending())
                .unwrap();
        }
        handlers.shutdown().await;
        assert!(handlers.is_empty());
    }

    #[test]
    fn only_explicit_catalog_reads_can_release_ordered_ingress() {
        use pioneer_protocol::constants::methods;
        let mut request = pioneer_protocol::JsonRpcRequest {
            jsonrpc: pioneer_protocol::JSONRPC_VERSION.into(),
            id: pioneer_protocol::RequestId::new("R00000000000000000001").unwrap(),
            method: methods::PROVIDER_MODELS_LIST.into(),
            params: None,
        };
        for params in [
            None,
            Some(serde_json::json!({"workspace_id":"  "})),
            Some(serde_json::json!({"workspace_id":5})),
        ] {
            request.params = params;
            assert!(catalog_barrier(Some(&request)));
        }
        request.method = methods::CLI_RUNTIME_THREAD_BINDING_GET.into();
        request.params = Some(serde_json::json!({"workspace_id":"ws"}));
        assert!(catalog_barrier(Some(&request)));
        request.params = Some(serde_json::json!({"workspace_id":"ws","thread_id":"thread"}));
        assert!(catalog_reads::eligible(&request));
        request.params = Some(serde_json::json!({"workspace_id":"ws"}));
        for method in [
            methods::PROVIDER_LIST,
            methods::PROVIDER_MODELS_LIST,
            methods::CLI_RUNTIME_LIST,
            methods::CLI_RUNTIME_LIST_MODELS,
            methods::SKILLS_LIST,
            methods::SKILLS_HEALTH,
        ] {
            request.method = method.into();
            assert!(catalog_reads::eligible(&request));
            assert!(!catalog_barrier(Some(&request)));
        }
        for method in [
            methods::THREAD_START,
            methods::THREAD_OPEN,
            methods::THREAD_TIMELINE_PAGE,
        ] {
            request.method = method.into();
            assert!(!catalog_reads::eligible(&request));
            assert!(!catalog_barrier(Some(&request)));
        }
        for method in [
            methods::WORKSPACE_SELECT,
            methods::PROVIDER_CONFIGURE,
            methods::CLI_RUNTIME_LOGIN_START,
            methods::THREAD_UPDATE,
            methods::SETTINGS_GET,
            "unknown",
        ] {
            request.method = method.into();
            assert!(catalog_barrier(Some(&request)));
        }
        assert!(catalog_barrier(None));
    }

    #[tokio::test]
    async fn cancel_classes_keep_independent_outstanding_slots() {
        let mut owner = ConnectionHandlers::default();
        for class in [
            ConnectionRequestClass::Cancel,
            ConnectionRequestClass::VoiceCancel,
        ] {
            owner.admit(class, std::future::pending()).unwrap();
            assert!(owner.admit(class, async {}).is_err());
        }
        assert_eq!(owner.cancels.len(), 1);
        assert_eq!(owner.voice_cancels.len(), 1);
        owner.shutdown().await;
        assert!(owner.is_empty());
    }

    #[tokio::test]
    async fn catalog_installs_overlap_and_release_their_ingress_budget_on_shutdown() {
        let mut owner = ConnectionHandlers::default();
        let mut started = Vec::new();
        let mut dropped = Vec::new();
        let request = pioneer_protocol::JsonRpcRequest {
            jsonrpc: pioneer_protocol::JSONRPC_VERSION.into(),
            id: pioneer_protocol::RequestId::new("R00000000000000000001").unwrap(),
            method: pioneer_protocol::constants::methods::APPS_CATALOG_INSTALL.into(),
            params: None,
        };
        let class = connection_request_class(&request, 1024).expect("catalog install is offloaded");
        for _ in 0..5 {
            let (entered_tx, entered) = tokio::sync::oneshot::channel();
            let (drop_tx, done) = tokio::sync::oneshot::channel();
            let notifier = DropNotifier(Some(drop_tx));
            owner
                .admit(class, async move {
                    let _notifier = notifier;
                    entered_tx.send(()).unwrap();
                    std::future::pending::<()>().await;
                })
                .unwrap();
            started.push(entered);
            dropped.push(done);
        }
        for entered in started {
            entered.await.unwrap();
        }
        assert!(
            owner
                .admit(
                    ConnectionRequestClass::AppPackage(MAX_DEFERRED_BYTES),
                    async {}
                )
                .is_err()
        );
        let mut upload_start = request;
        upload_start.method = pioneer_protocol::constants::methods::SKILLS_UPLOAD_START.into();
        assert!(connection_request_class(&upload_start, 1024).is_none());
        upload_start.params = Some(serde_json::json!({"purpose": "app"}));
        let class =
            connection_request_class(&upload_start, 1024).expect("App upload start is offloaded");
        let (upload_started, upload_waiting) = tokio::sync::oneshot::channel();
        let (upload_done, upload_dropped) = tokio::sync::oneshot::channel();
        let notifier = DropNotifier(Some(upload_done));
        owner
            .admit(class, async move {
                let _notifier = notifier;
                upload_started.send(()).unwrap();
                std::future::pending::<()>().await;
            })
            .unwrap();
        upload_waiting.await.unwrap();
        let (chunk_started, chunk_waiting) = tokio::sync::oneshot::channel();
        let (chunk_done, chunk_dropped) = tokio::sync::oneshot::channel();
        let notifier = DropNotifier(Some(chunk_done));
        owner
            .admit(ConnectionRequestClass::UploadChunk(1024), async move {
                let _notifier = notifier;
                chunk_started.send(()).unwrap();
                std::future::pending::<()>().await;
            })
            .unwrap();
        chunk_waiting.await.unwrap();
        let (cancelled_tx, cancelled) = tokio::sync::oneshot::channel();
        owner
            .admit(ConnectionRequestClass::Cancel, async move {
                cancelled_tx.send(()).unwrap();
            })
            .unwrap();
        cancelled.await.unwrap();
        owner.shutdown().await;
        for done in dropped {
            done.await.unwrap();
        }
        upload_dropped.await.unwrap();
        chunk_dropped.await.unwrap();
        assert_eq!(
            owner
                .upload_chunk_bytes
                .as_ref()
                .unwrap()
                .available_permits(),
            super::super::http::header_policy::MAX_WEBSOCKET_MESSAGE_BYTES,
        );
        assert!(owner.is_empty());
        assert_eq!(
            owner.app_package_bytes.unwrap().available_permits(),
            MAX_DEFERRED_BYTES,
        );
    }

    #[tokio::test]
    async fn control_owner_joins_unpolled_children_and_reaps_panic_before_retirement() {
        let mut owner = ConnectionHandlers::default();
        let mut drops = Vec::new();
        for class in [
            ConnectionRequestClass::Cancel,
            ConnectionRequestClass::VoiceCancel,
            ConnectionRequestClass::TaskWait,
            ConnectionRequestClass::Inbox,
            ConnectionRequestClass::Catalog,
            ConnectionRequestClass::Read,
        ] {
            let (tx, rx) = tokio::sync::oneshot::channel();
            let notifier = DropNotifier(Some(tx));
            owner
                .admit(class, async move {
                    let _notifier = notifier;
                    std::future::pending::<()>().await;
                })
                .unwrap();
            drops.push(rx);
        }
        owner.shutdown().await;
        for dropped in drops {
            dropped.await.unwrap();
        }
        assert!(owner.is_empty());
        assert!(
            owner
                .admit(ConnectionRequestClass::Cancel, async {})
                .is_err()
        );

        for class in [
            ConnectionRequestClass::TaskWait,
            ConnectionRequestClass::Inbox,
            ConnectionRequestClass::Catalog,
            ConnectionRequestClass::Read,
        ] {
            let mut owner = ConnectionHandlers::default();
            owner
                .admit(class, async { panic!("synthetic handler panic") })
                .unwrap();
            assert!(owner.next().await.is_err());
            assert!(owner.is_empty());
            owner.shutdown().await;
        }
    }

    #[tokio::test]
    async fn read_group_drain_observes_terminal_signals_and_joins_children() {
        for reason in ["revoke", "expiry", "shutdown", "writer"] {
            let (termination_tx, mut termination_rx) = watch::channel(None);
            let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
            let (expired_tx, mut expired_rx) = watch::channel(false);
            let mut writer = tokio::spawn(async move {
                if reason == "writer" {
                    anyhow::bail!("synthetic writer failure");
                }
                std::future::pending::<Result<()>>().await
            });
            let (started, entered) = tokio::sync::oneshot::channel();
            let (drop_tx, dropped) = tokio::sync::oneshot::channel();
            let mut owner = ConnectionHandlers::default();
            owner
                .admit(ConnectionRequestClass::Read, async move {
                    let _drop = DropNotifier(Some(drop_tx));
                    started.send(()).unwrap();
                    std::future::pending::<()>().await;
                })
                .unwrap();
            entered.await.unwrap();
            match reason {
                "revoke" => {
                    termination_tx
                        .send(Some(AuthSessionTerminationReason::SessionRevoked))
                        .unwrap();
                }
                "expiry" => {
                    expired_tx.send(true).unwrap();
                }
                "shutdown" => {
                    shutdown_tx.send(true).unwrap();
                }
                "writer" => {}
                _ => unreachable!(),
            }
            let outcome = await_message_processing(
                async {
                    owner.next().await.unwrap();
                },
                &mut termination_rx,
                &mut shutdown_rx,
                &mut expired_rx,
                &mut writer,
            )
            .await;
            match (reason, outcome) {
                (
                    "revoke",
                    MessageProcessingOutcome::SessionTerminated(Some(
                        AuthSessionTerminationReason::SessionRevoked,
                    )),
                )
                | ("expiry", MessageProcessingOutcome::AccessExpired)
                | ("shutdown", MessageProcessingOutcome::ServerShutdown)
                | ("writer", MessageProcessingOutcome::WriterFinished(Ok(Err(_)))) => {}
                _ => panic!("wrong read-drain terminal outcome: {reason}"),
            }
            owner.shutdown().await;
            dropped.await.unwrap();
            assert!(owner.is_empty());
            if reason != "writer" {
                writer.abort();
                let _ = writer.await;
            }
        }
    }

    #[test]
    fn access_deadline_uses_exact_expiry_boundary() {
        assert_eq!(
            remaining_access_duration(101, Duration::from_millis(100_250)).unwrap(),
            Duration::from_millis(750)
        );
        assert!(remaining_access_duration(100, Duration::from_secs(100)).is_err());
        assert!(remaining_access_duration(99, Duration::from_secs(100)).is_err());
    }

    #[test]
    fn access_warning_never_moves_expiry_deadline() {
        assert_eq!(
            remaining_access_warning_duration(Duration::from_secs(30), 10),
            Duration::from_secs(20)
        );
        assert_eq!(
            remaining_access_warning_duration(Duration::from_secs(5), 10),
            Duration::ZERO
        );
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_write_deadline_drops_writer_payload_and_wakes_admission() {
        let (sender, mut receiver) = SessionOutbound::channel(2, 100, 20);
        sender
            .send(Message::Text("x".repeat(100).into()))
            .await
            .unwrap();
        let owner = sender.clone();
        let writer = tokio::spawn(async move {
            let held = receiver.recv().await.unwrap();
            let result = super::write_outbound_bounded(
                &owner,
                Duration::from_secs(30),
                std::future::pending::<std::result::Result<(), std::io::Error>>(),
            )
            .await;
            drop(held);
            // This is the same receiver owner drop as normal writer failure.
            drop(receiver);
            result
        });
        let mut waiting = Box::pin(sender.send(Message::Text("pending".into())));
        assert!(waiting.as_mut().now_or_never().is_none());
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(29)).await;
        assert!(!writer.is_finished());
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(
            writer
                .await
                .unwrap()
                .unwrap_err()
                .to_string()
                .contains("deadline")
        );
        assert!(waiting.await.is_err());
        assert!(sender.try_send(Message::Close(None)).is_err());
    }

    #[tokio::test]
    async fn outbound_backpressure_is_bounded_and_peer_drop_is_terminal() {
        let (sender, mut receiver) = crate::session::test_support::outbound_channel(2);
        sender
            .send(Message::Text("first".into()))
            .await
            .expect("prime bounded queue");

        sender.send(Message::Text("second".into())).await.unwrap();
        let pending = sender.send(Message::Text("third".into()));
        tokio::pin!(pending);
        assert!(pending.as_mut().now_or_never().is_none());
        assert!(matches!(receiver.recv().await, Some(Message::Text(_))));
        pending
            .await
            .expect("writer progress releases backpressure");

        drop(receiver);
        assert!(sender.send(Message::Close(None)).await.is_err());
    }

    #[tokio::test]
    async fn cancellation_wait_is_deterministic_for_signal_and_owner_drop() {
        let (signal_tx, mut signal_rx) = watch::channel(false);
        signal_tx.send(true).unwrap();
        wait_for_cancellation(&mut signal_rx).await;

        let (owner_tx, mut owner_rx) = watch::channel(false);
        drop(owner_tx);
        wait_for_cancellation(&mut owner_rx).await;
    }

    #[tokio::test]
    async fn access_lease_cancellation_releases_task_without_wall_clock_wait() {
        let principal = AuthenticatedSessionPrincipal {
            gateway_id: pioneer_protocol::GatewayId::new("G00000000000000000001").unwrap(),
            principal_id: pioneer_protocol::PrincipalId::new("P00000000000000000001").unwrap(),
            kind: pioneer_protocol::PrincipalKind::Superuser,
            role_key: None,
            device_id: pioneer_protocol::DeviceId::new("D00000000000000000001").unwrap(),
            session_id: pioneer_protocol::AuthSessionId::new("S00000000000000000001").unwrap(),
            access_jti: "J00000000000000000001".to_owned(),
            access_expires_at_unix: 10_000,
        };
        let (outbound_tx, mut outbound_rx) = crate::session::test_support::outbound_channel(2);
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let (expired_tx, expired_rx) = watch::channel(false);
        let (_renewal_tx, renewal_rx) = watch::channel(ConnectionAccessLease::new(
            principal.clone(),
            Duration::from_secs(60),
        ));
        let task = tokio::spawn(enforce_access_lease(
            outbound_tx.into(),
            30,
            cancel_rx,
            expired_tx,
            renewal_rx,
        ));

        cancel_tx.send(true).unwrap();
        task.await.unwrap();
        assert!(!*expired_rx.borrow());
        assert!(outbound_rx.try_recv().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn ready_old_expiry_observes_timely_renewal_but_rejects_late_publication() {
        for timely in [true, false] {
            let mut principal =
                (*crate::session::test_support::authenticated_test_superuser()).clone();
            principal.access_expires_at_unix = 10_000;
            let old = ConnectionAccessLease::new(principal.clone(), Duration::from_secs(1));
            let (renewal_tx, renewal_rx) = watch::channel(old);
            let (outbound_tx, _outbound_rx) = crate::session::test_support::outbound_channel(4);
            let (cancel_tx, cancel_rx) = watch::channel(false);
            let (expired_tx, expired_rx) = watch::channel(false);
            let task =
                enforce_access_lease(outbound_tx.into(), 0, cancel_rx, expired_tx, renewal_rx);
            tokio::pin!(task);
            assert!(
                task.as_mut().now_or_never().is_none(),
                "park on the old deadline"
            );
            tokio::time::advance(Duration::from_millis(if timely { 500 } else { 1_000 })).await;
            let old_deadline = renewal_tx.borrow().deadline;
            assert_eq!(
                ConnectionAccessLease::publish(
                    &renewal_tx,
                    ConnectionAccessLease::new(principal.clone(), Duration::from_secs(60)),
                ),
                timely
            );
            assert_eq!(
                renewal_tx.borrow().deadline,
                old_deadline,
                "same credential cannot move expiry"
            );
            principal.access_expires_at_unix += 60;
            let accepted = ConnectionAccessLease::publish(
                &renewal_tx,
                ConnectionAccessLease::new(principal, Duration::from_secs(60)),
            );
            assert_eq!(accepted, timely);
            if timely {
                // Keep the lease future unpolled until BOTH its old timer and
                // the accepted publication are ready.
                tokio::time::advance(Duration::from_millis(500)).await;
                assert!(task.as_mut().now_or_never().is_none());
                assert!(!*expired_rx.borrow());
                cancel_tx.send(true).unwrap();
                task.await;
            } else {
                assert!(task.as_mut().now_or_never().is_some());
                assert!(*expired_rx.borrow());
            }
        }
    }

    #[tokio::test]
    async fn server_shutdown_aborts_in_flight_owned_message_task() {
        let (_termination_tx, mut termination_rx) = watch::channel(None);
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let (_expired_tx, mut expired_rx) = watch::channel(false);
        let mut writer_task = tokio::spawn(std::future::pending::<Result<()>>());
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel();

        let processing = async move {
            crate::message::message_fresh_task(async move {
                let _drop_notifier = DropNotifier(Some(dropped_tx));
                started_tx.send(()).expect("report message task start");
                std::future::pending::<()>().await;
            })
            .await
            .expect("owned message task should remain pending until shutdown");
        };
        let shutdown_task = tokio::spawn(async move {
            started_rx.await.expect("observe message task start");
            shutdown_tx.send(true).expect("signal server shutdown");
        });

        let outcome = await_message_processing(
            processing,
            &mut termination_rx,
            &mut shutdown_rx,
            &mut expired_rx,
            &mut writer_task,
        )
        .await;

        assert!(matches!(outcome, MessageProcessingOutcome::ServerShutdown));
        shutdown_task.await.expect("join shutdown signal task");
        tokio::time::timeout(Duration::from_secs(5), dropped_rx)
            .await
            .expect("owned message task should be aborted promptly")
            .expect("observe owned message future drop");
        writer_task.abort();
        let _ = writer_task.await;
    }
}
