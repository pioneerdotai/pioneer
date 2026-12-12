use super::coordinator::{CliMcpCoordinator, CliMcpCoordinatorError};
use super::grants::{CliMcpBoundGrant, CliMcpConnectionId, CliMcpGrantRef, CliMcpGrantScope};
use crate::cli_runtime::manager::CLIAgentRuntimeSessionLifecycle;
use crate::cli_runtime::session_instance::CliSessionInstanceId;
use async_trait::async_trait;
use pioneer_cli_mcp_bridge::{
    AttachRequest, BootstrapDocument, BridgeEndpoint, BridgeFrame, BridgeFrameTransport,
    BridgeFrameType, BridgeGeneration, PlatformConnection, PlatformListener, PrivateArtifactError,
    PrivateBootstrapArtifact, PrivateEndpointConfig, PrivateIpcError, PrivateSessionDirectory,
    bind_private_endpoint, create_private_session_directory,
};
use std::collections::HashMap;
#[cfg(unix)]
use std::ffi::OsStr;
use std::fmt;
#[cfg(unix)]
use std::fs;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
#[cfg(unix)]
use std::sync::Once;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::time::{Instant, sleep, timeout, timeout_at};
use tokio_util::sync::CancellationToken;

const BOOTSTRAP_CONSUME_POLL: Duration = Duration::from_millis(5);
const CONTROL_FRAME_TIMEOUT: Duration = Duration::from_millis(100);
static NEXT_SUPERVISOR_ID: AtomicU64 = AtomicU64::new(1);
#[cfg(unix)]
const PRIVATE_ENDPOINT_ROOT_PREFIX: &str = "pioneer-mcp-";
#[cfg(unix)]
static STALE_PRIVATE_ENDPOINT_ROOT_SCAVENGE: Once = Once::new();

#[cfg(unix)]
fn private_endpoint_root(_artifact_root: &Path) -> PathBuf {
    STALE_PRIVATE_ENDPOINT_ROOT_SCAVENGE.call_once(|| {
        let _ = scavenge_stale_private_endpoint_roots(
            Path::new("/tmp"),
            current_effective_uid(),
            process_is_running,
        );
    });
    let supervisor_id = NEXT_SUPERVISOR_ID.fetch_add(1, Ordering::Relaxed);
    PathBuf::from("/tmp").join(format!(
        "{PRIVATE_ENDPOINT_ROOT_PREFIX}{}-{supervisor_id}",
        std::process::id()
    ))
}

#[cfg(unix)]
fn private_endpoint_root_identity(name: &OsStr) -> Option<(u32, u64)> {
    let value = name.to_str()?.strip_prefix(PRIVATE_ENDPOINT_ROOT_PREFIX)?;
    let (pid, supervisor_id) = value.split_once('-')?;
    let pid = pid.parse::<u32>().ok().filter(|pid| *pid > 0)?;
    let supervisor_id = supervisor_id
        .parse::<u64>()
        .ok()
        .filter(|supervisor_id| *supervisor_id > 0)?;
    Some((pid, supervisor_id))
}

#[cfg(unix)]
fn current_effective_uid() -> u32 {
    // SAFETY: `geteuid` has no preconditions and does not dereference memory.
    unsafe { libc::geteuid() }
}

#[cfg(unix)]
fn process_is_running(pid: u32) -> bool {
    let Ok(pid) = libc::pid_t::try_from(pid) else {
        return true;
    };
    // SAFETY: signal 0 performs an existence/permission check and sends no
    // signal. The PID was range-checked above.
    if unsafe { libc::kill(pid, 0) } == 0 {
        return true;
    }
    matches!(
        std::io::Error::last_os_error().raw_os_error(),
        Some(libc::EPERM)
    )
}

#[cfg(unix)]
fn remove_owned_private_endpoint_root(path: &Path, owner_uid: u32) -> bool {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return true,
        Err(_) => return false,
    };
    if metadata.file_type().is_symlink()
        || !metadata.is_dir()
        || metadata.uid() != owner_uid
        || metadata.mode() & 0o077 != 0
    {
        return false;
    }
    fs::remove_dir_all(path).is_ok()
}

#[cfg(unix)]
fn scavenge_stale_private_endpoint_roots(
    temp_root: &Path,
    owner_uid: u32,
    process_is_running: impl Fn(u32) -> bool,
) -> usize {
    let Ok(entries) = fs::read_dir(temp_root) else {
        return 0;
    };
    let mut removed = 0;
    for entry in entries.flatten() {
        let Some((pid, _supervisor_id)) = private_endpoint_root_identity(&entry.file_name()) else {
            continue;
        };
        if process_is_running(pid) {
            continue;
        }
        if remove_owned_private_endpoint_root(entry.path().as_path(), owner_uid) {
            removed += 1;
        }
    }
    removed
}

#[cfg(windows)]
fn private_endpoint_root(artifact_root: &Path) -> PathBuf {
    let _ = NEXT_SUPERVISOR_ID.fetch_add(1, Ordering::Relaxed);
    artifact_root.to_path_buf()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CliMcpBridgeSessionState {
    Prepared,
    AwaitingAttach,
    Attached,
    TransportOwned,
    Revoking,
}

#[derive(Debug)]
pub(crate) enum CliMcpBridgeSupervisorError {
    ShuttingDown,
    InvalidTimeout,
    InvalidProcess,
    AlreadyExists,
    UnknownSession,
    StaleGeneration,
    InvalidTransition,
    AttachTimeout,
    UnexpectedFrame,
    BootstrapNotConsumed,
    Coordinator(CliMcpCoordinatorError),
    Artifact {
        operation: &'static str,
        error: PrivateArtifactError,
    },
    Ipc(PrivateIpcError),
    Bootstrap(pioneer_cli_mcp_bridge::BootstrapDecodeError),
    Frame(pioneer_cli_mcp_bridge::BridgeFrameError),
}

impl fmt::Display for CliMcpBridgeSupervisorError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ShuttingDown => formatter.write_str("CLI MCP bridge supervisor is shutting down"),
            Self::InvalidTimeout => formatter.write_str("CLI MCP bridge timeout must be positive"),
            Self::InvalidProcess => formatter.write_str("invalid CLI MCP provider/helper process"),
            Self::AlreadyExists => formatter.write_str("CLI MCP bridge generation already exists"),
            Self::UnknownSession => formatter.write_str("unknown CLI MCP bridge generation"),
            Self::StaleGeneration => formatter.write_str("stale CLI MCP bridge generation"),
            Self::InvalidTransition => {
                formatter.write_str("invalid CLI MCP bridge lifecycle transition")
            }
            Self::AttachTimeout => formatter.write_str("CLI MCP bridge attach timed out"),
            Self::UnexpectedFrame => formatter.write_str("unexpected CLI MCP bridge attach frame"),
            Self::BootstrapNotConsumed => {
                formatter.write_str("CLI MCP bootstrap was not consumed before readiness")
            }
            Self::Coordinator(error) => write!(formatter, "CLI MCP bridge grant failed: {error:?}"),
            Self::Artifact { error, .. } => error.fmt(formatter),
            Self::Ipc(error) => error.fmt(formatter),
            Self::Bootstrap(error) => error.fmt(formatter),
            Self::Frame(error) => error.fmt(formatter),
        }
    }
}

impl std::error::Error for CliMcpBridgeSupervisorError {}

impl From<CliMcpCoordinatorError> for CliMcpBridgeSupervisorError {
    fn from(value: CliMcpCoordinatorError) -> Self {
        Self::Coordinator(value)
    }
}

impl CliMcpBridgeSupervisorError {
    fn artifact(operation: &'static str) -> impl FnOnce(PrivateArtifactError) -> Self {
        move |error| Self::Artifact { operation, error }
    }
}

impl From<PrivateIpcError> for CliMcpBridgeSupervisorError {
    fn from(value: PrivateIpcError) -> Self {
        Self::Ipc(value)
    }
}

impl From<pioneer_cli_mcp_bridge::BootstrapDecodeError> for CliMcpBridgeSupervisorError {
    fn from(value: pioneer_cli_mcp_bridge::BootstrapDecodeError) -> Self {
        Self::Bootstrap(value)
    }
}

impl From<pioneer_cli_mcp_bridge::BridgeFrameError> for CliMcpBridgeSupervisorError {
    fn from(value: pioneer_cli_mcp_bridge::BridgeFrameError) -> Self {
        Self::Frame(value)
    }
}

pub(crate) struct CliMcpBridgeLaunch {
    process_instance: CliSessionInstanceId,
    grant_ref: CliMcpGrantRef,
    endpoint: BridgeEndpoint,
    bootstrap_path: PathBuf,
    cleanup_completed: Arc<AtomicBool>,
    #[cfg(test)]
    cancellation: CancellationToken,
}

impl fmt::Debug for CliMcpBridgeLaunch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CliMcpBridgeLaunch")
            .field("process_instance", &self.process_instance)
            .field("grant_ref", &self.grant_ref)
            .field("endpoint", &self.endpoint)
            .field("bootstrap_path", &"[REDACTED]")
            .finish()
    }
}

impl CliMcpBridgeLaunch {
    #[cfg(test)]
    pub(crate) fn process_instance(&self) -> &CliSessionInstanceId {
        &self.process_instance
    }

    pub(crate) fn grant_ref(&self) -> &CliMcpGrantRef {
        &self.grant_ref
    }

    #[cfg(test)]
    pub(crate) fn endpoint(&self) -> &BridgeEndpoint {
        &self.endpoint
    }

    pub(crate) fn bootstrap_path(&self) -> &Path {
        self.bootstrap_path.as_path()
    }

    /// Proof for this exact launch, published only after strict cleanup succeeds.
    /// Cancellation and absence from the session map are not completion.
    pub(crate) fn cleanup_confirmed(&self) -> bool {
        self.cleanup_completed.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn cancellation(&self) -> CancellationToken {
        self.cancellation.clone()
    }
}

#[derive(Debug, Clone)]
pub(crate) struct CliMcpBridgeAttachment {
    pub(crate) process_instance: CliSessionInstanceId,
    pub(crate) bound_grant: CliMcpBoundGrant,
}

struct CliMcpBridgeSession {
    process_instance: CliSessionInstanceId,
    scope: CliMcpGrantScope,
    grant_ref: CliMcpGrantRef,
    state: CliMcpBridgeSessionState,
    provider_process_id: Option<u32>,
    listener: Option<PlatformListener>,
    connection: Option<PlatformConnection>,
    bound_grant: Option<CliMcpBoundGrant>,
    bootstrap: Option<PrivateBootstrapArtifact>,
    bootstrap_directory: Option<PrivateSessionDirectory>,
    endpoint_directory: Option<PrivateSessionDirectory>,
    cancellation: CancellationToken,
    cleanup_completed: Arc<AtomicBool>,
    cleanup: Option<Arc<Mutex<CliMcpBridgeCleanup>>>,
}
// Cleanup resources stay in the same supervisor session entry across awaits.
struct CliMcpBridgeCleanup {
    connection: Option<PlatformConnection>,
    listener: Option<PlatformListener>,
    bootstrap: Option<PrivateBootstrapArtifact>,
    bootstrap_directory: Option<PrivateSessionDirectory>,
    endpoint_directory: Option<PrivateSessionDirectory>,
    grant_ref: CliMcpGrantRef,
    grant_revoked: bool,
    finished: bool,
}

pub(crate) struct CliMcpBridgeSupervisor {
    artifact_root: PathBuf,
    endpoint_root: PathBuf,
    coordinator: Arc<CliMcpCoordinator>,
    prepare_lock: Mutex<()>,
    sessions: Mutex<HashMap<CliSessionInstanceId, CliMcpBridgeSession>>,
    issuing_stopped: AtomicBool,
}

impl CliMcpBridgeSupervisor {
    pub(crate) fn new(artifact_root: PathBuf) -> Arc<Self> {
        let endpoint_root = private_endpoint_root(artifact_root.as_path());
        Arc::new(Self {
            artifact_root,
            endpoint_root,
            coordinator: Arc::new(CliMcpCoordinator::default()),
            prepare_lock: Mutex::new(()),
            sessions: Mutex::new(HashMap::new()),
            issuing_stopped: AtomicBool::new(false),
        })
    }

    pub(crate) fn coordinator(&self) -> Arc<CliMcpCoordinator> {
        self.coordinator.clone()
    }

    pub(crate) async fn prepare(
        &self,
        scope: CliMcpGrantScope,
        expires_at_unix_ms: u64,
    ) -> Result<CliMcpBridgeLaunch, CliMcpBridgeSupervisorError> {
        self.prepare_at(scope, expires_at_unix_ms, self.artifact_root.as_path())
            .await
    }

    /// Prepare an exact bridge generation beneath a provider generation's
    /// private overlay instead of the supervisor-wide fallback root.
    pub(crate) async fn prepare_in_overlay(
        &self,
        scope: CliMcpGrantScope,
        expires_at_unix_ms: u64,
        overlay_bootstrap_root: &Path,
    ) -> Result<CliMcpBridgeLaunch, CliMcpBridgeSupervisorError> {
        self.prepare_at(scope, expires_at_unix_ms, overlay_bootstrap_root)
            .await
    }

    async fn prepare_at(
        &self,
        scope: CliMcpGrantScope,
        expires_at_unix_ms: u64,
        artifact_root: &Path,
    ) -> Result<CliMcpBridgeLaunch, CliMcpBridgeSupervisorError> {
        let _prepare_guard = self.prepare_lock.lock().await;
        if self.issuing_stopped.load(Ordering::Acquire) {
            return Err(CliMcpBridgeSupervisorError::ShuttingDown);
        }
        let process_instance = scope.process_instance.clone();
        let replaced = {
            let sessions = self.sessions.lock().await;
            if sessions.contains_key(&process_instance) {
                return Err(CliMcpBridgeSupervisorError::AlreadyExists);
            }
            sessions
                .keys()
                .filter(|candidate| {
                    candidate.key() == process_instance.key() && **candidate != process_instance
                })
                .cloned()
                .collect::<Vec<_>>()
        };
        for stale in replaced {
            if let Err(error) = self.revoke_session_result(&stale).await {
                tracing::warn!(error = %error, "CLI MCP cleanup retained");
            }
        }

        let issued = self
            .coordinator
            .issue_grant(scope.clone(), expires_at_unix_ms)
            .await?;
        let grant_ref = issued.grant_ref();
        let generation = BridgeGeneration::new(process_instance.generation())?;
        let mut endpoint_directory = match create_private_session_directory(
            self.endpoint_root.as_path(),
            &issued.bridge_session_id,
            generation,
        )
        .map_err(CliMcpBridgeSupervisorError::artifact(
            "create_mcp_endpoint_directory",
        )) {
            Ok(directory) => directory,
            Err(error) => {
                let _ = self.coordinator.revoke_grant(&grant_ref).await;
                return Err(error);
            }
        };
        let mut bootstrap_directory = if self.endpoint_root == artifact_root {
            None
        } else {
            match create_private_session_directory(
                artifact_root,
                &issued.bridge_session_id,
                generation,
            )
            .map_err(CliMcpBridgeSupervisorError::artifact(
                "create_mcp_bootstrap_directory",
            )) {
                Ok(directory) => Some(directory),
                Err(error) => {
                    let _ = self.coordinator.revoke_grant(&grant_ref).await;
                    let _ = endpoint_directory.cleanup();
                    return Err(error);
                }
            }
        };
        let endpoint_config = PrivateEndpointConfig {
            managed_directory: endpoint_directory.path().to_path_buf(),
            session_id: issued.bridge_session_id.clone(),
            generation,
            expected_peer_pid: None,
        };
        let listener = match bind_private_endpoint(&endpoint_config) {
            Ok(listener) => listener,
            Err(error) => {
                let _ = self.coordinator.revoke_grant(&grant_ref).await;
                if let Some(directory) = bootstrap_directory.as_mut() {
                    let _ = directory.cleanup();
                }
                let _ = endpoint_directory.cleanup();
                return Err(error.into());
            }
        };
        let document = BootstrapDocument {
            session_id: issued.bridge_session_id,
            generation,
            endpoint: listener.endpoint().clone(),
            nonce: issued.nonce,
            expires_at_unix_ms: issued.expires_at_unix_ms,
        };
        let bootstrap_owner = bootstrap_directory.as_ref().unwrap_or(&endpoint_directory);
        let bootstrap = match bootstrap_owner
            .write_bootstrap(&document)
            .map_err(CliMcpBridgeSupervisorError::artifact("write_mcp_bootstrap"))
        {
            Ok(bootstrap) => bootstrap,
            Err(error) => {
                drop(listener);
                let _ = self.coordinator.revoke_grant(&grant_ref).await;
                if let Some(directory) = bootstrap_directory.as_mut() {
                    let _ = directory.cleanup();
                }
                let _ = endpoint_directory.cleanup();
                return Err(error);
            }
        };
        let endpoint = document.endpoint;
        let bootstrap_path = bootstrap.path().to_path_buf();
        let cancellation = CancellationToken::new();
        let cleanup_completed = Arc::new(AtomicBool::new(false));
        #[cfg(test)]
        let launch_cancellation = cancellation.clone();
        let session = CliMcpBridgeSession {
            process_instance: process_instance.clone(),
            scope,
            grant_ref: grant_ref.clone(),
            state: CliMcpBridgeSessionState::Prepared,
            provider_process_id: None,
            listener: Some(listener),
            connection: None,
            bound_grant: None,
            bootstrap: Some(bootstrap),
            bootstrap_directory,
            endpoint_directory: Some(endpoint_directory),
            cancellation,
            cleanup_completed: cleanup_completed.clone(),
            cleanup: None,
        };
        let mut sessions = self.sessions.lock().await;
        if self.issuing_stopped.load(Ordering::Acquire)
            || sessions.insert(process_instance.clone(), session).is_some()
        {
            drop(sessions);
            let _ = self.coordinator.revoke_grant(&grant_ref).await;
            if let Err(error) = self.revoke_session_result(&process_instance).await {
                tracing::warn!(error = %error, "CLI MCP cleanup retained");
            }
            return Err(CliMcpBridgeSupervisorError::ShuttingDown);
        }
        Ok(CliMcpBridgeLaunch {
            process_instance,
            grant_ref,
            endpoint,
            bootstrap_path,
            cleanup_completed,
            #[cfg(test)]
            cancellation: launch_cancellation,
        })
    }

    pub(crate) async fn associate_provider_process(
        &self,
        process_instance: &CliSessionInstanceId,
        provider_process_id: u32,
        expected_helper_process_id: Option<u32>,
    ) -> Result<(), CliMcpBridgeSupervisorError> {
        if provider_process_id == 0 || expected_helper_process_id == Some(0) {
            return Err(CliMcpBridgeSupervisorError::InvalidProcess);
        }
        let mut sessions = self.sessions.lock().await;
        let session = sessions
            .get_mut(process_instance)
            .ok_or(CliMcpBridgeSupervisorError::UnknownSession)?;
        if session.process_instance != *process_instance
            || session.state != CliMcpBridgeSessionState::Prepared
        {
            return Err(CliMcpBridgeSupervisorError::InvalidTransition);
        }
        if let Some(helper_process_id) = expected_helper_process_id {
            session
                .listener
                .as_mut()
                .ok_or(CliMcpBridgeSupervisorError::InvalidTransition)?
                .set_expected_peer_pid(helper_process_id);
        }
        session.provider_process_id = Some(provider_process_id);
        Ok(())
    }

    pub(crate) async fn await_attach(
        &self,
        process_instance: &CliSessionInstanceId,
        attach_timeout: Duration,
    ) -> Result<CliMcpBridgeAttachment, CliMcpBridgeSupervisorError> {
        self.await_attach_until(process_instance, attach_timeout, None)
            .await?
            .ok_or(CliMcpBridgeSupervisorError::AttachTimeout)
    }

    /// The caller can stop waiting for an optional server only until the
    /// first peer connects. Once connected, all handshake checks are required.
    /// On None the caller still owns the grant and must retire it.
    pub(crate) async fn await_attach_until(
        &self,
        process_instance: &CliSessionInstanceId,
        attach_timeout: Duration,
        stop_waiting: Option<&CancellationToken>,
    ) -> Result<Option<CliMcpBridgeAttachment>, CliMcpBridgeSupervisorError> {
        if attach_timeout.is_zero() {
            return Err(CliMcpBridgeSupervisorError::InvalidTimeout);
        }
        let deadline = Instant::now() + attach_timeout;
        let (mut listener, scope) = {
            let mut sessions = self.sessions.lock().await;
            let session = sessions
                .get_mut(process_instance)
                .ok_or(CliMcpBridgeSupervisorError::UnknownSession)?;
            if session.state != CliMcpBridgeSessionState::Prepared
                || session.provider_process_id.is_none()
            {
                return Err(CliMcpBridgeSupervisorError::InvalidTransition);
            }
            session.state = CliMcpBridgeSessionState::AwaitingAttach;
            (
                session
                    .listener
                    .take()
                    .ok_or(CliMcpBridgeSupervisorError::InvalidTransition)?,
                session.scope.clone(),
            )
        };

        let outcome = async {
            let mut connection = tokio::select! {
                biased;
                result = timeout_at(deadline, listener.accept()) => {
                    match result {
                        Err(_) if stop_waiting.is_some() => return Ok(None),
                        Err(_) => return Err(CliMcpBridgeSupervisorError::AttachTimeout),
                        Ok(peer) => peer?,
                    }
                }
                () = async {
                    if let Some(stop) = stop_waiting { stop.cancelled().await; }
                }, if stop_waiting.is_some() => return Ok(None),
            };
            let frame = timeout_at(deadline, connection.receive_frame())
                .await
                .map_err(|_| CliMcpBridgeSupervisorError::AttachTimeout)??
                .ok_or(CliMcpBridgeSupervisorError::UnexpectedFrame)?;
            if frame.frame_type() != BridgeFrameType::Attach {
                return Err(CliMcpBridgeSupervisorError::UnexpectedFrame);
            }
            let request = AttachRequest::decode(frame.payload())?;
            let bound = match self
                .coordinator
                .attach(&request, &scope, CliMcpConnectionId::random())
                .await
            {
                Ok(bound) => bound,
                Err(error) => {
                    let reject = BridgeFrame::new(BridgeFrameType::Error, Vec::new())?;
                    let _ = connection.send_frame(&reject).await;
                    return Err(error.into());
                }
            };
            let accepted = BridgeFrame::new(BridgeFrameType::Result, Vec::new())?;
            connection.send_frame(&accepted).await?;
            loop {
                let consumed = {
                    let sessions = self.sessions.lock().await;
                    let session = sessions
                        .get(process_instance)
                        .ok_or(CliMcpBridgeSupervisorError::UnknownSession)?;
                    session
                        .bootstrap
                        .as_ref()
                        .ok_or(CliMcpBridgeSupervisorError::InvalidTransition)?
                        .is_consumed()
                        .map_err(CliMcpBridgeSupervisorError::artifact(
                            "check_mcp_bootstrap_consumption",
                        ))?
                };
                if consumed {
                    break;
                }
                if Instant::now() >= deadline {
                    return Err(CliMcpBridgeSupervisorError::BootstrapNotConsumed);
                }
                sleep(BOOTSTRAP_CONSUME_POLL).await;
            }
            Ok(Some((connection, bound)))
        }
        .await;
        drop(listener);

        let (connection, bound_grant) = match outcome {
            Ok(Some(attached)) => attached,
            Ok(None) => return Ok(None),
            Err(error) => {
                if let Err(error) = self.revoke_session_result(process_instance).await {
                    tracing::warn!(error = %error, "CLI MCP cleanup retained");
                }
                return Err(error);
            }
        };
        let mut sessions = self.sessions.lock().await;
        let session = sessions
            .get_mut(process_instance)
            .ok_or(CliMcpBridgeSupervisorError::UnknownSession)?;
        if session.state != CliMcpBridgeSessionState::AwaitingAttach {
            drop(sessions);
            if let Err(error) = self.revoke_session_result(process_instance).await {
                tracing::warn!(error = %error, "CLI MCP cleanup retained");
            }
            return Err(CliMcpBridgeSupervisorError::StaleGeneration);
        }
        session.connection = Some(connection);
        session.bound_grant = Some(bound_grant.clone());
        session.state = CliMcpBridgeSessionState::Attached;
        Ok(Some(CliMcpBridgeAttachment {
            process_instance: process_instance.clone(),
            bound_grant,
        }))
    }

    pub(crate) async fn take_transport(
        self: &Arc<Self>,
        process_instance: &CliSessionInstanceId,
    ) -> Result<CliMcpBridgeTransport, CliMcpBridgeSupervisorError> {
        let mut sessions = self.sessions.lock().await;
        let session = sessions
            .get_mut(process_instance)
            .ok_or(CliMcpBridgeSupervisorError::UnknownSession)?;
        if session.state != CliMcpBridgeSessionState::Attached {
            return Err(CliMcpBridgeSupervisorError::InvalidTransition);
        }
        let connection = session
            .connection
            .take()
            .ok_or(CliMcpBridgeSupervisorError::InvalidTransition)?;
        let bound_grant = session
            .bound_grant
            .clone()
            .ok_or(CliMcpBridgeSupervisorError::InvalidTransition)?;
        session.state = CliMcpBridgeSessionState::TransportOwned;
        Ok(CliMcpBridgeTransport {
            supervisor: Arc::clone(self),
            process_instance: process_instance.clone(),
            bound_grant,
            connection: Some(connection),
            terminated: false,
        })
    }

    pub(crate) async fn cancel_session(&self, process_instance: &CliSessionInstanceId) {
        // Native server shutdown carries the normal drain. No socket send while
        // holding the session inventory lock and no artifact release here.
        if let Some(session) = self.sessions.lock().await.get(process_instance) {
            session.cancellation.cancel();
        }
    }
    pub(crate) async fn revoke_session_result(
        &self,
        process_instance: &CliSessionInstanceId,
    ) -> anyhow::Result<bool> {
        let (cleanup, cleanup_completed) = {
            let mut sessions = self.sessions.lock().await;
            let Some(session) = sessions.get_mut(process_instance) else {
                return Ok(false);
            };
            if session.state == CliMcpBridgeSessionState::TransportOwned {
                anyhow::bail!("CLI MCP facade still owns its transport");
            }
            session.cancellation.cancel();
            session.state = CliMcpBridgeSessionState::Revoking;
            let cleanup = session
                .cleanup
                .get_or_insert_with(|| {
                    Arc::new(Mutex::new(CliMcpBridgeCleanup {
                        connection: session.connection.take(),
                        listener: session.listener.take(),
                        bootstrap: session.bootstrap.take(),
                        bootstrap_directory: session.bootstrap_directory.take(),
                        endpoint_directory: session.endpoint_directory.take(),
                        grant_ref: session.grant_ref.clone(),
                        grant_revoked: false,
                        finished: false,
                    }))
                })
                .clone();
            (cleanup, session.cleanup_completed.clone())
        };
        let mut resources = cleanup.lock().await;
        if !resources.finished {
            if let Some(connection) = resources.connection.as_mut() {
                // A shutdown error retains the actual socket for a subsequent
                // strict retry. Peer EOF is handled by the existing IPC path.
                timeout(CONTROL_FRAME_TIMEOUT, connection.shutdown())
                    .await
                    .map_err(|_| anyhow::anyhow!("CLI MCP connection shutdown timed out"))??;
                resources.connection.take();
            }
            resources.listener.take();
            if !resources.grant_revoked {
                self.coordinator
                    .revoke_grant(&resources.grant_ref)
                    .await
                    .map_err(|e| anyhow::anyhow!("CLI MCP revoke failed: {e:?}"))?;
                resources.grant_revoked = true;
            }
            if let Some(bootstrap) = resources.bootstrap.as_mut() {
                bootstrap
                    .cleanup()
                    .map_err(CliMcpBridgeSupervisorError::artifact(
                        "cleanup_mcp_bootstrap_file",
                    ))?;
                resources.bootstrap.take();
            }
            if let Some(directory) = resources.bootstrap_directory.as_mut() {
                directory
                    .cleanup()
                    .map_err(CliMcpBridgeSupervisorError::artifact(
                        "cleanup_mcp_bootstrap_directory",
                    ))?;
                resources.bootstrap_directory.take();
            }
            if let Some(directory) = resources.endpoint_directory.as_mut() {
                directory
                    .cleanup()
                    .map_err(CliMcpBridgeSupervisorError::artifact(
                        "cleanup_mcp_endpoint_directory",
                    ))?;
                resources.endpoint_directory.take();
            }
            resources.finished = true;
        }
        drop(resources);
        let mut sessions = self.sessions.lock().await;
        if sessions
            .get(process_instance)
            .and_then(|session| session.cleanup.as_ref())
            .is_some_and(|current| Arc::ptr_eq(current, &cleanup))
        {
            sessions.remove(process_instance);
            cleanup_completed.store(true, Ordering::Release);
        }
        Ok(true)
    }
    pub(crate) async fn stop_issuing_and_cancel(&self) {
        self.issuing_stopped.store(true, Ordering::Release);
        let sessions = self.sessions.lock().await;
        for session in sessions.values() {
            session.cancellation.cancel();
        }
    }

    pub(crate) async fn shutdown(&self) {
        self.stop_issuing_and_cancel().await;
        let instances = self
            .sessions
            .lock()
            .await
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        for instance in instances {
            if let Err(error) = self.revoke_session_result(&instance).await {
                tracing::warn!(error = %error, "CLI MCP cleanup retained");
            }
        }
        self.coordinator.shutdown().await;
        if self.endpoint_root != self.artifact_root {
            #[cfg(unix)]
            let _ = remove_owned_private_endpoint_root(
                self.endpoint_root.as_path(),
                current_effective_uid(),
            );
            #[cfg(windows)]
            let _ = std::fs::remove_dir(self.endpoint_root.as_path());
        }
    }

    async fn return_connection(
        &self,
        process_instance: &CliSessionInstanceId,
        bound_grant: &CliMcpBoundGrant,
        connection: &mut Option<PlatformConnection>,
    ) -> Result<(), CliMcpBridgeSupervisorError> {
        let mut sessions = self.sessions.lock().await;
        let session = sessions
            .get_mut(process_instance)
            .ok_or(CliMcpBridgeSupervisorError::UnknownSession)?;
        if session.state != CliMcpBridgeSessionState::TransportOwned
            || session.connection.is_some()
            || session.bound_grant.as_ref() != Some(bound_grant)
        {
            return Err(CliMcpBridgeSupervisorError::InvalidTransition);
        }
        session.connection = connection.take();
        session.state = CliMcpBridgeSessionState::Attached;
        Ok(())
    }

    #[cfg(test)]
    pub(super) async fn state(
        &self,
        process_instance: &CliSessionInstanceId,
    ) -> Option<CliMcpBridgeSessionState> {
        self.sessions
            .lock()
            .await
            .get(process_instance)
            .map(|session| session.state)
    }
}

impl Drop for CliMcpBridgeSupervisor {
    fn drop(&mut self) {
        // Async shutdown is authoritative while the runtime is alive. This is
        // the fail-safe for early returns, test teardown, and owners that drop
        // the supervisor without calling `shutdown`: close session resources
        // synchronously before removing their short Unix endpoint root.
        let sessions = self.sessions.get_mut();
        for session in sessions.values_mut() {
            session.cancellation.cancel();
        }
        sessions.clear();
        #[cfg(unix)]
        if self.endpoint_root != self.artifact_root {
            let _ = remove_owned_private_endpoint_root(
                self.endpoint_root.as_path(),
                current_effective_uid(),
            );
        }
    }
}

pub(crate) struct CliMcpBridgeTransport {
    supervisor: Arc<CliMcpBridgeSupervisor>,
    process_instance: CliSessionInstanceId,
    bound_grant: CliMcpBoundGrant,
    connection: Option<PlatformConnection>,
    terminated: bool,
}

impl CliMcpBridgeTransport {
    pub(crate) fn bound_grant(&self) -> &CliMcpBoundGrant {
        &self.bound_grant
    }

    pub(crate) async fn receive_frame(
        &mut self,
    ) -> Result<Option<BridgeFrame>, CliMcpBridgeSupervisorError> {
        let outcome = self
            .connection
            .as_mut()
            .ok_or(CliMcpBridgeSupervisorError::InvalidTransition)?
            .receive_frame()
            .await;
        outcome.map_err(Into::into)
    }

    pub(crate) async fn send_frame(
        &mut self,
        frame: &BridgeFrame,
    ) -> Result<(), CliMcpBridgeSupervisorError> {
        let outcome = self
            .connection
            .as_mut()
            .ok_or(CliMcpBridgeSupervisorError::InvalidTransition)?
            .send_frame(frame)
            .await;
        if let Err(error) = outcome {
            return Err(error.into());
        }
        Ok(())
    }

    pub(crate) async fn retire_connection(&mut self) -> Result<(), CliMcpBridgeSupervisorError> {
        if self.terminated {
            return Ok(());
        }
        self.supervisor
            .return_connection(
                &self.process_instance,
                &self.bound_grant,
                &mut self.connection,
            )
            .await?;
        self.terminated = true;
        Ok(())
    }
}
impl Drop for CliMcpBridgeTransport {
    fn drop(&mut self) {
        if self.terminated {
            return;
        }
        // Cancellation returns the connection to the same supervisor owner.
        // Grant/artifact cleanup still waits for the owning session to join.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let supervisor = self.supervisor.clone();
            let process_instance = self.process_instance.clone();
            let bound_grant = self.bound_grant.clone();
            let mut connection = self.connection.take();
            // Capture plain resources: cancellation during runtime shutdown must
            // not drop another transport and recursively schedule this cleanup.
            runtime.spawn(async move {
                if let Err(error) = supervisor
                    .return_connection(&process_instance, &bound_grant, &mut connection)
                    .await
                {
                    tracing::warn!(error = %error, "CLI MCP connection return failed");
                }
            });
        }
    }
}

#[async_trait]
impl CLIAgentRuntimeSessionLifecycle for CliMcpBridgeSupervisor {
    async fn shutdown_started(&self) {
        self.stop_issuing_and_cancel().await;
    }

    async fn before_session_close(&self, instance: &CliSessionInstanceId) {
        self.cancel_session(instance).await;
    }

    async fn after_session_close(&self, instance: &CliSessionInstanceId) {
        if let Err(error) = self.revoke_session_result(instance).await {
            tracing::warn!(error = %error, "CLI MCP cleanup retained");
        }
    }

    async fn after_session_close_result(
        &self,
        instance: &CliSessionInstanceId,
    ) -> anyhow::Result<()> {
        self.revoke_session_result(instance).await?;
        Ok(())
    }

    async fn shutdown_finished(&self) {
        self.shutdown().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli_runtime::manager::CLIAgentRuntimeSessionKey;
    use crate::cli_runtime::mcp::grants::CliMcpManifestHash;
    use pioneer_cli_mcp_bridge::{
        BootstrapNonce, connect_private_endpoint, helper::run_hidden_helper_with_io,
    };
    use std::fs;
    #[cfg(unix)]
    use std::os::unix::fs::{PermissionsExt, symlink};
    use std::time::{SystemTime, UNIX_EPOCH};

    fn instance_for(thread_id: &str, generation: u64) -> CliSessionInstanceId {
        CliSessionInstanceId::unmanaged_for_test(
            CLIAgentRuntimeSessionKey::new("workspace", "codex", thread_id).expect("key"),
            generation,
        )
        .expect("instance")
    }

    fn instance(generation: u64) -> CliSessionInstanceId {
        instance_for("thread", generation)
    }

    fn scope(generation: u64) -> CliMcpGrantScope {
        CliMcpGrantScope::new(
            instance(generation),
            CliMcpManifestHash::new("a".repeat(64)).expect("manifest"),
        )
    }

    fn expiry() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_millis() as u64
            + 60_000
    }

    fn temporary_root() -> tempfile::TempDir {
        // Unix-domain socket paths have a small platform limit. Keep the test
        // root short so the generated, generation-scoped endpoint remains a
        // valid production-shaped path on macOS as well as Linux.
        #[cfg(unix)]
        {
            tempfile::tempdir_in("/tmp").expect("root")
        }
        #[cfg(windows)]
        {
            tempfile::tempdir().expect("root")
        }
    }

    #[cfg(unix)]
    #[test]
    fn stale_private_endpoint_scavenger_is_pid_and_ownership_bounded() {
        let root = tempfile::tempdir_in("/tmp").expect("root");
        let private_dir = |name: &str| {
            let path = root.path().join(name);
            fs::create_dir(&path).expect("create fixture directory");
            fs::set_permissions(&path, fs::Permissions::from_mode(0o700))
                .expect("secure fixture permissions");
            path
        };
        let stale_empty = private_dir("pioneer-mcp-101-1");
        let stale_nonempty = private_dir("pioneer-mcp-101-2");
        fs::write(stale_nonempty.join("orphaned.socket"), b"stale").expect("orphaned fixture");
        let live = private_dir("pioneer-mcp-202-1");
        let insecure = private_dir("pioneer-mcp-303-1");
        fs::set_permissions(&insecure, fs::Permissions::from_mode(0o755))
            .expect("insecure fixture permissions");
        let malformed = private_dir("pioneer-mcp-not-a-pid-1");
        let outside = private_dir("outside");
        let linked = root.path().join("pioneer-mcp-404-1");
        symlink(&outside, &linked).expect("symlink fixture");

        let removed =
            scavenge_stale_private_endpoint_roots(root.path(), current_effective_uid(), |pid| {
                pid == 202
            });

        assert_eq!(removed, 2);
        assert!(!stale_empty.exists());
        assert!(!stale_nonempty.exists());
        assert!(live.exists());
        assert!(insecure.exists());
        assert!(malformed.exists());
        assert!(linked.is_symlink());
        assert!(outside.exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cli_mcp_supervisor_drop_removes_endpoint_root_without_shutdown() {
        let root = temporary_root();
        let (endpoint_root, bootstrap_path) = {
            let supervisor = CliMcpBridgeSupervisor::new(root.path().join("sessions"));
            let launch = supervisor
                .prepare(scope(1), expiry())
                .await
                .expect("prepare");
            let endpoint_root = supervisor.endpoint_root.clone();
            let bootstrap_path = launch.bootstrap_path().to_path_buf();
            assert!(endpoint_root.exists());
            assert!(bootstrap_path.exists());
            (endpoint_root, bootstrap_path)
        };

        assert!(!bootstrap_path.exists());
        assert!(!endpoint_root.exists());
    }

    #[tokio::test]
    async fn optional_attach_can_end_before_a_peer_connects_and_retire_the_grant() {
        let root = temporary_root();
        let supervisor = CliMcpBridgeSupervisor::new(root.path().join("sessions"));
        let launch = supervisor.prepare(scope(1), expiry()).await.unwrap();
        supervisor
            .associate_provider_process(launch.process_instance(), std::process::id(), None)
            .await
            .unwrap();
        let stop = CancellationToken::new();
        stop.cancel();
        let attachment = supervisor
            .await_attach_until(
                launch.process_instance(),
                Duration::from_secs(1),
                Some(&stop),
            )
            .await
            .unwrap();
        assert!(attachment.is_none());
        supervisor
            .revoke_session_result(launch.process_instance())
            .await
            .unwrap();
        assert!(!launch.bootstrap_path().exists());
        assert!(launch.cleanup_confirmed());
    }

    #[tokio::test]
    async fn cli_mcp_supervisor_paused_attach_is_bounded_and_cleans_artifacts() {
        let root = temporary_root();
        let supervisor = CliMcpBridgeSupervisor::new(root.path().join("sessions"));
        let launch = supervisor
            .prepare(scope(1), expiry())
            .await
            .expect("prepare");
        supervisor
            .associate_provider_process(launch.process_instance(), std::process::id(), None)
            .await
            .expect("associate");
        assert!(matches!(
            supervisor
                .await_attach(launch.process_instance(), Duration::from_millis(10))
                .await,
            Err(CliMcpBridgeSupervisorError::AttachTimeout)
        ));
        assert!(supervisor.state(launch.process_instance()).await.is_none());
        assert!(!launch.bootstrap_path().exists());
        assert!(launch.cleanup_confirmed());
    }

    #[tokio::test]
    async fn strict_cleanup_retains_failed_directory_and_retries_same_owner() {
        let root = temporary_root();
        let supervisor = CliMcpBridgeSupervisor::new(root.path().join("sessions"));
        let launch = supervisor.prepare(scope(1), expiry()).await.unwrap();
        assert!(!launch.cleanup_confirmed());
        let directory = launch.bootstrap_path().parent().unwrap().to_path_buf();
        let blocker = directory.join("unexpected-file");
        std::fs::write(&blocker, b"cleanup failure injection").unwrap();
        assert!(
            supervisor
                .revoke_session_result(launch.process_instance())
                .await
                .is_err()
        );
        assert_eq!(
            supervisor.state(launch.process_instance()).await,
            Some(CliMcpBridgeSessionState::Revoking)
        );
        assert!(directory.exists());
        assert!(
            !launch.cleanup_confirmed(),
            "failed cleanup is not completion"
        );
        std::fs::remove_file(blocker).unwrap();
        assert!(
            supervisor
                .revoke_session_result(launch.process_instance())
                .await
                .unwrap()
        );
        assert!(supervisor.state(launch.process_instance()).await.is_none());
        assert!(!directory.exists());
        assert!(launch.cleanup_confirmed());
    }

    #[tokio::test]
    async fn cli_mcp_shutdown_revokes_prepared_generation_and_is_idempotent() {
        let root = temporary_root();
        let supervisor = CliMcpBridgeSupervisor::new(root.path().join("sessions"));
        let endpoint_root = supervisor.endpoint_root.clone();
        let launch = supervisor
            .prepare(scope(1), expiry())
            .await
            .expect("prepare");
        supervisor.shutdown().await;
        supervisor.shutdown().await;
        assert!(launch.cancellation().is_cancelled());
        assert!(!launch.bootstrap_path().exists());
        #[cfg(unix)]
        assert!(!endpoint_root.exists());
        assert!(matches!(
            supervisor.prepare(scope(2), expiry()).await,
            Err(CliMcpBridgeSupervisorError::ShuttingDown)
        ));
    }

    #[tokio::test]
    async fn cli_mcp_supervisor_stale_cleanup_cannot_remove_replacement_generation() {
        let root = temporary_root();
        let supervisor = CliMcpBridgeSupervisor::new(root.path().join("sessions"));
        let old = supervisor.prepare(scope(1), expiry()).await.expect("old");
        let replacement = supervisor
            .prepare(scope(2), expiry())
            .await
            .expect("replacement");
        assert!(old.cancellation().is_cancelled());
        assert!(!old.bootstrap_path().exists());
        assert!(replacement.bootstrap_path().exists());
        assert!(
            supervisor
                .state(replacement.process_instance())
                .await
                .is_some()
        );
    }

    #[tokio::test]
    async fn codex_mcp_overlay_bridge_artifacts_are_scoped_to_exact_overlay() {
        let root = temporary_root();
        let supervisor = CliMcpBridgeSupervisor::new(root.path().join("fallback"));
        let overlay_a = root.path().join("overlay-a/bootstrap");
        let overlay_b = root.path().join("overlay-b/bootstrap");
        let scope_a = CliMcpGrantScope::new(
            instance_for("thread-a", 1),
            CliMcpManifestHash::new("a".repeat(64)).expect("manifest A"),
        );
        let scope_b = CliMcpGrantScope::new(
            instance_for("thread-b", 1),
            CliMcpManifestHash::new("a".repeat(64)).expect("manifest B"),
        );

        let launch_a = supervisor
            .prepare_in_overlay(scope_a, expiry(), overlay_a.as_path())
            .await
            .expect("prepare overlay A");
        let launch_b = supervisor
            .prepare_in_overlay(scope_b, expiry(), overlay_b.as_path())
            .await
            .expect("prepare overlay B");

        assert!(launch_a.bootstrap_path().starts_with(overlay_a.as_path()));
        assert!(!launch_a.bootstrap_path().starts_with(overlay_b.as_path()));
        assert!(launch_b.bootstrap_path().starts_with(overlay_b.as_path()));
        assert!(!launch_b.bootstrap_path().starts_with(overlay_a.as_path()));
        assert_ne!(launch_a.bootstrap_path(), launch_b.bootstrap_path());
        assert_ne!(launch_a.endpoint(), launch_b.endpoint());
        #[cfg(unix)]
        {
            assert!(!Path::new(launch_a.endpoint().address()).starts_with(overlay_a.as_path()));
            assert!(launch_a.endpoint().address().len() <= 103);
        }

        assert!(
            supervisor
                .revoke_session_result(launch_a.process_instance())
                .await
                .unwrap()
        );
        assert!(!launch_a.bootstrap_path().exists());
        assert!(launch_b.bootstrap_path().exists());
        assert!(
            supervisor
                .revoke_session_result(launch_b.process_instance())
                .await
                .unwrap()
        );
        assert!(!launch_b.bootstrap_path().exists());
    }

    #[tokio::test]
    async fn codex_mcp_overlay_long_bootstrap_path_uses_short_private_endpoint() {
        let root = temporary_root();
        let supervisor = CliMcpBridgeSupervisor::new(root.path().join("fallback"));
        let long_overlay = root
            .path()
            .join("generation-overlays")
            .join("x".repeat(96))
            .join("bootstrap");
        let launch = supervisor
            .prepare_in_overlay(scope(1), expiry(), long_overlay.as_path())
            .await
            .expect("long overlay must not lengthen Unix endpoint");
        assert!(launch.bootstrap_path().starts_with(long_overlay.as_path()));
        #[cfg(unix)]
        {
            assert!(launch.bootstrap_path().to_string_lossy().len() > 103);
            assert!(launch.endpoint().address().len() <= 103);
            assert!(!Path::new(launch.endpoint().address()).starts_with(long_overlay.as_path()));
        }
        supervisor.shutdown().await;
        assert!(!launch.bootstrap_path().exists());
    }

    #[tokio::test]
    async fn cli_mcp_attach_wrong_nonce_is_rejected_and_generation_is_cleaned() {
        let root = temporary_root();
        let supervisor = CliMcpBridgeSupervisor::new(root.path().join("sessions"));
        let launch = supervisor
            .prepare(scope(1), expiry())
            .await
            .expect("prepare");
        supervisor
            .associate_provider_process(launch.process_instance(), std::process::id(), None)
            .await
            .expect("associate");
        let document = BootstrapDocument::decode(
            fs::read(launch.bootstrap_path())
                .expect("bootstrap")
                .as_slice(),
        )
        .expect("document");
        #[cfg(unix)]
        let managed_directory = Path::new(document.endpoint.address())
            .parent()
            .expect("endpoint session directory")
            .to_path_buf();
        #[cfg(windows)]
        let managed_directory = launch
            .bootstrap_path()
            .parent()
            .expect("session directory")
            .to_path_buf();
        let connection_config = PrivateEndpointConfig {
            managed_directory,
            session_id: document.session_id.clone(),
            generation: document.generation,
            expected_peer_pid: Some(std::process::id()),
        };
        let wrong = AttachRequest {
            session_id: document.session_id,
            generation: document.generation,
            nonce: BootstrapNonce::new([0x55; pioneer_cli_mcp_bridge::NONCE_BYTES]).expect("nonce"),
        };
        let client = async {
            let mut connection = connect_private_endpoint(&connection_config)
                .await
                .expect("connect");
            let frame = BridgeFrame::new(BridgeFrameType::Attach, wrong.encode().expect("encode"))
                .expect("frame");
            connection.send_frame(&frame).await.expect("send");
            connection.receive_frame().await.expect("response")
        };
        let (attach, response) = tokio::join!(
            supervisor.await_attach(launch.process_instance(), Duration::from_secs(1)),
            client
        );
        assert!(matches!(
            attach,
            Err(CliMcpBridgeSupervisorError::Coordinator(_))
        ));
        assert!(matches!(
            response,
            Some(frame) if frame.frame_type() == BridgeFrameType::Error
        ));
        assert!(!launch.bootstrap_path().exists());
    }

    #[tokio::test]
    async fn cli_mcp_supervisor_helper_eof_revokes_exact_attached_generation() {
        let root = temporary_root();
        let supervisor = CliMcpBridgeSupervisor::new(root.path().join("sessions"));
        let launch = supervisor
            .prepare(scope(1), expiry())
            .await
            .expect("prepare");
        supervisor
            .associate_provider_process(
                launch.process_instance(),
                std::process::id(),
                Some(std::process::id()),
            )
            .await
            .expect("associate");
        let helper = run_hidden_helper_with_io(
            launch.bootstrap_path(),
            tokio::io::empty(),
            tokio::io::sink(),
        );
        let (attached, helper_result) = tokio::join!(
            supervisor.await_attach(launch.process_instance(), Duration::from_secs(1)),
            helper
        );
        attached.expect("attach");
        helper_result.expect("helper exits on provider EOF");
        assert!(!launch.bootstrap_path().exists());

        let mut transport = supervisor
            .take_transport(launch.process_instance())
            .await
            .expect("transport");
        assert!(matches!(
            transport.receive_frame().await.expect("shutdown frame"),
            Some(frame) if frame.frame_type() == BridgeFrameType::Shutdown
        ));
        assert!(
            transport
                .receive_frame()
                .await
                .expect("helper EOF")
                .is_none()
        );
        transport
            .retire_connection()
            .await
            .expect("return exact connection");
        CLIAgentRuntimeSessionLifecycle::after_session_close_result(
            supervisor.as_ref(),
            launch.process_instance(),
        )
        .await
        .expect("join cleanup");
        assert!(launch.cancellation().is_cancelled());
        assert!(supervisor.state(launch.process_instance()).await.is_none());
    }

    #[test]
    fn cli_mcp_transport_drop_during_runtime_shutdown_does_not_reschedule_cleanup() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let root = temporary_root();
        let supervisor = CliMcpBridgeSupervisor::new(root.path().join("sessions"));
        runtime.block_on(async {
            let launch = supervisor
                .prepare(scope(1), expiry())
                .await
                .expect("prepare");
            supervisor
                .associate_provider_process(
                    launch.process_instance(),
                    std::process::id(),
                    Some(std::process::id()),
                )
                .await
                .expect("associate");
            let (attached, helper) = tokio::join!(
                supervisor.await_attach(launch.process_instance(), Duration::from_secs(1)),
                run_hidden_helper_with_io(
                    launch.bootstrap_path(),
                    tokio::io::empty(),
                    tokio::io::sink()
                ),
            );
            attached.expect("attach");
            helper.expect("helper EOF");
            let transport = supervisor
                .take_transport(launch.process_instance())
                .await
                .expect("transport");
            // No yield: shutdown cancels the queued return operation before its first poll.
            drop(transport);
        });
        drop(runtime);
        drop(supervisor);
    }

    #[tokio::test]
    async fn cli_mcp_supervisor_provider_eof_cancels_and_cleans_exact_generation() {
        let root = temporary_root();
        let supervisor = CliMcpBridgeSupervisor::new(root.path().join("sessions"));
        let launch = supervisor
            .prepare(scope(1), expiry())
            .await
            .expect("prepare");
        CLIAgentRuntimeSessionLifecycle::after_session_close(
            supervisor.as_ref(),
            launch.process_instance(),
        )
        .await;
        assert!(launch.cancellation().is_cancelled());
        assert!(!launch.bootstrap_path().exists());
        assert!(supervisor.state(launch.process_instance()).await.is_none());
    }
}

pub(crate) fn bootstrap_expiry(startup_timeout_ms: u64) -> anyhow::Result<u64> {
    use anyhow::Context as _;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .context("system clock is before Unix epoch")?
        .as_millis();
    let lifetime = u128::from(startup_timeout_ms.max(1)).saturating_add(30_000);
    u64::try_from(now.saturating_add(lifetime))
        .context("MCP bootstrap expiry exceeds supported range")
}
