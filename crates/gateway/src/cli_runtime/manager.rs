#![allow(dead_code)]
// Owns reusable CLI runtime sessions across provider kinds.

use crate::cli_runtime::continuation::{CliSessionLaunchSpec, requires_restart};
use crate::cli_runtime::mcp::supervisor::CliMcpBridgeSupervisorError;
use crate::cli_runtime::session_instance::{CliSessionGenerationAllocator, CliSessionInstanceId};
use anyhow::{Result, anyhow, bail};
use async_trait::async_trait;
use pioneer_cli_agent_runtime::codex::{
    CodexJsonlRpcClientDiagnostic, CodexJsonlRpcNotificationEvent, CodexJsonlRpcServerRequest,
};
use pioneer_cli_agent_runtime::event::RuntimeEvent;
use pioneer_cli_agent_runtime::instructions::CLIRuntimeElevatedInstructions;
use pioneer_cli_agent_runtime::process::SensitiveEnvironment;
use pioneer_cli_mcp_bridge::PrivateArtifactError;
use serde_json::Value as JsonValue;
use std::collections::HashMap;
use std::future::Future;
use std::sync::{
    Mutex as StdMutex,
    atomic::{AtomicBool, Ordering},
};
#[path = "manager_ownership.rs"]
mod ownership;
use ownership::{CLI_CALLBACK_INSTANCE, CliSessionOwner, StartupWaitGuard};
pub(crate) use ownership::{
    CLIAgentRuntimeSessionStartup, CliSessionStopOwner, CliStartupProcessCleanup,
};
use std::path::PathBuf;
use std::sync::{Arc, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, mpsc};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct CLIAgentRuntimeSessionKey {
    pub workspace_id: String,
    pub runtime_id: String,
    pub thread_id: String,
}

impl CLIAgentRuntimeSessionKey {
    pub(crate) fn new(
        workspace_id: impl Into<String>,
        runtime_id: impl Into<String>,
        thread_id: impl Into<String>,
    ) -> Result<Self> {
        let workspace_id = normalize_key_part(workspace_id.into(), "workspace_id")?;
        let runtime_id = normalize_key_part(runtime_id.into(), "runtime_id")?;
        let thread_id = normalize_key_part(thread_id.into(), "thread_id")?;
        Ok(Self {
            workspace_id,
            runtime_id,
            thread_id,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CLIAgentRuntimeThreadCompactRequest {
    pub native_thread_id: String,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CLIAgentRuntimeThreadCompactResult {
    pub native_thread_id: String,
    pub raw: Option<JsonValue>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CLIAgentRuntimeThreadNameSetRequest {
    pub native_thread_id: String,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CLIAgentRuntimeThreadNameSetResult {
    pub native_thread_id: String,
    pub raw: Option<JsonValue>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CLIAgentRuntimeThreadForkRequest {
    pub source_logical_thread_id: String,
    pub native_thread_id: String,
    pub last_turn_id: Option<String>,
    pub thread_source: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CLIAgentRuntimeThreadForkResult {
    pub native_thread_id: String,
    pub native_cwd: Option<String>,
    pub native_model: Option<String>,
    pub raw: Option<JsonValue>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CLIAgentRuntimeTurnSteerRequest {
    pub native_thread_id: String,
    pub native_turn_id: String,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CLIAgentRuntimeTurnSteerResult {
    pub native_thread_id: String,
    pub native_turn_id: String,
    pub raw: Option<JsonValue>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct CLIAgentRuntimeSessionStartOptions {
    /// Server-derived, committed selection; part of the existing reuse identity
    /// and discoverable in the same entry before the native factory is polled.
    pub plugin_selection: Option<pioneer_protocol::PluginSelectionSnapshot>,
    pub cwd: Option<PathBuf>,
    pub approval_policy: Option<String>,
    /// Stable identity of the principal, role, permission ceiling and maximum
    /// security authority allowed to share provider-side session grants.
    pub authorization_scope_fingerprint: Option<String>,
    pub app_server_args: Vec<String>,
    pub env: SensitiveEnvironment,
    /// Exact selected Claude skill installations in canonical install-name order.
    /// Application order is delivered separately in turn instructions. Claude
    /// receives these as generation-scoped managed plugins; the shared user settings source is
    /// never enabled for skill discovery.
    pub selected_skills: Vec<super::skills::CliRuntimeSelectedSkill>,
    pub elevated_instructions: Option<CLIRuntimeElevatedInstructions>,
}

pub(crate) struct CLIAgentRuntimeCodexEventReceivers {
    pub process_instance: CliSessionInstanceId,
    pub notifications:
        mpsc::Receiver<pioneer_observability::work::WorkItem<CodexJsonlRpcNotificationEvent>>,
    pub server_requests: mpsc::Receiver<CodexJsonlRpcServerRequest>,
    pub diagnostics: mpsc::Receiver<CodexJsonlRpcClientDiagnostic>,
}

pub(crate) struct CLIAgentRuntimeEventReceivers {
    pub process_instance: CliSessionInstanceId,
    pub runtime_kind: String,
    pub events: mpsc::Receiver<pioneer_observability::work::WorkItem<RuntimeEvent>>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CLIAgentRuntimeThreadOpenParams {
    pub cwd: String,
    pub model: Option<String>,
    pub approval_policy: Option<String>,
    pub sandbox: Option<JsonValue>,
    pub permissions: Option<String>,
    pub service_tier: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CLIAgentRuntimeThreadOpenSnapshot {
    pub native_thread_id: String,
    pub cwd: Option<String>,
    pub model: Option<String>,
    pub raw: JsonValue,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CLIAgentRuntimeTurnStartParams {
    pub native_thread_id: String,
    pub input: JsonValue,
    pub cwd: Option<String>,
    pub model: Option<String>,
    pub approval_policy: Option<String>,
    pub sandbox: Option<JsonValue>,
    pub permissions: Option<String>,
    pub effort: Option<String>,
    pub personality: Option<String>,
    pub summary: Option<String>,
    pub elevated_instructions: CLIRuntimeElevatedInstructions,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CLIAgentRuntimeTurnStartSnapshot {
    pub native_thread_id: String,
    pub native_turn_id: String,
    pub raw: JsonValue,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CLIAgentRuntimeMcpTurnMetadata {
    pub adapter_kind: String,
    pub manifest_hash: String,
    pub projection_fingerprint: String,
    pub provider_contract_fingerprint: String,
    pub isolation_contract_fingerprint: String,
    pub session_generation: u64,
    pub projection_activation_generation: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CLIAgentRuntimeNativeMcpApprovalRequest {
    pub native_thread_id: String,
    pub native_turn_id: String,
    pub native_item_id: String,
    pub requested_permissions: JsonValue,
}

pub(crate) use pioneer_runtime_events::ExecutionTurnStatus as CLIAgentRuntimeObservedTurnStatus;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CLIAgentRuntimeTurnLivenessProbe {
    /// The provider confirms that the native thread currently owns a live
    /// Turn. No history hydration is required.
    ConfirmedActive,
    /// The provider is not currently active, so the bound Turn must be read
    /// from its authoritative terminal snapshot.
    SnapshotRequired,
    /// The provider cannot currently establish either condition.
    Unavailable,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CLIAgentRuntimeTurnObservation {
    pub status: CLIAgentRuntimeObservedTurnStatus,
    pub message: Option<String>,
    /// Canonical runtime events reconstructed from an authoritative snapshot.
    /// They are replayed before a repaired terminal lifecycle event.
    pub reconciliation_events: Vec<RuntimeEvent>,
}

#[async_trait]
pub(crate) trait CLIAgentRuntimeSession: Send + Sync {
    async fn close(&self) -> Result<()>;
    /// Separate native drain from root cleanup so Gateway callbacks drain first.
    async fn stop_and_wait(&self) -> Result<()> {
        self.close().await
    }
    async fn cleanup_after_stop(&self) -> Result<()> {
        Ok(())
    }

    async fn owns_open_thread(&self, _id: &str) -> bool {
        false
    }

    /// A provider may close its generation after an uncertain dispatch. Other
    /// adapters retain their existing reuse semantics.
    fn is_usable(&self) -> bool {
        true
    }

    /// Provider-specific barrier used only for a launch-contract replacement.
    /// The cached generation remains published when this fails.
    async fn prepare_for_replacement(&self) -> Result<()> {
        Ok(())
    }

    async fn validate_replacement_launch(&self, _launch: &CliSessionLaunchSpec) -> Result<()> {
        Ok(())
    }

    /// Confirm the provider continuity checkpoint after the old process has
    /// closed but before its generation is revoked and a replacement starts.
    async fn confirm_replacement_checkpoint(&self) -> Result<()> {
        Ok(())
    }

    fn take_codex_event_receivers(&self) -> Option<CLIAgentRuntimeCodexEventReceivers> {
        None
    }

    fn take_event_receivers(&self) -> Option<CLIAgentRuntimeEventReceivers> {
        None
    }

    fn supports_thread_name_sync(&self) -> bool {
        false
    }

    async fn start_thread(
        &self,
        params: CLIAgentRuntimeThreadOpenParams,
        timeout: Duration,
    ) -> Result<CLIAgentRuntimeThreadOpenSnapshot> {
        let _ = (params, timeout);
        bail!("CLI runtime session does not support thread start");
    }

    async fn resume_thread(
        &self,
        native_thread_id: &str,
        params: CLIAgentRuntimeThreadOpenParams,
        timeout: Duration,
    ) -> Result<CLIAgentRuntimeThreadOpenSnapshot> {
        let _ = (native_thread_id, params, timeout);
        bail!("CLI runtime session does not support thread resume");
    }

    /// Reattach an initial Task prompt whose provider submission may already
    /// exist. The exact ID must survive any native resume cleanup.
    async fn resume_thread_preserving_deferred_turn(
        &self,
        _native_thread_id: &str,
        _params: CLIAgentRuntimeThreadOpenParams,
        _timeout: Duration,
        _native_turn_id: &str,
    ) -> Result<CLIAgentRuntimeThreadOpenSnapshot> {
        bail!("CLI runtime session does not support resuming a deferred turn");
    }

    async fn start_turn(
        &self,
        params: CLIAgentRuntimeTurnStartParams,
        timeout: Duration,
    ) -> Result<CLIAgentRuntimeTurnStartSnapshot> {
        let _ = (params, timeout);
        bail!("CLI runtime session does not support turn start");
    }

    fn defers_turn_until_mcp_activation(&self) -> bool {
        false
    }

    async fn prepare_deferred_turn(
        &self,
        _params: CLIAgentRuntimeTurnStartParams,
        _timeout: Duration,
        _native_turn_id: &str,
    ) -> Result<CLIAgentRuntimeTurnStartSnapshot> {
        bail!("CLI runtime session does not support deferred turn preparation");
    }

    async fn activate_deferred_turn(
        &self,
        _pioneer_turn_id: &str,
        _native_thread_id: &str,
        _native_turn_id: &str,
        _before_send: futures_util::future::BoxFuture<'_, Result<bool>>,
    ) -> Result<bool> {
        bail!("CLI runtime session does not support deferred turn dispatch");
    }

    async fn has_deferred_turn_submission(
        &self,
        _native_thread_id: &str,
        _native_turn_id: &str,
    ) -> Result<bool> {
        Ok(false)
    }

    /// Positive evidence for a request whose acknowledgement was lost.
    /// Missing history never authorizes resending the request.
    async fn find_initial_task_native_turn(
        &self,
        _native_thread_id: &str,
        _run_id: &str,
        _frozen_input: &JsonValue,
    ) -> Result<Option<String>> {
        Ok(None)
    }

    async fn prepare_mcp_turn(
        &self,
        _pioneer_thread_id: &str,
        _pioneer_turn_id: &str,
    ) -> Result<Option<CLIAgentRuntimeMcpTurnMetadata>> {
        Ok(None)
    }

    async fn activate_mcp_turn(
        &self,
        _pioneer_turn_id: &str,
        _native_thread_id: &str,
        _native_turn_id: &str,
    ) -> Result<()> {
        Ok(())
    }

    async fn retarget_mcp_turn(
        &self,
        _pioneer_turn_id: &str,
        _native_thread_id: &str,
        _native_turn_id: &str,
    ) -> Result<()> {
        Ok(())
    }

    async fn terminal_mcp_turn(&self, _pioneer_turn_id: &str) -> Result<()> {
        Ok(())
    }

    async fn reset_native_thread_goal(&self, _native_thread_id: &str) -> Result<()> {
        Ok(())
    }

    async fn clear_native_thread_goal(&self, _native_thread_id: &str) -> Result<()> {
        Ok(())
    }

    async fn native_mcp_approval_response(
        &self,
        _request: CLIAgentRuntimeNativeMcpApprovalRequest,
    ) -> Result<Option<JsonValue>> {
        Ok(None)
    }

    async fn mcp_permission_fallback_count(&self) -> Result<usize> {
        Ok(0)
    }

    fn enrich_runtime_event(&self, _event: &mut RuntimeEvent) -> Result<()> {
        Ok(())
    }

    async fn respond_to_request(
        &self,
        native_request_id: JsonValue,
        response: JsonValue,
    ) -> Result<()> {
        let _ = (native_request_id, response);
        bail!("CLI runtime session does not support server request responses");
    }

    async fn fail_request(
        &self,
        native_request_id: JsonValue,
        code: i64,
        message: String,
        data: Option<JsonValue>,
    ) -> Result<()> {
        let _ = (native_request_id, code, message, data);
        bail!("CLI runtime session does not support server request error responses");
    }

    async fn interrupt_turn(
        &self,
        native_thread_id: Option<&str>,
        native_turn_id: Option<&str>,
    ) -> Result<()> {
        let _ = (native_thread_id, native_turn_id);
        bail!("CLI runtime session does not support turn interrupt");
    }

    async fn probe_turn_liveness(
        &self,
        _native_thread_id: &str,
        _native_turn_id: &str,
    ) -> Result<CLIAgentRuntimeTurnLivenessProbe> {
        Ok(CLIAgentRuntimeTurnLivenessProbe::SnapshotRequired)
    }

    async fn load_turn_snapshot(
        &self,
        native_thread_id: &str,
        native_turn_id: &str,
    ) -> Result<Option<CLIAgentRuntimeTurnObservation>> {
        let _ = (native_thread_id, native_turn_id);
        Ok(None)
    }

    async fn thread_compact(
        &self,
        request: CLIAgentRuntimeThreadCompactRequest,
    ) -> Result<CLIAgentRuntimeThreadCompactResult> {
        let _ = request;
        bail!("CLI runtime session does not support thread compaction");
    }

    async fn set_thread_name(
        &self,
        request: CLIAgentRuntimeThreadNameSetRequest,
    ) -> Result<CLIAgentRuntimeThreadNameSetResult> {
        let _ = request;
        bail!("CLI runtime session does not support thread name sync");
    }

    async fn fork_thread(
        &self,
        request: CLIAgentRuntimeThreadForkRequest,
    ) -> Result<CLIAgentRuntimeThreadForkResult> {
        let _ = request;
        bail!("CLI runtime session does not support thread fork");
    }

    async fn find_marked_fork(
        &self,
        _source_thread_id: &str,
        _boundary_turn_id: &str,
        _marker: &str,
    ) -> Result<Option<CLIAgentRuntimeThreadForkResult>> {
        bail!("CLI runtime session does not support fork reconciliation");
    }

    async fn steer_turn(
        &self,
        request: CLIAgentRuntimeTurnSteerRequest,
    ) -> Result<CLIAgentRuntimeTurnSteerResult> {
        let _ = request;
        bail!("CLI runtime session does not support turn steering");
    }
}

#[async_trait]
pub(crate) trait CLIAgentRuntimeSessionFactory: Send + Sync {
    async fn start_session_with_launch_spec(
        &self,
        instance: &CliSessionInstanceId,
        launch_spec: &CliSessionLaunchSpec,
        startup: &CLIAgentRuntimeSessionStartup,
    ) -> Result<Arc<dyn CLIAgentRuntimeSession>>;
}

/// Exact-generation lifecycle hooks for resources that surround a provider
/// process (for example the private CLI MCP bridge). Hooks never perform
/// logical-key lookup and are called outside the manager's session locks.
#[async_trait]
pub(crate) trait CLIAgentRuntimeSessionLifecycle: Send + Sync {
    async fn shutdown_started(&self) {}

    async fn before_session_close(&self, _instance: &CliSessionInstanceId) {}

    async fn after_session_close(&self, _instance: &CliSessionInstanceId) {}

    async fn after_session_close_result(&self, instance: &CliSessionInstanceId) -> Result<()> {
        self.after_session_close(instance).await;
        Ok(())
    }
    async fn shutdown_finished(&self) {}
}

struct NoopCLIAgentRuntimeSessionLifecycle;

#[async_trait]
impl CLIAgentRuntimeSessionLifecycle for NoopCLIAgentRuntimeSessionLifecycle {}

#[derive(Clone)]
pub(crate) struct CLIAgentRuntimeSessionHandle {
    instance: CliSessionInstanceId,
    session: Arc<dyn CLIAgentRuntimeSession>,
    // The cache owns one reference. Every issued handle pins this generation
    // against idle eviction, including management-only operations without a Turn.
    last_used_at: Arc<StdMutex<Instant>>,
}

impl Drop for CLIAgentRuntimeSessionHandle {
    fn drop(&mut self) {
        if let Ok(mut last_used_at) = self.last_used_at.lock() {
            *last_used_at = Instant::now();
        }
    }
}

impl CLIAgentRuntimeSessionHandle {
    pub(crate) fn key(&self) -> &CLIAgentRuntimeSessionKey {
        self.instance.key()
    }

    pub(crate) fn instance(&self) -> &CliSessionInstanceId {
        &self.instance
    }

    /// Keep this handle alive through operations on the returned process route.
    /// Long-lived event pumps retain only the raw route; each request pins its
    /// exact generation separately so idle pumps do not prevent eviction.
    pub(crate) fn session(&self) -> Arc<dyn CLIAgentRuntimeSession> {
        self.session.clone()
    }

    #[cfg(test)]
    fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.session, &other.session)
    }
}

/// A response route captured from the exact native process that emitted a
/// machine request. It must never be reconstructed through a logical-key
/// lookup because that key may already point at a replacement generation.
#[derive(Clone)]
pub(crate) struct CLIAgentRuntimeMachineRequestResponder {
    instance: CliSessionInstanceId,
    native_request_id: JsonValue,
    session: Arc<dyn CLIAgentRuntimeSession>,
    _session_use: Option<CLIAgentRuntimeSessionHandle>,
}

impl std::fmt::Debug for CLIAgentRuntimeMachineRequestResponder {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CLIAgentRuntimeMachineRequestResponder")
            .field("instance", &self.instance)
            .field("native_request_id", &self.native_request_id)
            .finish_non_exhaustive()
    }
}

impl CLIAgentRuntimeMachineRequestResponder {
    /// Origin-bound rejection for an already stale process. Current response
    /// lanes must use from_handle to retain their idle-use pin.
    pub(crate) fn new(
        instance: CliSessionInstanceId,
        native_request_id: JsonValue,
        session: Arc<dyn CLIAgentRuntimeSession>,
    ) -> Self {
        Self {
            instance,
            native_request_id,
            session,
            _session_use: None,
        }
    }

    pub(crate) fn from_handle(
        handle: CLIAgentRuntimeSessionHandle,
        native_request_id: JsonValue,
    ) -> Self {
        Self {
            instance: handle.instance().clone(),
            native_request_id,
            session: handle.session(),
            _session_use: Some(handle),
        }
    }

    pub(crate) fn instance(&self) -> &CliSessionInstanceId {
        &self.instance
    }

    pub(crate) fn native_request_id(&self) -> &JsonValue {
        &self.native_request_id
    }

    pub(crate) fn session(&self) -> Arc<dyn CLIAgentRuntimeSession> {
        self.session.clone()
    }

    pub(crate) async fn respond(&self, response: JsonValue) -> Result<()> {
        self.session
            .respond_to_request(self.native_request_id.clone(), response)
            .await
    }

    pub(crate) async fn fail(
        &self,
        code: i64,
        message: impl Into<String>,
        data: Option<JsonValue>,
    ) -> Result<()> {
        self.session
            .fail_request(self.native_request_id.clone(), code, message.into(), data)
            .await
    }
}

#[derive(Clone)]
struct CLIAgentRuntimeCachedSession {
    // Only this generation's metadata commits and retirement share this gate.
    metadata_commit: Arc<Mutex<()>>,
    // Pump diagnostics must distinguish deliberate idle retirement from loss
    // of a live transport, even after this cache entry has been removed.
    idle_retirement: CancellationToken,
    instance: CliSessionInstanceId,
    owner: Arc<CliSessionOwner>,
    launch_spec: CliSessionLaunchSpec,
    started_at_ms: u64,
    last_used_at: Arc<StdMutex<Instant>>,
}
impl CLIAgentRuntimeCachedSession {
    fn handle(&self) -> Option<CLIAgentRuntimeSessionHandle> {
        if !self.owner.ready.load(Ordering::Acquire) || self.owner.closing.load(Ordering::Acquire) {
            return None;
        }
        Some(CLIAgentRuntimeSessionHandle {
            instance: self.instance.clone(),
            session: self.owner.startup.session()?,
            last_used_at: self.last_used_at.clone(),
        })
    }

    fn is_idle_codex(&self, now: Instant, ttl: Duration) -> bool {
        self.owner.ready.load(Ordering::Acquire)
            && matches!(
                self.launch_spec.continuation,
                crate::cli_runtime::continuation::CliProviderContinuation::CodexRpcThread { .. }
            )
            && Arc::strong_count(&self.last_used_at) == 1
            && self
                .last_used_at
                .lock()
                .is_ok_and(|last_used_at| now.saturating_duration_since(*last_used_at) >= ttl)
    }
}
type SessionRegistry = StdMutex<HashMap<CLIAgentRuntimeSessionKey, CLIAgentRuntimeCachedSession>>;

/// Only a newly created process is provisional. The caller owns its rollback
/// through preparation, publication and (for deferred providers) MCP activation.
#[must_use]
pub(crate) struct PendingCliSession(Option<StartupWaitGuard>);

impl PendingCliSession {
    pub(crate) fn reused() -> Self {
        Self(None)
    }

    pub(crate) fn dispatched(&mut self) {
        if let Some(mut startup) = self.0.take() {
            startup.1 = true;
        }
    }
}

/// Tracks an unpublished process. A request can abandon the candidate at
/// any point without holding a manager lock over admission or history I/O.
#[must_use]
pub(crate) struct StartingCliSession {
    ingress: bool,
    waiter: StartupWaitGuard,
}

pub(crate) struct CLIAgentRuntimeManager {
    factory: Arc<dyn CLIAgentRuntimeSessionFactory>,
    lifecycle: Arc<dyn CLIAgentRuntimeSessionLifecycle>,
    idle_session_ttl: Duration,
    // Only synchronous map access. Never retain this guard over any await.
    sessions: Arc<SessionRegistry>,
    start_locks: Mutex<HashMap<CLIAgentRuntimeSessionKey, Weak<Mutex<()>>>>,
    generations: CliSessionGenerationAllocator,
    shutting_down: AtomicBool,
}

impl CLIAgentRuntimeManager {
    pub(crate) fn new(
        factory: Arc<dyn CLIAgentRuntimeSessionFactory>,
        idle_session_ttl: Duration,
    ) -> Result<Self> {
        Self::new_with_lifecycle(
            factory,
            idle_session_ttl,
            Arc::new(NoopCLIAgentRuntimeSessionLifecycle),
        )
    }

    pub(crate) fn new_with_lifecycle(
        factory: Arc<dyn CLIAgentRuntimeSessionFactory>,
        idle_session_ttl: Duration,
        lifecycle: Arc<dyn CLIAgentRuntimeSessionLifecycle>,
    ) -> Result<Self> {
        if idle_session_ttl.is_zero() {
            bail!("CLI runtime idle session TTL must be greater than zero");
        }
        Ok(Self {
            factory,
            lifecycle,
            idle_session_ttl,
            sessions: Arc::default(),
            shutting_down: AtomicBool::new(false),
            start_locks: Mutex::new(HashMap::new()),
            generations: CliSessionGenerationAllocator::default(),
        })
    }

    #[cfg(test)]
    pub(crate) async fn get_or_start(
        &self,
        key: CLIAgentRuntimeSessionKey,
    ) -> Result<CLIAgentRuntimeSessionHandle> {
        self.get_or_start_with_options(key, CLIAgentRuntimeSessionStartOptions::default())
            .await
    }

    #[cfg(test)]
    pub(crate) async fn get_or_start_with_options(
        &self,
        key: CLIAgentRuntimeSessionKey,
        options: CLIAgentRuntimeSessionStartOptions,
    ) -> Result<CLIAgentRuntimeSessionHandle> {
        self.get_or_start_with_launch_spec(key, CliSessionLaunchSpec::unmanaged_codex(options))
            .await
    }

    pub(crate) async fn get_or_start_with_launch_spec(
        &self,
        key: CLIAgentRuntimeSessionKey,
        launch_spec: CliSessionLaunchSpec,
    ) -> Result<CLIAgentRuntimeSessionHandle> {
        self.get_or_start_with_launch_spec_at(key, launch_spec, current_time_millis())
            .await
    }

    #[cfg(test)]
    async fn get_or_start_at(
        &self,
        key: CLIAgentRuntimeSessionKey,
        options: CLIAgentRuntimeSessionStartOptions,
        now_ms: u64,
    ) -> Result<CLIAgentRuntimeSessionHandle> {
        self.get_or_start_with_launch_spec_at(
            key,
            CliSessionLaunchSpec::unmanaged_codex(options),
            now_ms,
        )
        .await
    }

    async fn get_or_start_with_launch_spec_at(
        &self,
        key: CLIAgentRuntimeSessionKey,
        launch_spec: CliSessionLaunchSpec,
        now_ms: u64,
    ) -> Result<CLIAgentRuntimeSessionHandle> {
        let (handle, mut pending) = self.acquire_session_at(key, launch_spec, now_ms).await?;
        pending.dispatched();
        Ok(handle)
    }

    pub(crate) fn has_session_owner(&self, key: &CLIAgentRuntimeSessionKey) -> bool {
        self.sessions
            .lock()
            .expect("CLI registry poisoned")
            .contains_key(key)
    }

    /// Speculation must never evict a live process, queue behind another
    /// start, or expose an unverified process to management requests.
    pub(crate) async fn begin_turn_session(
        &self,
        key: &CLIAgentRuntimeSessionKey,
        launch_spec: CliSessionLaunchSpec,
    ) -> Result<Option<StartingCliSession>> {
        let Ok(_slot) = self.start_lock_for_key(key).await.try_lock_owned() else {
            return Ok(None);
        };
        if self.has_session_owner(key) {
            return Ok(None);
        }
        let waiter =
            self.begin_start_locked(key.clone(), launch_spec, current_time_millis(), true)?;
        Ok(Some(StartingCliSession {
            waiter,
            ingress: false,
        }))
    }

    /// The caller has authorized process creation but has not committed the
    /// turn yet. Only this private handle may bind the final execution scope.
    pub(crate) async fn begin_ingress_session(
        &self,
        key: &CLIAgentRuntimeSessionKey,
        spec: CliSessionLaunchSpec,
    ) -> Result<Option<StartingCliSession>> {
        anyhow::ensure!(
            spec.options.authorization_scope_fingerprint.is_none(),
            "ingress already bound"
        );
        let mut candidate = self.begin_turn_session(key, spec).await?;
        if let Some(session) = &mut candidate {
            session.ingress = true;
        }
        Ok(candidate)
    }

    pub(crate) async fn acquire_turn_session(
        &self,
        key: CLIAgentRuntimeSessionKey,
        launch_spec: CliSessionLaunchSpec,
        starting: Option<StartingCliSession>,
    ) -> Result<(CLIAgentRuntimeSessionHandle, PendingCliSession)> {
        if let Some(starting) = starting {
            let _slot = self.start_lock_for_key(&key).await.lock_owned().await;
            let owner = &starting.waiter.0;
            let matches = self
                .sessions
                .lock()
                .expect("CLI registry poisoned")
                .get_mut(&key)
                .is_some_and(|entry| {
                    if entry.instance != owner.instance || owner.closing.load(Ordering::Acquire) {
                        return false;
                    }
                    if !starting.ingress {
                        return entry.launch_spec == launch_spec;
                    }
                    if owner.ready.load(Ordering::Acquire)
                        || entry
                            .launch_spec
                            .options
                            .authorization_scope_fingerprint
                            .is_some()
                        || launch_spec
                            .options
                            .authorization_scope_fingerprint
                            .is_none()
                    {
                        return false;
                    }
                    // Only the admitted scope and the validation phase can
                    // change here. Require every plugin revision and child,
                    // process argument and ACP isolation key to match.
                    let mut candidate = entry.launch_spec.clone();
                    if let Some(plugins) = &mut candidate.options.plugin_selection {
                        if plugins.phase != "prepared" {
                            return false;
                        }
                        plugins.phase = "ready".into();
                    }
                    candidate.options.authorization_scope_fingerprint =
                        launch_spec.options.authorization_scope_fingerprint.clone();
                    if candidate != launch_spec {
                        return false;
                    }
                    entry.launch_spec = launch_spec.clone();
                    true
                });
            if matches {
                pioneer_observability::turn_startup::session_state(
                    pioneer_observability::turn_startup::SessionState::New,
                );
                return self.finish_start_locked(starting.waiter).await;
            }
            // A changed launch cannot inherit an old permission set, provider
            // continuation or tool inventory. Drain before admitting a retry.
            owner.close_and_wait(self.lifecycle.clone()).await?;
            self.release_stopped(owner)?;
        }
        self.acquire_session_at(key, launch_spec, current_time_millis())
            .await
    }

    async fn acquire_session_at(
        &self,
        key: CLIAgentRuntimeSessionKey,
        launch_spec: CliSessionLaunchSpec,
        now_ms: u64,
    ) -> Result<(CLIAgentRuntimeSessionHandle, PendingCliSession)> {
        if CLI_CALLBACK_INSTANCE
            .try_with(|id| id.key() == &key)
            .unwrap_or(false)
        {
            bail!("CLI callback cannot wait for acquisition of its own logical session");
        }
        let start_lock = self.start_lock_for_key(&key).await;
        let startup_wait = pioneer_observability::turn_startup::current_stage(
            pioneer_observability::turn_startup::Stage::CliSessionWait,
        );
        let _guard = start_lock.lock().await;
        drop(startup_wait);
        if self.shutting_down.load(Ordering::Acquire) {
            bail!("CLI manager is shutting down");
        }

        if let Some(handle) = self.touch_reusable_session(&key, &launch_spec).await {
            pioneer_observability::turn_startup::session_state(
                pioneer_observability::turn_startup::SessionState::Reused,
            );
            return Ok((handle, PendingCliSession::reused()));
        }
        pioneer_observability::turn_startup::session_state(
            pioneer_observability::turn_startup::SessionState::New,
        );
        if let Some(stale) = self.cached(&key) {
            let metadata = stale.metadata_commit.lock().await;
            if CLI_CALLBACK_INSTANCE
                .try_with(|id| id == &stale.instance)
                .unwrap_or(false)
            {
                stale.owner.begin_close(self.lifecycle.clone());
                bail!("CLI callback replacement requires its own drain");
            }
            if stale.owner.ready.load(Ordering::Acquire)
                && !stale.owner.closing.load(Ordering::Acquire)
            {
                validate_replacement_continuation(&stale.launch_spec, &launch_spec)?;
                let session = stale
                    .owner
                    .startup
                    .session()
                    .ok_or_else(|| anyhow!("CLI startup is unresolved"))?;
                pioneer_observability::turn_startup::session_state(
                    pioneer_observability::turn_startup::SessionState::Replaced,
                );
                session.validate_replacement_launch(&launch_spec).await?;
                session.prepare_for_replacement().await?;
                stale
                    .owner
                    .replacement_prepared
                    .store(true, Ordering::Release);
            }
            stale.owner.begin_close(self.lifecycle.clone());
            drop(metadata);
            stale.owner.close_and_wait(self.lifecycle.clone()).await?;
            if stale.owner.replacement_prepared.load(Ordering::Acquire) {
                if let Some(session) = stale.owner.startup.session() {
                    session.confirm_replacement_checkpoint().await?;
                }
            }
            self.release_stopped(&stale.owner)?;
        }

        self.start_and_publish_locked(key, launch_spec, now_ms)
            .await
    }

    /// Obtain an existing process for a management operation without ever
    /// replacing its active turn launch contract. An isolated empty process is
    /// created only when the logical key has no cached generation.
    pub(crate) async fn existing_or_start_management(
        &self,
        key: CLIAgentRuntimeSessionKey,
        launch_spec: CliSessionLaunchSpec,
    ) -> Result<CLIAgentRuntimeSessionHandle> {
        if CLI_CALLBACK_INSTANCE
            .try_with(|id| id.key() == &key)
            .unwrap_or(false)
        {
            bail!("CLI callback cannot wait for acquisition of its own logical session");
        }
        anyhow::ensure!(
            matches!(
                launch_spec.mcp,
                crate::cli_runtime::continuation::CliMcpSessionLaunch::ManagementOnly
            ),
            "management acquisition requires an isolated management launch"
        );
        let start_lock = self.start_lock_for_key(&key).await;
        let _guard = start_lock.lock().await;
        if self.shutting_down.load(Ordering::Acquire) {
            bail!("CLI manager is shutting down");
        }
        let now_ms = current_time_millis();
        if let Some(handle) = self.touch_any_existing_session(&key).await {
            if handle.session().is_usable() {
                return Ok(handle);
            }
        }
        // Closing/not-ready owners have no ready handle, but still own native
        // cleanup. Under the key gate, drain and release that exact generation
        // before publishing a replacement. Usable turn processes returned above.
        if let Some(stale) = self.cached(&key) {
            self.close_cached(&stale).await?;
        }
        let (handle, mut pending) = self
            .start_and_publish_locked(key, launch_spec, now_ms)
            .await?;
        pending.dispatched();
        Ok(handle)
    }

    async fn start_and_publish_locked(
        &self,
        key: CLIAgentRuntimeSessionKey,
        launch_spec: CliSessionLaunchSpec,
        now_ms: u64,
    ) -> Result<(CLIAgentRuntimeSessionHandle, PendingCliSession)> {
        let waiter = self.begin_start_locked(key, launch_spec, now_ms, false)?;
        self.finish_start_locked(waiter).await
    }

    fn begin_start_locked(
        &self,
        key: CLIAgentRuntimeSessionKey,
        launch_spec: CliSessionLaunchSpec,
        now_ms: u64,
        provisional: bool,
    ) -> Result<StartupWaitGuard> {
        let instance = self.generations.allocate(key.clone())?;
        let owner = CliSessionOwner::new(instance.clone());
        if provisional {
            owner
                .startup
                .binding_gate
                .get_or_init(CancellationToken::new);
        }
        {
            let mut sessions = self.sessions.lock().expect("CLI registry poisoned");
            if self.shutting_down.load(Ordering::Acquire) {
                bail!("CLI manager is shutting down");
            }
            if sessions.contains_key(&key) {
                bail!("CLI predecessor stop is unresolved");
            }
            sessions.insert(
                key.clone(),
                CLIAgentRuntimeCachedSession {
                    instance: instance.clone(),
                    owner: owner.clone(),
                    launch_spec: launch_spec.clone(),
                    started_at_ms: now_ms,
                    last_used_at: Arc::new(StdMutex::new(Instant::now())),
                    metadata_commit: owner.metadata_commit.clone(),
                    idle_retirement: CancellationToken::new(),
                },
            );
            // Registry publication and actual factory task registration are synchronous.
            let factory = self.factory.clone();
            let startup = owner.startup.clone();
            let factory_owner = owner.clone();
            let lifecycle = self.lifecycle.clone();
            owner.spawn_start_task(async move {
                let result = pioneer_observability::turn_startup::time_current_stage(
                    pioneer_observability::turn_startup::Stage::CliInitialize,
                    factory.start_session_with_launch_spec(&instance, &launch_spec, &startup),
                )
                .await
                .map_err(|error| {
                    // Capture the original typed failure before rollback can mask it.
                    log_session_lifecycle_failure(&instance, "startup", "start_session", &error);
                    format!("{error:#}")
                });
                let outcome = result.map(|session| {
                    startup.retain_session(session);
                });
                if outcome.is_err() || factory_owner.closing.load(Ordering::Acquire) {
                    factory_owner.begin_close(lifecycle);
                }
                outcome
            });
        }
        Ok(StartupWaitGuard(
            owner,
            false,
            self.lifecycle.clone(),
            Arc::downgrade(&self.sessions),
        ))
    }

    async fn finish_start_locked(
        &self,
        waiter: StartupWaitGuard,
    ) -> Result<(CLIAgentRuntimeSessionHandle, PendingCliSession)> {
        let owner = waiter.0.clone();
        if let Some(ready) = owner.startup.binding_gate.get() {
            ready.cancel();
        }
        let key = owner.instance.key();
        if let Err(error) = pioneer_observability::turn_startup::time_current_stage(
            pioneer_observability::turn_startup::Stage::CliJoin,
            owner.finish_startup(),
        )
        .await
        {
            owner.request_stop();
            // Failed cleanup stays in this same registry entry for repeat.
            owner.close_and_wait(self.lifecycle.clone()).await?;
            self.release_stopped(&owner)?;
            return Err(error);
        }
        let sessions = self.sessions.lock().expect("CLI registry poisoned");
        let current = sessions
            .get(key)
            .filter(|cached| cached.instance == owner.instance)
            .ok_or_else(|| anyhow!("CLI startup identity changed"))?;
        if owner.closing.load(Ordering::Acquire) || self.shutting_down.load(Ordering::Acquire) {
            bail!("CLI startup was stopped");
        }
        owner.ready.store(true, Ordering::Release);
        let handle = current
            .handle()
            .ok_or_else(|| anyhow!("CLI startup did not retain its session"))?;
        Ok((handle, PendingCliSession(Some(waiter))))
    }

    fn cached(&self, key: &CLIAgentRuntimeSessionKey) -> Option<CLIAgentRuntimeCachedSession> {
        self.sessions
            .lock()
            .expect("CLI registry poisoned")
            .get(key)
            .cloned()
    }
    fn release_stopped(&self, owner: &Arc<CliSessionOwner>) -> Result<()> {
        if !owner.stopped.load(Ordering::Acquire) {
            bail!("CLI native stop is unresolved");
        }
        Self::remove_generation(&self.sessions, &owner.instance);
        Ok(())
    }

    fn remove_generation(registry: &SessionRegistry, instance: &CliSessionInstanceId) {
        let mut sessions = registry.lock().expect("CLI registry poisoned");
        if sessions
            .get(instance.key())
            .is_some_and(|current| current.instance == *instance)
        {
            sessions.remove(instance.key());
        }
    }
    /// Includes accepted factory startup and failed/closing native owners.
    pub(crate) fn stop_inventory(&self, workspace_id: &str) -> Vec<CliSessionStopOwner> {
        self.sessions
            .lock()
            .expect("CLI registry poisoned")
            .values()
            .filter(|entry| entry.instance.key().workspace_id == workspace_id)
            .map(|entry| CliSessionStopOwner(entry.owner.clone()))
            .collect()
    }
    pub(crate) fn plugin_stop_inventory(
        &self,
        workspace: &str,
        plugin: &str,
    ) -> Vec<CliSessionStopOwner> {
        self.sessions
            .lock()
            .expect("CLI registry poisoned")
            .values()
            .filter(|entry| {
                entry.instance.key().workspace_id == workspace
                    && entry
                        .launch_spec
                        .options
                        .plugin_selection
                        .as_ref()
                        .is_some_and(|selection| selection.parents.iter().any(|p| p.id == plugin))
            })
            .map(|entry| CliSessionStopOwner(entry.owner.clone()))
            .collect()
    }
    pub(crate) fn capture_stop_owner(
        &self,
        instance: &CliSessionInstanceId,
    ) -> Result<CliSessionStopOwner> {
        self.cached(instance.key())
            .filter(|entry| entry.instance == *instance)
            .map(|entry| CliSessionStopOwner(entry.owner))
            .ok_or_else(|| anyhow!("CLI instance stop owner is unknown"))
    }

    /// Bind a Turn to this actual process before any native thread/Turn work.
    /// This metadata belongs to the existing owner, not a second registry.
    pub(crate) fn admit_turn_owner(
        &self,
        instance: &CliSessionInstanceId,
        turn: &str,
    ) -> Result<()> {
        let entry = self
            .cached(instance.key())
            .filter(|entry| entry.instance == *instance)
            .ok_or_else(|| anyhow!("CLI turn process owner is unknown"))?;
        entry.owner.admit_turn(turn)
    }

    pub(crate) fn plugin_selection_for_instance(
        &self,
        instance: &CliSessionInstanceId,
    ) -> Result<Option<pioneer_protocol::PluginSelectionSnapshot>> {
        self.cached(instance.key())
            .filter(|entry| entry.instance == *instance)
            .map(|entry| entry.launch_spec.options.plugin_selection.clone())
            .ok_or_else(|| anyhow!("CLI instance launch contract is unknown"))
    }
    /// Captured actual owner, caller deadline, never late logical-key lookup.
    pub(crate) async fn stop_and_wait(
        &self,
        captured: &CliSessionStopOwner,
        deadline: tokio::time::Instant,
    ) -> Result<()> {
        // Startup holds the key lock while awaiting its factory. Deliver stop
        // to the captured owner before waiting for that lock or caller deadline.
        captured.0.begin_close(self.lifecycle.clone());
        if CLI_CALLBACK_INSTANCE
            .try_with(|id| id == captured.instance())
            .unwrap_or(false)
        {
            bail!("CLI callback requested stop; its own completion cannot be acknowledged here");
        }
        tokio::time::timeout_at(deadline, async {
            let lock = self.start_lock_for_key(captured.instance().key()).await;
            let _guard = lock.lock().await;
            captured.0.close_and_wait(self.lifecycle.clone()).await?;
            self.release_stopped(&captured.0)
        })
        .await
        .map_err(|_| anyhow!("CLI native stop deadline expired; owner retained"))?
    }
    pub(crate) fn spawn_instance_work<F>(&self, instance: &CliSessionInstanceId, future: F) -> bool
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.capture_stop_owner(instance)
            .is_ok_and(|owner| owner.0.spawn_callback(future))
    }
    pub(crate) fn record_instance_failure(&self, instance: &CliSessionInstanceId, error: String) {
        if let Ok(owner) = self.capture_stop_owner(instance) {
            owner.0.record_callback_failure(error);
        }
    }
    pub(crate) fn instance_cancellation(
        &self,
        instance: &CliSessionInstanceId,
    ) -> Result<tokio_util::sync::CancellationToken> {
        Ok(self.capture_stop_owner(instance)?.0.cancellation.clone())
    }
    pub(crate) async fn close_session_if_started_at_or_before(
        &self,
        key: &CLIAgentRuntimeSessionKey,
        cutoff_ms: u64,
    ) -> Result<bool> {
        let Some(cached) = self
            .cached(key)
            .filter(|cached| cached.started_at_ms <= cutoff_ms)
        else {
            return Ok(false);
        };
        cached.owner.begin_close(self.lifecycle.clone());
        if CLI_CALLBACK_INSTANCE
            .try_with(|id| id.key() == key)
            .unwrap_or(false)
        {
            bail!("CLI callback stop is pending its own drain");
        }
        let lock = self.start_lock_for_key(key).await;
        let _guard = lock.lock().await;
        // Cancelling startup can drain and unregister this owner before we
        // acquire the lock. Acknowledge the captured generation even then.
        // release_stopped only removes that generation, never a successor.
        self.close_cached(&cached).await
    }
    async fn close_cached(&self, cached: &CLIAgentRuntimeCachedSession) -> Result<bool> {
        if CLI_CALLBACK_INSTANCE
            .try_with(|id| id == &cached.instance)
            .unwrap_or(false)
        {
            cached.owner.begin_close(self.lifecycle.clone());
            bail!("CLI callback stop is pending its own drain");
        }
        cached.owner.close_and_wait(self.lifecycle.clone()).await?;
        self.release_stopped(&cached.owner)?;
        Ok(true)
    }
    async fn touch_reusable_session(
        &self,
        key: &CLIAgentRuntimeSessionKey,
        launch_spec: &CliSessionLaunchSpec,
    ) -> Option<CLIAgentRuntimeSessionHandle> {
        let mut sessions = self.sessions.lock().expect("CLI registry poisoned");
        let cached = sessions.get_mut(key)?;
        let handle = cached.handle()?;
        if !handle.session.is_usable() || requires_restart(&cached.launch_spec, launch_spec) {
            return None;
        }
        cached.launch_spec.continuation = launch_spec.continuation.clone();
        Some(handle)
    }
    pub(crate) async fn reusable_acp_session(
        &self,
        key: &CLIAgentRuntimeSessionKey,
        spec: &CliSessionLaunchSpec,
    ) -> Option<CLIAgentRuntimeSessionHandle> {
        let crate::cli_runtime::continuation::CliProviderContinuation::AcpSession {
            native_session_id: Some(id),
            ..
        } = &spec.continuation
        else {
            return None;
        };
        let cached = self.cached(key)?;
        let handle = cached.handle()?;
        if requires_restart(&cached.launch_spec, spec)
            || !handle.session.is_usable()
            || !handle.session.owns_open_thread(id).await
        {
            return None;
        }
        Some(handle)
    }

    async fn touch_any_existing_session(
        &self,
        key: &CLIAgentRuntimeSessionKey,
    ) -> Option<CLIAgentRuntimeSessionHandle> {
        let mut sessions = self.sessions.lock().expect("CLI registry poisoned");
        let cached = sessions.get_mut(key)?;
        let handle = cached.handle()?;
        Some(handle)
    }
    pub(crate) async fn existing_session(
        &self,
        key: &CLIAgentRuntimeSessionKey,
    ) -> Option<CLIAgentRuntimeSessionHandle> {
        if self.shutting_down.load(Ordering::Acquire) {
            return None;
        }
        self.sessions
            .lock()
            .expect("CLI registry poisoned")
            .get(key)?
            .handle()
    }
    pub(crate) async fn is_current_instance(&self, instance: &CliSessionInstanceId) -> bool {
        if self.shutting_down.load(Ordering::Acquire) {
            return false;
        }
        self.sessions
            .lock()
            .expect("CLI registry poisoned")
            .get(instance.key())
            .is_some_and(|cached| {
                cached.instance == *instance
                    && cached.owner.ready.load(Ordering::Acquire)
                    && !cached.owner.closing.load(Ordering::Acquire)
            })
    }
    pub(crate) async fn current_instance_guard(
        &self,
        instance: &CliSessionInstanceId,
    ) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        let gate = self
            .cached(instance.key())
            .filter(|entry| entry.instance == *instance)?
            .metadata_commit;
        let guard = gate.lock_owned().await;
        self.is_current_instance(instance).await.then_some(guard)
    }

    pub(crate) async fn idle_retirement_signal(
        &self,
        instance: &CliSessionInstanceId,
    ) -> Option<CancellationToken> {
        self.cached(instance.key())
            .filter(|entry| entry.instance == *instance)
            .map(|entry| entry.idle_retirement)
    }

    /// EOF closes admission and initiates owned cleanup; it is not stop proof.
    pub(crate) async fn remove_if_generation(&self, instance: &CliSessionInstanceId) -> bool {
        let Ok(owner) = self.capture_stop_owner(instance) else {
            return false;
        };
        owner.0.begin_close(self.lifecycle.clone());
        true
    }
    async fn start_lock_for_key(&self, key: &CLIAgentRuntimeSessionKey) -> Arc<Mutex<()>> {
        let mut locks = self.start_locks.lock().await;
        if let Some(lock) = locks.get(key).and_then(Weak::upgrade) {
            return lock;
        }
        let lock = Arc::new(Mutex::new(()));
        locks.insert(key.clone(), Arc::downgrade(&lock));
        lock
    }
    /// Gateway checks durable execution state under its session transition gate.
    pub(crate) async fn idle_codex_sessions(&self) -> Vec<CliSessionInstanceId> {
        let now = Instant::now();
        self.sessions
            .lock()
            .expect("CLI registry poisoned")
            .values()
            .filter(|cached| cached.is_idle_codex(now, self.idle_session_ttl))
            .map(|cached| cached.instance.clone())
            .collect()
    }

    pub(crate) async fn close_idle_codex_session(
        &self,
        instance: &CliSessionInstanceId,
    ) -> Result<bool> {
        let start_lock = self.start_lock_for_key(instance.key()).await;
        let Ok(_start) = start_lock.try_lock() else {
            return Ok(false);
        };
        let Some(candidate) = self
            .cached(instance.key())
            .filter(|entry| entry.instance == *instance)
        else {
            return Ok(false);
        };
        let Ok(commit) = candidate.metadata_commit.try_lock() else {
            return Ok(false);
        };
        {
            let sessions = self.sessions.lock().expect("CLI registry poisoned");
            let Some(current) = sessions
                .get(instance.key())
                .filter(|entry| entry.instance == *instance)
            else {
                return Ok(false);
            };
            // The local candidate clone owns one timestamp reference in addition
            // to the registry. Issued handles each retain an additional pin.
            if !current.owner.ready.load(Ordering::Acquire)
                || !matches!(
                    current.launch_spec.continuation,
                    crate::cli_runtime::continuation::CliProviderContinuation::CodexRpcThread { .. }
                )
                || Arc::strong_count(&current.last_used_at) != 2
                || !current.last_used_at.lock().is_ok_and(|last| {
                    Instant::now().saturating_duration_since(*last) >= self.idle_session_ttl
                })
            {
                return Ok(false);
            }
            current.idle_retirement.cancel();
            // Close admission under the same registry lock used to issue handles.
            current.owner.begin_close(self.lifecycle.clone());
        }
        drop(commit);
        candidate
            .owner
            .close_and_wait(self.lifecycle.clone())
            .await?;
        self.release_stopped(&candidate.owner)?;
        Ok(true)
    }
    pub(crate) async fn close_session(&self, key: &CLIAgentRuntimeSessionKey) -> Result<bool> {
        // Capture before waiting for the key lock: never close a replacement.
        let Some(cached) = self.cached(key) else {
            return Ok(false);
        };
        self.close_session_instance(&cached.instance).await
    }
    pub(crate) async fn close_session_instance(
        &self,
        instance: &CliSessionInstanceId,
    ) -> Result<bool> {
        let Ok(captured) = self.capture_stop_owner(instance) else {
            return Ok(false);
        };
        captured.0.begin_close(self.lifecycle.clone());
        if CLI_CALLBACK_INSTANCE
            .try_with(|id| id == instance)
            .unwrap_or(false)
        {
            bail!("CLI callback stop is pending its own drain");
        }
        let lock = self.start_lock_for_key(instance.key()).await;
        let _guard = lock.lock().await;
        captured.0.close_and_wait(self.lifecycle.clone()).await?;
        self.release_stopped(&captured.0)?;
        Ok(true)
    }
    pub(crate) async fn close_all(&self) -> Result<usize> {
        let instances = {
            let sessions = self.sessions.lock().expect("CLI registry poisoned");
            self.shutting_down.store(true, Ordering::Release);
            for cached in sessions.values() {
                cached.owner.begin_close(self.lifecycle.clone());
            }
            sessions
                .values()
                .map(|cached| cached.instance.clone())
                .collect::<Vec<_>>()
        };
        self.lifecycle.shutdown_started().await;
        let mut count = 0;
        let mut first_error = None;
        for instance in instances {
            match self.close_session_instance(&instance).await {
                Ok(true) => count += 1,
                Err(error) => {
                    first_error.get_or_insert(error);
                }
                _ => {}
            }
        }
        if first_error.is_none() {
            self.lifecycle.shutdown_finished().await;
        }
        first_error.map_or(Ok(count), Err)
    }
    #[cfg(test)]
    async fn session_count(&self) -> usize {
        self.sessions.lock().expect("CLI registry poisoned").len()
    }
    #[cfg(test)]
    async fn cached_started_at_ms(&self, key: &CLIAgentRuntimeSessionKey) -> Option<u64> {
        self.cached(key).map(|cached| cached.started_at_ms)
    }
}

fn normalize_key_part(value: String, label: &str) -> Result<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        bail!("CLI runtime session key `{label}` cannot be empty");
    }
    Ok(trimmed.to_owned())
}

fn validate_replacement_continuation(
    old: &CliSessionLaunchSpec,
    new: &CliSessionLaunchSpec,
) -> Result<()> {
    use crate::cli_runtime::continuation::CliProviderContinuation;
    match (&old.continuation, &new.continuation) {
        (
            CliProviderContinuation::ClaudeNew {
                provider_session_id: old_id,
            }
            | CliProviderContinuation::ClaudeResume {
                provider_session_id: old_id,
            }
            | CliProviderContinuation::ClaudeFork {
                provider_session_id: old_id,
                ..
            },
            CliProviderContinuation::ClaudeResume {
                provider_session_id: new_id,
            },
        ) if old_id == new_id => Ok(()),
        (
            CliProviderContinuation::ClaudeNew { .. }
            | CliProviderContinuation::ClaudeResume { .. }
            | CliProviderContinuation::ClaudeFork { .. },
            CliProviderContinuation::ClaudeNew { .. },
        ) => bail!("Claude process replacement requires spawn-time resume of the durable UUID"),
        (
            CliProviderContinuation::ClaudeNew { .. }
            | CliProviderContinuation::ClaudeResume { .. }
            | CliProviderContinuation::ClaudeFork { .. },
            CliProviderContinuation::ClaudeResume { .. },
        ) => bail!("Claude process replacement cannot change the durable provider UUID"),
        (
            CliProviderContinuation::CodexRpcThread { .. },
            CliProviderContinuation::CodexRpcThread { .. },
        ) => Ok(()),
        (
            CliProviderContinuation::OpenCodeServerSession {
                native_session_id: old_id,
            },
            CliProviderContinuation::OpenCodeServerSession {
                native_session_id: Some(new_id),
            },
        )
        | (
            CliProviderContinuation::AcpSession {
                native_session_id: old_id,
                ..
            },
            CliProviderContinuation::AcpSession {
                native_session_id: Some(new_id),
                ..
            },
        ) if !new_id.is_empty() && old_id.as_ref().is_none_or(|old_id| old_id == new_id) => Ok(()),
        _ => bail!(
            "CLI process replacement cannot change provider continuation kind or durable session"
        ),
    }
}

fn current_time_millis() -> u64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duration) => u64::try_from(duration.as_millis()).unwrap_or(u64::MAX),
        Err(_) => 0,
    }
}

fn log_session_lifecycle_failure(
    instance: &CliSessionInstanceId,
    stage: &'static str,
    fallback_operation: &'static str,
    error: &anyhow::Error,
) {
    // Only bounded labels and OS codes leave this boundary, never error text.
    let (operation, error_code, io_error) =
        match error.downcast_ref::<CliMcpBridgeSupervisorError>() {
            Some(CliMcpBridgeSupervisorError::Artifact { operation, error }) => {
                let (code, io_error) = match error {
                    PrivateArtifactError::InvalidRoot => ("invalid_root", None),
                    PrivateArtifactError::InsecureRoot => ("insecure_root", None),
                    PrivateArtifactError::AlreadyExists => ("already_exists", None),
                    PrivateArtifactError::Replaced => ("artifact_replaced", None),
                    PrivateArtifactError::Bootstrap(_) => ("bootstrap_encode_failed", None),
                    PrivateArtifactError::Io(error) => ("io", Some(error)),
                };
                (*operation, code, io_error)
            }
            _ => {
                let io_error = error
                    .chain()
                    .find_map(|cause| cause.downcast_ref::<std::io::Error>());
                let code = if io_error.is_some() {
                    "io"
                } else {
                    "unclassified"
                };
                (fallback_operation, code, io_error)
            }
        };
    tracing::warn!(
        boot_id = instance.boot_id().as_str(),
        generation = instance.generation(),
        stage,
        operation,
        error_code,
        io_kind = ?io_error.map(std::io::Error::kind),
        os_error_code = io_error.and_then(std::io::Error::raw_os_error),
        "CLI session lifecycle operation failed"
    );
}

#[cfg(test)]
mod tests {
    use super::{
        CLIAgentRuntimeMachineRequestResponder, CLIAgentRuntimeManager, CLIAgentRuntimeSession,
        CLIAgentRuntimeSessionFactory, CLIAgentRuntimeSessionKey, CLIAgentRuntimeSessionLifecycle,
        CLIAgentRuntimeSessionStartOptions, CLIAgentRuntimeSessionStartup,
    };
    use crate::cli_runtime::claude_mcp::{
        ClaudeMcpSessionLaunchProjection, build_claude_mcp_session_launch_projection,
    };
    use crate::cli_runtime::codex_mcp::{
        CodexMcpSessionLaunchProjection, build_codex_mcp_session_launch_projection,
    };
    use crate::cli_runtime::continuation::{
        CliMcpSessionLaunch, CliProviderContinuation, CliSessionLaunchSpec,
    };
    use crate::cli_runtime::mcp::supervisor::CliMcpBridgeSupervisorError;
    use crate::cli_runtime::session_instance::CliSessionInstanceId;
    use crate::turn_mcp::projection::{
        McpProjectionLimits, McpSelectionReason, ResolvedMcpTurnProjection, ResolvedMcpTurnTool,
    };
    use anyhow::Result;
    use async_trait::async_trait;
    use pioneer_cli_mcp_bridge::PrivateArtifactError;
    use serde_json::{Value as JsonValue, json};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::sync::{Mutex, Notify};

    struct FailingStartupAndCleanup;

    #[async_trait]
    impl CLIAgentRuntimeSessionFactory for FailingStartupAndCleanup {
        async fn start_session_with_launch_spec(
            &self,
            _instance: &CliSessionInstanceId,
            _launch_spec: &CliSessionLaunchSpec,
            _startup: &CLIAgentRuntimeSessionStartup,
        ) -> Result<Arc<dyn CLIAgentRuntimeSession>> {
            Err(anyhow::Error::new(CliMcpBridgeSupervisorError::Artifact {
                operation: "write_mcp_bootstrap",
                error: PrivateArtifactError::Io(std::io::Error::from_raw_os_error(2)),
            })
            .context("startup detail /private/bootstrap.json"))
        }
    }

    #[async_trait]
    impl CLIAgentRuntimeSessionLifecycle for FailingStartupAndCleanup {
        async fn after_session_close_result(&self, _instance: &CliSessionInstanceId) -> Result<()> {
            Err(CliMcpBridgeSupervisorError::Artifact {
                operation: "cleanup_mcp_endpoint_directory",
                error: PrivateArtifactError::Io(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "private cleanup detail",
                )),
            }
            .into())
        }
    }

    #[test]
    fn startup_and_cleanup_failures_are_logged_with_the_same_session_instance() {
        #[derive(Clone, Default)]
        struct LogBuffer(Arc<std::sync::Mutex<Vec<u8>>>);

        impl std::io::Write for LogBuffer {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let logs = LogBuffer::default();
        let writer = logs.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let instance = tracing::subscriber::with_default(subscriber, || {
            runtime.block_on(async {
                let failures = Arc::new(FailingStartupAndCleanup);
                let manager = CLIAgentRuntimeManager::new_with_lifecycle(
                    failures.clone(),
                    Duration::from_secs(30),
                    failures,
                )
                .unwrap();
                let key = key("startup-and-cleanup-failures");
                let error = manager.get_or_start(key.clone()).await.err().unwrap();
                // The returned error and ownership fence are unchanged.
                assert!(error.to_string().contains("private cleanup detail"));
                manager
                    .cached(&key)
                    .expect("failed cleanup retains owner")
                    .instance
            })
        });

        let logs = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        let events: Vec<_> = logs
            .lines()
            .filter(|line| line.contains("CLI session lifecycle operation failed"))
            .collect();
        assert_eq!(events.len(), 2, "{logs}");
        assert!(events[0].contains("stage=\"startup\""));
        assert!(events[0].contains("operation=\"write_mcp_bootstrap\""));
        assert!(events[0].contains("os_error_code=2"));
        assert!(events[1].contains("stage=\"cleanup\""));
        assert!(events[1].contains("operation=\"cleanup_mcp_endpoint_directory\""));
        assert!(events[1].contains("PermissionDenied"));
        for event in events {
            assert!(event.contains(&format!("boot_id=\"{}\"", instance.boot_id().as_str())));
            assert!(event.contains(&format!("generation={}", instance.generation())));
            assert!(!event.contains("/private/bootstrap.json"));
            assert!(!event.contains("private cleanup detail"));
        }
    }

    #[derive(Default)]
    struct FakeFactory {
        starts: AtomicUsize,
        closes: Arc<AtomicUsize>,
        release: Option<Arc<Notify>>,
        startup_wait_for_cancel: bool,
        startup_entered: Option<Arc<Notify>>,
        startup_cancel_seen: Option<Arc<Notify>>,
        startup_cancel_release: Option<Arc<Notify>>,
        close_started: Option<Arc<Notify>>,
        close_release: Option<Arc<Notify>>,
        fail_after: Option<usize>,
        fail_replacement_prepare: bool,
        launch_specs: Arc<Mutex<Vec<CliSessionLaunchSpec>>>,
        responses: Arc<Mutex<Vec<(usize, JsonValue, JsonValue)>>>,
        replacement_events: Arc<Mutex<Vec<(usize, &'static str)>>>,
    }

    #[async_trait]
    impl CLIAgentRuntimeSessionFactory for FakeFactory {
        async fn start_session_with_launch_spec(
            &self,
            _instance: &crate::cli_runtime::session_instance::CliSessionInstanceId,
            launch_spec: &CliSessionLaunchSpec,
            startup: &CLIAgentRuntimeSessionStartup,
        ) -> Result<Arc<dyn CLIAgentRuntimeSession>> {
            self.launch_specs.lock().await.push(launch_spec.clone());
            let id = self.starts.fetch_add(1, Ordering::SeqCst) + 1;
            if let Some(entered) = &self.startup_entered {
                entered.notify_one();
            }
            if self.startup_wait_for_cancel {
                startup.cancelled().await;
                if let Some(seen) = &self.startup_cancel_seen {
                    seen.notify_one();
                }
                if let Some(release) = &self.startup_cancel_release {
                    release.notified().await;
                }
            }
            if let Some(release) = self.release.as_ref() {
                release.notified().await;
            }
            if self.fail_after.is_some_and(|maximum| id > maximum) {
                anyhow::bail!("injected CLI session start failure");
            }
            Ok(Arc::new(FakeSession {
                id,
                closes: self.closes.clone(),
                close_started: self.close_started.clone(),
                close_release: self.close_release.clone(),
                responses: self.responses.clone(),
                replacement_events: self.replacement_events.clone(),
                fail_replacement_prepare: self.fail_replacement_prepare,
            }))
        }
    }

    struct FakeSession {
        id: usize,
        closes: Arc<AtomicUsize>,
        close_started: Option<Arc<Notify>>,
        close_release: Option<Arc<Notify>>,
        responses: Arc<Mutex<Vec<(usize, JsonValue, JsonValue)>>>,
        replacement_events: Arc<Mutex<Vec<(usize, &'static str)>>>,
        fail_replacement_prepare: bool,
    }

    #[async_trait]
    impl CLIAgentRuntimeSession for FakeSession {
        async fn owns_open_thread(&self, id: &str) -> bool {
            id == format!("native-{}", self.id)
        }

        async fn close(&self) -> Result<()> {
            let _ = self.id;
            self.replacement_events
                .lock()
                .await
                .push((self.id, "close"));
            self.closes.fetch_add(1, Ordering::SeqCst);
            if let Some(started) = self.close_started.as_ref() {
                started.notify_one();
            }
            if let Some(release) = self.close_release.as_ref() {
                release.notified().await;
            }
            Ok(())
        }

        async fn prepare_for_replacement(&self) -> Result<()> {
            self.replacement_events
                .lock()
                .await
                .push((self.id, "prepare"));
            if self.fail_replacement_prepare {
                anyhow::bail!("injected non-terminal or unverified provider session");
            }
            Ok(())
        }

        async fn confirm_replacement_checkpoint(&self) -> Result<()> {
            self.replacement_events
                .lock()
                .await
                .push((self.id, "confirm"));
            Ok(())
        }

        async fn respond_to_request(
            &self,
            native_request_id: JsonValue,
            response: JsonValue,
        ) -> Result<()> {
            self.responses
                .lock()
                .await
                .push((self.id, native_request_id, response));
            Ok(())
        }
    }

    fn key(thread_id: &str) -> CLIAgentRuntimeSessionKey {
        CLIAgentRuntimeSessionKey::new("ws", "codex", thread_id).expect("valid key")
    }

    fn codex_mcp_launch_projection(
        turn_id: &str,
        provider_contract_byte: char,
    ) -> CodexMcpSessionLaunchProjection {
        let mut projection = ResolvedMcpTurnProjection::empty("ws", turn_id);
        projection.tools.push(ResolvedMcpTurnTool {
            canonical_callable_name: String::new(),
            workspace_id: "ws".to_owned(),
            server_installation_id: "installation".to_owned(),
            server_name: "server".to_owned(),
            raw_tool_name: "tool".to_owned(),
            description: Some("fixture".to_owned()),
            input_schema: json!({"type": "object"}),
            annotations: None,
            timeout_ms: 20_000,
            catalog_version: "catalog".to_owned(),
            installation_fingerprint: "installation-fingerprint".to_owned(),
            schema_fingerprint: String::new(),
            runtime_generation: 1,
            selection_reason: McpSelectionReason::ExplicitTool,
            capability_id: Some("capability".to_owned()),
        });
        projection
            .finalize_identity(McpProjectionLimits::default())
            .expect("canonical projection");
        build_codex_mcp_session_launch_projection(
            projection,
            provider_contract_byte.to_string().repeat(64),
        )
        .expect("Codex MCP launch projection")
    }

    fn codex_empty_mcp_launch_projection(
        turn_id: &str,
        provider_contract_byte: char,
    ) -> CodexMcpSessionLaunchProjection {
        let mut projection = ResolvedMcpTurnProjection::empty("ws", turn_id);
        projection
            .finalize_identity(McpProjectionLimits::default())
            .expect("canonical empty projection");
        build_codex_mcp_session_launch_projection(
            projection,
            provider_contract_byte.to_string().repeat(64),
        )
        .expect("empty Codex MCP launch projection")
    }

    fn claude_mcp_launch_projection(
        turn_id: &str,
        provider_contract_byte: char,
    ) -> ClaudeMcpSessionLaunchProjection {
        let mut projection = ResolvedMcpTurnProjection::empty("ws", turn_id);
        projection.tools.push(ResolvedMcpTurnTool {
            canonical_callable_name: String::new(),
            workspace_id: "ws".to_owned(),
            server_installation_id: "installation".to_owned(),
            server_name: "server".to_owned(),
            raw_tool_name: "tool".to_owned(),
            description: Some("fixture".to_owned()),
            input_schema: json!({"type": "object"}),
            annotations: None,
            timeout_ms: 20_000,
            catalog_version: "catalog".to_owned(),
            installation_fingerprint: "installation-fingerprint".to_owned(),
            schema_fingerprint: String::new(),
            runtime_generation: 1,
            selection_reason: McpSelectionReason::ExplicitTool,
            capability_id: Some("capability".to_owned()),
        });
        projection
            .finalize_identity(McpProjectionLimits::default())
            .expect("canonical projection");
        build_claude_mcp_session_launch_projection(
            projection,
            provider_contract_byte.to_string().repeat(64),
        )
        .expect("Claude MCP launch projection")
    }

    fn claude_empty_mcp_launch_projection(
        turn_id: &str,
        provider_contract_byte: char,
    ) -> ClaudeMcpSessionLaunchProjection {
        let mut projection = ResolvedMcpTurnProjection::empty("ws", turn_id);
        projection
            .finalize_identity(McpProjectionLimits::default())
            .expect("canonical empty projection");
        build_claude_mcp_session_launch_projection(
            projection,
            provider_contract_byte.to_string().repeat(64),
        )
        .expect("empty Claude MCP launch projection")
    }

    fn manager_with_factory(factory: Arc<FakeFactory>) -> CLIAgentRuntimeManager {
        CLIAgentRuntimeManager::new(factory, Duration::from_millis(1_000))
            .expect("manager should build")
    }

    async fn assert_retired(manager: &CLIAgentRuntimeManager, factory: &FakeFactory) {
        tokio::time::timeout(Duration::from_secs(3), async {
            while manager.session_count().await != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("abandoned process must be drained without a later caller");
        assert_eq!(factory.closes.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn early_cli_launch_overlaps_preparation_and_cleans_up_every_provider() {
        let options = CLIAgentRuntimeSessionStartOptions::default();
        for spec in [
            CliSessionLaunchSpec::unmanaged_codex(options.clone()),
            CliSessionLaunchSpec::claude_new(
                options.clone(),
                CliMcpSessionLaunch::Disabled,
                uuid::Uuid::new_v4(),
            ),
            CliSessionLaunchSpec::opencode(options.clone(), CliMcpSessionLaunch::Disabled, None),
            CliSessionLaunchSpec::acp(options.clone(), CliMcpSessionLaunch::Disabled, None, None),
        ] {
            let entered = Arc::new(Notify::new());
            let factory = Arc::new(FakeFactory {
                startup_entered: Some(entered.clone()),
                ..Default::default()
            });
            let manager = manager_with_factory(factory.clone());
            let key = key("early");
            let starting = manager
                .begin_turn_session(&key, spec.clone())
                .await
                .unwrap()
                .unwrap();
            tokio::time::timeout(Duration::from_secs(3), entered.notified())
                .await
                .unwrap();
            assert!(manager.existing_session(&key).await.is_none());
            assert!(
                manager
                    .begin_turn_session(&key, spec.clone())
                    .await
                    .unwrap()
                    .is_none()
            );
            let (handle, pending) = manager
                .acquire_turn_session(key.clone(), spec, Some(starting))
                .await
                .unwrap();
            assert_eq!(factory.starts.load(Ordering::SeqCst), 1);
            drop((pending, handle));
            assert_retired(&manager, &factory).await;
        }
    }

    #[tokio::test]
    async fn early_cli_launch_acp_bridge_uses_admitted_child_and_isolated_inventory() {
        use crate::cli_runtime::acp_mcp::AcpMcpProjection;
        let spec = |turn: &str, contract: char| {
            let projection = AcpMcpProjection::new(
                codex_mcp_launch_projection(turn, 'a').canonical_projection,
                contract.to_string().repeat(64),
                "mcp__",
            )
            .unwrap();
            CliSessionLaunchSpec::acp(
                Default::default(),
                CliMcpSessionLaunch::Acp(projection),
                None,
                Some("model"),
            )
        };
        let factory = Arc::new(FakeFactory::default());
        let manager = manager_with_factory(factory.clone());
        let key = CLIAgentRuntimeSessionKey::new("ws", "acp", "parent").unwrap();
        let initial = spec("child", 'a');
        let starting = manager
            .begin_ingress_session(&key, initial)
            .await
            .unwrap()
            .unwrap();
        let mut final_spec = spec("child", 'a');
        final_spec.options.authorization_scope_fingerprint = Some("committed".to_owned());
        let (handle, pending) = manager
            .acquire_turn_session(key, final_spec.clone(), Some(starting))
            .await
            .unwrap();
        let actual = factory.launch_specs.lock().await;
        assert_eq!(actual[0].mcp, final_spec.mcp);
        assert_ne!(final_spec.mcp, spec("composer", 'a').mcp);
        drop(actual);
        assert_ne!(final_spec.mcp, spec("child", 'b').mcp);
        assert_eq!(factory.starts.load(Ordering::SeqCst), 1);
        drop((pending, handle));
        assert_retired(&manager, &factory).await;
    }

    #[tokio::test]
    async fn early_cli_launch_binds_only_an_admitted_matching_process() {
        for changed in [false, true] {
            let entered = Arc::new(Notify::new());
            let factory = Arc::new(FakeFactory {
                startup_entered: Some(entered.clone()),
                ..Default::default()
            });
            let manager = manager_with_factory(factory.clone());
            let key = key("ingress");
            let mut spec = CliSessionLaunchSpec::unmanaged_codex(Default::default());
            let starting = manager
                .begin_ingress_session(&key, spec.clone())
                .await
                .unwrap()
                .unwrap();
            tokio::time::timeout(Duration::from_secs(3), entered.notified())
                .await
                .unwrap();
            assert!(manager.existing_session(&key).await.is_none());
            spec.options.authorization_scope_fingerprint = Some("admitted".to_owned());
            if changed {
                spec.options.cwd = Some("/another-project".into());
            }
            let (handle, pending) = manager
                .acquire_turn_session(key.clone(), spec.clone(), Some(starting))
                .await
                .unwrap();
            assert_eq!(
                factory.starts.load(Ordering::SeqCst),
                if changed { 2 } else { 1 }
            );
            assert_eq!(
                manager
                    .sessions
                    .lock()
                    .unwrap()
                    .get(&key)
                    .unwrap()
                    .launch_spec,
                spec
            );
            drop((pending, handle));
            tokio::time::timeout(Duration::from_secs(3), async {
                while manager.session_count().await != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert_eq!(
                factory.closes.load(Ordering::SeqCst),
                factory.starts.load(Ordering::SeqCst)
            );
        }
    }

    #[tokio::test]
    async fn early_cli_launch_promotes_only_matching_ready_plugin_bindings() {
        for changed in [false, true] {
            let factory = Arc::new(FakeFactory::default());
            let manager = manager_with_factory(factory.clone());
            let key = key("plugin");
            let mut spec = CliSessionLaunchSpec::unmanaged_codex(Default::default());
            spec.options.plugin_selection = Some(pioneer_protocol::PluginSelectionSnapshot {
                phase: "prepared".into(),
                parents: vec![pioneer_protocol::PluginSelectedParent {
                    kind: pioneer_protocol::PackageKind::Plugin,
                    id: "p".into(),
                    revision: 1,
                }],
                children: vec![pioneer_protocol::PluginSelectedChild {
                    kind: "skill".into(),
                    id: "s".into(),
                    parent_id: "p".into(),
                }],
            });
            let pending = manager
                .begin_ingress_session(&key, spec.clone())
                .await
                .unwrap()
                .unwrap();
            let original = pending.waiter.0.instance.clone();
            let plugins = spec.options.plugin_selection.as_mut().unwrap();
            plugins.phase = "ready".into();
            if changed {
                plugins.children.clear();
            }
            spec.options.authorization_scope_fingerprint = Some("admitted".into());
            let (handle, lease) = manager
                .acquire_turn_session(key, spec, Some(pending))
                .await
                .unwrap();
            assert_eq!(handle.instance() != &original, changed);
            let final_snapshot = manager
                .plugin_selection_for_instance(handle.instance())
                .unwrap()
                .unwrap();
            assert_eq!(final_snapshot.phase, "ready");
            assert_eq!(final_snapshot.children.is_empty(), changed);
            drop((lease, handle));
        }
    }

    #[tokio::test]
    async fn early_cli_launch_cancel_during_initialize_releases_slot_and_owner() {
        let entered = Arc::new(Notify::new());
        let factory = Arc::new(FakeFactory {
            startup_entered: Some(entered.clone()),
            startup_wait_for_cancel: true,
            ..Default::default()
        });
        let manager = manager_with_factory(factory.clone());
        let key = key("cancel");
        let spec = CliSessionLaunchSpec::unmanaged_codex(Default::default());
        let starting = manager
            .begin_turn_session(&key, spec)
            .await
            .unwrap()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), entered.notified())
            .await
            .unwrap();
        drop(starting);
        assert_retired(&manager, &factory).await;
        assert!(manager.start_lock_for_key(&key).await.try_lock().is_ok());
    }

    #[tokio::test]
    async fn early_cli_launch_revalidates_exact_spec_and_keeps_dispatched_and_reused_sessions() {
        let factory = Arc::new(FakeFactory::default());
        let manager = manager_with_factory(factory.clone());
        let key = key("revalidate");
        let spec = CliSessionLaunchSpec::unmanaged_codex(Default::default());
        let starting = manager
            .begin_turn_session(&key, spec.clone())
            .await
            .unwrap()
            .unwrap();
        let mut changed = spec;
        changed.options.authorization_scope_fingerprint = Some("changed".into());
        let (first, mut pending) = manager
            .acquire_turn_session(key.clone(), changed.clone(), Some(starting))
            .await
            .unwrap();
        pending.dispatched();
        drop(pending);
        assert!(
            manager
                .begin_turn_session(&key, changed.clone())
                .await
                .unwrap()
                .is_none()
        );
        let (second, pending) = manager
            .acquire_turn_session(key.clone(), changed, None)
            .await
            .unwrap();
        drop(pending);
        assert!(first.ptr_eq(&second));
        assert!(manager.existing_session(&key).await.is_some());
        assert_eq!(factory.starts.load(Ordering::SeqCst), 2);
        assert_eq!(factory.closes.load(Ordering::SeqCst), 1);
        manager.close_all().await.unwrap();
    }

    #[tokio::test]
    async fn early_cli_launch_drop_cannot_close_a_replacement_generation() {
        let factory = Arc::new(FakeFactory::default());
        let manager = manager_with_factory(factory.clone());
        let key = key("replace");
        let spec = CliSessionLaunchSpec::unmanaged_codex(Default::default());
        let (_, pending) = manager
            .acquire_turn_session(key.clone(), spec.clone(), None)
            .await
            .unwrap();
        manager.close_session(&key).await.unwrap();
        let replacement = manager
            .get_or_start_with_launch_spec(key.clone(), spec)
            .await
            .unwrap();
        drop(pending);
        assert!(manager.is_current_instance(replacement.instance()).await);
        assert_eq!(factory.closes.load(Ordering::SeqCst), 1);
        manager.close_all().await.unwrap();
    }

    #[tokio::test]
    async fn cli_runtime_manager_reuses_active_session() {
        let factory = Arc::new(FakeFactory::default());
        let manager = manager_with_factory(factory.clone());
        let key = key("thread-a");

        let first = manager
            .get_or_start_at(
                key.clone(),
                CLIAgentRuntimeSessionStartOptions::default(),
                1_000,
            )
            .await
            .expect("first start should succeed");
        let second = manager
            .get_or_start_at(
                key.clone(),
                CLIAgentRuntimeSessionStartOptions::default(),
                1_100,
            )
            .await
            .expect("second get should succeed");

        assert!(first.ptr_eq(&second));
        assert_eq!(first.key(), &key);
        assert_eq!(first.instance().generation(), 1);
        assert_eq!(second.instance(), first.instance());
        assert_eq!(factory.starts.load(Ordering::SeqCst), 1);
        assert_eq!(manager.cached_started_at_ms(&key).await, Some(1_000));
        assert_eq!(manager.session_count().await, 1);
    }

    #[tokio::test]
    async fn cli_runtime_manager_restarts_session_when_start_options_change() {
        let factory = Arc::new(FakeFactory::default());
        let manager = manager_with_factory(factory.clone());
        let key = key("thread-a");
        let options_a = CLIAgentRuntimeSessionStartOptions {
            plugin_selection: None,
            cwd: None,
            approval_policy: Some("on-request".to_owned()),
            authorization_scope_fingerprint: Some("scope-a".to_owned()),
            app_server_args: vec!["-c".to_owned(), "model=\"gpt-5-codex\"".to_owned()],
            env: Default::default(),
            selected_skills: Vec::new(),
            elevated_instructions: None,
        };
        let options_b = CLIAgentRuntimeSessionStartOptions {
            plugin_selection: None,
            cwd: None,
            approval_policy: Some("never".to_owned()),
            authorization_scope_fingerprint: Some("scope-b".to_owned()),
            app_server_args: vec!["-c".to_owned(), "model=\"gpt-5\"".to_owned()],
            env: Default::default(),
            selected_skills: Vec::new(),
            elevated_instructions: None,
        };

        let first = manager
            .get_or_start_at(key.clone(), options_a.clone(), 1_000)
            .await
            .expect("first start should succeed");
        let reused = manager
            .get_or_start_at(key.clone(), options_a, 1_100)
            .await
            .expect("same options should reuse");
        let restarted = manager
            .get_or_start_at(key.clone(), options_b, 1_200)
            .await
            .expect("changed options should restart");

        assert!(first.ptr_eq(&reused));
        assert!(!first.ptr_eq(&restarted));
        assert!(restarted.instance().generation() > first.instance().generation());
        assert_eq!(factory.starts.load(Ordering::SeqCst), 2);
        assert_eq!(factory.closes.load(Ordering::SeqCst), 1);
        assert_eq!(manager.session_count().await, 1);
    }

    #[tokio::test]
    async fn codex_mcp_restart_reuses_manifest_and_resumes_changed_manifest() {
        let factory = Arc::new(FakeFactory::default());
        let manager = manager_with_factory(factory.clone());
        let key = key("mcp-semantic-session");
        let options_a = CliSessionLaunchSpec::codex(
            CLIAgentRuntimeSessionStartOptions::default(),
            CliMcpSessionLaunch::Codex(codex_mcp_launch_projection("turn-a", 'a')),
            None,
        );
        let options_b = CliSessionLaunchSpec::codex(
            CLIAgentRuntimeSessionStartOptions::default(),
            CliMcpSessionLaunch::Codex(codex_mcp_launch_projection("turn-b", 'a')),
            Some("native-thread".to_owned()),
        );
        let changed_contract = CliSessionLaunchSpec::codex(
            CLIAgentRuntimeSessionStartOptions::default(),
            CliMcpSessionLaunch::Codex(codex_mcp_launch_projection("turn-c", 'b')),
            Some("native-thread".to_owned()),
        );

        let first = manager
            .get_or_start_with_launch_spec_at(key.clone(), options_a, 1_000)
            .await
            .expect("first semantic projection should start");
        let reused = manager
            .get_or_start_with_launch_spec_at(key.clone(), options_b, 1_100)
            .await
            .expect("same semantic projection should reuse");
        let restarted = manager
            .get_or_start_with_launch_spec_at(key, changed_contract, 1_200)
            .await
            .expect("changed semantic projection should restart");

        assert!(first.ptr_eq(&reused));
        assert!(!first.ptr_eq(&restarted));
        assert_eq!(factory.starts.load(Ordering::SeqCst), 2);
        assert_eq!(factory.closes.load(Ordering::SeqCst), 1);
        let launches = factory.launch_specs.lock().await;
        assert_eq!(launches.len(), 2);
        assert!(matches!(
            &launches[1].continuation,
            CliProviderContinuation::CodexRpcThread {
                native_thread_id: Some(native_thread_id)
            } if native_thread_id == "native-thread"
        ));
    }

    #[tokio::test]
    async fn codex_manifest_transition_empty_nonempty_and_back_restarts() {
        let factory = Arc::new(FakeFactory::default());
        let manager = manager_with_factory(factory.clone());
        let key = key("codex-manifest-transition");
        let empty = |turn_id: &str| {
            CliSessionLaunchSpec::codex(
                CLIAgentRuntimeSessionStartOptions::default(),
                CliMcpSessionLaunch::Codex(codex_empty_mcp_launch_projection(turn_id, 'a')),
                Some("native-thread".to_owned()),
            )
        };
        let non_empty = CliSessionLaunchSpec::codex(
            CLIAgentRuntimeSessionStartOptions::default(),
            CliMcpSessionLaunch::Codex(codex_mcp_launch_projection("turn-b", 'a')),
            Some("native-thread".to_owned()),
        );

        let first = manager
            .get_or_start_with_launch_spec_at(key.clone(), empty("turn-a"), 1_000)
            .await
            .unwrap();
        let non_empty_handle = manager
            .get_or_start_with_launch_spec_at(key.clone(), non_empty, 1_100)
            .await
            .unwrap();
        let final_empty = manager
            .get_or_start_with_launch_spec_at(key, empty("turn-c"), 1_200)
            .await
            .unwrap();

        assert!(!first.ptr_eq(&non_empty_handle));
        assert!(!non_empty_handle.ptr_eq(&final_empty));
        assert_eq!(factory.starts.load(Ordering::SeqCst), 3);
        assert_eq!(factory.closes.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn codex_mcp_restart_failure_never_falls_back_to_stale_generation() {
        let factory = Arc::new(FakeFactory {
            fail_after: Some(1),
            ..FakeFactory::default()
        });
        let manager = manager_with_factory(factory.clone());
        let key = key("restart-failure");
        manager
            .get_or_start_with_launch_spec(
                key.clone(),
                CliSessionLaunchSpec::codex(
                    CLIAgentRuntimeSessionStartOptions::default(),
                    CliMcpSessionLaunch::Codex(codex_mcp_launch_projection("turn-a", 'a')),
                    None,
                ),
            )
            .await
            .unwrap();

        let failure = manager
            .get_or_start_with_launch_spec(
                key.clone(),
                CliSessionLaunchSpec::codex(
                    CLIAgentRuntimeSessionStartOptions::default(),
                    CliMcpSessionLaunch::Codex(codex_mcp_launch_projection("turn-b", 'b')),
                    Some("native-thread".to_owned()),
                ),
            )
            .await;

        assert!(failure.is_err());
        assert!(manager.existing_session(&key).await.is_none());
        assert_eq!(factory.closes.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn claude_mcp_restart_reuses_unchanged_and_resumes_changed_manifest_in_order() {
        let factory = Arc::new(FakeFactory::default());
        let manager = manager_with_factory(factory.clone());
        let key =
            CLIAgentRuntimeSessionKey::new("ws", "claude", "claude-restart").expect("valid key");
        let provider_session_id = uuid::Uuid::new_v4();
        let first_spec = CliSessionLaunchSpec::claude_new(
            CLIAgentRuntimeSessionStartOptions::default(),
            CliMcpSessionLaunch::Claude(claude_mcp_launch_projection("turn-a", 'a')),
            provider_session_id,
        );
        let unchanged = CliSessionLaunchSpec::claude_resume(
            CLIAgentRuntimeSessionStartOptions::default(),
            CliMcpSessionLaunch::Claude(claude_mcp_launch_projection("turn-b", 'a')),
            provider_session_id,
        );
        let changed = CliSessionLaunchSpec::claude_resume(
            CLIAgentRuntimeSessionStartOptions::default(),
            CliMcpSessionLaunch::Claude(claude_mcp_launch_projection("turn-c", 'b')),
            provider_session_id,
        );

        let first = manager
            .get_or_start_with_launch_spec(key.clone(), first_spec)
            .await
            .expect("fresh Claude process");
        let reused = manager
            .get_or_start_with_launch_spec(key.clone(), unchanged)
            .await
            .expect("unchanged Claude launch must reuse");
        let replacement = manager
            .get_or_start_with_launch_spec(key, changed)
            .await
            .expect("changed Claude launch must resume");

        assert!(first.ptr_eq(&reused));
        assert!(!first.ptr_eq(&replacement));
        assert_eq!(factory.starts.load(Ordering::SeqCst), 2);
        assert_eq!(factory.closes.load(Ordering::SeqCst), 1);
        assert_eq!(
            factory.replacement_events.lock().await.as_slice(),
            &[(1, "prepare"), (1, "close"), (1, "confirm")]
        );
        let launches = factory.launch_specs.lock().await;
        assert_eq!(launches.len(), 2);
        assert!(matches!(
            launches[0].continuation,
            CliProviderContinuation::ClaudeNew { provider_session_id: id } if id == provider_session_id
        ));
        assert!(matches!(
            launches[1].continuation,
            CliProviderContinuation::ClaudeResume { provider_session_id: id } if id == provider_session_id
        ));
    }

    #[tokio::test]
    async fn claude_manifest_transition_empty_nonempty_and_back_always_restarts() {
        let factory = Arc::new(FakeFactory::default());
        let manager = manager_with_factory(factory.clone());
        let key = CLIAgentRuntimeSessionKey::new("ws", "claude", "claude-empty-transition")
            .expect("valid key");
        let provider_session_id = uuid::Uuid::new_v4();
        let empty = |turn_id: &str, fresh: bool| {
            let mcp = CliMcpSessionLaunch::Claude(claude_empty_mcp_launch_projection(turn_id, 'a'));
            if fresh {
                CliSessionLaunchSpec::claude_new(
                    CLIAgentRuntimeSessionStartOptions::default(),
                    mcp,
                    provider_session_id,
                )
            } else {
                CliSessionLaunchSpec::claude_resume(
                    CLIAgentRuntimeSessionStartOptions::default(),
                    mcp,
                    provider_session_id,
                )
            }
        };
        let non_empty = CliSessionLaunchSpec::claude_resume(
            CLIAgentRuntimeSessionStartOptions::default(),
            CliMcpSessionLaunch::Claude(claude_mcp_launch_projection("turn-b", 'a')),
            provider_session_id,
        );

        let first = manager
            .get_or_start_with_launch_spec(key.clone(), empty("turn-a", true))
            .await
            .unwrap();
        let second = manager
            .get_or_start_with_launch_spec(key.clone(), non_empty)
            .await
            .unwrap();
        let third = manager
            .get_or_start_with_launch_spec(key, empty("turn-c", false))
            .await
            .unwrap();

        assert!(!first.ptr_eq(&second));
        assert!(!second.ptr_eq(&third));
        assert_eq!(factory.starts.load(Ordering::SeqCst), 3);
        assert_eq!(factory.closes.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn claude_resume_rejection_never_falls_back_to_old_or_empty_conversation() {
        let factory = Arc::new(FakeFactory {
            fail_after: Some(1),
            ..FakeFactory::default()
        });
        let manager = manager_with_factory(factory.clone());
        let key = CLIAgentRuntimeSessionKey::new("ws", "claude", "claude-resume-rejected")
            .expect("valid key");
        let provider_session_id = uuid::Uuid::new_v4();
        manager
            .get_or_start_with_launch_spec(
                key.clone(),
                CliSessionLaunchSpec::claude_new(
                    CLIAgentRuntimeSessionStartOptions::default(),
                    CliMcpSessionLaunch::Claude(claude_mcp_launch_projection("turn-a", 'a')),
                    provider_session_id,
                ),
            )
            .await
            .unwrap();

        let failure = manager
            .get_or_start_with_launch_spec(
                key.clone(),
                CliSessionLaunchSpec::claude_resume(
                    CLIAgentRuntimeSessionStartOptions::default(),
                    CliMcpSessionLaunch::Claude(claude_mcp_launch_projection("turn-b", 'b')),
                    provider_session_id,
                ),
            )
            .await;

        assert!(failure.is_err());
        assert!(manager.existing_session(&key).await.is_none());
        assert_eq!(factory.starts.load(Ordering::SeqCst), 2);
        assert_eq!(factory.closes.load(Ordering::SeqCst), 1);
        let launches = factory.launch_specs.lock().await;
        assert_eq!(launches.len(), 2, "no untyped fallback launch is allowed");
        assert!(matches!(
            launches[1].continuation,
            CliProviderContinuation::ClaudeResume { provider_session_id: id } if id == provider_session_id
        ));
    }

    #[tokio::test]
    async fn claude_resume_waits_for_terminal_verified_replacement_barrier() {
        let factory = Arc::new(FakeFactory {
            fail_replacement_prepare: true,
            ..FakeFactory::default()
        });
        let manager = manager_with_factory(factory.clone());
        let key =
            CLIAgentRuntimeSessionKey::new("ws", "claude", "claude-barrier").expect("valid key");
        let provider_session_id = uuid::Uuid::new_v4();
        let old = manager
            .get_or_start_with_launch_spec(
                key.clone(),
                CliSessionLaunchSpec::claude_new(
                    CLIAgentRuntimeSessionStartOptions::default(),
                    CliMcpSessionLaunch::Claude(claude_mcp_launch_projection("turn-a", 'a')),
                    provider_session_id,
                ),
            )
            .await
            .unwrap();

        let failure = manager
            .get_or_start_with_launch_spec(
                key.clone(),
                CliSessionLaunchSpec::claude_resume(
                    CLIAgentRuntimeSessionStartOptions::default(),
                    CliMcpSessionLaunch::Claude(claude_mcp_launch_projection("turn-b", 'b')),
                    provider_session_id,
                ),
            )
            .await;

        assert!(failure.is_err());
        let still_current = manager.existing_session(&key).await.unwrap();
        assert!(old.ptr_eq(&still_current));
        assert_eq!(factory.starts.load(Ordering::SeqCst), 1);
        assert_eq!(factory.closes.load(Ordering::SeqCst), 0);
        assert_eq!(
            factory.replacement_events.lock().await.as_slice(),
            &[(1, "prepare")]
        );
    }

    #[tokio::test]
    async fn claude_resume_rejects_changed_manifest_without_spawn_time_resume() {
        let factory = Arc::new(FakeFactory::default());
        let manager = manager_with_factory(factory.clone());
        let key = CLIAgentRuntimeSessionKey::new("ws", "claude", "claude-resume-required")
            .expect("valid key");
        let provider_session_id = uuid::Uuid::new_v4();
        let old = manager
            .get_or_start_with_launch_spec(
                key.clone(),
                CliSessionLaunchSpec::claude_new(
                    CLIAgentRuntimeSessionStartOptions::default(),
                    CliMcpSessionLaunch::Claude(claude_mcp_launch_projection("turn-a", 'a')),
                    provider_session_id,
                ),
            )
            .await
            .unwrap();
        let rejected = manager
            .get_or_start_with_launch_spec(
                key.clone(),
                CliSessionLaunchSpec::claude_new(
                    CLIAgentRuntimeSessionStartOptions::default(),
                    CliMcpSessionLaunch::Claude(claude_mcp_launch_projection("turn-b", 'b')),
                    provider_session_id,
                ),
            )
            .await;

        assert!(rejected.is_err());
        assert!(old.ptr_eq(&manager.existing_session(&key).await.unwrap()));
        assert_eq!(factory.starts.load(Ordering::SeqCst), 1);
        assert_eq!(factory.closes.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn management_and_fork_acquisition_never_clobbers_mcp_session() {
        for (key, launch, approval_policy) in [
            (
                key("management-no-clobber"),
                CliSessionLaunchSpec::codex(
                    CLIAgentRuntimeSessionStartOptions::default(),
                    CliMcpSessionLaunch::Codex(codex_mcp_launch_projection("turn-a", 'a')),
                    Some("native-thread".to_owned()),
                ),
                "different-management-policy",
            ),
            (
                CLIAgentRuntimeSessionKey::new("ws", "claude", "claude-management")
                    .expect("valid key"),
                CliSessionLaunchSpec::claude_new(
                    CLIAgentRuntimeSessionStartOptions::default(),
                    CliMcpSessionLaunch::Claude(claude_mcp_launch_projection("turn-a", 'a')),
                    uuid::Uuid::new_v4(),
                ),
                "management-defaults-must-not-replace",
            ),
        ] {
            let factory = Arc::new(FakeFactory::default());
            let manager = manager_with_factory(factory.clone());
            let active = manager
                .get_or_start_with_launch_spec(key.clone(), launch)
                .await
                .unwrap();
            let management = manager
                .existing_or_start_management(
                    key,
                    CliSessionLaunchSpec::codex_management(CLIAgentRuntimeSessionStartOptions {
                        approval_policy: Some(approval_policy.to_owned()),
                        ..Default::default()
                    }),
                )
                .await
                .unwrap();
            assert!(active.ptr_eq(&management));
            assert_eq!(factory.starts.load(Ordering::SeqCst), 1);
            assert_eq!(factory.closes.load(Ordering::SeqCst), 0);
        }

        // EOF retains its owner without a ready handle. Management must drain
        // it both while cleanup is delayed and after cleanup already completed.
        for drain_before_acquire in [false, true] {
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let factory = Arc::new(FakeFactory {
                close_started: Some(entered.clone()),
                close_release: Some(release.clone()),
                ..Default::default()
            });
            let manager = manager_with_factory(factory.clone());
            let key = key("management-after-eof");
            let active = manager.get_or_start(key.clone()).await.unwrap();
            let old_instance = active.instance().clone();
            let captured = manager.capture_stop_owner(&old_instance).unwrap();
            assert!(manager.remove_if_generation(&old_instance).await);
            entered.notified().await;
            assert!(manager.existing_session(&key).await.is_none());
            assert_eq!(manager.stop_inventory("ws").len(), 1);
            assert!(!captured.0.stopped.load(Ordering::Acquire));
            if drain_before_acquire {
                release.notify_one();
                // Actual completion, without manager release, models EOF drain
                // finishing before the next management request arrives.
                captured
                    .0
                    .close_and_wait(manager.lifecycle.clone())
                    .await
                    .unwrap();
                assert!(captured.0.stopped.load(Ordering::Acquire));
                assert_eq!(manager.stop_inventory("ws").len(), 1);
            }
            let mut acquisition = Box::pin(manager.existing_or_start_management(
                key.clone(),
                CliSessionLaunchSpec::codex_management(Default::default()),
            ));
            let replacement = if drain_before_acquire {
                acquisition.await.unwrap()
            } else {
                assert!(futures_util::poll!(&mut acquisition).is_pending());
                assert_eq!(factory.starts.load(Ordering::SeqCst), 1);
                assert_eq!(manager.stop_inventory("ws")[0].instance(), &old_instance);
                // Cancelling this observer must not cancel the owned drain or
                // acknowledge completion. The next acquisition joins it again.
                drop(acquisition);
                let mut retry = Box::pin(manager.existing_or_start_management(
                    key.clone(),
                    CliSessionLaunchSpec::codex_management(Default::default()),
                ));
                assert!(futures_util::poll!(&mut retry).is_pending());
                assert!(!captured.0.stopped.load(Ordering::Acquire));
                assert_eq!(factory.starts.load(Ordering::SeqCst), 1);
                release.notify_one();
                retry.await.unwrap()
            };
            assert!(captured.0.stopped.load(Ordering::Acquire));
            assert_ne!(replacement.instance(), &old_instance);
            assert_eq!(factory.starts.load(Ordering::SeqCst), 2);
            assert_eq!(factory.closes.load(Ordering::SeqCst), 1);
            assert_eq!(manager.stop_inventory("ws").len(), 1);
            assert_eq!(
                manager.stop_inventory("ws")[0].instance(),
                replacement.instance()
            );
            assert!(!manager.remove_if_generation(&old_instance).await);
            assert!(manager.is_current_instance(replacement.instance()).await);
        }
    }

    #[tokio::test]
    async fn cli_runtime_generation_compare_and_swap_cannot_remove_replacement() {
        let factory = Arc::new(FakeFactory::default());
        let manager = manager_with_factory(factory);
        let key = key("generation-cas");
        let first = manager
            .get_or_start_with_options(key.clone(), CLIAgentRuntimeSessionStartOptions::default())
            .await
            .unwrap();
        // Model a metadata write waiting for its SQL writer: retirement of A
        // must wait, while unrelated session B remains fully accessible.
        let commit = manager
            .current_instance_guard(first.instance())
            .await
            .unwrap();
        let mut replacement = Box::pin(manager.get_or_start_with_options(
            key.clone(),
            CLIAgentRuntimeSessionStartOptions {
                approval_policy: Some("never".to_owned()),
                ..Default::default()
            },
        ));
        assert!(futures_util::poll!(&mut replacement).is_pending());
        let other_key =
            super::CLIAgentRuntimeSessionKey::new("workspace", "codex", "other").unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            let other = manager.get_or_start(other_key.clone()).await.unwrap();
            assert!(manager.existing_session(&other_key).await.is_some());
            assert!(
                manager
                    .close_session_instance(other.instance())
                    .await
                    .unwrap()
            );
        })
        .await
        .unwrap();
        assert!(manager.is_current_instance(first.instance()).await);
        drop(commit);
        let replacement = replacement.await.unwrap();
        assert!(
            manager
                .current_instance_guard(first.instance())
                .await
                .is_none()
        );
        assert!(!manager.remove_if_generation(first.instance()).await);
        let current = manager.existing_session(&key).await.unwrap();
        assert_eq!(current.instance(), replacement.instance());
        assert!(manager.remove_if_generation(replacement.instance()).await);
        assert!(manager.existing_session(&key).await.is_none());
        assert_eq!(manager.stop_inventory("ws").len(), 1);
        manager
            .close_session_instance(replacement.instance())
            .await
            .unwrap();
        assert!(manager.stop_inventory("ws").is_empty());
    }

    #[tokio::test]
    async fn captured_stop_and_requested_closes_cancel_startup_before_waiting_for_key_lock() {
        for mode in ["strict", "instance", "cutoff"] {
            let entered = Arc::new(Notify::new());
            let factory = Arc::new(FakeFactory {
                startup_wait_for_cancel: true,
                startup_entered: Some(entered.clone()),
                ..Default::default()
            });
            let manager = Arc::new(manager_with_factory(factory.clone()));
            let key = key(mode);
            let starter = {
                let manager = manager.clone();
                let key = key.clone();
                tokio::spawn(async move {
                    manager
                        .get_or_start_at(key, CLIAgentRuntimeSessionStartOptions::default(), 1_000)
                        .await
                })
            };
            entered.notified().await;
            let captured = manager.stop_inventory("ws").pop().unwrap();
            assert!(!captured.0.ready.load(Ordering::Acquire));
            tokio::time::timeout(Duration::from_secs(1), async {
                match mode {
                    "strict" => manager
                        .stop_and_wait(
                            &captured,
                            tokio::time::Instant::now() + Duration::from_secs(1),
                        )
                        .await
                        .unwrap(),
                    "instance" => {
                        assert!(
                            manager
                                .close_session_instance(captured.instance())
                                .await
                                .unwrap()
                        );
                    }
                    _ => {
                        assert!(
                            manager
                                .close_session_if_started_at_or_before(&key, 1_000)
                                .await
                                .unwrap()
                        );
                    }
                }
            })
            .await
            .expect("startup cancellation must not depend on the startup key lock");
            assert!(starter.await.unwrap().is_err());
            assert!(captured.0.closing.load(Ordering::Acquire));
            assert!(!captured.0.ready.load(Ordering::Acquire));
            assert!(manager.stop_inventory("ws").is_empty());
            assert_eq!(factory.closes.load(Ordering::SeqCst), 1);
        }
    }

    #[tokio::test]
    async fn startup_stop_deadline_and_cancelled_waiter_retain_closing_before_key_lock() {
        for cancel_waiter in [false, true] {
            let entered = Arc::new(Notify::new());
            let cancelled = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let factory = Arc::new(FakeFactory {
                startup_wait_for_cancel: true,
                startup_entered: Some(entered.clone()),
                startup_cancel_seen: Some(cancelled.clone()),
                startup_cancel_release: Some(release.clone()),
                ..Default::default()
            });
            let manager = Arc::new(manager_with_factory(factory.clone()));
            let key = key("startup-stop-deadline");
            let starter = {
                let manager = manager.clone();
                let key = key.clone();
                tokio::spawn(async move { manager.get_or_start(key).await })
            };
            entered.notified().await;
            let captured = manager.stop_inventory("ws").pop().unwrap();
            let waiter = {
                let manager = manager.clone();
                let captured = captured.clone();
                tokio::spawn(async move {
                    manager
                        .stop_and_wait(
                            &captured,
                            tokio::time::Instant::now()
                                + if cancel_waiter {
                                    Duration::from_secs(60)
                                } else {
                                    Duration::from_millis(25)
                                },
                        )
                        .await
                })
            };
            tokio::time::timeout(Duration::from_secs(1), cancelled.notified())
                .await
                .expect("stop must signal the factory while startup still owns the lock");
            if cancel_waiter {
                waiter.abort();
                assert!(waiter.await.unwrap_err().is_cancelled());
            } else {
                assert!(waiter.await.unwrap().is_err());
            }
            assert!(!starter.is_finished());
            assert!(captured.0.closing.load(Ordering::Acquire));
            assert!(!captured.0.ready.load(Ordering::Acquire));
            assert!(captured.0.startup.check_admission().is_err());
            assert_eq!(manager.stop_inventory("ws").len(), 1);
            assert!(manager.existing_session(&key).await.is_none());
            // A factory returning a session after cancellation must never
            // publish Ready. The retained cleanup still joins/closes it once.
            release.notify_one();
            assert!(starter.await.unwrap().is_err());
            manager
                .stop_and_wait(
                    &captured,
                    tokio::time::Instant::now() + Duration::from_secs(1),
                )
                .await
                .unwrap();
            assert!(manager.stop_inventory("ws").is_empty());
            assert!(!captured.0.ready.load(Ordering::Acquire));
            assert_eq!(factory.closes.load(Ordering::SeqCst), 1);
        }
    }

    #[tokio::test]
    async fn callback_stop_closes_admission_without_waiting_for_itself_or_reentrant_key() {
        let factory = Arc::new(FakeFactory::default());
        let manager = Arc::new(manager_with_factory(factory.clone()));
        let key = key("callback-stop");
        let handle = manager.get_or_start(key.clone()).await.unwrap();
        let captured = manager.capture_stop_owner(handle.instance()).unwrap();
        let (done, completion) = tokio::sync::oneshot::channel();
        let callback_manager = manager.clone();
        let callback_owner = captured.clone();
        assert!(manager.spawn_instance_work(handle.instance(), async move {
            assert!(callback_manager.get_or_start(key).await.is_err());
            assert!(
                callback_manager
                    .stop_and_wait(
                        &callback_owner,
                        tokio::time::Instant::now() + Duration::from_secs(1)
                    )
                    .await
                    .is_err()
            );
            assert!(
                callback_manager
                    .close_session_instance(callback_owner.instance())
                    .await
                    .is_err()
            );
            assert!(callback_owner.0.closing.load(Ordering::Acquire));
            done.send(()).unwrap();
        }));
        tokio::time::timeout(Duration::from_secs(1), completion)
            .await
            .unwrap()
            .unwrap();
        manager
            .stop_and_wait(
                &captured,
                tokio::time::Instant::now() + Duration::from_secs(1),
            )
            .await
            .unwrap();
        assert!(manager.stop_inventory("ws").is_empty());
        assert_eq!(factory.closes.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn strict_stop_deadline_keeps_closing_inventory_until_actual_completion() {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let factory = Arc::new(FakeFactory {
            close_started: Some(entered.clone()),
            close_release: Some(release.clone()),
            ..Default::default()
        });
        let manager = Arc::new(manager_with_factory(factory.clone()));
        let key = key("strict-deadline");
        let handle = manager.get_or_start(key.clone()).await.unwrap();
        let captured = manager.capture_stop_owner(handle.instance()).unwrap();
        let waiter = {
            let manager = manager.clone();
            let captured = captured.clone();
            tokio::spawn(async move {
                manager
                    .stop_and_wait(
                        &captured,
                        tokio::time::Instant::now() + Duration::from_millis(25),
                    )
                    .await
            })
        };
        entered.notified().await;
        assert!(waiter.await.unwrap().is_err());
        assert_eq!(manager.stop_inventory("ws").len(), 1);
        assert!(manager.existing_session(&key).await.is_none());
        assert_eq!(factory.starts.load(Ordering::SeqCst), 1);
        release.notify_one();
        manager
            .stop_and_wait(
                &captured,
                tokio::time::Instant::now() + Duration::from_secs(1),
            )
            .await
            .unwrap();
        assert!(manager.stop_inventory("ws").is_empty());
        assert_eq!(factory.closes.load(Ordering::SeqCst), 1);
        manager.get_or_start(key).await.unwrap();
        assert_eq!(factory.starts.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn captured_stop_owner_cannot_stop_a_replacement_and_shutdown_closes_start_admission() {
        let factory = Arc::new(FakeFactory::default());
        let manager = manager_with_factory(factory.clone());
        let key = key("captured-stop");
        let old = manager.get_or_start(key.clone()).await.unwrap();
        let captured = manager.capture_stop_owner(old.instance()).unwrap();
        manager
            .close_session_instance(old.instance())
            .await
            .unwrap();
        let replacement = manager.get_or_start(key.clone()).await.unwrap();
        manager
            .stop_and_wait(
                &captured,
                tokio::time::Instant::now() + Duration::from_secs(1),
            )
            .await
            .unwrap();
        assert!(manager.is_current_instance(replacement.instance()).await);
        assert_eq!(factory.closes.load(Ordering::SeqCst), 1);
        manager.close_all().await.unwrap();
        assert!(manager.get_or_start(key).await.is_err());
        assert_eq!(factory.starts.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn cli_runtime_generation_origin_bound_responder_never_uses_replacement_process() {
        let factory = Arc::new(FakeFactory::default());
        let responses = factory.responses.clone();
        let manager = manager_with_factory(factory);
        let key = key("origin-responder");
        let old = manager
            .get_or_start_with_options(key.clone(), CLIAgentRuntimeSessionStartOptions::default())
            .await
            .unwrap();
        let responder = CLIAgentRuntimeMachineRequestResponder::from_handle(old.clone(), json!(7));
        let replacement = manager
            .get_or_start_with_options(
                key,
                CLIAgentRuntimeSessionStartOptions {
                    approval_policy: Some("never".to_owned()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        responder
            .respond(json!({"decision": "cancel"}))
            .await
            .unwrap();
        let responses = responses.lock().await;
        assert_eq!(
            responses.as_slice(),
            &[(1, json!(7), json!({"decision": "cancel"}))]
        );
        assert_ne!(responder.instance(), replacement.instance());
    }

    #[tokio::test]
    async fn stale_process_event_is_fenced_after_codex_and_claude_replacement() {
        for runtime_id in ["codex", "claude"] {
            let factory = Arc::new(FakeFactory::default());
            let manager = manager_with_factory(factory);
            let key = CLIAgentRuntimeSessionKey::new("ws", runtime_id, "replacement-race")
                .expect("valid key");
            let old = manager
                .get_or_start_with_options(
                    key.clone(),
                    CLIAgentRuntimeSessionStartOptions::default(),
                )
                .await
                .unwrap();
            let replacement = manager
                .get_or_start_with_options(
                    key,
                    CLIAgentRuntimeSessionStartOptions {
                        approval_policy: Some("never".to_owned()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();

            assert!(!manager.is_current_instance(old.instance()).await);
            assert!(manager.is_current_instance(replacement.instance()).await);
            assert!(
                !manager
                    .close_session_instance(old.instance())
                    .await
                    .unwrap()
            );
            assert!(manager.is_current_instance(replacement.instance()).await);
        }
    }

    #[tokio::test]
    async fn acp_continuation_pins_only_the_owner_with_matching_governing_instructions() {
        use pioneer_cli_agent_runtime::instructions::CLIRuntimeElevatedInstructions;
        use sha2::{Digest, Sha256};
        let factory = Arc::new(FakeFactory::default());
        let manager = manager_with_factory(factory.clone());
        let key = CLIAgentRuntimeSessionKey::new("ws", "acp", "thread").unwrap();
        let launch = |text: &str, id: Option<&str>| {
            let instructions = CLIRuntimeElevatedInstructions::try_new(
                text,
                hex::encode(Sha256::digest(text.as_bytes())),
            )
            .unwrap();
            CliSessionLaunchSpec::acp(
                CLIAgentRuntimeSessionStartOptions {
                    elevated_instructions: Some(instructions),
                    ..Default::default()
                },
                CliMcpSessionLaunch::Disabled,
                id.map(str::to_owned),
                None,
            )
        };
        let first = manager
            .get_or_start_with_launch_spec(key.clone(), launch("first", None))
            .await
            .unwrap();
        let same = manager
            .reusable_acp_session(&key, &launch("first", Some("native-1")))
            .await
            .unwrap();
        assert_eq!(first.instance(), same.instance());
        assert!(
            manager
                .reusable_acp_session(&key, &launch("first", Some("foreign")))
                .await
                .is_none()
        );
        assert!(
            manager
                .reusable_acp_session(&key, &launch("updated", Some("native-1")))
                .await
                .is_none()
        );
        assert_eq!(factory.starts.load(Ordering::SeqCst), 1);
        manager.close_session(&key).await.unwrap();
        let replacement = manager
            .get_or_start_with_launch_spec(key.clone(), launch("updated", None))
            .await
            .unwrap();
        assert_ne!(first.instance(), replacement.instance());
        assert!(
            manager
                .reusable_acp_session(&key, &launch("updated", Some("native-1")))
                .await
                .is_none()
        );
        assert!(
            manager
                .reusable_acp_session(&key, &launch("updated", Some("native-2")))
                .await
                .is_some()
        );
    }

    #[tokio::test]
    async fn cli_runtime_manager_restarts_session_when_selected_skills_change() {
        let factory = Arc::new(FakeFactory::default());
        let manager = manager_with_factory(factory.clone());
        let key = key("thread-skill-mode");
        let normal = CLIAgentRuntimeSessionStartOptions::default();
        let skill_enabled = CLIAgentRuntimeSessionStartOptions {
            selected_skills: vec![crate::cli_runtime::skills::CliRuntimeSelectedSkill {
                plugin_id: None,
                package_owner: None,
                install_name: "selected".to_owned(),
                installed_path: std::path::PathBuf::from("/tmp/selected"),
                source_folder_hash: "selected-hash".to_owned(),
            }],
            ..Default::default()
        };

        manager
            .get_or_start_at(key.clone(), normal, 1_000)
            .await
            .unwrap();
        manager
            .get_or_start_at(key, skill_enabled, 1_001)
            .await
            .unwrap();
        assert_eq!(factory.starts.load(Ordering::SeqCst), 2);
        assert_eq!(factory.closes.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn claude_skill_projection_reuses_session_and_restarts_for_real_changes() {
        use crate::cli_runtime::continuation::requires_restart;
        use crate::cli_runtime::skills::{
            CliRuntimeSelectedSkill, normalize_cli_runtime_selected_skills,
        };
        let factory = Arc::new(FakeFactory::default());
        let manager = manager_with_factory(factory.clone());
        let key = CLIAgentRuntimeSessionKey::new("ws", "claude", "restored-skills").unwrap();
        let selected = normalize_cli_runtime_selected_skills(
            [
                "html",
                "pioneer-system-html",
                "pioneer-system-tasks",
                "pioneer-system-subagents",
            ]
            .map(|name| CliRuntimeSelectedSkill {
                plugin_id: None,
                package_owner: None,
                install_name: name.to_owned(),
                installed_path: std::path::PathBuf::from("/native/skills").join(name),
                source_folder_hash: format!("hash-{name}"),
            }),
        )
        .unwrap();
        let mut current = CliSessionLaunchSpec::claude_new(
            CLIAgentRuntimeSessionStartOptions {
                selected_skills: selected.clone(),
                ..Default::default()
            },
            CliMcpSessionLaunch::Claude(claude_mcp_launch_projection("skill-turn", 'a')),
            uuid::Uuid::new_v4(),
        );
        let mut resumed_options = current.options.clone();
        resumed_options.selected_skills =
            normalize_cli_runtime_selected_skills(selected.into_iter().rev()).unwrap();
        let resumed = CliSessionLaunchSpec::claude_resume(
            resumed_options,
            current.mcp.clone(),
            current.continuation.claude_provider_session_id().unwrap(),
        );
        assert!(!requires_restart(&current, &resumed));
        let mut handle = manager
            .get_or_start_with_launch_spec(key.clone(), current.clone())
            .await
            .unwrap();
        let reused = manager
            .get_or_start_with_launch_spec(key.clone(), resumed.clone())
            .await
            .unwrap();
        assert!(handle.ptr_eq(&reused));
        assert_eq!(handle.instance(), reused.instance());
        assert_eq!(factory.starts.load(Ordering::SeqCst), 1);
        assert_eq!(factory.closes.load(Ordering::SeqCst), 0);
        assert!(factory.replacement_events.lock().await.is_empty());
        current = resumed;
        for (index, change) in ["composition", "path", "source_folder_hash"]
            .into_iter()
            .enumerate()
        {
            let mut changed = current.clone();
            match change {
                "composition" => {
                    changed
                        .options
                        .selected_skills
                        .retain(|skill| skill.install_name != "html");
                }
                "path" => {
                    changed
                        .options
                        .selected_skills
                        .iter_mut()
                        .find(|skill| skill.install_name == "pioneer-system-html")
                        .unwrap()
                        .installed_path = "/native/replaced-skill".into()
                }
                _ => {
                    changed
                        .options
                        .selected_skills
                        .iter_mut()
                        .find(|skill| skill.install_name == "pioneer-system-html")
                        .unwrap()
                        .source_folder_hash = "changed-content".to_owned()
                }
            }
            assert!(requires_restart(&current, &changed), "{change}");
            let replacement = manager
                .get_or_start_with_launch_spec(key.clone(), changed.clone())
                .await
                .unwrap();
            assert_ne!(handle.instance(), replacement.instance(), "{change}");
            assert_eq!(factory.starts.load(Ordering::SeqCst), index + 2, "{change}");
            assert_eq!(factory.closes.load(Ordering::SeqCst), index + 1, "{change}");
            let events = factory.replacement_events.lock().await;
            assert_eq!(
                &events[events.len() - 3..],
                &[
                    (index + 1, "prepare"),
                    (index + 1, "close"),
                    (index + 1, "confirm")
                ]
            );
            drop(events);
            current = changed;
            handle = replacement;
        }
    }

    #[tokio::test]
    async fn cli_runtime_concurrency_same_key_starts_once() {
        let release = Arc::new(Notify::new());
        let factory = Arc::new(FakeFactory {
            release: Some(release.clone()),
            ..FakeFactory::default()
        });
        let manager = Arc::new(manager_with_factory(factory.clone()));
        let key = key("thread-concurrent");

        let first = {
            let manager = manager.clone();
            let key = key.clone();
            tokio::spawn(async move {
                manager
                    .get_or_start_at(key, CLIAgentRuntimeSessionStartOptions::default(), 1_000)
                    .await
            })
        };
        let second = {
            let manager = manager.clone();
            let key = key.clone();
            tokio::spawn(async move {
                manager
                    .get_or_start_at(key, CLIAgentRuntimeSessionStartOptions::default(), 1_010)
                    .await
            })
        };

        while factory.starts.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        release.notify_waiters();

        let first = first
            .await
            .expect("first task should join")
            .expect("first get should succeed");
        let second = second
            .await
            .expect("second task should join")
            .expect("second get should succeed");

        assert!(first.ptr_eq(&second));
        assert_eq!(factory.starts.load(Ordering::SeqCst), 1);
        assert_eq!(manager.session_count().await, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn idle_eviction_checks_ttl_and_actual_provider_kind() {
        let factory = Arc::new(FakeFactory::default());
        let manager = manager_with_factory(factory.clone());
        let old = manager.get_or_start(key("old")).await.unwrap();
        let old_instance = old.instance().clone();
        drop(old);
        for (runtime_id, launch) in [
            (
                "claude",
                CliSessionLaunchSpec::claude_new(
                    Default::default(),
                    CliMcpSessionLaunch::Disabled,
                    uuid::Uuid::new_v4(),
                ),
            ),
            (
                "opencode",
                CliSessionLaunchSpec::opencode(
                    Default::default(),
                    CliMcpSessionLaunch::ManagementOnly,
                    None,
                ),
            ),
        ] {
            manager
                .get_or_start_with_launch_spec(
                    CLIAgentRuntimeSessionKey::new("ws", runtime_id, "other-provider").unwrap(),
                    launch,
                )
                .await
                .unwrap();
        }
        tokio::time::advance(Duration::from_millis(800)).await;
        let fresh = key("fresh");
        manager.get_or_start(fresh.clone()).await.unwrap();
        assert!(manager.idle_codex_sessions().await.is_empty());
        tokio::time::advance(Duration::from_millis(200)).await;
        assert_eq!(
            manager.idle_codex_sessions().await,
            vec![old_instance.clone()]
        );
        assert!(
            manager
                .close_idle_codex_session(&old_instance)
                .await
                .unwrap()
        );
        assert!(
            !manager
                .close_idle_codex_session(&old_instance)
                .await
                .unwrap()
        );
        assert_eq!(factory.closes.load(Ordering::SeqCst), 1);
        assert_eq!(manager.session_count().await, 3);
        assert!(manager.close_session(&fresh).await.unwrap());
    }

    #[tokio::test(start_paused = true)]
    async fn idle_candidates_recheck_management_use_release_and_replacement_generation() {
        let factory = Arc::new(FakeFactory::default());
        let manager = manager_with_factory(factory.clone());
        let key = key("candidate-races");
        let handle = manager
            .existing_or_start_management(
                key.clone(),
                CliSessionLaunchSpec::codex_management(Default::default()),
            )
            .await
            .unwrap();
        let first = handle.instance().clone();
        drop(handle);
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(manager.idle_codex_sessions().await, vec![first.clone()]);
        // The candidate was selected before a management operation acquired it.
        let management = manager
            .existing_or_start_management(
                key.clone(),
                CliSessionLaunchSpec::codex_management(Default::default()),
            )
            .await
            .unwrap();
        tokio::time::advance(Duration::from_secs(10)).await;
        assert!(!manager.close_idle_codex_session(&first).await.unwrap());
        drop(management);
        assert!(!manager.close_idle_codex_session(&first).await.unwrap());
        tokio::time::advance(Duration::from_secs(1)).await;
        let commit = manager.current_instance_guard(&first).await.unwrap();
        assert!(!manager.close_idle_codex_session(&first).await.unwrap());
        drop(commit);
        let replacement = manager
            .get_or_start_with_options(
                key.clone(),
                CLIAgentRuntimeSessionStartOptions {
                    approval_policy: Some("never".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let current = replacement.instance().clone();
        drop(replacement);
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(!manager.close_idle_codex_session(&first).await.unwrap());
        assert!(!manager.remove_if_generation(&first).await);
        assert!(manager.is_current_instance(&current).await);
        assert!(manager.close_idle_codex_session(&current).await.unwrap());
        assert_eq!(factory.closes.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn idle_close_keeps_start_lock_until_lifecycle_finishes() {
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let factory = Arc::new(FakeFactory {
            close_started: Some(started.clone()),
            close_release: Some(release.clone()),
            ..Default::default()
        });
        let manager = Arc::new(manager_with_factory(factory.clone()));
        let key = key("closing");
        let old = manager.get_or_start(key.clone()).await.unwrap();
        let instance = old.instance().clone();
        drop(old);
        tokio::time::advance(Duration::from_secs(1)).await;
        let close = {
            let manager = manager.clone();
            tokio::spawn(async move { manager.close_idle_codex_session(&instance).await })
        };
        started.notified().await;
        let mut next = Box::pin(manager.get_or_start(key));
        assert!(futures_util::poll!(&mut next).is_pending());
        assert_eq!(factory.starts.load(Ordering::SeqCst), 1);
        release.notify_one();
        assert!(close.await.unwrap().unwrap());
        next.await.unwrap();
        assert_eq!(factory.starts.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn cli_runtime_manager_closes_sessions_not_proven_newer_than_receipt() {
        for (started_at_ms, cutoff_ms, expected_closed) in [
            (1_000, 999, false),
            (1_000, 1_000, true),
            (1_000, 1_001, true),
        ] {
            let factory = Arc::new(FakeFactory::default());
            let manager = manager_with_factory(factory.clone());
            let key = key(&format!("freshness-{started_at_ms}-{cutoff_ms}"));
            manager
                .get_or_start_at(
                    key.clone(),
                    CLIAgentRuntimeSessionStartOptions::default(),
                    started_at_ms,
                )
                .await
                .unwrap();
            assert_eq!(
                manager
                    .close_session_if_started_at_or_before(&key, cutoff_ms)
                    .await
                    .unwrap(),
                expected_closed
            );
            assert_eq!(
                factory.closes.load(Ordering::SeqCst),
                usize::from(expected_closed)
            );
            assert_eq!(manager.session_count().await, usize::from(!expected_closed));
        }

        let factory = Arc::new(FakeFactory::default());
        let manager = manager_with_factory(factory);
        assert!(
            !manager
                .close_session_if_started_at_or_before(&key("missing"), u64::MAX)
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn cli_runtime_manager_freshness_close_serializes_concurrent_restart() {
        let close_started = Arc::new(Notify::new());
        let close_release = Arc::new(Notify::new());
        let factory = Arc::new(FakeFactory {
            close_started: Some(close_started.clone()),
            close_release: Some(close_release.clone()),
            ..FakeFactory::default()
        });
        let manager = Arc::new(manager_with_factory(factory.clone()));
        let key = key("freshness-concurrent");
        manager
            .get_or_start_at(
                key.clone(),
                CLIAgentRuntimeSessionStartOptions::default(),
                1_000,
            )
            .await
            .unwrap();

        let closer = {
            let manager = manager.clone();
            let key = key.clone();
            tokio::spawn(async move {
                manager
                    .close_session_if_started_at_or_before(&key, 1_000)
                    .await
            })
        };
        close_started.notified().await;
        let starter = {
            let manager = manager.clone();
            let key = key.clone();
            tokio::spawn(async move {
                manager
                    .get_or_start_at(key, CLIAgentRuntimeSessionStartOptions::default(), 2_000)
                    .await
            })
        };
        tokio::task::yield_now().await;
        assert_eq!(factory.starts.load(Ordering::SeqCst), 1);
        close_release.notify_waiters();
        assert!(closer.await.unwrap().unwrap());
        starter.await.unwrap().unwrap();
        assert_eq!(factory.closes.load(Ordering::SeqCst), 1);
        assert_eq!(factory.starts.load(Ordering::SeqCst), 2);
        assert_eq!(manager.cached_started_at_ms(&key).await, Some(2_000));
        assert_eq!(manager.session_count().await, 1);
    }

    #[tokio::test]
    async fn cli_runtime_manager_close_all_releases_all_sessions() {
        let factory = Arc::new(FakeFactory::default());
        let manager = manager_with_factory(factory.clone());

        manager
            .get_or_start_at(
                key("thread-a"),
                CLIAgentRuntimeSessionStartOptions::default(),
                1_000,
            )
            .await
            .expect("session a should start");
        manager
            .get_or_start_at(
                key("thread-b"),
                CLIAgentRuntimeSessionStartOptions::default(),
                1_000,
            )
            .await
            .expect("session b should start");

        let closed = manager.close_all().await.expect("close all should succeed");
        assert_eq!(closed, 2);
        assert_eq!(factory.closes.load(Ordering::SeqCst), 2);
        assert_eq!(manager.session_count().await, 0);
    }

    // C2 source regression: NOT_RUN / NOT_COMPILED.
    #[tokio::test]
    async fn owned_selection_is_visible_before_factory_await_and_revision_change_restarts() {
        let entered = Arc::new(Notify::new());
        let factory = Arc::new(FakeFactory {
            startup_wait_for_cancel: true,
            startup_entered: Some(entered.clone()),
            ..Default::default()
        });
        let manager = Arc::new(manager_with_factory(factory));
        let selection = pioneer_protocol::PluginSelectionSnapshot {
            parents: vec![pioneer_protocol::PluginSelectedParent {
                kind: pioneer_protocol::PackageKind::Plugin,
                id: "parent".into(),
                revision: 1,
            }],
            children: Vec::new(),
            phase: "ready".into(),
        };
        let starter = {
            let manager = manager.clone();
            let selection = selection.clone();
            tokio::spawn(async move {
                manager
                    .get_or_start_at(
                        key("owned-startup"),
                        CLIAgentRuntimeSessionStartOptions {
                            plugin_selection: Some(selection),
                            ..Default::default()
                        },
                        1_000,
                    )
                    .await
            })
        };
        entered.notified().await;
        assert!(
            manager
                .plugin_stop_inventory("other-workspace", "parent")
                .is_empty()
        );
        assert!(
            manager
                .plugin_stop_inventory("ws", "other-parent")
                .is_empty()
        );
        let owner = manager.plugin_stop_inventory("ws", "parent").pop().unwrap();
        assert!(!owner.0.ready.load(Ordering::Acquire));
        assert_eq!(
            manager
                .plugin_selection_for_instance(owner.instance())
                .unwrap(),
            Some(selection.clone())
        );
        manager
            .stop_and_wait(&owner, tokio::time::Instant::now() + Duration::from_secs(1))
            .await
            .unwrap();
        assert!(starter.await.unwrap().is_err());
        assert!(manager.plugin_stop_inventory("ws", "parent").is_empty());

        let factory = Arc::new(FakeFactory::default());
        let manager = manager_with_factory(factory.clone());
        let options = CLIAgentRuntimeSessionStartOptions {
            plugin_selection: Some(selection.clone()),
            ..Default::default()
        };
        let original = manager
            .get_or_start_at(key("owned-reuse"), options.clone(), 1_000)
            .await
            .unwrap();
        manager
            .admit_turn_owner(original.instance(), "old-turn")
            .unwrap();
        let captured = manager.capture_stop_owner(original.instance()).unwrap();
        assert!(captured.owns_turn("old-turn"));
        let reused = manager
            .get_or_start_at(key("owned-reuse"), options.clone(), 1_100)
            .await
            .unwrap();
        assert_eq!(original.instance(), reused.instance());
        let mut revised = options;
        revised.plugin_selection.as_mut().unwrap().parents[0].revision = 2;
        let replacement = manager
            .get_or_start_at(key("owned-reuse"), revised, 1_200)
            .await
            .unwrap();
        manager
            .admit_turn_owner(replacement.instance(), "replacement-turn")
            .unwrap();
        let replacement_owner = manager.capture_stop_owner(replacement.instance()).unwrap();
        assert!(!replacement_owner.owns_turn("old-turn"));
        assert!(replacement_owner.owns_turn("replacement-turn"));
        assert_ne!(replacement.instance(), original.instance());
        manager
            .stop_and_wait(
                &captured,
                tokio::time::Instant::now() + Duration::from_secs(1),
            )
            .await
            .unwrap();
        assert_eq!(
            manager
                .existing_session(&key("owned-reuse"))
                .await
                .unwrap()
                .instance(),
            replacement.instance()
        );
        assert_eq!(factory.closes.load(Ordering::SeqCst), 1);
        manager.close_all().await.unwrap();
    }
}
