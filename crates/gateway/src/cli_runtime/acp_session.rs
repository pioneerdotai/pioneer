//! Gateway ownership and event projection for an ACP v1 session.

use super::acp_callbacks::{CallbackTurn, Callbacks};
use super::acp_mcp::{AcpCallSignature, AcpMcpBridge, AcpMcpLaunch, AcpToolTimeline};
use super::acp_provider::AcpInstructionDelivery;
use super::continuation::{CliProviderContinuation, CliSessionLaunchSpec};
use super::manager::*;
use super::session_instance::CliSessionInstanceId;
use anyhow::{Context, Result, bail, ensure};
use async_trait::async_trait;
use pioneer_cli_agent_runtime::acp::{AcpCapabilities, AcpClient, AcpRequestFrame};
use pioneer_cli_agent_runtime::driver::{
    JsonlRpcId, JsonlRpcIncomingMessage, JsonlRpcRequest, JsonlRpcResponse,
};
use pioneer_cli_agent_runtime::event::*;
use pioneer_cli_agent_runtime::process::CLIAgentProcessSpawnConfig;
use pioneer_observability::work::{Boundary, ExecutorRole, WorkItem, WorkKind};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex as StdMutex, OnceLock},
    time::Duration,
};
use tokio::{
    sync::{Mutex, mpsc},
    task::JoinHandle,
};

pub(super) struct AcpSession {
    instance: CliSessionInstanceId,
    kind: &'static str,
    agent: pioneer_protocol::AcpAgent,
    mode: pioneer_protocol::TurnPermissionMode,
    client: Arc<AcpClient>,
    handshake: OnceLock<AcpSessionHandshake>,
    instruction_fingerprint: String,
    bridge: Arc<OnceLock<AcpMcpBridge>>,
    bridge_skipped: OnceLock<()>,
    scope: super::acp_provider::AcpMcpScope,
    expected_session: Option<String>,
    timeout: Duration,
    open: Mutex<Option<OpenSession>>,
    state: Arc<Mutex<TurnState>>,
    lane: Mutex<Option<JoinHandle<()>>>,
    events: StdMutex<Option<mpsc::Receiver<WorkItem<RuntimeEvent>>>>,
}

struct AcpSessionHandshake {
    capabilities: AcpCapabilities,
    instructions: AcpInstructionDelivery,
}

struct OpenSession {
    cwd: String,
    native_id: String,
}

#[derive(Default)]
struct TurnState {
    pioneer_owner: Option<(String, String)>,
    pending: Option<PendingPrompt>,
    active: Option<ActivePrompt>,
    terminal: Option<(String, String, CLIAgentRuntimeTurnObservation)>,
}

struct PendingPrompt {
    session: String,
    turn: String,
    frame: AcpRequestFrame,
    request_id: JsonlRpcId,
}

struct ActivePrompt {
    session: String,
    turn: String,
    request_id: JsonlRpcId,
    started: bool,
    cancelling: bool,
    callbacks: Arc<CallbackTurn>,
    output_limit: Option<OutputLimit>,
    mcp_timeline: Option<Arc<AcpToolTimeline>>,
    requests: HashMap<String, PermissionRequest>,
    messages: PromptMessages,
    tools: BTreeMap<String, ToolState>,
    completed_tool_ids: Vec<String>,
    diff_bytes: usize,
}

#[derive(Default)]
struct PromptMessages {
    open: Option<MessageBlock>,
    // Number of native tool completions preceding each block on the event lane.
    completed: Vec<(usize, RuntimeItemCompleted)>,
    grok_stream_start: Option<i64>,
    answer_bytes: usize,
    thought_bytes: usize,
}

struct MessageBlock {
    item_id: String,
    message_id: Option<String>,
    kind: &'static str,
    text: String,
}

struct PermissionRequest {
    native_id: JsonlRpcId,
    allow_once: Option<String>,
    reject_once: Option<String>,
}

#[derive(Clone, Copy)]
enum OutputLimit {
    Text,
    Tools,
}

impl OutputLimit {
    fn failure(self) -> (&'static str, &'static str) {
        match self {
            Self::Text => (
                "acp_output_limit_exceeded",
                "ACP response exceeded the text budget; the saved response is partial",
            ),
            Self::Tools => (
                "acp_tool_history_limit_exceeded",
                "ACP exceeded the tool history budget; the saved action history is partial",
            ),
        }
    }
}

struct ToolState {
    command: Vec<String>,
    output: Option<String>,
    output_truncated: bool,
    cwd: Option<String>,
    exit_code: Option<i32>,
    // A published native row cannot be claimed later by the MCP bridge.
    managed_name: Option<String>,
    signature: Option<AcpCallSignature>,
    patch_ordinals: Option<std::ops::Range<i64>>,
    name: String,
    kind: Option<&'static str>,
    published_kind: Option<&'static str>,
    reported_status: Option<&'static str>,
    changed_files: Vec<String>,
    diffs: Vec<Value>,
    diff_bytes: usize,
}

impl AcpSession {
    pub(super) async fn start(
        instance: &CliSessionInstanceId,
        launch: &CliSessionLaunchSpec,
        startup: &CLIAgentRuntimeSessionStartup,
        spawn: &CLIAgentProcessSpawnConfig,
        kind: &'static str,
        timeout: Duration,
        event_capacity: usize,
        managed_mcp: Option<AcpMcpLaunch>,
        scope: super::acp_provider::AcpMcpScope,
        agent: pioneer_protocol::AcpAgent,
        mode: pioneer_protocol::TurnPermissionMode,
        store: Arc<pioneer_crud::CrudStore>,
        approval_broker: Arc<dyn pioneer_tools::PermissionApprovalBroker>,
    ) -> Result<Arc<Self>> {
        let instructions = launch
            .options
            .elevated_instructions
            .as_ref()
            .context("ACP turn launch is missing its governing instructions")?;
        let CliProviderContinuation::AcpSession {
            native_session_id,
            parameterized_model_picker,
        } = &launch.continuation
        else {
            bail!("ACP requires an ACP continuation");
        };
        startup.check_admission()?;
        let (client, incoming, pid) = AcpClient::spawn_for(
            spawn,
            launch.native_event_budget,
            timeout,
            Some(&instance.owner()),
        )
        .await?;
        let client = Arc::new(client);
        let state = Arc::new(Mutex::new(TurnState::default()));
        let bridge = Arc::new(OnceLock::new());
        let (tx, rx) = mpsc::channel(event_capacity.max(1));
        let lane = tokio::spawn(route_events(
            agent,
            client.clone(),
            state.clone(),
            bridge.clone(),
            incoming,
            tx.clone(),
            Arc::new(Callbacks {
                store,
                approval_broker,
                key: instance.key().clone(),
                events: tx,
                max_bytes: launch.native_event_budget.max_frame_bytes,
            }),
            timeout,
        ));
        let session = Arc::new(Self {
            instance: instance.clone(),
            kind,
            agent,
            mode,
            client,
            handshake: OnceLock::new(),
            instruction_fingerprint: instructions.fingerprint().to_owned(),
            bridge,
            bridge_skipped: OnceLock::new(),
            scope,
            expected_session: native_session_id.clone(),
            timeout,
            open: Mutex::new(None),
            state,
            lane: Mutex::new(Some(lane)),
            events: StdMutex::new(Some(rx)),
        });
        // Transfer native ownership before any await after spawn. Capabilities
        // are published to the same owner after the handshake.
        let client = session.client.clone();
        startup.retain_session(session.clone());
        let handshake = pioneer_observability::turn_startup::current_stage(
            pioneer_observability::turn_startup::Stage::CliHandshake,
        );
        let (capabilities, initialize) = tokio::select! {
            result = AcpCapabilities::initialize_with(&client, json!({"fs":{"readTextFile":true,"writeTextFile":true},"terminal":true}), *parameterized_model_picker, timeout) => result?,
            _ = startup.cancelled() => bail!("ACP startup cancelled"),
        };
        drop(handshake);
        if let Some(config) = managed_mcp {
            if let Some((admitted, cancelled)) = startup.binding_gate() {
                let _wait = pioneer_observability::turn_startup::current_stage(
                    pioneer_observability::turn_startup::Stage::CliBindingWait,
                );
                tokio::select! {
                    biased;
                    _ = cancelled.cancelled() => bail!("ACP preparation cancelled"),
                    _ = admitted.cancelled() => {}
                }
            }
            if capabilities.declines_stdio_mcp {
                ensure!(
                    config.projection.is_optional(),
                    "ACP agent does not accept requested MCP tools"
                );
                let _ = session.bridge_skipped.set(());
            } else {
                let bridge = AcpMcpBridge::prepare(config, instance, pid).await?;
                ensure!(session.bridge.set(bridge).is_ok(), "duplicate ACP bridge");
            }
        }
        let instructions =
            AcpInstructionDelivery::new(agent, &initialize, instructions.text(), mode);
        ensure!(
            session
                .handshake
                .set(AcpSessionHandshake {
                    capabilities,
                    instructions
                })
                .is_ok(),
            "duplicate ACP handshake"
        );
        startup.check_admission()?;
        Ok(session)
    }

    fn handshake(&self) -> &AcpSessionHandshake {
        self.handshake.get().expect("ACP handshake before use")
    }

    fn connected_bridge(&self) -> Option<&AcpMcpBridge> {
        self.bridge
            .get()
            .filter(|_| self.bridge_skipped.get().is_none())
    }

    async fn open_with_bridge(
        &self,
        bridge: &AcpMcpBridge,
        cwd: &str,
        timeout: Duration,
    ) -> Result<Value> {
        let instructions = &self.handshake().instructions;
        let servers = [bridge.server()?];
        let stop_waiting = tokio_util::sync::CancellationToken::new();
        // Stdio MCP has no positive capability bit in ACP v1. Some agents
        // accept session/new and ignore mcpServers. Allow asynchronous attach
        // after the reply, but never skip validation once a peer connected.
        let open = instructions.open(&self.client, cwd, &servers, timeout);
        let connect = bridge.connect(&self.instance, &stop_waiting);
        tokio::pin!(open, connect);
        let (snapshot, connected) = tokio::select! {
            result = &mut connect => {
                let connected = result?;
                (open.await?, connected)
            }
            result = &mut open => {
                let snapshot = result?;
                let connected = if bridge.is_optional() {
                    let grace = Duration::from_secs(2).min(timeout / 2);
                    match tokio::time::timeout(grace, &mut connect).await {
                        Ok(connected) => connected?,
                        Err(_) => {
                            stop_waiting.cancel();
                            connect.await?
                        }
                    }
                } else {
                    connect.await?
                };
                (snapshot, connected)
            }
        };
        if !connected {
            self.skip_bridge(bridge).await?;
        }
        Ok(snapshot)
    }

    async fn skip_bridge(&self, bridge: &AcpMcpBridge) -> Result<()> {
        ensure!(bridge.is_optional(), "Requested MCP tools are required");
        bridge.retire(&self.instance).await?;
        let _ = self.bridge_skipped.set(());
        tracing::warn!(
            agent = self.agent.id(),
            "ACP session proceeding without optional Pioneer MCP tools"
        );
        Ok(())
    }

    async fn open_thread(
        &self,
        existing: Option<&str>,
        params: CLIAgentRuntimeThreadOpenParams,
        timeout: Duration,
    ) -> Result<CLIAgentRuntimeThreadOpenSnapshot> {
        ensure!(
            existing == self.expected_session.as_deref() || self.expected_session.is_none(),
            "ACP continuation does not match the durable session"
        );
        let mut open = self.open.lock().await;
        ensure!(
            existing.is_some() == open.is_some(),
            "ACP thread open mode does not match the session owned by this connection"
        );
        if open.is_none() {
            self.scope.validate()?;
            let snapshot = if let Some(bridge) = self.bridge.get() {
                match self.open_with_bridge(bridge, &params.cwd, timeout).await {
                    Ok(snapshot) => snapshot,
                    Err(error)
                        if bridge.is_optional() && super::acp_provider::rejected_params(&error) =>
                    {
                        // Only a rejected session/new can be retried. Never replay a prompt.
                        self.skip_bridge(bridge).await?;
                        self.handshake()
                            .instructions
                            .open(&self.client, &params.cwd, &[], timeout)
                            .await?
                    }
                    Err(error) => {
                        self.client.invalidate();
                        bridge.retire(&self.instance).await?;
                        self.client.stop().await?;
                        return Err(error);
                    }
                }
            } else {
                self.handshake()
                    .instructions
                    .open(&self.client, &params.cwd, &[], timeout)
                    .await?
            };
            *open = Some(OpenSession {
                cwd: params.cwd.clone(),
                native_id: snapshot["sessionId"]
                    .as_str()
                    .context("missing ACP session ID")?
                    .to_owned(),
            });
        }
        let opened = open.as_ref().unwrap();
        let native_id = opened.native_id.as_str();
        ensure!(
            opened.cwd == params.cwd && existing.is_none_or(|id| id == native_id),
            "ACP generation already owns a different session"
        );
        Ok(CLIAgentRuntimeThreadOpenSnapshot {
            native_thread_id: native_id.into(),
            cwd: Some(opened.cwd.clone()),
            model: self
                .client
                .session_config_options(native_id)
                .and_then(|options| {
                    config_option(&options, "model")
                        .and_then(|option| option["currentValue"].as_str())
                        .map(str::to_owned)
                }),
            raw: json!({"sessionId": native_id}),
        })
    }

    async fn prepare(
        &self,
        params: CLIAgentRuntimeTurnStartParams,
        timeout: Duration,
        turn: String,
    ) -> Result<CLIAgentRuntimeTurnStartSnapshot> {
        {
            let state = self.state.lock().await;
            ensure!(
                state.active.is_none() && state.pending.is_none(),
                "ACP generation already owns a prompt"
            );
        }
        let opened = self.open.lock().await;
        let opened = opened.as_ref().context("ACP session has not been opened")?;
        ensure!(
            opened.native_id == params.native_thread_id
                && params.cwd.as_ref().is_none_or(|cwd| cwd == &opened.cwd),
            "ACP prompt does not match its owning session"
        );
        ensure!(
            self.instruction_fingerprint.as_str() == params.elevated_instructions.fingerprint(),
            "ACP turn instructions do not match its owning session"
        );
        if self.agent == pioneer_protocol::AcpAgent::ANTIGRAVITY {
            let native_mode = match self.mode {
                pioneer_protocol::TurnPermissionMode::FullAccess => None,
                pioneer_protocol::TurnPermissionMode::AutoAcceptEdits => Some("accept-edits"),
                pioneer_protocol::TurnPermissionMode::Supervised => Some("default"),
            };
            select_config(
                &self.client,
                self.agent,
                &opened.native_id,
                "mode",
                native_mode,
                timeout,
            )
            .await?;
        }
        select_config(
            &self.client,
            self.agent,
            &opened.native_id,
            "model",
            params.model.as_deref(),
            timeout,
        )
        .await?;
        select_config(
            &self.client,
            self.agent,
            &opened.native_id,
            "thought_level",
            params.effort.as_deref(),
            timeout,
        )
        .await?;
        let mut prompt = self.handshake().instructions.prompt_blocks();
        if let Some(bridge) = self.connected_bridge() {
            prompt.push(pioneer_cli_agent_runtime::acp::text(format!(
                "Pioneer supplies its tools through the MCP server named `{}` in this session. Use its advertised tool names.\n\n",
                bridge.server_name()
            )));
        } else if self.bridge_skipped.get().is_some() {
            prompt.push(pioneer_cli_agent_runtime::acp::text(
                "Pioneer's MCP tools are unavailable in this session. Use only tools you actually have.\n\n"
            ));
        }
        super::input_mapping::append_acp_prompt_content(
            &self.handshake().capabilities,
            &params.input,
            &mut prompt,
        )
        .await?;
        let mut state = self.state.lock().await;
        ensure!(
            state.active.is_none() && state.pending.is_none(),
            "ACP generation already owns a prompt"
        );
        let session = params.native_thread_id;
        let frame = self
            .client
            .prepare_prompt(json!({"sessionId":session, "prompt":prompt}))?;
        let request_id = frame.id()?;
        state.pending = Some(PendingPrompt {
            session: session.clone(),
            turn: turn.clone(),
            frame,
            request_id,
        });
        Ok(CLIAgentRuntimeTurnStartSnapshot {
            native_thread_id: session,
            native_turn_id: turn,
            raw: json!({"deferred":true}),
        })
    }

    async fn dispatch(
        &self,
        pioneer_turn: &str,
        session: &str,
        turn: &str,
        before_send: Option<futures_util::future::BoxFuture<'_, Result<bool>>>,
    ) -> Result<bool> {
        let mut state = self.state.lock().await;
        ensure!(
            state.pioneer_owner.as_ref().map(|(_, turn)| turn.as_str()) == Some(pioneer_turn),
            "ACP dispatch has a different Pioneer turn owner"
        );
        let pending = state
            .pending
            .as_ref()
            .context("ACP prompt was never prepared")?;
        ensure!(
            pending.session == session && pending.turn == turn,
            "ACP dispatch identity mismatch"
        );
        let bridge = self.connected_bridge();
        self.scope.validate()?;
        if let Some(before_send) = before_send
            && !before_send.await?
        {
            return Ok(false);
        }
        let mut guard = DispatchGuard {
            client: Some(&self.client),
            bridge,
        };
        if let Some(bridge) = bridge {
            bridge.activate(pioneer_turn, session, turn).await?;
        }
        let pending = state.pending.take().unwrap();
        state.active = Some(ActivePrompt {
            session: pending.session,
            turn: pending.turn,
            request_id: pending.request_id,
            started: false,
            cancelling: false,
            callbacks: Default::default(),
            output_limit: None,
            mcp_timeline: bridge.map(|bridge| bridge.timeline.clone()),
            requests: HashMap::new(),
            messages: PromptMessages::default(),
            tools: BTreeMap::new(),
            completed_tool_ids: Vec::new(),
            diff_bytes: 0,
        });
        state.terminal = None;
        // Hold the prompt state across the write. Reading continues independently,
        // but prompt updates/cancel cannot overtake registration and dispatch.
        let _prompt = pioneer_observability::turn_startup::cli_prompt();
        if let Err(error) = self.client.send_frame(pending.frame, self.timeout).await {
            self.client.invalidate();
            state.active.take();
            drop(state);
            if let Some(bridge) = self.bridge.get() {
                bridge.retire(&self.instance).await?;
            }
            self.client
                .stop()
                .await
                .context("failed to stop uncertain ACP generation")?;
            return Err(error).context("ACP prompt dispatch is uncertain");
        }
        guard.client.take();
        Ok(true)
    }

    async fn respond_pending(
        &self,
        id: Value,
        response: Value,
        error: Option<(i64, &str)>,
    ) -> Result<()> {
        let callback = id
            .as_str()
            .context("ACP permission callback identity is invalid")?;
        let mut state = self.state.lock().await;
        let active = state
            .active
            .as_mut()
            .context("ACP prompt is no longer active")?;
        let request = active
            .requests
            .get(callback)
            .context("ACP permission request is no longer active")?;
        let native_id = serde_json::to_value(&request.native_id)?;
        if let Some((code, message)) = error {
            self.client
                .fail(native_id, code, message, self.timeout)
                .await?;
        } else {
            validate_permission_outcome(request, &response, active.cancelling)?;
            self.client
                .respond(native_id, response, self.timeout)
                .await?;
        }
        active.requests.remove(callback);
        Ok(())
    }
}

impl Drop for AcpSession {
    fn drop(&mut self) {
        if let Some(lane) = self.lane.get_mut().as_ref() {
            lane.abort();
        }
    }
}

struct DispatchGuard<'a> {
    client: Option<&'a AcpClient>,
    bridge: Option<&'a AcpMcpBridge>,
}

impl Drop for DispatchGuard<'_> {
    fn drop(&mut self) {
        if let Some(client) = self.client {
            client.invalidate();
            if let Some(bridge) = self.bridge {
                bridge.cutoff();
            }
        }
    }
}

#[async_trait]
impl CLIAgentRuntimeSession for AcpSession {
    async fn close(&self) -> Result<()> {
        self.stop_and_wait().await
    }

    async fn stop_and_wait(&self) -> Result<()> {
        let callbacks = self
            .state
            .lock()
            .await
            .active
            .as_ref()
            .map(|active| active.callbacks.clone());
        if let Some(callbacks) = callbacks {
            callbacks.stop().await;
        }
        if let Some(bridge) = self.bridge.get() {
            bridge.retire(&self.instance).await?;
        }
        let mut lane = self.lane.lock().await;
        if let Some(task) = lane.as_mut() {
            task.abort();
            let _ = task.await;
            lane.take();
        }
        self.client.stop().await
    }

    async fn owns_open_thread(&self, id: &str) -> bool {
        self.scope.validate().is_ok()
            && self
                .open
                .lock()
                .await
                .as_ref()
                .is_some_and(|opened| opened.native_id == id)
    }

    fn is_usable(&self) -> bool {
        self.client.is_usable()
    }

    fn take_event_receivers(&self) -> Option<CLIAgentRuntimeEventReceivers> {
        self.events
            .lock()
            .unwrap()
            .take()
            .map(|events| CLIAgentRuntimeEventReceivers {
                process_instance: self.instance.clone(),
                runtime_kind: self.kind.into(),
                events,
            })
    }

    async fn start_thread(
        &self,
        params: CLIAgentRuntimeThreadOpenParams,
        timeout: Duration,
    ) -> Result<CLIAgentRuntimeThreadOpenSnapshot> {
        self.open_thread(None, params, timeout).await
    }

    async fn resume_thread(
        &self,
        session: &str,
        params: CLIAgentRuntimeThreadOpenParams,
        timeout: Duration,
    ) -> Result<CLIAgentRuntimeThreadOpenSnapshot> {
        self.open_thread(Some(session), params, timeout).await
    }

    fn defers_turn_until_mcp_activation(&self) -> bool {
        true
    }

    async fn start_turn(
        &self,
        params: CLIAgentRuntimeTurnStartParams,
        timeout: Duration,
    ) -> Result<CLIAgentRuntimeTurnStartSnapshot> {
        self.prepare(
            params,
            timeout,
            format!("acp_{}", uuid::Uuid::new_v4().simple()),
        )
        .await
    }

    async fn prepare_deferred_turn(
        &self,
        params: CLIAgentRuntimeTurnStartParams,
        timeout: Duration,
        turn: &str,
    ) -> Result<CLIAgentRuntimeTurnStartSnapshot> {
        self.prepare(params, timeout, turn.to_owned()).await
    }

    async fn prepare_mcp_turn(
        &self,
        pioneer_thread: &str,
        pioneer_turn: &str,
    ) -> Result<Option<CLIAgentRuntimeMcpTurnMetadata>> {
        let mut state = self.state.lock().await;
        ensure!(
            state.pioneer_owner.is_none() && state.active.is_none() && state.pending.is_none(),
            "ACP generation already has a turn owner"
        );
        let metadata = match self.connected_bridge() {
            Some(bridge) => Some(
                bridge
                    .reserve(&self.instance, pioneer_thread, pioneer_turn)
                    .await?,
            ),
            None => None,
        };
        state.pioneer_owner = Some((pioneer_thread.to_owned(), pioneer_turn.to_owned()));
        Ok(metadata)
    }

    async fn activate_mcp_turn(&self, pioneer_turn: &str, session: &str, turn: &str) -> Result<()> {
        self.dispatch(pioneer_turn, session, turn, None)
            .await
            .map(|_| ())
    }

    async fn activate_deferred_turn(
        &self,
        pioneer_turn: &str,
        session: &str,
        turn: &str,
        before_send: futures_util::future::BoxFuture<'_, Result<bool>>,
    ) -> Result<bool> {
        self.dispatch(pioneer_turn, session, turn, Some(before_send))
            .await
    }

    async fn terminal_mcp_turn(&self, pioneer_turn: &str) -> Result<()> {
        let mut state = self.state.lock().await;
        if let Some(bridge) = self
            .bridge
            .get()
            .filter(|bridge| bridge.owns_turn(pioneer_turn))
        {
            self.client.invalidate();
            bridge.retire(&self.instance).await?;
        }
        if state.pioneer_owner.as_ref().map(|(_, turn)| turn.as_str()) != Some(pioneer_turn) {
            return Ok(());
        }
        state.pioneer_owner.take();
        state.pending.take();
        if state.active.take().is_some() {
            // Gateway finalized the turn without a native stop acknowledgement.
            // Kill this generation before another prompt can be accepted.
            self.client.invalidate();
            drop(state);
            self.client.stop().await?;
        }
        Ok(())
    }

    async fn interrupt_turn(&self, session: Option<&str>, turn: Option<&str>) -> Result<()> {
        let mut state = self.state.lock().await;
        let matches = |owner: &str, current: &str| session == Some(owner) && turn == Some(current);
        if let Some(pending) = state.pending.as_ref()
            && matches(&pending.session, &pending.turn)
        {
            state.pending.take();
            return Ok(());
        }
        if let Some(active) = state.active.as_mut()
            && matches(&active.session, &active.turn)
            && !active.cancelling
        {
            active.cancelling = true;
            active.callbacks.cancel.cancel();
            if let Some(bridge) = self.bridge.get() {
                bridge.cutoff();
            }
            self.client
                .notify(
                    "session/cancel",
                    json!({"sessionId":active.session}),
                    self.timeout,
                )
                .await?;
            for (_, request) in std::mem::take(&mut active.requests) {
                self.client
                    .respond(
                        serde_json::to_value(request.native_id)?,
                        cancelled_permission(),
                        self.timeout,
                    )
                    .await?;
            }
        }
        Ok(())
    }

    async fn respond_to_request(&self, id: Value, response: Value) -> Result<()> {
        self.respond_pending(id, response, None).await
    }

    async fn fail_request(
        &self,
        id: Value,
        code: i64,
        message: String,
        _: Option<Value>,
    ) -> Result<()> {
        self.respond_pending(id, Value::Null, Some((code, &message)))
            .await
    }

    async fn probe_turn_liveness(
        &self,
        session: &str,
        turn: &str,
    ) -> Result<CLIAgentRuntimeTurnLivenessProbe> {
        let state = self.state.lock().await;
        if self.client.is_usable()
            && state
                .active
                .as_ref()
                .is_some_and(|active| active.session == session && active.turn == turn)
        {
            Ok(CLIAgentRuntimeTurnLivenessProbe::ConfirmedActive)
        } else if state
            .terminal
            .as_ref()
            .is_some_and(|(s, t, _)| s == session && t == turn)
        {
            Ok(CLIAgentRuntimeTurnLivenessProbe::SnapshotRequired)
        } else {
            Ok(CLIAgentRuntimeTurnLivenessProbe::Unavailable)
        }
    }

    async fn load_turn_snapshot(
        &self,
        session: &str,
        turn: &str,
    ) -> Result<Option<CLIAgentRuntimeTurnObservation>> {
        Ok(self
            .state
            .lock()
            .await
            .terminal
            .as_ref()
            .filter(|(s, t, _)| s == session && t == turn)
            .map(|(_, _, observation)| observation.clone()))
    }
}

pub(super) fn config_option<'a>(options: &'a Value, category: &str) -> Option<&'a Value> {
    if category == "thought_level" {
        let mut candidates = options.as_array()?.iter().filter(|opt| {
            (opt["category"] == category
                || opt["category"].is_null()
                    && matches!(
                        opt["id"].as_str(),
                        Some("thought_level" | "reasoning_effort" | "effort")
                    ))
                && !reasoning_options(opt).is_empty()
        });
        let first = candidates.next()?;
        // Several controls can share an ACP category. Accept a single explicit
        // effort selector when the category alone does not identify one.
        if let Some(second) = candidates.next() {
            let mut explicit = [first, second].into_iter().chain(candidates).filter(|opt| {
                matches!(
                    opt["id"].as_str(),
                    Some("effort" | "reasoning_effort" | "thought_level")
                )
            });
            let effort = explicit.next()?;
            return explicit.next().is_none().then_some(effort);
        }
        return Some(first);
    }
    options
        .as_array()?
        .iter()
        .find(|opt| opt["category"] == category || opt["id"] == category)
}

pub(super) fn option_values(option: &Value) -> Vec<&Value> {
    option["options"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|value| {
            if let Some(group) = value["options"].as_array() {
                group.iter().collect::<Vec<_>>()
            } else {
                vec![value]
            }
        })
        .collect()
}

/// Pair each public reasoning level with an exact advertised value. A direct
/// canonical spelling wins over aliases. Distinct aliases without that spelling
/// are ambiguous, and discovery does not offer them as selectable levels.
pub(super) fn reasoning_options(option: &Value) -> Vec<(String, Option<&str>)> {
    struct Level<'a> {
        public: String,
        native: Option<&'a str>,
        conflicting_public_names: bool,
    }

    let values = option_values(option);
    if values.iter().all(|item| {
        item["value"].as_str().is_none_or(|v| {
            matches!(
                v.to_ascii_lowercase().as_str(),
                "true" | "false" | "on" | "off" | "enabled" | "disabled"
            )
        })
    }) {
        return Vec::new();
    }
    let mut indexes = HashMap::new();
    let mut levels: Vec<Level<'_>> = Vec::new();
    for value in values
        .into_iter()
        .filter_map(|option| option["value"].as_str())
    {
        let Some(public) = pioneer_protocol::normalize_metadata_reasoning_effort(value) else {
            continue;
        };
        // Match the public reasoning picker, which compares levels without case.
        let key = public.to_ascii_lowercase();
        let index = *indexes.entry(key).or_insert_with(|| {
            levels.push(Level {
                public: public.clone(),
                native: Some(value),
                conflicting_public_names: false,
            });
            levels.len() - 1
        });
        let level = &mut levels[index];
        level.conflicting_public_names |= level.public != public;
        if level.conflicting_public_names {
            level.native = None;
        } else if value == public {
            level.native = Some(value);
        } else if level
            .native
            .is_some_and(|existing| existing != public && existing != value)
        {
            level.native = None;
        }
    }
    levels
        .into_iter()
        .map(|level| (level.public, level.native))
        .collect()
}

fn native_config_value<'a>(
    option: &'a Value,
    category: &str,
    selected: &'a str,
) -> Result<&'a str> {
    if category == "thought_level" {
        let public = pioneer_protocol::normalize_metadata_reasoning_effort(selected)
            .context("ACP reasoning level is empty")?;
        let (_, native) = reasoning_options(option)
            .into_iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(&public))
            .context("requested reasoning level is unavailable for this ACP session")?;
        return native.context("requested reasoning level has ambiguous ACP values");
    }
    ensure!(
        option["currentValue"] == selected
            || option_values(option)
                .iter()
                .any(|candidate| candidate["value"] == selected),
        "requested {category} option is unavailable for this ACP session"
    );
    Ok(selected)
}

pub(super) async fn select_config(
    client: &AcpClient,
    agent: pioneer_protocol::AcpAgent,
    session_id: &str,
    category: &str,
    value: Option<&str>,
    timeout: Duration,
) -> Result<()> {
    let Some(value) = value else {
        return Ok(());
    };
    let options = client
        .session_config_options(session_id)
        .context("ACP session config is unavailable")?;
    let option = config_option(&options, category);
    if category == "model" && value == super::acp_provider::DEFAULT_MODEL {
        // Discovery may only have had a default, even when this session
        // now advertises a selector. Keep the agent's own choice.
        return Ok(());
    }
    if option.is_none() && category == "thought_level" {
        tracing::debug!("ACP session has no reasoning selector, using provider defaults");
        return Ok(());
    }
    let option =
        option.with_context(|| format!("ACP session does not offer the {category} option"))?;
    let value = native_config_value(option, category, value)?;
    if option["currentValue"] == value {
        return Ok(());
    }
    if client.uses_legacy_selector(session_id, category) {
        let (method, params) = match category {
            "model" => (
                "session/set_model",
                json!({"sessionId":session_id,"modelId":value}),
            ),
            "mode" => (
                "session/set_mode",
                json!({"sessionId":session_id,"modeId":value}),
            ),
            _ => bail!("Unknown legacy ACP selector"),
        };
        client.request(method, params, timeout).await?;
        return Ok(());
    }
    let id = option["id"].as_str().context("missing ACP config ID")?;
    let result = match client
        .set_config_option(session_id, id, value, false, timeout)
        .await
    {
        Err(error)
            if category == "thought_level"
                && pioneer_cli_agent_runtime::acp::AcpRpcError::method_unavailable(&error) =>
        {
            tracing::debug!("ACP agent does not implement optional reasoning selection");
            return Ok(());
        }
        // Older Grok agents rejected the standard string during deserialization.
        Err(error)
            if agent == pioneer_protocol::AcpAgent::GROK
                && error
                    .downcast_ref::<pioneer_cli_agent_runtime::acp::AcpRpcError>()
                    .is_some_and(|error| error.code == -32602) =>
        {
            client
                .set_config_option(session_id, id, value, true, timeout)
                .await
                .map_err(|_| error)?
        }
        result => result?,
    };
    ensure!(
        result["configOptions"].is_array(),
        "ACP configuration reply omitted options"
    );
    ensure!(
        result["configOptions"]
            .as_array()
            .is_some_and(|options| options.iter().any(|current| {
                current["id"] == option["id"] && current["currentValue"] == value
            })),
        "ACP agent did not apply the requested configuration value"
    );
    Ok(())
}

async fn route_events(
    agent: pioneer_protocol::AcpAgent,
    client: Arc<AcpClient>,
    state: Arc<Mutex<TurnState>>,
    bridge: Arc<OnceLock<AcpMcpBridge>>,
    mut incoming: mpsc::Receiver<JsonlRpcIncomingMessage>,
    events: mpsc::Sender<WorkItem<RuntimeEvent>>,
    callbacks: Arc<Callbacks>,
    timeout: Duration,
) {
    let mut requests = tokio::task::JoinSet::new();
    while let Some(message) = incoming.recv().await {
        let next = match message {
            JsonlRpcIncomingMessage::Notification(notice) if notice.method == "session/update" => {
                let mut state = state.lock().await;
                let TurnState {
                    pioneer_owner,
                    active,
                    ..
                } = &mut *state;
                match (active.as_mut(), notice.params) {
                    (Some(active), Some(params)) if params["sessionId"] == active.session => {
                        let mut events = active.ensure_started();
                        let update = &params["update"];
                        if agent == pioneer_protocol::AcpAgent::GROK
                            && let Some(start) = params["_meta"]["streamStartMs"].as_i64()
                        {
                            active.observe_grok_stream(start, &mut events);
                        }
                        let ordinal = if let Some((thread, turn)) = pioneer_owner.as_ref()
                            && active.needs_patch_ordinal(update)
                        {
                            // Missing observations leave the diff as a provider report.
                            pioneer_crud::patch_history::next_patch_commit_ordinal(
                                &callbacks.store.database_connection(),
                                thread,
                                turn,
                            )
                            .await
                            .ok()
                        } else {
                            None
                        };
                        events.extend(active.update(update, ordinal));
                        events
                    }
                    _ => Vec::new(),
                }
            }
            JsonlRpcIncomingMessage::Response(response) => {
                let mut state = state.lock().await;
                if state
                    .active
                    .as_ref()
                    .is_some_and(|active| Some(&active.request_id) == response.id.as_ref())
                {
                    if let Some(bridge) = bridge.get() {
                        bridge.cutoff();
                    }
                    if let Some(active) = &state.active {
                        active.callbacks.stop().await;
                    }
                    complete_prompt(&mut state, Some(response))
                } else {
                    Vec::new()
                }
            }
            JsonlRpcIncomingMessage::ServerRequest(request)
                if request.method.starts_with("fs/") || request.method.starts_with("terminal/") =>
            {
                while requests.try_join_next().is_some() {}
                let mut boundary = Vec::new();
                let scope = {
                    let mut owner = state.lock().await;
                    let TurnState {
                        active,
                        pioneer_owner,
                        ..
                    } = &mut *owner;
                    active
                        .as_mut()
                        .zip(pioneer_owner.as_ref())
                        .filter(|(active, _)| {
                            !active.cancelling
                                && request
                                    .params
                                    .as_ref()
                                    .and_then(|p| p["sessionId"].as_str())
                                    == Some(active.session.as_str())
                        })
                        .map(|(active, (_, pioneer_turn))| {
                            if matches!(
                                request.method.as_str(),
                                "fs/read_text_file" | "fs/write_text_file" | "terminal/create"
                            ) {
                                active.finish_commentary(&mut boundary);
                            }
                            (
                                active.callbacks.clone(),
                                pioneer_turn.clone(),
                                active.session.clone(),
                                active.turn.clone(),
                            )
                        })
                };
                // Publish preceding commentary before the callback can publish its tool item.
                if send_events(&events, boundary).await.is_err() {
                    break;
                }
                let id = serde_json::to_value(&request.id).unwrap_or(Value::Null);
                if let Some((owner, pioneer_turn, session, turn)) =
                    scope.filter(|_| requests.len() < 32)
                {
                    let callbacks = callbacks.clone();
                    let client = client.clone();
                    requests.spawn(async move {
                        let result = callbacks
                            .handle(&owner, &pioneer_turn, &session, &turn, &request)
                            .await;
                        match result {
                            Ok(value) => client.respond(id, value, timeout).await,
                            Err(_) => {
                                client
                                    .fail(
                                        id,
                                        -32603,
                                        "ACP callback unavailable for this turn",
                                        timeout,
                                    )
                                    .await
                            }
                        }
                    });
                } else {
                    let _ = client
                        .fail(id, -32603, "No active ACP callback slot", timeout)
                        .await;
                }
                Vec::new()
            }
            JsonlRpcIncomingMessage::ServerRequest(request) => {
                match accept_request(&client, &state, request, timeout).await {
                    Ok(next) => next,
                    Err(_) => break,
                }
            }
            _ => Vec::new(),
        };
        let limit_exceeded = state
            .lock()
            .await
            .active
            .as_ref()
            .is_some_and(|active| active.output_limit.is_some());
        if limit_exceeded {
            client.invalidate();
            if let Some(bridge) = bridge.get() {
                bridge.cutoff();
            }
        }
        if send_events(&events, next).await.is_err() || limit_exceeded {
            break;
        }
    }
    client.invalidate();
    if let Some(bridge) = bridge.get() {
        bridge.cutoff();
    }
    if let Some(active) = &state.lock().await.active {
        active.callbacks.stop().await;
    }
    let next = complete_prompt(&mut *state.lock().await, None);
    let _ = send_events(&events, next).await;
}

pub(super) async fn send_events(
    tx: &mpsc::Sender<WorkItem<RuntimeEvent>>,
    events: Vec<RuntimeEvent>,
) -> Result<()> {
    for event in events {
        tx.send(WorkItem::new(
            event,
            Boundary::EventLane,
            WorkKind::Event,
            ExecutorRole::Event,
        ))
        .await?;
    }
    Ok(())
}

async fn accept_request(
    client: &AcpClient,
    state: &Mutex<TurnState>,
    request: JsonlRpcRequest,
    timeout: Duration,
) -> Result<Vec<RuntimeEvent>> {
    let id = serde_json::to_value(&request.id)?;
    if request.method != "session/request_permission" {
        client
            .fail(id, -32601, "ACP client method unavailable", timeout)
            .await?;
        return Ok(Vec::new());
    }
    let params = request.params.unwrap_or_default();
    let mut state = state.lock().await;
    let Some(active) = state
        .active
        .as_mut()
        .filter(|active| params["sessionId"] == active.session)
    else {
        client
            .respond(id, json!({"outcome":{"outcome":"cancelled"}}), timeout)
            .await?;
        return Ok(Vec::new());
    };
    if active.cancelling {
        client.respond(id, cancelled_permission(), timeout).await?;
        return Ok(Vec::new());
    }
    if active
        .requests
        .values()
        .any(|pending| pending.native_id == request.id)
    {
        return Ok(Vec::new());
    }
    let Some(options) = permission_options(&params["options"]) else {
        client.respond(id, cancelled_permission(), timeout).await?;
        return Ok(Vec::new());
    };
    if active.requests.len() >= 64 {
        client.respond(id, cancelled_permission(), timeout).await?;
        return Ok(Vec::new());
    }
    let callback = format!("acp_permission_{}", uuid::Uuid::new_v4().simple());
    let option = |kind: &str| {
        options
            .iter()
            .find(|option| option["kind"] == kind)
            .and_then(|option| option["optionId"].as_str())
            .map(str::to_owned)
    };
    active.requests.insert(
        callback.clone(),
        PermissionRequest {
            native_id: request.id,
            allow_once: option("allow_once"),
            reject_once: option("reject_once"),
        },
    );
    let tool = &params["toolCall"];
    let item_id = tool["toolCallId"]
        .as_str()
        .filter(|id| !id.is_empty() && id.len() <= 512)
        .map(|id| active.tool_id(id));
    let prior = item_id.as_ref().and_then(|id| active.tools.get(id));
    let known_kind = prior.and_then(|item| item.kind);
    let kind =
        item_id
            .as_ref()
            .and_then(|_| match tool.get("kind").filter(|kind| !kind.is_null()) {
                Some(value) => acp_tool_kind(value)
                    .filter(|kind| known_kind.is_none_or(|prior| prior == *kind)),
                None => known_kind,
            });
    let request_kind = match kind {
        Some("execute") => "command_approval",
        Some("edit" | "delete" | "move") => "file_change_approval",
        _ => "permission_approval",
    };
    let title = tool["title"]
        .as_str()
        .or_else(|| prior.map(|item| item.name.as_str()))
        .map(str::to_owned);
    let mut events = active.ensure_started();
    active.finish_commentary(&mut events);
    events.push(RuntimeEvent::RequestOpened(RuntimeRequestOpened {
        native_request_id: callback.clone(),
        native_request_id_json: Some(json!(callback)),
        request_kind: request_kind.into(),
        native_thread_id: Some(active.session.clone()),
        native_turn_id: Some(active.turn.clone()),
        native_item_id: item_id,
        payload_redacted: Some(json!({
            "title":title,
            "acpToolKind":kind, "options":options,
            "nativeRequestIdJson":callback, "supportsSessionApproval":false,
        })),
        native: None,
    }));
    Ok(events)
}

fn acp_tool_kind(kind: &Value) -> Option<&'static str> {
    Some(match kind.as_str()? {
        "read" => "read",
        "edit" => "edit",
        "delete" => "delete",
        "move" => "move",
        "search" => "search",
        "execute" => "execute",
        "fetch" => "fetch",
        "think" => "think",
        "switch_mode" => "switch_mode",
        "other" => "other",
        _ => return None,
    })
}

fn permission_options(value: &Value) -> Option<Vec<Value>> {
    let options = value.as_array()?;
    if options.len() > 16 {
        return None;
    }
    let mut ids = std::collections::HashSet::new();
    let mut allowed = Vec::new();
    for option in options {
        let id = option["optionId"]
            .as_str()
            .filter(|id| !id.is_empty() && id.len() <= 512)?;
        if !ids.insert(id) {
            return None;
        }
        if matches!(option["kind"].as_str(), Some("allow_once" | "reject_once")) {
            allowed.push(json!({
                "kind": option["kind"], "optionId": id,
                "name": option["name"].as_str().map(|name| name.chars().take(128).collect::<String>()),
            }));
        }
    }
    (!allowed.is_empty()).then_some(allowed)
}

fn cancelled_permission() -> Value {
    json!({"outcome":{"outcome":"cancelled"}})
}

fn validate_permission_outcome(
    request: &PermissionRequest,
    response: &Value,
    cancelling: bool,
) -> Result<()> {
    let outcome = &response["outcome"];
    match outcome["outcome"].as_str() {
        Some("cancelled") => Ok(()),
        Some("selected") => {
            let selected = outcome["optionId"]
                .as_str()
                .context("ACP permission response omitted its option")?;
            ensure!(
                !cancelling
                    && (request.allow_once.as_deref() == Some(selected)
                        || request.reject_once.as_deref() == Some(selected)),
                "ACP permission option is unavailable"
            );
            Ok(())
        }
        _ => bail!("Invalid ACP permission outcome"),
    }
}

fn complete_prompt(state: &mut TurnState, response: Option<JsonlRpcResponse>) -> Vec<RuntimeEvent> {
    let Some(mut active) = state.active.take() else {
        return Vec::new();
    };
    let reason = response
        .as_ref()
        .and_then(|r| r.result.as_ref())
        .and_then(|result| result["stopReason"].as_str());
    let mut events = active.ensure_started();
    let previous_messages = std::mem::take(&mut active.messages.completed);
    let phase = if active.output_limit.is_none()
        && matches!(
            reason,
            Some("end_turn" | "max_tokens" | "max_turn_requests")
        ) {
        RuntimeAgentMessagePhase::FinalAnswer
    } else {
        RuntimeAgentMessagePhase::Commentary
    };
    if let Some(item) = active.finish_message(phase) {
        events.push(RuntimeEvent::ItemCompleted(item));
    }
    let mut completed_tools = Vec::new();
    let mut deferred_reports = Vec::new();
    let mut caller_counts = HashMap::new();
    for tool in active.tools.values() {
        if let (Some(call), Some(status)) = (&tool.signature, tool.terminal_status()) {
            *caller_counts
                .entry((call.clone(), status == "failed"))
                .or_insert(0usize) += 1;
        }
    }
    for (ordinal, (id, tool)) in active.tools_in_completion_order().enumerate() {
        let terminal = tool.terminal_status();
        let status = terminal.unwrap_or("cancelled");
        let covered = terminal.is_some()
            && tool
                .signature
                .as_ref()
                .zip(active.mcp_timeline.as_ref())
                .is_some_and(|(call, timeline)| {
                    let failed = status == "failed";
                    timeline.returned_count(call, failed) == caller_counts[&(call.clone(), failed)]
                });
        if covered {
            continue;
        }
        let metadata = tool.metadata(status, active.mcp_timeline.is_none());
        let completed = active.completed(id, tool.item_kind(), Some(metadata));
        if terminal.is_some() {
            if tool.managed_name.is_some() {
                deferred_reports.push(completed.clone());
            }
            completed_tools.push((ordinal, completed));
        } else {
            events.push(completed);
        }
    }
    if active.mcp_timeline.is_some()
        && active
            .tools
            .values()
            .any(|tool| tool.managed_name.is_some() || !tool.diffs.is_empty())
    {
        events.push(active.tool_reports());
    }
    for id in active.requests.keys() {
        events.push(RuntimeEvent::RequestResolved(RuntimeRequestResolved {
            native_request_id: id.clone(),
            native: None,
        }));
    }
    let thread = Some(active.session.clone());
    let turn = active.turn.clone();
    let (status, message, event) = match reason.filter(|_| active.output_limit.is_none()) {
        Some("end_turn" | "max_tokens" | "max_turn_requests") => (
            CLIAgentRuntimeObservedTurnStatus::Completed,
            None,
            RuntimeEvent::TurnCompleted(RuntimeTurnCompleted {
                native_thread_id: thread,
                native_turn_id: turn,
                status: "completed".into(),
                native: None,
            }),
        ),
        Some("cancelled") => (
            CLIAgentRuntimeObservedTurnStatus::Interrupted,
            None,
            RuntimeEvent::TurnInterrupted(RuntimeTurnInterrupted {
                native_thread_id: thread,
                native_turn_id: turn,
                reason: "cancelled".into(),
                native: None,
            }),
        ),
        _ => {
            let (message, code) = if let Some(limit) = active.output_limit {
                let (code, message) = limit.failure();
                (message, Some(code.to_owned()))
            } else {
                let message = match (reason, response.is_some()) {
                    (Some("refusal"), _) => "ACP agent refused the prompt",
                    (_, true) => "ACP agent failed the prompt",
                    (_, false) => {
                        "ACP connection closed before prompt completion. The prompt was not retried."
                    }
                };
                let code = response
                    .as_ref()
                    .and_then(|r| r.error.as_ref())
                    .map(|error| error.code.to_string());
                (message, code)
            };
            let message = message.to_owned();
            (
                CLIAgentRuntimeObservedTurnStatus::Failed,
                Some(message.clone()),
                RuntimeEvent::TurnFailed(RuntimeTurnFailed {
                    native_thread_id: thread,
                    native_turn_id: Some(turn),
                    message,
                    code,
                    native: None,
                }),
            )
        }
    };
    // Rebuild the same completion order if the Gateway missed live events.
    let mut reconciliation_events = Vec::new();
    let mut tools = completed_tools.into_iter().peekable();
    for (tool_count, message) in previous_messages {
        while tools.peek().is_some_and(|(index, _)| *index < tool_count) {
            reconciliation_events.push(tools.next().unwrap().1);
        }
        reconciliation_events.push(RuntimeEvent::ItemCompleted(message));
    }
    reconciliation_events.extend(tools.map(|(_, event)| event));
    reconciliation_events.extend(
        events
            .iter()
            .filter(|event| matches!(event, RuntimeEvent::ItemCompleted(_)))
            .cloned(),
    );
    state.terminal = Some((
        active.session,
        active.turn,
        CLIAgentRuntimeTurnObservation {
            status,
            message,
            reconciliation_events,
        },
    ));
    deferred_reports.extend(events);
    deferred_reports.push(event);
    deferred_reports
}

impl ActivePrompt {
    fn ensure_started(&mut self) -> Vec<RuntimeEvent> {
        if std::mem::replace(&mut self.started, true) {
            return Vec::new();
        }
        vec![RuntimeEvent::TurnStarted(RuntimeTurnStarted {
            native_thread_id: Some(self.session.clone()),
            native_turn_id: self.turn.clone(),
            native: None,
        })]
    }

    fn finish_message(&mut self, phase: RuntimeAgentMessagePhase) -> Option<RuntimeItemCompleted> {
        let block = self.messages.open.take()?;
        let mut item = self.completed_item(&block.item_id, block.kind, None);
        if block.kind == "reasoning" {
            item.content.push(block.text);
        } else {
            item.phase = phase;
            item.text = Some(block.text);
        }
        Some(item)
    }

    fn finish_commentary(&mut self, events: &mut Vec<RuntimeEvent>) {
        if let Some(item) = self.finish_message(RuntimeAgentMessagePhase::Commentary) {
            self.messages
                .completed
                .push((self.completed_tool_ids.len(), item.clone()));
            events.push(RuntimeEvent::ItemCompleted(item));
        }
    }

    fn observe_grok_stream(&mut self, start: i64, events: &mut Vec<RuntimeEvent>) {
        // Grok identifies a new model response inside the same session/prompt.
        if self
            .messages
            .grok_stream_start
            .replace(start)
            .is_some_and(|old| old != start)
        {
            self.finish_commentary(events);
        }
    }

    fn tool_id(&self, id: &str) -> String {
        format!("{}:tool:{id}", self.turn)
    }

    fn needs_patch_ordinal(&self, update: &Value) -> bool {
        let Some(id) = update["toolCallId"]
            .as_str()
            .filter(|id| !id.is_empty() && id.len() <= 512)
        else {
            return false;
        };
        let tool = self.tools.get(&self.tool_id(id));
        match (
            update["sessionUpdate"].as_str(),
            update["status"].as_str(),
            tool,
        ) {
            (Some("tool_call" | "tool_call_update"), Some("completed"), Some(tool)) => {
                tool.terminal_status().is_none()
                    && tool.patch_ordinals.is_some()
                    && (!tool.diffs.is_empty()
                        || update["content"]
                            .as_array()
                            .is_some_and(|blocks| blocks.iter().any(|b| b["type"] == "diff")))
            }
            (Some("tool_call"), status, None) => {
                self.tools.len() < 512 && !matches!(status, Some("completed" | "failed"))
            }
            _ => false,
        }
    }

    fn update(&mut self, update: &Value, ordinal: Option<i64>) -> Vec<RuntimeEvent> {
        match update["sessionUpdate"].as_str() {
            Some(method @ ("agent_message_chunk" | "agent_thought_chunk")) => {
                let Some(delta) = update["content"]["text"].as_str() else {
                    return Vec::new();
                };
                let (kind, delta_kind) = if method == "agent_message_chunk" {
                    ("agentMessage", RuntimeItemDeltaKind::AgentMessage)
                } else {
                    ("reasoning", RuntimeItemDeltaKind::ReasoningText)
                };
                self.text_chunk(kind, delta_kind, delta, update["messageId"].as_str())
            }
            Some("tool_call" | "tool_call_update") => self.tool_update(update, ordinal),
            Some("plan") => {
                let Some(entries) = update["entries"].as_array() else {
                    return Vec::new();
                };
                // Plan entries can carry arbitrary extension metadata. Only
                // the ACP checklist fields belong in the durable timeline.
                let plan = entries
                    .iter()
                    .filter_map(|entry| {
                        let content = entry["content"].as_str()?;
                        let priority = entry["priority"]
                            .as_str()
                            .filter(|value| matches!(*value, "high" | "medium" | "low"))?;
                        let status = entry["status"].as_str().filter(|value| {
                            matches!(*value, "pending" | "in_progress" | "completed")
                        })?;
                        Some(json!({"content":content,"priority":priority,"status":status}))
                    })
                    .collect::<Vec<_>>();
                let mut events = Vec::new();
                self.finish_commentary(&mut events);
                events.push(RuntimeEvent::PlanUpdated(RuntimePlanUpdated {
                    native_thread_id: Some(self.session.clone()),
                    native_turn_id: self.turn.clone(),
                    plan_redacted: Some(json!({"plan":plan})),
                    native: None,
                }));
                events
            }
            _ => Vec::new(),
        }
    }

    fn text_chunk(
        &mut self,
        kind: &'static str,
        delta_kind: RuntimeItemDeltaKind,
        delta: &str,
        message_id: Option<&str>,
    ) -> Vec<RuntimeEvent> {
        const MAX_TEXT_BYTES: usize = 512 * 1024;
        const MAX_BLOCKS: usize = 4096;
        let mut events = Vec::new();
        if delta.is_empty() {
            return events;
        }
        let used = if kind == "reasoning" {
            &mut self.messages.thought_bytes
        } else {
            &mut self.messages.answer_bytes
        };
        let mut end = delta.len().min(MAX_TEXT_BYTES.saturating_sub(*used));
        while !delta.is_char_boundary(end) {
            end -= 1;
        }
        *used += end;
        if end < delta.len() {
            self.output_limit = Some(OutputLimit::Text);
        }
        if end == 0 {
            return events;
        }
        let starts_new_block = self.messages.open.as_ref().is_some_and(|block| {
            let changed_id = block
                .message_id
                .as_deref()
                .zip(message_id)
                .is_some_and(|(old, new)| old != new);
            block.kind != kind || changed_id
        });
        if starts_new_block {
            self.finish_commentary(&mut events);
        }
        if self.messages.open.is_none() {
            let index = self.messages.completed.len();
            if index >= MAX_BLOCKS {
                self.output_limit = Some(OutputLimit::Text);
                return events;
            }
            let id = format!("{}:{kind}:{index}", self.turn);
            let mut started = self.started(&id, kind, None);
            if kind == "agentMessage"
                && let RuntimeEvent::ItemStarted(item) = &mut started
            {
                // ACP may only reveal that this was the answer when the prompt ends.
                item.phase = RuntimeAgentMessagePhase::Commentary;
            }
            events.push(started);
            self.messages.open = Some(MessageBlock {
                item_id: id,
                message_id: None,
                kind,
                text: String::new(),
            });
        }
        let block = self.messages.open.as_mut().unwrap();
        if block.message_id.is_none() {
            block.message_id = message_id.map(str::to_owned);
        }
        let delta = &delta[..end];
        block.text.push_str(delta);
        let item_id = block.item_id.clone();
        events.push(RuntimeEvent::ItemDelta(RuntimeItemDelta {
            native_thread_id: Some(self.session.clone()),
            native_turn_id: self.turn.clone(),
            native_item_id: item_id,
            item_kind: kind.into(),
            delta_kind,
            delta: delta.into(),
            metadata: None,
            native: None,
        }));
        events
    }

    fn tool_update(&mut self, update: &Value, ordinal: Option<i64>) -> Vec<RuntimeEvent> {
        let Some(id) = update["toolCallId"]
            .as_str()
            .filter(|id| !id.is_empty() && id.len() <= 512)
        else {
            return Vec::new();
        };
        let id = self.tool_id(id);
        let started = !self.tools.contains_key(&id);
        let mut events = Vec::new();
        if started {
            self.finish_commentary(&mut events);
            if self.tools.len() >= 512 {
                self.output_limit = Some(OutputLimit::Tools);
                return events;
            }
            let name = update["title"]
                .as_str()
                .or_else(|| update["kind"].as_str())
                .unwrap_or("ACP tool")
                .chars()
                .take(160)
                .collect();
            self.tools.insert(
                id.clone(),
                ToolState {
                    command: Vec::new(),
                    output: None,
                    output_truncated: false,
                    cwd: None,
                    exit_code: None,
                    managed_name: None,
                    signature: None,
                    patch_ordinals: ordinal.map(|start| start..start),
                    name,
                    kind: None,
                    published_kind: None,
                    reported_status: None,
                    changed_files: Vec::new(),
                    diffs: Vec::new(),
                    diff_bytes: 0,
                },
            );
        }
        let tool = self.tools.get_mut(&id).unwrap();
        if tool.terminal_status().is_some() {
            return events;
        }
        if let Some(content) = update["content"].as_array() {
            let mut diffs = Vec::new();
            let mut bytes = self.diff_bytes.saturating_sub(tool.diff_bytes);
            let prior = bytes;
            for block in content.iter().filter(|block| block["type"] == "diff") {
                bytes = bytes.saturating_add(
                    ["path", "oldText", "newText"]
                        .iter()
                        .map(|field| block[*field].as_str().map_or(0, str::len))
                        .sum::<usize>(),
                );
                if bytes > 512 * 1024 || diffs.len() == 64 {
                    self.output_limit = Some(OutputLimit::Tools);
                    return events;
                }
                diffs.push(json!({"path":block["path"],"oldText":block["oldText"],"newText":block["newText"]}));
            }
            self.diff_bytes = bytes;
            tool.diff_bytes = bytes - prior;
            tool.diffs = diffs;
        }
        if tool.published_kind.is_none() && tool.managed_name.is_none() {
            tool.managed_name = self
                .mcp_timeline
                .as_ref()
                .and_then(|timeline| timeline.reported_name(update))
                .map(str::to_owned);
        }
        if let Some(name) = &tool.managed_name
            && update["rawInput"].is_object()
        {
            let raw = &update["rawInput"];
            let arguments = if raw["providerIdentifier"].is_string() && raw["toolName"].is_string()
            {
                &raw["args"]
            } else {
                raw
            };
            tool.signature = AcpToolTimeline::signature(name, arguments);
        }
        let previous_output = tool.output.clone();
        let display_kind = tool.apply_update(update);
        if tool.terminal_status().is_some() {
            tool.patch_ordinals = tool
                .patch_ordinals
                .take()
                .zip(ordinal)
                .and_then(|(opened, end)| (opened.start < end).then_some(opened.start..end));
            self.completed_tool_ids.push(id.clone());
        }
        // The facade owns the execution card for projected MCP tools.
        if tool.managed_name.is_some() {
            return events;
        }
        // An ACP registration can precede its classification. Publish one start
        // with the resolved type; sparse updates keep that type through recovery.
        let Some(item_kind) =
            display_kind.or_else(|| tool.terminal_status().map(|_| "dynamicToolCall"))
        else {
            return events;
        };
        let first_publication = tool.published_kind.replace(item_kind).is_none();
        let started_metadata = first_publication.then(|| tool.metadata("inProgress", false));
        let terminal_metadata = tool
            .terminal_status()
            .map(|status| tool.metadata(status, self.mcp_timeline.is_none()));

        // ACP content is a replacement snapshot. Append only a new suffix, and
        // use the terminal snapshot if the agent replaces or truncates its output.
        let output_delta = (item_kind == "commandExecution" && terminal_metadata.is_none())
            .then(|| {
                tool.output
                    .as_deref()?
                    .strip_prefix(previous_output.as_deref().unwrap_or(""))
            })
            .flatten()
            .filter(|delta| !delta.is_empty())
            .map(str::to_owned);
        if let Some(metadata) = started_metadata {
            let mut event = self.started(&id, item_kind, None);
            if let RuntimeEvent::ItemStarted(item) = &mut event {
                item.metadata = Some(metadata);
            }
            events.push(event);
        }
        if let Some(delta) = output_delta {
            events.push(RuntimeEvent::ItemDelta(RuntimeItemDelta {
                native_thread_id: Some(self.session.clone()),
                native_turn_id: self.turn.clone(),
                native_item_id: id.clone(),
                item_kind: item_kind.into(),
                delta_kind: RuntimeItemDeltaKind::ToolProgress,
                delta,
                metadata: None,
                native: None,
            }));
        }
        if let Some(metadata) = terminal_metadata {
            events.push(self.completed(&id, item_kind, Some(metadata)));
        }
        events
    }

    fn tools_in_completion_order(&self) -> impl Iterator<Item = (&String, &ToolState)> {
        self.completed_tool_ids
            .iter()
            .map(|id| (id, &self.tools[id]))
            .chain(
                self.tools
                    .iter()
                    .filter(|(_, tool)| tool.terminal_status().is_none()),
            )
    }

    fn tool_reports(&self) -> RuntimeEvent {
        let reports = self
            .tools_in_completion_order()
            .map(|(id, tool)| {
                json!({
                    "callerItemId": id,
                    "title": tool.name,
                    "kind": tool.kind,
                    "reportedStatus": tool.reported_status,
                    "acpDiffs":tool.diffs,
                    "acpPatchOrdinals": tool.patch_ordinals,
                })
            })
            .collect::<Vec<_>>();
        let mut event = self.completed(
            &format!("{}:acp-tool-reports", self.turn),
            "acpToolReports",
            Some(json!({"callerReports": reports})),
        );
        if let RuntimeEvent::ItemCompleted(item) = &mut event {
            item.text = Some(
                "ACP reported tool activity without execution correlation. Pioneer MCP executions are recorded by the bridge.".to_owned(),
            );
        }
        event
    }

    fn started(&self, id: &str, kind: &str, title: Option<&str>) -> RuntimeEvent {
        RuntimeEvent::ItemStarted(RuntimeItemStarted {
            native_thread_id: Some(self.session.clone()),
            native_turn_id: self.turn.clone(),
            native_item_id: id.into(),
            item_kind: kind.into(),
            title: title.map(str::to_owned),
            phase: RuntimeAgentMessagePhase::FinalAnswer,
            metadata: None,
            native_item_redacted: None,
            native: None,
        })
    }

    fn completed(&self, id: &str, kind: &str, metadata: Option<Value>) -> RuntimeEvent {
        RuntimeEvent::ItemCompleted(self.completed_item(id, kind, metadata))
    }

    fn completed_item(
        &self,
        id: &str,
        kind: &str,
        metadata: Option<Value>,
    ) -> RuntimeItemCompleted {
        RuntimeItemCompleted {
            native_thread_id: Some(self.session.clone()),
            native_turn_id: self.turn.clone(),
            native_item_id: id.into(),
            item_kind: kind.into(),
            text: None,
            summary: Vec::new(),
            content: Vec::new(),
            phase: RuntimeAgentMessagePhase::FinalAnswer,
            metadata,
            native_item_redacted: None,
            native: None,
        }
    }
}

impl ToolState {
    fn terminal_status(&self) -> Option<&'static str> {
        self.reported_status
            .filter(|status| matches!(*status, "completed" | "failed"))
    }

    fn item_kind(&self) -> &'static str {
        self.published_kind.unwrap_or("dynamicToolCall")
    }

    fn display_kind(&self, update: &Value) -> Option<&'static str> {
        match self.kind {
            Some("execute") => return Some("commandExecution"),
            Some("edit" | "delete" | "move") => return Some("fileChange"),
            None | Some("other") => {}
            Some(_) => return Some("dynamicToolCall"),
        }
        if self
            .diffs
            .iter()
            .any(|diff| diff["path"].is_string() && diff["newText"].is_string())
        {
            return Some("fileChange");
        }
        // Grok can stamp the tool identity before it refines the standard ACP kind.
        // These fields describe presentation only; permissions use the standard kind.
        let stamp = &update["_meta"]["x.ai/tool"];
        match (stamp["namespace"].as_str(), stamp["kind"].as_str()) {
            (Some("grok_build" | "grok_build_concise" | "grok_build_hashline"), Some(kind)) => {
                match kind {
                    "write" | "edit" | "move" | "delete" => Some("fileChange"),
                    "execute" => Some("commandExecution"),
                    "read" | "search" | "list_dir" => Some("dynamicToolCall"),
                    _ => None,
                }
            }
            _ => None,
        }
    }

    fn apply_update(&mut self, update: &Value) -> Option<&'static str> {
        if let Some(title) = update["title"].as_str().filter(|title| !title.is_empty()) {
            self.name = title.chars().take(160).collect();
        }
        if let Some(kind) = update.get("kind").filter(|kind| !kind.is_null()) {
            self.kind = acp_tool_kind(kind);
        }
        self.reported_status = match update["status"].as_str() {
            Some("pending") => Some("pending"),
            Some("in_progress") => Some("in_progress"),
            Some("completed") => Some("completed"),
            Some("failed") => Some("failed"),
            _ => self.reported_status,
        };
        let display_kind = self.published_kind.or_else(|| self.display_kind(update));
        if matches!(display_kind, None | Some("commandExecution")) {
            let input = &update["rawInput"];
            let input = if input.is_object() {
                input
            } else {
                &update["_meta"]["x.ai/tool"]["input"]
            };
            let command = input
                .get("command")
                .or_else(|| input.get("CommandLine"))
                .or_else(|| input.get("commandLine"));
            if let Some(command) = command {
                // Keep argument boundaries; a shell command string is one display entry.
                self.command = match command {
                    Value::String(value) => vec![value.chars().take(4096).collect()],
                    Value::Array(argv)
                        if argv.len() <= 128
                            && argv.iter().all(Value::is_string)
                            && argv
                                .iter()
                                .filter_map(Value::as_str)
                                .map(str::len)
                                .sum::<usize>()
                                <= 4096 =>
                    {
                        argv.iter()
                            .filter_map(Value::as_str)
                            .map(str::to_owned)
                            .collect()
                    }
                    _ => Vec::new(),
                };
            }
            if let Some(cwd) = input
                .get("cwd")
                .or_else(|| input.get("Cwd"))
                .and_then(Value::as_str)
            {
                self.cwd = Some(cwd.chars().take(1024).collect());
            }
        }
        if display_kind == Some("commandExecution") {
            let raw = &update["rawOutput"];
            if let Some(output) = raw
                .get("aggregatedOutput")
                .or_else(|| raw.get("output"))
                .and_then(Value::as_str)
            {
                self.set_output(std::iter::once(output));
            } else if raw["stdout"].is_string() || raw["stderr"].is_string() {
                self.set_output(
                    [raw["stdout"].as_str(), raw["stderr"].as_str()]
                        .into_iter()
                        .flatten(),
                );
            } else if let Some(blocks) = update["content"].as_array() {
                self.set_output(
                    blocks
                        .iter()
                        .filter(|b| b["type"] == "content" && b["content"]["type"] == "text")
                        .filter_map(|b| b["content"]["text"].as_str()),
                );
            }
            if let Some(code) = update["rawOutput"]["exitCode"]
                .as_i64()
                .and_then(|n| i32::try_from(n).ok())
            {
                self.exit_code = Some(code);
            }
        }
        if let Some(locations) = update["locations"].as_array() {
            self.changed_files = locations
                .iter()
                .filter_map(|loc| loc["path"].as_str())
                .take(64)
                .map(|path| path.chars().take(1024).collect())
                .collect();
        } else if self.changed_files.is_empty() && matches!(display_kind, None | Some("fileChange"))
        {
            let input = &update["rawInput"];
            let normalized = &update["_meta"]["x.ai/tool"]["input"];
            for path in [
                normalized.get("path"),
                input.get("path"),
                input.get("file_path"),
                input.get("TargetFile"),
                input.get("source_path"),
                input.get("destination_path"),
            ]
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .filter(|path| !path.is_empty())
            {
                let path: String = path.chars().take(1024).collect();
                if !self.changed_files.contains(&path) {
                    self.changed_files.push(path);
                }
            }
        }
        display_kind
    }

    fn set_output<'a>(&mut self, chunks: impl Iterator<Item = &'a str>) {
        const MAX_BYTES: usize = 8192;
        let mut chunks = chunks.peekable();
        if chunks.peek().is_none() {
            return;
        }
        let mut output = String::new();
        self.output_truncated = false;
        for chunk in chunks {
            let mut end = chunk.len().min(MAX_BYTES - output.len());
            while !chunk.is_char_boundary(end) {
                end -= 1;
            }
            output.push_str(&chunk[..end]);
            if end < chunk.len() {
                self.output_truncated = true;
                break;
            }
        }
        self.output = (!output.is_empty()).then_some(output);
    }

    fn metadata(&self, status: &str, include_diffs: bool) -> Value {
        let mut paths = self.changed_files.clone();
        for path in self.diffs.iter().filter_map(|diff| diff["path"].as_str()) {
            let path: String = path.chars().take(1024).collect();
            if paths.len() < 64 && !paths.contains(&path) {
                paths.push(path);
            }
        }
        let mut metadata = json!({
            "toolName": self.name,
            "message": self.name,
            "status": status,
            "changedFiles": paths,
            "acpToolKind": self.kind,
            "source": "acp_tool_report",
        });
        if self.managed_name.is_some() {
            metadata["namespace"] = json!("ACP");
        }
        if self.item_kind() == "commandExecution" {
            metadata["command"] = json!(self.command);
            metadata["cwd"] = json!(self.cwd);
            metadata["exitCode"] = json!(self.exit_code);
            metadata["aggregatedOutput"] = json!(self.output);
            metadata["truncated"] = json!(self.output_truncated);
        }
        if include_diffs && status == "completed" && !self.diffs.is_empty() {
            metadata["acpDiffs"] = json!(self.diffs);
            metadata["acpPatchOrdinals"] = json!(self.patch_ordinals);
        }
        metadata
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reasoning_selection_uses_native_values_and_model_selection_uses_exact_ids() {
        let option = json!({
            "currentValue":"LOW",
            "options":[{"group":"fast","options":[{"value":"HIGH"},{"value":"HIGH"}]},
                       {"value":"extraHigh"},{"value":"LOW"},{"value":"low"},
                       {"value":"OFF"},{"value":"DISABLED"},
                       {"value":"Turbo"},{"value":"turbo"}],
        });
        for (public, expected) in [("high", "HIGH"), ("xhigh", "extraHigh"), ("low", "low")] {
            assert_eq!(
                native_config_value(&option, "thought_level", public).unwrap(),
                expected
            );
        }
        for ambiguous in ["none", "Turbo"] {
            assert!(
                native_config_value(&option, "thought_level", ambiguous)
                    .unwrap_err()
                    .to_string()
                    .contains("ambiguous")
            );
        }

        let model = json!({"currentValue":"Default","options":[{"value":"Model-A"}]});
        assert_eq!(
            native_config_value(&model, "model", "Model-A").unwrap(),
            "Model-A"
        );
        assert!(native_config_value(&model, "model", "model-a").is_err());
    }

    #[tokio::test]
    async fn managed_mcp_streams_native_tools_and_preserves_parallel_bridge_reports()
    -> anyhow::Result<()> {
        pioneer_postgres_test::with_database(async |fixture| {
            use crate::cli_runtime::projector::{
                CLIRuntimeProjectorContext, project_cli_runtime_event,
            };
            use pioneer_protocol::{AgentDurableEvent, TurnItem};
            use pioneer_tools::apply_patch::file_mutation::FileVersionToken;

            let mut active = ActivePrompt {
                session: "session".into(),
                turn: "turn".into(),
                request_id: JsonlRpcId::Number(1),
                started: true,
                cancelling: false,
                callbacks: Default::default(),
                output_limit: None,
                mcp_timeline: Some(Arc::new(AcpToolTimeline::from_names("pioneer__", ["read"].into_iter()))),
                requests: HashMap::new(),
                messages: PromptMessages::default(),
                tools: BTreeMap::new(),
                completed_tool_ids: Vec::new(),
                diff_bytes: 0,
            };
            for id in ["a", "z"] {
                let args = json!({"path":id});
                let signature = AcpToolTimeline::signature("read", &args).unwrap();
                active.mcp_timeline.as_ref().unwrap().record(signature, false);
                let open = json!({"sessionUpdate":"tool_call", "toolCallId":id, "title":"Read", "name":"pioneer__read", "rawInput":args, "kind":"read"});
                assert!(active.needs_patch_ordinal(&open));
                assert!(active.update(&open, Some(2)).is_empty());
            }
            assert!(matches!(active.update(&json!({
                "sessionUpdate":"tool_call", "toolCallId":"native", "title":"List files", "kind":"search",
            }), None).as_slice(), [RuntimeEvent::ItemStarted(item)] if item.native_item_id == "turn:tool:native"));
            for (id, before, after) in [("z", "A", "B"), ("a", "B", "C"), ("native", "C", "D")] {
                active.update(&json!({"sessionUpdate":"tool_call_update","toolCallId":id,
                    "content":[{"type":"diff","path":"a.txt","oldText":before,"newText":after}]}), None);
            }
            active.update(&json!({"sessionUpdate":"tool_call_update","toolCallId":"native","content":[]}), None);
            for (id, status) in [
                ("z", "completed"),
                ("native", "completed"),
                ("a", "completed"),
            ] {
                let completed = json!({"sessionUpdate":"tool_call_update", "toolCallId":id, "status":status, "content":null});
                assert_eq!(active.needs_patch_ordinal(&completed), id != "native");
                let live = active.update(&completed, Some(3));
                if id == "native" {
                    assert!(matches!(live.as_slice(), [RuntimeEvent::ItemCompleted(item)] if item.native_item_id == "turn:tool:native"));
                } else {
                    assert!(live.is_empty());
                }
            }

            let mut state = TurnState {
                active: Some(active),
                ..Default::default()
            };
            let mut events = complete_prompt(
                &mut state,
                Some(JsonlRpcResponse {
                    id: Some(JsonlRpcId::Number(1)),
                    result: Some(json!({"stopReason":"end_turn"})),
                    error: None,
                    extra: Default::default(),
                    raw: Value::Null,
                }),
            );
            let [
                RuntimeEvent::ItemCompleted(summary),
                RuntimeEvent::TurnCompleted(_),
            ] = events.as_slice()
            else {
                panic!("expected one caller report and the terminal turn");
            };
            let (_, _, snapshot) = state.terminal.unwrap();
            let [RuntimeEvent::ItemCompleted(native), RuntimeEvent::ItemCompleted(recovered)] = snapshot.reconciliation_events.as_slice()
            else {
                panic!("expected native tool and aggregate report during recovery");
            };
            assert_eq!(native.native_item_id, "turn:tool:native");
            assert_eq!(summary.native_item_id, recovered.native_item_id);
            assert_eq!(summary.metadata, recovered.metadata);
            let reports = &summary.metadata.as_ref().unwrap()["callerReports"];
            assert_eq!(reports[0]["acpPatchOrdinals"], json!({"start":2,"end":3}));
            assert_eq!(reports[2]["acpPatchOrdinals"], reports[0]["acpPatchOrdinals"]);

            let store = pioneer_crud::CrudStore::new(pioneer_postgres_pools::PostgresDatabase::new(
                fixture.connect_read_only().await?, fixture.connection().clone()));
            let binding = pioneer_crud::CliRuntimeTurnBindingRecord {
                input_mapping_frame: None,
                input_mapping_has_inline_history: false,
                input_mapping_revision: 0,
                input_mapping_identity: String::new(),
                turn_id: "turn".to_owned(),
                workspace_id: "workspace".to_owned(),
                runtime_id: "acp".to_owned(),
                thread_id: "thread".to_owned(),
                continuation_thread_id: "thread".to_owned(),
                runtime_kind: "acp".to_owned(),
                native_thread_id: "native-thread".to_owned(),
                native_turn_id: Some("native-turn".to_owned()),
                native_goal_status: None,
                native_goal_turn_id: None,
                native_goal_observed_at: None,
                request_id: None,
                status: "running".to_owned(),
                model: None,
                cwd: None,
                sandbox_json: None,
                approval_policy: None,
                input_mapping_json: "{}".to_owned(),
                mcp: None,
                created_at: chrono::Utc::now().fixed_offset(),
                updated_at: chrono::Utc::now().fixed_offset(),
            };
            let mut replay = RuntimeEvent::ItemCompleted(recovered.clone());
            for event in [&mut events[0], &mut replay] {
                crate::cli_runtime::acp_history::persist(&store, &binding, event).await?;
            }
            let history = pioneer_tools::apply_patch::history::PostgresAppliedPatchStore::new(store.database_connection());
            let records = history.records_for_turn_page("thread", "turn", None, 8).await?;
            assert_eq!(records.len(), 2);
            for (row, (before, after)) in records.iter().zip([("A", "B"), ("B", "C")]) {
                let change = &row.record.changes[0];
                assert_eq!(change.source_path, "a.txt");
                assert_eq!(
                    change.before.as_ref().unwrap().content_hash,
                    *FileVersionToken::from_bytes(before.as_bytes()).digest(),
                );
                assert_eq!(
                    change.after.as_ref().unwrap().content_hash,
                    *FileVersionToken::from_bytes(after.as_bytes()).digest(),
                );
            }

            let projected = project_cli_runtime_event(
                &CLIRuntimeProjectorContext {
                    workspace_id: "workspace".into(),
                    thread_id: "thread".into(),
                    turn_id: "pioneer-turn".into(),
                    recovery: None,
                    codex_retry_attempt_id: None,
                },
                &events[0],
            );
            let [AgentDurableEvent::ItemCompleted { notification }] = projected.durable.as_slice()
            else {
                panic!("expected one informational item");
            };
            let TurnItem::SystemEvent {
                details: Some(details),
                ..
            } = &notification.item
            else {
                panic!("caller reports must not become tool executions");
            };
            assert_eq!(
                details["callerReports"],
                json!([
                    {"callerItemId":"turn:tool:z","title":"Read","kind":"read","reportedStatus":"completed"},
                    {"callerItemId":"turn:tool:native","title":"List files","kind":"search","reportedStatus":"completed"},
                    {"callerItemId":"turn:tool:a","title":"Read","kind":"read","reportedStatus":"completed"},
                ])
            );
            Ok(())
        }).await
    }

    #[test]
    fn acp_plan_keeps_checklist_fields_only_in_the_durable_timeline() {
        use crate::cli_runtime::projector::{
            CLIRuntimeProjectorContext, project_cli_runtime_event,
        };
        use pioneer_protocol::{AgentDurableEvent, TurnItem};

        let mut active = ActivePrompt {
            session: "session".into(),
            turn: "turn".into(),
            request_id: JsonlRpcId::Number(1),
            started: true,
            cancelling: false,
            callbacks: Default::default(),
            output_limit: None,
            mcp_timeline: None,
            requests: HashMap::new(),
            messages: PromptMessages::default(),
            tools: BTreeMap::new(),
            completed_tool_ids: Vec::new(),
            diff_bytes: 0,
        };
        let events = active.update(&json!({
            "sessionUpdate":"plan",
            "entries":[
                {
                    "content":"Inspect state",
                    "priority":"high",
                    "status":"in_progress",
                    "_meta":{"provider":{"api_key":"fixture-key"}},
                    "extension":{"headers":{"authorization":"fixture-token"}},
                },
                {"content":"Malformed","priority":"low","status":{"password":"fixture-password"}},
            ],
        }), None);
        let [event] = events.as_slice() else {
            panic!("expected one plan event");
        };
        let projected = project_cli_runtime_event(
            &CLIRuntimeProjectorContext {
                workspace_id: "workspace".into(),
                thread_id: "thread".into(),
                turn_id: "pioneer-turn".into(),
                recovery: None,
                codex_retry_attempt_id: None,
            },
            event,
        );
        let [AgentDurableEvent::ItemCompleted { notification }] = projected.durable.as_slice()
        else {
            panic!("expected one durable plan item");
        };
        let TurnItem::SystemEvent {
            details: Some(details),
            ..
        } = &notification.item
        else {
            panic!("expected a plan system event");
        };
        assert_eq!(
            details["plan"],
            json!([{"content":"Inspect state","priority":"high","status":"in_progress"}])
        );
    }

    fn streaming_turn() -> TurnState {
        TurnState {
            active: Some(ActivePrompt {
                session: "session".into(),
                turn: "native-turn".into(),
                request_id: JsonlRpcId::Number(1),
                started: false,
                cancelling: false,
                callbacks: Default::default(),
                output_limit: None,
                mcp_timeline: None,
                requests: HashMap::new(),
                messages: PromptMessages::default(),
                tools: BTreeMap::new(),
                completed_tool_ids: Vec::new(),
                diff_bytes: 0,
            }),
            ..Default::default()
        }
    }

    #[test]
    fn native_acp_tools_have_identical_live_and_recovered_cards_with_and_without_mcp() {
        for managed in [false, true] {
            let mut state = streaming_turn();
            let active = state.active.as_mut().unwrap();
            active.ensure_started();
            active.mcp_timeline = managed.then(|| Arc::new(AcpToolTimeline::default()));
            let cases = [
                ("Read", "read", "dynamicToolCall"),
                ("Edit", "edit", "fileChange"),
                ("Move", "move", "fileChange"),
                ("Delete", "delete", "fileChange"),
                ("Run", "execute", "commandExecution"),
                ("Plan", "think", "dynamicToolCall"),
            ];
            let mut completions = Vec::new();
            let context = crate::cli_runtime::projector::CLIRuntimeProjectorContext {
                workspace_id: "workspace".into(),
                thread_id: "thread".into(),
                turn_id: "turn".into(),
                recovery: None,
                codex_retry_attempt_id: None,
            };
            for (id, kind, expected) in cases {
                let start = json!({"sessionUpdate":"tool_call","toolCallId":id,"title":id,"kind":kind,
                    "rawInput":{"CommandLine":"ls -a","Cwd":"/work"},
                    "locations":[{"path":"/work/a.md"}]});
                let events = active.update(&start, None);
                assert!(
                    matches!(events.as_slice(), [RuntimeEvent::ItemStarted(item)] if item.item_kind == expected)
                );
                if kind == "execute" {
                    let snapshot = json!({"sessionUpdate":"tool_call_update","toolCallId":id,
                        "rawOutput":{"output":"a"}});
                    assert!(
                        matches!(active.update(&snapshot, None).as_slice(),[RuntimeEvent::ItemDelta(d)] if d.delta == "a")
                    );
                    assert!(active.update(&snapshot, None).is_empty());
                }
                let finish = json!({"sessionUpdate":"tool_call_update","toolCallId":id,"status":"completed",
                    "rawOutput":{"output":"a.md","exitCode":0}});
                let events = active.update(&finish, None);
                let [RuntimeEvent::ItemCompleted(item)] = events.as_slice() else {
                    panic!("missing terminal item for {id}");
                };
                assert_eq!(item.item_kind, expected);
                let meta = item.metadata.as_ref().unwrap();
                assert_eq!(meta["changedFiles"], json!(["/work/a.md"]));
                if kind == "execute" {
                    assert_eq!(meta["command"], json!(["ls -a"]));
                    assert_eq!(meta["cwd"], "/work");
                    assert_eq!(meta["aggregatedOutput"], "a.md");
                    assert_eq!(meta["exitCode"], 0);
                }
                use pioneer_protocol::{AgentDurableEvent, TurnItem};
                let projection =
                    crate::cli_runtime::projector::project_cli_runtime_event(&context, &events[0]);
                let [AgentDurableEvent::ItemCompleted { notification }] =
                    projection.durable.as_slice()
                else {
                    panic!("expected one stored tool for {id}");
                };
                assert!(matches!(
                    (expected, &notification.item),
                    ("fileChange", TurnItem::FileChange { .. })
                        | ("commandExecution", TurnItem::CommandExecution { .. })
                        | ("dynamicToolCall", TurnItem::DynamicToolCall { .. })
                ));
                completions.push(item.clone());
                assert!(active.update(&finish, None).is_empty());
            }
            complete_prompt(&mut state, None);
            let recovered = state.terminal.unwrap().2.reconciliation_events;
            assert_eq!(recovered.len(), completions.len());
            for (event, expected) in recovered.iter().zip(completions) {
                assert!(matches!(event, RuntimeEvent::ItemCompleted(item) if *item == expected));
            }
        }
    }

    #[test]
    fn acp_late_kind_classifies_each_grok_tool_once_in_live_and_recovered_timelines() {
        use crate::cli_runtime::projector::{
            CLIRuntimeProjectorContext, project_cli_runtime_event,
        };
        use pioneer_protocol::{AgentDurableEvent, TurnItem};

        let context = CLIRuntimeProjectorContext {
            workspace_id: "workspace".into(),
            thread_id: "thread".into(),
            turn_id: "turn".into(),
            recovery: None,
            codex_retry_attempt_id: None,
        };
        for managed in [false, true] {
            for first_kind in [Value::Null, json!("other")] {
                let mut state = streaming_turn();
                let active = state.active.as_mut().unwrap();
                active.mcp_timeline = managed.then(|| Arc::new(AcpToolTimeline::default()));
                active.ensure_started();
                let mut completed = Vec::new();
                for (id, initial, title, refined, expected) in [
                    ("w", "write", "Write a.md", "edit", "fileChange"),
                    (
                        "x",
                        "run_terminal_command",
                        "Execute pwd",
                        "execute",
                        "commandExecution",
                    ),
                    ("r", "read_file", "Read a.md", "read", "dynamicToolCall"),
                ] {
                    let mut registration = json!({"sessionUpdate":"tool_call","toolCallId":id,
                        "title":initial,"status":"pending","rawInput":{"command":"pwd","file_path":"a.md"}});
                    if !first_kind.is_null() {
                        registration["kind"] = first_kind.clone();
                    }
                    assert!(active.update(&registration, None).is_empty());
                    let details = json!({"sessionUpdate":"tool_call_update","toolCallId":id,
                        "title":title,"kind":refined,"locations":[{"path":"a.md"}]});
                    let opened = active.update(&details, None);
                    let [RuntimeEvent::ItemStarted(start)] = opened.as_slice() else {
                        panic!("expected one classified start")
                    };
                    assert_eq!(start.item_kind, expected);
                    assert!(active.update(&details, None).is_empty());
                    let terminal = json!({"sessionUpdate":"tool_call_update","toolCallId":id,"status":"completed"});
                    let closed = active.update(&terminal, None);
                    let [RuntimeEvent::ItemCompleted(end)] = closed.as_slice() else {
                        panic!("expected one completion")
                    };
                    assert_eq!(end.native_item_id, start.native_item_id);
                    assert_eq!(end.item_kind, start.item_kind);
                    let projection = project_cli_runtime_event(&context, &closed[0]);
                    let [AgentDurableEvent::ItemCompleted { notification }] =
                        projection.durable.as_slice()
                    else {
                        panic!("expected durable completion")
                    };
                    match (&notification.item, refined) {
                        (TurnItem::FileChange { changed_files, .. }, "edit") => {
                            assert_eq!(changed_files.as_slice(), ["a.md"])
                        }
                        (TurnItem::CommandExecution { command, .. }, "execute") => {
                            assert_eq!(command.as_slice(), ["pwd"])
                        }
                        (TurnItem::DynamicToolCall { .. }, "read") => {}
                        _ => panic!("wrong durable item for {refined}"),
                    }
                    assert!(active.update(&terminal, None).is_empty());
                    completed.extend(closed);
                }
                complete_prompt(&mut state, None);
                assert_eq!(state.terminal.unwrap().2.reconciliation_events, completed);
            }
        }
    }

    #[test]
    fn acp_structured_write_identity_can_open_the_file_card_before_refinement() {
        let mut state = streaming_turn();
        let active = state.active.as_mut().unwrap();
        let initial = json!({"toolCallId":"w","kind":"other","status":"pending",
            "_meta":{"x.ai/tool":{"namespace":"grok_build","kind":"write"}},
            "rawInput":{"file_path":"a.md"}});
        let events = active.tool_update(&initial, None);
        assert!(
            matches!(events.as_slice(), [RuntimeEvent::ItemStarted(item)]
            if item.item_kind == "fileChange" && item.metadata.as_ref().unwrap()["changedFiles"] == json!(["a.md"]))
        );
        assert!(
            active
                .tool_update(&json!({"toolCallId":"w","kind":"edit"}), None)
                .is_empty()
        );
        assert!(
            matches!(active.tool_update(&json!({"toolCallId":"w","status":"completed"}), None).as_slice(),
            [RuntimeEvent::ItemCompleted(item)] if item.item_kind == "fileChange")
        );
    }

    #[test]
    fn acp_unclassified_tool_finishes_as_generic_with_its_original_id() {
        let mut state = streaming_turn();
        let active = state.active.as_mut().unwrap();
        let open = json!({"toolCallId":"unknown","kind":"other","title":"Write"});
        assert!(active.tool_update(&open, None).is_empty());
        let done = json!({"toolCallId":"unknown","status":"failed"});
        let events = active.tool_update(&done, None);
        assert!(
            matches!(events.as_slice(), [RuntimeEvent::ItemStarted(start),RuntimeEvent::ItemCompleted(end)]
            if start.native_item_id == end.native_item_id && start.item_kind == "dynamicToolCall" && end.item_kind == start.item_kind)
        );
        assert!(active.tool_update(&done, None).is_empty());
    }

    #[test]
    fn a_similar_title_or_ambiguous_bridge_call_does_not_hide_provider_activity() {
        let mut state = streaming_turn();
        let active = state.active.as_mut().unwrap();
        active.ensure_started();
        let timeline = AcpToolTimeline::from_names("pioneer__", ["lookup"].into_iter());
        let arguments = json!({"b":2,"a":1});
        timeline.record(
            AcpToolTimeline::signature("lookup", &arguments).unwrap(),
            false,
        );
        active.mcp_timeline = Some(Arc::new(timeline));
        let native = json!({"sessionUpdate":"tool_call","toolCallId":"shell","kind":"execute",
            "title":"Run pioneer__lookup","rawInput":{"command":"echo ok"}});
        assert!(
            matches!(active.update(&native, None).as_slice(), [RuntimeEvent::ItemStarted(item)]
            if item.item_kind == "commandExecution")
        );
        for id in ["agent-a", "agent-b"] {
            let call = json!({"sessionUpdate":"tool_call","toolCallId":id,"kind":"other","title":"Lookup",
                "_meta":{"x.ai/tool":{"name":"pioneer__lookup"}},"rawInput":{"a":1,"b":2},"status":"completed"});
            assert!(active.update(&call, None).is_empty());
        }
        let terminal = complete_prompt(&mut state, None);
        let reports = |events: &[RuntimeEvent]| {
            events
                .iter()
                .filter_map(|event| match event {
                    RuntimeEvent::ItemCompleted(item)
                        if item
                            .metadata
                            .as_ref()
                            .is_some_and(|m| m["namespace"] == "ACP") =>
                    {
                        Some(item.native_item_id.clone())
                    }
                    _ => None,
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(
            reports(&terminal),
            ["native-turn:tool:agent-a", "native-turn:tool:agent-b"]
        );
        assert_eq!(
            reports(&terminal),
            reports(&state.terminal.unwrap().2.reconciliation_events)
        );
    }

    #[test]
    fn terminal_reply_commits_the_streamed_message_once() {
        let mut state = streaming_turn();
        let active = state.active.as_mut().unwrap();
        assert_eq!(active.ensure_started().len(), 1);
        for text in ["hello", " world"] {
            active.update(
                &json!({
                    "sessionUpdate":"agent_message_chunk",
                    "content":{"type":"text","text":text},
                }),
                None,
            );
        }
        let response = JsonlRpcResponse {
            id: Some(JsonlRpcId::Number(1)),
            result: Some(json!({"stopReason":"end_turn"})),
            error: None,
            extra: Default::default(),
            raw: Value::Null,
        };
        let events = complete_prompt(&mut state, Some(response.clone()));
        assert!(matches!(&events[..], [
            RuntimeEvent::ItemCompleted(item),
            RuntimeEvent::TurnCompleted(_),
        ] if item.text.as_deref() == Some("hello world")));
        assert!(complete_prompt(&mut state, Some(response)).is_empty());
    }

    #[test]
    fn acp_commentary_and_answer_have_separate_live_and_recovered_items() {
        for managed in [false, true] {
            let mut state = streaming_turn();
            let active = state.active.as_mut().unwrap();
            active.mcp_timeline = managed.then(|| Arc::new(AcpToolTimeline::default()));
            let mut live = Vec::new();
            let text = |id: Option<&str>, delta: &str| {
                json!({
                    "sessionUpdate":"agent_message_chunk","messageId":id,
                    "content":{"type":"text","text":delta}
                })
            };
            live.extend(active.update(&text(Some("a"), "First "), None));
            live.extend(active.update(&text(Some("a"), "step."), None));
            live.extend(active.update(&text(Some("b"), "Next step."), None));
            live.extend(active.update(
                &json!({"sessionUpdate":"tool_call","toolCallId":"tool"}),
                None,
            ));
            live.extend(active.update(&json!({"sessionUpdate":"agent_thought_chunk","content":{"type":"text","text":"thinking"}}), None));
            active.observe_grok_stream(100, &mut live);
            live.extend(active.update(&text(None, "Checking."), None));
            active.observe_grok_stream(200, &mut live);
            live.extend(active.update(&text(None, "Done"), None));
            live.extend(active.update(&json!({"sessionUpdate":"tool_call_update","toolCallId":"tool","status":"completed"}), None));
            live.extend(active.update(&text(None, "."), None));
            live.extend(complete_prompt(
                &mut state,
                Some(JsonlRpcResponse {
                    id: Some(JsonlRpcId::Number(1)),
                    result: Some(json!({"stopReason":"end_turn"})),
                    error: None,
                    extra: Default::default(),
                    raw: Value::Null,
                }),
            ));
            let started: Vec<_> = live
                .iter()
                .filter_map(|event| match event {
                    RuntimeEvent::ItemStarted(item) if item.item_kind == "agentMessage" => {
                        assert_eq!(item.phase, RuntimeAgentMessagePhase::Commentary);
                        Some(item.native_item_id.clone())
                    }
                    _ => None,
                })
                .collect();
            let messages = |events: &[RuntimeEvent]| {
                events
                    .iter()
                    .filter_map(|event| match event {
                        RuntimeEvent::ItemCompleted(item) if item.item_kind == "agentMessage" => {
                            Some((
                                item.native_item_id.clone(),
                                item.phase,
                                item.text.clone().unwrap(),
                            ))
                        }
                        _ => None,
                    })
                    .collect::<Vec<_>>()
            };
            let completed = messages(&live);
            use RuntimeAgentMessagePhase::{Commentary, FinalAnswer};
            assert_eq!(
                completed
                    .iter()
                    .map(|(_, phase, text)| (*phase, text.as_str()))
                    .collect::<Vec<_>>(),
                [
                    (Commentary, "First step."),
                    (Commentary, "Next step."),
                    (Commentary, "Checking."),
                    (FinalAnswer, "Done.")
                ]
            );
            assert_eq!(
                started,
                completed
                    .iter()
                    .map(|(id, _, _)| id.clone())
                    .collect::<Vec<_>>()
            );
            assert_eq!(
                started
                    .iter()
                    .collect::<std::collections::HashSet<_>>()
                    .len(),
                4
            );
            assert_eq!(
                completed,
                messages(&state.terminal.unwrap().2.reconciliation_events)
            );
        }
    }

    #[test]
    fn interrupted_progress_is_never_published_as_the_final_answer() {
        for stop in [None, Some("cancelled")] {
            let mut state = streaming_turn();
            state.active.as_mut().unwrap().update(
                &json!({"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Working"}}), None);
            let events = complete_prompt(
                &mut state,
                stop.map(|reason| JsonlRpcResponse {
                    id: Some(JsonlRpcId::Number(1)),
                    result: Some(json!({"stopReason":reason})),
                    error: None,
                    extra: Default::default(),
                    raw: Value::Null,
                }),
            );
            assert!(events.iter().any(|event| matches!(event, RuntimeEvent::ItemCompleted(item)
                if item.text.as_deref() == Some("Working") && item.phase == RuntimeAgentMessagePhase::Commentary)));
        }
    }

    #[test]
    fn oversized_completion_is_failed_and_preserves_bounded_text() {
        let mut active = ActivePrompt {
            session: "session".into(),
            turn: "turn".into(),
            request_id: JsonlRpcId::Number(1),
            started: true,
            cancelling: false,
            callbacks: Default::default(),
            output_limit: None,
            mcp_timeline: None,
            requests: HashMap::new(),
            messages: PromptMessages::default(),
            tools: BTreeMap::new(),
            completed_tool_ids: Vec::new(),
            diff_bytes: 0,
        };
        active.text_chunk(
            "agentMessage",
            RuntimeItemDeltaKind::AgentMessage,
            &"x".repeat(512 * 1024 - 1),
            None,
        );
        active.text_chunk(
            "agentMessage",
            RuntimeItemDeltaKind::AgentMessage,
            "é",
            None,
        );
        let mut state = TurnState {
            active: Some(active),
            ..Default::default()
        };
        let events = complete_prompt(
            &mut state,
            Some(JsonlRpcResponse {
                id: Some(JsonlRpcId::Number(1)),
                result: Some(json!({"stopReason":"end_turn"})),
                error: None,
                extra: Default::default(),
                raw: Value::Null,
            }),
        );
        assert!(matches!(&events[..], [
            RuntimeEvent::ItemCompleted(item),
            RuntimeEvent::TurnFailed(failed),
        ] if item.text.as_ref().is_some_and(|text| text.len() == 512 * 1024 - 1)
            && failed.code.as_deref() == Some("acp_output_limit_exceeded")));
    }

    #[test]
    fn snapshot_recovers_terminal_tools_and_sparse_fields_without_reemitting_them() {
        let mut active = ActivePrompt {
            session: "session".into(),
            turn: "turn".into(),
            request_id: JsonlRpcId::Number(1),
            started: true,
            cancelling: false,
            callbacks: Default::default(),
            output_limit: None,
            mcp_timeline: None,
            requests: HashMap::new(),
            messages: PromptMessages::default(),
            tools: BTreeMap::new(),
            completed_tool_ids: Vec::new(),
            diff_bytes: 0,
        };
        let mut live = Vec::new();
        for (id, status) in [("ok", "completed"), ("bad", "failed")] {
            active.tool_update(
                &json!({
                    "toolCallId":id, "title":"Edit",
                    "content":[{"type":"diff","path":"/initial","newText":"draft"}],
                }),
                None,
            );
            let update = json!({
                "toolCallId":id, "status":status,
                "content":[{"type":"diff","path":"/final","newText":"final"}],
            });
            let terminal = active.tool_update(&update, None);
            let [RuntimeEvent::ItemCompleted(item)] = terminal.as_slice() else {
                panic!("expected one live terminal event");
            };
            assert_eq!(item.item_kind, "fileChange");
            assert_eq!(item.metadata.as_ref().unwrap()["status"], status);
            assert_eq!(
                item.metadata.as_ref().unwrap()["changedFiles"],
                json!(["/final"])
            );
            live.push(item.clone());
            assert!(active.tool_update(&update, None).is_empty());
        }
        active.tool_update(&json!({"toolCallId":"unfinished","title":"Read"}), None);
        let mut state = TurnState {
            active: Some(active),
            ..Default::default()
        };
        let events = complete_prompt(
            &mut state,
            Some(JsonlRpcResponse {
                id: Some(JsonlRpcId::Number(1)),
                result: Some(json!({"stopReason":"end_turn"})),
                error: None,
                extra: Default::default(),
                raw: Value::Null,
            }),
        );
        let [
            RuntimeEvent::ItemCompleted(unfinished),
            RuntimeEvent::TurnCompleted(_),
        ] = events.as_slice()
        else {
            panic!("expected only live cleanup and turn completion");
        };
        assert_eq!(unfinished.metadata.as_ref().unwrap()["status"], "cancelled");
        let (_, _, snapshot) = state.terminal.unwrap();
        assert_eq!(snapshot.reconciliation_events.len(), 3);
        let expected = live.iter().chain(std::iter::once(unfinished));
        for (event, item) in snapshot.reconciliation_events.iter().zip(expected) {
            assert!(matches!(event, RuntimeEvent::ItemCompleted(recovered) if recovered == item));
        }
    }

    #[test]
    fn tool_history_overflow_fails_a_natively_successful_prompt() {
        let mut state = TurnState {
            active: Some(ActivePrompt {
                session: "session".into(),
                turn: "turn".into(),
                request_id: JsonlRpcId::Number(1),
                started: true,
                cancelling: false,
                callbacks: Default::default(),
                output_limit: None,
                mcp_timeline: None,
                requests: HashMap::new(),
                messages: PromptMessages::default(),
                tools: BTreeMap::new(),
                completed_tool_ids: Vec::new(),
                diff_bytes: 0,
            }),
            ..Default::default()
        };
        let active = state.active.as_mut().unwrap();
        for id in 0..512 {
            assert_eq!(
                active
                    .tool_update(
                        &json!({
                            "toolCallId": id.to_string(), "status":"completed", "kind":"read",
                        }),
                        None
                    )
                    .len(),
                2
            );
        }
        assert!(
            active
                .tool_update(&json!({"toolCallId":"0","status":"completed"}), None)
                .is_empty()
        );
        assert!(active.output_limit.is_none());
        assert!(
            active
                .tool_update(&json!({"toolCallId":"512","status":"completed"}), None)
                .is_empty()
        );
        assert_eq!(active.tools.len(), 512);
        let events = complete_prompt(
            &mut state,
            Some(JsonlRpcResponse {
                id: Some(JsonlRpcId::Number(1)),
                result: Some(json!({"stopReason":"end_turn"})),
                error: None,
                extra: Default::default(),
                raw: Value::Null,
            }),
        );
        assert!(matches!(&events[..], [RuntimeEvent::TurnFailed(failed)]
            if failed.code.as_deref() == Some("acp_tool_history_limit_exceeded")));
    }

    #[test]
    fn permission_selection_never_offers_persistent_options() {
        let options = permission_options(&json!([
            {"kind":"allow_always","optionId":"always"},
            {"kind":"allow_once","optionId":"once"},
            {"kind":"reject_once","optionId":"reject"},
        ]))
        .unwrap();
        assert_eq!(options.len(), 2);
        let request = PermissionRequest {
            native_id: JsonlRpcId::Number(5),
            allow_once: Some("once".into()),
            reject_once: Some("reject".into()),
        };
        let selected = |option| json!({"outcome":{"outcome":"selected","optionId":option}});
        assert!(validate_permission_outcome(&request, &selected("once"), false).is_ok());
        assert!(validate_permission_outcome(&request, &selected("always"), false).is_err());
        assert!(validate_permission_outcome(&request, &selected("once"), true).is_err());
        assert!(validate_permission_outcome(&request, &cancelled_permission(), true).is_ok());
        assert!(
            permission_options(&json!([
                {"kind":"allow_always","optionId":"same"},
                {"kind":"reject_once","optionId":"same"},
            ]))
            .is_none()
        );
    }
}
