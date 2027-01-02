//! Translate ACP client requests into turn-scoped Pioneer tool invocations.
use super::manager::CLIAgentRuntimeSessionKey;
use crate::patch_history_observer::{PostgresPatchObserver, reserve_patch_history_capacity};
use anyhow::{Context, Result, bail, ensure};
use base64::Engine as _;
use pioneer_cli_agent_runtime::acp::{
    CreateTerminalRequest, ReadTextFileRequest, WriteTextFileRequest,
};
use pioneer_cli_agent_runtime::driver::JsonlRpcRequest;
use pioneer_cli_agent_runtime::event::*;
use pioneer_crud::{CliRuntimeTurnBindingRecord, CrudStore};
use pioneer_observability::work::WorkItem;
use pioneer_protocol::TurnExecutionSecuritySnapshot;
use pioneer_tools::apply_patch::{
    file_mutation::PatchRequestSource,
    history::{AppliedPatchRecordOutcome, InvocationIdentity, PostgresAppliedPatchStore},
};
use pioneer_tools::handlers::{ApplyPatchHandler, ReadFileHandler, UnifiedExecHandler};
use pioneer_tools::{
    ExecCommandArgs, LocalShellPayload, PermissionEvaluationContext, ToolCallSource,
    ToolDeltaPayload, ToolEventBus, ToolEventPayload, ToolEventTrace, ToolHandler, ToolInvocation,
    ToolOrchestrator, ToolPayload,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
};
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;

pub(super) struct Callbacks {
    pub store: Arc<CrudStore>,
    pub approval_broker: Arc<dyn pioneer_tools::PermissionApprovalBroker>,
    pub key: CLIAgentRuntimeSessionKey,
    pub events: mpsc::Sender<WorkItem<RuntimeEvent>>,
    pub max_bytes: usize,
}

#[derive(Default)]
pub(super) struct CallbackTurn {
    pub cancel: CancellationToken,
    terminals: Mutex<HashMap<String, Terminal>>,
}
#[derive(Clone)]
struct Terminal {
    cancel: CancellationToken,
    snapshot: watch::Receiver<Output>,
}
#[derive(Clone, Default)]
struct Output {
    text: String,
    truncated: bool,
    done: bool,
    exit: Option<i64>,
    signal: Option<String>,
    failed: bool,
}
impl Output {
    fn append(&mut self, text: &str, limit: usize) {
        self.text.push_str(text);
        let mut end = self.text.len().saturating_sub(limit);
        if end > 0 {
            self.truncated = true;
            while !self.text.is_char_boundary(end) {
                end += 1;
            }
            self.text.drain(..end);
        }
    }
}

impl CallbackTurn {
    pub async fn stop(&self) {
        self.cancel.cancel();
        let terminals = self.terminals.lock().unwrap().clone();
        for (_, mut terminal) in terminals {
            let _ = terminal.snapshot.wait_for(|s| s.done).await;
        }
    }
}
impl Drop for CallbackTurn {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

struct Authority {
    binding: CliRuntimeTurnBindingRecord,
    snapshot: TurnExecutionSecuritySnapshot,
    approval_broker: Arc<dyn pioneer_tools::PermissionApprovalBroker>,
    cancel: CancellationToken,
}
impl Authority {
    async fn authorize(
        &self,
        id: &str,
        name: &str,
        payload: ToolPayload,
        env: BTreeMap<String, String>,
        bus: &ToolEventBus,
    ) -> Result<(ToolInvocation, ToolEventTrace)> {
        ensure!(!self.cancel.is_cancelled(), "ACP turn ended");
        let mut invocation = ToolInvocation {
            call_id: id.into(),
            tool_name: name.into(),
            source: ToolCallSource::Model,
            payload,
            workdir: self.snapshot.sandbox.cwd.clone().into(),
            environment: env,
            attempt_id: 1,
            idempotency_key: None,
            recovery: Default::default(),
            permission_metadata: Default::default(),
            execution_security_snapshot: Some(self.snapshot.clone()),
            apply_patch_preflight: None,
            cancellation: self.cancel.child_token(),
        };
        let trace = bus.start_trace(self.binding.turn_id.clone(), id.to_owned(), name.to_owned());
        let context = PermissionEvaluationContext::for_turn(
            &self.binding.workspace_id,
            &self.binding.thread_id,
            &self.binding.turn_id,
            self.snapshot.permission_profile.clone(),
        );
        ToolOrchestrator::with_approval_broker(Default::default(), self.approval_broker.clone())
            .authorize_direct_invocation(&mut invocation, &trace, &context)
            .await?;
        Ok((invocation, trace))
    }
    async fn page(&self, path: &str, arguments: Value) -> Result<Value> {
        let mut args = arguments;
        args["path"] = json!(path);
        let (invocation, trace) = self
            .authorize(
                &uuid::Uuid::new_v4().to_string(),
                "read_file",
                ToolPayload::Function { arguments: args },
                Default::default(),
                &ToolEventBus::default(),
            )
            .await?;
        Ok(ReadFileHandler.handle(invocation, trace).await?.raw_json())
    }
}

fn next_read_selection(
    page: &Value,
    previous: &Value,
    end_line_exclusive: Option<u64>,
) -> Result<Option<Value>> {
    if page["truncated"] == false {
        return Ok(None);
    }
    let line = page["next_line"]
        .as_u64()
        .context("missing next read line")?;
    if end_line_exclusive.is_some_and(|end| line >= end) {
        return Ok(None);
    }
    let cursor = page["continuation"]
        .as_str()
        .context("missing file cursor")?;
    ensure!(previous["cursor"] != cursor, "file cursor did not advance");
    Ok(Some(
        json!({"cursor":cursor, "max_lines":end_line_exclusive.map(|end| end - line)}),
    ))
}

impl Callbacks {
    pub async fn handle(
        &self,
        owner: &CallbackTurn,
        pioneer_turn: &str,
        session: &str,
        turn: &str,
        request: &JsonlRpcRequest,
    ) -> Result<Value> {
        let binding = self
            .store
            .get_cli_runtime_turn_binding(pioneer_turn)
            .await?
            .context("missing ACP binding")?;
        ensure!(
            binding.workspace_id == self.key.workspace_id
                && binding.continuation_thread_id == self.key.thread_id
                && binding.runtime_id == self.key.runtime_id
                && binding.native_thread_id == session
                && binding.native_turn_id.as_deref() == Some(turn)
                && matches!(binding.status.as_str(), "running" | "starting")
                && !owner.cancel.is_cancelled(),
            "stale ACP callback"
        );
        let snapshot = self
            .store
            .get_turn_execution_security_snapshot(pioneer_turn)
            .await?
            .context("missing security snapshot")?
            .snapshot;
        let auth = Authority {
            binding,
            snapshot,
            approval_broker: self.approval_broker.clone(),
            cancel: owner.cancel.clone(),
        };
        let params = request.params.clone().unwrap_or_default();
        match request.method.as_str() {
            "fs/read_text_file" => {
                let args: ReadTextFileRequest = serde_json::from_value(params)?;
                ensure!(
                    args.path.is_absolute() && args.line != Some(0) && args.limit != Some(0),
                    "invalid file selection"
                );
                let path = args.path.to_str().context("invalid file path")?;
                let end_line_exclusive = args
                    .limit
                    .map(|limit| u64::from(args.line.unwrap_or(1)) + u64::from(limit));
                let mut selection = json!({"start_line":args.line.unwrap_or(1),"max_lines":args.limit.unwrap_or(u32::MAX)});
                let mut content = String::new();
                let mut version = None;
                loop {
                    let page = auth.page(path, selection.clone()).await?;
                    let token = page["version"].as_str().context("missing read version")?;
                    ensure!(
                        version.get_or_insert_with(|| token.to_owned()) == token,
                        "file changed during read"
                    );
                    content.push_str(page["text"].as_str().context("missing file text")?);
                    ensure!(
                        serde_json::to_vec(&content)?.len() + 256 < self.max_bytes,
                        "file exceeds frame limit"
                    );
                    let Some(next) = next_read_selection(&page, &selection, end_line_exclusive)?
                    else {
                        break;
                    };
                    selection = next;
                }
                Ok(json!({"content":content}))
            }
            "fs/write_text_file" => {
                let args: WriteTextFileRequest = serde_json::from_value(params)?;
                let path = args.path.to_str().context("invalid file path")?;
                ensure!(
                    args.path.is_absolute()
                        && path == path.trim()
                        && !path.chars().any(char::is_control),
                    "invalid write path"
                );
                let id = format!(
                    "acp-write-{}",
                    hex::encode(Sha256::digest(serde_json::to_vec(&request.id)?))
                );
                let identity = InvocationIdentity::new(&auth.binding.thread_id, pioneer_turn, &id)?;
                let db = self.store.database_connection();
                let history = PostgresAppliedPatchStore::new(db.clone());
                if let Some(previous) = history.get(&identity).await? {
                    let digest: [u8; 32] = Sha256::digest(args.content.as_bytes()).into();
                    let relative = args
                        .path
                        .strip_prefix(&auth.snapshot.sandbox.cwd)
                        .ok()
                        .and_then(|p| p.to_str());
                    ensure!(
                        previous.record.outcome == AppliedPatchRecordOutcome::Applied
                            && matches!(previous.record.changes.as_slice(),[change] if (change.source_path==path || relative==Some(change.source_path.as_str())) && change.after.as_ref().is_some_and(|s|s.content_hash==digest)),
                        "conflicting ACP write"
                    );
                    return Ok(json!({}));
                }
                let page = auth
                    .page(path, json!({"start_line":1,"max_lines":1}))
                    .await
                    .ok();
                let header = match page.as_ref().and_then(|p| p["version"].as_str()) {
                    Some(version) => format!("*** Replace File: {path}\n*** If-Match: {version}"),
                    None => format!("*** Add File: {path}\n*** If-Destination: absent"),
                };
                let encoded = base64::engine::general_purpose::STANDARD.encode(args.content);
                let patch = format!("*** Begin Patch\n{header}\n=utf8:{encoded}\n*** End Patch");
                let (invocation, trace) = auth
                    .authorize(
                        &id,
                        "apply_patch",
                        ToolPayload::Function {
                            arguments: json!({"patch":patch}),
                        },
                        Default::default(),
                        &ToolEventBus::default(),
                    )
                    .await?;
                let observer = Arc::new(PostgresPatchObserver::new(
                    db,
                    identity.clone(),
                    reserve_patch_history_capacity().await?,
                ));
                let result = ApplyPatchHandler
                    .handle_with_source_and_observer(
                        invocation,
                        trace,
                        PatchRequestSource::NativeFunction,
                        &identity,
                        observer,
                    )
                    .await?;
                ensure!(result.success(), "ACP write failed");
                Ok(json!({}))
            }
            "terminal/create" => {
                self.create_terminal(owner, &auth, session, turn, serde_json::from_value(params)?)
                    .await
            }
            "terminal/output" | "terminal/kill" | "terminal/wait_for_exit" | "terminal/release" => {
                let id = params["terminalId"]
                    .as_str()
                    .context("missing terminal ID")?;
                let mut terminal = owner
                    .terminals
                    .lock()
                    .unwrap()
                    .get(id)
                    .cloned()
                    .context("unknown terminal")?;
                if request.method == "terminal/output" {
                    let s = terminal.snapshot.borrow().clone();
                    let mut result = json!({"output":s.text,"truncated":s.truncated});
                    if s.done && (s.exit.is_some() || s.signal.is_some()) {
                        result["exitStatus"] = json!({"exitCode":s.exit, "signal":s.signal});
                    }
                    return Ok(result);
                }
                if request.method != "terminal/wait_for_exit" {
                    terminal.cancel.cancel();
                }
                let final_state = terminal.snapshot.wait_for(|s| s.done).await?.clone();
                if request.method == "terminal/release" {
                    owner.terminals.lock().unwrap().remove(id);
                }
                if request.method == "terminal/wait_for_exit" {
                    ensure!(
                        final_state.exit.is_some() || final_state.signal.is_some(),
                        "terminal exit unavailable"
                    );
                    Ok(json!({"exitCode":final_state.exit, "signal":final_state.signal}))
                } else {
                    ensure!(!final_state.failed, "terminal cleanup failed");
                    Ok(json!({}))
                }
            }
            _ => bail!("unknown ACP callback"),
        }
    }

    async fn create_terminal(
        &self,
        owner: &CallbackTurn,
        auth: &Authority,
        session: &str,
        turn: &str,
        args: CreateTerminalRequest,
    ) -> Result<Value> {
        ensure!(
            !args.command.trim().is_empty() && args.cwd.as_ref().is_none_or(|p| p.is_absolute()),
            "invalid terminal request"
        );
        let argv: Vec<_> = std::iter::once(args.command).chain(args.args).collect();
        let cwd = args
            .cwd
            .map(|p| {
                p.into_os_string()
                    .into_string()
                    .map_err(|_| anyhow::anyhow!("invalid cwd"))
            })
            .transpose()?;
        let effective_cwd =
            pioneer_tools::resolve_process_cwd(auth.snapshot.sandbox.cwd.as_ref(), cwd.as_deref());
        let exec = ExecCommandArgs {
            command: Some(argv.clone()),
            workdir: cwd,
            tty: None,
            timeout_ms: None,
            max_output_tokens: None,
            yield_time_ms: None,
        };
        let id = format!("acp-terminal-{}", uuid::Uuid::new_v4().simple());
        let bus = ToolEventBus::default();
        let (invocation, trace) = auth
            .authorize(
                &id,
                "exec_command",
                ToolPayload::LocalShell(LocalShellPayload::ExecCommand(exec)),
                args.env.into_iter().map(|e| (e.name, e.value)).collect(),
                &bus,
            )
            .await?;
        let mut deltas = bus
            .take_durable_receiver()
            .context("missing terminal output lane")?;
        let (tx, rx) = watch::channel(Output::default());
        {
            let mut registry = owner.terminals.lock().unwrap();
            ensure!(
                !owner.cancel.is_cancelled() && registry.len() < 32,
                "terminal limit reached"
            );
            registry.insert(
                id.clone(),
                Terminal {
                    cancel: invocation.cancellation.clone(),
                    snapshot: rx,
                },
            );
        }
        let session = session.to_owned();
        let turn = turn.to_owned();
        let item = id.clone();
        let events = self.events.clone();
        let limit = args
            .output_byte_limit
            .unwrap_or(65536)
            .min(65536)
            .min((self.max_bytes / 8) as u64) as usize;
        let owner = pioneer_process::Owner::thread(&self.key.workspace_id, &self.key.thread_id);
        tokio::spawn(async move {
            let started = RuntimeEvent::ItemStarted(RuntimeItemStarted {
                native_thread_id: Some(session.clone()),
                native_turn_id: turn.clone(),
                native_item_id: item.clone(),
                item_kind: "commandExecution".into(),
                title: Some(argv.join(" ")),
                phase: Default::default(),
                metadata: Some(json!({"command":argv,"cwd":effective_cwd})),
                native_item_redacted: None,
                native: None,
            });
            if super::acp_session::send_events(&events, vec![started])
                .await
                .is_err()
            {
                tx.send_modify(|state| {
                    state.failed = true;
                    state.done = true;
                });
                return;
            }
            let shell = UnifiedExecHandler::default().with_owner(owner);
            let mut observed = None;
            let result = {
                let run = shell.handle_observed_command(invocation, trace, &mut observed);
                tokio::pin!(run);
                loop {
                    tokio::select! {
                        result = &mut run => break result,
                        Some(delta) = deltas.recv() => {
                            let mut delivery = Ok(());
                            if let ToolEventPayload::OutputDelta(output) = &delta.event.payload
                                && let ToolDeltaPayload::OutputChunk { text, truncated, stream } = &output.delta
                            {
                                tx.send_modify(|state| {
                                    state.append(text, limit);
                                    state.truncated |= *truncated;
                                });
                                let delta_kind = match stream {
                                    pioneer_protocol::ItemDeltaStream::Stderr => RuntimeItemDeltaKind::Stderr,
                                    _ => RuntimeItemDeltaKind::Stdout,
                                };
                                let event = RuntimeEvent::ItemDelta(RuntimeItemDelta {
                                    native_thread_id: Some(session.clone()),
                                    native_turn_id: turn.clone(),
                                    native_item_id: item.clone(),
                                    item_kind: "commandExecution".into(),
                                    delta_kind,
                                    delta: text.clone(),
                                    metadata: None,
                                    native: None,
                                });
                                delivery = super::acp_session::send_events(&events, vec![event])
                                    .await.map_err(|error| error.to_string());
                            }
                            delta.acknowledge(delivery);
                        }
                    }
                }
            };
            let cleanup = shell.stop_and_wait().await;
            let mut final_state = tx.borrow().clone();
            let mut metadata = json!({"command":argv,"cwd":effective_cwd,"status":"failed"});
            match result {
                Ok(result) => {
                    let raw = result.raw_json();
                    if final_state.text.is_empty() {
                        final_state
                            .append(raw["aggregated_output"].as_str().unwrap_or_default(), limit);
                    }
                    final_state.truncated |= raw["truncated"]["aggregated_output"] == true;
                    metadata["timedOut"] = raw["timed_out"].clone();
                    metadata["durationMs"] = raw["duration_ms"].clone();
                    metadata["success"] = json!(result.success());
                    metadata["status"] = json!(if result.success() {
                        "completed"
                    } else {
                        "failed"
                    });
                }
                Err(error) => {
                    let diagnostic: String = error.to_string().chars().take(2048).collect();
                    if cfg!(feature = "os") && observed.is_some() {
                        final_state.append(&diagnostic, limit);
                    }
                    metadata["error"] = json!(diagnostic);
                    metadata["success"] = json!(false);
                    final_state.failed = true;
                }
            }
            if let Some(status) = observed {
                final_state.exit = status.code().map(|code| i64::from(code as u32));
                #[cfg(unix)]
                {
                    use std::os::unix::process::ExitStatusExt;
                    final_state.signal = status.signal().map(|signal| signal.to_string());
                }
            }
            metadata["exitCode"] = json!(observed.and_then(|status| status.code()));
            metadata["signal"] = json!(final_state.signal);
            if let Some(signal) = &final_state.signal {
                if !cfg!(feature = "os") || metadata.get("error").is_none() {
                    metadata["error"] = json!(format!("Command terminated by signal {signal}"));
                }
                metadata["status"] = json!("failed");
                metadata["success"] = json!(false);
            }
            final_state.failed &= observed.is_none();
            if let Err(error) = cleanup {
                final_state.failed = true;
                let detail = format!("Terminal cleanup failed: {error}");
                let diagnostic = metadata["error"]
                    .as_str()
                    .map_or_else(|| detail.clone(), |prior| format!("{prior}. {detail}"));
                metadata["error"] = json!(diagnostic.chars().take(2048).collect::<String>());
                metadata["success"] = json!(false);
                metadata["status"] = json!("failed");
            }
            metadata["aggregatedOutput"] = json!(final_state.text);
            metadata["truncated"] = json!(final_state.truncated);
            let event = RuntimeEvent::ItemCompleted(RuntimeItemCompleted {
                native_thread_id: Some(session),
                native_turn_id: turn,
                native_item_id: item,
                item_kind: "commandExecution".into(),
                text: Some(final_state.text.clone()),
                summary: vec![],
                content: vec![],
                phase: Default::default(),
                metadata: Some(metadata),
                native_item_redacted: None,
                native: None,
            });
            let _ = super::acp_session::send_events(&events, vec![event]).await;
            final_state.done = true;
            tx.send_replace(final_state);
        });
        Ok(json!({"terminalId":id}))
    }
}

#[cfg(test)]
mod read_range_tests {
    use super::*;

    #[test]
    fn bounded_read_finishes_after_the_last_fragment_of_a_requested_line() {
        use pioneer_tools::apply_patch::file_mutation::{
            PaginatedReader, ReadRequest, TargetResolver,
        };
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("sample"), "abcdef\nnext\n").unwrap();
        let resolver = TargetResolver::new(root.path()).unwrap();
        let reader = PaginatedReader::default();
        let mut selection = json!({"start_line":1,"max_lines":1});
        let mut text = String::new();
        loop {
            let page = reader
                .read_path(
                    &resolver,
                    "sample",
                    ReadRequest {
                        max_lines: selection["max_lines"].as_u64().unwrap().try_into().unwrap(),
                        max_bytes: 4,
                        ..ReadRequest::default()
                    },
                    selection["cursor"].as_str(),
                )
                .unwrap();
            text.push_str(&page.content);
            let response = json!({"next_line":page.next_line.map(|n| n+1), "truncated":page.truncated,
                "partial_line":page.partial_line, "continuation":page.cursor});
            match next_read_selection(&response, &selection, Some(2)).unwrap() {
                Some(next) => selection = next,
                None => {
                    assert!(page.partial_line && page.truncated);
                    assert_eq!(page.next_line, Some(1));
                    break;
                }
            }
        }
        assert_eq!(text, "abcdef\n");
    }
}
