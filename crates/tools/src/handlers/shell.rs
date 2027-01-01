use crate::context::{
    ExecCommandArgs, LocalShellPayload, ToolInvocation, ToolOutput, ToolPayload, WriteStdinArgs,
};
use crate::error::ToolError;
use crate::registry::ToolHandler;
use crate::shell_format::{
    ExecModelPayload, ExecOutputStats, ExecPayloadInput, ExecStreamOutputStats,
    build_exec_model_payload_with_stats, render_exec_ui_text,
};
use crate::{
    NativeSandboxPrepareOutcome, NativeSandboxRequest, NonoSandboxBackend, ProcessSpawnPlan,
    WindowsRestrictedTokenBackend, build_process_spawn_plan, configure_nono_command,
    configure_windows_restricted_token_command, prepare_native_sandbox_backend,
};
use async_trait::async_trait;
use pioneer_protocol::{SandboxBackendKind, TurnExecutionSecuritySnapshot};
use process_wrap::tokio::ChildWrapper;
use std::collections::{BTreeMap, HashMap};
use std::future::pending;
use std::path::Path;
use std::process::{ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Instant;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
#[cfg(not(windows))]
use tokio::process::Child;
use tokio::process::{ChildStdin, Command};
#[cfg(windows)]
type Child = Box<dyn ChildWrapper>;
use tokio::sync::{Mutex, mpsc};
use tokio::time::{Duration, Instant as TokioInstant, sleep, sleep_until};

const DEFAULT_TIMEOUT_MS: u64 = 60_000;
const DEFAULT_YIELD_MS: u64 = 120;
const MAX_ACTIVE_SESSIONS: usize = 64;
const SESSION_MAX_BUFFER_BYTES: usize = 512 * 1024;
const ONE_SHOT_MAX_STREAM_BYTES: usize = 512 * 1024;
const ONE_SHOT_MAX_TOTAL_BYTES: usize = 1024 * 1024;
const ONE_SHOT_ABSOLUTE_MAX_BYTES: usize = 64 * 1024 * 1024;
const ONE_SHOT_CHUNK_CHANNEL_CAPACITY: usize = 64;
const SOURCE_DIAGNOSTIC_CHARS: usize = 512;
const SHELL_CHUNK_BYTES: usize = 4096;
// Private staging frame: stream tag, raw byte count, UTF-8 text byte count.
const SESSION_FRAME_BYTES: usize = 9;
const SESSION_TTL_MS: u64 = if cfg!(test) { 500 } else { 10 * 60 * 1000 };
const PROCESS_KILL_GRACE_MS: u64 = 300;
const ONE_SHOT_PIPE_DRAIN_GRACE_MS: u64 = 5_000;
const ONE_SHOT_STREAM_LIMIT_ENV: &str = "PIONEER_EXEC_ONE_SHOT_MAX_STREAM_BYTES";
const ONE_SHOT_TOTAL_LIMIT_ENV: &str = "PIONEER_EXEC_ONE_SHOT_MAX_TOTAL_BYTES";

#[derive(Debug, Clone, Copy)]
struct OneShotOutputLimits {
    stream_bytes: usize,
    total_bytes: usize,
}

impl Default for OneShotOutputLimits {
    fn default() -> Self {
        let configured = |name: &str, fallback: usize| {
            std::env::var(name)
                .ok()
                .and_then(|value| value.parse::<usize>().ok())
                .filter(|value| *value > 0)
                .map(|value| value.min(ONE_SHOT_ABSOLUTE_MAX_BYTES))
                .unwrap_or(fallback)
        };
        let total_bytes = configured(ONE_SHOT_TOTAL_LIMIT_ENV, ONE_SHOT_MAX_TOTAL_BYTES);
        Self {
            stream_bytes: configured(ONE_SHOT_STREAM_LIMIT_ENV, ONE_SHOT_MAX_STREAM_BYTES)
                .min(total_bytes),
            total_bytes,
        }
    }
}

pub struct UnifiedExecHandler {
    sessions: Arc<StdMutex<HashMap<u64, Arc<Mutex<ExecSession>>>>>,
    one_shots: StdMutex<HashMap<u64, Arc<Mutex<RetainedOneShot>>>>,
    next_session_id: AtomicU64,
    one_shot_limits: OneShotOutputLimits,
    cleanup_error: StdMutex<Option<String>>,
}

struct RetainedOneShot {
    observation: pioneer_observability::resources::ChildRegistration,
    child: Child,
    readers: Vec<tokio::task::JoinHandle<()>>,
    reader_error: Option<String>,
    process_id: Option<u32>,
    _runtime_temp_dir: Option<Arc<crate::process_policy::ProcessRuntimeTempDir>>,
}

impl RetainedOneShot {
    async fn confirm_group(&mut self) -> Result<(), ToolError> {
        confirm_shell_group(&mut self.child, &mut self.process_id).await
    }
}

async fn drain_shell_readers(
    readers: &mut Vec<tokio::task::JoinHandle<()>>,
    reader_error: &mut Option<String>,
) -> Result<(), ToolError> {
    while let Some(reader) = readers.last_mut() {
        reader.abort();
        let result = (&mut *reader).await;
        readers.pop();
        if let Err(error) = result {
            if !error.is_cancelled() {
                let message = format!("shell reader join failed: {error}");
                *reader_error = Some(message.clone());
            }
        }
    }
    match reader_error {
        Some(error) => Err(ToolError::internal(error.clone())),
        None => Ok(()),
    }
}

struct ExecSession {
    process_correlation: pioneer_observability::scenario::Correlation,
    observation: pioneer_observability::resources::ChildRegistration,
    child: Child,
    readers: Vec<tokio::task::JoinHandle<()>>,
    reader_error: Option<String>,
    process_id: Option<u32>,
    stdin: Option<ChildStdin>,
    stdout: Arc<Mutex<SessionBuffer>>,
    stderr: Arc<Mutex<SessionBuffer>>,
    spool: Arc<Mutex<SessionSpool>>,
    stdout_cursor: usize,
    stderr_cursor: usize,
    command: Vec<String>,
    started_at: Instant,
    last_touched: Instant,
    reader_shutdown: tokio_util::sync::CancellationToken,
    poll: Arc<Mutex<()>>,
    _runtime_temp_dir: Option<Arc<crate::process_policy::ProcessRuntimeTempDir>>,
}

impl ExecSession {
    async fn confirm_group(&mut self) -> Result<(), ToolError> {
        confirm_shell_group(&mut self.child, &mut self.process_id).await
    }
}

fn spawn_shell_command(command: Command) -> std::io::Result<Child> {
    #[cfg(windows)]
    {
        use process_wrap::tokio::{CommandWrap, CreationFlags, JobObject, KillOnDrop};
        let mut wrapped = CommandWrap::from(command);
        let mut flags = CreationFlags(Default::default());
        flags.0.0 = 0x0000_0200; // existing CREATE_NEW_PROCESS_GROUP policy
        wrapped.wrap(KillOnDrop).wrap(flags).wrap(JobObject);
        // JobObject spawns suspended, assigns to the captured job, then resumes.
        wrapped.spawn()
    }
    #[cfg(not(windows))]
    {
        let mut command = command;
        #[cfg(feature = "os")]
        {
            pioneer_os_policy::spawn(|| command.spawn())
        }
        #[cfg(not(feature = "os"))]
        {
            command.spawn()
        }
    }
}

fn shell_parent_try_wait(child: &mut Child) -> std::io::Result<Option<ExitStatus>> {
    #[cfg(windows)]
    {
        // SAFETY: borrow only the native parent temporarily; never extract or
        // drop its wrapper. The owner still uses the public wrapper wait
        // when stopping the Windows job.
        unsafe { child.try_inner_child_mut() }
            .ok_or_else(|| std::io::Error::other("shell parent unavailable"))?
            .try_wait()
    }
    #[cfg(not(windows))]
    {
        child.try_wait()
    }
}

async fn shell_parent_wait(child: &mut Child) -> std::io::Result<ExitStatus> {
    #[cfg(windows)]
    {
        // SAFETY: the borrow ends with parent wait; the captured job wrapper
        // remains in the owner for the public wrapper stop/wait.
        unsafe { child.try_inner_child_mut() }
            .ok_or_else(|| std::io::Error::other("shell parent unavailable"))?
            .wait()
            .await
    }
    #[cfg(not(windows))]
    {
        child.wait().await
    }
}

impl Drop for ExecSession {
    fn drop(&mut self) {
        self.reader_shutdown.cancel();
    }
}

impl Default for UnifiedExecHandler {
    fn default() -> Self {
        Self {
            sessions: Arc::new(StdMutex::new(HashMap::new())),
            one_shots: StdMutex::new(HashMap::new()),
            next_session_id: AtomicU64::new(0),
            one_shot_limits: OneShotOutputLimits::default(),
            cleanup_error: StdMutex::new(None),
        }
    }
}

impl Drop for UnifiedExecHandler {
    fn drop(&mut self) {
        if let Ok(children) = self.one_shots.try_lock() {
            for child in children.values() {
                if let Ok(mut child) = child.try_lock() {
                    terminate_child_process_now(&mut child.child);
                }
            }
        }
        if let Ok(sessions) = self.sessions.try_lock() {
            for session in sessions.values() {
                if let Ok(mut guard) = session.try_lock() {
                    terminate_child_process_now(&mut guard.child);
                }
            }
        }
    }
}

#[derive(Default)]
struct SessionBuffer {
    bytes: Vec<u8>,
    base_offset: usize,
    closed: bool,
    read_error: Option<String>,
}

/// Ordered, anonymous session staging. Only the existing durable output log is
/// published; this bounded file is released with its session/readers.
struct SessionSpool {
    file: Option<tokio::fs::File>,
    end: usize,
    delivered: usize,
    seen: [usize; 2],
    acknowledged: [usize; 2],
    used: [usize; 2],
    limits: OneShotOutputLimits,
    writable: bool,
    lossy: bool,
    error: Option<String>,
}

impl SessionSpool {
    fn new(limits: OneShotOutputLimits) -> Self {
        let (file, error) = match tempfile::tempfile() {
            Ok(file) => (Some(tokio::fs::File::from_std(file)), None),
            Err(error) => (None, Some(format!("output spool unavailable: {error}"))),
        };
        Self {
            file,
            end: 0,
            delivered: 0,
            seen: [0; 2],
            acknowledged: [0; 2],
            used: [0; 2],
            limits,
            writable: error.is_none(),
            lossy: false,
            error,
        }
    }

    async fn append(
        &mut self,
        stream: usize,
        seen: usize,
        raw_bytes: usize,
        text: &str,
        lossy: bool,
    ) {
        self.seen[stream] = self.seen[stream].saturating_add(seen);
        self.lossy |= lossy;
        if text.is_empty() || !self.writable {
            return;
        }
        let available = self
            .limits
            .stream_bytes
            .saturating_sub(self.used[stream])
            .min(self.limits.total_bytes.saturating_sub(self.end));
        let mut length = text
            .len()
            .min(available.saturating_sub(SESSION_FRAME_BYTES));
        while !text.is_char_boundary(length) {
            length -= 1;
        }
        if length < text.len() {
            self.error
                .get_or_insert("output storage quota reached; source incomplete".into());
        }
        if length == 0 {
            return;
        }
        // Lossy decoding cannot claim a precise raw-byte prefix after clipping.
        let raw = if length == text.len() {
            raw_bytes
        } else if !lossy {
            length
        } else {
            0
        };
        let mut header = [0u8; SESSION_FRAME_BYTES];
        header[0] = stream as u8;
        header[1..5].copy_from_slice(&(raw as u32).to_be_bytes());
        header[5..9].copy_from_slice(&(length as u32).to_be_bytes());
        let offset = self.end as u64;
        let result = if let Some(file) = &mut self.file {
            async {
                file.seek(std::io::SeekFrom::Start(offset)).await?;
                file.write_all(&header).await?;
                file.write_all(&text.as_bytes()[..length]).await
            }
            .await
        } else {
            return;
        };
        match result {
            Ok(()) => {
                self.end += SESSION_FRAME_BYTES + length;
                self.used[stream] += SESSION_FRAME_BYTES + length;
            }
            Err(error) => {
                self.error = Some(format!(
                    "output spool write failed; source incomplete: {error}"
                ));
                self.writable = false;
            }
        }
    }

    async fn next_frame(
        &mut self,
        through: usize,
    ) -> std::io::Result<(usize, usize, String, usize)> {
        let file = self
            .file
            .as_mut()
            .ok_or_else(|| std::io::Error::other("output spool unavailable"))?;
        file.seek(std::io::SeekFrom::Start(self.delivered as u64))
            .await?;
        let mut header = [0u8; SESSION_FRAME_BYTES];
        file.read_exact(&mut header).await?;
        let stream = header[0] as usize;
        let raw = u32::from_be_bytes(header[1..5].try_into().unwrap()) as usize;
        let length = u32::from_be_bytes(header[5..9].try_into().unwrap()) as usize;
        let end = self
            .delivered
            .saturating_add(SESSION_FRAME_BYTES)
            .saturating_add(length);
        if stream > 1
            || length == 0
            || length > 3 * (SHELL_CHUNK_BYTES + 3)
            || raw > SHELL_CHUNK_BYTES + 3
            || end > through
        {
            return Err(std::io::Error::other("invalid bounded output spool frame"));
        }
        let mut bytes = vec![0; length];
        file.read_exact(&mut bytes).await?;
        let text = String::from_utf8(bytes)
            .map_err(|_| std::io::Error::other("invalid UTF-8 output spool frame"))?;
        Ok((stream, raw, text, end))
    }
}

impl SessionBuffer {
    fn append(&mut self, chunk: &[u8]) {
        self.bytes.extend_from_slice(chunk);
        let overflow = self.bytes.len().saturating_sub(SESSION_MAX_BUFFER_BYTES);
        if overflow > 0 {
            self.bytes.drain(0..overflow);
            self.base_offset = self.base_offset.saturating_add(overflow);
        }
    }

    fn read_from(&self, cursor: usize) -> (Vec<u8>, usize, bool) {
        let current_end = self.base_offset.saturating_add(self.bytes.len());
        let start_offset = cursor.max(self.base_offset);
        let start_index = start_offset.saturating_sub(self.base_offset);
        let lost_output = cursor < self.base_offset;
        let bytes = &self.bytes[start_index..];
        let length = if self.closed {
            bytes.len()
        } else {
            complete_utf8_prefix(bytes)
        };
        (
            bytes[..length].to_vec(),
            start_offset.saturating_add(length).min(current_end),
            lost_output,
        )
    }
}

/// Keep only a UTF-8 tail in RAM. Full admitted bytes use the durable log.
fn append_preview_tail(target: &mut String, text: &str, limit: usize) -> bool {
    target.push_str(text);
    if target.len() <= limit {
        return false;
    }
    let mut start = target.len() - limit;
    while !target.is_char_boundary(start) {
        start += 1;
    }
    target.drain(..start);
    true
}

fn retained_exec_payload(
    mut input: ExecPayloadInput,
    stats: Option<ExecOutputStats>,
) -> ExecModelPayload {
    let limit = input
        .max_output_tokens
        .map_or(pioneer_compaction::PAGE_BYTES / 4, |tokens| {
            tokens
                .saturating_mul(2)
                .min(pioneer_compaction::PAGE_BYTES / 4)
        });
    input.force_truncated_stdout |= append_preview_tail(&mut input.stdout, "", limit);
    input.force_truncated_stderr |= append_preview_tail(&mut input.stderr, "", limit);
    // Aggregate is built from these exact previews. The common projector can
    // remove that identical aggregate, including after caller preview limits.
    input.max_output_tokens = None;
    build_exec_model_payload_with_stats(input, stats)
}

struct ExecToolOutput {
    success: bool,
    ui_text: String,
    payload: ExecModelPayload,
}

impl ToolOutput for ExecToolOutput {
    fn retained_output_log(&self) -> bool {
        self.payload.output_stats.as_ref().is_some_and(|stats| {
            matches!(
                stats.truncation_method.as_str(),
                "retained_output_log" | "retained_output_log_delta"
            )
        })
    }

    fn success(&self) -> bool {
        self.success
    }

    fn raw_text(&self) -> String {
        self.ui_text.clone()
    }

    fn raw_json(&self) -> serde_json::Value {
        serde_json::to_value(&self.payload).unwrap_or_else(|_| serde_json::json!({}))
    }

    fn to_model_input_item(
        &self,
        call_id: &str,
        tool_name: &str,
    ) -> pioneer_provider::ModelInputItem {
        pioneer_provider::ModelInputItem::tool_result(
            call_id.to_owned(),
            tool_name.to_owned(),
            self.ui_text.clone(),
            Some(self.raw_json()),
        )
    }
}

#[async_trait]
impl ToolHandler for UnifiedExecHandler {
    async fn handle(
        &self,
        invocation: ToolInvocation,
        trace: crate::events::ToolEventTrace,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        let parsed_payload =
            parse_local_shell_payload(invocation.payload.clone(), invocation.tool_name.as_str())?;
        match parsed_payload {
            LocalShellPayload::ExecCommand(args) => {
                self.handle_exec_command(args, invocation, trace, &mut None)
                    .await
            }
            LocalShellPayload::WriteStdin(args) => {
                crate::observation::measure(
                    pioneer_observability::tool_call::Phase::ShellContinuation,
                    self.handle_write_stdin(args, invocation.cancellation, trace),
                )
                .await
            }
        }
    }
}

impl UnifiedExecHandler {
    /// Called after native dispatch tasks have ended. No registry lock spans a
    /// process wait. A cancelled waiter leaves each Child and JoinHandle here.
    pub async fn stop_and_wait(&self) -> Result<(), ToolError> {
        let children = self
            .one_shots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|(id, child)| (*id, child.clone()))
            .collect::<Vec<_>>();
        for (id, child) in children {
            let mut retained = child.lock().await;
            let process_result = async {
                let status = terminate_child_process(&mut retained.child).await?;
                retained.confirm_group().await?;
                Ok(status)
            }
            .await;
            observe_shell_status(
                &mut retained.observation,
                process_result.as_ref().ok().copied(),
            );
            if let Err(error) = &process_result {
                self.remember_cleanup_error(error);
            }
            let RetainedOneShot {
                readers,
                reader_error,
                ..
            } = &mut *retained;
            if let Err(error) = drain_shell_readers(readers, reader_error).await {
                self.remember_cleanup_error(&error);
            }
            if process_result.is_ok() {
                self.one_shots
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .remove(&id);
            }
        }
        let sessions = self
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .keys()
            .copied()
            .collect::<Vec<_>>();
        for id in sessions {
            if let Err(error) = self.close_session(id).await {
                self.remember_cleanup_error(&error);
            }
        }
        match self
            .cleanup_error
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
        {
            Some(error) => Err(ToolError::internal(error)),
            None => Ok(()),
        }
    }

    fn remember_cleanup_error(&self, error: &ToolError) {
        let mut failure = self
            .cleanup_error
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if failure.is_none() {
            *failure = Some(error.to_string());
        }
    }

    /// Used only after native dispatch tasks joined, so no new child can appear.
    /// An error outcome and ownership of an unconfirmed process are distinct.
    pub fn cleanup_is_quiescent(&self) -> bool {
        self.one_shots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty()
            && self
                .sessions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .is_empty()
    }

    async fn close_session(&self, id: u64) -> Result<(), ToolError> {
        self.close_session_inner(id, true).await
    }

    // A terminal command result and strict group cleanup are separate outcomes.
    // Normal completion may report its result on platforms without group
    // observation, while retaining the same owner and failed cleanup obligation.
    async fn close_session_inner(
        &self,
        id: u64,
        require_group_completion: bool,
    ) -> Result<(), ToolError> {
        let session = self
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&id)
            .cloned();
        if let Some(session) = session {
            let mut session = session.lock().await;
            let process_result = terminate_child_process(&mut session.child).await;
            let group_result = if process_result.is_ok() {
                session.confirm_group().await
            } else {
                Ok(())
            };
            if let Err(error) = &group_result {
                self.remember_cleanup_error(error);
            }
            observe_shell_status(
                &mut session.observation,
                process_result.as_ref().ok().copied(),
            );
            if let Err(error) = &process_result {
                self.remember_cleanup_error(error);
            }
            let ExecSession {
                readers,
                reader_error,
                ..
            } = &mut *session;
            let result = drain_shell_readers(readers, reader_error).await;
            if let Err(error) = &result {
                self.remember_cleanup_error(error);
            }
            // Release only after child wait and all reader joins, even on reader panic.
            if process_result.is_ok() && group_result.is_ok() {
                self.sessions
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .remove(&id);
            }
            if require_group_completion || cfg!(unix) {
                return process_result.and(group_result).and(result);
            }
            // Unsupported observation is not a failed command or a successful
            // drain. The map entry, captured identity and cleanup error remain.
            return process_result.and(result);
        }
        Ok(())
    }

    /// Return the observed process exit even if cancellation or output cleanup
    /// makes the tool call itself fail. ACP wait/output report these separately.
    pub async fn handle_observed_command(
        &self,
        invocation: ToolInvocation,
        trace: crate::events::ToolEventTrace,
        observed: &mut Option<ExitStatus>,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        let LocalShellPayload::ExecCommand(args) =
            parse_local_shell_payload(invocation.payload.clone(), &invocation.tool_name)?
        else {
            return Err(ToolError::Rejected(
                "expected a one-shot exec command".into(),
            ));
        };
        if args.tty.unwrap_or(false) {
            return Err(ToolError::Rejected(
                "expected a one-shot exec command".into(),
            ));
        }
        self.handle_exec_command(args, invocation, trace, observed)
            .await
    }

    async fn handle_exec_command(
        &self,
        args: ExecCommandArgs,
        invocation: ToolInvocation,
        trace: crate::events::ToolEventTrace,
        observed: &mut Option<ExitStatus>,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        self.cleanup_stale_sessions().await;
        let cancellation = invocation.cancellation.clone();
        let use_tty = args.tty.unwrap_or(false);
        if !use_tty {
            let result = crate::observation::measure(
                pioneer_observability::tool_call::Phase::ShellProcessWait,
                run_one_shot(
                    args,
                    invocation.workdir.as_path(),
                    &invocation.environment,
                    invocation.execution_security_snapshot.as_ref(),
                    &trace,
                    cancellation,
                    self.one_shot_limits,
                    self,
                    observed,
                ),
            )
            .await?;
            return Ok(Box::new(result.into_tool_output()));
        }

        if self
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
            >= MAX_ACTIVE_SESSIONS
        {
            return Err(ToolError::execution_failed(format!(
                "too many active exec sessions (limit={MAX_ACTIVE_SESSIONS}); close existing sessions or wait for cleanup"
            )));
        }

        let process_plan = build_process_spawn_plan(
            invocation.execution_security_snapshot.as_ref(),
            invocation.workdir.as_path(),
            &args,
            &invocation.environment,
            DEFAULT_TIMEOUT_MS,
        )?;
        let (command_preview, mut command) = build_command(&args, process_plan.cwd.as_path())?;
        apply_process_spawn_plan_environment(&mut command, &process_plan);
        apply_shell_sandbox_backend(
            &mut command,
            invocation.execution_security_snapshot.as_ref(),
            &process_plan,
        )?;
        let session_started_at = Instant::now();

        command.stdin(Stdio::piped());
        command.stdout(Stdio::piped());
        command.stderr(Stdio::piped());

        let mut child = spawn_shell_command(command).map_err(|error| {
            ToolError::execution_failed(format!("failed to spawn command: {error}"))
        })?;

        let observation = pioneer_observability::resources::ChildRegistration::register(
            child.id(),
            pioneer_observability::resources::ChildRole::Shell,
            None,
        );
        let stdout = child.stdout().take();
        let stderr = child.stderr().take();
        let stdin = child.stdin().take();
        let session_id = self
            .next_session_id
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);
        let stdout_buffer = Arc::new(Mutex::new(SessionBuffer::default()));
        let stderr_buffer = Arc::new(Mutex::new(SessionBuffer::default()));
        let mut readers = Vec::new();
        let reader_shutdown = tokio_util::sync::CancellationToken::new();
        let spool = Arc::new(Mutex::new(SessionSpool::new(self.one_shot_limits)));
        if let Some(stdout) = stdout {
            readers.push(spawn_retained_reader(
                stdout,
                stdout_buffer.clone(),
                spool.clone(),
                0,
                reader_shutdown.child_token(),
            ));
        }
        if let Some(stderr) = stderr {
            readers.push(spawn_retained_reader(
                stderr,
                stderr_buffer.clone(),
                spool.clone(),
                1,
                reader_shutdown.child_token(),
            ));
        }

        let poll = Arc::new(Mutex::new(()));
        let _poll = poll.lock().await;
        let session = Arc::new(Mutex::new(ExecSession {
            process_id: child.id(),
            process_correlation: pioneer_observability::scenario::Correlation::capture(),
            observation,
            child,
            readers,
            reader_error: None,
            stdin,
            stdout: stdout_buffer,
            stderr: stderr_buffer,
            spool,
            stdout_cursor: 0,
            stderr_cursor: 0,
            command: command_preview.clone(),
            started_at: session_started_at,
            last_touched: Instant::now(),
            reader_shutdown,
            poll: poll.clone(),
            _runtime_temp_dir: process_plan.runtime_temp_dir.clone(),
        }));

        self.sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(session_id, session.clone());

        let session_cancelled = tokio::select! {
            _ = cancellation.cancelled() => true,
            _ = sleep(Duration::from_millis(args.yield_time_ms.unwrap_or(DEFAULT_YIELD_MS))) => false,
        };

        if session_cancelled {
            {
                let mut guard = session.lock().await;
                let terminated = terminate_child_process(&mut guard.child).await;
                observe_shell_status(&mut guard.observation, terminated.as_ref().ok().copied());
                if let Err(error) = terminated {
                    tracing::error!(
                        session_id,
                        error = %format!("{error:#}"),
                        "failed to terminate cancelled shell session"
                    );
                }
            }
            drain_session_pipes(&session).await;
            let _ = save_session_output(&session, &trace).await;
            self.close_session(session_id).await?;
            return Err(ToolError::cancelled(
                "command cancelled; only acknowledged output can be recovered",
            ));
        }

        let state = {
            let mut guard = session.lock().await;
            let status = shell_parent_try_wait(&mut guard.child).map_err(|error| {
                ToolError::execution_failed(format!("failed to poll process state: {error}"))
            })?;
            if let Some(status) = status {
                guard.observation.exited(status.success());
            }
            ProcessState::from_status(status)
        };
        if state.finished {
            drain_session_pipes(&session).await;
        }
        let initial = read_session_chunk(session.clone()).await?;
        let output_commit = tokio::select! {
            result = async {
                let stats = save_session_output(&session, &trace).await?;
                match initial.read_error.as_ref() {
                    Some(error) => Err(ToolError::execution_failed(error.clone())),
                    None => Ok(stats),
                }
            } => result,
            _ = cancellation.cancelled() => Err(ToolError::cancelled("shell cancelled while saving output")),
        };
        let output_stats = match output_commit {
            Ok(stats) => stats,
            Err(error) => {
                let mut guard = session.lock().await;
                let terminated = terminate_child_process(&mut guard.child).await;
                observe_shell_status(&mut guard.observation, terminated.as_ref().ok().copied());
                drop(guard);
                self.close_session(session_id).await?;
                return Err(error);
            }
        };

        if state.finished {
            self.close_session_inner(session_id, false).await?;
        }

        let payload = retained_exec_payload(
            ExecPayloadInput {
                exit_code: state.exit_code,
                timed_out: false,
                duration_ms: session_started_at.elapsed().as_millis() as u64,
                stdout: initial.stdout,
                stderr: initial.stderr,
                session_id: Some(session_id),
                command: command_preview,
                max_output_tokens: args.max_output_tokens,
                force_truncated_stdout: initial.stdout_lost_output,
                force_truncated_stderr: initial.stderr_lost_output,
            },
            Some(output_stats),
        );

        Ok(Box::new(ExecToolOutput {
            success: state.success,
            ui_text: render_exec_ui_text(&payload),
            payload,
        }))
    }

    async fn handle_write_stdin(
        &self,
        args: WriteStdinArgs,
        cancellation: tokio_util::sync::CancellationToken,
        trace: crate::events::ToolEventTrace,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        self.cleanup_stale_sessions().await;
        let session = self
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&args.session_id)
            .cloned()
            .ok_or_else(|| {
                ToolError::NotFound(format!("session {} was not found", args.session_id))
            })?;

        let poll = session.lock().await.poll.clone();
        let _poll = tokio::select! {
            guard = poll.lock() => guard,
            _ = cancellation.cancelled() => return Err(ToolError::cancelled("write_stdin cancelled while waiting for session")),
        };
        if let Some(chars) = args.chars.as_deref() {
            let mut guard = session.lock().await;
            guard.last_touched = Instant::now();
            match guard.stdin.as_mut() {
                Some(stdin) => {
                    stdin.write_all(chars.as_bytes()).await.map_err(|error| {
                        ToolError::execution_failed(format!("failed to write stdin: {error}"))
                    })?;
                    stdin.flush().await.map_err(|error| {
                        ToolError::execution_failed(format!("failed to flush stdin: {error}"))
                    })?;
                }
                None => {
                    return Err(ToolError::execution_failed(
                        "stdin is closed for this session".to_owned(),
                    ));
                }
            }
        }

        tokio::select! {
            _ = cancellation.cancelled() => {
                let _ = save_session_output(&session, &trace).await;
                return Err(ToolError::cancelled("write_stdin cancelled; session remains active; only acknowledged output can be recovered"));
            }
            _ = sleep(Duration::from_millis(args.yield_time_ms.unwrap_or(DEFAULT_YIELD_MS))) => {}
        }

        let (state, command_preview, started_at, process_correlation) = {
            let mut guard = session.lock().await;
            guard.last_touched = Instant::now();
            let status = shell_parent_try_wait(&mut guard.child).map_err(|error| {
                ToolError::execution_failed(format!("failed to poll process state: {error}"))
            })?;
            if let Some(status) = status {
                guard.observation.exited(status.success());
            }
            (
                ProcessState::from_status(status),
                guard.command.clone(),
                guard.started_at,
                guard.process_correlation.clone(),
            )
        };
        if state.finished {
            drain_session_pipes(&session).await;
        }
        let chunk = read_session_chunk(session.clone()).await?;
        let output_commit = tokio::select! {
            result = async {
                let stats = save_session_output(&session, &trace).await?;
                match chunk.read_error.as_ref() {
                    Some(error) => Err(ToolError::execution_failed(error.clone())),
                    None => Ok(stats),
                }
            } => result,
            _ = cancellation.cancelled() => Err(ToolError::cancelled("shell cancelled while saving output")),
        };
        let output_stats = match output_commit {
            Ok(stats) => stats,
            Err(error) => {
                let mut guard = session.lock().await;
                let terminated = terminate_child_process(&mut guard.child).await;
                observe_shell_status(&mut guard.observation, terminated.as_ref().ok().copied());
                drop(guard);
                self.close_session(args.session_id).await?;
                return Err(error);
            }
        };

        let mut process_observation = pioneer_observability::tool_call::Measurement::start_linked(
            pioneer_observability::tool_call::Phase::ShellProcessState,
            &pioneer_observability::scenario::Correlation::capture(),
            &[process_correlation],
        );
        process_observation.finish(if !state.finished {
            pioneer_observability::tool_call::Fact::ProcessRunning
        } else if state.success {
            pioneer_observability::tool_call::Fact::ProcessExitedSuccess
        } else {
            pioneer_observability::tool_call::Fact::ProcessExitedFailure
        });
        if state.finished {
            self.close_session_inner(args.session_id, false).await?;
        }

        let payload = retained_exec_payload(
            ExecPayloadInput {
                exit_code: state.exit_code,
                timed_out: false,
                duration_ms: started_at.elapsed().as_millis() as u64,
                stdout: chunk.stdout,
                stderr: chunk.stderr,
                session_id: Some(args.session_id),
                command: command_preview,
                max_output_tokens: args.max_output_tokens,
                force_truncated_stdout: chunk.stdout_lost_output,
                force_truncated_stderr: chunk.stderr_lost_output,
            },
            Some(output_stats),
        );

        Ok(Box::new(ExecToolOutput {
            success: state.success,
            ui_text: render_exec_ui_text(&payload),
            payload,
        }))
    }

    async fn cleanup_stale_sessions(&self) {
        let children = self
            .one_shots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|(id, child)| (*id, child.clone()))
            .collect::<Vec<_>>();
        for (id, child) in children {
            if let Ok(mut retained) = child.try_lock() {
                let status = shell_parent_try_wait(&mut retained.child).ok().flatten();
                observe_shell_status(&mut retained.observation, status);
                if status.is_some() {
                    let cleanup = async {
                        terminate_child_process(&mut retained.child).await?;
                        retained.confirm_group().await
                    }
                    .await;
                    if let Err(error) = cleanup {
                        self.remember_cleanup_error(&error);
                        continue;
                    }
                    let RetainedOneShot {
                        readers,
                        reader_error,
                        ..
                    } = &mut *retained;
                    if let Err(error) = drain_shell_readers(readers, reader_error).await {
                        self.remember_cleanup_error(&error);
                    }
                    if readers.is_empty() {
                        self.one_shots
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .remove(&id);
                    }
                }
            }
        }
        let snapshot = {
            let sessions = self
                .sessions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            sessions
                .iter()
                .map(|(id, session)| (*id, session.clone()))
                .collect::<Vec<_>>()
        };

        let mut to_remove = Vec::new();
        for (session_id, session) in snapshot {
            let mut guard = session.lock().await;
            let expired = guard.last_touched.elapsed() >= Duration::from_millis(SESSION_TTL_MS);
            let status = shell_parent_try_wait(&mut guard.child).ok().flatten();
            let finished = status.is_some();
            observe_shell_status(&mut guard.observation, status);

            // Finished sessions may still own unpolled spool data. Their final
            // poll drains and releases it; the existing TTL bounds abandoned ones.
            if expired {
                if !finished {
                    let terminated = terminate_child_process(&mut guard.child).await;
                    observe_shell_status(&mut guard.observation, terminated.as_ref().ok().copied());
                    if let Err(error) = terminated {
                        tracing::error!(
                            session_id,
                            error = %format!("{error:#}"),
                            "failed to terminate stale shell session"
                        );
                    }
                }
                drop(guard);
                if self.close_session(session_id).await.is_ok() {
                    to_remove.push(session_id);
                }
            }
        }

        if !to_remove.is_empty() {
            let mut sessions = self
                .sessions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for session_id in to_remove {
                sessions.remove(&session_id);
            }
        }
    }
}

fn parse_local_shell_payload(
    payload: ToolPayload,
    tool_name: &str,
) -> Result<LocalShellPayload, ToolError> {
    match payload {
        ToolPayload::LocalShell(payload) => Ok(payload),
        ToolPayload::Function { arguments } => {
            if tool_name == "write_stdin" {
                let args =
                    serde_json::from_value::<WriteStdinArgs>(arguments).map_err(|error| {
                        ToolError::invalid_arguments(format!(
                            "failed to parse write_stdin arguments: {error}"
                        ))
                    })?;
                Ok(LocalShellPayload::WriteStdin(args))
            } else {
                let args =
                    serde_json::from_value::<ExecCommandArgs>(arguments).map_err(|error| {
                        ToolError::invalid_arguments(format!(
                            "failed to parse exec arguments: {error}"
                        ))
                    })?;
                Ok(LocalShellPayload::ExecCommand(args))
            }
        }
        other => Err(ToolError::invalid_arguments(format!(
            "unsupported payload for unified exec handler: {:?}",
            other.log_payload()
        ))),
    }
}

struct OneShotCommandResult {
    success: bool,
    ui_text: String,
    payload: ExecModelPayload,
}

impl OneShotCommandResult {
    fn into_tool_output(self) -> ExecToolOutput {
        ExecToolOutput {
            success: self.success,
            ui_text: self.ui_text,
            payload: self.payload,
        }
    }
}

impl From<OneShotCommandResult> for ExecToolOutput {
    fn from(value: OneShotCommandResult) -> Self {
        value.into_tool_output()
    }
}

struct SessionChunk {
    stdout: String,
    stderr: String,
    stdout_lost_output: bool,
    stderr_lost_output: bool,
    read_error: Option<String>,
}

#[derive(Debug)]
struct ProcessState {
    finished: bool,
    success: bool,
    exit_code: Option<i32>,
}

impl ProcessState {
    fn from_status(status: Option<ExitStatus>) -> Self {
        let Some(status) = status else {
            return Self {
                finished: false,
                success: true,
                exit_code: None,
            };
        };

        Self {
            finished: true,
            success: status.success(),
            exit_code: status.code(),
        }
    }
}

// Used at the first wait/poll/termination result, before drain or operation errors.
fn observe_shell_status(
    observation: &mut pioneer_observability::resources::ChildRegistration,
    status: Option<ExitStatus>,
) {
    if let Some(status) = status {
        observation.exited(status.success());
    }
}

async fn run_one_shot(
    args: ExecCommandArgs,
    base_dir: &Path,
    environment: &BTreeMap<String, String>,
    execution_security_snapshot: Option<&pioneer_protocol::TurnExecutionSecuritySnapshot>,
    trace: &crate::events::ToolEventTrace,
    cancellation: tokio_util::sync::CancellationToken,
    configured_limits: OneShotOutputLimits,
    owner: &UnifiedExecHandler,
    observed: &mut Option<ExitStatus>,
) -> Result<OneShotCommandResult, ToolError> {
    let started_at = Instant::now();
    let process_plan = build_process_spawn_plan(
        execution_security_snapshot,
        base_dir,
        &args,
        environment,
        DEFAULT_TIMEOUT_MS,
    )?;
    let (command_preview, mut command) = build_command(&args, process_plan.cwd.as_path())?;
    apply_process_spawn_plan_environment(&mut command, &process_plan);
    apply_shell_sandbox_backend(&mut command, execution_security_snapshot, &process_plan)?;

    let timeout_ms = process_plan.timeout_ms;
    command.stdout(Stdio::piped());
    command.stderr(Stdio::piped());
    let child = spawn_shell_command(command).map_err(|error| {
        ToolError::execution_failed(format!("failed to spawn command: {error}"))
    })?;
    let observation = pioneer_observability::resources::ChildRegistration::register(
        child.id(),
        pioneer_observability::resources::ChildRole::Shell,
        None,
    );
    let process_id = child.id();
    let child_id = owner.next_session_id.fetch_add(1, Ordering::Relaxed);
    let retained = Arc::new(Mutex::new(RetainedOneShot {
        observation,
        child,
        readers: Vec::new(),
        reader_error: None,
        process_id,
        _runtime_temp_dir: process_plan.runtime_temp_dir.clone(),
    }));
    owner
        .one_shots
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(child_id, retained.clone());

    let mut retained = retained.lock().await;
    let RetainedOneShot {
        observation,
        child,
        readers,
        reader_error,
        process_id: group_id,
        ..
    } = &mut *retained;

    let stdout_reader = child.stdout().take().ok_or_else(|| {
        ToolError::internal("stdout pipe was unexpectedly unavailable".to_owned())
    })?;
    let stderr_reader = child.stderr().take().ok_or_else(|| {
        ToolError::internal("stderr pipe was unexpectedly unavailable".to_owned())
    })?;

    let (stream_limit, total_limit) = (
        configured_limits.stream_bytes,
        configured_limits.total_bytes,
    );
    let output_budget = Arc::new(OneShotOutputBudget::new(stream_limit, total_limit));
    let reader_shutdown = tokio_util::sync::CancellationToken::new();
    let (chunk_tx, mut chunk_rx) =
        mpsc::channel::<ShellChunkEvent>(ONE_SHOT_CHUNK_CHANNEL_CAPACITY);
    let stdout_shutdown = reader_shutdown.child_token();
    let stderr_shutdown = reader_shutdown.child_token();
    let stdout_budget = output_budget.clone();
    let stdout_chunk_tx = chunk_tx.clone();
    let (stdout_tx, stdout_result) = tokio::sync::oneshot::channel();
    let stdout_task = tokio::spawn(async move {
        let result = read_stream_with_chunks(
            stdout_reader,
            "stdout",
            stdout_chunk_tx,
            stdout_budget,
            stdout_shutdown,
        )
        .await;
        let _ = stdout_tx.send(result);
    });
    let (stderr_tx, stderr_result) = tokio::sync::oneshot::channel();
    let stderr_task = tokio::spawn(async move {
        let result = read_stream_with_chunks(
            stderr_reader,
            "stderr",
            chunk_tx,
            output_budget,
            stderr_shutdown,
        )
        .await;
        let _ = stderr_tx.send(result);
    });
    let stdout_abort = stdout_task.abort_handle();
    let stderr_abort = stderr_task.abort_handle();
    readers.push(stdout_task);
    readers.push(stderr_task);
    let stdout_task = stdout_abort;
    let stderr_task = stderr_abort;

    let mut stdout_buf = String::new();
    let mut stderr_buf = String::new();
    let mut stdout_pending = Vec::new();
    let mut stderr_pending = Vec::new();
    let wait_deadline = tokio::time::sleep(Duration::from_millis(timeout_ms));
    tokio::pin!(wait_deadline);

    let mut status_opt: Option<ExitStatus> = None;
    let mut timed_out = false;
    let mut cancelled = false;
    let mut source_failed = !trace.has_durable_consumer();
    let mut source_lossy = false;
    let mut stdout_saved_pending = Vec::new();
    let mut stderr_saved_pending = Vec::new();
    let mut stdout_admitted = 0usize;
    let mut stderr_admitted = 0usize;
    let mut stdout_saved = 0usize;
    let mut stderr_saved = 0usize;
    let mut stdout_truncated = false;
    let mut stderr_truncated = false;
    let mut pipe_drain_deadline: Option<TokioInstant> = None;

    loop {
        if status_opt.is_some()
            && stdout_task.is_finished()
            && stderr_task.is_finished()
            && chunk_rx.is_empty()
        {
            break;
        }

        let active_pipe_drain_deadline = pipe_drain_deadline;
        tokio::select! {
            _ = cancellation.cancelled() => {
                cancelled = true;
                if status_opt.is_none() {
                    status_opt = Some(terminate_child_process(child).await?);
                    *observed = status_opt;
                    observe_shell_status(observation, status_opt);
                } else {
                    kill_process_tree(process_id, true);
                }
                reader_shutdown.cancel();
                stdout_task.abort();
                stderr_task.abort();
                break;
            }
            _ = &mut wait_deadline, if status_opt.is_none() => {
                timed_out = true;
                status_opt = Some(terminate_child_process(child).await?);
                    *observed = status_opt;
                    observe_shell_status(observation, status_opt);
                pipe_drain_deadline.get_or_insert_with(|| {
                    TokioInstant::now() + Duration::from_millis(ONE_SHOT_PIPE_DRAIN_GRACE_MS)
                });
            }
            wait_result = shell_parent_wait(child), if status_opt.is_none() => {
                let status = wait_result.map_err(|error| {
                    ToolError::execution_failed(format!("failed to wait for command: {error}"))
                })?;
                status_opt = Some(status);
                *observed = status_opt;
                    observe_shell_status(observation, status_opt);
                // A one-shot invocation owns its whole process group. Do not
                // let a detached descendant retain stdout/stderr indefinitely
                // after the direct child exits.
                kill_process_tree(process_id, true);
                pipe_drain_deadline.get_or_insert_with(|| {
                    TokioInstant::now() + Duration::from_millis(ONE_SHOT_PIPE_DRAIN_GRACE_MS)
                });
            }
            chunk = chunk_rx.recv() => {
                match chunk {
                    Some(ShellChunkEvent::Data { stream, text, retained }) => {
                        let admitted = if stream == "stdout" { &mut stdout_admitted } else { &mut stderr_admitted };
                        *admitted = admitted.saturating_add(retained);
                        let saved_pending = if stream == "stdout" { &mut stdout_saved_pending } else { &mut stderr_saved_pending };
                        let (saved, lossy) = decode_shell_bytes_with_loss(saved_pending, &text[..retained], retained < text.len());
                        source_lossy |= lossy;
                        let pending_bytes = saved_pending.len();
                        let pending = if stream == "stdout" { &mut stdout_pending } else { &mut stderr_pending };
                        let preview = decode_shell_bytes(pending, &text, false);
                        let shortened = if stream == "stdout" {
                            append_preview_tail(&mut stdout_buf, &preview, pioneer_compaction::PAGE_BYTES / 4)
                        } else {
                            append_preview_tail(&mut stderr_buf, &preview, pioneer_compaction::PAGE_BYTES / 4)
                        };
                        if stream == "stdout" { stdout_truncated |= shortened; } else { stderr_truncated |= shortened; }
                        if !source_failed && !saved.is_empty() {
                            // Durable lane supplies backpressure. A failed save
                            // never expands capture RAM or silently kills a command.
                            source_failed = tokio::select! {
                                result = trace.emit_output_chunk_delta(1, shell_delta_stream(stream), saved, false) => result.is_err(),
                                _ = cancellation.cancelled() => true,
                                _ = &mut wait_deadline, if status_opt.is_none() => true,
                            };
                            if !source_failed {
                                if stream == "stdout" { stdout_saved = stdout_admitted.saturating_sub(pending_bytes); }
                                else { stderr_saved = stderr_admitted.saturating_sub(pending_bytes); }
                            }
                        }
                    }
                    Some(ShellChunkEvent::LimitExceeded { stream }) => {
                        if stream == "stdout" {
                            stdout_truncated = true;
                        } else {
                            stderr_truncated = true;
                        }
                        // Storage admission is distinct from execution. Continue
                        // draining for useful late diagnostics under the same deadline.
                    }
                    Some(ShellChunkEvent::Closed { stream }) => {
                        let pending = if stream == "stdout" { &mut stdout_pending } else { &mut stderr_pending };
                        let text = decode_shell_bytes(pending, &[], true);
                        if stream == "stdout" { append_preview_tail(&mut stdout_buf, &text, pioneer_compaction::PAGE_BYTES / 4); }
                        else { append_preview_tail(&mut stderr_buf, &text, pioneer_compaction::PAGE_BYTES / 4); }
                        let saved_pending = if stream == "stdout" { &mut stdout_saved_pending } else { &mut stderr_saved_pending };
                        let (saved, lossy) = decode_shell_bytes_with_loss(saved_pending, &[], true);
                        source_lossy |= lossy;
                        if !source_failed && !saved.is_empty() {
                            source_failed = tokio::select! {
                                result = trace.emit_output_chunk_delta(1, shell_delta_stream(stream), saved, false) => result.is_err(),
                                _ = cancellation.cancelled() => true,
                                _ = &mut wait_deadline, if status_opt.is_none() => true,
                            };
                            if !source_failed {
                                if stream == "stdout" { stdout_saved = stdout_admitted; } else { stderr_saved = stderr_admitted; }
                            }
                        }
                    }
                    None => {
                        if status_opt.is_some() && stdout_task.is_finished() && stderr_task.is_finished() {
                            break;
                        }
                    }
                }
            }
            _ = async {
                if let Some(deadline) = active_pipe_drain_deadline {
                    sleep_until(deadline).await;
                } else {
                    pending::<()>().await;
                }
            } => {
                // A descendant may retain inherited pipes even after the
                // direct child and its nominal process group are gone. EOF is
                // controlled by that untrusted descendant, so it cannot be
                // the terminal condition for a one-shot invocation.
                reader_shutdown.cancel();
                // Keep consuming the bounded channel until both readers have
                // observed cancellation. This preserves every chunk that was
                // already admitted before the fence fired.
                pipe_drain_deadline = None;
            }
        }
    }

    if cancelled {
        // Do not wait for another storage ACK after cancellation. Already
        // acknowledged chunks remain readable; unacknowledged bytes are unknown.
        return Err(ToolError::cancelled(
            "command cancelled; only acknowledged output can be recovered",
        ));
    }

    let stdout_summary = stdout_result
        .await
        .map_err(|error| ToolError::internal(format!("stdout task failed: {error}")))?
        .map_err(|error| ToolError::execution_failed(format!("failed to read stdout: {error}")))?;
    let stderr_summary = stderr_result
        .await
        .map_err(|error| ToolError::internal(format!("stderr task failed: {error}")))?
        .map_err(|error| ToolError::execution_failed(format!("failed to read stderr: {error}")))?;
    stdout_truncated |= stdout_summary.truncated;
    stderr_truncated |= stderr_summary.truncated;

    let status = status_opt.ok_or_else(|| {
        ToolError::execution_failed("command finished without exit status".to_owned())
    })?;

    let group_result = confirm_shell_group(child, group_id).await;
    let group_confirmed = group_result.is_ok();
    if let Err(error) = group_result {
        owner.remember_cleanup_error(&error);
        #[cfg(unix)]
        return Err(error);
    }
    drain_shell_readers(readers, reader_error).await?;
    if group_confirmed {
        owner
            .one_shots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&child_id);
    }
    // On unsupported platforms return the actual command outcome below while
    // keeping this unconfirmed group in the existing owner for strict stop.

    let output_stats = ExecOutputStats {
        stdout: ExecStreamOutputStats {
            bytes_seen: stdout_summary.bytes_seen,
            bytes_retained: stdout_saved,
            bytes_dropped: stdout_summary.bytes_seen.saturating_sub(stdout_saved),
        },
        stderr: ExecStreamOutputStats {
            bytes_seen: stderr_summary.bytes_seen,
            bytes_retained: stderr_saved,
            bytes_dropped: stderr_summary.bytes_seen.saturating_sub(stderr_saved),
        },
        truncation_method: if source_failed {
            "retained_output_log_unavailable"
        } else {
            "retained_output_log"
        }
        .to_owned(),
        full_output_available: !source_failed
            && !source_lossy
            && !stdout_summary.truncated
            && !stderr_summary.truncated,
    };
    let mut output_stats = output_stats;
    if trace
        .emit_progress_delta(
            1,
            "retained_output_log",
            Some(serde_json::json!({
                "full_output_available": output_stats.full_output_available,
                "incomplete": !output_stats.full_output_available,
                "decoding_replaced_bytes": source_lossy,
            })),
        )
        .await
        .is_err()
    {
        output_stats.full_output_available = false;
        output_stats.truncation_method = "retained_output_log_unavailable".into();
    }
    if trace.has_saved_output_log() {
        output_stats.truncation_method = "retained_output_log".into();
    }
    let payload = retained_exec_payload(
        ExecPayloadInput {
            exit_code: status.code(),
            timed_out,
            duration_ms: started_at.elapsed().as_millis() as u64,
            stdout: stdout_buf,
            stderr: stderr_buf,
            session_id: None,
            command: command_preview,
            max_output_tokens: args.max_output_tokens,
            force_truncated_stdout: stdout_truncated,
            force_truncated_stderr: stderr_truncated,
        },
        Some(output_stats),
    );

    let success = status.success() && !timed_out;
    let ui_text = render_exec_ui_text(&payload);

    Ok(OneShotCommandResult {
        success,
        ui_text,
        payload,
    })
}

enum ShellChunkEvent {
    Data {
        stream: &'static str,
        text: Vec<u8>,
        retained: usize,
    },
    LimitExceeded {
        stream: &'static str,
    },
    Closed {
        stream: &'static str,
    },
}

#[derive(Debug, Clone, Copy, Default)]
struct StreamReadSummary {
    bytes_seen: usize,
    bytes_retained: usize,
    truncated: bool,
}

struct OneShotOutputBudget {
    stream_limit: usize,
    total_limit: usize,
    total_seen: AtomicU64,
}

impl OneShotOutputBudget {
    fn new(stream_limit: usize, total_limit: usize) -> Self {
        Self {
            stream_limit,
            total_limit,
            total_seen: AtomicU64::new(0),
        }
    }

    fn claim(&self, stream_seen: usize, requested: usize) -> (usize, bool) {
        let total_before = self
            .total_seen
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                Some(used.saturating_add(requested as u64))
            })
            .unwrap_or(u64::MAX) as usize;
        let stream_remaining = self.stream_limit.saturating_sub(stream_seen);
        let total_remaining = self.total_limit.saturating_sub(total_before);
        let retained = requested.min(stream_remaining).min(total_remaining);
        (retained, retained < requested)
    }
}

async fn read_stream_with_chunks<R>(
    mut reader: R,
    stream: &'static str,
    tx: mpsc::Sender<ShellChunkEvent>,
    budget: Arc<OneShotOutputBudget>,
    shutdown: tokio_util::sync::CancellationToken,
) -> std::io::Result<StreamReadSummary>
where
    R: AsyncRead + Unpin,
{
    let mut summary = StreamReadSummary::default();
    let mut chunk = [0u8; SHELL_CHUNK_BYTES];
    loop {
        let read = tokio::select! {
            biased;
            _ = shutdown.cancelled() => {
                summary.truncated = true;
                break;
            },
            read = reader.read(&mut chunk) => read?,
        };
        if read == 0 {
            let _ = send_shell_chunk(&tx, ShellChunkEvent::Closed { stream }, &shutdown).await;
            break;
        }
        summary.bytes_seen = summary.bytes_seen.saturating_add(read);
        let (retained, exceeded) = budget.claim(summary.bytes_seen.saturating_sub(read), read);
        {
            if !send_shell_chunk(
                &tx,
                ShellChunkEvent::Data {
                    stream,
                    text: chunk[..read].to_vec(),
                    retained,
                },
                &shutdown,
            )
            .await
            {
                summary.truncated = true;
                break;
            }
            summary.bytes_retained = summary.bytes_retained.saturating_add(retained);
        }
        if exceeded && !summary.truncated {
            summary.truncated = true;
            if !send_shell_chunk(&tx, ShellChunkEvent::LimitExceeded { stream }, &shutdown).await {
                break;
            }
        }
    }
    Ok(summary)
}

async fn send_shell_chunk(
    tx: &mpsc::Sender<ShellChunkEvent>,
    event: ShellChunkEvent,
    shutdown: &tokio_util::sync::CancellationToken,
) -> bool {
    tokio::select! {
        biased;
        _ = shutdown.cancelled() => false,
        result = tx.send(event) => result.is_ok(),
    }
}

fn apply_shell_sandbox_backend(
    command: &mut Command,
    execution_security_snapshot: Option<&TurnExecutionSecuritySnapshot>,
    process_plan: &ProcessSpawnPlan,
) -> Result<(), ToolError> {
    crate::observation::measure_sync(
        pioneer_observability::tool_call::Phase::ShellPreparation,
        || {
            let Some(snapshot) = execution_security_snapshot else {
                return Err(ToolError::Rejected(
            "missing turn execution security snapshot; refusing to spawn shell command without resolved sandbox policy".to_owned(),
        ));
            };
            let Some(backend_kind) = snapshot.backend.sandbox_backend else {
                return Ok(());
            };

            match backend_kind {
                SandboxBackendKind::Nono => {
                    let backend = NonoSandboxBackend::new();
                    let request = NativeSandboxRequest {
                        snapshot,
                        process_plan,
                        workspace_roots: &[],
                        execution_label: "shell",
                    };
                    match prepare_native_sandbox_backend(&backend, &request)? {
                        NativeSandboxPrepareOutcome::Ready(_) => {
                            configure_nono_command(command, snapshot, process_plan)
                        }
                        NativeSandboxPrepareOutcome::Degraded { reason, .. }
                        | NativeSandboxPrepareOutcome::Unavailable { reason, .. } => {
                            tracing::warn!(
                                reason = %reason,
                                "optional nono sandbox backend is not active for shell command"
                            );
                            Ok(())
                        }
                    }
                }
                SandboxBackendKind::WindowsRestrictedToken => {
                    let backend = WindowsRestrictedTokenBackend::new();
                    let request = NativeSandboxRequest {
                        snapshot,
                        process_plan,
                        workspace_roots: &[],
                        execution_label: "shell",
                    };
                    match prepare_native_sandbox_backend(&backend, &request)? {
                        NativeSandboxPrepareOutcome::Ready(_) => {
                            configure_windows_restricted_token_command(
                                command,
                                snapshot,
                                process_plan,
                            )
                        }
                        NativeSandboxPrepareOutcome::Degraded { reason, .. }
                        | NativeSandboxPrepareOutcome::Unavailable { reason, .. } => {
                            tracing::warn!(
                                reason = %reason,
                                "optional windows restricted-token sandbox backend is not active for shell command"
                            );
                            Ok(())
                        }
                    }
                }
                SandboxBackendKind::ProviderNative => Err(ToolError::Rejected(
                    "provider-native sandbox cannot protect Pioneer native shell execution"
                        .to_owned(),
                )),
            }
        },
    )
}

fn build_command(args: &ExecCommandArgs, cwd: &Path) -> Result<(Vec<String>, Command), ToolError> {
    if let Some(command) = args.command.as_ref()
        && !command.is_empty()
    {
        let command = maybe_prefix_pipefail_for_argv(command.as_slice());
        let mut cmd = Command::new(command[0].as_str());
        cmd.args(&command[1..]);
        cmd.current_dir(cwd);
        configure_process_group(&mut cmd)?;
        // The async owner is the cancellation fence for one-shot commands.
        // If that owner is dropped while cleanup is being unwound, Tokio must
        // still terminate the child instead of detaching it.
        cmd.kill_on_drop(true);
        return Ok((command, cmd));
    }

    Err(ToolError::invalid_arguments("`command` argv is required"))
}

fn maybe_prefix_pipefail_for_argv(command: &[String]) -> Vec<String> {
    if command.is_empty() || !supports_pipefail(command[0].as_str()) {
        return command.to_vec();
    }

    let mut rewritten = command.to_vec();
    let script_idx = rewritten.iter().enumerate().skip(1).find_map(|(idx, arg)| {
        if arg == "-c" || (arg.starts_with('-') && arg.len() > 2 && arg.contains('c')) {
            (idx + 1 < rewritten.len()).then_some(idx + 1)
        } else {
            None
        }
    });

    let Some(script_idx) = script_idx else {
        return rewritten;
    };

    rewritten[script_idx] =
        maybe_prefix_pipefail(rewritten[script_idx].as_str(), rewritten[0].as_str());
    rewritten
}

fn maybe_prefix_pipefail(script: &str, shell: &str) -> String {
    if !supports_pipefail(shell) {
        return script.to_owned();
    }

    let trimmed = script.trim_start();
    if trimmed.starts_with("set -o pipefail") {
        return script.to_owned();
    }

    format!("set -o pipefail; {script}")
}

fn supports_pipefail(shell: &str) -> bool {
    let shell_name = shell_basename(shell);
    matches!(shell_name, "zsh" | "bash" | "ksh" | "mksh")
}

fn shell_basename(shell: &str) -> &str {
    Path::new(shell)
        .file_name()
        .and_then(|value| value.to_str())
        .unwrap_or(shell)
}

fn apply_process_spawn_plan_environment(command: &mut Command, plan: &ProcessSpawnPlan) {
    if !plan.inherit_environment {
        command.env_clear();
    }
    for key in &plan.removed_environment {
        command.env_remove(key);
    }
    command.envs(plan.environment.iter());
}

fn configure_process_group(command: &mut Command) -> Result<(), ToolError> {
    #[cfg(unix)]
    {
        // Spawn each command in its own process group so we can terminate descendants safely.
        unsafe {
            command.pre_exec(|| {
                if libc::setpgid(0, 0) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
    }
    #[cfg(windows)]
    {
        const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
        command.creation_flags(CREATE_NEW_PROCESS_GROUP);
    }

    let _ = command;
    Ok(())
}

async fn terminate_child_process(child: &mut Child) -> Result<ExitStatus, ToolError> {
    let process_id = child.id();
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        let pgid = -(pid as i32);
        unsafe {
            let _ = libc::kill(pgid, libc::SIGTERM);
        }
    }
    #[cfg(windows)]
    if let Some(pid) = child.id() {
        let _ = terminate_windows_process_tree(pid, false);
    }

    let waited = tokio::time::timeout(
        Duration::from_millis(PROCESS_KILL_GRACE_MS),
        shell_parent_wait(child),
    )
    .await;
    match waited {
        Ok(Ok(status)) => {
            // The parent can exit on SIGTERM while a descendant ignores it.
            // Always fence the original process group before returning.
            kill_process_tree(process_id, true);
            Ok(status)
        }
        Ok(Err(error)) => Err(ToolError::execution_failed(format!(
            "failed to wait for process termination: {error}"
        ))),
        Err(_) => {
            kill_process_tree(process_id, true);
            let _ = child.start_kill();
            shell_parent_wait(child).await.map_err(|error| {
                ToolError::execution_failed(format!(
                    "failed to wait after SIGKILL termination: {error}"
                ))
            })
        }
    }
}

// None is published only after confirmed disappearance. Every spawned shell
// captures its group leader before the first await and retains it across waits.
async fn confirm_shell_group(child: &mut Child, group: &mut Option<u32>) -> Result<(), ToolError> {
    let Some(pid) = *group else {
        return Ok(());
    };
    #[cfg(unix)]
    let _ = &child;
    #[cfg(unix)]
    {
        let pgid = i32::try_from(pid)
            .ok()
            .filter(|pid| *pid > 0)
            .ok_or_else(|| ToolError::internal("shell process group identity unavailable"))?;
        let gone = || -> Result<bool, ToolError> {
            if unsafe { libc::kill(-pgid, 0) } == 0 {
                return Ok(false);
            }
            let error = std::io::Error::last_os_error();
            if error.raw_os_error() == Some(libc::ESRCH) {
                Ok(true)
            } else {
                Err(ToolError::execution_failed(format!(
                    "failed to observe shell group: {error}"
                )))
            }
        };
        if !gone()? {
            if unsafe { libc::kill(-pgid, libc::SIGKILL) } != 0 {
                let error = std::io::Error::last_os_error();
                if error.raw_os_error() != Some(libc::ESRCH) {
                    return Err(ToolError::execution_failed(format!(
                        "failed to kill shell group: {error}"
                    )));
                }
            }
            let deadline = TokioInstant::now() + Duration::from_millis(PROCESS_KILL_GRACE_MS);
            loop {
                if gone()? {
                    break;
                }
                if TokioInstant::now() >= deadline {
                    return Err(ToolError::execution_failed(
                        "shell group cleanup deadline exhausted",
                    ));
                }
                sleep(Duration::from_millis(10)).await;
            }
        }
        *group = None;
        Ok(())
    }
    #[cfg(windows)]
    {
        let _ = pid;
        child.start_kill().map_err(|e| {
            ToolError::execution_failed(format!("failed to terminate shell job: {e}"))
        })?;
        tokio::time::timeout(Duration::from_millis(PROCESS_KILL_GRACE_MS), child.wait())
            .await
            .map_err(|_| ToolError::execution_failed("shell job cleanup deadline exhausted"))?
            .map_err(|e| ToolError::execution_failed(format!("failed to drain shell job: {e}")))?;
        *group = None;
        Ok(())
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (child, pid);
        Err(ToolError::execution_failed(
            "shell group completion observation unavailable",
        ))
    }
}

fn terminate_child_process_now(child: &mut Child) {
    terminate_process_group_now(child);
    let _ = child.start_kill();
}

fn terminate_process_group_now(child: &mut Child) {
    kill_process_tree(child.id(), true);
}

fn kill_process_tree(process_id: Option<u32>, force: bool) {
    #[cfg(unix)]
    if let Some(pid) = process_id {
        let pgid = -(pid as i32);
        unsafe {
            let _ = libc::kill(pgid, if force { libc::SIGKILL } else { libc::SIGTERM });
        }
    }
    #[cfg(windows)]
    if let Some(pid) = process_id {
        let _ = terminate_windows_process_tree(pid, force);
    }
}

#[cfg(windows)]
fn terminate_windows_process_tree(pid: u32, force: bool) -> Result<(), ToolError> {
    let mut command = std::process::Command::new("taskkill");
    command.arg("/PID").arg(pid.to_string()).arg("/T");
    if force {
        command.arg("/F");
    }

    let output = command.output().map_err(|error| {
        ToolError::execution_failed(format!("failed to execute taskkill: {error}"))
    })?;
    if output.status.success() {
        return Ok(());
    }

    let stdout = String::from_utf8_lossy(&output.stdout).to_lowercase();
    let stderr = String::from_utf8_lossy(&output.stderr).to_lowercase();
    let gone_patterns = ["not found", "no running instance", "process does not exist"];
    if gone_patterns
        .iter()
        .any(|pattern| stdout.contains(pattern) || stderr.contains(pattern))
    {
        return Ok(());
    }

    Err(ToolError::execution_failed(format!(
        "taskkill failed (exit={}): {}",
        output.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&output.stderr).trim()
    )))
}

// Pipe reads may end in the middle of a UTF-8 codepoint. Keep that suffix
// for the next read; actual invalid bytes retain the usual lossy decoding.
fn complete_utf8_prefix(bytes: &[u8]) -> usize {
    let mut offset = 0;
    while offset < bytes.len() {
        match std::str::from_utf8(&bytes[offset..]) {
            Ok(_) => return bytes.len(),
            Err(error) => {
                offset += error.valid_up_to();
                match error.error_len() {
                    Some(len) => offset += len,
                    None => return offset,
                }
            }
        }
    }
    offset
}
fn decode_shell_bytes(pending: &mut Vec<u8>, bytes: &[u8], eof: bool) -> String {
    decode_shell_bytes_with_loss(pending, bytes, eof).0
}

fn decode_shell_bytes_with_loss(pending: &mut Vec<u8>, bytes: &[u8], eof: bool) -> (String, bool) {
    pending.extend_from_slice(bytes);
    let length = if eof {
        pending.len()
    } else {
        complete_utf8_prefix(pending)
    };
    let lossy = std::str::from_utf8(&pending[..length]).is_err();
    let text = String::from_utf8_lossy(&pending[..length]).into_owned();
    pending.drain(..length);
    (text, lossy)
}

fn spawn_retained_reader<R>(
    mut reader: R,
    target: Arc<Mutex<SessionBuffer>>,
    spool: Arc<Mutex<SessionSpool>>,
    stream: usize,
    shutdown: tokio_util::sync::CancellationToken,
) -> tokio::task::JoinHandle<()>
where
    R: AsyncRead + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut chunk = [0u8; SHELL_CHUNK_BYTES];
        let mut pending = Vec::new();
        loop {
            let read = tokio::select! {
                _ = shutdown.cancelled() => {
                    spool.lock().await.error.get_or_insert("pipe drain interrupted; source incomplete".into());
                    target.lock().await.closed = true;
                    return;
                },
                read = reader.read(&mut chunk) => read,
            };
            let read = match read {
                Ok(read) => read,
                Err(error) => {
                    spool
                        .lock()
                        .await
                        .error
                        .get_or_insert(format!("pipe read failed; source incomplete: {error}"));
                    let mut buffer = target.lock().await;
                    buffer.closed = true;
                    buffer.read_error = Some(error.to_string());
                    return;
                }
            };
            let before = pending.len();
            let (text, lossy) =
                decode_shell_bytes_with_loss(&mut pending, &chunk[..read], read == 0);
            let consumed = before + read - pending.len();
            // Serial append is the observed decoded-chunk capture order, not
            // a claim about the process's total order across independent pipes.
            spool
                .lock()
                .await
                .append(stream, read, consumed, &text, lossy)
                .await;
            let mut buffer = target.lock().await;
            if read == 0 {
                buffer.closed = true;
                return;
            }
            buffer.append(&chunk[..read]);
        }
    })
}

async fn drain_session_pipes(session: &Arc<Mutex<ExecSession>>) {
    let (stdout, stderr, spool, shutdown) = {
        let guard = session.lock().await;
        (
            guard.stdout.clone(),
            guard.stderr.clone(),
            guard.spool.clone(),
            guard.reader_shutdown.clone(),
        )
    };
    let deadline = TokioInstant::now() + Duration::from_millis(ONE_SHOT_PIPE_DRAIN_GRACE_MS);
    loop {
        if stdout.lock().await.closed && stderr.lock().await.closed {
            break;
        }
        if TokioInstant::now() >= deadline {
            shutdown.cancel();
            spool
                .lock()
                .await
                .error
                .get_or_insert("pipe drain deadline; source incomplete".into());
            break;
        }
        sleep(Duration::from_millis(10)).await;
    }
}

/// Copy a finite ordered staging snapshot into the existing durable chunk lane.
/// Drop the file mutex before each ACK wait; no DB capacity spans file I/O.
async fn save_session_output(
    session: &Arc<Mutex<ExecSession>>,
    trace: &crate::events::ToolEventTrace,
) -> Result<ExecOutputStats, ToolError> {
    let spool = session.lock().await.spool.clone();
    let (end, seen) = {
        let guard = spool.lock().await;
        (guard.end, guard.seen)
    };
    let mut save_failed = !trace.has_durable_consumer();
    loop {
        let frame = {
            let mut guard = spool.lock().await;
            if guard.delivered >= end {
                break;
            }
            match guard.next_frame(end).await {
                Ok(frame) => frame,
                Err(error) => {
                    guard.error = Some(format!(
                        "output spool read failed; source incomplete: {error}"
                    ));
                    break;
                }
            }
        };
        let (stream, raw, text, next) = frame;
        if emit_shell_chunk_delta(trace, &text, if stream == 0 { "stdout" } else { "stderr" })
            .await
            .is_err()
        {
            save_failed = true;
            spool
                .lock()
                .await
                .error
                .get_or_insert("durable output save failed; source incomplete".into());
            break;
        }
        let mut guard = spool.lock().await;
        guard.delivered = next;
        guard.acknowledged[stream] += raw;
    }
    let (acknowledged, mut complete, diagnostic) = {
        let guard = spool.lock().await;
        (
            guard.acknowledged,
            !save_failed
                && guard.error.is_none()
                && !guard.lossy
                && guard.delivered == end
                && guard.acknowledged == seen,
            guard.error.as_ref().map(|error| {
                error
                    .chars()
                    .take(SOURCE_DIAGNOSTIC_CHARS)
                    .collect::<String>()
            }),
        )
    };
    if trace.emit_progress_delta(1, "retained_output_log_delta", Some(serde_json::json!({
        "full_output_available":complete,
        "scope":"delta since the preceding poll; statistics are cumulative session counters",
        "stream_order":"observed decoded-chunk capture order; independent pipes have no process total order",
        "diagnostic":diagnostic,
        "incomplete_reason":if complete { None } else { Some("storage quota, I/O/pipe error, replaced non-UTF-8 bytes, or pending UTF-8 suffix") },
    }))).await.is_err() { complete = false; }
    let stats = |stream: usize| ExecStreamOutputStats {
        bytes_seen: seen[stream],
        bytes_retained: acknowledged[stream],
        bytes_dropped: seen[stream].saturating_sub(acknowledged[stream]),
    };
    Ok(ExecOutputStats {
        stdout: stats(0),
        stderr: stats(1),
        truncation_method: if trace.has_saved_output_log() {
            "retained_output_log_delta"
        } else {
            "retained_output_log_unavailable"
        }
        .into(),
        full_output_available: complete,
    })
}

async fn emit_shell_chunk_delta(
    trace: &crate::events::ToolEventTrace,
    text: &str,
    stream: &str,
) -> Result<(), ToolError> {
    if text.is_empty() {
        return Ok(());
    }
    trace
        .emit_output_chunk_delta(1, shell_delta_stream(stream), text.to_owned(), false)
        .await
}

fn shell_delta_stream(stream: &str) -> pioneer_protocol::ItemDeltaStream {
    match stream {
        "stderr" => pioneer_protocol::ItemDeltaStream::Stderr,
        _ => pioneer_protocol::ItemDeltaStream::Stdout,
    }
}

async fn read_session_chunk(session: Arc<Mutex<ExecSession>>) -> Result<SessionChunk, ToolError> {
    let (
        stdout_slice,
        stderr_slice,
        stdout_cursor,
        stderr_cursor,
        stdout_lost_output,
        stderr_lost_output,
        read_error,
    ) = {
        let guard = session.lock().await;
        let stdout = guard.stdout.lock().await;
        let stderr = guard.stderr.lock().await;

        let (stdout_slice, stdout_cursor, stdout_lost_output) =
            stdout.read_from(guard.stdout_cursor);
        let (stderr_slice, stderr_cursor, stderr_lost_output) =
            stderr.read_from(guard.stderr_cursor);

        (
            stdout_slice,
            stderr_slice,
            stdout_cursor,
            stderr_cursor,
            stdout_lost_output,
            stderr_lost_output,
            match (&stdout.read_error, &stderr.read_error) {
                (Some(out), Some(err)) => Some(format!(
                    "failed to read stdout: {out}; failed to read stderr: {err}"
                )),
                (Some(error), None) => Some(format!("failed to read stdout: {error}")),
                (None, Some(error)) => Some(format!("failed to read stderr: {error}")),
                (None, None) => None,
            },
        )
    };

    {
        let mut guard = session.lock().await;
        guard.stdout_cursor = stdout_cursor;
        guard.stderr_cursor = stderr_cursor;
        guard.last_touched = Instant::now();
    }

    Ok(SessionChunk {
        stdout: String::from_utf8_lossy(stdout_slice.as_slice()).to_string(),
        stderr: String::from_utf8_lossy(stderr_slice.as_slice()).to_string(),
        stdout_lost_output,
        stderr_lost_output,
        read_error,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::{ToolCallSource, ToolInvocation};
    use crate::events::ToolEventBus;
    use pioneer_protocol::{
        SandboxBackendKind, TurnExecutionSecuritySnapshot, TurnPermissionMode,
        TurnPermissionProfileSnapshot, TurnPermissionProfileSource,
    };

    // Real same-group descendant closes every inherited pipe. SIGSTOP keeps
    // the parent wait pending long enough to cancel the first observer.
    #[cfg(unix)]
    #[tokio::test]
    async fn cancelled_shell_stop_retains_closed_pipe_descendant_group() {
        let root = tempfile::tempdir().unwrap();
        let mut command = Command::new("sh");
        command.args(["-c", "(exec </dev/null >/dev/null 2>/dev/null; exec sleep 60) & echo $! > descendant; kill -STOP $$; wait"])
            .current_dir(root.path()).process_group(0).kill_on_drop(true);
        let child = command.spawn().unwrap();
        let pgid = child.id().unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while !root.path().join("descendant").exists() {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let mut status = 0;
                let observed = unsafe {
                    libc::waitpid(pgid as i32, &mut status, libc::WNOHANG | libc::WUNTRACED)
                };
                if observed == pgid as i32 && libc::WIFSTOPPED(status) {
                    break;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let descendant: i32 = std::fs::read_to_string(root.path().join("descendant"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert_eq!(unsafe { libc::getpgid(descendant) }, pgid as i32);
        let handler = UnifiedExecHandler::default();
        let retained = Arc::new(Mutex::new(RetainedOneShot {
            observation: pioneer_observability::resources::ChildRegistration::register(
                Some(pgid),
                pioneer_observability::resources::ChildRole::Shell,
                None,
            ),
            child,
            readers: Vec::new(),
            reader_error: None,
            process_id: Some(pgid),
            _runtime_temp_dir: None,
        }));
        handler
            .one_shots
            .lock()
            .unwrap()
            .insert(1, retained.clone());
        {
            let mut observer = Box::pin(handler.stop_and_wait());
            std::future::poll_fn(|cx| {
                assert!(std::future::Future::poll(observer.as_mut(), cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
        }
        assert!(!handler.cleanup_is_quiescent());
        assert_eq!(retained.lock().await.process_id, Some(pgid));
        // Resuming allows the pending TERM to reap the parent. Actual group
        // disappearance, including orphan reaping by the OS, is independent.
        unsafe {
            libc::kill(pgid as i32, libc::SIGCONT);
        }
        let result = handler.stop_and_wait().await;
        let gone = unsafe { libc::kill(-(pgid as i32), 0) } == -1
            && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH);
        if result.is_ok() {
            assert!(gone, "parent/empty readers cannot acknowledge a live group");
            assert!(handler.cleanup_is_quiescent());
            handler.stop_and_wait().await.unwrap();
        } else {
            assert!(!handler.cleanup_is_quiescent());
            // A zombie can keep the group observable until the OS reaps it.
            // A retry may drain it, but must preserve the consumed failure.
            assert!(handler.stop_and_wait().await.is_err());
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn dropped_one_shot_dispatch_retains_child_and_async_cleanup_reaps_it() {
        let handler = Arc::new(UnifiedExecHandler::default());
        let (started, started_rx) = tokio::sync::oneshot::channel();
        let bus = ToolEventBus::new(8);
        let mut durable = bus.take_durable_receiver().unwrap();
        let trace = bus.start_trace("turn", "call", "exec_command");
        let native = handler.clone();
        let task = tokio::spawn(async move {
            started.send(()).unwrap();
            native
                .handle(
                    invocation(
                        "exec_command",
                        ToolPayload::LocalShell(LocalShellPayload::ExecCommand(ExecCommandArgs {
                            command: Some(vec![
                                "sh".into(),
                                "-c".into(),
                                "printf ready; sleep 60".into(),
                            ]),
                            workdir: None,
                            timeout_ms: Some(60_000),
                            max_output_tokens: None,
                            yield_time_ms: None,
                            tty: Some(false),
                        })),
                    ),
                    trace,
                )
                .await
        });
        started_rx.await.unwrap();
        let _unacknowledged_output = tokio::time::timeout(Duration::from_secs(5), durable.recv())
            .await
            .unwrap()
            .unwrap();
        let child = handler
            .one_shots
            .lock()
            .unwrap()
            .values()
            .next()
            .unwrap()
            .clone();
        task.abort();
        let cancellation = match task.await {
            Err(error) => error,
            Ok(_) => panic!("tool dispatch should be aborted"),
        };
        assert!(cancellation.is_cancelled());
        assert_eq!(handler.one_shots.lock().unwrap().len(), 1);
        handler.stop_and_wait().await.unwrap();
        assert!(child.lock().await.child.try_wait().unwrap().is_some());
        assert!(handler.one_shots.lock().unwrap().is_empty());
        handler.stop_and_wait().await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn native_completion_reaps_yielded_persistent_sessions() {
        let handler = UnifiedExecHandler::default();
        handler
            .handle(
                invocation(
                    "exec_command",
                    ToolPayload::LocalShell(LocalShellPayload::ExecCommand(ExecCommandArgs {
                        command: Some(vec!["sh".into(), "-c".into(), "sleep 60".into()]),
                        workdir: None,
                        timeout_ms: None,
                        max_output_tokens: None,
                        yield_time_ms: Some(1),
                        tty: Some(true),
                    })),
                ),
                trace("exec_command"),
            )
            .await
            .unwrap();
        let session = handler
            .sessions
            .lock()
            .unwrap()
            .values()
            .next()
            .unwrap()
            .clone();
        assert!(session.lock().await.child.try_wait().unwrap().is_none());
        handler.stop_and_wait().await.unwrap();
        assert!(session.lock().await.child.try_wait().unwrap().is_some());
        assert!(handler.sessions.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn cancelled_shell_reader_wait_preserves_handle_and_cached_panic_is_sticky() {
        let (release, released) = tokio::sync::oneshot::channel::<()>();
        // Cleanup aborts reader tasks; even a task not yet polled remains owned.
        let mut readers = vec![tokio::spawn(async move {
            let _ = released.await;
        })];
        let mut failure = None;
        drain_shell_readers(&mut readers, &mut failure)
            .await
            .unwrap();
        assert!(readers.is_empty());
        let _ = release.send(());
        let reader = tokio::spawn(async {
            panic!("reader failure");
        });
        while !reader.is_finished() {
            tokio::task::yield_now().await;
        }
        let other = tokio::spawn(std::future::pending::<()>());
        let other_handle = other.abort_handle();
        readers.push(other);
        readers.push(reader);
        assert!(
            drain_shell_readers(&mut readers, &mut failure)
                .await
                .is_err()
        );
        assert!(readers.is_empty());
        assert!(other_handle.is_finished());
        // Even a previously cached error must not abandon newly retained readers.
        let another = tokio::spawn(std::future::pending::<()>());
        let another_handle = another.abort_handle();
        readers.push(another);
        assert!(
            drain_shell_readers(&mut readers, &mut failure)
                .await
                .is_err()
        );
        assert!(readers.is_empty());
        assert!(another_handle.is_finished());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelled_reader_drain_keeps_unconfirmed_join_for_retry() {
        let (release, released) = std::sync::mpsc::channel::<()>();
        let (started, start) = tokio::sync::oneshot::channel();
        // Abort cannot stop a running blocking reader; only its real join can
        // acknowledge the ownership. No process is needed for this regression.
        let reader = tokio::task::spawn_blocking(move || {
            started.send(()).unwrap();
            let _ = released.recv();
        });
        start.await.unwrap();
        let mut readers = vec![reader];
        let mut failure = None;
        assert!(
            tokio::time::timeout(
                Duration::from_millis(10),
                drain_shell_readers(&mut readers, &mut failure)
            )
            .await
            .is_err()
        );
        assert_eq!(readers.len(), 1);
        release.send(()).unwrap();
        drain_shell_readers(&mut readers, &mut failure)
            .await
            .unwrap();
        assert!(readers.is_empty());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn reader_panic_does_not_abandon_other_readers_or_other_owned_processes() {
        let handler = UnifiedExecHandler::default();
        let mut children = Vec::new();
        let mut reader_controls = Vec::new();
        for id in 0..2 {
            let mut command = tokio::process::Command::new("sh");
            command
                .args(["-c", "sleep 60"])
                .process_group(0)
                .kill_on_drop(true);
            let child = command.spawn().unwrap();
            let process_id = child.id();
            let pending = tokio::spawn(std::future::pending::<()>());
            reader_controls.push(pending.abort_handle());
            let panicked = tokio::spawn(async {
                panic!("retained reader failure");
            });
            while !panicked.is_finished() {
                tokio::task::yield_now().await;
            }
            let retained = Arc::new(Mutex::new(RetainedOneShot {
                observation: pioneer_observability::resources::ChildRegistration::register(
                    process_id,
                    pioneer_observability::resources::ChildRole::Shell,
                    None,
                ),
                child,
                readers: vec![pending, panicked],
                reader_error: None,
                process_id,
                _runtime_temp_dir: None,
            }));
            handler
                .one_shots
                .lock()
                .unwrap()
                .insert(id, retained.clone());
            children.push(retained);
        }
        assert!(handler.stop_and_wait().await.is_err());
        assert!(handler.cleanup_is_quiescent());
        for child in children {
            let mut child = child.lock().await;
            assert!(child.child.try_wait().unwrap().is_some());
            assert!(child.readers.is_empty());
        }
        assert!(
            reader_controls
                .iter()
                .all(tokio::task::AbortHandle::is_finished)
        );
        // Resolved ownership is released; the handler's failure outcome remains sticky.
        assert!(handler.stop_and_wait().await.is_err());
        assert!(handler.cleanup_is_quiescent());
    }

    fn invocation(tool_name: &str, payload: ToolPayload) -> ToolInvocation {
        let workdir = std::env::current_dir().expect("cwd must be available");
        ToolInvocation {
            call_id: "call_1".to_owned(),
            tool_name: tool_name.to_owned(),
            source: ToolCallSource::Model,
            payload,
            workdir: workdir.clone(),
            environment: Default::default(),
            attempt_id: 1,
            idempotency_key: None,
            recovery: crate::spec::ToolRecoveryMetadata::default(),
            permission_metadata: crate::spec::ToolPermissionMetadata::default(),
            execution_security_snapshot: Some(shell_security_snapshot(
                TurnPermissionMode::FullAccess,
                workdir.as_path(),
            )),
            apply_patch_preflight: None,
            cancellation: tokio_util::sync::CancellationToken::new(),
        }
    }

    fn parse_session_id(output: &str) -> u64 {
        output
            .lines()
            .find_map(|line| line.strip_prefix("Session ID: "))
            .and_then(|value| value.trim().parse::<u64>().ok())
            .expect("session id must be present in output")
    }

    fn trace(tool_name: &str) -> crate::events::ToolEventTrace {
        ToolEventBus::default().start_trace("turn_test", "call_1", tool_name)
    }

    fn shell_security_snapshot(
        mode: TurnPermissionMode,
        cwd: &Path,
    ) -> TurnExecutionSecuritySnapshot {
        match mode {
            TurnPermissionMode::FullAccess => {
                TurnExecutionSecuritySnapshot::unrestricted_full_access(cwd.to_string_lossy(), 1)
            }
            TurnPermissionMode::AutoAcceptEdits => TurnExecutionSecuritySnapshot::workspace_write(
                TurnPermissionProfileSnapshot::from_mode(
                    mode,
                    TurnPermissionProfileSource::Composer,
                ),
                cwd.to_string_lossy(),
                vec![
                    pioneer_protocol::TurnFilesystemSandboxEntry::workspace_root(
                        pioneer_protocol::TurnFilesystemAccess::Write,
                        cwd.to_string_lossy(),
                    ),
                ],
                1,
            ),
            TurnPermissionMode::Supervised => TurnExecutionSecuritySnapshot::read_only(
                TurnPermissionProfileSnapshot::from_mode(
                    mode,
                    TurnPermissionProfileSource::Composer,
                ),
                cwd.to_string_lossy(),
                vec![
                    pioneer_protocol::TurnFilesystemSandboxEntry::workspace_root(
                        pioneer_protocol::TurnFilesystemAccess::Read,
                        cwd.to_string_lossy(),
                    ),
                ],
                1,
            ),
        }
    }

    #[tokio::test]
    async fn session_pipe_error_retains_partial_output_and_diagnostic() {
        struct BrokenReader(bool);
        impl tokio::io::AsyncRead for BrokenReader {
            fn poll_read(
                mut self: std::pin::Pin<&mut Self>,
                _: &mut std::task::Context<'_>,
                buf: &mut tokio::io::ReadBuf<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                if !self.0 {
                    self.0 = true;
                    buf.put_slice(b"partial output");
                    std::task::Poll::Ready(Ok(()))
                } else {
                    std::task::Poll::Ready(Err(std::io::Error::other("broken output pipe")))
                }
            }
        }
        let buffer = Arc::new(Mutex::new(SessionBuffer::default()));
        spawn_retained_reader(
            BrokenReader(false),
            buffer.clone(),
            Arc::new(Mutex::new(SessionSpool::new(OneShotOutputLimits {
                stream_bytes: 1024,
                total_bytes: 2048,
            }))),
            0,
            tokio_util::sync::CancellationToken::new(),
        );
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if buffer.lock().await.closed {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let buffer = buffer.lock().await;
        assert_eq!(buffer.read_from(0).0, b"partial output");
        assert_eq!(buffer.read_error.as_deref(), Some("broken output pipe"));
    }

    #[test]
    fn shell_output_preserves_utf8_across_pipe_and_session_reads() {
        let original = "ошибка 🦀\n";
        let mut pending = Vec::new();
        let mut decoded = String::new();
        for byte in original.as_bytes() {
            let (text, lossy) = decode_shell_bytes_with_loss(&mut pending, &[*byte], false);
            assert!(!lossy, "a split scalar is pending, not invalid");
            decoded.push_str(&text);
        }
        decoded.push_str(&decode_shell_bytes(&mut pending, &[], true));
        assert_eq!(decoded, original);
        let (replacement, lossy) = decode_shell_bytes_with_loss(&mut pending, &[0xff], true);
        assert_eq!(replacement, "\u{fffd}");
        assert!(lossy, "replacement must make full-source claims incomplete");
        let mut buffer = SessionBuffer::default();
        let mut cursor = 0;
        let mut decoded = String::new();
        for byte in original.as_bytes() {
            buffer.append(&[*byte]);
            let (chunk, next, lost) = buffer.read_from(cursor);
            assert!(!lost);
            cursor = next;
            decoded.push_str(std::str::from_utf8(&chunk).unwrap());
        }
        assert_eq!(decoded, original);
    }

    #[tokio::test]
    async fn command_output_commit_is_cancellable_without_a_storage_ack() {
        for tty in [false, true] {
            let handler = Arc::new(UnifiedExecHandler::default());
            let cancellation = tokio_util::sync::CancellationToken::new();
            let mut invocation = invocation(
                "exec_command",
                ToolPayload::LocalShell(LocalShellPayload::ExecCommand(ExecCommandArgs {
                    command: Some(vec![
                        "sh".into(),
                        "-c".into(),
                        "printf before; sleep 30".into(),
                    ]),
                    workdir: None,
                    timeout_ms: None,
                    max_output_tokens: None,
                    yield_time_ms: Some(50),
                    tty: Some(tty),
                })),
            );
            invocation.cancellation = cancellation.clone();
            let bus = ToolEventBus::new(8);
            let mut durable = bus.take_durable_receiver().unwrap();
            let trace = bus.start_trace("turn", "call", "exec_command");
            let proof = trace.clone();
            let running = handler.clone();
            let task = tokio::spawn(async move { running.handle(invocation, trace).await });
            let chunk = tokio::time::timeout(Duration::from_secs(5), durable.recv())
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(
                &chunk.event.payload,
                crate::events::ToolEventPayload::OutputDelta(_)
            ));
            assert!(!task.is_finished());
            cancellation.cancel();
            let result = tokio::time::timeout(Duration::from_secs(3), task)
                .await
                .expect("output wait must not block cancellation")
                .unwrap();
            assert!(matches!(result, Err(ToolError::Cancelled(_))));
            assert!(
                !proof.has_saved_output_log(),
                "no positive storage ACK was received"
            );
            assert!(
                handler
                    .sessions
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .is_empty(),
                "cancelled initial delivery must release its session owner"
            );
        }
    }

    #[tokio::test]
    async fn exec_command_receives_invocation_environment() {
        // Exercise ordinary command completion for both supported Windows modes.
        let modes: &[bool] = if cfg!(windows) {
            &[false, true]
        } else {
            &[false]
        };
        for &tty in modes {
            let handler = UnifiedExecHandler::default();
            #[cfg(windows)]
            let command = vec![
                "cmd.exe".into(),
                "/D".into(),
                "/C".into(),
                "echo %PIONEER_TEST_OUTPUT_DIR%".into(),
            ];
            #[cfg(not(windows))]
            let command = vec![
                "sh".into(),
                "-c".into(),
                "printf %s \"$PIONEER_TEST_OUTPUT_DIR\"".into(),
            ];
            let mut tool_invocation = invocation(
                "exec_command",
                ToolPayload::LocalShell(LocalShellPayload::ExecCommand(ExecCommandArgs {
                    command: Some(command),
                    workdir: None,
                    timeout_ms: None,
                    max_output_tokens: None,
                    yield_time_ms: Some(1000),
                    tty: Some(tty),
                })),
            );
            tool_invocation.environment.insert(
                "PIONEER_TEST_OUTPUT_DIR".to_owned(),
                "/tmp/pioneer-output-test".to_owned(),
            );
            let mut output = handler
                .handle(tool_invocation, trace("exec_command"))
                .await
                .expect("exec command should execute");
            let mut text = output.raw_text();
            if cfg!(windows) && tty {
                let session_id = parse_session_id(&text);
                tokio::time::timeout(Duration::from_secs(5), async {
                    while output.raw_json()["exit_code"].is_null() {
                        output = handler
                            .handle(
                                invocation(
                                    "write_stdin",
                                    ToolPayload::LocalShell(LocalShellPayload::WriteStdin(
                                        WriteStdinArgs {
                                            session_id,
                                            chars: None,
                                            yield_time_ms: Some(10),
                                            max_output_tokens: None,
                                        },
                                    )),
                                ),
                                trace("write_stdin"),
                            )
                            .await
                            .unwrap();
                        text.push_str(&output.raw_text());
                    }
                })
                .await
                .unwrap();
            }
            assert!(output.success(), "full access output should succeed");
            assert_eq!(output.raw_json()["exit_code"], 0);
            assert!(
                text.contains("/tmp/pioneer-output-test"),
                "expected invocation env in command output: {text}"
            );
            #[cfg(windows)]
            {
                assert!(
                    handler.cleanup_is_quiescent(),
                    "normal stop releases the shell owner"
                );
                for _ in 0..2 {
                    handler.stop_and_wait().await.unwrap();
                    assert!(handler.cleanup_is_quiescent());
                }
            }
        }
    }

    #[tokio::test]
    async fn shell_security_required_windows_backend_fails_before_spawn() {
        let handler = UnifiedExecHandler::default();
        let mut tool_invocation = invocation(
            "exec_command",
            ToolPayload::LocalShell(LocalShellPayload::ExecCommand(ExecCommandArgs {
                command: Some(vec![
                    "definitely-not-a-real-pioneer-command".to_owned(),
                    "would-have-spawned".to_owned(),
                ]),
                workdir: None,
                timeout_ms: None,
                max_output_tokens: None,
                yield_time_ms: None,
                tty: Some(false),
            })),
        );
        let mut snapshot = shell_security_snapshot(
            TurnPermissionMode::AutoAcceptEdits,
            tool_invocation.workdir.as_path(),
        );
        snapshot.backend.sandbox_backend = Some(SandboxBackendKind::WindowsRestrictedToken);
        snapshot.sandbox.backend_preference = vec![SandboxBackendKind::WindowsRestrictedToken];
        tool_invocation.execution_security_snapshot = Some(snapshot);

        let result = handler.handle(tool_invocation, trace("exec_command")).await;
        let error = match result {
            Ok(output) => panic!(
                "required unavailable sandbox should fail before spawn, got output: {}",
                output.raw_text()
            ),
            Err(error) => error,
        };

        assert!(
            error.to_string().contains("required sandbox backend")
                || error
                    .to_string()
                    .contains("windows restricted-token backend"),
            "unexpected error: {error}"
        );
        assert!(
            !error.to_string().contains("No such file")
                && !error.to_string().contains("os error 2"),
            "error should come from sandbox before command spawn: {error}"
        );
    }

    #[tokio::test]
    async fn shell_security_provider_native_snapshot_cannot_use_native_spawn_path() {
        let handler = UnifiedExecHandler::default();
        let mut tool_invocation = invocation(
            "exec_command",
            ToolPayload::LocalShell(LocalShellPayload::ExecCommand(ExecCommandArgs {
                command: Some(vec!["sh".to_owned(), "-c".to_owned(), "echo no".to_owned()]),
                workdir: None,
                timeout_ms: None,
                max_output_tokens: None,
                yield_time_ms: None,
                tty: Some(false),
            })),
        );
        let mut snapshot = shell_security_snapshot(
            TurnPermissionMode::FullAccess,
            tool_invocation.workdir.as_path(),
        );
        snapshot.backend.sandbox_backend = Some(SandboxBackendKind::ProviderNative);
        snapshot.sandbox.backend_preference = vec![SandboxBackendKind::ProviderNative];
        tool_invocation.execution_security_snapshot = Some(snapshot);

        let result = handler.handle(tool_invocation, trace("exec_command")).await;
        let error = match result {
            Ok(output) => panic!(
                "provider-native snapshot should not run through native shell, got output: {}",
                output.raw_text()
            ),
            Err(error) => error,
        };

        assert!(
            error
                .to_string()
                .contains("provider-native sandbox cannot protect"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn unified_exec_session_roundtrip_with_write_stdin() {
        let handler = UnifiedExecHandler::default();

        let exec_args = ExecCommandArgs {
            command: Some(vec![
                "sh".to_owned(),
                "-c".to_owned(),
                "read line; echo ACK:$line".to_owned(),
            ]),
            workdir: None,
            timeout_ms: None,
            max_output_tokens: None,
            yield_time_ms: Some(50),
            tty: Some(true),
        };
        let exec_output = handler
            .handle(
                invocation(
                    "exec_command",
                    ToolPayload::LocalShell(LocalShellPayload::ExecCommand(exec_args)),
                ),
                trace("exec_command"),
            )
            .await
            .expect("exec command should start a session");
        let session_id = parse_session_id(exec_output.raw_text().as_str());

        let write_output = handler
            .handle(
                invocation(
                    "write_stdin",
                    ToolPayload::LocalShell(LocalShellPayload::WriteStdin(WriteStdinArgs {
                        session_id,
                        chars: Some("ping\n".to_owned()),
                        yield_time_ms: Some(150),
                        max_output_tokens: None,
                    })),
                ),
                trace("write_stdin"),
            )
            .await
            .expect("write_stdin should return command output");
        let body = write_output.raw_text();
        assert!(
            body.contains("ACK:ping"),
            "expected child process response in output: {body}"
        );
        assert!(
            body.contains("Exit Code: 0"),
            "expected process to exit cleanly: {body}"
        );

        let missing_session = handler
            .handle(
                invocation(
                    "write_stdin",
                    ToolPayload::LocalShell(LocalShellPayload::WriteStdin(WriteStdinArgs {
                        session_id,
                        chars: None,
                        yield_time_ms: Some(10),
                        max_output_tokens: None,
                    })),
                ),
                trace("write_stdin"),
            )
            .await;
        match missing_session {
            Ok(_) => panic!("session should be removed after process exit"),
            Err(error) => assert!(matches!(error, ToolError::NotFound(_))),
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[tokio::test]
    async fn restricted_tty_keeps_spawn_sandbox_across_write_stdin() {
        if !nono::Sandbox::is_supported() {
            return;
        }

        let current = std::env::current_dir().expect("test cwd");
        let fixture = tempfile::tempdir_in(current).expect("tty sandbox fixture");
        let workspace = fixture.path().join("workspace");
        let outside = fixture.path().join("outside");
        std::fs::create_dir_all(workspace.as_path()).expect("workspace");
        std::fs::create_dir_all(outside.as_path()).expect("outside");
        let outside_secret = outside.join("secret.txt");
        std::fs::write(outside_secret.as_path(), "OUTSIDE_SECRET\n").expect("outside fixture");

        let handler = UnifiedExecHandler::default();
        let mut exec_invocation = invocation(
            "exec_command",
            ToolPayload::LocalShell(LocalShellPayload::ExecCommand(ExecCommandArgs {
                command: Some(vec![
                    "sh".to_owned(),
                    "-c".to_owned(),
                    "read target; if cat \"$target\" 2>/dev/null; then echo LEAKED; else echo DENIED; fi; printf WORKSPACE_OK > allowed.txt; cat allowed.txt".to_owned(),
                ]),
                workdir: None,
                timeout_ms: None,
                max_output_tokens: None,
                yield_time_ms: Some(50),
                tty: Some(true),
            })),
        );
        exec_invocation.workdir = workspace.clone();
        exec_invocation.execution_security_snapshot = Some(shell_security_snapshot(
            TurnPermissionMode::AutoAcceptEdits,
            workspace.as_path(),
        ));

        let exec_output = handler
            .handle(exec_invocation, trace("exec_command"))
            .await
            .expect("restricted tty should start");
        let session_id = parse_session_id(exec_output.raw_text().as_str());

        let mut write_invocation = invocation(
            "write_stdin",
            ToolPayload::LocalShell(LocalShellPayload::WriteStdin(WriteStdinArgs {
                session_id,
                chars: Some(format!("{}\n", outside_secret.display())),
                yield_time_ms: Some(250),
                max_output_tokens: None,
            })),
        );
        write_invocation.workdir = workspace.clone();
        write_invocation.execution_security_snapshot = Some(shell_security_snapshot(
            TurnPermissionMode::AutoAcceptEdits,
            workspace.as_path(),
        ));

        let output = handler
            .handle(write_invocation, trace("write_stdin"))
            .await
            .expect("write_stdin should interact with the live restricted process");
        let text = output.raw_text();
        let stdout = output
            .raw_json()
            .get("stdout")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default()
            .to_owned();
        assert!(text.contains("DENIED"), "outside read must fail: {text}");
        assert!(
            text.contains("WORKSPACE_OK"),
            "workspace write/read should remain available: {text}"
        );
        assert!(
            !stdout.contains("OUTSIDE_SECRET") && !stdout.contains("LEAKED"),
            "stdin must not widen the spawn sandbox: {stdout}"
        );
        assert_eq!(
            std::fs::read_to_string(workspace.join("allowed.txt"))
                .expect("workspace output should exist"),
            "WORKSPACE_OK"
        );
    }

    #[tokio::test]
    async fn exec_command_marks_non_zero_exit_as_failed() {
        let handler = UnifiedExecHandler::default();
        let output = handler
            .handle(
                invocation(
                    "exec_command",
                    ToolPayload::LocalShell(LocalShellPayload::ExecCommand(ExecCommandArgs {
                        command: Some(vec![
                            "sh".to_owned(),
                            "-c".to_owned(),
                            "echo boom >&2; exit 2".to_owned(),
                        ]),
                        workdir: None,
                        timeout_ms: None,
                        max_output_tokens: None,
                        yield_time_ms: None,
                        tty: Some(false),
                    })),
                ),
                trace("exec_command"),
            )
            .await
            .expect("exec command should execute");

        assert!(
            !output.success(),
            "expected tool output to be marked failed"
        );
        assert!(
            output.raw_text().contains("Exit Code: 2"),
            "expected rendered output to include exit code: {}",
            output.raw_text()
        );
    }

    #[tokio::test]
    async fn tty_exec_command_marks_immediate_non_zero_exit_as_failed() {
        let handler = UnifiedExecHandler::default();
        let output = handler
            .handle(
                invocation(
                    "exec_command",
                    ToolPayload::LocalShell(LocalShellPayload::ExecCommand(ExecCommandArgs {
                        command: Some(vec![
                            "sh".to_owned(),
                            "-c".to_owned(),
                            "echo fail >&2; exit 7".to_owned(),
                        ]),
                        workdir: None,
                        timeout_ms: None,
                        max_output_tokens: None,
                        yield_time_ms: Some(120),
                        tty: Some(true),
                    })),
                ),
                trace("exec_command"),
            )
            .await
            .expect("tty exec command should execute");

        assert!(
            !output.success(),
            "expected failed output for immediate non-zero tty exit"
        );
        assert!(
            output.raw_text().contains("Exit Code: 7"),
            "expected exit code in tty output: {}",
            output.raw_text()
        );

        let session_id = parse_session_id(output.raw_text().as_str());
        let missing_session = handler
            .handle(
                invocation(
                    "write_stdin",
                    ToolPayload::LocalShell(LocalShellPayload::WriteStdin(WriteStdinArgs {
                        session_id,
                        chars: None,
                        yield_time_ms: Some(10),
                        max_output_tokens: None,
                    })),
                ),
                trace("write_stdin"),
            )
            .await;
        match missing_session {
            Ok(_) => panic!("session should be removed after immediate tty exit"),
            Err(error) => assert!(matches!(error, ToolError::NotFound(_))),
        }
    }

    #[tokio::test]
    async fn exec_command_timeout_returns_structured_payload() {
        let handler = UnifiedExecHandler::default();
        let output = handler
            .handle(
                invocation(
                    "exec_command",
                    ToolPayload::LocalShell(LocalShellPayload::ExecCommand(ExecCommandArgs {
                        command: Some(vec![
                            "sh".to_owned(),
                            "-c".to_owned(),
                            "sleep 1; echo done".to_owned(),
                        ]),
                        workdir: None,
                        timeout_ms: Some(20),
                        max_output_tokens: None,
                        yield_time_ms: None,
                        tty: Some(false),
                    })),
                ),
                trace("exec_command"),
            )
            .await
            .expect("timeout should be represented as tool output");

        assert!(!output.success(), "timeout must be marked as failure");
        let json = output.raw_json();
        assert_eq!(
            json.get("timed_out").and_then(serde_json::Value::as_bool),
            Some(true),
            "payload should include timed_out=true: {json}"
        );
    }

    #[tokio::test]
    async fn one_shot_output_is_bounded_before_reader_completion() {
        let handler = UnifiedExecHandler::default();
        let output = handler
            .handle(
                invocation(
                    "exec_command",
                    ToolPayload::LocalShell(LocalShellPayload::ExecCommand(ExecCommandArgs {
                        command: Some(vec![
                            "sh".to_owned(),
                            "-c".to_owned(),
                            "head -c 2000000 /dev/zero; printf late-stderr-error >&2; exit 7"
                                .to_owned(),
                        ]),
                        workdir: None,
                        timeout_ms: Some(5_000),
                        max_output_tokens: None,
                        yield_time_ms: None,
                        tty: Some(false),
                    })),
                ),
                trace("exec_command"),
            )
            .await
            .expect("bounded output should return a structured result");

        let payload = output.raw_json();
        assert_eq!(payload["exit_code"], 7);
        assert!(
            payload["stderr"]
                .as_str()
                .unwrap()
                .contains("late-stderr-error")
        );
        let stdout = payload
            .get("stdout")
            .and_then(serde_json::Value::as_str)
            .expect("stdout should be present");
        assert!(stdout.len() <= ONE_SHOT_MAX_STREAM_BYTES);
        assert_eq!(
            payload
                .pointer("/truncated/stdout")
                .and_then(serde_json::Value::as_bool),
            Some(true),
            "oversized one-shot stdout must carry truncation metadata: {payload}"
        );
        assert!(
            payload
                .pointer("/output_stats/stdout/bytes_dropped")
                .and_then(serde_json::Value::as_u64)
                .is_some_and(|dropped| dropped > 0)
        );
        assert_eq!(
            payload.pointer("/output_stats/full_output_available"),
            Some(&serde_json::Value::Bool(false))
        );
    }

    #[tokio::test]
    async fn one_shot_durable_source_is_separate_from_preview_and_save_failure_keeps_exit() {
        use crate::events::{ToolDeltaPayload, ToolEventPayload};
        for fail in [false, true] {
            let bus = ToolEventBus::new(8);
            let mut receiver = bus.take_durable_receiver().unwrap();
            let trace = bus.start_trace("source-turn", "source-call", "exec_command");
            let reader = tokio::spawn(async move {
                let mut stdout = String::new();
                let mut stderr = String::new();
                let mut rejected = false;
                while let Some(envelope) = receiver.recv().await {
                    let mut done = false;
                    if let ToolEventPayload::OutputDelta(delta) = &envelope.event.payload {
                        match &delta.delta {
                            ToolDeltaPayload::OutputChunk { stream, text, .. } => {
                                if fail && !rejected {
                                    rejected = true;
                                    envelope.acknowledge(Err("fixture disk failure".into()));
                                    continue;
                                }
                                match stream {
                                    pioneer_protocol::ItemDeltaStream::Stdout => {
                                        stdout.push_str(text)
                                    }
                                    pioneer_protocol::ItemDeltaStream::Stderr => {
                                        stderr.push_str(text)
                                    }
                                    _ => {}
                                }
                            }
                            ToolDeltaPayload::Progress { stage, .. } => {
                                done = stage == "retained_output_log"
                            }
                            _ => {}
                        }
                    }
                    envelope.acknowledge(Ok(()));
                    if done {
                        break;
                    }
                }
                (stdout, stderr)
            });
            let output = UnifiedExecHandler::default()
                .handle(
                    invocation(
                        "exec_command",
                        ToolPayload::LocalShell(LocalShellPayload::ExecCommand(ExecCommandArgs {
                            command: Some(vec![
                                "sh".into(),
                                "-c".into(),
                                "head -c 100000 /dev/zero; printf late-error >&2; exit 7".into(),
                            ]),
                            workdir: None,
                            timeout_ms: Some(5000),
                            max_output_tokens: Some(20),
                            yield_time_ms: None,
                            tty: Some(false),
                        })),
                    ),
                    trace,
                )
                .await
                .unwrap();
            let raw = output.raw_json();
            assert_eq!(raw["exit_code"], 7);
            assert!(!output.success());
            assert!(raw["stdout"].as_str().unwrap().len() < 100000);
            assert!(raw["stderr"].as_str().unwrap().ends_with("late-error"));
            assert_eq!(raw["output_stats"]["full_output_available"], !fail);
            // Even a rejected data chunk may leave an acknowledged incomplete
            // status record. Availability does not imply full output retention.
            assert!(output.retained_output_log());
            let (stdout, stderr) = reader.await.unwrap();
            if !fail {
                assert_eq!(stdout, "\0".repeat(100000));
                assert_eq!(stderr, "late-error");
            }
        }
    }

    #[tokio::test]
    async fn session_poll_sources_reassemble_output_larger_than_the_ring_and_release_owner() {
        use crate::events::{ToolDeltaPayload, ToolEventPayload};
        let mut handler = UnifiedExecHandler::default();
        handler.one_shot_limits = OneShotOutputLimits {
            stream_bytes: 2 * 1024 * 1024,
            total_bytes: 4 * 1024 * 1024,
        };
        let bus = ToolEventBus::new(8);
        let mut receiver = bus.take_durable_receiver().unwrap();
        let reader = tokio::spawn(async move {
            let mut stdout = String::new();
            let mut stderr = String::new();
            while let Some(envelope) = receiver.recv().await {
                if let ToolEventPayload::OutputDelta(delta) = &envelope.event.payload {
                    if let ToolDeltaPayload::OutputChunk { stream, text, .. } = &delta.delta {
                        match stream {
                            pioneer_protocol::ItemDeltaStream::Stdout => stdout.push_str(text),
                            pioneer_protocol::ItemDeltaStream::Stderr => stderr.push_str(text),
                            _ => {}
                        }
                    }
                }
                envelope.acknowledge(Ok(()));
            }
            (stdout, stderr)
        });
        let first = handler
            .handle(
                invocation(
                    "exec_command",
                    ToolPayload::LocalShell(LocalShellPayload::ExecCommand(ExecCommandArgs {
                        command: Some(vec![
                            "sh".into(),
                            "-c".into(),
                            "head -c 700000 /dev/zero; printf late-session-error >&2; exit 9"
                                .into(),
                        ]),
                        workdir: None,
                        timeout_ms: Some(5000),
                        max_output_tokens: Some(100),
                        yield_time_ms: Some(20),
                        tty: Some(true),
                    })),
                ),
                bus.start_trace("session-source", "initial", "exec_command"),
            )
            .await
            .unwrap();
        let mut last = first.raw_json();
        let session_id = last["session_id"].as_u64().unwrap();
        for index in 0..40 {
            if !last["exit_code"].is_null() {
                break;
            }
            let next = handler
                .handle(
                    invocation(
                        "write_stdin",
                        ToolPayload::LocalShell(LocalShellPayload::WriteStdin(WriteStdinArgs {
                            session_id,
                            chars: None,
                            yield_time_ms: Some(50),
                            max_output_tokens: Some(100),
                        })),
                    ),
                    bus.start_trace("session-source", format!("poll-{index}"), "write_stdin"),
                )
                .await
                .unwrap();
            last = next.raw_json();
            assert!(last["stdout"].as_str().unwrap().len() <= 200);
        }
        assert_eq!(last["exit_code"], 9);
        assert!(
            handler
                .sessions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .is_empty()
        );
        bus.close_durable_lane();
        let (stdout, stderr) = reader.await.unwrap();
        assert_eq!(stdout, "\0".repeat(700000));
        assert_eq!(stderr, "late-session-error");
    }

    #[tokio::test]
    async fn staging_frames_preserve_observed_stream_order_and_bound_storage_failures() {
        let limits = OneShotOutputLimits {
            stream_bytes: 1_000_000,
            total_bytes: 1_000_000,
        };
        let mut spool = SessionSpool::new(limits);
        spool.append(0, 7, 7, "out🦀", false).await;
        spool.append(1, 4, 4, "err1", false).await;
        spool.append(0, 4, 4, "out2", false).await;
        let end = spool.end;
        for (stream, expected) in [(0, "out🦀"), (1, "err1"), (0, "out2")] {
            let (actual, raw, text, next) = spool.next_frame(end).await.unwrap();
            assert_eq!(actual, stream);
            assert_eq!(raw, expected.len());
            assert_eq!(text, expected);
            spool.delivered = next;
        }
        assert_eq!(spool.delivered, end);
        let mut failed = SessionSpool::new(limits);
        let readonly = tempfile::NamedTempFile::new().unwrap();
        failed.file = Some(tokio::fs::File::from_std(
            std::fs::File::open(readonly.path()).unwrap(),
        ));
        failed.append(0, 10, 10, "0123456789", false).await;
        assert_eq!(failed.end, 0);
        assert_eq!(failed.seen[0], 10);
        assert!(!failed.writable);
        assert!(failed.error.as_deref().unwrap().contains("write failed"));
        let mut limited = SessionSpool::new(OneShotOutputLimits {
            stream_bytes: 100,
            total_bytes: 100,
        });
        limited
            .append(0, 4200, 4200, &"界".repeat(1400), false)
            .await;
        assert!(limited.end <= 100);
        assert!(limited.error.is_some());
        let (_, raw, text, _) = limited.next_frame(limited.end).await.unwrap();
        assert_eq!(raw, text.len());
        assert!(raw < 100);
        let payload = retained_exec_payload(
            ExecPayloadInput {
                exit_code: Some(7),
                timed_out: false,
                duration_ms: 1,
                stdout: format!("{}late-error🌍", "α".repeat(20000)),
                stderr: "late-error🌍".into(),
                session_id: Some(23),
                command: vec!["fixture".into()],
                max_output_tokens: Some(100),
                force_truncated_stdout: false,
                force_truncated_stderr: false,
            },
            None,
        );
        assert!(payload.stdout.ends_with("late-error🌍"));
        assert!(payload.truncated.stdout);
        assert_eq!(payload.exit_code, Some(7));
        assert_eq!(payload.session_id, Some(23));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn one_shot_reaps_descendant_that_keeps_pipes_open_after_parent_exit() {
        let handler = UnifiedExecHandler::default();
        let run = handler.handle(
            invocation(
                "exec_command",
                ToolPayload::LocalShell(LocalShellPayload::ExecCommand(ExecCommandArgs {
                    command: Some(vec![
                        "sh".to_owned(),
                        "-c".to_owned(),
                        "printf 'parent-finished\\n'; (trap '' TERM; sleep 120) & exit 0"
                            .to_owned(),
                    ]),
                    workdir: None,
                    // Keep the command's own timeout well outside the outer
                    // assertion window. The test must prove cleanup after the
                    // direct child exits, not race that cleanup against the
                    // ordinary command-timeout path under suite load.
                    timeout_ms: Some(60_000),
                    max_output_tokens: None,
                    yield_time_ms: None,
                    tty: Some(false),
                })),
            ),
            trace("exec_command"),
        );
        // A leaked descendant would retain both pipes for 120 seconds. Keep
        // the assertion far below that lifetime while allowing heavily
        // parallel CI suites enough scheduling headroom.
        let output = tokio::time::timeout(Duration::from_secs(20), run)
            .await
            .expect("descendant pipe ownership must have a bounded terminal path")
            .expect("process tree cleanup should produce a result");
        assert_eq!(
            output
                .raw_json()
                .get("stdout")
                .and_then(serde_json::Value::as_str),
            Some("parent-finished\n"),
            "output admitted before the terminal pipe fence must be preserved"
        );
    }

    #[tokio::test]
    async fn exec_command_rejects_missing_command() {
        let handler = UnifiedExecHandler::default();
        let result = handler
            .handle(
                invocation(
                    "exec_command",
                    ToolPayload::LocalShell(LocalShellPayload::ExecCommand(ExecCommandArgs {
                        command: None,
                        workdir: None,
                        timeout_ms: None,
                        max_output_tokens: None,
                        yield_time_ms: None,
                        tty: Some(false),
                    })),
                ),
                trace("exec_command"),
            )
            .await;

        let error = match result {
            Ok(output) => panic!(
                "missing command should be rejected, got output: {}",
                output.raw_text()
            ),
            Err(error) => error,
        };
        assert!(matches!(error, ToolError::InvalidArguments(_)));
        assert!(error.to_string().contains("`command` argv is required"));
    }

    #[tokio::test]
    async fn exec_command_cancellation_terminates_one_shot_process() {
        let handler = UnifiedExecHandler::default();
        let cancellation = tokio_util::sync::CancellationToken::new();
        let mut tool_invocation = invocation(
            "exec_command",
            ToolPayload::LocalShell(LocalShellPayload::ExecCommand(ExecCommandArgs {
                command: Some(vec![
                    "sh".to_owned(),
                    "-c".to_owned(),
                    "sleep 5; echo should-not-run".to_owned(),
                ]),
                workdir: None,
                timeout_ms: None,
                max_output_tokens: None,
                yield_time_ms: None,
                tty: Some(false),
            })),
        );
        tool_invocation.cancellation = cancellation.clone();

        let handle =
            tokio::spawn(
                async move { handler.handle(tool_invocation, trace("exec_command")).await },
            );

        tokio::time::sleep(Duration::from_millis(50)).await;
        cancellation.cancel();

        let result = tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("cancelled command should finish promptly")
            .expect("command task should not panic");

        match result {
            Ok(output) => panic!(
                "cancelled command should not succeed: {}",
                output.raw_text()
            ),
            Err(error) => assert!(matches!(error, ToolError::Cancelled(_))),
        }
    }

    #[tokio::test]
    async fn tty_exec_command_cancellation_removes_live_session() {
        let handler = std::sync::Arc::new(UnifiedExecHandler::default());
        let cancellation = tokio_util::sync::CancellationToken::new();
        let mut tool_invocation = invocation(
            "exec_command",
            ToolPayload::LocalShell(LocalShellPayload::ExecCommand(ExecCommandArgs {
                command: Some(vec![
                    "sh".to_owned(),
                    "-c".to_owned(),
                    "sleep 5; echo should-not-run".to_owned(),
                ]),
                workdir: None,
                timeout_ms: None,
                max_output_tokens: None,
                yield_time_ms: Some(1_000),
                tty: Some(true),
            })),
        );
        tool_invocation.cancellation = cancellation.clone();

        let task_handler = handler.clone();
        let handle = tokio::spawn(async move {
            task_handler
                .handle(tool_invocation, trace("exec_command"))
                .await
        });

        tokio::time::sleep(Duration::from_millis(50)).await;
        cancellation.cancel();

        let result = tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("cancelled tty command should finish promptly")
            .expect("command task should not panic");

        match result {
            Ok(output) => panic!(
                "cancelled tty command should not succeed: {}",
                output.raw_text()
            ),
            Err(error) => assert!(matches!(error, ToolError::Cancelled(_))),
        }
        assert!(
            handler.sessions.lock().unwrap().is_empty(),
            "cancelled tty command should not leave a live session"
        );
    }

    #[tokio::test]
    async fn write_stdin_cleans_up_expired_sessions() {
        let handler = UnifiedExecHandler::default();
        let output = handler
            .handle(
                invocation(
                    "exec_command",
                    ToolPayload::LocalShell(LocalShellPayload::ExecCommand(ExecCommandArgs {
                        command: Some(vec!["sh".to_owned(), "-c".to_owned(), "sleep 2".to_owned()]),
                        workdir: None,
                        timeout_ms: None,
                        max_output_tokens: None,
                        yield_time_ms: Some(10),
                        tty: Some(true),
                    })),
                ),
                trace("exec_command"),
            )
            .await
            .expect("exec command should create session");
        let session_id = parse_session_id(output.raw_text().as_str());

        tokio::time::sleep(Duration::from_millis(SESSION_TTL_MS + 150)).await;

        let result = handler
            .handle(
                invocation(
                    "write_stdin",
                    ToolPayload::LocalShell(LocalShellPayload::WriteStdin(WriteStdinArgs {
                        session_id,
                        chars: Some("ping\n".to_owned()),
                        yield_time_ms: Some(10),
                        max_output_tokens: None,
                    })),
                ),
                trace("write_stdin"),
            )
            .await;

        match result {
            Ok(_) => panic!("expired session must be cleaned before write_stdin"),
            Err(error) => assert!(matches!(error, ToolError::NotFound(_))),
        }
    }

    #[test]
    fn pipefail_prefix_is_applied_for_zsh_like_shells() {
        assert_eq!(
            maybe_prefix_pipefail("echo ok", "zsh"),
            "set -o pipefail; echo ok"
        );
        assert_eq!(
            maybe_prefix_pipefail("echo ok", "/bin/bash"),
            "set -o pipefail; echo ok"
        );
        assert_eq!(maybe_prefix_pipefail("echo ok", "sh"), "echo ok");
    }

    #[test]
    fn pipefail_prefix_is_applied_for_command_argv_shell_invocations() {
        let rewritten = maybe_prefix_pipefail_for_argv(&[
            "zsh".to_owned(),
            "-lc".to_owned(),
            "echo ok | cat".to_owned(),
        ]);
        assert_eq!(
            rewritten,
            vec![
                "zsh".to_owned(),
                "-lc".to_owned(),
                "set -o pipefail; echo ok | cat".to_owned(),
            ]
        );
    }
}

#[cfg(all(test, any(unix, windows)))]
mod exit_observation_tests {
    use super::*;
    #[test]
    fn first_shell_status_survives_cleanup_cancellation_drain_and_commit_errors() {
        let old = pioneer_observability::telemetry_enabled();
        pioneer_observability::set_telemetry_enabled(true);
        for (index, source) in [
            "finished_session",
            "expired_session",
            "one_shot_cancel",
            "one_shot_reader",
            "one_shot_commit",
        ]
        .into_iter()
        .enumerate()
        {
            let success = index % 2 == 0;
            #[cfg(unix)]
            let status = {
                use std::os::unix::process::ExitStatusExt;
                ExitStatus::from_raw(if success { 0 } else { 9 << 8 })
            };
            #[cfg(windows)]
            let status = {
                use std::os::windows::process::ExitStatusExt;
                ExitStatus::from_raw(if success { 0 } else { 9 })
            };
            let id = 742100 + index as u64;
            let mut observation = pioneer_observability::resources::ChildRegistration::register(
                Some(std::process::id()),
                pioneer_observability::resources::ChildRole::Shell,
                Some(id),
            );
            observe_shell_status(&mut observation, Some(status)); // actual poll/termination/one-shot handoff seam
            let snapshot = pioneer_observability::resources::resource_snapshot().unwrap();
            let child = snapshot
                .children
                .iter()
                .find(|c| c.owner_generation == Some(id))
                .unwrap();
            assert!(
                child.exited_monotonic_ms.is_some(),
                "must end before {source}"
            );
            let token = child.work.unwrap().token;
            let _later_error: Result<(), ToolError> = Err(ToolError::execution_failed(source));
            observe_shell_status(&mut observation, Some(status)); // later cached status is idempotent
            drop(observation);
            let snapshot = pioneer_observability::resources::resource_snapshot().unwrap();
            let child = snapshot
                .children
                .iter()
                .find(|c| c.owner_generation == Some(id))
                .unwrap();
            assert_eq!(
                child.outcome,
                if success {
                    "exited_success"
                } else {
                    "exited_failure"
                }
            );
            assert!(child.ownership_ended_monotonic_ms.is_some());
            let live = pioneer_observability::live::snapshot().unwrap();
            assert!(!live.active.iter().any(|w| w.context.token == token));
            assert_eq!(live.journal.iter().filter(|r| matches!(&r.payload, pioneer_observability::live::JournalPayload::Work(w) if w.context.token == token && matches!(w.state, pioneer_observability::live::WorkState::Terminal(_)))).count(), 1);
        }
        let mut unknown = pioneer_observability::resources::ChildRegistration::register(
            Some(std::process::id()),
            pioneer_observability::resources::ChildRole::Shell,
            Some(742199),
        );
        observe_shell_status(&mut unknown, None); // kill unit result / failed wait supplies no status
        drop(unknown);
        let snapshot = pioneer_observability::resources::resource_snapshot().unwrap();
        let child = snapshot
            .children
            .iter()
            .find(|c| c.owner_generation == Some(742199))
            .unwrap();
        assert_eq!(child.outcome, "owner_dropped_exit_unknown");
        assert!(child.exited_monotonic_ms.is_none());
        pioneer_observability::set_telemetry_enabled(old);
    }
}
