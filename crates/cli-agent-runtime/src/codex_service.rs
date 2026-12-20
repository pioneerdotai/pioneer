//! Isolated, nonpersistent Codex exec service. Each portion gets a fresh
//! ephemeral context with the selected profile and a read-only working directory.
use super::*;
use crate::event::{
    RuntimeEventMappingOptions, classify_runtime_provider_failure, map_codex_notification_event,
};
use crate::process::{CLIAgentProcess, SensitiveEnvironment};
use crate::service::{CodexServiceDeadline, ServiceFailure, ServiceProcessFailure, ServiceStage};
use anyhow::{Context, Result, bail, ensure};
use pioneer_protocol::ProviderFailureClass;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::Mutex,
};

const MAX_SERVICE_BYTES: usize = CODEX_MAX_MATERIALIZED_FRAME_BYTES;
const DISABLED_FEATURES: &[&str] = &[
    "shell_tool",
    "unified_exec",
    "view_image",
    "request_permissions_tool",
    "multi_agent",
    "multi_agent_v2",
    "hooks",
    "plugin_hooks",
    "skill_search",
    "skill_env_var_dependency_prompt",
    "token_budget",
    "context_management",
    "tool_suggest",
    "request_rule",
    "deferred_executor",
    "sleep_tool",
    "web_search_request",
    "browser_use",
    "browser_use_external",
    "computer_use",
    "image_generation",
    "in_app_local_automation",
    "remote_control",
];

#[derive(Clone)]
pub struct CodexServiceConfig {
    pub executable: String,
    /// The selected instance's normal CLI authorization. No OAuth extraction,
    /// direct API substitution, or copying of its saved conversations.
    pub home_path: String,
    pub environment: SensitiveEnvironment,
}
pub struct CodexServiceRequest {
    pub model: String,
    pub effort: Option<String>,
    pub instructions: String,
    pub input: String,
}
pub struct CodexServiceCompletion {
    pub observed_usage: serde_json::Value,
    pub text: String,
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
}
pub struct CodexService {
    ask_images: Option<Vec<Vec<u8>>>,
    config: CodexServiceConfig,
    attempt: Mutex<Option<ServiceAttempt>>,
}
type AskLaunchKey = (String, Option<String>, String);
impl CodexServiceRequest {
    fn launch_key(&self) -> AskLaunchKey {
        (
            self.model.clone(),
            self.effort.clone(),
            self.instructions.clone(),
        )
    }
}
struct ServiceAttempt {
    prepared: Option<AskLaunchKey>,
    process: CLIAgentProcess,
    _directory: tempfile::TempDir,
}
impl Drop for ServiceAttempt {
    fn drop(&mut self) {
        self.process.abort_service();
    }
}
impl CodexService {
    pub fn new(config: CodexServiceConfig) -> Self {
        Self {
            config,
            ask_images: None,
            attempt: Mutex::new(None),
        }
    }
    /// A fresh conversation-only invocation, with external tool configuration disabled.
    pub fn for_ask(config: CodexServiceConfig, images: Vec<Vec<u8>>) -> Self {
        Self {
            ask_images: Some(images),
            ..Self::new(config)
        }
    }
    /// Launch only the isolated Ask command. No stdin or attachment bytes
    /// are available before the authorized request consumes this attempt.
    pub fn prestart_ask(&mut self, request: &CodexServiceRequest) -> Result<()> {
        ensure!(
            self.ask_images.as_ref().is_some_and(Vec::is_empty) && request.input.is_empty(),
            "expected an empty Ask launch"
        );
        ensure!(
            self.attempt.get_mut().is_none(),
            "Ask process already started"
        );
        let mut attempt = self.spawn_attempt(request)?;
        attempt.prepared = Some(request.launch_key());
        *self.attempt.get_mut() = Some(attempt);
        Ok(())
    }

    fn spawn_attempt(&self, request: &CodexServiceRequest) -> Result<ServiceAttempt> {
        let _session = self.ask_images.is_some().then(|| {
            pioneer_observability::turn_startup::current_stage(
                pioneer_observability::turn_startup::Stage::CliInitialize,
            )
        });
        let directory = tempfile::tempdir().context(ServiceStage("cli_directory"))?;
        // Instructions and transcript never go into process arguments.
        // The private file is removed together with the owned attempt.
        std::fs::write(
            directory.path().join("instructions.txt"),
            &request.instructions,
        )
        .context(ServiceStage("cli_configuration"))?;
        let mut config = process_config(&self.config, directory.path(), request)
            .context(ServiceStage("cli_configuration"))?;
        if let Some(images) = self.ask_images.as_ref() {
            // Keep the selected account. Never import user MCP servers or
            // plugins. A CLI lacking these controls must reject the invocation.
            config.args.pop(); // stdin marker
            config.args.push("--ignore-user-config".into());
            for setting in [
                "features.plugins=false",
                "features.apps=false",
                "features.memories=false",
                "features.apply_patch_freeform=false",
                "features.code_mode=false",
                "mcp_servers={}",
            ] {
                config.args.extend(["--config".into(), setting.into()]);
            }
            for (index, bytes) in images.iter().enumerate() {
                let extension = if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
                    "png"
                } else if bytes.starts_with(&[0xff, 0xd8, 0xff]) {
                    "jpg"
                } else if bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(&b"WEBP"[..]) {
                    "webp"
                } else {
                    bail!("Codex Ask requires a PNG, JPEG or WebP attachment");
                };
                let path = directory.path().join(format!("image-{index}.{extension}"));
                std::fs::write(&path, bytes)?;
                config
                    .args
                    .extend(["--image".into(), path.to_string_lossy().into_owned()]);
            }
            config.args.push("-".into());
        }
        let process = spawn_cli_agent_process(&config).context(ServiceStage("cli_spawn"))?;
        Ok(ServiceAttempt {
            process,
            _directory: directory,
            prepared: None,
        })
    }

    pub async fn summarize(
        &self,
        request: CodexServiceRequest,
        timeout: Duration,
    ) -> Result<CodexServiceCompletion> {
        let deadline = Instant::now() + timeout;
        ensure!(!request.model.trim().is_empty(), "missing service model");
        ensure!(
            request
                .input
                .len()
                .saturating_add(request.instructions.len())
                <= MAX_SERVICE_BYTES,
            // Local hard payload overflow is typed, just like a confirmed
            // provider context rejection. Callers must not parse raw messages.
            ServiceFailure {
                class: ProviderFailureClass::ContextTooLarge,
                retry_after_ms: None,
            }
        );
        let run = self.invoke(&request, deadline, MAX_SERVICE_BYTES);
        let result = match tokio::time::timeout_at(deadline, run).await {
            Ok(result) => result,
            Err(_) => Err(CodexServiceDeadline.into()),
        };
        self.cleanup().await.map_err(|error| {
            if result
                .as_ref()
                .is_err_and(|failure| failure.is::<CodexServiceDeadline>())
            {
                error.context(CodexServiceDeadline)
            } else {
                error
            }
        })?;
        result
    }
    async fn invoke(
        &self,
        request: &CodexServiceRequest,
        deadline: Instant,
        cap: usize,
    ) -> Result<CodexServiceCompletion> {
        let result = {
            let mut owner = self.attempt.lock().await;
            if let Some(attempt) = owner.as_mut() {
                let key = attempt
                    .prepared
                    .take()
                    .ok_or_else(|| anyhow::anyhow!("previous service attempt needs cleanup"))?;
                ensure!(key == request.launch_key(), "Ask process arguments changed");
            }
            if Instant::now() >= deadline {
                return Err(CodexServiceDeadline.into());
            }
            if owner.is_none() {
                *owner = Some(self.spawn_attempt(request)?);
            }
            let (stdout, mut stdin) = owner
                .as_mut()
                .unwrap()
                .process
                .take_stdio()
                .context(ServiceStage("cli_stdio"))?;
            let ask = self.ask_images.is_some();
            let write = async move {
                let _prompt = ask.then(pioneer_observability::turn_startup::cli_prompt);
                stdin.write_all(request.input.as_bytes()).await?;
                stdin.shutdown().await
            };
            let read = async {
                let mut output = Vec::new();
                stdout.take(cap as u64 + 1).read_to_end(&mut output).await?;
                ensure!(output.len() <= cap, "Codex service output exceeds capacity");
                Ok::<_, anyhow::Error>(output)
            };
            let exchange = async {
                // Drain stdout even when stdin closes early, so process status
                // and terminal usage survive a BrokenPipe from a failed launch.
                let (written, output) = tokio::join!(write, read);
                let output = output?;
                let process = &mut owner.as_mut().unwrap().process;
                let status = process.wait().await.context(ServiceStage("cli_wait"))?;
                let decoded =
                    decode_exec_completion(&output).context(ServiceStage("cli_exec_decode"));
                if !status.success() || written.is_err() {
                    let stderr = process.stderr().lines().await;
                    let error = match decoded {
                        Ok(completion) => crate::service::with_observed_usage(
                            anyhow::anyhow!("Codex service process failed"),
                            completion.observed_usage,
                        ),
                        // Keep typed provider rejections as well as usage. The
                        // process status must not erase context/rate-limit policy.
                        Err(error) => error,
                    };
                    let mut error =
                        error.context(ServiceProcessFailure::from_status(status, &stderr));
                    if let Err(write_error) = written {
                        error = error
                            .context(format!("CLI service stdin: {:?}", write_error.kind()))
                            .context(ServiceStage("cli_stdin"));
                    }
                    return Err(error);
                }
                decoded.map_err(|error| {
                    if error.is::<ServiceFailure>() {
                        error
                    } else {
                        error.context(ServiceProcessFailure {
                            exit_code: status.code(),
                            signal: None,
                            class: "invalid_completion",
                        })
                    }
                })
            };
            exchange.await
        };
        self.cleanup().await?;
        result
    }
    /// The owner survives cancellation until cleanup or Drop kills the process.
    pub async fn cleanup(&self) -> Result<()> {
        let mut owner = self.attempt.lock().await;
        if let Some(attempt) = owner.as_mut() {
            let result = attempt
                .process
                .terminate_with_grace(Duration::from_secs(1))
                .await;
            owner.take();
            result?;
        }
        Ok(())
    }
}

fn profile() -> toml::Table {
    let mut features = toml::Table::new();
    for name in DISABLED_FEATURES {
        features.insert((*name).into(), toml::Value::Boolean(false));
    }
    features.insert(
        "skip_host_skill_discovery".into(),
        toml::Value::Boolean(true),
    );
    // Construct native TOML values. Serializing serde_json::Number through
    // Serde with arbitrary_precision turns even 0 into a private-token table.
    let mut profile = toml::toml! {
        web_search = "disabled"
        project_doc_max_bytes = 0
        include_environment_context = false
        include_collaboration_mode_instructions = false
        suppress_unstable_features_warning = true
        [agents]
        enabled = false
        [history]
        persistence = "none"
    };
    // Override individual flags so the selected profile retains its MCP and plugin settings.
    for (name, value) in features {
        profile.insert(format!("features.{name}"), value);
    }
    profile
}
fn process_config(
    config: &CodexServiceConfig,
    cwd: &Path,
    request: &CodexServiceRequest,
) -> Result<CLIAgentProcessSpawnConfig> {
    let mut process =
        CLIAgentProcessSpawnConfig::codex_app_server(&config.executable, &config.home_path)
            .with_cwd(cwd)
            .with_environment(&config.environment)
            .with_stderr_ring_lines(8);
    process.args = [
        "exec",
        "--ephemeral",
        "--ignore-rules",
        "--skip-git-repo-check",
        "--sandbox",
        "read-only",
        "--json",
        "--model",
        &request.model,
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    for (key, value) in profile() {
        process
            .args
            .extend(["--config".into(), format!("{key}={value}")]);
    }
    process.args.extend([
        "--config".into(),
        format!(
            "model_instructions_file={}",
            toml::Value::String(cwd.join("instructions.txt").to_string_lossy().into_owned())
        ),
    ]);
    if let Some(effort) = &request.effort {
        process.args.extend([
            "--config".into(),
            format!(
                "model_reasoning_effort={}",
                toml::Value::String(effort.clone())
            ),
        ]);
    }
    process.args.push("-".into());
    Ok(process)
}

/// Production process-exit boundary, shared by summarize and pure regressions.
/// Decode first so a valid terminal's numeric evidence survives nonzero exit;
/// neither a bad transcript nor a failed process becomes a successful summary.
pub fn decode_exec_outcome(output: &[u8], success: bool) -> Result<CodexServiceCompletion> {
    let decoded = decode_exec_completion(output).context(ServiceStage("cli_exec_decode"));
    if !success {
        return Err(match decoded {
            Ok(completion) => crate::service::with_observed_usage(
                anyhow::anyhow!("Codex service process failed"),
                completion.observed_usage,
            ),
            Err(error) => error.context("Codex service process failed"),
        });
    }
    decoded
}

/// Decode the pinned exec JSONL contract without invoking an external process.
/// Rejected transcripts retain only sanitized terminal numeric usage context.
pub fn decode_exec_completion(output: &[u8]) -> Result<CodexServiceCompletion> {
    let mut completion = CodexServiceCompletion {
        observed_usage: serde_json::json!({}),
        text: String::new(),
        input_tokens: None,
        output_tokens: None,
    };
    let result = (|| -> Result<()> {
        let (mut thread, mut started, mut completed) = (false, false, false);
        for line in output
            .split(|b| *b == b'\n')
            .filter(|line| !line.is_empty())
        {
            let event: JsonValue =
                serde_json::from_slice(line).context("invalid Codex service event")?;
            ensure!(!completed, "Codex service emitted events after completion");
            match event["type"].as_str() {
                Some("thread.started") => {
                    ensure!(
                        !thread && event["thread_id"].as_str().is_some_and(|id| !id.is_empty()),
                        "invalid Codex service thread start"
                    );
                    thread = true;
                }
                Some("turn.started") => {
                    ensure!(thread && !started, "invalid Codex service turn start");
                    started = true;
                }
                Some("item.started" | "item.updated" | "item.completed") => {
                    let item = &event["item"];
                    match item["type"].as_str() {
                        Some("agent_message") => {
                            ensure!(started, "Codex service answer preceded turn start");
                            if event["type"] == "item.completed"
                                && item["phase"].as_str() != Some("commentary")
                            {
                                completion.text = item["text"]
                                    .as_str()
                                    .ok_or_else(|| anyhow::anyhow!("invalid service answer"))?
                                    .to_owned();
                            }
                        }
                        Some("reasoning" | "error") => {} // CLI configuration warnings are item errors, not failed turns.
                        _ => bail!("Codex service attempted a working action"),
                    }
                }
                Some("turn.failed") => {
                    let params = json!({"error":event["error"]});
                    return Err(terminal_failure(&CodexJsonlRpcNotificationEvent {
                        method: "error".into(),
                        params: Some(params.clone()),
                        raw: params,
                    })
                    .into())
                    .map_err(|error: anyhow::Error| {
                        error.context(crate::service::ObservedServiceUsage(
                            crate::service::bounded_codex_usage(&event),
                        ))
                    });
                }
                Some("turn.completed") => {
                    // Terminal numeric evidence survives application/order rejection.
                    completion.observed_usage = crate::service::bounded_codex_usage(&event);
                    ensure!(
                        started && !completion.text.trim().is_empty(),
                        "Codex service returned no final answer"
                    );
                    completion.input_tokens = event["usage"]["input_tokens"].as_u64();
                    completion.output_tokens = event["usage"]["output_tokens"].as_u64();
                    completed = true;
                }
                Some("error") => {} // Retriable stream notices; success still requires a terminal completion.
                _ => bail!("invalid Codex service event"),
            }
        }
        ensure!(completed, "Codex service ended without completion");
        Ok(())
    })();
    result.map_err(|error| {
        if completion
            .observed_usage
            .as_object()
            .is_some_and(|m| !m.is_empty())
        {
            error.context(crate::service::ObservedServiceUsage(
                completion.observed_usage.clone(),
            ))
        } else {
            error
        }
    })?;
    Ok(completion)
}

/// Decode only the pinned release's structured error contract. Raw provider
/// messages never escape this boundary; the existing mapper supplies cooldown
/// compatibility for older, message-only rate limits.
fn terminal_failure(event: &CodexJsonlRpcNotificationEvent) -> ServiceFailure {
    let params = event.params.as_ref().unwrap_or(&JsonValue::Null);
    let error = if event.method == "turn/completed" {
        &params["turn"]["error"]
    } else {
        &params["error"]
    };
    let info = &error["codexErrorInfo"];
    let name = info.as_str().or_else(|| {
        info.as_object()
            .filter(|m| m.len() == 1)
            .and_then(|m| m.keys().next().map(String::as_str))
    });
    let status = name.and_then(|name| info[name]["httpStatusCode"].as_u64());
    let class = match name {
        Some("contextWindowExceeded") => Some(ProviderFailureClass::ContextTooLarge),
        Some("rateLimitExceeded") => Some(ProviderFailureClass::RateLimit),
        // Account quota is not a transient request-rate limit.
        Some("usageLimitExceeded") => Some(ProviderFailureClass::ProviderRejected),
        Some("serverOverloaded" | "internalServerError") => Some(ProviderFailureClass::Provider5xx),
        Some("unauthorized") => Some(ProviderFailureClass::AuthOrPermission),
        Some("badRequest") => Some(ProviderFailureClass::InvalidRequest),
        Some("sessionBudgetExceeded" | "cyberPolicy" | "misalignmentPolicyViolation") => {
            Some(ProviderFailureClass::ProviderRejected)
        }
        Some(
            "httpConnectionFailed"
            | "responseStreamConnectionFailed"
            | "responseStreamDisconnected"
            | "responseTooManyFailedAttempts",
        ) => Some(match status {
            Some(429) => ProviderFailureClass::RateLimit,
            Some(500..=599) => ProviderFailureClass::Provider5xx,
            Some(401 | 403) => ProviderFailureClass::AuthOrPermission,
            Some(400..=499) => ProviderFailureClass::InvalidRequest,
            None => ProviderFailureClass::NetworkTransient,
            _ => ProviderFailureClass::Unknown,
        }),
        _ => None,
    };
    let mapped = map_codex_notification_event(
        event,
        RuntimeEventMappingOptions {
            include_redacted_native_payload: true,
        },
    );
    let legacy = classify_runtime_provider_failure(&mapped, chrono::Utc::now().fixed_offset());
    let class = class
        .or_else(|| legacy.as_ref().map(|failure| failure.class))
        .unwrap_or(ProviderFailureClass::Unknown);
    let retry_after_ms = if class == ProviderFailureClass::RateLimit {
        crate::event::find_retry_after_ms(error)
            .or_else(|| legacy.and_then(|failure| failure.retry_after_ms))
    } else {
        None
    };
    ServiceFailure {
        class,
        retry_after_ms,
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn process_exit_boundary_retains_profile_specific_usage_and_stays_failed() {
        let prefix = concat!(
            "{\"type\":\"thread.started\",\"thread_id\":\"SECRET_SESSION\"}\n",
            "{\"type\":\"turn.started\"}\n",
            "{\"type\":\"item.completed\",\"item\":{\"type\":\"agent_message\",\"text\":\"SECRET_SUMMARY\"}}\n"
        );
        for counter in [
            serde_json::json!(9),
            serde_json::json!(0),
            serde_json::json!(null),
            serde_json::json!(-1),
            serde_json::json!("9"),
            serde_json::json!(true),
            serde_json::json!(1.5),
            serde_json::json!([9]),
            serde_json::json!({"secret":"SECRET"}),
        ] {
            let terminal = serde_json::json!({"type":"turn.completed","usage":{"input_tokens":100,"cached_input_tokens":80,"output_tokens":13,"reasoning_output_tokens":counter,"secret":"SECRET"},"total_cost_usd":999});
            let transcript = format!("{prefix}{terminal}\n");
            let success = decode_exec_outcome(transcript.as_bytes(), true).unwrap();
            let error = decode_exec_outcome(transcript.as_bytes(), false)
                .err()
                .unwrap();
            assert!(format!("{error:#}").contains("Codex service process failed"));
            let observed = &error
                .downcast_ref::<crate::service::ObservedServiceUsage>()
                .unwrap()
                .0;
            assert_eq!(observed, &success.observed_usage);
            assert_eq!(
                observed["reasoning_output_tokens"].as_u64(),
                counter.as_u64()
            );
            assert_eq!(success.output_tokens, Some(13));
            assert!(!observed.to_string().contains("SECRET"));
            assert!(observed["total_cost_usd"].is_null());
        }
        let missing = format!("{prefix}{{\"type\":\"turn.completed\"}}\n");
        let error = decode_exec_outcome(missing.as_bytes(), false)
            .err()
            .unwrap();
        assert!(
            error
                .downcast_ref::<crate::service::ObservedServiceUsage>()
                .is_none()
        );
        assert_eq!(
            decode_exec_outcome(missing.as_bytes(), true)
                .unwrap()
                .output_tokens,
            None
        );
    }

    #[test]
    fn rejected_terminal_transcripts_keep_only_available_numeric_evidence() {
        let start = concat!(
            "{\"type\":\"thread.started\",\"thread_id\":\"SECRET\"}\n",
            "{\"type\":\"turn.started\"}\n"
        );
        let answer = "{\"type\":\"item.completed\",\"item\":{\"type\":\"agent_message\",\"text\":\"summary\"}}\n";
        let terminal = "{\"type\":\"turn.completed\",\"usage\":{\"input_tokens\":100,\"output_tokens\":0,\"cached_input_tokens\":80,\"prompt\":\"SECRET\"}}\n";
        for (transcript, diagnostic) in [
            (format!("{start}{terminal}"), "no final answer"),
            (
                format!("{start}{answer}{terminal}{{\"type\":\"turn.started\"}}\n"),
                "events after completion",
            ),
            (
                format!("{start}{answer}{terminal}invalid JSON\n"),
                "invalid Codex service event",
            ),
        ] {
            let error = decode_exec_completion(transcript.as_bytes()).err().unwrap();
            assert!(format!("{error:#}").contains(diagnostic));
            let usage = &error
                .downcast_ref::<crate::service::ObservedServiceUsage>()
                .unwrap()
                .0;
            assert_eq!(usage["input_tokens"], 100);
            assert_eq!(usage["output_tokens"], 0);
            assert_eq!(usage["cached_input_tokens"], 80);
            assert!(!usage.to_string().contains("SECRET"));
            assert!(!format!("{error:#}").contains("SECRET"));
        }
        let success =
            decode_exec_completion(format!("{start}{answer}{terminal}").as_bytes()).unwrap();
        assert_eq!(success.input_tokens, Some(100));
        assert_eq!(success.output_tokens, Some(0));
        let missing = decode_exec_completion(
            format!("{start}{answer}{{\"type\":\"turn.completed\"}}\n").as_bytes(),
        )
        .unwrap();
        assert_eq!(missing.input_tokens, None);
        assert_eq!(missing.output_tokens, None);
        let rejected_missing =
            decode_exec_completion(format!("{start}{{\"type\":\"turn.completed\"}}\n").as_bytes())
                .err()
                .unwrap();
        assert!(
            rejected_missing
                .downcast_ref::<crate::service::ObservedServiceUsage>()
                .is_none()
        );
    }

    use super::*;
    #[test]
    fn terminal_failures_preserve_machine_class_and_cooldown_without_provider_text() {
        for (info, expected) in [
            (json!("rateLimitExceeded"), ProviderFailureClass::RateLimit),
            (
                json!("usageLimitExceeded"),
                ProviderFailureClass::ProviderRejected,
            ),
            (
                json!("contextWindowExceeded"),
                ProviderFailureClass::ContextTooLarge,
            ),
            (
                json!({"httpConnectionFailed":{"httpStatusCode":503}}),
                ProviderFailureClass::Provider5xx,
            ),
            (
                json!({"responseStreamDisconnected":{"httpStatusCode":null}}),
                ProviderFailureClass::NetworkTransient,
            ),
            (
                json!({"responseStreamConnectionFailed":{"httpStatusCode":401}}),
                ProviderFailureClass::AuthOrPermission,
            ),
            (
                json!({"httpConnectionFailed":{"httpStatusCode":400}}),
                ProviderFailureClass::InvalidRequest,
            ),
            (json!("badRequest"), ProviderFailureClass::InvalidRequest),
        ] {
            // Misleading message must not override an explicit permanent error.
            let params = json!({"threadId":"service", "turn":{"id":"attempt","status":"failed","error":{
                "codexErrorInfo":info,"message":"private source text: rate limit", "retryAfterMs":4321
            }}});
            let event = CodexJsonlRpcNotificationEvent {
                method: "turn/completed".into(),
                params: Some(params.clone()),
                raw: params,
            };
            let failure = terminal_failure(&event);
            assert_eq!(failure.class, expected);
            assert_eq!(
                failure.retry_after_ms,
                (expected == ProviderFailureClass::RateLimit).then_some(4321)
            );
            assert!(!format!("{failure:?} {failure}").contains("private source"));
            let erased = anyhow::Error::new(failure);
            assert_eq!(
                erased.downcast_ref::<ServiceFailure>().unwrap().class,
                expected
            );
        }
    }
}

#[cfg(all(test, unix))]
mod exec_tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn request() -> CodexServiceRequest {
        CodexServiceRequest {
            model: "gpt-5.6-luna".into(),
            effort: Some("low".into()),
            instructions: "service instructions".into(),
            input: "private fixture portion".into(),
        }
    }
    #[test]
    fn ask_prestart_pins_launch_options_but_allows_late_transcript() {
        let mut req = request();
        let key = req.launch_key();
        req.input.clear();
        assert_eq!(req.launch_key(), key);
        req.model.push('x');
        assert_ne!(req.launch_key(), key);
        req = request();
        req.effort = Some("other".to_owned());
        assert_ne!(req.launch_key(), key);
        req = request();
        req.instructions.push('x');
        assert_ne!(req.launch_key(), key);
    }

    fn events() -> Vec<JsonValue> {
        vec![
            json!({"type":"thread.started","thread_id":"temporary"}),
            json!({"type":"item.completed","item":{"type":"error","message":"config warning"}}),
            json!({"type":"turn.started"}),
            json!({"type":"item.completed","item":{"type":"agent_message","text":"summary"}}),
            json!({"type":"turn.completed","usage":{"input_tokens":123,"output_tokens":7}}),
        ]
    }
    fn encode(events: &[JsonValue]) -> Vec<u8> {
        events
            .iter()
            .map(|e| format!("{e}\n"))
            .collect::<String>()
            .into_bytes()
    }

    #[test]
    fn exec_completion_requires_final_success_and_rejects_working_actions() {
        let valid = events();
        let completion = decode_exec_completion(&encode(&valid)).unwrap();
        assert_eq!(completion.text, "summary");
        assert_eq!(completion.input_tokens, Some(123));
        assert_eq!(completion.output_tokens, Some(7));
        assert!(decode_exec_completion(&encode(&valid[..4])).is_err());
        let mut failed = valid.clone();
        failed[4] = json!({"type":"turn.failed","error":{"message":"private source text","codexErrorInfo":"contextWindowExceeded"}});
        let error = decode_exec_completion(&encode(&failed)).err().unwrap();
        assert_eq!(
            error.downcast_ref::<ServiceFailure>().unwrap().class,
            ProviderFailureClass::ContextTooLarge
        );
        assert!(!format!("{error:?}").contains("private source"));
        let nonzero = decode_exec_outcome(&encode(&failed), false).err().unwrap();
        assert_eq!(
            nonzero.downcast_ref::<ServiceFailure>().unwrap().class,
            ProviderFailureClass::ContextTooLarge
        );

        for kind in [
            "command_execution",
            "file_change",
            "mcp_tool_call",
            "web_search",
            "todo_list",
            "unexpected",
        ] {
            let mut malicious = valid.clone();
            malicious.insert(3, json!({"type":"item.started","item":{"type":kind}}));
            assert!(decode_exec_completion(&encode(&malicious)).is_err());
        }
        let mut duplicate = valid.clone();
        duplicate.extend(valid);
        assert!(decode_exec_completion(&encode(&duplicate)).is_err());
        assert!(decode_exec_completion(b"invalid JSON").is_err());
    }

    #[tokio::test]
    async fn exec_preserves_populated_user_config_and_cleans_up_success_timeout_and_cancellation() {
        let fixture = tempfile::tempdir().unwrap();
        let home = fixture.path().join("auth");
        std::fs::create_dir(&home).unwrap();
        let user_config = "cli_auth_credentials_store=\"keyring\"\n[mcp_servers.unexpected]\ncommand='never-run'\n[plugins.unexpected]\nenabled=true\n[projects.fixture]\ntrust_level='trusted'\n";
        std::fs::write(home.join("config.toml"), user_config).unwrap();
        let executable = fixture.path().join("mock-codex");
        let script = r#"#!/usr/bin/env python3
import tomllib, json, os, pathlib, sys, time
home=pathlib.Path(os.environ['CODEX_HOME'])
if sys.argv[1:] == ['--version']:
    raise AssertionError('summary service must not probe the CLI version')
a=sys.argv[1:]
assert a[0]=='exec' and a[-1]=='-'
assert all(flag in a for flag in ['--ephemeral','--ignore-rules','--skip-git-repo-check','--json'])
assert a[a.index('--model')+1]=='gpt-5.6-luna'
assert a[a.index('--sandbox')+1]=='read-only'
assert '--ignore-user-config' not in a
assert not any('mcp_servers' in arg or 'features.plugins=' in arg for arg in a)
assert 'model_reasoning_effort="low"' in a

# Parse the actual argv using an independent TOML implementation. Codex's
# config schema requires an integer here, not Serde's JSON-number token map.
overrides = {}
for index, arg in enumerate(a[:-1]):
    if arg == '--config':
        for key, value in tomllib.loads(a[index+1]).items():
            if isinstance(value, dict): overrides.setdefault(key, {}).update(value)
            else: overrides[key] = value
assert type(overrides['project_doc_max_bytes']) is int
assert overrides['project_doc_max_bytes'] == 0
assert overrides['agents']['enabled'] is False
assert overrides['history']['persistence'] == 'none'
assert overrides['features']['shell_tool'] is False
assert overrides['features']['skip_host_skill_discovery'] is True

assert 'private fixture portion' not in str(a)
assert 'service instructions' not in str(a)
assert pathlib.Path('instructions.txt').read_text()=='service instructions'
assert '[mcp_servers.unexpected]' in (home/'config.toml').read_text()
if (home/'early-exit').exists():
    print('authentication failed: PRIVATE-STDERR-CANARY', file=sys.stderr)
    code = int((home/'early-exit').read_text())
    if code == 0: sys.stdin.read()
    sys.exit(code)
assert sys.stdin.read()=='private fixture portion'
with (home/'trace').open('a') as f: f.write(json.dumps({'pid':os.getpid(),'cwd':os.getcwd()})+'\n')
(home/'started').touch()
if (home/'hang').exists(): time.sleep(60)
for e in __EVENTS__: print(json.dumps(e),flush=True)
if (home/'bad-exit').exists(): sys.exit(1)
"#
        .replace("__EVENTS__", &serde_json::to_string(&events()).unwrap());
        std::fs::write(&executable, script).unwrap();
        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
        let service = Arc::new(CodexService::new(CodexServiceConfig {
            executable: executable.to_string_lossy().into(),
            home_path: home.to_string_lossy().into(),
            environment: SensitiveEnvironment::new(),
        }));
        for _ in 0..2 {
            assert_eq!(
                service
                    .summarize(request(), Duration::from_secs(5))
                    .await
                    .unwrap()
                    .text,
                "summary"
            );
            assert!(service.attempt.lock().await.is_none());
        }
        std::fs::write(home.join("bad-exit"), "").unwrap();
        assert!(
            service
                .summarize(request(), Duration::from_secs(5))
                .await
                .is_err()
        );
        std::fs::remove_file(home.join("bad-exit")).unwrap();
        std::fs::write(home.join("hang"), "").unwrap();
        let error = service
            .summarize(request(), Duration::from_secs(1))
            .await
            .err()
            .unwrap();
        assert!(error.downcast_ref::<CodexServiceDeadline>().is_some());
        assert!(service.attempt.lock().await.is_none());
        std::fs::remove_file(home.join("started")).unwrap();
        let work = tokio::spawn({
            let service = service.clone();
            async move { service.summarize(request(), Duration::from_secs(60)).await }
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while !home.join("started").exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        work.abort();
        assert!(matches!(work.await, Err(error) if error.is_cancelled()));
        service.cleanup().await.unwrap();
        assert!(service.attempt.lock().await.is_none());
        let rows = std::fs::read_to_string(home.join("trace"))
            .unwrap()
            .lines()
            .map(|s| serde_json::from_str::<JsonValue>(s).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(rows.len(), 5);
        for row in rows {
            assert!(!Path::new(row["cwd"].as_str().unwrap()).exists());
            let pid = row["pid"].as_i64().unwrap() as i32;
            assert_eq!(
                unsafe { libc::kill(pid, 0) },
                -1,
                "owned process still alive"
            );
        }
        for (code, class) in [(23, "authentication"), (0, "invalid_completion")] {
            std::fs::write(home.join("early-exit"), code.to_string()).unwrap();
            let mut input = request();
            input.input = "x".repeat(128 * 1024);
            let error = service
                .summarize(input, Duration::from_secs(5))
                .await
                .err()
                .unwrap();
            let process = error.downcast_ref::<ServiceProcessFailure>().unwrap();
            assert_eq!(process.exit_code, Some(code));
            assert_eq!(process.class, class);
            assert!(!format!("{error:#}").contains("PRIVATE-STDERR-CANARY"));
            assert!(service.attempt.lock().await.is_none());
        }
        assert!(!home.join("sessions").exists());
        assert_eq!(
            std::fs::read_to_string(home.join("config.toml")).unwrap(),
            user_config
        );
    }

    /// Explicit opt-in: one real model request using the installed CLI's normal auth.
    #[tokio::test]
    #[ignore = "requires explicit authorization for a real Luna Low request"]
    async fn live_exec_service_with_existing_user_config() {
        assert_eq!(
            std::env::var("PIONEER_CODEX_SERVICE_LIVE").as_deref(),
            Ok("1")
        );
        let home = std::env::var("HOME").unwrap();
        let service = CodexService::new(CodexServiceConfig {
            executable: "codex".into(),
            home_path: format!("{home}/.codex"),
            environment: SensitiveEnvironment::new(),
        });
        let response=service.summarize(CodexServiceRequest {model:"gpt-5.6-luna".into(),effort:Some("low".into()),instructions:"You are a text-only test service. Reply with exactly the text requested by the user. Do not use tools.".into(),input:"Reply exactly PIONEER_SERVICE_OK".into()},Duration::from_secs(90)).await.unwrap();
        assert_eq!(response.text.trim(), "PIONEER_SERVICE_OK");
        assert!(response.input_tokens.is_some());
        assert!(service.attempt.lock().await.is_none());
    }
}
