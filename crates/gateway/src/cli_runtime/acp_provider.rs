//! ACP process, profile and discovery adapters.

mod service;
pub(crate) use service::AcpSummaryService;

use super::acp_mcp::AcpMcpLaunch;
use super::acp_session::{
    AcpSession, config_option, option_values, reasoning_options, select_config,
};
use super::continuation::{CliMcpSessionLaunch, CliSessionLaunchSpec};
use super::manager::{CLIAgentRuntimeSession, CLIAgentRuntimeSessionStartup};
use super::mcp::{limits::CliMcpRuntimeLimits, supervisor::CliMcpBridgeSupervisor};
use super::session_instance::CliSessionInstanceId;
use crate::turn_mcp::invoker::TurnMcpInvoker;
use anyhow::{Context, Result, ensure};
use pioneer_cli_agent_runtime::acp::{AcpCapabilities, AcpClient, AcpRpcError};
use pioneer_cli_agent_runtime::driver::JsonlRpcIncomingMessage;
#[cfg(test)]
use pioneer_cli_agent_runtime::instructions::CLIRuntimeElevatedInstructions;
use pioneer_cli_agent_runtime::process::{CLIAgentProcessSpawnConfig, SensitiveEnvironment};
use pioneer_config::EffectiveGatewayCliAgentRuntimeInstanceConfig;
use pioneer_protocol::{
    AcpAgent, RuntimeAccountSnapshot, RuntimeModelInfo, RuntimeStatus, TurnPermissionMode,
};
use pioneer_provider::catalog::ModelCatalog;
use pioneer_tasks::{AcpProbeStep, TaskStartReason};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

// Reserve space for the longest supported provider prefix before selecting tools.
pub(crate) const MCP_TOOL_PREFIX: &str = "mcp_pioneer_";
pub(crate) const CURSOR_MCP_PREFIX: &str = "pioneer: ";
pub(crate) const GROK_MCP_PREFIX: &str = "pioneer__";
pub(super) const DEFAULT_MODEL: &str = "acp-provider-default";

pub(crate) fn mcp_tool_prefix(
    instance: &EffectiveGatewayCliAgentRuntimeInstanceConfig,
) -> Result<&'static str> {
    match adapter(instance)? {
        AcpAgent::GROK => Ok(GROK_MCP_PREFIX),
        AcpAgent::CURSOR => Ok(CURSOR_MCP_PREFIX),
        _ => Ok(MCP_TOOL_PREFIX),
    }
}

fn adapter(instance: &EffectiveGatewayCliAgentRuntimeInstanceConfig) -> Result<AcpAgent> {
    AcpAgent::from_executable(&instance.binary_path).context("Unsupported ACP executable")
}

// These values are persisted in turn bindings and participate in process reuse.
pub(crate) const FULL_ACCESS: &str = "acp_unrestricted";
pub(crate) const AUTO_ACCEPT_EDITS: &str = "acp_accept_edits";
pub(crate) const SUPERVISED: &str = "acp_supervised";

pub(crate) fn policy_for_mode(mode: TurnPermissionMode) -> &'static str {
    match mode {
        TurnPermissionMode::FullAccess => FULL_ACCESS,
        TurnPermissionMode::AutoAcceptEdits => AUTO_ACCEPT_EDITS,
        TurnPermissionMode::Supervised => SUPERVISED,
    }
}

fn bound_mode(agent: AcpAgent, policy: Option<&str>) -> Result<TurnPermissionMode> {
    Ok(match policy {
        Some(FULL_ACCESS) => TurnPermissionMode::FullAccess,
        Some(AUTO_ACCEPT_EDITS) => TurnPermissionMode::AutoAcceptEdits,
        // Old generic full-access bindings did not authorize native bypass.
        Some(SUPERVISED | "acp_full_access") | None => TurnPermissionMode::Supervised,
        Some("grok_bypass_permissions") if agent == AcpAgent::GROK => {
            TurnPermissionMode::FullAccess
        }
        _ => anyhow::bail!("Unsupported ACP permission policy"),
    })
}

pub(super) struct AcpInstructionDelivery {
    pub(super) session_fields: Value,
    prompt_prefix: Option<Value>,
    rejected_system_prompt: std::sync::OnceLock<Value>,
}

impl AcpInstructionDelivery {
    pub(super) fn new(
        agent: AcpAgent,
        initialize: &Value,
        instructions: &str,
        mode: TurnPermissionMode,
    ) -> Self {
        let mut fields = json!({});
        if agent == AcpAgent::GROK {
            fields["_meta"] =
                json!({"autoMode":false,"yoloMode":mode == TurnPermissionMode::FullAccess});
        }
        if AcpCapabilities::from_initialize(initialize).system_prompt {
            fields["systemPrompt"] =
                json!({"mode":"append","content":[{"type":"text","text":instructions}]});
        } else if agent == AcpAgent::GROK {
            fields["_meta"]["rules"] = json!(instructions);
        } else if agent == AcpAgent::ANTIGRAVITY
            && initialize["agentInfo"]["version"]
                .as_str()
                .and_then(|version| semver::Version::parse(version.trim_start_matches('v')).ok())
                .is_some_and(|version| version >= semver::Version::new(1, 4, 0))
        {
            fields["_meta"] = json!({"antigravity":{"systemPrompt":{"append":instructions}}});
        } else {
            // ACP v1 accepts text content on every prompt, including reused sessions.
            return Self {
                session_fields: fields,
                rejected_system_prompt: Default::default(),
                prompt_prefix: Some(pioneer_cli_agent_runtime::acp::text(format!(
                    "<pioneer_instructions>\n{instructions}\n</pioneer_instructions>\n\n"
                ))),
            };
        }
        Self {
            session_fields: fields,
            rejected_system_prompt: Default::default(),
            prompt_prefix: None,
        }
    }

    pub(super) async fn open(
        &self,
        client: &AcpClient,
        cwd: &str,
        servers: &[Value],
        timeout: Duration,
    ) -> Result<Value> {
        let response = client
            .new_session(cwd, servers, Some(&self.session_fields), timeout)
            .await;
        // A few agents advertise systemPrompt before implementing it. Retry
        // only rejected parameters, preserving permission and sandbox metadata.
        if let Err(error) = &response
            && rejected_params(error)
            && let Some(instructions) =
                self.session_fields["systemPrompt"]["content"][0]["text"].as_str()
        {
            let mut fields = self.session_fields.clone();
            fields.as_object_mut().unwrap().remove("systemPrompt");
            let opened = client
                .new_session(cwd, servers, Some(&fields), timeout)
                .await?;
            self.rejected_system_prompt.get_or_init(|| {
                pioneer_cli_agent_runtime::acp::text(format!(
                    "<pioneer_instructions>\n{instructions}\n</pioneer_instructions>\n\n"
                ))
            });
            return Ok(opened);
        }
        response
    }

    pub(super) fn prompt_blocks(&self) -> Vec<Value> {
        self.prompt_prefix
            .as_ref()
            .or_else(|| self.rejected_system_prompt.get())
            .cloned()
            .into_iter()
            .collect()
    }
}

pub(super) fn rejected_params(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<AcpRpcError>()
        .is_some_and(|rpc| rpc.code == -32602)
}

pub(super) async fn start(
    instance: &EffectiveGatewayCliAgentRuntimeInstanceConfig,
    process_instance: &CliSessionInstanceId,
    launch: &CliSessionLaunchSpec,
    startup: &CLIAgentRuntimeSessionStartup,
    supervisor: Arc<CliMcpBridgeSupervisor>,
    limits: CliMcpRuntimeLimits,
    invoker: Arc<dyn TurnMcpInvoker>,
    store: Arc<pioneer_crud::CrudStore>,
    approval_broker: Arc<dyn pioneer_tools::PermissionApprovalBroker>,
) -> Result<Arc<dyn CLIAgentRuntimeSession>> {
    ensure!(instance.enabled, "ACP instance is disabled");
    let cwd = launch
        .options
        .cwd
        .as_deref()
        .context("ACP launch requires a working directory")?;
    let agent = adapter(instance)?;
    let (mut spawn, scope) = spawn_config(instance, &launch.options.env, cwd)?;
    let managed_mcp = match &launch.mcp {
        CliMcpSessionLaunch::Disabled => None,
        CliMcpSessionLaunch::Acp(projection) => {
            ensure!(
                projection.tool_prefix == mcp_tool_prefix(instance)?,
                "Managed MCP profile and tool namespace do not match"
            );
            let configured = instance.binary_path.clone();
            let (contract, _, binary) =
                pioneer_observability::work::spawn_blocking(move || mcp_fingerprints(&configured))
                    .await
                    .context("ACP MCP attestation worker failed")??;
            ensure!(
                projection.contract == contract,
                "ACP executable changed since MCP admission"
            );
            spawn.executable = binary;
            Some(AcpMcpLaunch {
                projection: projection.clone(),
                supervisor,
                limits,
                invoker,
                timeout: Duration::from_millis(instance.startup_probe_timeout_ms.max(1)),
                server_metadata: if agent == AcpAgent::ANTIGRAVITY {
                    json!({"antigravity":{"forceAllToolsEager":true}})
                } else {
                    json!({})
                },
            })
        }
        _ => anyhow::bail!("Invalid MCP launch contract for ACP"),
    };
    let mode = bound_mode(agent, launch.options.approval_policy.as_deref())?;
    match agent {
        AcpAgent::ANTIGRAVITY => spawn.args.push(
            match mode {
                TurnPermissionMode::FullAccess => "--dangerously-skip-permissions",
                TurnPermissionMode::AutoAcceptEdits | TurnPermissionMode::Supervised => "--sandbox",
            }
            .into(),
        ),
        AcpAgent::GROK => {
            let permission_mode = match mode {
                TurnPermissionMode::FullAccess => "bypassPermissions",
                TurnPermissionMode::AutoAcceptEdits => "acceptEdits",
                TurnPermissionMode::Supervised => "default",
            };
            if mode != TurnPermissionMode::FullAccess {
                spawn.env.insert_plain("GROK_SANDBOX", "workspace");
            }
            spawn
                .args
                .splice(0..0, ["--permission-mode".into(), permission_mode.into()]);
        }
        AcpAgent::CURSOR => {
            if mode == TurnPermissionMode::FullAccess {
                spawn.args.insert(0, "--force".into());
            }
        }
        // Generic ACP agents keep their native permission defaults.
        _ => {}
    }
    ensure!(
        launch.options.app_server_args.is_empty(),
        "ACP does not accept turn-local server arguments"
    );
    spawn = spawn.with_process_generation(process_instance.generation())?;
    Ok(AcpSession::start(
        process_instance,
        launch,
        startup,
        &spawn,
        "acp",
        Duration::from_millis(instance.request_timeout_ms.max(1)),
        instance.event_channel_capacity,
        managed_mcp,
        scope,
        agent,
        mode,
        store,
        approval_broker,
    )
    .await?)
}

fn profile(instance: &EffectiveGatewayCliAgentRuntimeInstanceConfig) -> Result<PathBuf> {
    let root = super::config::selected_cli_profile_path(instance)?;
    ensure!(root.is_absolute(), "ACP profile directory must be absolute");
    Ok(root)
}

pub(super) struct AcpMcpScope {
    agent: AcpAgent,
    profile: PathBuf,
    cwd: PathBuf,
    requested_cwd: PathBuf,
    requested_profile: PathBuf,
}

impl AcpMcpScope {
    pub(super) fn validate(&self) -> Result<()> {
        ensure!(
            self.requested_cwd.canonicalize()? == self.cwd
                && self.requested_profile.canonicalize()? == self.profile,
            "ACP workspace or profile changed during startup"
        );
        Ok(())
    }
}

fn spawn_config(
    instance: &EffectiveGatewayCliAgentRuntimeInstanceConfig,
    environment: &SensitiveEnvironment,
    cwd: &Path,
) -> Result<(CLIAgentProcessSpawnConfig, AcpMcpScope)> {
    ensure!(cwd.is_absolute(), "ACP working directory must be absolute");
    ensure!(
        instance.app_server_args.is_empty(),
        "ACP does not accept custom ACP launch arguments"
    );
    let agent = adapter(instance)?;
    let requested_profile = profile(instance)?;
    let scope = AcpMcpScope {
        agent,
        cwd: cwd.canonicalize()?,
        requested_cwd: cwd.to_owned(),
        profile: requested_profile
            .canonicalize()
            .context("could not resolve ACP profile")?,
        requested_profile,
    };
    scope.validate()?;
    let mut spawn = CLIAgentProcessSpawnConfig::new(
        &instance.binary_path,
        agent
            .arguments()
            .iter()
            .map(|arg| (*arg).to_owned())
            .collect(),
    )
    .with_cwd(&scope.cwd)
    .with_environment(environment)
    .with_stderr_ring_lines(0);
    let selected = scope
        .profile
        .to_str()
        .context("ACP profile path must be UTF-8")?;
    if let Some(variable) = agent.profile_variable() {
        spawn = spawn.with_env(variable, selected);
    } else if instance.shadow_home_path.is_some() || instance.home_path != agent.default_home() {
        // Only redirect HOME for an explicitly selected alternate profile.
        spawn = spawn.with_env("HOME", selected);
        #[cfg(windows)]
        {
            spawn = spawn.with_env("USERPROFILE", selected);
        }
    }
    if spawn.env.expose("HOME").is_none() {
        let home =
            std::env::home_dir().context("Unable to resolve the user home for the ACP agent")?;
        ensure!(home.is_absolute(), "ACP user home must be absolute");
        let home = home.to_str().context("ACP user home must be UTF-8")?;
        spawn = spawn.with_env("HOME", home);
        #[cfg(windows)]
        if spawn.env.expose("USERPROFILE").is_none() {
            spawn = spawn.with_env("USERPROFILE", home);
        }
    }
    if agent == AcpAgent::ANTIGRAVITY {
        spawn.args.extend([
            "--gemini-dir".into(),
            scope.profile.to_string_lossy().into_owned(),
        ]);
    }
    Ok((spawn, scope))
}

pub(crate) struct AcpProbe {
    pub status: RuntimeStatus,
    pub account: Option<RuntimeAccountSnapshot>,
    pub version: Option<String>,
    pub models: Vec<RuntimeModelInfo>,
    pub declines_stdio_mcp: bool,
    failure_reason: Option<TaskStartReason>,
}

fn probe_failure(step: AcpProbeStep, error: &anyhow::Error) -> TaskStartReason {
    TaskStartReason::AcpProbeFailed {
        step,
        rpc_code: error.downcast_ref::<AcpRpcError>().map(|rpc| rpc.code),
        timed_out: error.is::<tokio::time::error::Elapsed>(),
    }
}

impl AcpProbe {
    // RuntimeStatus can contain raw diagnostics. Keep the typed cause before
    // the error is formatted, including which request was pending at timeout.
    pub(crate) fn failure_reason(&self) -> Option<TaskStartReason> {
        match self.status {
            RuntimeStatus::Ready if self.models.is_empty() => Some(TaskStartReason::AcpNoModels),
            RuntimeStatus::Ready => None,
            RuntimeStatus::NeedsAuth => Some(
                self.failure_reason
                    .unwrap_or(TaskStartReason::AcpAuthRequired),
            ),
            RuntimeStatus::MissingBinary { .. } => Some(TaskStartReason::AcpBinaryMissing),
            RuntimeStatus::Disabled => Some(TaskStartReason::RuntimeDisabled),
            _ => Some(
                self.failure_reason
                    .unwrap_or(TaskStartReason::RuntimeNotReady),
            ),
        }
    }

    pub fn error_message(&self) -> Option<String> {
        match &self.status {
            RuntimeStatus::Ready if self.models.is_empty() => {
                Some("The ACP agent returned no available models".into())
            }
            RuntimeStatus::Ready => None,
            RuntimeStatus::NeedsAuth => {
                Some("Sign in with the CLI for the configured ACP profile".into())
            }
            RuntimeStatus::MissingBinary { .. } => Some("ACP executable was not found".into()),
            RuntimeStatus::Error { message } | RuntimeStatus::SpawnFailed { message } => {
                Some(message.clone())
            }
            _ => Some("ACP agent is unavailable".into()),
        }
    }
}

pub(crate) async fn probe(
    instance: &EffectiveGatewayCliAgentRuntimeInstanceConfig,
    environment: &SensitiveEnvironment,
) -> AcpProbe {
    probe_model(instance, environment, None).await
}

pub(crate) async fn probe_model(
    instance: &EffectiveGatewayCliAgentRuntimeInstanceConfig,
    environment: &SensitiveEnvironment,
    selected_model: Option<&str>,
) -> AcpProbe {
    let mut probe = AcpProbe {
        status: RuntimeStatus::Initializing,
        account: None,
        version: None,
        models: Vec::new(),
        declines_stdio_mcp: false,
        failure_reason: None,
    };
    if !instance.enabled {
        probe.status = RuntimeStatus::Disabled;
        return probe;
    }
    // A disposable cwd keeps discovery outside repository-level settings and tools.
    let timeout = Duration::from_millis(instance.startup_probe_timeout_ms.max(1));
    let prepared = (|| -> Result<_> {
        let directory = tempfile::tempdir()?;
        let (config, scope) = spawn_config(instance, environment, directory.path())?;
        Ok((directory, config, scope))
    })();
    let (_directory, config, scope) = match prepared {
        Ok(prepared) => prepared,
        Err(error) => {
            probe.failure_reason = Some(probe_failure(AcpProbeStep::Prepare, &error));
            probe.status = RuntimeStatus::Error {
                message: error.to_string(),
            };
            return probe;
        }
    };
    let (client, mut incoming, _) =
        match AcpClient::spawn(&config, Default::default(), timeout).await {
            Ok(started) => started,
            Err(error) => {
                probe.failure_reason = Some(probe_failure(AcpProbeStep::Spawn, &error));
                probe.status = if error.chain().any(|cause| {
                    cause
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound)
                }) {
                    RuntimeStatus::MissingBinary {
                        binary_path: Some(instance.binary_path.clone()),
                    }
                } else {
                    RuntimeStatus::SpawnFailed {
                        message: "Could not start ACP discovery".into(),
                    }
                };
                return probe;
            }
        };
    // The probe owns the client. Cancellation drops the request handler
    // with it, releasing the pipes and the child process.
    let drain = {
        let client = &client;
        async move {
            while let Some(message) = incoming.recv().await {
                if let JsonlRpcIncomingMessage::ServerRequest(request) = message {
                    let Ok(id) = serde_json::to_value(request.id) else {
                        break;
                    };
                    if client
                        .fail(
                            id,
                            -32601,
                            "ACP discovery does not handle client requests",
                            Duration::from_secs(2),
                        )
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            }
        }
    };
    let mut step = AcpProbeStep::Initialize;
    let discovery = async {
        let (capabilities, initialize) = AcpCapabilities::initialize(&client, timeout)
            .await
            .context("ACP initialize failed")?;
        let auth = if capabilities.auth_status {
            step = AcpProbeStep::AuthStatus;
            match client.request("auth/status", json!({}), timeout).await {
                Ok(status) => status["state"].as_str().map(str::to_owned),
                Err(error)
                    if AcpRpcError::method_unavailable(&error) || rejected_params(&error) =>
                {
                    None
                }
                Err(error) => return Err(error.context("ACP auth/status failed")),
            }
        } else {
            None
        };
        if auth.as_deref() == Some("unauthenticated") {
            return Ok((initialize, Vec::new(), auth));
        }
        step = AcpProbeStep::ValidateProfile;
        scope.validate()?;
        let cwd = scope
            .cwd
            .to_str()
            .context("ACP discovery path must be UTF-8")?;
        step = AcpProbeStep::NewSession;
        let opened = client
            .new_session(cwd, &[], None, timeout)
            .await
            .context("ACP session/new failed")?;
        step = AcpProbeStep::ReadSessionId;
        let session_id = opened["sessionId"]
            .as_str()
            .context("missing ACP discovery session ID")?;
        let options = client
            .session_config_options(session_id)
            .unwrap_or_default();
        let catalog = pioneer_provider::catalog::model_catalog().ok();
        let mut discovered = models(
            &options,
            &capabilities,
            scope.agent.id(),
            catalog.as_deref(),
        );
        if let Some(id) = selected_model {
            step = AcpProbeStep::FindModel;
            let row = discovered
                .iter_mut()
                .find(|row| row.id == id)
                .context("requested model is absent from ACP discovery")?;
            row.effort_options = selected_model_efforts(
                &client,
                scope.agent,
                session_id,
                &options,
                id,
                timeout,
                &mut step,
            )
            .await?;
        }
        Ok::<_, anyhow::Error>((initialize, discovered, auth))
    };
    let result = tokio::time::timeout(timeout, async {
        tokio::pin!(discovery);
        tokio::select! {
            result = &mut discovery => result,
            // The last RPC reply can still be ready when the input closes.
            () = drain => discovery.await,
        }
    })
    .await;
    let stop = client.stop().await;
    match (result, stop) {
        (Ok(Ok((initialize, discovered, auth))), Ok(())) => {
            probe.declines_stdio_mcp =
                AcpCapabilities::from_initialize(&initialize).declines_stdio_mcp;
            probe.version = initialize["agentInfo"]["version"]
                .as_str()
                .map(str::to_owned);
            if auth.as_deref() == Some("unauthenticated") {
                probe.status = RuntimeStatus::NeedsAuth;
                probe.account = Some(account(false));
                return probe;
            }
            if auth.as_deref() == Some("authenticated") {
                probe.account = Some(account(true));
            }
            probe.status = RuntimeStatus::Ready;
            probe.models = discovered;
        }
        (Ok(Err(error)), _)
            if error
                .downcast_ref::<AcpRpcError>()
                .is_some_and(|error| error.code == -32000) =>
        {
            probe.failure_reason = Some(probe_failure(step, &error));
            probe.status = RuntimeStatus::NeedsAuth;
            probe.account = Some(account(false));
        }
        (Ok(Err(error)), _) => {
            probe.failure_reason = Some(probe_failure(step, &error));
            probe.status = RuntimeStatus::Error {
                message: format!("{error:#}"),
            };
        }
        (Err(_), _) => {
            probe.failure_reason = Some(TaskStartReason::AcpProbeFailed {
                step,
                rpc_code: None,
                timed_out: true,
            });
            probe.status = RuntimeStatus::Error {
                message: format!("ACP discovery timed out after {} ms", timeout.as_millis()),
            };
        }
        (Ok(Ok(_)), Err(error)) => {
            probe.failure_reason = Some(probe_failure(AcpProbeStep::Stop, &error));
            probe.status = RuntimeStatus::Error {
                message: format!("Could not stop the ACP discovery process: {error:#}"),
            };
        }
    }
    probe
}

fn account(authenticated: bool) -> RuntimeAccountSnapshot {
    RuntimeAccountSnapshot {
        authenticated,
        account_id: None,
        email: None,
        display_name: None,
        plan: None,
        auth_method: None,
    }
}

fn effort_levels(options: &Value) -> Option<Vec<String>> {
    let control = config_option(options, "thought_level")?;
    Some(
        reasoning_options(control)
            .into_iter()
            .filter_map(|(public, native)| native.map(|_| public))
            .collect(),
    )
}

fn current_model(selector: &Value) -> Option<&str> {
    selector["currentValue"]
        .as_str()
        .or_else(|| match option_values(selector).as_slice() {
            [only] => (*only)["value"].as_str(),
            _ => None,
        })
}

async fn selected_model_efforts(
    client: &AcpClient,
    agent: AcpAgent,
    session: &str,
    options: &Value,
    model: &str,
    timeout: Duration,
    step: &mut AcpProbeStep,
) -> Result<Vec<String>> {
    *step = AcpProbeStep::ReadModelOptions;
    if model == DEFAULT_MODEL {
        return Ok(effort_levels(options).unwrap_or_default());
    }
    let selector = config_option(options, "model").context("ACP model selector is unavailable")?;
    if current_model(selector) == Some(model) {
        return Ok(effort_levels(options).unwrap_or_default());
    }
    let entry = option_values(selector)
        .into_iter()
        .find(|entry| entry["value"] == model)
        .context("requested model is absent from ACP discovery")?;
    if entry["configOptions"].is_array() {
        return Ok(effort_levels(&entry["configOptions"]).unwrap_or_default());
    }
    // Cursor's standard setter writes the profile preference. Its read-only ACP
    // extension returns the same configOptions schema for each model.
    if agent == AcpAgent::CURSOR {
        match client
            .request("_cursor/list_available_models", json!({}), timeout)
            .await
        {
            Ok(catalog) => {
                if let Some(config) = catalog["models"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .find(|entry| entry["value"] == model)
                    .and_then(|entry| entry.get("configOptions"))
                    .filter(|options| options.is_array())
                {
                    return Ok(effort_levels(config).unwrap_or_default());
                }
            }
            Err(error) if AcpRpcError::method_unavailable(&error) || rejected_params(&error) => {}
            Err(error) => return Err(error),
        }
    }

    // Legacy selection doesn't return per-model options. Do not mutate
    // a user's saved model if we cannot observe and restore the selection.
    let Some(original) = current_model(selector) else {
        return Ok(Vec::new());
    };
    if client.uses_legacy_selector(session, "model") {
        return Ok(Vec::new());
    }
    *step = AcpProbeStep::SelectModel;
    let selection = select_config(client, agent, session, "model", Some(model), timeout).await;
    if selection
        .as_ref()
        .is_err_and(|error| AcpRpcError::method_unavailable(error) || rejected_params(error))
    {
        return Ok(Vec::new());
    }
    let selected = client.session_config_options(session);
    *step = AcpProbeStep::RestoreModel;
    select_config(client, agent, session, "model", Some(original), timeout).await?;
    *step = AcpProbeStep::SelectModel;
    selection?;
    *step = AcpProbeStep::VerifyModel;
    let selected = selected.context("missing ACP model configuration")?;
    ensure!(
        config_option(&selected, "model").and_then(current_model) == Some(model),
        "ACP discovery received options for a different model"
    );
    Ok(effort_levels(&selected).unwrap_or_default())
}

fn valid_model_id(entry: &Value) -> Option<&str> {
    entry["value"]
        .as_str()
        .filter(|id| !id.trim().is_empty() && id.len() <= 512 && !id.chars().any(char::is_control))
}

fn models(
    options: &Value,
    capabilities: &AcpCapabilities,
    authority: &str,
    catalog: Option<&ModelCatalog>,
) -> Vec<RuntimeModelInfo> {
    // A server without a model selector still accepts prompts with its native default.
    let fallback = json!({"currentValue":DEFAULT_MODEL,"options":[{"value":DEFAULT_MODEL,"name":"Provider default"}]});
    let option = config_option(options, "model")
        .filter(|selector| {
            option_values(selector)
                .iter()
                .any(|entry| valid_model_id(entry).is_some())
        })
        .unwrap_or(&fallback);
    let mut seen = std::collections::HashSet::new();
    let mut modalities = vec!["text".to_owned()];
    if capabilities.image {
        modalities.push("image".into());
    }
    if capabilities.audio {
        modalities.push("audio".into());
    }
    let values = option_values(option);
    let current = current_model(option);
    values
        .into_iter()
        .filter_map(|model| {
            let id = valid_model_id(model)?;
            if !seen.insert(id) {
                return None;
            }
            let known = catalog.and_then(|catalog| {
                model["_meta"]["provider"].as_str().map_or_else(
                    || {
                        catalog
                            .model(authority, id)
                            .or_else(|| catalog.external_model(id))
                    },
                    |provider| catalog.model(provider, id),
                )
            });
            let limits = known
                .zip(catalog)
                .map(|(entry, catalog)| catalog.limits(&entry.provider, &entry.id));
            let mut name = model["name"].as_str().map(str::to_owned);
            let mut description = model["description"].as_str().map(str::to_owned);
            if let Some(entry) = known {
                entry.apply_picker_text(id, &mut name, &mut description);
            }
            let model_options = if current == Some(id) {
                options
            } else {
                &model["configOptions"]
            };
            Some(RuntimeModelInfo {
                id: id.into(),
                name,
                description,
                family: None,
                is_custom: false,
                active: Some(true),
                effort_options: effort_levels(model_options).unwrap_or_else(|| {
                    known
                        .filter(|entry| entry.reasoning)
                        .map(|entry| entry.reasoning_effort_candidates())
                        .unwrap_or_default()
                }),
                input_modalities: modalities.clone(),
                output_modalities: vec!["text".to_owned()],
                supports_reasoning: None,
                supports_vision: Some(capabilities.image),
                max_input_tokens: limits.as_ref().and_then(|limits| limits.max_input),
                max_output_tokens: limits.and_then(|limits| limits.max_output),
            })
        })
        .collect()
}

pub(crate) async fn mcp_readiness(
    instance: &EffectiveGatewayCliAgentRuntimeInstanceConfig,
    version: Option<&str>,
    max_tools: usize,
    max_schema_bytes: usize,
) -> pioneer_protocol::CliMcpAdapterReadiness {
    use pioneer_protocol::{
        CliMcpAdapterReadiness, CliMcpInjectionKind, CliMcpProjectionUpdateKind, RuntimeDiagnostic,
        RuntimeDiagnosticLevel,
    };
    let instance = instance.clone();
    let fingerprints = pioneer_observability::work::spawn_blocking(move || {
        ensure!(instance.enabled, "ACP instance is disabled");
        ensure!(
            cfg!(any(unix, windows)),
            "ACP MCP is unavailable on this platform"
        );
        mcp_tool_prefix(&instance)?;
        profile(&instance)?
            .canonicalize()
            .context("could not resolve ACP profile")?;
        super::config::resolve_current_pioneer_cli_mcp_helper()?;
        mcp_fingerprints(&instance.binary_path)
    })
    .await
    .context("ACP MCP readiness worker failed")
    .and_then(|result| result);
    let (contract_fingerprint, local_executable_fingerprint, diagnostics) = match fingerprints {
        Ok((contract, binary, _)) => (contract, binary, Vec::new()),
        Err(error) => (
            String::new(),
            String::new(),
            vec![RuntimeDiagnostic {
                level: RuntimeDiagnosticLevel::Warning,
                code: "cli_runtime.mcp.acp_isolation_unavailable".into(),
                message: format!("Cannot connect Pioneer tools to this ACP instance: {error:#}"),
            }],
        ),
    };
    CliMcpAdapterReadiness {
        supported: diagnostics.is_empty(),
        // Gateway isolates the helper and its grant. ACP does not attest the
        // complete provider-native catalog or isolate a mutable workspace.
        strict_isolation: false,
        injection: CliMcpInjectionKind::AcpSessionStdioMcp,
        projection_update: CliMcpProjectionUpdateKind::AcpRestartProcess,
        contract_fingerprint,
        local_executable_fingerprint,
        provider_version: version.map(str::to_owned),
        max_tools,
        max_schema_bytes,
        diagnostics,
    }
}

fn mcp_fingerprints(executable: &str) -> Result<(String, String, String)> {
    use pioneer_cli_agent_runtime::codex_attestation::{
        codex_executable_cache_identity, sha256_json,
    };
    let adapter = super::acp_mcp::ADAPTER_KIND;
    let adapter_hash = sha256_json(&json!(adapter))?;
    let identity = codex_executable_cache_identity(executable, "", &adapter_hash)?;
    let digest = pioneer_cli_agent_runtime::executable_digest::executable_sha256(
        &identity.realpath,
        identity.size,
        identity.modified_unix_nanos,
    )?;
    ensure!(
        codex_executable_cache_identity(executable, "", &adapter_hash)? == identity,
        "ACP MCP executable changed during validation"
    );
    let path = identity
        .realpath
        .to_str()
        .context("ACP executable path is not UTF-8")?
        .to_owned();
    let fingerprint = sha256_json(&serde_json::json!({"path": path, "binary": digest}))?;
    let contract = sha256_json(&serde_json::json!({"adapter": adapter, "binary":fingerprint}))?;
    Ok((contract, fingerprint, path))
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::Digest;

    #[cfg(unix)]
    #[tokio::test]
    async fn dropping_discovery_releases_the_child_after_handling_a_request() {
        use pioneer_config::GatewayCliAgentRuntimeKindConfig;
        use std::{fs, os::unix::fs::PermissionsExt};

        let home = tempfile::tempdir().unwrap();
        fs::create_dir(home.path().join("config")).unwrap();
        fs::write(home.path().join("config/mcp_config.json"), b"").unwrap();
        let script = home.path().join("agy");
        fs::write(
            &script,
            r#"#!/bin/sh
[ "$1" = acp ] && [ "$2" = --gemini-dir ] && [ "$3" = "$GEMINI_HOME" ] || exit 1
printf '%s' "$HOME" > "$GEMINI_HOME/child-home"
IFS= read -r initialize || exit 1
printf '%s\n' '{"jsonrpc":"2.0","id":"callback","method":"test/client_request","params":{}}'
IFS= read -r reply || exit 1
printf '%s\n' "$reply" > "$GEMINI_HOME/reply"
printf '%s\n' "$$" > "$GEMINI_HOME/pid"
while IFS= read -r ignored; do :; done
"#,
        )
        .unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o700)).unwrap();
        let instance = EffectiveGatewayCliAgentRuntimeInstanceConfig {
            id: "antigravity".into(),
            kind: GatewayCliAgentRuntimeKindConfig::Acp,
            display_name: "Fixture".into(),
            enabled: true,
            binary_path: script.to_str().unwrap().into(),
            home_path: home.path().to_str().unwrap().into(),
            shadow_home_path: None,
            custom_models: Vec::new(),
            app_server_args: Vec::new(),
            startup_probe_timeout_ms: 30_000,
            request_timeout_ms: 1000,
            idle_session_ttl_secs: 60,
            event_channel_capacity: 32,
            stderr_ring_lines: 0,
            debug_native_events: false,
        };
        let env = SensitiveEnvironment::new();
        let mut discovery = Box::pin(probe(&instance, &env));
        let pid = tokio::select! {
            _ = &mut discovery => panic!("fixture completed discovery before cancellation"),
            pid = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if let Ok(text) = fs::read_to_string(home.path().join("pid"))
                        && let Some(line) = text.strip_suffix('\n')
                    {
                        break line.parse::<libc::pid_t>().unwrap();
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }) => pid.expect("fixture must receive the discovery callback response"),
        };
        assert_eq!(
            PathBuf::from(fs::read_to_string(home.path().join("child-home")).unwrap()),
            std::env::home_dir().unwrap(),
        );
        drop(discovery);

        assert!(pid > 0);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                // SAFETY: signal zero only observes the PID reported by the fixture child.
                if unsafe { libc::kill(pid, 0) } != 0 {
                    assert_eq!(
                        std::io::Error::last_os_error().raw_os_error(),
                        Some(libc::ESRCH)
                    );
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the probe child must exit after its owner is dropped");

        let reply: Value =
            serde_json::from_str(&fs::read_to_string(home.path().join("reply")).unwrap()).unwrap();
        assert_eq!(reply["id"], "callback");
        assert_eq!(reply["error"]["code"], -32601);
    }

    #[test]
    fn native_profile_and_project_servers_coexist_with_acp_sessions() {
        let root = tempfile::tempdir().unwrap();
        let profile = root.path().join("profile");
        let cwd = root.path().join("work");
        for (agent, profile_file, project_file, contents) in [
            (
                AcpAgent::CURSOR,
                "mcp.json",
                ".cursor/mcp.json",
                r#"{"mcpServers":{"native":{"command":"example"}}}"#,
            ),
            (
                AcpAgent::ANTIGRAVITY,
                "config/mcp_config.json",
                ".gemini/config/mcp_config.json",
                r#"{"mcpServers":{"native":{"command":"example"}}}"#,
            ),
            (
                AcpAgent::GROK,
                "config.toml",
                ".grok/config.toml",
                "[mcp_servers.native]\ncommand='example'",
            ),
        ] {
            for path in [profile.join(profile_file), cwd.join(project_file)] {
                std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                std::fs::write(path, contents).unwrap();
            }
            let scope = AcpMcpScope {
                agent,
                requested_profile: profile.clone(),
                profile: profile.canonicalize().unwrap(),
                requested_cwd: cwd.clone(),
                cwd: cwd.canonicalize().unwrap(),
            };
            scope.validate().unwrap();
            for path in [profile.join(profile_file), cwd.join(project_file)] {
                assert_eq!(std::fs::read_to_string(path).unwrap(), contents);
            }
        }
    }

    #[test]
    fn acp_mcp_fingerprint_tracks_the_configured_executable() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("grok");
        std::fs::write(&path, b"first").unwrap();
        let binary = path.to_str().unwrap();
        let first = mcp_fingerprints(binary).unwrap();
        assert_eq!(mcp_fingerprints(binary).unwrap(), first);
        std::fs::write(&path, b"replacement").unwrap();
        let second = mcp_fingerprints(binary).unwrap();
        assert_ne!(first.0, second.0);
        assert_ne!(first.1, second.1);
    }

    #[test]
    fn grok_session_permissions_follow_the_selected_mode() {
        let instructions = CLIRuntimeElevatedInstructions::try_new(
            "test",
            hex::encode(sha2::Sha256::digest(b"test")),
        )
        .unwrap();
        for initialize in [
            json!({}),
            json!({"agentCapabilities":{"sessionCapabilities":{"systemPrompt":{}}}}),
        ] {
            for (requested, yolo) in [
                (FULL_ACCESS, true),
                (AUTO_ACCEPT_EDITS, false),
                (SUPERVISED, false),
            ] {
                let delivery = AcpInstructionDelivery::new(
                    AcpAgent::GROK,
                    &initialize,
                    instructions.text(),
                    bound_mode(AcpAgent::GROK, Some(requested)).unwrap(),
                );
                assert!(delivery.prompt_blocks().is_empty());
                assert_eq!(delivery.session_fields["_meta"]["yoloMode"], yolo);
            }
        }
    }

    #[test]
    fn persisted_modes_round_trip_for_each_supported_agent() {
        for agent in [AcpAgent::ANTIGRAVITY, AcpAgent::GROK] {
            for mode in [
                TurnPermissionMode::FullAccess,
                TurnPermissionMode::AutoAcceptEdits,
                TurnPermissionMode::Supervised,
            ] {
                assert_eq!(
                    bound_mode(agent, Some(policy_for_mode(mode))).unwrap(),
                    mode
                );
            }
            assert_eq!(
                bound_mode(agent, Some("acp_full_access")).unwrap(),
                TurnPermissionMode::Supervised
            );
        }
    }

    #[test]
    fn governing_instructions_use_the_native_session_append() {
        let text = "Workspace governing instructions";
        let digest = hex::encode(sha2::Sha256::digest(text.as_bytes()));
        let instructions = CLIRuntimeElevatedInstructions::try_new(text, digest).unwrap();
        for version in ["1.4.0", "1.5.26"] {
            let initialize = json!({"agentInfo": {"version": version}});
            let delivery = AcpInstructionDelivery::new(
                AcpAgent::ANTIGRAVITY,
                &initialize,
                instructions.text(),
                TurnPermissionMode::Supervised,
            );
            assert_eq!(
                delivery.session_fields,
                json!({"_meta":{"antigravity": {"systemPrompt": {"append": text}}}})
            );
            assert!(delivery.prompt_blocks().is_empty());
        }
    }

    #[test]
    fn missing_system_channel_sends_instructions_before_each_user_message() {
        let advertised = json!({"agentCapabilities":{"sessionCapabilities":{"systemPrompt":{}}}});
        for agent in [AcpAgent::ANTIGRAVITY, AcpAgent::CURSOR] {
            let native = AcpInstructionDelivery::new(
                agent,
                &advertised,
                "rules",
                TurnPermissionMode::Supervised,
            );
            assert_eq!(
                native.session_fields["systemPrompt"]["content"][0]["text"],
                "rules"
            );
            assert!(native.prompt_blocks().is_empty());
            for initialize in [
                json!({"agentInfo": {"version": "1.3.0"}}),
                json!({"agentInfo": {"version": "1.4.0-rc.1"}}),
                json!({}),
            ] {
                let delivery = AcpInstructionDelivery::new(
                    agent,
                    &initialize,
                    "rules",
                    TurnPermissionMode::Supervised,
                );
                assert_eq!(delivery.session_fields, json!({}));
                for message in ["first", "follow-up"] {
                    let mut blocks = delivery.prompt_blocks();
                    blocks.push(pioneer_cli_agent_runtime::acp::text(message));
                    assert_eq!(
                        blocks,
                        vec![
                            json!({"type":"text","text":"<pioneer_instructions>\nrules\n</pioneer_instructions>\n\n"}),
                            json!({"type":"text","text":message}),
                        ]
                    );
                }
            }
        }
    }

    #[cfg(unix)]
    fn fixture_instance(
        executable: &Path,
        profile: &Path,
    ) -> EffectiveGatewayCliAgentRuntimeInstanceConfig {
        EffectiveGatewayCliAgentRuntimeInstanceConfig {
            id: "isolated-instance".into(),
            kind: pioneer_config::GatewayCliAgentRuntimeKindConfig::Acp,
            display_name: "Fixture".into(),
            enabled: true,
            binary_path: executable.to_string_lossy().into_owned(),
            home_path: profile.to_string_lossy().into_owned(),
            shadow_home_path: None,
            custom_models: Vec::new(),
            app_server_args: Vec::new(),
            startup_probe_timeout_ms: 5000,
            request_timeout_ms: 5000,
            idle_session_ttl_secs: 60,
            event_channel_capacity: 32,
            stderr_ring_lines: 0,
            debug_native_events: false,
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn registry_agent_can_decline_extensions_and_still_accept_a_prompt() -> Result<()> {
        use std::os::unix::fs::PermissionsExt;

        let home = tempfile::tempdir()?;
        let executable = home.path().join("gemini");
        std::fs::write(
            &executable,
            r#"#!/usr/bin/env python3
import json, sys
assert sys.argv[1:] == ["--acp"]
for line in sys.stdin:
    request = json.loads(line)
    method, params = request["method"], request["params"]
    reply = {"jsonrpc":"2.0","id":request["id"]}
    if method == "initialize":
        reply["result"] = {"protocolVersion":1,"agentCapabilities":{
            "auth":{"status":{}}, "sessionCapabilities":{"systemPrompt":{}}}}
    elif method == "auth/status":
        reply["error"] = {"code":-32601,"message":"not implemented"}
    elif method == "session/new" and "systemPrompt" in params:
        reply["error"] = {"code":-32602,"message":"unknown systemPrompt"}
    elif method == "session/new":
        reply["result"] = {"sessionId":"minimal"}
    elif method == "session/prompt":
        assert "trusted instructions" in params["prompt"][0]["text"]
        assert params["prompt"][1]["text"] == "hello"
        reply["result"] = {"stopReason":"end_turn"}
    else:
        raise AssertionError(method)
    print(json.dumps(reply), flush=True)
"#,
        )?;
        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700))?;
        let instance = fixture_instance(&executable, home.path());
        let env = SensitiveEnvironment::new();
        let probe = probe_model(&instance, &env, Some(DEFAULT_MODEL)).await;
        assert_eq!(probe.status, RuntimeStatus::Ready);
        assert!(probe.models[0].effort_options.is_empty());
        let timeout = Duration::from_secs(5);
        let (config, scope) = spawn_config(&instance, &env, home.path())?;
        let (client, mut incoming, _) =
            AcpClient::spawn(&config, Default::default(), timeout).await?;
        let (_, init) = AcpCapabilities::initialize(&client, timeout).await?;
        let delivery = AcpInstructionDelivery::new(
            scope.agent,
            &init,
            "trusted instructions",
            TurnPermissionMode::Supervised,
        );
        let opened = delivery
            .open(&client, scope.cwd.to_str().unwrap(), &[], timeout)
            .await?;
        let id = opened["sessionId"].as_str().unwrap();
        select_config(
            &client,
            scope.agent,
            id,
            "model",
            Some(DEFAULT_MODEL),
            timeout,
        )
        .await?;
        select_config(
            &client,
            scope.agent,
            id,
            "thought_level",
            Some("high"),
            timeout,
        )
        .await?;
        let mut prompt = delivery.prompt_blocks();
        prompt.push(pioneer_cli_agent_runtime::acp::text("hello"));
        let frame = client.prepare_prompt(json!({"sessionId":id,"prompt":prompt}))?;
        client.send_frame(frame, timeout).await?;
        let Some(JsonlRpcIncomingMessage::Response(reply)) =
            tokio::time::timeout(timeout, incoming.recv()).await?
        else {
            anyhow::bail!("missing ACP prompt completion");
        };
        assert_eq!(reply.result.unwrap()["stopReason"], "end_turn");
        client.stop().await?;
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn selected_model_probe_restores_the_discovery_selection_without_a_prompt() -> Result<()>
    {
        use std::os::unix::fs::PermissionsExt;

        let profile = tempfile::tempdir()?;
        let executable = profile.path().join("agy");
        std::fs::write(
            &executable,
            r#"#!/usr/bin/env python3
import json, os, sys
from pathlib import Path
model = "a"
for line in sys.stdin:
    request = json.loads(line)
    method = request["method"]
    if method == "initialize":
        assert request["params"]["clientCapabilities"]["_meta"]["parameterizedModelPicker"]
        result = {"protocolVersion":1,"agentCapabilities":{}}
    else:
        if method == "session/set_config_option":
            assert request["params"]["configId"] == "model"
            model = request["params"]["value"]
            with (Path(os.environ["GEMINI_HOME"]) / "selected").open("a") as out:
                print(model, file=out)
        else:
            assert method == "session/new"
        options = [{"id":"model","category":"model","type":"select","name":"Model","currentValue":model,
                    "options":[{"value":v,"name":v} for v in ("a","b")]}]
        if model == "b":
            options.append({"id":"depth","category":"thought_level","type":"select","name":"Depth",
                            "currentValue":"HIGH","options":[{"value":"HIGH","name":"High"}]})
        result = {"configOptions":options}
        if method == "session/new":
            result["sessionId"] = "discovery"
    print(json.dumps({"jsonrpc":"2.0","id":request["id"],"result":result}), flush=True)
"#,
        )?;
        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700))?;
        let instance = fixture_instance(&executable, profile.path());
        let result = probe_model(&instance, &SensitiveEnvironment::new(), Some("b")).await;
        assert_eq!(result.error_message(), None);
        assert_eq!(result.failure_reason(), None);
        assert!(result.models[0].effort_options.is_empty());
        assert_eq!(result.models[1].effort_options, ["high"]);
        assert_eq!(
            std::fs::read_to_string(profile.path().join("selected"))?,
            "b\na\n"
        );
        let missing = probe_model(&instance, &SensitiveEnvironment::new(), Some("absent")).await;
        assert_eq!(
            missing.failure_reason(),
            Some(TaskStartReason::AcpProbeFailed {
                step: AcpProbeStep::FindModel,
                rpc_code: None,
                timed_out: false,
            })
        );
        Ok(())
    }

    #[test]
    fn probe_failure_keeps_only_typed_rpc_details() {
        let source =
            anyhow::Error::new(AcpRpcError { code: -32603 }).context("PRIVATE provider output");
        assert_eq!(
            probe_failure(AcpProbeStep::RestoreModel, &source),
            TaskStartReason::AcpProbeFailed {
                step: AcpProbeStep::RestoreModel,
                rpc_code: Some(-32603),
                timed_out: false,
            }
        );
        let forged = anyhow::anyhow!("ACP request timed out (code -32603)");
        assert_eq!(
            probe_failure(AcpProbeStep::SelectModel, &forged),
            TaskStartReason::AcpProbeFailed {
                step: AcpProbeStep::SelectModel,
                rpc_code: None,
                timed_out: false,
            }
        );
    }

    #[test]
    fn agents_with_minimal_or_empty_controls_still_offer_a_text_prompt() {
        for options in [
            Value::Null,
            json!([]),
            json!([{"id":"model","options":[]}]),
            json!([{"id":"model","options":[{"value":""}]}]),
        ] {
            let rows = models(&options, &AcpCapabilities::default(), "fixture", None);
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].id, DEFAULT_MODEL);
            assert_eq!(rows[0].input_modalities, ["text"]);
            assert!(rows[0].effort_options.is_empty());
        }
    }

    #[test]
    fn effort_is_scoped_to_the_advertised_model_and_control() {
        let options = json!([
            {"id":"model","category":"model","currentValue":"a","options":[
                {"value":"a"}, {"value":"b"},
                {"value":"c","configOptions":[{"id":"depth","category":"thought_level","options":[{"value":"medium"}]}]}
            ]},
            {"id":"thinking","category":"thought_level","options":[{"value":"true"},{"value":"false"}]},
            {"id":"effort","category":"thought_level","options":[{"value":"HIGH"},{"value":"xhigh"}]}
        ]);
        let rows = models(&options, &AcpCapabilities::default(), "fixture", None);
        assert_eq!(rows[0].effort_options, ["high", "xhigh"]);
        assert!(rows[1].effort_options.is_empty());
        assert_eq!(rows[2].effort_options, ["medium"]);
        assert_eq!(
            config_option(&options, "thought_level").unwrap()["id"],
            "effort"
        );
        assert!(config_option(&json!([options[1].clone()]), "thought_level").is_none());
    }

    #[test]
    fn discovery_merges_catalog_text_and_defers_to_reported_effort_controls() {
        let entries = json!({"vendor": {"model-a": {
            "id":"model-a","provider":"vendor","api":"custom","baseUrl":"","name":"Model A",
            "contextWindow":1000,"maxTokens":100,"reasoning":true,"input":["text"],"cost":{},
            "sourceMetadata":{"description":"Catalog description"},
            "sourceGeneration":{"reasoningOptions":[{"type":"effort","values":["low","high"]}]}
        }}});
        let origins = json!({"vendor":{"model-a":{
            "contextWindow":{"kind":"source","expression":"context"},
            "maxTokens":{"kind":"source","expression":"output"}
        }}});
        let catalog = ModelCatalog::parse(&entries.to_string(), &origins.to_string()).unwrap();
        let mut options = json!([{"id":"model","category":"model","currentValue":"model-a",
        "options":[
            {"value":"model-a","name":"Agent label","description":"Agent description"},
            {"value":"unknown","name":"Private model","description":"Private description"}
        ]}]);
        let discover = |options: &Value| {
            models(
                options,
                &AcpCapabilities::default(),
                "vendor",
                Some(&catalog),
            )
        };
        let rows = discover(&options);
        assert_eq!(rows[0].name.as_deref(), Some("Model A"));
        assert_eq!(rows[0].description.as_deref(), Some("Catalog description"));
        assert_eq!(rows[1].name.as_deref(), Some("Private model"));
        assert_eq!(rows[1].description.as_deref(), Some("Private description"));
        assert_eq!(rows[0].effort_options, ["low", "high"]);
        assert!(rows[1].effort_options.is_empty());
        assert!(effort_levels(&options).is_none());

        options
            .as_array_mut()
            .unwrap()
            .push(json!({"id":"effort","category":"thought_level",
            "options":[{"value":"low"}]}));
        assert_eq!(discover(&options)[0].effort_options, ["low"]);
    }

    #[test]
    fn discovery_offers_only_reasoning_levels_with_a_native_value() {
        let options = serde_json::json!([
            {"id":"active-model","category":"model","options":[{"value":"Model-A"}]},
            {"id":"thinking","category":"thought_level","options":[
                {"value":"HIGH"},{"value":"HIGH"},{"value":"OFF"},{"value":"DISABLED"},
                {"value":"low"},{"value":"LOW"},
            ]},
        ]);
        let discovered = models(&options, &AcpCapabilities::default(), "fixture", None);
        assert_eq!(discovered.len(), 1);
        assert_eq!(discovered[0].id, "Model-A");
        assert_eq!(
            discovered[0].effort_options,
            vec!["high".to_owned(), "low".to_owned()]
        );
    }
}
