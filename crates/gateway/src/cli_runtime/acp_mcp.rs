//! Single-prompt authority for the private ACP stdio server. ACP v1 does not
//! transmit a Pioneer turn identity on MCP requests, so this connection is
//! permanently limited to the turn that created it.

use super::manager::CLIAgentRuntimeMcpTurnMetadata;
use super::mcp::{
    coordinator::{CliMcpActivationGeneration, CliMcpProjectionGeneration},
    facade::{CliMcpCallContract, CliMcpFacadeProjection, CliMcpFacadeTool},
    grants::{CliMcpBoundGrant, CliMcpGrantScope, CliMcpManifestHash},
    limits::{CliMcpFacadeProjectionLimits, CliMcpRuntimeLimits},
    server::{CliMcpBridgeFacadeHandle, CliMcpBridgeFacadeServer, CliMcpBridgeServerError},
    supervisor::{CliMcpBridgeLaunch, CliMcpBridgeSupervisor},
};
use super::session_instance::CliSessionInstanceId;
use crate::turn_mcp::{invoker::TurnMcpInvoker, projection::ResolvedMcpTurnProjection};
use anyhow::{Context, Result, ensure};
use pioneer_cli_agent_runtime::codex_attestation::sha256_json;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::{sync::Mutex, task::JoinHandle};
use tokio_util::sync::CancellationToken;

pub(crate) const ADAPTER_KIND: &str = "acp_single_turn_stdio";
const WIRE_SERVER_NAME_LEN: usize = 13;

fn stdio_server(name: &str, helper: &Path, bootstrap: &Path, metadata: &Value) -> Result<Value> {
    use pioneer_cli_mcp_bridge::helper::{BOOTSTRAP_FILE_FLAG, HIDDEN_HELPER_COMMAND};
    Ok(json!({
        "name": name,
        "command": helper.to_str().context("MCP helper path is not UTF-8")?,
        "args": [HIDDEN_HELPER_COMMAND, BOOTSTRAP_FILE_FLAG,
            bootstrap.to_str().context("MCP bootstrap path is not UTF-8")?],
        "env": [],
        "_meta": metadata,
    }))
}

pub(crate) fn projection_limits(
    mut limits: crate::turn_mcp::projection::McpProjectionLimits,
    tool_prefix: &str,
) -> crate::turn_mcp::projection::McpProjectionLimits {
    use crate::turn_mcp::projection::McpProjectionLimits;
    limits.max_callable_name_bytes = limits.max_callable_name_bytes.min(
        McpProjectionLimits::default()
            .max_callable_name_bytes
            .saturating_sub(
                tool_prefix.len().saturating_sub("pioneer".len()) + WIRE_SERVER_NAME_LEN,
            ),
    );
    limits
}

#[derive(Clone)]
pub(crate) struct AcpMcpProjection {
    pub(crate) canonical: ResolvedMcpTurnProjection,
    pub(crate) contract: String,
    pub(crate) tool_prefix: &'static str,
    pub(crate) isolation: String,
    server_name: String,
}

impl std::fmt::Debug for AcpMcpProjection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AcpMcpProjection")
            .field("manifest_hash", &self.canonical.manifest_hash)
            .finish()
    }
}
impl PartialEq for AcpMcpProjection {
    fn eq(&self, other: &Self) -> bool {
        self.isolation == other.isolation
    }
}
impl Eq for AcpMcpProjection {}

impl AcpMcpProjection {
    pub(crate) fn new(
        canonical: ResolvedMcpTurnProjection,
        contract: String,
        tool_prefix: &'static str,
    ) -> Result<Self> {
        ensure!(
            !canonical.tools.is_empty() && !canonical.turn_id.is_empty(),
            "ACP MCP requires a non-empty turn projection"
        );
        if tool_prefix == super::acp_provider::GROK_MCP_PREFIX {
            ensure!(
                canonical.tools.iter().all(|tool| {
                    let name = &tool.canonical_callable_name;
                    !name.contains("__") && !name.starts_with('_')
                }),
                "Grok cannot represent one of the selected MCP tool names"
            );
        }
        let isolation = sha256_json(&json!({
            "kind": ADAPTER_KIND, "contract": contract, "toolPrefix": tool_prefix, "turn": canonical.turn_id,
            "workspace": canonical.workspace_id, "manifest": canonical.manifest_hash,
        }))?;
        let server_name = format!("p{}", &isolation[..WIRE_SERVER_NAME_LEN - 1]);
        Ok(Self {
            server_name,
            canonical,
            contract,
            tool_prefix,
            isolation,
        })
    }

    pub(super) fn is_optional(&self) -> bool {
        self.canonical.accepted_capabilities.is_empty()
            && self.canonical.tools.iter().all(|tool| {
                tool.selection_reason == crate::turn_mcp::McpSelectionReason::ImplicitPolicy
                    && tool.capability_id.is_none()
                    // The native MCP record carries no user server capability.
                    // Apps was requested through the explicit system skill.
                    && tool.server_installation_id != crate::turn_mcp::native_tools::NativeToolFamily::Apps.server_id()
            })
    }

    pub(crate) fn facade(
        &self,
        mut limits: CliMcpFacadeProjectionLimits,
    ) -> Result<CliMcpFacadeProjection> {
        limits.max_tools += self.canonical.native_tool_count();
        let tools = self
            .canonical
            .tools
            .iter()
            .map(|tool| {
                Ok(CliMcpFacadeTool::new(
                    tool.canonical_callable_name.clone(),
                    tool.description.clone(),
                    tool.input_schema.clone(),
                    serde_json::to_value(tool.annotations.clone().unwrap_or_default())?,
                )?)
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(CliMcpFacadeProjection::new(tools, limits)?)
    }
}

pub(super) struct AcpMcpLaunch {
    pub projection: AcpMcpProjection,
    pub supervisor: Arc<CliMcpBridgeSupervisor>,
    pub limits: CliMcpRuntimeLimits,
    pub invoker: Arc<dyn TurnMcpInvoker>,
    pub timeout: Duration,
    pub server_metadata: Value,
}

// The facade and session/update have independent IDs. Compare counts only for
// identical projected calls within this single prompt. Never assign a caller's
// ID, permission, status or result to a bridge invocation.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) struct AcpCallSignature {
    name: String,
    arguments: String,
}

#[derive(Default)]
pub(super) struct AcpToolTimeline {
    names: HashMap<String, String>,
    returned: std::sync::Mutex<HashMap<(AcpCallSignature, bool), usize>>,
}

impl AcpToolTimeline {
    fn new(projection: &AcpMcpProjection) -> Self {
        let server = &projection.server_name;
        let mut timeline = Self::from_names(
            &projection.tool_prefix.replace("pioneer", server),
            projection
                .canonical
                .tools
                .iter()
                .map(|tool| tool.canonical_callable_name.as_str()),
        );
        // ACP doesn't standardize the display name for an MCP invocation.
        // Match only the exact, turn-specific server and a projected tool.
        for tool in &projection.canonical.tools {
            let name = &tool.canonical_callable_name;
            for qualified in [
                format!("mcp__{server}__{name}"),
                format!("{server}__{name}"),
                format!("{server}/{name}"),
                format!("{server}: {name}"),
            ] {
                timeline.names.insert(qualified, name.clone());
            }
        }
        timeline
    }

    pub(super) fn from_names<'a>(prefix: &str, names: impl Iterator<Item = &'a str>) -> Self {
        Self {
            names: names
                .map(|name| (format!("{prefix}{name}"), name.to_owned()))
                .collect(),
            ..Default::default()
        }
    }

    pub(super) fn reported_name<'a>(&'a self, update: &Value) -> Option<&'a str> {
        if let (Some(server), Some(tool)) = (
            update["rawInput"]["providerIdentifier"].as_str(),
            update["rawInput"]["toolName"].as_str(),
        ) {
            return self
                .names
                .get(&format!("{server}: {tool}"))
                .map(String::as_str);
        }
        let structured = update["name"]
            .as_str()
            .or_else(|| update["_meta"]["x.ai/tool"]["name"].as_str());
        let name = structured.or_else(|| {
            if !matches!(update["kind"].as_str(), None | Some("other")) {
                return None;
            }
            update["title"]
                .as_str()
                .map(|title| title.strip_prefix("Run ").unwrap_or(title))
        })?;
        self.names.get(name).map(String::as_str)
    }

    pub(super) fn signature(name: &str, arguments: &Value) -> Option<AcpCallSignature> {
        if !arguments.is_object() {
            return None;
        }
        let mut ordered = arguments.clone();
        ordered.sort_all_objects();
        Some(AcpCallSignature {
            name: name.into(),
            arguments: sha256_json(&ordered).ok()?,
        })
    }

    pub(super) fn record(&self, signature: AcpCallSignature, failed: bool) {
        let mut returned = self.returned.lock().unwrap();
        let key = (signature, failed);
        if returned.len() < 512 || returned.contains_key(&key) {
            *returned.entry(key).or_default() += 1;
        }
    }

    pub(super) fn returned_count(&self, signature: &AcpCallSignature, failed: bool) -> usize {
        self.returned
            .lock()
            .unwrap()
            .get(&(signature.clone(), failed))
            .copied()
            .unwrap_or_default()
    }
}

struct AcpTimelineInvoker {
    inner: Arc<dyn TurnMcpInvoker>,
    timeline: Arc<AcpToolTimeline>,
}

#[async_trait::async_trait]
impl TurnMcpInvoker for AcpTimelineInvoker {
    async fn invoke(
        &self,
        invocation: crate::turn_mcp::invoker::TurnMcpInvocation,
        cancellation: CancellationToken,
    ) -> Result<
        crate::turn_mcp::result::CanonicalMcpToolResult,
        crate::turn_mcp::invoker::TurnMcpInvocationError,
    > {
        let signature =
            AcpToolTimeline::signature(&invocation.canonical_callable_name, &invocation.arguments);
        let result = self.inner.invoke(invocation, cancellation).await?;
        if let Some(signature) = signature {
            self.timeline.record(signature, result.is_error);
        }
        Ok(result)
    }
}

pub(super) struct AcpMcpBridge {
    pub(super) timeline: Arc<AcpToolTimeline>,
    launch: CliMcpBridgeLaunch,
    config: AcpMcpLaunch,
    facade: CliMcpFacadeProjection,
    generation: CliMcpProjectionGeneration,
    helper: PathBuf,
    state: Mutex<BridgeState>,
    cancellation: OnceLock<CancellationToken>,
}

#[derive(Default)]
struct BridgeState {
    connection: Option<ConnectedBridge>,
    activation: Option<CliMcpActivationGeneration>,
    retired: bool,
}

struct ConnectedBridge {
    grant: CliMcpBoundGrant,
    handle: CliMcpBridgeFacadeHandle,
    task: Option<JoinHandle<Result<(), CliMcpBridgeServerError>>>,
}

impl AcpMcpBridge {
    pub(super) async fn prepare(
        config: AcpMcpLaunch,
        instance: &CliSessionInstanceId,
        pid: u32,
    ) -> Result<Self> {
        ensure!(
            config.projection.canonical.workspace_id == instance.key().workspace_id,
            "ACP MCP projection belongs to another workspace"
        );
        let facade = config
            .projection
            .facade(config.limits.facade_projection_limits())?;
        let helper = super::config::resolve_current_pioneer_cli_mcp_helper()?;
        let manifest = CliMcpManifestHash::new(config.projection.canonical.manifest_hash.clone())
            .map_err(|error| anyhow::anyhow!("invalid ACP MCP manifest: {error:?}"))?;
        let scope = CliMcpGrantScope::new(instance.clone(), manifest);
        let expiry =
            super::mcp::supervisor::bootstrap_expiry(config.timeout.as_millis().try_into()?)?;
        let launch = config.supervisor.prepare(scope, expiry).await?;
        let result = async {
            config
                .supervisor
                .associate_provider_process(instance, pid, None)
                .await?;
            let staged = config
                .supervisor
                .coordinator()
                .stage_projection(launch.grant_ref(), facade.fingerprint().clone())
                .await
                .map_err(|error| {
                    anyhow::anyhow!("could not stage ACP MCP projection: {error:?}")
                })?;
            Ok::<_, anyhow::Error>(staged.generation)
        }
        .await;
        match result {
            Ok(generation) => Ok(Self {
                timeline: Arc::new(AcpToolTimeline::new(&config.projection)),
                launch,
                config,
                facade,
                generation,
                helper,
                state: Mutex::default(),
                cancellation: OnceLock::new(),
            }),
            Err(error) => {
                config.supervisor.revoke_session_result(instance).await?;
                Err(error)
            }
        }
    }

    pub(super) fn server_name(&self) -> &str {
        &self.config.projection.server_name
    }

    pub(super) fn server(&self) -> Result<Value> {
        stdio_server(
            &self.config.projection.server_name,
            &self.helper,
            self.launch.bootstrap_path(),
            &self.config.server_metadata,
        )
    }

    pub(super) fn is_optional(&self) -> bool {
        self.config.projection.is_optional()
    }

    pub(super) async fn connect(
        &self,
        instance: &CliSessionInstanceId,
        stop_waiting: &CancellationToken,
    ) -> Result<bool> {
        let mut state = self.state.lock().await;
        ensure!(
            !state.retired && state.connection.is_none(),
            "ACP MCP connection was already attempted"
        );
        let Some(attachment) = self
            .config
            .supervisor
            .await_attach_until(
                instance,
                self.config.timeout,
                self.is_optional().then_some(stop_waiting),
            )
            .await?
        else {
            return Ok(false);
        };
        let transport = self.config.supervisor.take_transport(instance).await?;
        let coordinator = self.config.supervisor.coordinator();
        let (handle, facade) = CliMcpBridgeFacadeServer::build(
            transport,
            coordinator.clone(),
            Arc::new(AcpTimelineInvoker {
                inner: self.config.invoker.clone(),
                timeline: self.timeline.clone(),
            }),
            self.generation,
            self.facade.clone(),
            self.config.limits.facade_limits(),
            CliMcpCallContract::AcpSingleTurn,
        )?;
        let grant = attachment.bound_grant;
        state.connection = Some(ConnectedBridge {
            grant: grant.clone(),
            handle,
            task: Some(tokio::spawn(facade.run())),
        });
        tokio::time::timeout(
            self.config.timeout,
            coordinator.wait_projection_ready(&grant, self.generation, self.facade.fingerprint()),
        )
        .await
        .context("ACP agent did not finish initializing the Pioneer MCP connection")?
        .map_err(|error| anyhow::anyhow!("ACP MCP connection did not become ready: {error:?}"))?;
        Ok(true)
    }

    pub(super) async fn reserve(
        &self,
        instance: &CliSessionInstanceId,
        thread: &str,
        turn: &str,
    ) -> Result<CLIAgentRuntimeMcpTurnMetadata> {
        let mut state = self.state.lock().await;
        ensure!(
            !state.retired
                && state.connection.is_some()
                && state.activation.is_none()
                && turn == self.config.projection.canonical.turn_id,
            "ACP MCP grant cannot be reserved for this turn"
        );
        let reservation = self
            .config
            .supervisor
            .coordinator()
            .reserve_turn(self.launch.grant_ref(), self.generation, thread, turn)
            .await
            .map_err(|error| anyhow::anyhow!("ACP MCP reservation failed: {error:?}"))?;
        ensure!(
            self.cancellation.set(reservation.cancellation).is_ok(),
            "ACP MCP grant was already reserved"
        );
        state.activation = Some(reservation.activation_generation);
        Ok(CLIAgentRuntimeMcpTurnMetadata {
            adapter_kind: ADAPTER_KIND.into(),
            manifest_hash: self.config.projection.canonical.manifest_hash.clone(),
            projection_fingerprint: self.facade.fingerprint().as_str().into(),
            provider_contract_fingerprint: self.config.projection.contract.clone(),
            isolation_contract_fingerprint: self.config.projection.isolation.clone(),
            session_generation: instance.generation(),
            projection_activation_generation: reservation.activation_generation.get(),
        })
    }

    pub(super) fn cutoff(&self) {
        if let Some(cancellation) = self.cancellation.get() {
            cancellation.cancel();
        }
    }

    pub(super) async fn activate(
        &self,
        turn: &str,
        session: &str,
        native_turn: &str,
    ) -> Result<()> {
        let state = self.state.lock().await;
        ensure!(
            !state.retired && turn == self.config.projection.canonical.turn_id,
            "ACP MCP grant belongs to another turn"
        );
        let connection = state
            .connection
            .as_ref()
            .context("ACP MCP has no connected helper")?;
        let activation = state
            .activation
            .context("ACP MCP grant has not been reserved")?;
        self.config
            .supervisor
            .coordinator()
            .activate_turn(&connection.grant, activation, session, native_turn)
            .await
            .map_err(|error| anyhow::anyhow!("ACP MCP grant activation failed: {error:?}"))?;
        connection.handle.set_activation(Some(activation)).await;
        Ok(())
    }

    pub(super) fn owns_turn(&self, turn: &str) -> bool {
        self.config.projection.canonical.turn_id == turn
    }

    pub(super) async fn retire(&self, instance: &CliSessionInstanceId) -> Result<()> {
        self.cutoff();
        let mut state = self.state.lock().await;
        state.retired = true;
        let coordinator = self.config.supervisor.coordinator();
        let activation = state.activation;
        if let Some(connection) = state.connection.as_mut() {
            connection.handle.set_activation(None).await;
            if let Some(activation) = activation {
                // Cut active calls before joining the facade server.
                let _ = coordinator
                    .terminal_turn(&connection.grant, activation)
                    .await;
            }
            connection.handle.request_shutdown();
        }
        let outcome = if let Some(connection) = state.connection.as_mut()
            && let Some(task) = connection.task.as_mut()
        {
            let result = task.await;
            connection.task.take();
            Some(result)
        } else {
            None
        };
        // The facade must return its transport before the supervisor will
        // revoke the grant and remove the bootstrap.
        if !self.launch.cleanup_confirmed()
            && !self
                .config
                .supervisor
                .revoke_session_result(instance)
                .await?
            && !self.launch.cleanup_confirmed()
        {
            anyhow::bail!("ACP MCP grant cleanup could not be confirmed");
        }
        if let Some(outcome) = outcome {
            outcome??;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli_runtime::{
        continuation::{CliMcpSessionLaunch, CliSessionLaunchSpec, requires_restart},
        manager::CLIAgentRuntimeSessionStartOptions,
    };
    use crate::turn_mcp::projection::{McpSelectionReason, ResolvedMcpTurnTool};

    fn projection(turn: &str, tool: &str) -> ResolvedMcpTurnProjection {
        let mut projection = ResolvedMcpTurnProjection::empty("workspace", turn);
        projection.tools.push(ResolvedMcpTurnTool {
            canonical_callable_name: String::new(),
            workspace_id: "workspace".into(),
            server_installation_id: "example".into(),
            server_name: "Example".into(),
            raw_tool_name: tool.into(),
            description: None,
            input_schema: json!({"type":"object"}),
            annotations: None,
            timeout_ms: 10_000,
            catalog_version: "1".into(),
            installation_fingerprint: "example".into(),
            schema_fingerprint: String::new(),
            runtime_generation: 1,
            selection_reason: McpSelectionReason::ExplicitTool,
            capability_id: Some("selection".into()),
        });
        projection
            .finalize_identity(projection_limits(Default::default(), "mcp_pioneer_"))
            .unwrap();
        projection
    }

    #[test]
    fn alternate_tool_names_require_the_exact_session_server() {
        let launch = AcpMcpProjection::new(
            projection("turn", "tool"),
            "a".repeat(64),
            crate::cli_runtime::acp_provider::MCP_TOOL_PREFIX,
        )
        .unwrap();
        let timeline = AcpToolTimeline::new(&launch);
        let name = &launch.canonical.tools[0].canonical_callable_name;
        let qualified = format!("mcp__{}__{name}", launch.server_name);
        assert_eq!(
            timeline.reported_name(&json!({"name":qualified})),
            Some(name.as_str())
        );
        assert!(
            timeline
                .reported_name(&json!({"name":format!("mcp__foreign__{name}")}))
                .is_none()
        );
        assert!(timeline.reported_name(&json!({"name":name})).is_none());
    }

    #[test]
    fn only_implicit_tools_can_be_omitted_if_the_agent_ignores_mcp() {
        let mut launch = AcpMcpProjection::new(
            projection("turn", "tool"),
            "a".repeat(64),
            crate::cli_runtime::acp_provider::MCP_TOOL_PREFIX,
        )
        .unwrap();
        assert!(!launch.is_optional());
        launch.canonical.tools[0].selection_reason = McpSelectionReason::ImplicitPolicy;
        assert!(!launch.is_optional());
        launch.canonical.tools[0].capability_id = None;
        assert!(launch.is_optional());
        launch.canonical.tools[0].server_installation_id =
            crate::turn_mcp::native_tools::NativeToolFamily::Apps
                .server_id()
                .into();
        assert!(!launch.is_optional());
    }

    #[test]
    fn session_server_starts_the_pioneer_stdio_helper() {
        let bootstrap = Path::new("profile with spaces/bootstrap");
        let server =
            stdio_server("test_bridge", Path::new("pioneer"), bootstrap, &json!({})).unwrap();
        let args = server["args"]
            .as_array()
            .unwrap()
            .iter()
            .map(|arg| std::ffi::OsString::from(arg.as_str().unwrap()));
        assert_eq!(
            pioneer_cli_mcp_bridge::helper::parse_hidden_helper_args(args)
                .unwrap()
                .as_deref(),
            Some(bootstrap)
        );
    }

    #[test]
    fn each_mcp_turn_replaces_the_process_for_a_new_grant() {
        let make = |turn, tool| {
            CliSessionLaunchSpec::acp(
                CLIAgentRuntimeSessionStartOptions::default(),
                CliMcpSessionLaunch::Acp(
                    AcpMcpProjection::new(
                        projection(turn, tool),
                        "a".repeat(64),
                        crate::cli_runtime::acp_provider::MCP_TOOL_PREFIX,
                    )
                    .unwrap(),
                ),
                None,
                None,
            )
        };
        let first = make("first", "tool_a");
        let second = make("second", "tool_b");
        assert!(requires_restart(&first, &second));
        assert_eq!(first.continuation, second.continuation);
        assert!(requires_restart(&first, &make("second", "tool_a")));
        assert!(!requires_restart(&first, &make("first", "tool_a")));
    }
}
