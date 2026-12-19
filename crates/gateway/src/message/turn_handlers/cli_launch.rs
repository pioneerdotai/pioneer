use super::{CliHistoryRebuild, cli_runtime_context_label, cli_runtime_protocol_kind_label};
use crate::cli_runtime::{
    context::{
        CLIRuntimeContextBuildInput, cli_runtime_mcp_capabilities_input,
        compile_cli_runtime_delivery_plan,
    },
    continuation::{CliMcpSessionLaunch, CliProviderContinuation, CliSessionLaunchSpec},
    manager::{CLIAgentRuntimeSessionKey, CLIAgentRuntimeSessionStartOptions},
};
use pioneer_cli_agent_runtime::instructions::CLIRuntimeElevatedInstructions;
use pioneer_observability::turn_startup::{Stage, stage_sync};
use pioneer_protocol::CLIAgentRuntimeKind;
use uuid::Uuid;

/// A child can continue the parent at a specific answer only if its
/// provider implements that operation. ACP sessions are connection-local.
pub(super) fn supports_child_fork(kind: CLIAgentRuntimeKind) -> bool {
    match kind {
        CLIAgentRuntimeKind::Codex
        | CLIAgentRuntimeKind::Claude
        | CLIAgentRuntimeKind::OpenCode => true,
        CLIAgentRuntimeKind::Acp => false,
    }
}

fn needs_child_fork_check(
    origin: pioneer_protocol::ThreadOriginKind,
    previous_provider: &str,
    selected_provider: &str,
    kind: CLIAgentRuntimeKind,
) -> bool {
    origin == pioneer_protocol::ThreadOriginKind::TaskRun
        && previous_provider == selected_provider
        && supports_child_fork(kind)
}

pub(super) struct CliTurnLaunch<'a> {
    pub(super) mcp: CliMcpSessionLaunch,
    pub(super) budget: pioneer_cli_agent_runtime::NativeEventBudget,
    pub(super) model: &'a str,
    pub(super) kind: CLIAgentRuntimeKind,
}

impl CliTurnLaunch<'_> {
    pub(super) fn rpc_spec(
        &self,
        options: CLIAgentRuntimeSessionStartOptions,
        native_id: Option<String>,
    ) -> CliSessionLaunchSpec {
        let mcp = self.mcp.clone();
        match self.kind {
            CLIAgentRuntimeKind::Codex => CliSessionLaunchSpec::codex(options, mcp, native_id),
            CLIAgentRuntimeKind::OpenCode => {
                CliSessionLaunchSpec::opencode(options, mcp, native_id)
            }
            CLIAgentRuntimeKind::Acp => {
                CliSessionLaunchSpec::acp(options, mcp, native_id, Some(self.model))
            }
            CLIAgentRuntimeKind::Claude => unreachable!("Claude requires a typed continuation"),
        }
        .with_native_event_budget(self.budget)
    }

    pub(super) fn claude_spec(
        &self,
        options: CLIAgentRuntimeSessionStartOptions,
        continuation: CliProviderContinuation,
    ) -> CliSessionLaunchSpec {
        let mcp = self.mcp.clone();
        match continuation {
            CliProviderContinuation::ClaudeNew {
                provider_session_id,
            } => CliSessionLaunchSpec::claude_new(options, mcp, provider_session_id),
            CliProviderContinuation::ClaudeResume {
                provider_session_id,
            } => CliSessionLaunchSpec::claude_resume(options, mcp, provider_session_id),
            CliProviderContinuation::ClaudeFork {
                source_session_id,
                boundary_message_uuid,
                provider_session_id,
            } => CliSessionLaunchSpec::claude_fork(
                options,
                mcp,
                source_session_id,
                boundary_message_uuid,
                provider_session_id,
            ),
            _ => unreachable!("Claude preparation returned a non-Claude continuation"),
        }
        .with_native_event_budget(self.budget)
    }

    /// The admitted snapshot is only a prediction. No binding is written and
    /// no user input is delivered until the final contract matches exactly.
    pub(super) fn early_spec(
        &self,
        options: CLIAgentRuntimeSessionStartOptions,
        binding: Option<&pioneer_crud::CliRuntimeThreadBindingRecord>,
        fresh: bool,
        proposed_id: Uuid,
        key: &CLIAgentRuntimeSessionKey,
    ) -> Option<CliSessionLaunchSpec> {
        let binding = if fresh {
            None
        } else {
            Some(binding.filter(|b| {
                b.workspace_id == key.workspace_id
                    && b.thread_id == key.thread_id
                    && b.runtime_id == key.runtime_id
                    && b.runtime_kind == cli_runtime_protocol_kind_label(self.kind)
                    && b.status == "active"
            })?)
        };
        match self.kind {
            CLIAgentRuntimeKind::Claude => {
                let continuation = if let Some(binding) = binding {
                    let provider = binding.provider_session.as_ref()?;
                    if provider.lifecycle
                        != pioneer_crud::CliRuntimeProviderSessionLifecycle::Verified
                    {
                        // A pending fork needs its authoritative transcript boundary.
                        return None;
                    }
                    CliProviderContinuation::ClaudeResume {
                        provider_session_id: Uuid::parse_str(&provider.provider_session_id).ok()?,
                    }
                } else {
                    CliProviderContinuation::ClaudeNew {
                        provider_session_id: proposed_id,
                    }
                };
                Some(self.claude_spec(options, continuation))
            }
            // An ACP continuation is meaningful only on the original connection.
            CLIAgentRuntimeKind::Acp if !fresh => None,
            _ => Some(self.rpc_spec(options, binding.map(|b| b.native_thread_id.clone()))),
        }
    }
}

impl CliHistoryRebuild {
    /// Governing instructions and conversation history have separate delivery
    /// channels. Both passes use the same compiler and frozen selection.
    pub(super) fn compile_plan(
        &self,
        root: &std::path::Path,
        outcome: &crate::thread::TurnStartOutcome,
        runtime_id: &str,
        cwd: Option<&str>,
        permission_profile: pioneer_protocol::TurnPermissionProfileSnapshot,
        history: Option<&[pioneer_provider::ChatMessage]>,
    ) -> anyhow::Result<pioneer_promt::CompiledInstructionDeliveryPlan> {
        stage_sync(Stage::CliContextBuild, || {
            compile_cli_runtime_delivery_plan(
                root,
                CLIRuntimeContextBuildInput {
                    workspace_id: &outcome.started_notification.workspace_id,
                    thread_id: &outcome.started_notification.thread_id,
                    initiating_thread_id: &self.initiating_thread,
                    turn_id: &outcome.started_notification.turn.id,
                    runtime_id,
                    runtime_label: cli_runtime_context_label(self.runtime_kind),
                    runtime_kind: self.runtime_kind,
                    model: Some(&outcome.materialization.thread.model),
                    cwd,
                    permission_profile,
                    history,
                    selected_skill_names: &self.skills,
                    selected_capabilities: cli_runtime_mcp_capabilities_input(
                        self.projection.as_ref(),
                    ),
                },
            )
        })
    }
}

pub(super) fn cli_provider_instructions(
    plan: &pioneer_promt::CompiledInstructionDeliveryPlan,
) -> anyhow::Result<CLIRuntimeElevatedInstructions> {
    CLIRuntimeElevatedInstructions::try_new(
        plan.provider_instructions.text.clone(),
        plan.provider_instructions.fingerprint.clone(),
    )
}

use super::super::{AbortOnDropMessageTask, MessageProcessor, spawn_message_task};
use super::ExecutionAuthorizationAdmission;
use crate::cli_runtime::manager::StartingCliSession;
use pioneer_protocol::{AgentExecutionBackend, ThreadMode, TurnPermissionProfileSelection};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio_util::sync::CancellationToken;

type LaunchKey = (String, String, String);
pub(in crate::message) type LaunchJob = AbortOnDropMessageTask<Option<Preparation>>;

pub(in crate::message) enum Preparation {
    Agent(Box<PreparedLaunch>),
    Ask(Box<super::super::ask::PreparedAsk>),
}

pub(super) async fn finish_agent_preparation(
    job: Option<LaunchJob>,
) -> Option<Box<PreparedLaunch>> {
    let mut job = job?;
    match pioneer_observability::turn_startup::time_current_stage(
        Stage::CliPreflightJoin,
        job.join(),
    )
    .await
    .ok()??
    {
        Preparation::Agent(prepared) => Some(prepared),
        Preparation::Ask(_) => None,
    }
}

#[derive(Clone, Debug)]
pub(in crate::message) struct ReservedChild {
    pub(in crate::message) thread: String,
    pub(in crate::message) turn: String,
}

#[derive(Default)]
struct Launches {
    by_request: HashMap<LaunchKey, Entry>,
    by_target: HashMap<LaunchKey, LaunchKey>,
}

impl Launches {
    fn remove(&mut self, key: &LaunchKey) -> Option<LaunchJob> {
        let entry = self.by_request.remove(key)?;
        self.by_target.remove(&entry.target);
        entry.owner.cancel();
        Some(entry.job)
    }
}

struct Entry {
    target: LaunchKey,
    claimed: bool,
    child: Option<ReservedChild>,
    job: LaunchJob,
    owner: Arc<CancellationToken>,
}

/// Only spans the handoff from the authenticated RPC to its own execution
/// (possibly on a detached Composer child). No process or prompt cache.
#[derive(Clone, Default)]
pub(in crate::message) struct TurnPreparation(Arc<Mutex<Launches>>);

pub(in crate::message) struct IngressGuard {
    launches: TurnPreparation,
    key: LaunchKey,
    owner: Arc<CancellationToken>,
}

impl Drop for IngressGuard {
    fn drop(&mut self) {
        let mut entries = self.launches.0.lock().expect("turn preparation poisoned");
        if entries
            .by_request
            .get(&self.key)
            .is_some_and(|e| Arc::ptr_eq(&e.owner, &self.owner))
        {
            entries.remove(&self.key);
        }
    }
}

impl IngressGuard {
    // Successful detached admission can finish before the executor gets
    // scheduled. Stop waiting at pickup, shutdown or the owner lease deadline.
    pub(super) fn handoff(self, shutdown: CancellationToken) {
        if self.owner.is_cancelled() {
            return;
        }
        tokio::spawn(async move {
            let lease = std::time::Duration::from_secs(
                super::super::TURN_EXECUTION_OWNER_LEASE_SECONDS as u64,
            );
            tokio::select! {
                _ = self.owner.cancelled() => {},
                _ = shutdown.cancelled() => {},
                _ = tokio::time::sleep(lease) => {},
            }
            drop(self);
        });
    }
}

impl TurnPreparation {
    fn register(
        &self,
        key: LaunchKey,
        child: Option<ReservedChild>,
        start: impl std::future::Future<Output = Option<Preparation>> + Send + 'static,
    ) -> Option<IngressGuard> {
        let mut entries = self.0.lock().expect("turn preparation poisoned");
        let target = child.as_ref().map_or_else(
            || key.clone(),
            |child| (key.0.clone(), child.thread.clone(), child.turn.clone()),
        );
        if entries.by_request.contains_key(&key) || entries.by_target.contains_key(&target) {
            return None;
        }
        entries.by_target.insert(target.clone(), key.clone());
        let owner = Arc::new(CancellationToken::new());
        entries.by_request.insert(
            key.clone(),
            Entry {
                target,
                claimed: false,
                child,
                job: spawn_message_task(start),
                owner: owner.clone(),
            },
        );
        Some(IngressGuard {
            launches: self.clone(),
            key,
            owner,
        })
    }

    pub(in crate::message) fn take_child(
        &self,
        workspace: &str,
        parent: &str,
        launch: &str,
    ) -> Option<ReservedChild> {
        self.0
            .lock()
            .expect("turn preparation poisoned")
            .by_request
            .get_mut(&(workspace.to_owned(), parent.to_owned(), launch.to_owned()))?
            .child
            .take()
    }

    pub(in crate::message) fn pickup(
        &self,
        workspace: &str,
        thread: &str,
        turn: &str,
    ) -> Option<IngressGuard> {
        let key = (workspace.to_owned(), thread.to_owned(), turn.to_owned());
        let mut entries = self.0.lock().expect("turn preparation poisoned");
        let entry = entries.by_request.get_mut(&key)?;
        // A second delivery of the same task must not revoke the guard
        // held by the executor already preparing the child.
        if entry.claimed {
            return None;
        }
        entry.claimed = true;
        entry.owner.cancel();
        entry.owner = Arc::new(CancellationToken::new());
        Some(IngressGuard {
            launches: self.clone(),
            key,
            owner: entry.owner.clone(),
        })
    }

    // A provider can claim only its actual execution target, never a
    // different child or recovery turn that happens to share a parent.
    pub(in crate::message) fn take_target(
        &self,
        workspace: &str,
        thread: &str,
        turn: &str,
    ) -> Option<LaunchJob> {
        let mut entries = self.0.lock().expect("turn preparation poisoned");
        let key = entries
            .by_target
            .get(&(workspace.into(), thread.into(), turn.into()))?
            .clone();
        entries.remove(&key)
    }
}

use super::{PreparedCliRuntimeCombinedPreflight, TurnExecutionAuthority, TurnStartParams};
use crate::authorization::ExecutionAdmissionEntryPoint;
use crate::cli_runtime::skills::CliRuntimeCapabilityPartition;

// A speculative rejection must not write an audit row for a child that
// may never be admitted. Publish only once the real request matches.
pub(super) enum PendingAudit {
    Resolution(&'static str, Vec<pioneer_protocol::TurnRejectedCapability>),
    Client(crate::cli_mcp_client_validation::CliMcpClientValidationEvidence),
}

impl PendingAudit {
    pub(super) async fn publish(
        self,
        store: &pioneer_crud::CrudStore,
        workspace: &str,
        params: &TurnStartParams,
        runtime_id: &str,
        kind: CLIAgentRuntimeKind,
    ) {
        use crate::cli_mcp_client_validation as audit;
        let context = audit::CliMcpClientValidationAuditContext {
            workspace_id: Some(workspace),
            thread_id: params.thread_id.trim(),
            turn_id: &params.turn_id,
            runtime_id,
        };
        match self {
            Self::Resolution(code, rejected) => {
                audit::persist_cli_mcp_materialization_rejections(
                    store,
                    context,
                    super::cli_mcp_client_target(kind),
                    code,
                    &rejected,
                )
                .await
            }
            Self::Client(evidence) => {
                let _ =
                    audit::validate_cli_mcp_client_request_durably(store, context, evidence).await;
            }
        }
    }
}

type Preflight = Result<PreparedCliRuntimeCombinedPreflight, super::TurnStartFailure>;

pub(in crate::message) struct PreparedLaunch {
    plugin_selection: Option<pioneer_protocol::PluginSelectionSnapshot>,
    plugin_guards: Vec<tokio::sync::OwnedMutexGuard<()>>,
    admission: ExecutionAuthorizationAdmission,
    config: pioneer_config::EffectiveGatewayCliAgentRuntimeInstanceConfig,
    partition: CliRuntimeCapabilityPartition,
    native: Vec<String>,
    model: String,
    target: (String, String),
    preflight: Preflight,
    audit: Option<PendingAudit>,
    starting: Option<StartingCliSession>,
    proposed_id: Uuid,
}

impl PreparedLaunch {
    pub(super) fn take_plugin_guards(
        &mut self,
        workspace: &str,
        selection: &pioneer_protocol::PluginSelectionSnapshot,
    ) -> Option<Vec<tokio::sync::OwnedMutexGuard<()>>> {
        (self.admission.workspace_id() == workspace
            && self.plugin_selection.as_ref() == Some(selection)
            && self.plugin_guards.len() == selection.parents.len())
        .then(|| std::mem::take(&mut self.plugin_guards))
    }

    pub(super) fn accept(
        self,
        authority: &TurnExecutionAuthority,
        config: &pioneer_config::EffectiveGatewayCliAgentRuntimeInstanceConfig,
        partition: &CliRuntimeCapabilityPartition,
        plugins: Option<&pioneer_protocol::PluginSelectionSnapshot>,
        native: &[(
            crate::turn_mcp::native_tools::NativeToolFamily,
            pioneer_tools::ConfiguredToolSpec,
        )],
        model: &str,
        thread: &str,
        turn: &str,
    ) -> Option<(
        Preflight,
        Option<StartingCliSession>,
        Uuid,
        Option<PendingAudit>,
    )> {
        let a = &self.admission;
        let same_owner = match authority {
            TurnExecutionAuthority::Fresh(current) => {
                a.initiating_principal_id() == current.initiating_principal_id()
                    && a.root_thread_id() == current.root_thread_id()
                    && a.permission_profile_cap() == current.permission_profile_cap()
            }
            TurnExecutionAuthority::Durable { context, .. } => {
                a.initiating_principal_id() == context.initiating_principal_id()
                    && a.root_thread_id() == context.root_thread_id()
                    && a.permission_profile_cap() == context.permission_profile_cap()
            }
        };
        if !same_owner
            || a.policy_provenance().1 != authority.source().policy_revision()
            || &self.config != config
            || &self.partition != partition
            || self.plugin_selection.as_ref() != plugins
            || self.model != model
            || self.target.0 != thread
            || self.target.1 != turn
            || !self
                .native
                .iter()
                .eq(native.iter().map(|(_, tool)| &tool.spec.name))
        {
            return None;
        }
        Some((self.preflight, self.starting, self.proposed_id, self.audit))
    }
}

impl MessageProcessor {
    pub(in crate::message) fn begin_provider_preparation(
        &self,
        admission: &ExecutionAuthorizationAdmission,
        thread: &pioneer_protocol::Thread,
        params: &TurnStartParams,
        entry: ExecutionAdmissionEntryPoint,
    ) -> Option<IngressGuard> {
        let mode = params.mode.unwrap_or(thread.mode);
        if mode == ThreadMode::Message
            || admission.workspace_id() != thread.workspace_id
            || admission.target_thread_id() != thread.id
            || params.thread_id.trim() != thread.id
        {
            return None;
        }
        let id = (
            thread.workspace_id.clone(),
            thread.id.clone(),
            params.turn_id.clone(),
        );
        // This is an in-memory proposal. Only the normal Task executor can
        // persist it, after it has claimed a new run. Replays use durable IDs.
        let child = (thread.origin_kind.composer_execution_mode()
            == pioneer_protocol::ThreadComposerExecutionMode::DetachedTask)
            .then(|| ReservedChild {
                thread: pioneer_protocol::generate_id(21),
                turn: pioneer_protocol::generate_id(21),
            });
        let (runtime, kind) = match &params.execution_backend {
            Some(AgentExecutionBackend::CLIAgentRuntime {
                runtime_id,
                runtime_kind,
            }) if !mode.is_media() => (runtime_id, *runtime_kind),
            None | Some(AgentExecutionBackend::ApiProvider { .. }) => {
                pioneer_observability::turn_startup::set_runtime(
                    &params.turn_id,
                    pioneer_observability::turn_startup::Runtime::Native,
                );
                let registry = self.provider_registry.clone();
                let workspace = thread.workspace_id.clone();
                let provider = match &params.execution_backend {
                    Some(AgentExecutionBackend::ApiProvider { provider }) => provider.clone(),
                    _ => params
                        .model_provider
                        .as_ref()
                        .unwrap_or(&thread.model_provider)
                        .clone(),
                };
                // Populate the shared provider registry. The normal authority
                // lookup still verifies the active configuration at dispatch.
                return self.turn_preparation.register(id, child, async move {
                    let key = pioneer_observability::turn_startup::current_key();
                    let queued = std::time::Instant::now();
                    let _ = pioneer_observability::work::spawn_blocking(move || {
                        pioneer_observability::turn_startup::scope_sync(key, || {
                            pioneer_observability::turn_startup::record_current_duration(
                                Stage::GatewayWorkerWait,
                                queued.elapsed(),
                            );
                            stage_sync(Stage::ProviderPrepare, || {
                                registry.get_or_create_for_workspace(&workspace, &provider)
                            })
                        })
                    })
                    .await;
                    None
                });
            }
            _ => return None,
        };
        pioneer_observability::turn_startup::set_runtime(
            &params.turn_id,
            super::startup_runtime(kind),
        );
        let key = CLIAgentRuntimeSessionKey::new(&thread.workspace_id, runtime, &thread.id).ok()?;
        let processor = self.clone();
        let admission = admission.clone();
        let provider = super::cli_runtime_provider_key(runtime);
        if params
            .model_provider
            .as_deref()
            .map(str::trim)
            .is_some_and(|p| !p.is_empty() && p != provider)
        {
            return None;
        }
        let check_child_fork =
            needs_child_fork_check(thread.origin_kind, &thread.model_provider, &provider, kind);
        let model = params.model.as_ref().unwrap_or(&thread.model).clone();
        // Keep payloads, audio, and artifact bytes out of process preparation.
        let request = TurnStartParams {
            input: Vec::new(),
            model_provider: Some(provider),
            thread_id: params.thread_id.clone(),
            turn_id: params.turn_id.clone(),
            mode: Some(mode),
            model: params.model.clone(),
            permission_profile: params.permission_profile.clone(),
            sandbox_policy: params.sandbox_policy.clone(),
            capabilities: params.capabilities.clone(),
            execution_backend: params.execution_backend.clone(),
            cli_runtime_options: params.cli_runtime_options.clone(),
            service_mode: params.service_mode.clone(),
            context_authority: params.context_authority.clone(),
            context_window: params.context_window,
            agent_delegation_routes: params.agent_delegation_routes.clone(),
            agent_launch: params.agent_launch.clone(),
            reply_to_turn_id: params.reply_to_turn_id.clone(),
            mentioned_principal_ids: params.mentioned_principal_ids.clone(),
            reasoning: params.reasoning.clone(),
        };
        self.turn_preparation
            .register(id, child.clone(), async move {
                let _stage = pioneer_observability::turn_startup::current_stage(Stage::CliPrestart);
                if mode == ThreadMode::Chat {
                    let mut request = request;
                    super::super::message_turn::normalize_tool_free_turn_params(&mut request)
                        .ok()?;
                    let mut admission = admission;
                    let provider = request.model_provider.as_ref()?;
                    processor
                        .admit_composite_execution_request(
                            &mut admission,
                            entry,
                            Vec::new(),
                            &key.workspace_id,
                            &key.thread_id,
                            provider,
                            &model,
                            &request,
                            &[],
                        )
                        .await
                        .ok()?;
                    let security = Self::initial_turn_security(
                        &request,
                        key.workspace_id.clone(),
                        provider.clone(),
                        pioneer_protocol::ask_turn_permission_profile(),
                    )
                    .ok()?;
                    if !security.permission_profile.denies_all_actions() {
                        return None;
                    }
                    return super::super::ask::prestart(
                        &processor,
                        &key.workspace_id,
                        &key.runtime_id,
                        security.backend.execution_backend,
                        model,
                        super::requested_reasoning_effort(&request),
                    )
                    .await
                    .ok()
                    .map(|ready| Preparation::Ask(Box::new(ready)));
                }
                processor
                    .prepare_ingress_launch(
                        admission,
                        model,
                        check_child_fork,
                        request,
                        entry,
                        key,
                        kind,
                        child,
                    )
                    .await
                    .map(|launch| Preparation::Agent(Box::new(launch)))
            })
    }

    async fn prepare_ingress_launch(
        &self,
        mut admission: ExecutionAuthorizationAdmission,
        model: String,
        check_child_fork: bool,
        mut params: TurnStartParams,
        entry: ExecutionAdmissionEntryPoint,
        key: CLIAgentRuntimeSessionKey,
        kind: CLIAgentRuntimeKind,
        child: Option<ReservedChild>,
    ) -> Option<PreparedLaunch> {
        let mode = params.mode?;
        let manager = self.cli_runtime_manager.as_ref()?;
        let config = self
            .load_cli_runtime_instances()
            .ok()?
            .into_iter()
            .find(|r| {
                r.enabled
                    && r.id == key.runtime_id
                    && super::cli_runtime_kind_matches_config(kind, r.kind)
            })?;
        let normalized = self
            .normalize_turn_skill_capabilities(&key.workspace_id, &params.capabilities)
            .await
            .ok()?;
        if admission.uses_scoped_collaboration_policy() {
            self.enforce_scoped_skill_capability_projection(
                &key.workspace_id,
                &normalized.execution,
            )
            .await
            .ok()?;
        }
        params.capabilities = normalized.execution;
        super::project_plugin_root_launch(&mut params, &normalized.plugin_capability_ids).ok()?;
        super::validate_root_agent_launch_capabilities(&params).ok()?;
        self.validate_turn_skill_capabilities(&key.workspace_id, &params.capabilities)
            .await
            .ok()?;
        let provider = params.model_provider.as_ref()?;
        self.admit_composite_execution_request(
            &mut admission,
            entry,
            Vec::new(),
            &key.workspace_id,
            &key.thread_id,
            provider,
            &model,
            &params,
            &params.capabilities,
        )
        .await
        .ok()?;
        // The authoritative admission takes these same guards. Never lock a
        // parent twice or launch against an unguarded package revision.
        let plugin_selection = normalized.plugin_selection;
        let plugin_guards = if let Some(snapshot) = &plugin_selection {
            super::super::packages::acquire_plugin_selection_admission(
                self.crud_store.as_ref(),
                &self.plugin_mutation_locks,
                &key.workspace_id,
                snapshot,
            )
            .await
            .ok()?
        } else {
            Vec::new()
        };
        if let Some(child) = child {
            params.turn_id = child.turn;
            params.thread_id = child.thread;
        }
        let authority = TurnExecutionAuthority::Fresh(admission.clone());
        let partition =
            crate::cli_runtime::skills::partition_cli_runtime_capabilities(&params.capabilities)
                .ok()?;
        let definitions = self
            .cli_native_tool_definitions(&authority, &params, mode)
            .await
            .ok()?;
        let native = definitions
            .iter()
            .map(|(_, tool)| tool.spec.name.clone())
            .collect();
        let mut audit = None;
        let (preflight, binding) = tokio::join!(
            self.prepare_cli_runtime_combined_preflight(
                &key.workspace_id,
                &model,
                &params,
                &key.runtime_id,
                kind,
                &config,
                partition.clone(),
                definitions,
                partition.has_mcp(),
                true,
                Some(&mut audit),
            ),
            self.crud_store
                .get_cli_runtime_thread_binding(&key.thread_id)
        );
        let proposed_id = Uuid::new_v4();
        let mut prepared = PreparedLaunch {
            plugin_selection,
            plugin_guards,
            admission,
            config,
            partition,
            native,
            model,
            target: (params.thread_id.clone(), params.turn_id.clone()),
            preflight,
            audit,
            proposed_id,
            starting: None,
        };
        if prepared.preflight.is_ok()
            && !manager.has_session_owner(&key)
            && let Ok(binding) = binding
            // With no child binding the first direct turn may need a
            // management process or Claude fork arguments. Keep preflight
            // but avoid starting a blank session that would be discarded.
            && !(check_child_fork && binding.is_none())
        {
            prepared.starting = self
                .start_ingress_process(&prepared, &params, &key, kind, binding.as_ref())
                .await;
        }
        Some(prepared)
    }

    async fn start_ingress_process(
        &self,
        prepared: &PreparedLaunch,
        params: &TurnStartParams,
        key: &CLIAgentRuntimeSessionKey,
        kind: CLIAgentRuntimeKind,
        binding: Option<&pioneer_crud::CliRuntimeThreadBindingRecord>,
    ) -> Option<StartingCliSession> {
        let manager = self.cli_runtime_manager.as_ref()?;
        let profile = prepared.admission.cap_permission_profile(
            &pioneer_protocol::resolve_turn_permission_profile(params.permission_profile.as_ref()),
        );
        let snapshot = Self::initial_turn_security(
            params,
            key.workspace_id.clone(),
            params.model_provider.clone()?,
            profile.clone(),
        )
        .ok()?;
        let adapter = crate::cli_runtime::permissions::adapt_cli_runtime_permissions_for_turn(
            kind,
            Some(&TurnPermissionProfileSelection { mode: profile.mode }),
            params.cli_runtime_options.clone(),
        );
        let proxy = self
            .prepare_cli_runtime_proxy_url(&key.workspace_id, &key.runtime_id)
            .await
            .ok()?;
        let cwd = &snapshot.sandbox.cwd;
        let p = prepared.preflight.as_ref().ok()?;
        // A prepared selection lists every candidate, including disabled
        // leaves. Mirror the native bindings that will be committed, but
        // never give this provisional snapshot the authority of "ready".
        let mut plugins = prepared.plugin_selection.clone();
        if let Some(snapshot) = plugins.as_mut() {
            snapshot.children.retain(|child| {
                if child.kind == "skill" {
                    p.plan
                        .skill_bindings
                        .iter()
                        .any(|binding| binding.skill_id.as_str() == child.id)
                } else {
                    p.plan.mcp_projection.as_ref().is_some_and(|projection| {
                        projection
                            .tools
                            .iter()
                            .any(|tool| tool.server_installation_id == child.id)
                    })
                }
            });
        }
        let mut options = CLIAgentRuntimeSessionStartOptions {
            plugin_selection: plugins,
            cwd: Some(cwd.into()),
            approval_policy: Some(adapter.output.approval_policy),
            env: crate::cli_runtime::config::proxy_env(proxy.as_deref()),
            ..Default::default()
        };
        if kind == CLIAgentRuntimeKind::Claude || prepared.plugin_selection.is_some() {
            options.selected_skills =
                crate::cli_runtime::skills::restore_cli_runtime_selected_skills(
                    &prepared.config,
                    kind,
                    &p.plan.skill_bindings,
                    &self
                        .artifact_runtime_home
                        .join(pioneer_skills::EXTERNAL_RUNTIME_RECEIPT_FILE_NAME),
                    prepared.plugin_selection.as_ref(),
                )
                .ok()?;
        }
        if matches!(kind, CLIAgentRuntimeKind::Claude | CLIAgentRuntimeKind::Acp) {
            let skills = crate::cli_runtime::context::explicit_cli_skill_names(
                &params.capabilities,
                &p.plan.skill_install_plans,
            );
            let plan = compile_cli_runtime_delivery_plan(
                &self.artifact_runtime_home,
                CLIRuntimeContextBuildInput {
                    workspace_id: &key.workspace_id,
                    thread_id: &params.thread_id,
                    initiating_thread_id: prepared.admission.root_thread_id(),
                    turn_id: &params.turn_id,
                    runtime_id: &key.runtime_id,
                    runtime_label: cli_runtime_context_label(kind),
                    runtime_kind: kind,
                    model: Some(&prepared.model),
                    cwd: Some(cwd),
                    permission_profile: profile,
                    history: None,
                    selected_skill_names: &skills,
                    selected_capabilities: cli_runtime_mcp_capabilities_input(
                        p.plan.mcp_projection.as_ref(),
                    ),
                },
            )
            .ok()?;
            options.elevated_instructions = Some(cli_provider_instructions(&plan).ok()?);
        }
        let mcp = match kind {
            CLIAgentRuntimeKind::Codex => p
                .codex_mcp_launch_projection
                .clone()
                .map(CliMcpSessionLaunch::Codex),
            CLIAgentRuntimeKind::Claude => p
                .claude_mcp_launch_projection
                .clone()
                .map(CliMcpSessionLaunch::Claude),
            CLIAgentRuntimeKind::OpenCode => p
                .opencode_mcp_launch_projection
                .clone()
                .map(CliMcpSessionLaunch::OpenCode),
            CLIAgentRuntimeKind::Acp => p
                .acp_mcp_launch_projection
                .clone()
                .map(CliMcpSessionLaunch::Acp),
        }
        .unwrap_or_default();
        let launch = CliTurnLaunch {
            mcp,
            kind,
            model: &prepared.model,
            budget: prepared.admission.native_event_resource_budget(),
        };
        let fresh = kind == CLIAgentRuntimeKind::Acp
            || binding.is_none_or(|b| {
                b.runtime_id != key.runtime_id
                    || b.runtime_kind != cli_runtime_protocol_kind_label(kind)
            });
        let spec = launch.early_spec(options, binding, fresh, prepared.proposed_id, key)?;
        manager
            .begin_ingress_session(key, spec)
            .await
            .ok()
            .flatten()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn direct_child_fork_check_depends_on_runtime_and_provider_continuity() {
        use pioneer_protocol::ThreadOriginKind::{Collaborative, Pioneer, TaskRun};
        for kind in [
            CLIAgentRuntimeKind::Codex,
            CLIAgentRuntimeKind::Claude,
            CLIAgentRuntimeKind::OpenCode,
            CLIAgentRuntimeKind::Acp,
        ] {
            assert_eq!(
                needs_child_fork_check(TaskRun, "a", "a", kind),
                kind != CLIAgentRuntimeKind::Acp
            );
            assert!(!needs_child_fork_check(TaskRun, "a", "b", kind));
            for parent in [Collaborative, Pioneer] {
                assert!(!needs_child_fork_check(parent, "a", "a", kind));
            }
        }
    }

    #[tokio::test]
    async fn early_cli_launch_handoff_is_single_use_and_scoped_to_its_owner() {
        let launches = TurnPreparation::default();
        let key = ("w".to_string(), "t".to_string(), "turn".to_string());

        let request = launches
            .register(
                key.clone(),
                Some(ReservedChild {
                    thread: "execution".into(),
                    turn: "actual".into(),
                }),
                async { None },
            )
            .unwrap();
        assert!(
            launches
                .register(key.clone(), None, async { None })
                .is_none()
        );
        assert!(launches.pickup("other", "t", "turn").is_none());
        let child = launches.pickup("w", "t", "turn").unwrap();
        assert!(launches.pickup("w", "t", "turn").is_none());
        drop(request);
        assert!(launches.take_child("other", "t", "turn").is_none());
        let target = launches.take_child("w", "t", "turn").unwrap();
        assert_eq!(
            (target.thread.as_str(), target.turn.as_str()),
            ("execution", "actual")
        );
        assert!(launches.take_child("w", "t", "turn").is_none());
        assert!(launches.take_target("w", "t", "turn").is_none());
        assert!(launches.take_target("w", "execution", "turn").is_none());
        let mut job = launches.take_target("w", "execution", "actual").unwrap();
        assert!(job.join().await.unwrap().is_none());
        assert!(launches.take_target("w", "execution", "actual").is_none());
        let retry = launches.register(key, None, async { None }).unwrap();
        drop(child);
        assert!(launches.take_target("w", "t", "turn").is_some());
        drop(retry);
    }

    #[tokio::test]
    async fn early_cli_launch_aborted_admission_or_shutdown_stops_unclaimed_job() {
        for detached in [false, true] {
            let launches = TurnPreparation::default();
            let shutdown = CancellationToken::new();
            let (done, receiver) = tokio::sync::oneshot::channel::<()>();
            let request = launches
                .register(("w".into(), "t".into(), "turn".into()), None, async move {
                    let _done = done;
                    std::future::pending().await
                })
                .unwrap();
            if detached {
                request.handoff(shutdown.clone());
                shutdown.cancel();
            } else {
                drop(request);
            }
            assert!(
                tokio::time::timeout(std::time::Duration::from_secs(3), receiver)
                    .await
                    .unwrap()
                    .is_err()
            );
            let state = launches.0.lock().unwrap();
            assert!(state.by_request.is_empty() && state.by_target.is_empty());
        }
    }
}
