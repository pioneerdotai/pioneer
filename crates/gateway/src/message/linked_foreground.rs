//! A linked continuation is a normal foreground turn. The history owner
//! retains the only visible conversation; only the chosen executor receives
//! a runtime lease. Both use the caller's immutable turn ID.
use super::{
    MessageProcessor, RequestContext, agent_action_tools, events, linked_tasks::Address,
    message_turn, methods,
};
use crate::authorization::{
    ExecutionAuthorizationAdmission, ExecutionAuthorizationContext, ResourceAction,
};
use anyhow::{Context, Result, bail, ensure};
use pioneer_crud::{LinkedTaskReference as Reference, LinkedTurnBinding as Binding};
use pioneer_protocol::{
    linked_tasks::{ForegroundOperation as Op, *},
    *,
};
use sha2::{Digest, Sha256};

/// A linked execution continues a Task conversation under the link grant.
/// It is not a direct local user conversation for post-turn extraction.
/// Do not invent a local task ID or principal for the execution shadow.
pub(super) fn continuation_hooks() -> pioneer_agent::AgentTurnHookRuntimeContext {
    pioneer_agent::AgentTurnHookRuntimeContext {
        mode: pioneer_hooks::HookContextMode::Task,
        ..Default::default()
    }
}

fn digest(launch: &ForegroundLaunch) -> Result<String> {
    Ok(hex::encode(Sha256::digest(serde_json::to_vec(launch)?)))
}
fn ensure_text(turn: &TurnStartParams) -> Result<()> {
    ensure!(!turn.turn_id.trim().is_empty() && turn.turn_id.len()<=128 &&
        turn.mode.is_some_and(|mode|mode.uses_text_model()) && (turn.capabilities.is_empty() || turn.mode==Some(ThreadMode::Agent)) &&
        turn.service_mode.is_none() && turn.context_authority.is_none() && turn.context_window.is_none() &&
        turn.agent_delegation_routes.is_empty() && turn.agent_launch.is_none() && turn.cli_runtime_options.is_none() &&
        turn.mentioned_principal_ids.is_empty() &&
        !turn.input.is_empty() && turn.input.iter().all(|input| matches!(input,UserInput::Text{text,text_elements} if !text.trim().is_empty() && text_elements.is_empty())),
        "only plain conversation input is supported");
    Ok(())
}

fn terminal(turn: &Turn) -> bool {
    matches!(
        turn.status,
        TurnStatus::Completed | TurnStatus::Failed | TurnStatus::Interrupted
    )
}
impl MessageProcessor {
    pub(super) fn continue_linked_view<'a>(
        &'a self,
        c: &'a RequestContext,
        r: &'a Reference,
        thread: &'a str,
        run: &'a str,
        method: &'a str,
        value: serde_json::Value,
    ) -> super::MessageFuture<'a, Result<TurnStartResponse>> {
        super::message_future(async move {
            self.authorize_linked_view(c, r, ResourceAction::AgentTurnStart)
                .await?;
            self.authorize_linked_view(c, r, ResourceAction::ThreadRead)
                .await?;
            let revision = self.current_authorization_revision().await?;
            let admission = ExecutionAuthorizationAdmission::from_revalidated_thread(
                c,
                &r.workspace_id,
                &r.root_thread_id,
                &r.root_thread_id,
                revision,
            )?;
            let (mut turn, identity, resources) = if method == methods::TURN_START_LINKED {
                let request: LinkedComposerStart = serde_json::from_value(value)?;
                ensure!(
                    request.target.gateway_id == r.gateway_id
                        && request.target.publication_id == r.publication,
                    "continuation outside linked thread"
                );
                let catalog = self
                    .composer_targets(
                        c,
                        &r.workspace_id,
                        ComposerTargetsParams {
                            resources: Default::default(),
                            model_presentation: false,
                            thread_id: thread.to_owned(),
                            gateway_id: Some(r.gateway_id.clone()),
                            publication_id: Some(r.publication.clone()),
                        },
                    )
                    .await
                    .map_err(|_| anyhow::anyhow!("unavailable workspace"))?;
                ensure!(
                    catalog
                        .executors
                        .iter()
                        .any(|e| e.identity == request.identity
                            && Some(&e.executor.provider_id)
                                == request.turn.model_provider.as_ref()
                            && e.executor
                                .models
                                .iter()
                                .any(|m| Some(&m.id) == request.turn.model.as_ref())),
                    "unpublished executor"
                );
                (request.turn, Some(request.identity), request.resources)
            } else {
                (
                    serde_json::from_value::<TurnStartParams>(value)?,
                    None,
                    Default::default(),
                )
            };
            // The ordinary CLI composer mirrors reasoning in runtime options.
            // Normalize only that exact duplicate before validating the wire
            // contract. No runtime override can cross the link.
            if identity.is_none()
                && matches!(
                    turn.execution_backend.as_ref(),
                    Some(AgentExecutionBackend::CLIAgentRuntime { .. })
                )
                && let Some(options) = turn.cli_runtime_options.take()
            {
                ensure!(
                    options.sandbox.is_none()
                        && options.summary.is_none()
                        && options.personality.is_none()
                        && options.steer_if_active.is_none()
                        && options.effort.as_ref() == turn.reasoning.as_ref().map(|r| &r.effort),
                    "unsupported runtime options"
                );
            }
            ensure_text(&turn)?;
            ensure!(turn.thread_id == thread, "wrong linked view");
            if let Some(backend) = turn.execution_backend.take() {
                ensure!(identity.is_none(), "unexpected remote backend");
                let provider = match backend {
                    AgentExecutionBackend::CLIAgentRuntime { runtime_id, .. } => {
                        format!("cli_runtime:{runtime_id}")
                    }
                    AgentExecutionBackend::ApiProvider { provider } => provider,
                    AgentExecutionBackend::ACPAgentRuntime { .. } => bail!("unsupported runtime"),
                };
                ensure!(
                    turn.model_provider.as_ref().is_none_or(|p| *p == provider),
                    "conflicting selection"
                );
                turn.model_provider = Some(provider);
            }
            let provider = turn.model_provider.as_ref().context("provider required")?;
            let runtime = if provider.starts_with("cli_runtime:") {
                ResourceAction::CliRuntimeUse
            } else {
                ResourceAction::ProviderUse
            };
            let mut actions = Vec::new();
            for action in [
                ResourceAction::AgentTurnStart,
                ResourceAction::AgentExecutionObserve,
                ResourceAction::AgentExecutionCancel,
                ResourceAction::AgentRequestObserve,
                ResourceAction::AgentRequestRespond,
                ResourceAction::ThreadRead,
                ResourceAction::MessageCreate,
                ResourceAction::SkillUse,
                ResourceAction::McpUse,
                runtime,
            ] {
                if admission
                    .project_root_action(&self.crud_store, action)
                    .await?
                {
                    actions.push(action.safe_name().to_owned())
                } else {
                    ensure!(
                        action != runtime && action != ResourceAction::AgentTurnStart,
                        "execution forbidden"
                    )
                }
            }
            let permissions = if turn.mode.is_some_and(|mode| mode.is_tool_free()) {
                pioneer_protocol::ask_turn_permission_profile()
            } else {
                admission.cap_permission_profile(&resolve_turn_permission_profile(
                    turn.permission_profile.as_ref(),
                ))
            };
            let security = Self::initial_turn_security(
                &turn,
                r.workspace_id.clone(),
                provider.clone(),
                permissions.clone(),
            )
            .map_err(|_| anyhow::anyhow!("invalid permissions"))?;
            let author =
                message_turn::resolve_turn_author_snapshot(&self.crud_store, &c.persisted_actor())
                    .await?
                    .context("missing principal")?;
            let mut source_skills = Vec::new();
            let mut source_packs = Vec::new();
            if identity.is_none() && !turn.capabilities.is_empty() {
                let selected = self
                    .normalize_selected_turn_capabilities(&r.workspace_id, &turn.capabilities)
                    .await
                    .map_err(|e| anyhow::anyhow!(e))?;
                let catalog = self
                    .validate_turn_skill_capabilities(&r.workspace_id, &selected.execution)
                    .await
                    .map_err(|e| anyhow::anyhow!(e))?;
                let items =
                    super::agent_runtime::user_message_attachments_from_capabilities_and_catalog(
                        &selected.presentation,
                        &catalog,
                        &selected.pack_names,
                    )?;
                for item in items {
                    match item {
                        UserMessageAttachment::Skill { capability } => {
                            source_skills.push(capability)
                        }
                        UserMessageAttachment::SkillPack { capability } => {
                            source_packs.push(capability)
                        }
                        _ => {}
                    }
                }
                turn.capabilities = selected.presentation;
            }
            let launch = ForegroundLaunch {
                resources,
                turn,
                source_skills,
                source_packs,
                execute_at_source: identity.is_none(),
                identity,
                source_thread: thread.to_owned(),
                source_root: r.root_thread_id.clone(),
                run_id: Some(run.to_owned()),
                author,
                session: c.principal().session_id.clone(),
                actions,
                permissions,
                security_cap: crate::turn_security::task_security_cap_from_snapshot(&security),
                context: vec![],
            };
            ensure!(
                self.current_authorization_revision().await? == revision,
                "stale authorization"
            );
            self.send_foreground(&r.workspace_id, &r.pairing, r.address(), launch)
                .await
        })
    }

    async fn foreground_call(&self, pair: &str, address: TaskAddress, op: Op) -> Result<TaskReply> {
        self.gateway_links
            .as_ref()
            .context("no link")?
            .task(
                pair,
                TaskRequest {
                    address,
                    operation: TaskOperation::Foreground(Box::new(op)),
                },
            )
            .await
            .map_err(|e| anyhow::anyhow!("linked turn: {e:?}"))
    }

    pub(super) fn send_foreground<'a>(
        &'a self,
        workspace: &'a str,
        pair: &'a str,
        address: TaskAddress,
        mut launch: ForegroundLaunch,
    ) -> super::MessageFuture<'a, Result<TurnStartResponse>> {
        super::message_future(async move {
            ensure_text(&launch.turn)?;
            let id = launch.turn.turn_id.clone();
            let fingerprint = digest(&launch)?;
            let local_history = launch.run_id.is_none();
            let execute = launch.execute_at_source;
            if local_history {
                self.admit_foreground(
                    workspace,
                    pair,
                    &address,
                    launch.clone(),
                    true,
                    &fingerprint,
                )
                .await?;
            }
            let response = self
                .foreground_call(pair, address.clone(), Op::Start(Box::new(launch.clone())))
                .await;
            let receipt = match response {
                Ok(TaskReply::Foreground(receipt)) => receipt,
                _ => match self
                    .foreground_call(
                        pair,
                        address.clone(),
                        Op::State {
                            turn_id: id.clone(),
                        },
                    )
                    .await?
                {
                    TaskReply::Foreground(v) => v,
                    TaskReply::AdmissionClosed => {
                        if local_history {
                            let b = self.checked_foreground(pair, &address, &id).await?;
                            self.revoke_foreground(&b).await?;
                        }
                        bail!("foreground admission closed")
                    }
                    _ => bail!("no foreground receipt"),
                },
            };
            ensure!(receipt.turn.id == id, "wrong turn receipt");
            if execute {
                launch.context = receipt.context.clone();
                let binding = self
                    .admit_foreground(workspace, pair, &address, launch, true, &fingerprint)
                    .await?;
                if !binding.history_owner && !binding.settled && !binding.revoked {
                    self.send_foreground_progress(binding, true).await;
                }
            } else if local_history {
                let b = self.checked_foreground(pair, &address, &id).await?;
                self.apply_foreground_result(&b, &receipt).await?;
            }
            Ok(TurnStartResponse { turn: receipt.turn })
        })
    }

    async fn checked_foreground(
        &self,
        pair: &str,
        address: &TaskAddress,
        id: &str,
    ) -> Result<Binding> {
        let b = self
            .crud_store
            .linked_turn_binding(id)
            .await?
            .context("unknown foreground turn")?;
        ensure!(
            !b.revoked && b.pairing == pair && b.address() == *address,
            "wrong turn address"
        );
        ensure!(
            self.crud_store
                .link_grants(pair, Some(&b.workspace_id))
                .await?
                .iter()
                .any(|g| if b.consumer {
                    g.remote.as_deref() == Some(&b.publication) && g.id == b.grant_id
                } else {
                    g.remote.is_none() && g.id == b.publication
                }),
            "grant no longer available"
        );
        Ok(b)
    }

    pub(super) fn handle_foreground<'a>(
        &'a self,
        pair: &'a str,
        address: TaskAddress,
        op: Op,
    ) -> super::MessageFuture<'a, Result<TaskReply>> {
        super::message_future(async move {
            let binding = match op {
                Op::Revoke { turn_id } => {
                    let b = self
                        .crud_store
                        .linked_turn_binding(&turn_id)
                        .await?
                        .context("missing receipt")?;
                    ensure!(
                        b.pairing == pair && b.address() == address,
                        "wrong revocation"
                    );
                    self.revoke_foreground(&b).await?;
                    return Ok(TaskReply::Ack);
                }
                Op::Interaction { turn_id, update } => {
                    let b = self.checked_foreground(pair, &address, &turn_id).await?;
                    ensure!(
                        b.consumer && !b.executor && b.history_owner && !b.settled,
                        "wrong direction"
                    );
                    self.display_foreground_interaction(&b, *update).await?;
                    return Ok(TaskReply::Ack);
                }
                Op::Reply {
                    turn_id,
                    actor,
                    answer,
                } => {
                    let b = self.checked_foreground(pair, &address, &turn_id).await?;
                    ensure!(
                        !b.consumer && b.executor && !b.history_owner && !b.settled,
                        "wrong reply direction"
                    );
                    return self.apply_foreground_reply(&b, actor, *answer).await;
                }
                Op::Start(launch) => {
                    let space = self
                        .published_space(pair, &address.publication)
                        .await
                        .map_err(|_| anyhow::anyhow!("no publication"))?;
                    let fingerprint = digest(&launch)?;
                    self.admit_foreground(space.id(), pair, &address, *launch, false, &fingerprint)
                        .await?
                }
                Op::Progress(receipt) => {
                    let b = self
                        .checked_foreground(pair, &address, &receipt.turn.id)
                        .await?;
                    ensure!(b.history_owner && !b.executor, "unexpected result");
                    self.apply_foreground_result(&b, &receipt).await?;
                    return Ok(TaskReply::Ack);
                }
                Op::Acknowledge { turn_id } => {
                    let b = self.checked_foreground(pair, &address, &turn_id).await?;
                    ensure!(
                        b.executor && terminal(&self.foreground_receipt(&b).await?.turn),
                        "unfinished execution"
                    );
                    self.crud_store.settle_linked_turn(&b, false).await?;
                    return Ok(TaskReply::Ack);
                }
                Op::State { turn_id } => {
                    // Serialize resolution with Start, including the interval
                    // between reserving a binding and committing its Turn.
                    ensure!(
                        !turn_id.trim().is_empty() && turn_id.len() <= 128,
                        "invalid turn"
                    );
                    let _lock = self
                        .linked_dispatch_lock(&format!("turn:{turn_id}"))
                        .await
                        .lock_owned()
                        .await;
                    let store = &self.crud_store;
                    if store.linked_turn_binding(&turn_id).await?.is_none() {
                        let space = self
                            .published_space(pair, &address.publication)
                            .await
                            .map_err(|_| anyhow::anyhow!("inactive publication"))?;
                        if store
                            .close_unseen_linked_turn(
                                pair,
                                space.id(),
                                &address.publication,
                                &turn_id,
                            )
                            .await?
                        {
                            return Ok(TaskReply::AdmissionClosed);
                        }
                    }
                    let b = self.checked_foreground(pair, &address, &turn_id).await?;
                    if !b.consumer && store.get_turn(&b.thread_id, &turn_id).await?.is_none() {
                        store.settle_linked_turn(&b, true).await?;
                        return Ok(TaskReply::AdmissionClosed);
                    }
                    drop(_lock);
                    // On reconnect, replay only unanswered requests for this
                    // exact execution via the normal interaction channel.
                    if !b.consumer
                        && b.executor
                        && !b.history_owner
                        && !b.settled
                        && let TaskReply::Pending { native, cli } = self
                            .linked_pending(
                                &b.workspace_id,
                                &b.thread_id,
                                super::linked_tasks::InteractionSource::Turn(&turn_id),
                            )
                            .await?
                    {
                        for n in native {
                            self.forward_foreground_interaction(
                                &b,
                                events::TURN_PERMISSION_REQUEST_OPENED,
                                &n,
                            )
                            .await;
                        }
                        for n in cli {
                            self.forward_foreground_interaction(
                                &b,
                                events::CLI_RUNTIME_REQUEST_OPENED,
                                &n,
                            )
                            .await;
                        }
                    }
                    b
                }
                Op::Stop { turn_id } => {
                    let b = self.checked_foreground(pair, &address, &turn_id).await?;
                    ensure!(b.executor && !b.settled, "no execution");
                    self.stop_foreground(&b).await?;
                    b
                }
            };
            Ok(TaskReply::Foreground(Box::new(
                self.foreground_receipt(&binding).await?,
            )))
        })
    }

    fn admit_foreground<'a>(
        &'a self,
        workspace: &'a str,
        pair: &'a str,
        address: &'a TaskAddress,
        mut launch: ForegroundLaunch,
        consumer: bool,
        fingerprint: &'a str,
    ) -> super::MessageFuture<'a, Result<Binding>> {
        super::message_future(async move {
            let store = &self.crud_store;
            let id = launch.turn.turn_id.clone();
            let _lock = self
                .linked_dispatch_lock(&format!("turn:{id}"))
                .await
                .lock_owned()
                .await;
            ensure_text(&launch.turn)?;
            ensure!(
                matches!(launch.author.actor, PersistedActorRef::Principal(_))
                    && launch.author.agent.is_none()
                    && launch.turn.thread_id == launch.source_thread
                    && launch.turn.execution_backend.is_none()
                    && (!launch.execute_at_source || launch.run_id.is_some())
                    && launch.execute_at_source == launch.identity.is_none(),
                "invalid continuation"
            );
            let history_owner = consumer == launch.run_id.is_none();
            let executor = consumer == launch.execute_at_source;
            if let Some(old) = store.linked_turn_binding(&id).await? {
                ensure!(
                    old.fingerprint == fingerprint
                        && old.address() == *address
                        && old.consumer == consumer
                        && old.pairing == pair
                        && old.workspace_id == workspace
                        && !old.revoked,
                    "turn replay conflict"
                );
                if store.get_turn(&old.thread_id, &id).await?.is_some() {
                    return Ok(old);
                }
                ensure!(!old.settled, "closed receipt");
            }
            let thread_id = if history_owner {
                if let Some(run) = &launch.run_id {
                    let origin = store
                        .incoming_linked_task(pair, &address.request_id)
                        .await?
                        .context("no task")?;
                    ensure!(
                        origin.address() == *address && origin.workspace_id == workspace,
                        "wrong task"
                    );
                    self.active_linked_origin(&origin.id).await?;
                    let primary = store
                        .get_task_run_primary_thread_binding(run)
                        .await?
                        .context("no execution thread")?;
                    ensure!(
                        primary.task_id == origin.id && primary.run_id == *run,
                        "wrong execution"
                    );
                    primary.thread_id
                } else {
                    launch.source_thread.clone()
                }
            } else {
                pioneer_crud::canonical_agent_id(
                    'T',
                    &format!(
                        "linked-turn\0{pair}\0{}\0{}\0{}",
                        address.grant_id, address.publication, launch.source_thread
                    ),
                )
            };
            ensure!(
                store.get_turn(&thread_id, &id).await?.is_none(),
                "turn already exists"
            );
            launch.turn.thread_id = thread_id.clone();
            if history_owner {
                message_turn::resolve_turn_collaboration_metadata(
                    store,
                    &launch.author.actor,
                    &launch.turn,
                )
                .await?;
            } else {
                // Reply IDs are meaningful only in the owning conversation.
                launch.turn.reply_to_turn_id = None;
            }
            let provider = launch.turn.model_provider.clone().context("no provider")?;
            let model = launch.turn.model.clone().context("no model")?;
            let mut provider_fingerprint = None;
            let mut normalized = None;
            let mut native_selection = None;
            if executor {
                let backend = if let Some(runtime) = provider.strip_prefix("cli_runtime:") {
                    super::cli_runtime::cli_execution_backend(
                        self.load_cli_runtime_instances()?,
                        runtime,
                    )
                    .context("runtime missing")?
                } else {
                    provider_fingerprint = Some(
                        self.provider_registry
                            .available_authority_fingerprint_for_workspace(workspace, &provider)?
                            .as_str()
                            .to_owned(),
                    );
                    AgentExecutionBackend::ApiProvider {
                        provider: provider.clone(),
                    }
                };
                let selection =
                    launch
                        .identity
                        .clone()
                        .map(|agent_identity_id| AgentLaunchSelection {
                            agent: AgentIdentitySelection::Exact { agent_identity_id },
                            execution: AgentExecutionSelection {
                                profile: AgentExecutionProfileSelection::Model {
                                    provider_id: Some(provider.clone()),
                                    model_id: model.clone(),
                                },
                                permission_profile: None,
                                reasoning: launch.turn.reasoning.clone(),
                                skill_ids: vec![],
                                mcp_server_ids: vec![],
                                selected_capabilities: vec![],
                            },
                        });
                let (mut effective_selection, resolved) =
                    agent_action_tools::resolve_workspace_task_launch(
                        self,
                        workspace,
                        &provider,
                        &model,
                        selection.as_ref(),
                        Some(&backend),
                        &id,
                    )
                    .await?;
                let (_, profile) = resolved.context("missing execution identity")?;
                ensure!(
                    profile.provider_id == provider && profile.model_id == model,
                    "executor mismatch"
                );
                ensure!(
                    launch.resources.selected.is_empty(),
                    "unexpected execution snapshot"
                );
                if !launch.turn.capabilities.is_empty() {
                    launch.resources.selected = launch.turn.capabilities.clone();
                    if launch.execute_at_source {
                        // A local continuation uses native local IDs, with no link transport for installation pins.
                        let prepared = self
                            .normalize_selected_turn_capabilities(
                                workspace,
                                &launch.turn.capabilities,
                            )
                            .await
                            .map_err(|e| anyhow::anyhow!(e))?;
                        agent_action_tools::pin_immediate_task_capabilities(
                            &mut effective_selection,
                            &prepared.execution,
                        )?;
                        normalized = Some(prepared);
                    } else {
                        normalized = Some(
                            self.prepare_resource_request(
                                workspace,
                                &launch.resources,
                                &mut effective_selection,
                            )
                            .await?,
                        );
                    }
                    if let Some(n) = &normalized {
                        self.check_runtime_resources(workspace, &provider, &n.execution)
                            .await?;
                        launch.resources.selected = n.execution.clone();
                        launch.turn.capabilities = n.execution.clone();
                    }
                }
                if matches!(backend, AgentExecutionBackend::ApiProvider { .. }) {
                    native_selection = if normalized.is_some() {
                        Some(effective_selection)
                    } else {
                        selection
                    };
                }
                launch.turn.execution_backend = Some(backend);
            }
            let profile = crate::turn_security::linked_task_permission_profile(
                &launch.permissions,
                &launch.security_cap,
            )?;
            let tool_free = launch.turn.mode.is_some_and(|mode| mode.is_tool_free());
            ensure!(
                !tool_free || profile.denies_all_actions(),
                "invalid tool-free permissions"
            );
            if let Some(thread) = store.get_thread_model(&thread_id).await? {
                ensure!(
                    thread.workspace_id == workspace
                        && if history_owner {
                            thread.origin_kind == ThreadOriginKind::TaskRun
                        } else {
                            thread.origin_kind == ThreadOriginKind::System
                                && thread.sidebar_visibility == ThreadSidebarVisibility::Hidden
                        },
                    "invalid thread"
                );
                if self.thread_manager.thread_get(&thread_id).await.is_none() {
                    self.thread_manager
                        .system_thread_restore_persisted(thread, None)
                        .await?;
                }
            } else {
                ensure!(!history_owner, "history unavailable");
                let thread = self
                    .thread_manager
                    .system_thread_start_seeded(
                        workspace.to_owned(),
                        ThreadStartParams {
                            workspace_id: workspace.to_owned(),
                            thread_id: thread_id.clone(),
                            name: None,
                            model: Some(model),
                            model_provider: Some(provider),
                            sandbox: None,
                            mode: launch.turn.mode,
                            origin_kind: Some(ThreadOriginKind::System),
                            sidebar_visibility: Some(ThreadSidebarVisibility::Hidden),
                            visibility: None,
                            agent_nickname: None,
                            agent_role: None,
                        },
                        None,
                        None,
                    )
                    .await?
                    .response
                    .thread;
                store
                    .upsert_thread_model(&thread, PersistedActorRef::System)
                    .await?;
            }
            // A continuation in a linked Task thread can execute where its
            // history lives. Freeze the selected parents, not their runtime leaves.
            let execution_message = if let Some(n) = normalized.as_ref().filter(|_| history_owner) {
                let catalog = self
                    .validate_turn_skill_capabilities(workspace, &n.execution)
                    .await
                    .map_err(|e| anyhow::anyhow!(e))?;
                Some(
                    super::agent_runtime::user_message_attachments_from_capabilities_and_catalog(
                        &n.presentation,
                        &catalog,
                        &n.pack_names,
                    )?,
                )
            } else {
                None
            };
            let projection_message =
                if history_owner && !executor && !launch.turn.capabilities.is_empty() {
                    let attachments = if consumer {
                        let peer = self
                            .gateway_links
                            .as_ref()
                            .context("no gateway link")?
                            .peers()
                            .await
                            .into_iter()
                            .find(|p| p.pairing == pair && p.resources)
                            .context("unavailable resource catalog")?;
                        let request = ResourceRequest {
                            selected: launch.turn.capabilities.clone(),
                            installations: launch.resources.installations.clone(),
                        };
                        self.check_resource_request(
                            workspace,
                            &request,
                            Some((&peer, &address.publication)),
                        )
                        .await?
                        .1
                    } else {
                        // The history owner has no authority over the other side's installations.
                        super::linked_catalog::present_source_selection(&launch)?
                    };
                    Some(TurnItem::UserMessage {
                        id: super::user_message_item_id(&id),
                        text: launch
                            .turn
                            .input
                            .iter()
                            .filter_map(|part| {
                                if let UserInput::Text { text, .. } = part {
                                    Some(text.as_str())
                                } else {
                                    None
                                }
                            })
                            .collect::<Vec<_>>()
                            .join("\n"),
                        attachments,
                    })
                } else {
                    None
                };
            let binding = store
                .reserve_linked_turn(Binding {
                    turn_id: id.clone(),
                    thread_id: thread_id.clone(),
                    workspace_id: workspace.to_owned(),
                    pairing: pair.to_owned(),
                    publication: address.publication.clone(),
                    grant_id: address.grant_id.clone(),
                    request_id: address.request_id.clone(),
                    scope_id: address.scope_id.clone(),
                    fingerprint: fingerprint.to_owned(),
                    admission: serde_json::to_string(&launch)?,
                    history_owner,
                    executor,
                    consumer,
                    revoked: false,
                    settled: false,
                    run_id: launch.run_id.clone(),
                })
                .await?;
            let authority = if executor {
                Some(ExecutionAuthorizationContext::linked_turn(
                    &binding,
                    self.current_authorization_revision().await?,
                    provider_fingerprint,
                )?)
            } else {
                None
            };
            // A projection owns the user message, never the other workspace's
            // executable selection. The receipt above retains the original launch
            // for replay, and projection_message already carries the typed chips.
            if !executor {
                launch.turn.capabilities.clear();
            }
            let outcome = self
                .thread_manager
                .agent_turn_start_with_plugin_capabilities(
                    TurnStartParams {
                        capabilities: normalized
                            .as_ref()
                            .filter(|n| n.plugin_selection.is_some())
                            .map(|n| n.presentation.clone())
                            .unwrap_or_else(|| launch.turn.capabilities.clone()),
                        ..launch.turn.clone()
                    },
                    launch.turn.capabilities.clone(),
                    profile.clone(),
                    launch.author.clone(),
                    false,
                )
                .await?;
            let rollback = outcome.rollback_context.clone();
            if let Some(authority) = authority {
                let (snapshot, prepared_agent) = match self
                    .persist_linked_executor(
                        &launch.turn,
                        &outcome,
                        &authority,
                        launch.author.actor.clone(),
                        native_selection.as_ref(),
                    )
                    .await
                {
                    Ok(s) => s,
                    Err(error) => {
                        self.thread_manager.rollback_turn_start(rollback).await;
                        return Err(error);
                    }
                };
                if let Some(snapshot) = normalized
                    .as_ref()
                    .and_then(|n| n.plugin_selection.as_ref())
                {
                    if let Err(error) = self
                        .crud_store
                        .prepare_plugin_selection(&launch.turn.turn_id, snapshot)
                        .await
                    {
                        self.mark_turn_blocked(
                            launch.turn.thread_id.clone(),
                            launch.turn.turn_id.clone(),
                            format!("plugin selection snapshot unavailable: {error:#}"),
                        )
                        .await;
                        return Err(error);
                    }
                }
                let mut stage = "agent_binding";
                let result = async {
                    if let Some((context, prepared)) = prepared_agent {
                        agent_action_tools::register_prepared_root_agent_action_binding(
                            self, &context, prepared,
                        )
                        .await?;
                    }
                    stage = "prepare_runtime";
                    match launch
                        .turn
                        .execution_backend
                        .clone()
                        .context("no executor")?
                    {
                        backend
                            if matches!(backend, AgentExecutionBackend::ApiProvider { .. })
                                || (tool_free
                                    && matches!(
                                        backend,
                                        AgentExecutionBackend::CLIAgentRuntime { .. }
                                    )) =>
                        {
                            if let Some(attachments) = execution_message {
                                ensure!(
                                    self.publish_turn_start_success(&outcome, &attachments)
                                        .await,
                                    "failed to publish linked execution input"
                                );
                            }
                            let prepared = self
                                .prepare_committed_agent_api_turn(&launch.turn, outcome, &authority)
                                .await?;
                            stage = "dispatch_provider";
                            self.dispatch_prepared_api_provider_turn_start(prepared)
                                .await
                                .map_err(|_| anyhow::anyhow!("native dispatch failed"))?;
                        }
                        AgentExecutionBackend::CLIAgentRuntime {
                            runtime_id,
                            runtime_kind,
                        } => {
                            let mut prepared = self
                                .prepare_committed_agent_cli_runtime_turn(
                                    launch.turn,
                                    outcome,
                                    runtime_id,
                                    runtime_kind,
                                    profile,
                                    snapshot,
                                    authority,
                                    thread_id.clone(),
                                    thread_id.clone(),
                                    launch.author,
                                )
                                .await?;
                            if let Some(attachments) = execution_message {
                                prepared.user_message_capability_attachments = attachments;
                            }
                            stage = "activate_cli";
                            self.activate_prepared_committed_agent_cli_runtime_turn(prepared)
                                .await?;
                        }
                        _ => bail!("unsupported backend"),
                    }
                    Ok::<_, anyhow::Error>(())
                }
                .await;
                if let Err(error) = result {
                    tracing::warn!(turn=%id, stage, causes=error.chain().count(),"linked turn could not start");
                    self.mark_turn_failed_terminal(thread_id, id, "Execution unavailable".into())
                        .await;
                }
            } else {
                let mat = &outcome.materialization;
                let audit = self.turn_profile_selected_audit_event_for_turn(
                    workspace, &thread_id, &id, profile,
                );
                let persisted_input = projection_message.is_some();
                if let Err(error) = store
                    .start_linked_projection(
                        &mat.thread,
                        mat.sandbox_mode,
                        &mat.turn,
                        &mat.input,
                        audit,
                        projection_message,
                    )
                    .await
                {
                    self.thread_manager.rollback_turn_start(rollback).await;
                    return Err(error);
                }
                ensure!(
                    self.publish_materialized_turn_start(
                        &outcome,
                        (!persisted_input).then_some(&[][..])
                    )
                    .await,
                    "projection unavailable"
                );
            }
            Ok(binding)
        })
    }

    async fn foreground_receipt(&self, b: &Binding) -> Result<ForegroundReceipt> {
        let store = &self.crud_store;
        let (_, mut turn) = store
            .get_turn(&b.thread_id, &b.turn_id)
            .await?
            .context("turn not admitted")?;
        turn.prompt_manifest = None;
        let context = if !b.consumer && b.history_owner && !b.executor && !terminal(&turn) {
            let basis = crate::compaction::frozen::capture_execution_basis_prepared(
                store,
                &b.workspace_id,
                &b.thread_id,
                Some(&b.turn_id),
                Some(&b.turn_id),
                None,
            )
            .await?;
            crate::task_tools::linked_history(basis.messages)?
        } else {
            vec![]
        };
        let items = if b.executor && !b.history_owner && terminal(&turn) {
            store.list_completed_agent_messages(&b.turn_id).await?
        } else {
            vec![]
        };
        let execution_author = if b.executor && !b.history_owner {
            self.timeline_agent_author_for_turn(&b.thread_id, &b.turn_id)
                .await?
        } else {
            None
        };
        Ok(ForegroundReceipt {
            execution_author,
            turn,
            context,
            items,
        })
    }

    fn apply_foreground_result<'a>(
        &'a self,
        b: &'a Binding,
        receipt: &'a ForegroundReceipt,
    ) -> super::MessageFuture<'a, Result<()>> {
        super::message_future(async move {
            ensure!(
                b.history_owner
                    && !b.executor
                    && receipt.turn.id == b.turn_id
                    && (terminal(&receipt.turn) || receipt.items.is_empty()),
                "invalid foreground progress"
            );
            let _guard = self
                .linked_dispatch_lock(&format!("turn:{}", b.turn_id))
                .await
                .lock_owned()
                .await;
            let store = &self.crud_store;
            let (_, mut turn) = store
                .get_turn(&b.thread_id, &b.turn_id)
                .await?
                .context("missing local projection")?;
            if !terminal(&turn) {
                ensure!(!b.settled, "already settled");
                if let Some(author) = &receipt.execution_author
                    && store.remember_linked_turn_author(b, author).await?
                    && !terminal(&receipt.turn)
                {
                    self.notify_semantic_timeline_turn_state_changed(
                        &b.workspace_id,
                        &b.thread_id,
                        &b.turn_id,
                    )
                    .await;
                }
                if !terminal(&receipt.turn) {
                    return Ok(());
                }
                turn.status = receipt.turn.status.clone();
                turn.error = receipt.turn.error.clone();
                store
                    .finish_linked_projection(b, turn.clone(), receipt.items.clone())
                    .await?;
                self.thread_manager
                    .commit_terminal_turn(&b.thread_id, &turn)
                    .await?;
                let connections = self
                    .thread_manager
                    .subscribed_connections(&b.thread_id)
                    .await
                    .into_iter()
                    .map(|s| s.connection_id)
                    .collect();
                for item in &receipt.items {
                    self.notify_semantic_timeline_item_changed(
                        &b.workspace_id,
                        &b.thread_id,
                        &b.turn_id,
                        item,
                        Some("completed"),
                    )
                    .await;
                }
                let notification = TurnCompletedNotification {
                    workspace_id: b.workspace_id.clone(),
                    thread_id: b.thread_id.clone(),
                    turn,
                };
                self.send_notification_to_authorized_thread_connections(
                    &b.thread_id,
                    events::TURN_COMPLETED,
                    &notification,
                    connections,
                )
                .await;
                self.notify_semantic_timeline_turn_state_changed(
                    &b.workspace_id,
                    &b.thread_id,
                    &b.turn_id,
                )
                .await;
            }
            store.settle_linked_turn(b, false).await
        })
    }

    pub(super) fn publish_foreground_update<'a>(
        &'a self,
        thread: &'a str,
        id: &'a str,
    ) -> super::MessageFuture<'a, ()> {
        super::message_future(async move {
            let Ok(Some(b)) = self.crud_store.linked_turn_binding(id).await else {
                return;
            };
            if b.thread_id != thread || !b.executor || b.revoked || b.settled {
                return;
            }
            self.send_foreground_progress(b, false).await;
        })
    }

    async fn send_foreground_progress(&self, b: Binding, on_admission: bool) {
        let Ok(receipt) = self.foreground_receipt(&b).await else {
            return;
        };
        let complete = terminal(&receipt.turn);
        if !complete && (!on_admission || receipt.execution_author.is_none()) {
            return;
        }
        if b.history_owner {
            if complete {
                let _ = self.crud_store.settle_linked_turn(&b, false).await;
            }
            return;
        }
        let Some(links) = self.gateway_links.clone() else {
            return;
        };
        let store = self.crud_store.clone();
        tokio::spawn(async move {
            let operation = TaskOperation::Foreground(Box::new(Op::Progress(Box::new(receipt))));
            if matches!(
                links
                    .task(
                        &b.pairing,
                        TaskRequest {
                            address: b.address(),
                            operation
                        }
                    )
                    .await,
                Ok(TaskReply::Ack)
            ) && complete
            {
                let _ = store.settle_linked_turn(&b, false).await;
            }
        });
    }

    pub(super) async fn refresh_foreground_projection(&self, b: &Binding) {
        let state = self
            .foreground_call(
                &b.pairing,
                b.address(),
                Op::State {
                    turn_id: b.turn_id.clone(),
                },
            )
            .await;
        match state {
            Ok(TaskReply::Foreground(receipt)) => {
                if self.apply_foreground_result(b, &receipt).await.is_ok()
                    && terminal(&receipt.turn)
                {
                    let _ = self
                        .foreground_call(
                            &b.pairing,
                            b.address(),
                            Op::Acknowledge {
                                turn_id: b.turn_id.clone(),
                            },
                        )
                        .await;
                }
            }
            Ok(TaskReply::AdmissionClosed) if b.consumer => {
                let _ = self.revoke_foreground(b).await;
            }
            _ => {}
        }
    }

    pub(super) async fn resume_foreground(&self, pair: &str) -> Result<()> {
        let mut after = String::new();
        loop {
            let batch = self.crud_store.unsettled_linked_turns(pair, &after).await?;
            if batch.is_empty() {
                return Ok(());
            }
            for b in batch {
                after = b.turn_id.clone();
                if b.revoked {
                    continue;
                }
                if b.executor {
                    self.publish_foreground_update(&b.thread_id, &b.turn_id)
                        .await;
                } else {
                    self.refresh_foreground_projection(&b).await;
                }
            }
        }
    }

    pub(super) fn stop_foreground<'a>(
        &'a self,
        b: &'a Binding,
    ) -> super::MessageFuture<'a, Result<()>> {
        super::message_future(async move {
            let b = self
                .checked_foreground(&b.pairing, &b.address(), &b.turn_id)
                .await?;
            if b.settled {
                return Ok(());
            }
            if !b.executor {
                let TaskReply::Foreground(receipt) = self
                    .foreground_call(
                        &b.pairing,
                        b.address(),
                        Op::Stop {
                            turn_id: b.turn_id.clone(),
                        },
                    )
                    .await?
                else {
                    bail!("stop not confirmed")
                };
                self.apply_foreground_result(&b, &receipt).await?;
            } else {
                self.interrupt_foreground_executor(&b).await?;
            }
            Ok(())
        })
    }

    pub(super) async fn withdraw_foreground(&self, pair: &str, grant: Option<&str>) -> Result<()> {
        let mut after = String::new();
        loop {
            let batch = self.crud_store.unsettled_linked_turns(pair, &after).await?;
            if batch.is_empty() {
                return Ok(());
            }
            for b in batch {
                after = b.turn_id.clone();
                let local = if b.consumer {
                    &b.grant_id
                } else {
                    &b.publication
                };
                if grant.is_some_and(|id| id != local) {
                    continue;
                }
                self.revoke_foreground(&b).await?;
                let _ = self
                    .foreground_call(pair, b.address(), Op::Revoke { turn_id: b.turn_id })
                    .await;
            }
        }
    }

    async fn revoke_foreground(&self, b: &Binding) -> Result<()> {
        if b.revoked || b.settled {
            return Ok(());
        }
        if let Some((_, mut turn)) = self.crud_store.get_turn(&b.thread_id, &b.turn_id).await?
            && !terminal(&turn)
        {
            if b.executor {
                self.interrupt_foreground_executor(b).await?;
            } else {
                turn.status = TurnStatus::Interrupted;
                self.apply_foreground_result(
                    b,
                    &ForegroundReceipt {
                        execution_author: None,
                        turn,
                        context: vec![],
                        items: vec![],
                    },
                )
                .await?;
            }
        }
        self.crud_store.settle_linked_turn(b, true).await
    }

    fn interrupt_foreground_executor<'a>(
        &'a self,
        b: &'a Binding,
    ) -> super::MessageFuture<'a, Result<()>> {
        super::message_future(async move {
            if !self
                .cancel_task_cli_runtime_turn(&b.thread_id, &b.turn_id, "User cancelled")
                .await?
                && self
                    .mark_turn_interrupted(
                        b.thread_id.clone(),
                        b.turn_id.clone(),
                        "User cancelled".into(),
                    )
                    .await
            {
                let _ = self
                    .agent_manager
                    .cancel_turn(&b.thread_id, &b.turn_id, "User cancelled")
                    .await;
            }
            Ok(())
        })
    }
}

impl MessageProcessor {
    pub(super) async fn forward_foreground_interaction<T: serde::Serialize>(
        &self,
        b: &Binding,
        method: &str,
        data: &T,
    ) -> bool {
        let Ok(value) = serde_json::to_value(data) else {
            return true;
        };
        let Ok(update) = (match method {
            events::TURN_PERMISSION_REQUEST_OPENED => {
                serde_json::from_value(value).map(TaskUpdate::NativeOpened)
            }
            events::TURN_PERMISSION_REQUEST_RESOLVED => {
                serde_json::from_value(value).map(TaskUpdate::NativeClosed)
            }
            events::CLI_RUNTIME_REQUEST_OPENED => {
                serde_json::from_value(value).map(TaskUpdate::CliOpened)
            }
            events::CLI_RUNTIME_REQUEST_RESOLVED => {
                serde_json::from_value(value).map(TaskUpdate::CliClosed)
            }
            _ => return true,
        }) else {
            return true;
        };
        if b.consumer {
            let _ = self.display_foreground_interaction(b, update).await;
        } else {
            let _ = self
                .foreground_call(
                    &b.pairing,
                    b.address(),
                    Op::Interaction {
                        turn_id: b.turn_id.clone(),
                        update: Box::new(update),
                    },
                )
                .await;
        }
        true
    }

    async fn display_foreground_interaction(&self, b: &Binding, update: TaskUpdate) -> Result<()> {
        ensure!(b.consumer && !b.settled && !b.revoked, "wrong recipient");
        let launch: ForegroundLaunch = serde_json::from_str(&b.admission)?;
        let thread = &launch.source_thread;
        let visible = vec![launch.source_root.clone()];
        let prefix = format!("linked-turn/{}/", b.turn_id);
        macro_rules! send {
            ($n:expr,$event:expr) => {
                self.send_execution_collaborator_notification_for_threads(
                    &[thread, &launch.source_root],
                    ResourceAction::AgentRequestObserve,
                    $event,
                    &$n,
                )
                .await
            };
        }
        macro_rules! cli {
            ($n:ident,$event:expr) => {{
                ensure!(
                    $n.turn_id.as_ref() == Some(&b.turn_id),
                    "wrong request turn"
                );
                $n.workspace_id = b.workspace_id.clone();
                $n.thread_id = Some(thread.clone());
                $n.request_id = prefix + &$n.request_id;
                $n.visible_thread_ids = visible;
                send!($n, $event);
            }};
        }
        match update {
            TaskUpdate::NativeOpened(mut n) => {
                ensure!(n.request.turn_id == b.turn_id, "wrong request turn");
                n.request.workspace_id = b.workspace_id.clone();
                n.request.thread_id = thread.clone();
                n.request.request_id = prefix + &n.request.request_id;
                n.request.visible_thread_ids = visible;
                send!(n, events::TURN_PERMISSION_REQUEST_OPENED);
            }
            TaskUpdate::NativeClosed(mut n) => {
                ensure!(n.turn_id == b.turn_id, "wrong request turn");
                n.workspace_id = b.workspace_id.clone();
                n.thread_id = thread.clone();
                n.request_id = prefix + &n.request_id;
                send!(n, events::TURN_PERMISSION_REQUEST_RESOLVED);
            }
            TaskUpdate::CliOpened(mut n) => cli!(n, events::CLI_RUNTIME_REQUEST_OPENED),
            TaskUpdate::CliClosed(mut n) => cli!(n, events::CLI_RUNTIME_REQUEST_RESOLVED),
            _ => bail!("unexpected interaction"),
        }
        Ok(())
    }

    pub(super) fn answer_foreground_interaction<'a>(
        &'a self,
        c: &'a RequestContext,
        request: &'a JsonRpcRequest,
        route: &'a str,
        key: &'a str,
    ) -> super::MessageFuture<'a, Result<JsonRpcResponse>> {
        super::message_future(async move {
            use crate::authorization::{
                AuthorizationResolver, AuthorizationService, ProofResolution,
            };
            let (id, original) = route.split_once('/').context("missing request key")?;
            let binding = self
                .crud_store
                .linked_turn_binding(id)
                .await?
                .context("unknown turn")?;
            let b = self
                .checked_foreground(&binding.pairing, &binding.address(), id)
                .await?;
            ensure!(b.consumer && !b.settled, "inactive execution");
            let launch: ForegroundLaunch = serde_json::from_str(&b.admission)?;
            let p = c.principal();
            let policy = AuthorizationService::new();
            let params = request.params.clone().context("missing answer")?;
            let (answer, cancel) = if request.method == methods::TURN_PERMISSION_REQUEST_RESPOND {
                let mut r: TurnPermissionRequestRespondParams = serde_json::from_value(params)?;
                let cap = policy
                    .approval_scope_cap(p.kind, p.role_key.as_ref())
                    .context("no approval authority")?;
                ensure!(
                    match r.resolution {
                        TurnPermissionApprovalResolution::AllowOnce => cap.allow_once,
                        TurnPermissionApprovalResolution::AllowForTurn => cap.allow_for_turn,
                        TurnPermissionApprovalResolution::Deny
                        | TurnPermissionApprovalResolution::Cancelled => true,
                        _ => false,
                    },
                    "approval scope exceeded"
                );
                r.request_id = original.to_owned();
                let cancel = matches!(r.resolution, TurnPermissionApprovalResolution::Cancelled);
                (ForegroundAnswer::Native(r), cancel)
            } else {
                let mut r: CLIRuntimeRequestRespondParams = serde_json::from_value(params)?;
                ensure!(r.workspace_id == b.workspace_id, "wrong workspace");
                r.request_id = original.to_owned();
                let cancel = matches!(r.resolution, CLIRuntimeRequestResolution::Cancelled);
                (ForegroundAnswer::Cli(r), cancel)
            };
            for action in [
                ResourceAction::AgentRequestRespond,
                ResourceAction::AgentExecutionCancel,
            ] {
                if !cancel && action == ResourceAction::AgentExecutionCancel {
                    continue;
                }
                let gate = policy.authorize_action(p.kind, p.role_key.as_ref(), action);
                let proof = AuthorizationResolver::new(self.crud_store.as_ref().clone())
                    .authorize_thread(p, &gate, action, &launch.source_root, Some(&b.workspace_id))
                    .await?;
                ensure!(
                    matches!(proof, ProofResolution::Authorized(_)),
                    "request not accessible"
                )
            }
            let actor = ReplyActor {
                principal_id: p.principal_id.clone(),
                session_id: p.session_id.clone(),
                request: request.id.clone(),
            };
            let reply = if b.executor {
                self.apply_foreground_reply(&b, actor, answer).await?
            } else {
                self.foreground_call(
                    &b.pairing,
                    b.address(),
                    Op::Reply {
                        turn_id: id.to_owned(),
                        actor,
                        answer: Box::new(answer),
                    },
                )
                .await?
            };
            match reply {
                TaskReply::Permission(mut r) => {
                    r.request_id = key.to_owned();
                    Ok(JsonRpcResponse::from_result(request.id.clone(), &r)?)
                }
                TaskReply::CliPermission(mut r) => {
                    r.request_id = key.to_owned();
                    r.workspace_id = b.workspace_id;
                    r.thread_id = Some(launch.source_thread);
                    Ok(JsonRpcResponse::from_result(request.id.clone(), &r)?)
                }
                _ => bail!("invalid approval reply"),
            }
        })
    }

    fn apply_foreground_reply<'a>(
        &'a self,
        b: &'a Binding,
        actor: ReplyActor,
        answer: ForegroundAnswer,
    ) -> super::MessageFuture<'a, Result<TaskReply>> {
        super::message_future(async move {
            let id = match &answer {
                ForegroundAnswer::Native(r) => &r.request_id,
                ForegroundAnswer::Cli(r) => &r.request_id,
            };
            let row = self
                .crud_store
                .get_cli_runtime_pending_request(id)
                .await?
                .context("missing request")?;
            ensure!(
                row.workspace_id == b.workspace_id
                    && row.thread_id == b.thread_id
                    && row.turn_id.as_ref() == Some(&b.turn_id),
                "wrong request scope"
            );
            let scope = super::linked_tasks::ReplyScope {
                connection_id: None,
                workspace_id: &b.workspace_id,
                thread_id: &b.thread_id,
                turn_id: &b.turn_id,
                principal_id: &actor.principal_id,
                session_id: &actor.session_id,
                kind: PrincipalKind::User,
                role_key: Some(RoleKey::member()),
            };
            match answer {
                ForegroundAnswer::Native(r) => {
                    let reply = self
                        .apply_turn_permission_request_respond(scope, actor.request, r)
                        .await
                        .map_err(|_| anyhow::anyhow!("approval rejected"))?;
                    if matches!(
                        reply.resolution,
                        TurnPermissionApprovalResolution::Cancelled
                    ) {
                        self.stop_foreground(b).await?
                    }
                    Ok(TaskReply::Permission(Box::new(reply)))
                }
                ForegroundAnswer::Cli(mut r) => {
                    r.workspace_id = b.workspace_id.clone();
                    let reply = self
                        .apply_cli_runtime_request_respond(scope, actor.request, r)
                        .await
                        .map_err(|_| anyhow::anyhow!("runtime approval rejected"))?;
                    if matches!(reply.resolution, CLIRuntimeRequestResolution::Cancelled) {
                        self.stop_foreground(b).await?
                    }
                    Ok(TaskReply::CliPermission(Box::new(reply)))
                }
            }
        })
    }
}
