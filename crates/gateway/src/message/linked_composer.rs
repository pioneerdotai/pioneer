//! Interactive dispatch over the existing authenticated Task link. The
//! principal comes from the connection, the executor from the published space.
use super::{
    MessageProcessor, RequestContext, events, linked_catalog::CatalogRejection, message_turn,
};
use crate::authorization::{
    AuthorizationExternalError, ExecutionAuthorizationAdmission, ResourceAction,
    RuntimeDraftCreator,
};
use anyhow::{Context, Result, ensure};
use pioneer_protocol::{linked_tasks::*, *};
use sha2::{Digest, Sha256};

impl MessageProcessor {
    pub(super) async fn start_linked_composer(
        &self,
        c: &RequestContext,
        id: RequestId,
        admission: ExecutionAuthorizationAdmission,
        params: TurnStartParams,
        target: LinkedTaskTarget,
        identity: AgentIdentityId,
        resources: pioneer_protocol::linked_tasks::ResourceRequest,
    ) {
        match self
            .submit_linked_composer(c, &admission, params, target, identity, resources)
            .await
        {
            Ok(response) => {
                if let Ok(reply) = JsonRpcResponse::from_result(id, &response) {
                    let _ = self.send_json(c.connection_id(), &reply).await;
                }
            }
            Err(error) => {
                tracing::warn!(
                    reason = error
                        .downcast_ref::<&'static str>()
                        .copied()
                        .unwrap_or("unclassified"),
                    causes = error.chain().count(),
                    "linked composer submission failed"
                );
                let reply = match error.downcast_ref::<CatalogRejection>() {
                    Some(rejection) => rejection.response(id),
                    None => AuthorizationExternalError::Unavailable.response(id),
                };
                self.send_error(c.connection_id(), reply).await
            }
        }
    }

    fn submit_linked_composer<'a>(
        &'a self,
        c: &'a RequestContext,
        admission: &'a ExecutionAuthorizationAdmission,
        params: TurnStartParams,
        target: LinkedTaskTarget,
        identity: AgentIdentityId,
        resources: pioneer_protocol::linked_tasks::ResourceRequest,
    ) -> super::MessageFuture<'a, Result<TurnStartResponse>> {
        super::message_future(async move {
            let store = &self.crud_store;
            let workspace = admission.workspace_id();
            let root = admission.root_thread_id();
            let mode = params.mode.context("missing mode")?;
            ensure!(
                mode.uses_text_model()
                    && resources.selected.is_empty()
                    && (params.capabilities.is_empty() || mode == ThreadMode::Agent)
                    && params.agent_launch.is_none()
                    && params.context_authority.is_none()
                    && params.service_mode.is_none()
                    && params.context_window.is_none()
                    && params.cli_runtime_options.is_none()
                    && params.agent_delegation_routes.is_empty()
                    && params.execution_backend.is_none()
                    && params.thread_id == admission.target_thread_id()
                    && !params.turn_id.trim().is_empty()
                    && params.turn_id.trim() == params.turn_id,
                "unsupported linked input"
            );
            let input = params
                .input
                .iter()
                .map(|part| match part {
                    UserInput::Text {
                        text,
                        text_elements,
                    } if text_elements.is_empty() => Ok(text.clone()),
                    _ => anyhow::bail!("only plain text can cross this link"),
                })
                .collect::<Result<Vec<_>>>()?;
            ensure!(input.iter().any(|s| !s.trim().is_empty()), "empty request");
            let provider = params.model_provider.as_ref().context("missing provider")?;
            let model = params.model.as_ref().context("missing model")?;
            let actor = c.persisted_actor();
            let request_id = format!(
                "composer-{}",
                hex::encode(Sha256::digest(serde_json::to_vec(&(
                    workspace,
                    &params.thread_id,
                    &params.turn_id
                ))?))
            );
            let id = pioneer_crud::canonical_agent_id('K', &request_id);
            let mut digest = Sha256::new();
            if !resources.is_empty() {
                digest.update(serde_json::to_vec(&resources)?);
            }
            digest.update(serde_json::to_vec(&(&actor, &params, &target, &identity))?);
            let fingerprint = hex::encode(digest.finalize());
            let _guard = self.linked_dispatch_lock(&id).await.lock_owned().await;
            if let Some(saved) = store.linked_task_reference(&id).await? {
                ensure!(
                    !saved.revoked
                        && saved.fingerprint == fingerprint
                        && saved.thread_id == params.thread_id
                        && saved.workspace_id == workspace
                        && saved.root_thread_id == root
                        && saved.turn_id == params.turn_id,
                    "conflicting dispatch"
                );
                self.check_reference(&saved).await?;
                if saved.anchor.is_none() {
                    self.resolve_linked_creation(&saved).await?;
                }
                let (_, turn) = store
                    .get_turn(&params.thread_id, &params.turn_id)
                    .await?
                    .context("missing admission")?;
                return Ok(TurnStartResponse { turn });
            }
            let thread = self
                .thread_manager
                .thread_get(&params.thread_id)
                .await
                .context("thread not loaded")?;
            let mut actions = Vec::new();
            let runtime = if provider.starts_with("cli_runtime:") {
                ResourceAction::CliRuntimeUse
            } else {
                ResourceAction::ProviderUse
            };
            for action in [
                ResourceAction::TaskCreate,
                ResourceAction::AgentTurnStart,
                runtime,
                ResourceAction::AgentExecutionObserve,
                ResourceAction::AgentExecutionCancel,
                ResourceAction::AgentRequestObserve,
                ResourceAction::AgentRequestRespond,
                ResourceAction::ThreadRead,
                ResourceAction::MessageCreate,
                ResourceAction::SkillUse,
                ResourceAction::McpUse,
            ] {
                if action == ResourceAction::TaskCreate
                    && thread.origin_kind.composer_execution_mode()
                        == ThreadComposerExecutionMode::ForegroundTurn
                {
                    continue;
                }
                if admission.project_root_action(store, action).await? {
                    actions.push(action.safe_name().to_owned());
                } else {
                    ensure!(
                        action != runtime
                            && !matches!(
                                action,
                                ResourceAction::TaskCreate
                                    | ResourceAction::AgentTurnStart
                                    | ResourceAction::ThreadRead
                            ),
                        "action denied"
                    );
                }
            }
            let catalog = self
                .composer_targets(
                    c,
                    workspace,
                    ComposerTargetsParams {
                        resources: Default::default(),
                        model_presentation: false,
                        thread_id: params.thread_id.clone(),
                        gateway_id: Some(target.gateway_id.clone()),
                        publication_id: Some(target.publication_id.clone()),
                    },
                )
                .await
                .map_err(CatalogRejection::from)?;
            let option = catalog
                .executors
                .iter()
                .filter(|e| e.identity == identity && &e.executor.provider_id == provider)
                .flat_map(|e| &e.executor.models)
                .find(|m| &m.id == model)
                .context("unpublished model")?;
            if let Some(effort) = &params.reasoning {
                ensure!(
                    option
                        .reasoning
                        .as_ref()
                        .is_some_and(|r| r.effort_options.contains(&effort.effort)),
                    "unsupported effort"
                );
            }
            let peer = self
                .gateway_links
                .as_ref()
                .context("no links")?
                .peers()
                .await
                .into_iter()
                .find(|p| {
                    p.machine.id == target.gateway_id && p.composer && p.tasks && p.compatible
                })
                .ok_or(CatalogRejection::Offline)?;
            let grant = store
                .link_grants(&peer.pairing, Some(workspace))
                .await?
                .into_iter()
                .find(|g| g.remote.as_ref() == Some(&target.publication_id))
                .ok_or(CatalogRejection::Hidden)?;
            let (_, attachments) = self
                .check_resource_request(
                    workspace,
                    &ResourceRequest {
                        selected: params.capabilities.clone(),
                        installations: resources.installations.clone(),
                    },
                    Some((&peer, &target.publication_id)),
                )
                .await?;
            let scope_id = hex::encode(Sha256::digest(format!(
                "task-scope\0{}\0{}",
                grant.id, root
            )));
            let profile = if params.mode.is_some_and(|mode| mode.is_tool_free()) {
                pioneer_protocol::ask_turn_permission_profile()
            } else {
                admission.cap_permission_profile(&resolve_turn_permission_profile(
                    params.permission_profile.as_ref(),
                ))
            };
            let security = Self::initial_turn_security(
                &params,
                workspace.to_owned(),
                provider.clone(),
                profile.clone(),
            )
            .map_err(|_| anyhow::anyhow!("invalid source permissions"))?;
            let author = message_turn::resolve_turn_author_snapshot(store, &actor)
                .await?
                .context("no principal")?;
            if thread.origin_kind.composer_execution_mode()
                == ThreadComposerExecutionMode::ForegroundTurn
            {
                ensure!(
                    thread.origin_kind == ThreadOriginKind::TaskRun,
                    "unsupported conversation"
                );
                let mut policy = crate::compaction::frozen::default_task_context_policy();
                policy.include_artifacts = false;
                let history = self
                    .capture_authorized_task_basis_prepared(
                        store,
                        c.principal(),
                        workspace,
                        &params.thread_id,
                        None,
                        Some(&params.turn_id),
                        Some(&policy),
                    )
                    .await?;
                let launch = ForegroundLaunch {
                    resources,
                    run_id: None,
                    source_thread: params.thread_id.clone(),
                    source_root: root.to_owned(),
                    author,
                    session: c.principal().session_id.clone(),
                    actions,
                    identity: Some(identity),
                    turn: params,
                    permissions: profile,
                    security_cap: crate::turn_security::task_security_cap_from_snapshot(&security),
                    context: crate::task_tools::linked_history(history.messages)?,
                    source_skills: vec![],
                    source_packs: vec![],
                    execute_at_source: false,
                };
                ensure!(
                    self.current_authorization_revision().await? == admission.policy_provenance().1,
                    "stale admission"
                );
                return self
                    .send_foreground(
                        workspace,
                        &peer.pairing,
                        TaskAddress {
                            request_id,
                            scope_id,
                            grant_id: grant.id,
                            publication: target.publication_id,
                        },
                        launch,
                    )
                    .await;
            }
            let mentions =
                message_turn::resolve_turn_collaboration_metadata(store, &actor, &params).await?;
            let outcome = self
                .thread_manager
                .prepare_linked_composer_turn(
                    c.connection_id(),
                    &params,
                    author.clone(),
                    mentions,
                    profile.clone(),
                )
                .await?;
            let mut task =
                Self::composer_task_params(&thread, &params, model, provider, &profile, &security);
            task.workspace_id.clear();
            task.owner_kind = TaskOwnerKind::Workspace;
            task.owner_id = None;
            task.created_by_thread_id = None;
            task.created_by_turn_id = None;
            task.delivery_policy = None;
            task.metadata = None;
            task.launch = Some(AgentLaunchSelection {
                agent: AgentIdentitySelection::Exact {
                    agent_identity_id: identity,
                },
                execution: AgentExecutionSelection {
                    profile: AgentExecutionProfileSelection::Model {
                        provider_id: Some(provider.clone()),
                        model_id: model.clone(),
                    },
                    permission_profile: None,
                    reasoning: params.reasoning.clone(),
                    skill_ids: vec![],
                    mcp_server_ids: vec![],
                    selected_capabilities: vec![],
                },
            });
            let context = if admission.runtime_draft().is_some() {
                vec![]
            } else {
                let mut policy = crate::compaction::frozen::default_task_context_policy();
                policy.include_artifacts = false;
                let history = self
                    .capture_authorized_task_basis_prepared(
                        store,
                        c.principal(),
                        workspace,
                        &params.thread_id,
                        None,
                        Some(&params.turn_id),
                        Some(&policy),
                    )
                    .await?;
                crate::task_tools::linked_history(history.messages)?
            };
            let launch = TaskLaunch {
                resources: pioneer_protocol::linked_tasks::ResourceRequest {
                    selected: params.capabilities.clone(),
                    ..resources
                },
                initiator: admission.initiating_principal_id().clone(),
                source_session: c.principal().session_id.clone(),
                source_root: root.to_owned(),
                actions,
                params: task,
                creator: None,
                creator_graph_root: None,
                composer: Some(ComposerSource {
                    author,
                    mode,
                    input: input.clone(),
                }),
                source_depth: 0,
                context,
                source_permissions: profile.clone(),
                backend: None,
            };
            ensure!(
                launch.valid_source()
                    && self.current_authorization_revision().await?
                        == admission.policy_provenance().1,
                "stale admission"
            );
            let reference = pioneer_crud::LinkedTaskReference {
                id,
                pairing: peer.pairing,
                workspace_id: workspace.to_owned(),
                scope_id,
                request_id,
                fingerprint,
                gateway_id: target.gateway_id,
                gateway_name: peer.machine.name,
                publication: target.publication_id,
                grant_id: grant.id,
                thread_id: params.thread_id.clone(),
                turn_id: params.turn_id.clone(),
                root_thread_id: root.to_owned(),
                remote_task_id: None,
                anchor: None,
                revision: 0,
                revoked: false,
                revoke_pending: false,
                attached: false,
                parent_cancel_pending: false,
                run_id: None,
                observation: None,
            };
            let draft = admission.runtime_draft().map(|d| match d.creator() {
                RuntimeDraftCreator::Absolute { access_class } => (*access_class, None),
                RuntimeDraftCreator::ScopedPrincipal {
                    gateway_id,
                    principal_id,
                    access_class,
                } => (
                    *access_class,
                    Some((gateway_id.clone(), principal_id.clone())),
                ),
            });
            let audit_event = self.turn_profile_selected_audit_event_for_turn(
                workspace,
                &params.thread_id,
                &params.turn_id,
                profile,
            );
            store
                .materialize_linked_composer_turn(
                    pioneer_crud::CompletedMessageTurnWrite {
                        thread: &outcome.materialization.thread,
                        sandbox_mode: outcome.materialization.sandbox_mode,
                        started_turn: &outcome.materialization.turn,
                        input: &params.input,
                        actor,
                        completed: outcome.completed_notification.clone(),
                        audit_event,
                    },
                    draft,
                    reference.clone(),
                    (!attachments.is_empty()).then(|| TurnItem::UserMessage {
                        id: super::user_message_item_id(&params.turn_id),
                        text: input.join("\n"),
                        attachments,
                    }),
                )
                .await?;
            if let Some(draft) = admission.runtime_draft() {
                self.complete_runtime_draft_materialization_record(draft)
                    .await;
            }
            if self
                .thread_manager
                .commit_completed_message_turn(&outcome)
                .await
                .is_err()
            {
                tracing::warn!("linked composer input persisted after thread unloaded");
            }
            self.dirty_push(workspace, Some(&params.thread_id), None, None, false, None);
            self.send_notification_to_authorized_thread_connections(
                &params.thread_id,
                events::TURN_STARTED,
                &outcome.started_notification,
                outcome.notification_connection_ids.clone(),
            )
            .await;
            self.send_notification_to_authorized_thread_connections(
                &params.thread_id,
                events::TURN_COMPLETED,
                &outcome.completed_notification,
                outcome.notification_connection_ids,
            )
            .await;
            self.notify_semantic_user_message_changed(
                workspace,
                &params.thread_id,
                &params.turn_id,
            )
            .await;
            match self
                .forward_linked_task(&reference, TaskOperation::Create(Box::new(launch)))
                .await
            {
                Ok(TaskReply::Accepted(state)) => {
                    self.record_linked_state(&reference, *state).await?;
                }
                _ => {
                    self.resolve_linked_creation(&reference).await?;
                }
            }
            Ok(outcome.response)
        })
    }
}
