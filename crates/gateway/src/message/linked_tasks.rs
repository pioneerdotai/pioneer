//! Operations on a Task admitted by a linked workspace. Routing keys are
//! authenticated by Links and resolved again for every read and mutation.
use super::{
    ConnectionId, JsonRpcRequest, JsonRpcResponse, MessageProcessor, RequestContext,
    agent_action_tools, events, methods,
};
use crate::authorization::{
    AuthorizationExternalError, AuthorizationResolver, AuthorizationService, ProofResolution,
    ResourceAction,
};
use anyhow::{Context, Result, bail, ensure};
use futures_util::future::BoxFuture;
use pioneer_crud::{LinkedTaskOrigin as Origin, LinkedTaskReference as Reference};
use pioneer_gateway_links::{Result as LinkResult, TaskSource};
use pioneer_protocol::{gateway_links::Problem, linked_tasks::*, *};
use sha2::{Digest, Sha256};
use std::sync::{Arc, Weak};

#[derive(Debug)]
struct AdmissionStage(&'static str);

impl std::fmt::Display for AdmissionStage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

pub(super) struct Source(pub(super) Weak<MessageProcessor>);

impl TaskSource for Source {
    fn request(
        &self,
        pairing: String,
        request: TaskRequest,
    ) -> BoxFuture<'static, LinkResult<TaskReply>> {
        let owner = self.0.upgrade();
        Box::pin(async move {
            let p = owner.ok_or(Problem::Unreachable)?;
            p.handle_linked_task(pairing, request).await.map_err(|err| {
                // Report the server-side stage only. Payloads can contain private input.
                let stage = err
                    .downcast_ref::<AdmissionStage>()
                    .map(|s| s.0)
                    .unwrap_or("operation");
                tracing::warn!(
                    stage,
                    reason = err
                        .downcast_ref::<&'static str>()
                        .copied()
                        .unwrap_or("unclassified"),
                    "linked request rejected"
                );
                Problem::Forbidden
            })
        })
    }
    fn availability(&self, pairing: &str, connected: bool) {
        let Some(p) = self.0.upgrade() else { return };
        let pair = pairing.to_owned();
        if !connected {
            tokio::spawn(async move {
                p.linked_views
                    .runs
                    .lock()
                    .await
                    .retain(|_, (id, _, _)| id != &pair);
                p.refresh_linked_capabilities(&pair).await;
            });
            return;
        }
        p.linked_views.reconnected.notify_waiters();
        tokio::spawn(async move {
            p.refresh_linked_capabilities(&pair).await;
            if p.resume_linked_tasks(&pair).await.is_err() {
                tracing::warn!("failed to resume linked tasks");
            }
        });
    }
    fn revoke(&self, pairing: String) -> BoxFuture<'static, LinkResult<()>> {
        let owner = self.0.upgrade();
        Box::pin(async move {
            owner
                .ok_or(Problem::Unreachable)?
                .withdraw_tasks(&pairing, None)
                .await
                .map_err(|_| Problem::Storage)
        })
    }
    fn pending_revocation(&self, pairing: String) -> BoxFuture<'static, LinkResult<bool>> {
        let owner = self.0.upgrade();
        Box::pin(async move {
            let p = owner.ok_or(Problem::Unreachable)?;
            Ok(p.crud_store
                .has_linked_tasks(&pairing)
                .await
                .map_err(|_| Problem::Storage)?)
        })
    }
}

pub(super) trait Address {
    fn address(&self) -> TaskAddress;
}
macro_rules! address {
    ($t:ty) => {
        impl Address for $t {
            fn address(&self) -> TaskAddress {
                TaskAddress {
                    publication: self.publication.clone(),
                    grant_id: self.grant_id.clone(),
                    request_id: self.request_id.clone(),
                    scope_id: self.scope_id.clone(),
                }
            }
        }
    };
}
address!(Origin);
address!(Reference);
address!(pioneer_crud::LinkedTurnBinding);

pub(super) enum InteractionSource<'a> {
    Run(&'a Origin, &'a str),
    Turn(&'a str),
}

impl MessageProcessor {
    pub(crate) fn linked_task_changes(&self, turn: &str) -> pioneer_tasks::TaskWaitChanges {
        (
            turn.to_owned(),
            self.linked_views
                .changes
                .get_or_init(|| tokio::sync::broadcast::channel(256).0)
                .subscribe(),
        )
    }
    pub(crate) fn wake_linked_waits(&self, turn: &str, steered: bool) {
        if let Some(tx) = self.linked_views.changes.get() {
            let _ = tx.send((turn.to_owned(), steered));
        }
    }
    pub(crate) async fn linked_dispatch_lock(&self, id: &str) -> Arc<tokio::sync::Mutex<()>> {
        super::mutation_mutex(&self.linked_views.dispatches, id).await
    }

    pub(super) async fn active_linked_origin(&self, id: &str) -> Result<Origin> {
        let o = self
            .crud_store
            .linked_task_origin(id)
            .await?
            .context("unknown task origin")?;
        ensure!(
            !o.revoked
                && self
                    .published_space(&o.pairing, &o.publication)
                    .await
                    .ok()
                    .is_some_and(|s| s.id() == o.workspace_id),
            "withdrawn publication"
        );
        Ok(o)
    }

    pub(crate) async fn check_reference(&self, r: &Reference) -> Result<()> {
        ensure!(
            !r.revoked
                && self
                    .crud_store
                    .link_grants(&r.pairing, Some(&r.workspace_id))
                    .await?
                    .iter()
                    .any(|g| g.remote.as_ref() == Some(&r.publication) && g.id == r.grant_id),
            "withdrawn assignment"
        );
        Ok(())
    }

    pub(crate) async fn forward_linked_task(
        &self,
        r: &Reference,
        operation: TaskOperation,
    ) -> Result<TaskReply> {
        self.check_reference(r).await?;
        let links = self.gateway_links.as_ref().context("missing links")?;
        // Only creation has a durable, request-scoped receipt. Never queue
        // stops, approvals or other controls for a future connection.
        let retry = match &operation {
            TaskOperation::Create(launch) => Some(launch.clone()),
            _ => None,
        };
        let request = |operation| TaskRequest {
            address: r.address(),
            operation,
        };
        let mut reply = links.task(&r.pairing, request(operation)).await;
        if matches!(reply, Err(Problem::Unreachable))
            && let Some(launch) = retry
        {
            let ready = async {
                loop {
                    let changed = self.linked_views.reconnected.notified();
                    if links
                        .peers()
                        .await
                        .iter()
                        .any(|p| p.pairing == r.pairing && p.tasks)
                    {
                        break;
                    }
                    changed.await;
                }
            };
            if tokio::time::timeout(std::time::Duration::from_secs(12), ready)
                .await
                .is_ok()
            {
                self.check_reference(r).await?;
                reply = links
                    .task(&r.pairing, request(TaskOperation::Create(launch)))
                    .await;
            }
        }
        let reply = reply.map_err(|e| anyhow::anyhow!("task link: {e:?}"))?;
        self.check_reference(r).await?;
        Ok(reply)
    }

    async fn handle_linked_task(
        self: &Arc<Self>,
        pairing: String,
        request: TaskRequest,
    ) -> Result<TaskReply> {
        let TaskRequest { address, operation } = request;
        for part in [
            &address.request_id,
            &address.grant_id,
            &address.scope_id,
            &address.publication,
        ] {
            ensure!(
                !part.is_empty() && part.len() <= 128 && !part.chars().any(char::is_control),
                "malformed address"
            );
        }
        let store = &self.crud_store;
        match operation {
            TaskOperation::Foreground(op) => {
                return self.handle_foreground(&pairing, address, *op).await;
            }
            TaskOperation::Create(launch) => {
                return self.accept_linked_task(&pairing, address, *launch).await;
            }
            TaskOperation::ResolveAttached => {
                // A withdrawn publication cannot admit a delayed Create. Only
                // a definitive absence closes the dependency, never a read error.
                let space = match self.published_space(&pairing, &address.publication).await {
                    Ok(space) => space,
                    Err(Problem::Forbidden) => return Ok(TaskReply::AdmissionClosed),
                    Err(problem) => bail!("failed to resolve publication: {problem:?}"),
                };
                return match store
                    .resolve_linked_admission(&pairing, space.id(), &address)
                    .await?
                {
                    Some(o) => Ok(TaskReply::State(Box::new(self.linked_state(&o).await?))),
                    None => Ok(TaskReply::AdmissionClosed),
                };
            }
            TaskOperation::Terminal { .. }
            | TaskOperation::Changed { .. }
            | TaskOperation::Update { .. }
            | TaskOperation::Deliver(_) => {
                let r = store
                    .linked_task_by_request(&pairing, &address.request_id)
                    .await?
                    .context("unknown dispatch")?;
                ensure!(r.address() == address, "different assignment");
                self.check_reference(&r).await?;
                if let TaskOperation::Terminal { delivery_id, state } = operation {
                    ensure!(
                        !delivery_id.is_empty()
                            && delivery_id.len() <= 128
                            && state.anchor.status.is_terminal()
                            && state.anchor.attachment == TaskAttachmentMode::Attached
                            && state.observation.is_some(),
                        "invalid terminal receipt"
                    );
                    self.record_linked_state(&r, *state).await?;
                    return Ok(TaskReply::Delivered(delivery_id));
                }
                if let TaskOperation::Update { run_id, update } = operation {
                    self.consume_linked_update(&r, &run_id, *update).await?;
                    return Ok(TaskReply::Ack);
                }
                if let TaskOperation::Deliver(result) = operation {
                    let receipt = self.publish_linked_result(&r, *result).await?;
                    return Ok(TaskReply::Delivered(receipt));
                }
                let p = self.clone();
                tokio::spawn(async move {
                    let _ = p.refresh_linked_task(&r).await;
                });
                return Ok(TaskReply::Ack);
            }
            TaskOperation::Revoke => {
                if let Some(origin) = store
                    .incoming_linked_task(&pairing, &address.request_id)
                    .await?
                {
                    ensure!(origin.address() == address, "different origin");
                    self.stop_linked_origin(&origin, true).await?;
                } else if let Some(r) = store
                    .linked_task_by_request(&pairing, &address.request_id)
                    .await?
                {
                    ensure!(r.address() == address, "different assignment");
                    self.revoke_linked_reference(&r, false).await?;
                }
                return Ok(TaskReply::Ack);
            }
            _ => (),
        }
        let o = store
            .incoming_linked_task(&pairing, &address.request_id)
            .await?
            .context("unknown incoming task")?;
        ensure!(o.address() == address, "different origin");
        self.active_linked_origin(&o.id).await?;
        match operation {
            TaskOperation::Review {
                reviewer,
                thread_id,
                turn_id,
                operation,
            } => {
                let mut context =
                    pioneer_tasks::TaskMutationContext::parent_agent(thread_id, turn_id);
                context.actor_id = Some(reviewer.agent_execution_id.to_string());
                context.linked_review = Some(pioneer_tasks::LinkedReview {
                    address,
                    reviewer: *reviewer,
                });
                let service = self.task_runtime.service();
                match *operation {
                    ReviewOperation::Read {
                        candidate_id,
                        cursor,
                        max_bytes,
                    } => {
                        let mut candidate = service
                            .get_task_result_candidate_for_reviewer(context, &candidate_id)
                            .await?;
                        ensure!(
                            candidate.task_id == o.id,
                            "candidate belongs to another task"
                        );
                        if let Some(result) = &mut candidate.result {
                            result.artifacts.clear();
                        }
                        let page = crate::task_projection::project_task_result_read_response(
                            &candidate,
                            cursor.as_deref(),
                            max_bytes,
                        )
                        .map_err(anyhow::Error::msg)?;
                        return Ok(TaskReply::Candidate(Box::new(page)));
                    }
                    ReviewOperation::Accept(mut params) => {
                        params.task_id = o.id.clone();
                        service
                            .accept_task_result_candidate(context, params)
                            .await?;
                    }
                    ReviewOperation::Revise(mut params) => {
                        params.task_id = o.id.clone();
                        let revised = service
                            .revise_task_result_candidate(context, params)
                            .await?;
                        self.task_agent_executor
                            .dispatch_revision_turn(revised)
                            .await?;
                    }
                }
                Ok(TaskReply::State(Box::new(self.linked_state(&o).await?)))
            }
            TaskOperation::Detach | TaskOperation::CancelAttached => {
                // Both decisions come through this owner. Serialize the check
                // with the transition, including retries on a second route.
                let _control = super::mutation_mutex(&self.linked_views.controls, &o.id)
                    .await
                    .lock_owned()
                    .await;
                self.active_linked_origin(&o.id).await?;
                let current = store.get_task(&o.id).await?.context("missing task")?;
                if current
                    .task
                    .lifecycle_policy
                    .as_ref()
                    .is_some_and(|l| l.attachment == TaskAttachmentMode::Attached)
                    && !current.task.status.is_terminal()
                {
                    if matches!(operation, TaskOperation::Detach) {
                        let result = self
                            .task_runtime
                            .service()
                            .detach_task(
                                Default::default(),
                                TaskDetachParams {
                                    task_id: o.id.clone(),
                                },
                            )
                            .await;
                        if let Err(error) = result {
                            let state = self.linked_state(&o).await?;
                            if !state.anchor.status.is_terminal()
                                && state.anchor.attachment != TaskAttachmentMode::Detached
                            {
                                return Err(error);
                            }
                        }
                    } else {
                        self.task_runtime
                            .background_control_service()
                            .cancel_task(
                                Default::default(),
                                TaskCancelParams {
                                    task_id: o.id.clone(),
                                    reason: Some("parent turn ended".into()),
                                    scope: TaskCancelScope::AttachedSubtree,
                                },
                            )
                            .await?;
                    }
                }
                Ok(TaskReply::State(Box::new(self.linked_state(&o).await?)))
            }
            TaskOperation::RunNow { action_id } => {
                let receipt = self
                    .task_runtime
                    .service()
                    .run_linked_task_now(&o.id, action_id)
                    .await?;
                Ok(TaskReply::Run(receipt.run_id))
            }
            TaskOperation::State => Ok(TaskReply::State(Box::new(self.linked_state(&o).await?))),
            TaskOperation::Cancel { run_id } => {
                if let Some(run) = run_id {
                    ensure!(
                        store
                            .get_task(&o.id)
                            .await?
                            .context("unknown task")?
                            .runs
                            .iter()
                            .any(|r| r.id == run),
                        "wrong task run"
                    );
                }
                self.stop_linked_origin(&o, false).await?;
                Ok(TaskReply::State(Box::new(self.linked_state(&o).await?)))
            }
            _ => self.linked_run_operation(&o, operation).await,
        }
    }

    async fn linked_state(&self, o: &Origin) -> Result<TaskState> {
        // The anchor and wait projection are separate reads. Never combine
        // different revisions even when review changes concurrently.
        for _ in 0..4 {
            let state = self.read_linked_state(o).await?;
            if state.observation.is_none()
                || state.revision == self.crud_store.task_event_frontier(&o.id).await?
            {
                return Ok(state);
            }
        }
        bail!("linked task changed while reading")
    }

    async fn linked_card_author(&self, item: &TaskTurnItem) -> Result<Option<TurnAuthorSnapshot>> {
        let (Some(thread), Some(turn)) = (
            item.child_thread_id.as_deref(),
            item.child_turn_id.as_deref(),
        ) else {
            return Ok(None);
        };
        self.timeline_agent_author_for_turn(thread, turn).await
    }

    async fn read_linked_state(&self, o: &Origin) -> Result<TaskState> {
        let revision = self.crud_store.task_event_frontier(&o.id).await?;
        let task = self
            .crud_store
            .get_task(&o.id)
            .await?
            .context("unknown task")?;
        ensure!(
            task.task.workspace_id == o.workspace_id,
            "workspace mismatch"
        );
        let mut anchor = if let Some(run) = task.runs.last() {
            crate::task_tools::task_turn_item_from_response_for_run(
                self,
                &task,
                &run.id,
                crate::task_tools::task_anchor_id(&o.id),
            )
            .await?
        } else {
            crate::task_tools::task_turn_item_from_response(self, &task).await?
        };
        anchor.execution_author = self.linked_card_author(&anchor).await?;
        let run_status =
            (anchor.run_id.is_some() && Self::separate_linked_runs(&task)).then_some(anchor.status);
        if task.task.status.is_terminal() || run_status.is_some() {
            anchor.status = task.task.status;
        }
        anchor.next_fire_at = task.triggers.iter().filter_map(|t| t.next_fire_at).min();
        let candidate_id = task
            .result_candidates
            .iter()
            .rev()
            .find(|c| {
                Some(&c.run_id) == anchor.run_id.as_ref()
                    && matches!(
                        c.status,
                        TaskResultCandidateStatus::PendingReview
                            | TaskResultCandidateStatus::Accepted
                    )
            })
            .map(|c| c.id.clone());
        let mut output = serde_json::json!({});
        crate::task_tools::enrich_task_webhook_output(self, &task.triggers, &mut output).await?;
        let observation = if anchor.attachment == TaskAttachmentMode::Attached {
            let snapshot = self
                .task_runtime
                .service()
                .get_wait_state_snapshot(TaskWaitParams {
                    task_ids: vec![o.id.clone()],
                    run_ids: Vec::new(),
                    timeout_ms: Some(0),
                    mode: TaskWaitMode::AllTerminalOrReviewRequired,
                    return_completed: true,
                    return_pending: true,
                })
                .await?;
            let mut public = crate::task_projection::project_task_wait(&snapshot);
            let mut observation = if let Some(mut review) = public.review_required.pop() {
                review.review_content = None;
                review.candidate.result = None;
                review.candidate.summary = anchor.result_preview.clone();
                AttachedObservation::Review(Box::new(review))
            } else {
                let item = public
                    .completed
                    .pop()
                    .or_else(|| public.failed.pop())
                    .or_else(|| public.blocked.pop())
                    .or_else(|| public.cancelled.pop())
                    .or_else(|| public.pending.pop())
                    .context("missing task outcome")?;
                AttachedObservation::Item {
                    item,
                    accepted: candidate_id.clone(),
                }
            };
            let item = match &mut observation {
                AttachedObservation::Item { item, .. } => item,
                AttachedObservation::Review(r) => &mut r.item,
            };
            item.task.goal.clear();
            item.task.finish_request = None;
            item.task.result = None;
            item.task.owner_id = None;
            if let Some(run) = &mut item.run {
                run.result = None;
                run.task_event = None;
            }
            Some(Box::new(observation))
        } else {
            None
        };
        Ok(TaskState {
            observation,
            run_status,
            task_id: o.id.clone(),
            revision,
            anchor,
            webhook_url: output["webhookUrl"].as_str().map(str::to_owned),
            candidate_id,
        })
    }

    async fn accept_linked_task(
        &self,
        pair: &str,
        address: TaskAddress,
        mut launch: TaskLaunch,
    ) -> Result<TaskReply> {
        let workspace = self
            .published_space(pair, &address.publication)
            .await
            .map_err(|_| anyhow::anyhow!("unpublished workspace"))?;
        let fingerprint = hex::encode(Sha256::digest(serde_json::to_vec(&launch)?));
        let existing = self
            .crud_store
            .incoming_linked_task(pair, &address.request_id)
            .await?;
        if let Some(o) = existing {
            ensure!(
                !o.revoked
                    && o.address() == address
                    && o.fingerprint == fingerprint
                    && o.workspace_id == workspace.id(),
                "task replay conflict"
            );
            return Ok(TaskReply::Accepted(Box::new(self.linked_state(&o).await?)));
        }
        ensure!(launch.valid_source(), "invalid linked task creator");
        let execution_depth = launch.execution_depth().context("invalid source depth")?;
        let params = &mut launch.params;
        ensure!(
            params.executor_kind == TaskExecutorKind::Agent
                && params.metadata.is_none()
                && pioneer_tasks::valid_linked_lifecycle(params)
                && params.parent_task_id.is_none()
                && params.created_by_thread_id.is_none()
                && params.created_by_turn_id.is_none()
                && params.owner_id.is_none()
                && params.owner_kind == TaskOwnerKind::Workspace
                && params.workspace_id.is_empty()
                && params.delivery_policy.is_none(),
            "invalid delegated workspace task"
        );
        let spec = params
            .agent_spec
            .as_mut()
            .context("agent specification missing")?;
        ensure!(
            launch.source_depth >= 0
                && launch.source_depth < spec.max_depth
                && spec.max_depth <= 10,
            "invalid delegation depth"
        );
        spec.depth = execution_depth;
        let selection = params
            .launch
            .as_ref()
            .context("execution selection missing")?;
        let AgentExecutionProfileSelection::Model {
            provider_id: Some(provider),
            model_id,
        } = &selection.execution.profile
        else {
            bail!("explicit model required")
        };
        let backend = if let Some(id) = provider.strip_prefix("cli_runtime:") {
            super::cli_runtime::cli_execution_backend(self.load_cli_runtime_instances()?, id)
                .context("unknown runtime")?
        } else {
            AgentExecutionBackend::ApiProvider {
                provider: provider.clone(),
            }
        };
        let (mut selection, binding) = agent_action_tools::resolve_workspace_task_launch(
            self,
            workspace.id(),
            provider,
            model_id,
            Some(selection),
            Some(&backend),
            &address.request_id,
        )
        .await
        .context(AdmissionStage("resolve executor"))?;
        let (identity, profile) = binding.context("no published identity")?;
        ensure!(
            profile.provider_id == *provider && profile.model_id == *model_id,
            "executor mismatch"
        );
        spec.model = Some(profile.model_id.clone());
        spec.model_provider = Some(profile.provider_id.clone());
        // The Task, the CLI approval adapter and the security snapshot must all
        // use the same intersection, including the destination policy.
        let effective = crate::turn_security::linked_task_permission_profile(
            &launch.source_permissions,
            spec.security_cap
                .as_ref()
                .context("missing task security cap")?,
        )?;
        let cap = task_permission_cap_from_snapshot(&effective);
        spec.permission_cap = Some(cap.clone());
        // Never accept a pre-expanded grant or execution snapshot from the peer.
        ensure!(
            selection.execution.selected_capabilities.is_empty()
                && selection.execution.skill_ids.is_empty()
                && selection.execution.mcp_server_ids.is_empty(),
            "untrusted launch grants"
        );
        if !launch.resources.is_empty() {
            ensure!(
                launch
                    .composer
                    .as_ref()
                    .is_none_or(|c| c.mode == ThreadMode::Agent),
                "tool-free mode"
            );
            let prepared = self
                .prepare_resource_request(workspace.id(), &launch.resources, &mut selection)
                .await?;
            self.check_runtime_resources(workspace.id(), provider, &prepared.execution)
                .await?;
            launch.resources.selected = prepared.execution;
        }
        let ceiling = ChildAgentLaunchGrantSet::new(vec![identity.clone()])
            .and_then(|g| {
                g.with_policy(
                    false,
                    false,
                    false,
                    selection.execution.skill_ids.clone(),
                    selection.execution.mcp_server_ids.clone(),
                    cap,
                )
            })
            .map_err(|_| anyhow::anyhow!("invalid task ceiling"))?;
        let task_id = pioneer_crud::canonical_agent_id(
            'K',
            &format!("incoming-task\0{pair}\0{}", address.request_id),
        );
        let grant = crate::authorization::derive_task_agent_authorization_grant_seed(
            identity.id.clone(),
            &task_id,
            "thread_agent",
            self.current_authorization_revision().await?,
            ceiling,
        )
        .map_err(|_| anyhow::anyhow!("no execution grant"))?;
        params.workspace_id = workspace.id().to_owned();
        params.owner_id = Some(params.workspace_id.clone());
        params.launch = Some(selection.clone());
        params.delivery_policy = Some(TaskDeliveryPolicy {
            mode: TaskDeliveryMode::LinkedGateway,
            thread_target: None,
            thread_id: None,
            webhook_url: None,
            include_result: true,
            format: TaskDeliveryFormat::FullResult,
        });
        launch.backend = Some(backend);
        let origin = Origin {
            id: task_id,
            pairing: pair.to_owned(),
            workspace_id: workspace.id().to_owned(),
            publication: address.publication.clone(),
            grant_id: address.grant_id.clone(),
            scope_id: address.scope_id.clone(),
            request_id: address.request_id.clone(),
            admission: serde_json::to_string(&launch)?,
            revoked: false,
            fingerprint: fingerprint.clone(),
        };
        let webhook_secret_ref =
            if crate::task_tools::is_webhook_trigger(&launch.params.trigger.spec) {
                let id = pioneer_crud::canonical_agent_id(
                    'W',
                    &format!("{}:{}", pair, address.request_id),
                );
                self.gateway_secrets.ensure_webhook_secret(&id)?;
                Some(id)
            } else {
                None
            };
        let context = pioneer_tasks::TaskCreateContext {
            webhook_secret_ref,
            actor_id: Some(launch.creator_id()),
            creator_presentation_snapshot: launch.creator,
            creator_work_graph_root_execution_id: launch
                .creator_graph_root
                .map(|id| id.to_string()),
            linked_origin: Some(origin),
            resolved_launch_identity: Some(identity),
            resolved_launch_profile: Some(profile),
            launch_selection: Some(selection),
            agent_authorization_grant: Some(grant),
            ..Default::default()
        };
        let created = self
            .task_runtime
            .service()
            .create_task(context, launch.params)
            .await;
        // Concurrent retry can have won the unique index in TaskCreated.
        let origin = match self
            .crud_store
            .incoming_linked_task(pair, &address.request_id)
            .await?
        {
            Some(o) if o.address() == address && !o.revoked && o.fingerprint == fingerprint => o,
            _ => {
                created.context(AdmissionStage("commit Task"))?;
                bail!("missing committed task origin")
            }
        };
        let state = self
            .linked_state(&origin)
            .await
            .context(AdmissionStage("read Task"))?;
        Ok(TaskReply::Accepted(Box::new(state)))
    }

    pub(crate) async fn record_linked_state(
        &self,
        r: &Reference,
        state: TaskState,
    ) -> Result<TaskTurnItem> {
        // Create replies and unsolicited updates may arrive in either order.
        // Serialize only this reference's local projection, outside network I/O.
        let _guard = super::mutation_mutex(&self.linked_views.anchors, &r.id)
            .await
            .lock_owned()
            .await;
        self.check_reference(r).await?;
        let current = self
            .crud_store
            .linked_task_reference(&r.id)
            .await?
            .context("missing dispatch")?;
        ensure!(
            !current.revoked
                && current
                    .remote_task_id
                    .as_ref()
                    .is_none_or(|id| id == &state.task_id),
            "invalid dispatch"
        );
        let mut item = state.anchor;
        let mut next = current.clone();
        next.run_id = item.run_id.clone();
        next.attached = item.attachment == TaskAttachmentMode::Attached;
        ensure!(
            next.attached == state.observation.is_some(),
            "missing or unexpected attached state"
        );
        if let Some(mut obs) = state.observation {
            if !current.attached && state.revision <= current.revision {
                return Ok(serde_json::from_str(
                    current
                        .anchor
                        .as_deref()
                        .context("missing detached anchor")?,
                )?);
            }
            ensure!(
                current.attached && item.trigger_kind == TaskTriggerKind::Immediate,
                "unexpected reattachment"
            );
            let scoped = match obs.as_mut() {
                AttachedObservation::Item { item, accepted } => {
                    if let Some(candidate) = accepted {
                        *candidate = format!("linked/{}/{}", current.id, candidate);
                    }
                    item
                }
                AttachedObservation::Review(review) => {
                    ensure!(
                        review.candidate.task_id == state.task_id
                            && Some(&review.candidate.run_id) == item.run_id.as_ref()
                            && item.status == TaskStatus::WaitingReview,
                        "invalid review"
                    );
                    review.review_content = None;
                    review.candidate.result = None;
                    review.candidate.task_id = current.id.clone();
                    review.candidate.id = format!("linked/{}/{}", current.id, review.candidate.id);
                    &mut review.item
                }
            };
            ensure!(
                scoped.task.id == state.task_id
                    && crate::task_tools::linked_anchor_status(
                        scoped.task.status,
                        scoped.run.as_ref().map(|run| run.status)
                    ) == item.status
                    && scoped.run.as_ref().map(|v| &v.id) == item.run_id.as_ref(),
                "inconsistent task projection"
            );
            scoped.task.id = current.id.clone();
            scoped.task.goal.clear();
            scoped.task.owner_id = None;
            scoped.task.finish_request = None;
            scoped.task.result = None;
            scoped.task.root_task_id = None;
            scoped.task.parent_task_id = None;
            scoped.task.created_by_thread_id = None;
            scoped.task.created_by_turn_id = None;
            if let Some(run) = &mut scoped.run {
                ensure!(run.task_id == state.task_id, "invalid task run");
                run.task_id = current.id.clone();
                run.result = None;
                run.task_event = None;
            }
            next.observation = Some(serde_json::to_string(&obs)?);
        } else {
            next.observation = None;
        }
        if current.revision > state.revision {
            return Ok(serde_json::from_str(
                current.anchor.as_deref().context("missing anchor")?,
            )?);
        }
        ensure!(
            item.task_id == state.task_id && item.executor_kind == TaskExecutorKind::Agent,
            "invalid Task state"
        );
        Self::scope_linked_card(r, &mut item)?;
        let anchor = serde_json::to_string(&item)?;
        let changed = current.attached != next.attached || current.observation != next.observation;
        if current.revision == state.revision
            && current.anchor.as_ref() == Some(&anchor)
            && !changed
        {
            self.publish_linked_cards(r, item.clone(), state.run_status)
                .await?;
            return Ok(item);
        }
        if !self
            .crud_store
            .remember_linked_task(&next, &state.task_id, state.revision, anchor)
            .await?
        {
            let current = self
                .crud_store
                .linked_task_reference(&r.id)
                .await?
                .context("unknown reference")?;
            ensure!(
                !current.revoked && current.remote_task_id.as_ref() == Some(&state.task_id),
                "dispatch conflict"
            );
            return Ok(serde_json::from_str(
                current.anchor.as_deref().context("missing anchor")?,
            )?);
        }
        if changed {
            self.wake_linked_waits(&r.turn_id, false);
        }
        self.publish_linked_cards(r, item.clone(), state.run_status)
            .await?;
        Ok(item)
    }

    fn separate_linked_runs(task: &TaskGetResponse) -> bool {
        task.triggers
            .iter()
            .any(|t| t.spec.is_recurring() || crate::task_tools::is_webhook_trigger(&t.spec))
    }

    fn scope_linked_card(r: &Reference, item: &mut TaskTurnItem) -> Result<()> {
        ensure!(
            item.execution_author
                .as_ref()
                .is_none_or(TurnAuthorSnapshot::is_execution_author),
            "invalid linked card author"
        );
        item.task_id = r.id.clone();
        item.id = crate::task_tools::task_anchor_id(&r.id);
        item.created_by_turn_id = Some(r.turn_id.clone());
        item.parent_task_id = None;
        item.root_task_id = None;
        item.linked = Some(LinkedTaskView {
            reference_id: r.id.clone(),
            gateway_name: r.gateway_name.clone(),
            run_id: item.run_id.clone(),
        });
        // The navigation id is only a reference. Never treat a provider-supplied
        // execution thread id as a local thread id.
        if item.child_thread_id.is_some() {
            item.child_thread_id = item
                .run_id
                .as_ref()
                .map(|id| format!("linked/{}/{}", r.id, id));
        }
        Ok(())
    }

    async fn publish_linked_cards(
        &self,
        r: &Reference,
        mut item: TaskTurnItem,
        run_status: Option<TaskStatus>,
    ) -> Result<()> {
        if let (Some(status), Some(run)) = (run_status, item.run_id.as_deref()) {
            let mut occurrence = item.clone();
            occurrence.id = crate::task_tools::task_run_anchor_id(run);
            occurrence.status = status;
            occurrence.next_fire_at = None;
            self.publish_linked_anchor(r, occurrence).await?;
            // The schedule has its own card. It must never redirect an older run.
            item.run_id = None;
            item.execution_author = None;
            if let Some(link) = item.linked.as_mut() {
                link.run_id = None;
            }
            item.child_thread_id = None;
            item.child_turn_id = None;
            item.started_at = None;
            item.result_preview = None;
            item.progress_preview = None;
            item.error_preview = None;
        }
        self.publish_linked_anchor(r, item).await
    }

    async fn publish_linked_anchor(&self, r: &Reference, item: TaskTurnItem) -> Result<()> {
        use pioneer_crud::CanonicalTurnEventPayload as Event;
        let existing = self.crud_store.get_turn_item(&r.turn_id, &item.id).await?;
        if matches!(&existing,Some(TurnItem::Task{item:known}) if known==&item) {
            return Ok(());
        }
        let item = TurnItem::Task { item };
        let event = if existing.is_some() {
            Event::ItemUpdated(ItemUpdatedNotification {
                workspace_id: r.workspace_id.clone(),
                thread_id: r.thread_id.clone(),
                turn_id: r.turn_id.clone(),
                item: item.clone(),
            })
        } else {
            Event::ItemCompleted(ItemCompletedNotification {
                workspace_id: r.workspace_id.clone(),
                thread_id: r.thread_id.clone(),
                turn_id: r.turn_id.clone(),
                item: item.clone(),
            })
        };
        if !self
            .persist_task_anchor_event(event, super::now_timestamp_secs())
            .await?
        {
            self.notify_semantic_timeline_item_changed(
                &r.workspace_id,
                &r.thread_id,
                &r.turn_id,
                &item,
                Some("completed"),
            )
            .await;
        }
        Ok(())
    }

    pub(crate) async fn refresh_linked_task(&self, r: &Reference) -> Result<()> {
        let reply = self.forward_linked_task(r, TaskOperation::State).await?;
        let TaskReply::State(state) = reply else {
            bail!("unexpected state")
        };
        self.record_linked_state(r, *state).await?;
        Ok(())
    }

    pub(crate) async fn resolve_linked_creation(&self, r: &Reference) -> Result<TaskTurnItem> {
        match self
            .forward_linked_task(r, TaskOperation::ResolveAttached)
            .await?
        {
            TaskReply::State(state) => self.record_linked_state(r, *state).await,
            TaskReply::AdmissionClosed => {
                self.crud_store.close_unadmitted_link(&r.id).await?;
                self.wake_linked_waits(&r.turn_id, false);
                bail!("remote task was not admitted")
            }
            _ => bail!("unexpected admission response"),
        }
    }

    pub(crate) async fn cancel_linked_children(&self, thread: &str, turn: &str) -> Result<()> {
        let mut failure = None;
        for r in self
            .crud_store
            .linked_attached_for_turn(thread, turn)
            .await?
        {
            if r.revoked
                || r.anchor
                    .as_deref()
                    .map(serde_json::from_str::<TaskTurnItem>)
                    .transpose()?
                    .is_some_and(|a| a.status.is_terminal())
            {
                continue;
            }
            if self.crud_store.linked_parent_cleanup(&r.id, true).await?
                && let Err(error) = self.finish_linked_cleanup(&r).await
            {
                failure = Some(error);
            }
        }
        // Reconnect will drain durable pending decisions even if the parent
        // has already been terminalized and its effect is no longer running.
        if failure.is_some() {
            tracing::debug!("linked parent cleanup awaiting connection");
        }
        Ok(())
    }
    async fn finish_linked_cleanup(&self, r: &Reference) -> Result<()> {
        if r.remote_task_id.is_none() {
            self.resolve_linked_creation(r).await?;
        }
        let TaskReply::State(state) = self
            .forward_linked_task(r, TaskOperation::CancelAttached)
            .await?
        else {
            bail!("missing parent cleanup receipt")
        };
        let item = self.record_linked_state(r, *state).await?;
        ensure!(
            item.attachment == TaskAttachmentMode::Detached || item.status.is_terminal(),
            "unresolved parent cleanup"
        );
        self.crud_store.linked_parent_cleanup(&r.id, false).await?;
        Ok(())
    }

    pub(super) async fn stop_linked_run(
        &self,
        o: &Origin,
        run: &str,
        thread: &str,
        turn: &str,
    ) -> Result<()> {
        let binding = self
            .crud_store
            .get_task_run_turn_by_turn(thread, turn)
            .await?
            .context("unknown turn")?;
        ensure!(
            binding.task_id == o.id
                && binding.run_id == run
                && binding.status == TaskRunTurnStatus::InProgress,
            "not an active turn for this run"
        );
        let task = self
            .crud_store
            .get_task(&o.id)
            .await?
            .context("unknown task")?;
        if Self::separate_linked_runs(&task) {
            self.task_runtime
                .background_control_service()
                .cancel_linked_occurrence(&o.id, run)
                .await
        } else {
            self.stop_linked_origin(o, false).await
        }
    }

    pub(super) async fn stop_linked_origin(&self, o: &Origin, withdraw: bool) -> Result<()> {
        let task = self
            .crud_store
            .get_task(&o.id)
            .await?
            .context("missing linked task")?;
        if !task.task.status.is_terminal() {
            self.task_runtime
                .background_control_service()
                .cancel_task(
                    Default::default(),
                    TaskCancelParams {
                        task_id: o.id.clone(),
                        reason: None,
                        scope: TaskCancelScope::FullSubtree,
                    },
                )
                .await?;
        }
        if withdraw {
            self.crud_store.revoke_linked_task_origin(&o.id).await?;
        }
        Ok(())
    }

    async fn revoke_linked_reference(&self, r: &Reference, pending: bool) -> Result<()> {
        let _guard = super::mutation_mutex(&self.linked_views.anchors, &r.id)
            .await
            .lock_owned()
            .await;
        let current = self
            .crud_store
            .linked_task_reference(&r.id)
            .await?
            .context("unknown reference")?;
        let mut item = current
            .anchor
            .as_deref()
            .map(serde_json::from_str::<TaskTurnItem>)
            .transpose()?;
        if let Some(anchor) = &mut item
            && (!anchor.status.is_terminal() || anchor.next_fire_at.is_some())
        {
            anchor.status = TaskStatus::Cancelled;
            anchor.updated_at = super::now_timestamp_secs();
            anchor.next_fire_at = None;
        }
        let anchor = item.as_ref().map(serde_json::to_string).transpose()?;
        self.crud_store
            .revoke_linked_task_reference(&r.id, pending, anchor)
            .await?;
        if r.attached {
            self.wake_linked_waits(&r.turn_id, false);
        }
        // Projected approvals may be open in the parent even when nobody
        // opened the run. Retire them through the regular thread lifecycle.
        if !current.revoked {
            let mut closed = std::collections::HashSet::new();
            if let Some(run) = item.as_ref().and_then(|i| i.run_id.as_deref()) {
                closed.insert(format!("linked/{}/{run}", r.id));
            }
            self.linked_views
                .readers
                .lock()
                .await
                .retain(|(_, thread), _| {
                    if route(thread).is_some_and(|(id, _)| id == r.id) {
                        closed.insert(thread.clone());
                        return false;
                    }
                    true
                });
            for thread_id in closed {
                self.send_execution_collaborator_notification_for_threads(
                    &[&r.root_thread_id, &r.thread_id],
                    ResourceAction::AgentExecutionObserve,
                    events::THREAD_CLOSED,
                    &ThreadClosedNotification {
                        workspace_id: r.workspace_id.clone(),
                        thread_id,
                    },
                )
                .await;
            }
        }
        if let Some(item) = item {
            let run_status = if let Some(id) = &item.run_id
                && let Some(TurnItem::Task { item: previous }) = self
                    .crud_store
                    .get_turn_item(&r.turn_id, &crate::task_tools::task_run_anchor_id(id))
                    .await?
            {
                Some(if previous.status.is_terminal() {
                    previous.status
                } else {
                    TaskStatus::Cancelled
                })
            } else {
                None
            };
            self.publish_linked_cards(r, item, run_status).await?;
        }
        Ok(())
    }

    async fn notify_withdrawal(&self, r: &Reference) -> Result<()> {
        let links = self.gateway_links.as_ref().context("no links")?;
        let Ok(TaskReply::Ack) = links
            .task(
                &r.pairing,
                TaskRequest {
                    address: r.address(),
                    operation: TaskOperation::Revoke,
                },
            )
            .await
        else {
            return Ok(());
        };
        self.crud_store
            .revoke_linked_task_reference(&r.id, false, None)
            .await
    }

    pub(super) async fn withdraw_tasks(&self, pair: &str, grant: Option<&str>) -> Result<()> {
        self.withdraw_foreground(pair, grant).await?;
        let mut after = String::new();
        loop {
            let page = self.crud_store.linked_task_origins(pair, &after).await?;
            if page.is_empty() {
                break;
            }
            for o in page {
                after = o.id.clone();
                if !o.revoked && grant.is_none_or(|id| id == o.publication) {
                    self.stop_linked_origin(&o, true).await?;
                    if let Some(links) = &self.gateway_links {
                        let _ = links
                            .task(
                                pair,
                                TaskRequest {
                                    address: o.address(),
                                    operation: TaskOperation::Revoke,
                                },
                            )
                            .await;
                    }
                }
            }
        }
        after.clear();
        loop {
            let page = self.crud_store.linked_task_references(pair, &after).await?;
            if page.is_empty() {
                break;
            }
            for r in page {
                after = r.id.clone();
                if grant.is_none_or(|id| id == r.grant_id) {
                    self.revoke_linked_reference(&r, grant.is_some()).await?;
                    if grant.is_some() {
                        self.notify_withdrawal(&r).await?;
                    }
                }
            }
        }
        Ok(())
    }

    async fn resume_linked_tasks(&self, pair: &str) -> Result<()> {
        self.resume_foreground(pair).await?;
        let mut after = String::new();
        loop {
            let page = self.crud_store.linked_task_references(pair, &after).await?;
            if page.is_empty() {
                break;
            }
            for r in page {
                after = r.id.clone();
                if r.revoke_pending || self.check_reference(&r).await.is_err() {
                    if !r.revoked {
                        self.revoke_linked_reference(&r, true).await?;
                    }
                    self.notify_withdrawal(&r).await?;
                } else {
                    if r.parent_cancel_pending {
                        let _ = self.finish_linked_cleanup(&r).await;
                    } else if (r.attached || r.request_id.starts_with("composer-"))
                        && r.remote_task_id.is_none()
                    {
                        if let Ok(_guard) = self.linked_dispatch_lock(&r.id).await.try_lock_owned()
                        {
                            let _ = self.resolve_linked_creation(&r).await;
                        }
                    } else {
                        let _ = self.refresh_linked_task(&r).await;
                    }
                    let readers = self
                        .linked_views
                        .readers
                        .lock()
                        .await
                        .iter()
                        .filter_map(|((_, thread), c)| {
                            let (id, run) = route(thread)?;
                            (id == r.id).then(|| (c.context.clone(), run.to_owned()))
                        })
                        .collect::<Vec<_>>();
                    for (c, run_id) in readers {
                        if self
                            .authorize_linked_view(&c, &r, ResourceAction::AgentExecutionObserve)
                            .await
                            .is_ok()
                        {
                            let Ok(TaskReply::Open(data)) = self
                                .forward_linked_task(
                                    &r,
                                    TaskOperation::Observe {
                                        run_id: run_id.clone(),
                                        subscribe: true,
                                    },
                                )
                                .await
                            else {
                                continue;
                            };
                            // A Turn can finish while the source has no route. Reconcile
                            // only this viewer and reload the page through the usual cursor.
                            if let Some(turn) = data.turns.into_iter().last() {
                                self.consume_linked_update(
                                    &r,
                                    &run_id,
                                    TaskUpdate::Turn(Box::new(turn)),
                                )
                                .await?;
                            }
                            self.send_notification_to_connections(
                                events::THREAD_TIMELINE_BLOCKS_CHANGED,
                                &ThreadTimelineBlocksChangedNotification {
                                    workspace_id: r.workspace_id.clone(),
                                    thread_id: format!("linked/{}/{run_id}", r.id),
                                    changed_block_ids: vec![],
                                    removed_block_ids: vec![],
                                    turn_work_tombstones: vec![],
                                    before_cursor: None,
                                    after_cursor: None,
                                    reason: TimelineChangeReason::PageInvalidated,
                                },
                                vec![c.connection_id()],
                            )
                            .await;
                        }
                    }
                    if let Some(current) = self.crud_store.linked_task_reference(&r.id).await?
                        && let Some(anchor) = current.anchor.as_deref()
                    {
                        let item: TaskTurnItem = serde_json::from_str(anchor)?;
                        if !item.status.is_terminal()
                            && let Some(run_id) = item.run_id
                            && let Ok(TaskReply::Pending { native, cli }) = self
                                .forward_linked_task(
                                    &current,
                                    TaskOperation::Pending {
                                        run_id: run_id.clone(),
                                    },
                                )
                                .await
                        {
                            for n in native {
                                self.consume_linked_update(
                                    &current,
                                    &run_id,
                                    TaskUpdate::NativeOpened(n),
                                )
                                .await?;
                            }
                            for n in cli {
                                self.consume_linked_update(
                                    &current,
                                    &run_id,
                                    TaskUpdate::CliOpened(n),
                                )
                                .await?;
                            }
                        }
                    }
                }
            }
        }
        after.clear();
        loop {
            let page = self.crud_store.linked_task_origins(pair, &after).await?;
            if page.is_empty() {
                break;
            }
            for o in page {
                after = o.id.clone();
                if o.revoked {
                    if let Some(links) = &self.gateway_links {
                        let _ = links
                            .task(
                                pair,
                                TaskRequest {
                                    address: o.address(),
                                    operation: TaskOperation::Revoke,
                                },
                            )
                            .await;
                    }
                } else {
                    let _ = self.flush_linked_results(&o).await;
                }
            }
        }
        Ok(())
    }

    pub(super) async fn linked_event(
        &self,
        event: &pioneer_crud::AppendedTaskEvent,
    ) -> Result<bool> {
        let Some(origin) = self.crud_store.linked_task_origin(&event.task_id).await? else {
            return Ok(false);
        };
        if matches!(
            event.payload,
            TaskEventPayload::TaskResultCandidateAccepted { .. }
                | TaskEventPayload::TaskResultCandidateRejected { .. }
                | TaskEventPayload::TaskResultCandidateCancelled { .. }
        ) {
            self.kick_native_terminal_effects();
        }
        if !origin.revoked
            && let Some(links) = self.gateway_links.clone()
        {
            let mut delivery = matches!(event.payload, TaskEventPayload::DeliveryQueued { .. });
            {
                let mut sending = self.linked_views.sending.lock().await;
                if let Some(pending) = sending.get_mut(&origin.id) {
                    *pending = Some(pending.unwrap_or(false) || delivery);
                    return Ok(true);
                }
                sending.insert(origin.id.clone(), None);
            }
            let p = self.clone();
            tokio::spawn(async move {
                loop {
                    let request = TaskRequest {
                        address: origin.address(),
                        operation: TaskOperation::Changed { run_id: None },
                    };
                    let _ = links.task(&origin.pairing, request).await;
                    if delivery {
                        let _ = p.flush_linked_results(&origin).await;
                    }
                    let mut sending = p.linked_views.sending.lock().await;
                    match sending.get_mut(&origin.id).and_then(Option::take) {
                        Some(next) => delivery = next,
                        None => {
                            sending.remove(&origin.id);
                            break;
                        }
                    }
                }
            });
        }
        Ok(true)
    }

    async fn flush_linked_results(&self, origin: &Origin) -> Result<()> {
        loop {
            let page = self
                .crud_store
                .list_task_deliveries(TaskDeliveriesParams {
                    workspace_id: origin.workspace_id.clone(),
                    task_id: Some(origin.id.clone()),
                    run_id: None,
                    statuses: vec![TaskDeliveryStatus::Pending],
                    limit: Some(16),
                })
                .await?;
            if page.deliveries.is_empty() {
                break;
            }
            for d in page.deliveries {
                ensure!(
                    d.mode == TaskDeliveryMode::LinkedGateway,
                    "invalid linked delivery"
                );
                // Only an acknowledged publication consumes a delivery attempt.
                self.send_linked_task_result(&d).await?;
                if let pioneer_crud::TaskDeliveryTransitionOutcome::Applied((delivery, attempt)) =
                    self.task_runtime
                        .background_control_service()
                        .start_delivery(&d.id, super::now_timestamp_secs())
                        .await?
                {
                    self.complete_delivery(delivery, attempt, None, None, None, None)
                        .await?;
                } else {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    pub(super) async fn send_linked_task_result(&self, d: &TaskDelivery) -> Result<()> {
        let o = self.active_linked_origin(&d.task_id).await?;
        let mut result = d.result_snapshot.clone();
        if let Some(r) = &mut result {
            r.artifacts.clear();
        }
        // Several occurrences may have finished while the source was offline.
        let task = self
            .crud_store
            .get_task(&o.id)
            .await?
            .context("missing delivery Task")?;
        // Composer runs have their own executor, but no parent agent. Deliver
        // their presentation with the result even if the state update is late.
        let run_anchor = if Self::separate_linked_runs(&task)
            || task.agent_specs.iter().any(|spec| spec.depth == 0)
        {
            let mut item = crate::task_tools::task_turn_item_from_response_for_run(
                self,
                &task,
                &d.run_id,
                crate::task_tools::task_run_anchor_id(&d.run_id),
            )
            .await?;
            item.execution_author = self.linked_card_author(&item).await?;
            Some(item)
        } else {
            None
        };
        let result = LinkedTaskResult {
            run_anchor,
            delivery_id: d.id.clone(),
            run_id: d.run_id.clone(),
            result,
            error: d.error_snapshot.clone(),
        };
        // The occurrence freezes the return address, not the attachment.
        // A terminal Task can no longer be detached. Never publish a raw
        // child answer into the collaboration when the parent owns it.
        let operation = if task
            .task
            .lifecycle_policy
            .as_ref()
            .is_some_and(|l| l.attachment == TaskAttachmentMode::Attached)
        {
            let state = self.linked_state(&o).await?;
            ensure!(
                state.anchor.status.is_terminal()
                    && state.anchor.run_id.as_ref() == Some(&d.run_id),
                "attached delivery does not match a terminal run"
            );
            TaskOperation::Terminal {
                delivery_id: d.id.clone(),
                state: Box::new(state),
            }
        } else {
            TaskOperation::Deliver(Box::new(result))
        };
        let reply = self
            .gateway_links
            .as_ref()
            .context("link unavailable")?
            .task(
                &o.pairing,
                TaskRequest {
                    address: o.address(),
                    operation,
                },
            )
            .await;
        ensure!(
            matches!(reply,Ok(TaskReply::Delivered(ref receipt)) if receipt==&d.id),
            "publication not acknowledged"
        );
        Ok(())
    }

    async fn publish_linked_result(
        &self,
        r: &Reference,
        mut result: LinkedTaskResult,
    ) -> Result<String> {
        if r.remote_task_id.is_none() || r.attached {
            self.refresh_linked_task(r).await?;
            let confirmed = self
                .crud_store
                .linked_task_reference(&r.id)
                .await?
                .context("missing dispatch")?;
            ensure!(
                !confirmed.revoked
                    && !confirmed.attached
                    && (!r.attached || confirmed.run_id.as_ref() == Some(&result.run_id)),
                "not a background delivery"
            );
        }
        ensure!(
            !result.delivery_id.is_empty()
                && !result.run_id.is_empty()
                && result.delivery_id.len() <= 128
                && result.run_id.len() <= 128,
            "invalid linked delivery"
        );
        let mut execution_author = None;
        if let Some(mut item) = result.run_anchor.take() {
            let _guard = super::mutation_mutex(&self.linked_views.anchors, &r.id)
                .await
                .lock_owned()
                .await;
            self.check_reference(r).await?;
            let current = self
                .crud_store
                .linked_task_reference(&r.id)
                .await?
                .context("missing reference")?;
            ensure!(
                !current.revoked
                    && current.remote_task_id.as_ref() == Some(&item.task_id)
                    && item.run_id.as_ref() == Some(&result.run_id)
                    && item.attachment == TaskAttachmentMode::Detached
                    && item.executor_kind == TaskExecutorKind::Agent,
                "invalid delivery card"
            );
            Self::scope_linked_card(r, &mut item)?;
            execution_author = item.execution_author.clone();
            if !item.is_linked_composer_task() {
                item.id = crate::task_tools::task_run_anchor_id(&result.run_id);
                self.publish_linked_anchor(r, item).await?;
            }
        }
        // Cancellation is displayed on the existing card. Acknowledge it
        // after refreshing the card so a retry cannot publish a failure message.
        if result
            .error
            .as_ref()
            .is_some_and(|e| e.class == TaskErrorClass::Cancelled)
        {
            self.refresh_linked_task(r).await?;
            return Ok(result.delivery_id);
        }
        // Earlier peers and single delegated runs may only have a stored card.
        if result.error.is_none() && execution_author.is_none() {
            execution_author = r
                .anchor
                .as_deref()
                .map(serde_json::from_str::<TaskTurnItem>)
                .transpose()?
                .filter(|item| item.run_id.as_ref() == Some(&result.run_id))
                .and_then(|item| item.execution_author);
        }
        if let Some(data) = &mut result.result {
            data.artifacts.clear();
        }
        let id = pioneer_crud::canonical_agent_id(
            'D',
            &format!("linked-delivery\0{}\0{}", r.id, result.delivery_id),
        );
        let now = super::now_timestamp_secs();
        let task_delivery = TaskDelivery {
            id: id.clone(),
            workspace_id: r.workspace_id.clone(),
            task_id: r.id.clone(),
            run_id: result.run_id,
            delivery_key: id,
            mode: TaskDeliveryMode::LinkedGateway,
            thread_target: Some(TaskDeliveryThreadTarget::CollaborationRoot),
            target_thread_id: Some(r.root_thread_id.clone()),
            target_user_id: None,
            webhook_url: None,
            webhook_url_fingerprint: None,
            status: TaskDeliveryStatus::Delivering,
            next_attempt_at: None,
            attempt_count: 1,
            max_attempts: 1,
            result_snapshot: result.result,
            error_snapshot: result.error,
            delivered_turn_id: None,
            delivered_notification_id: None,
            delivered_at: None,
            last_error: None,
            created_at: now,
            updated_at: now,
        };
        self.deliver_to_thread(&task_delivery, execution_author, None)
            .await?;
        Ok(result.delivery_id)
    }
}

#[derive(Clone)]
struct LinkedReader {
    context: RequestContext,
    workspace: String,
    root: String,
}

#[derive(Default)]
pub(super) struct Views {
    reconnected: tokio::sync::Notify,
    changes: std::sync::OnceLock<tokio::sync::broadcast::Sender<(String, bool)>>,
    dispatches: super::MutationLocks,
    controls: super::MutationLocks,
    anchors: super::MutationLocks,
    // One active send per task, retaining only whether another snapshot or result is due.
    sending: tokio::sync::Mutex<std::collections::HashMap<String, Option<bool>>>,
    // These are subscriptions only. Neither side caches timeline rows.
    readers: tokio::sync::Mutex<std::collections::HashMap<(ConnectionId, String), LinkedReader>>,
    runs: tokio::sync::Mutex<std::collections::HashMap<String, (String, TaskAddress, String)>>,
}

pub(super) fn route(s: &str) -> Option<(&str, &str)> {
    let (id, run) = s.strip_prefix("linked/")?.split_once('/')?;
    (!id.is_empty() && !run.is_empty() && run.len() <= 128 && id.len() <= 128 && !run.contains('/'))
        .then_some((id, run))
}

impl MessageProcessor {
    pub(super) async fn watch_linked_run(
        &self,
        o: &Origin,
        run: String,
        thread: String,
        subscribe: bool,
    ) {
        let mut runs = self.linked_views.runs.lock().await;
        if subscribe {
            runs.insert(thread, (o.pairing.clone(), o.address(), run));
        } else {
            runs.remove(&thread);
        }
    }

    pub(super) async fn forward_linked_turn(&self, thread: &str, id: &str) {
        self.publish_foreground_update(thread, id).await;
        if self.linked_views.runs.lock().await.contains_key(thread)
            && let Ok(Some((_, mut turn))) = self.crud_store.get_turn(thread, id).await
        {
            turn.prompt_manifest = None;
            self.forward_linked_update(thread, || TaskUpdate::Turn(Box::new(turn)))
                .await;
        }
    }

    pub(super) async fn forward_linked_update(
        &self,
        thread_id: &str,
        update: impl FnOnce() -> TaskUpdate,
    ) {
        let Some(links) = self.gateway_links.clone() else {
            return;
        };
        let Some((pair, address, run_id)) =
            self.linked_views.runs.lock().await.get(thread_id).cloned()
        else {
            return;
        };
        let operation = TaskOperation::Update {
            run_id,
            update: Box::new(update()),
        };
        tokio::spawn(async move {
            let _ = links.task(&pair, TaskRequest { address, operation }).await;
        });
    }

    pub(super) async fn refresh_linked_capabilities(&self, pair: &str) {
        let Some(generation) = self
            .current_authorization_revision()
            .await
            .ok()
            .and_then(PolicyGeneration::new)
        else {
            return;
        };
        // The local parent also owns a target picker. Invalidate its catalogue
        // without disclosing the peer or any of its workspaces. The new query
        // checks publication and caller permissions before returning choices.
        for (workspace_id, thread_id, subscribers) in
            self.thread_manager.composer_subscriptions().await
        {
            let changed = AuthorizationProjectionChangedNotification {
                policy_generation: generation,
                change: AuthorizationChangeKind::ResourceSelector,
                affected: AuthorizationChangeScope::Thread {
                    thread_id,
                    workspace_id,
                },
            };
            self.send_notification_to_connections(
                events::AUTHORIZATION_PROJECTION_CHANGED,
                &changed,
                subscribers,
            )
            .await;
        }
        let readers = self.linked_views.readers.lock().await.clone();
        for ((conn, thread), LinkedReader { context: c, .. }) in readers {
            let Some((id, _)) = route(&thread) else {
                continue;
            };
            let Ok(Some(r)) = self.crud_store.linked_task_reference(id).await else {
                continue;
            };
            if r.pairing != pair
                || self
                    .authorize_linked_view(&c, &r, ResourceAction::AgentExecutionObserve)
                    .await
                    .is_err()
            {
                continue;
            }
            let changed = AuthorizationProjectionChangedNotification {
                policy_generation: generation,
                change: AuthorizationChangeKind::ResourceSelector,
                affected: AuthorizationChangeScope::Thread {
                    thread_id: thread,
                    workspace_id: r.workspace_id,
                },
            };
            self.send_notification_to_connections(
                events::AUTHORIZATION_PROJECTION_CHANGED,
                &changed,
                vec![conn],
            )
            .await;
        }
    }

    pub(super) async fn linked_capability_scope(
        &self,
        c: &RequestContext,
        id: &str,
        workspace: Option<&str>,
    ) -> Result<(String, bool, bool)> {
        let r = self
            .crud_store
            .linked_task_reference(id)
            .await?
            .context("missing task reference")?;
        ensure!(workspace == Some(&r.workspace_id), "different workspace");
        self.authorize_linked_view(c, &r, ResourceAction::AgentExecutionObserve)
            .await?;
        let links = self.gateway_links.as_ref().context("no linked gateway")?;
        let peers = links.peers().await;
        let peer = peers
            .iter()
            .find(|p| p.pairing == r.pairing && p.tasks && p.compatible);
        Ok((
            r.root_thread_id,
            peer.is_some(),
            peer.is_some_and(|p| p.composer),
        ))
    }

    pub(super) async fn authorize_linked_view(
        &self,
        c: &RequestContext,
        r: &Reference,
        action: ResourceAction,
    ) -> Result<()> {
        self.check_reference(r).await?;
        let principal = c.principal();
        let gate = AuthorizationService::new().authorize_action(
            principal.kind,
            principal.role_key.as_ref(),
            action,
        );
        let proof = AuthorizationResolver::new(self.crud_store.as_ref().clone())
            .authorize_thread(
                principal,
                &gate,
                action,
                &r.root_thread_id,
                Some(&r.workspace_id),
            )
            .await?;
        ensure!(
            matches!(proof, ProofResolution::Authorized(_)),
            "task not accessible"
        );
        Ok(())
    }

    async fn consume_linked_update(
        &self,
        r: &Reference,
        run: &str,
        update: TaskUpdate,
    ) -> Result<()> {
        let thread = format!("linked/{}/{}", r.id, run);
        let readers = self
            .linked_views
            .readers
            .lock()
            .await
            .iter()
            .filter(|((_, t), _)| t == &thread)
            .map(|(_, c)| c.context.clone())
            .collect::<Vec<_>>();
        let mut ids = Vec::new();
        for c in readers {
            if self
                .authorize_linked_view(&c, r, ResourceAction::AgentExecutionObserve)
                .await
                .is_ok()
            {
                ids.push(c.connection_id());
            }
        }
        let visible = vec![r.thread_id.clone(), r.root_thread_id.clone()];
        macro_rules! send {
            ($payload:ident,$event:expr) => {{
                $payload.workspace_id = r.workspace_id.clone();
                $payload.thread_id = thread;
                self.send_notification_to_connections($event, &$payload, ids)
                    .await;
            }};
        }
        match update {
            TaskUpdate::NativeOpened(mut n) => {
                n.request.workspace_id = r.workspace_id.clone();
                n.request.thread_id = thread.clone();
                n.request.visible_thread_ids = visible;
                n.request.request_id = format!("{thread}/{}", n.request.request_id);
                self.relay_approval(r, events::TURN_PERMISSION_REQUEST_OPENED, &n)
                    .await
            }
            TaskUpdate::NativeClosed(mut n) => {
                n.workspace_id = r.workspace_id.clone();
                n.thread_id = thread.clone();
                n.request_id = format!("{thread}/{}", n.request_id);
                self.relay_approval(r, events::TURN_PERMISSION_REQUEST_RESOLVED, &n)
                    .await
            }
            TaskUpdate::CliOpened(mut n) => {
                n.workspace_id = r.workspace_id.clone();
                n.thread_id = Some(thread.clone());
                n.visible_thread_ids = visible;
                n.request_id = format!("{thread}/{}", n.request_id);
                self.relay_approval(r, events::CLI_RUNTIME_REQUEST_OPENED, &n)
                    .await
            }
            TaskUpdate::CliClosed(mut n) => {
                n.workspace_id = r.workspace_id.clone();
                n.thread_id = Some(thread.clone());
                n.visible_thread_ids = visible;
                n.request_id = format!("{thread}/{}", n.request_id);
                self.relay_approval(r, events::CLI_RUNTIME_REQUEST_RESOLVED, &n)
                    .await
            }
            TaskUpdate::Turn(turn) => {
                let workspace_id = r.workspace_id.clone();
                let thread_id = thread;
                let turn = *turn;
                match turn.status {
                    TurnStatus::InProgress => {
                        self.send_notification_to_connections(
                            events::TURN_STARTED,
                            &TurnStartedNotification {
                                workspace_id,
                                thread_id,
                                turn,
                            },
                            ids,
                        )
                        .await
                    }
                    TurnStatus::Completed => {
                        self.send_notification_to_connections(
                            events::TURN_COMPLETED,
                            &TurnCompletedNotification {
                                workspace_id,
                                thread_id,
                                turn,
                            },
                            ids,
                        )
                        .await
                    }
                    TurnStatus::Interrupted | TurnStatus::Failed => {
                        self.send_notification_to_connections(
                            events::TURN_FAILED,
                            &TurnFailedNotification {
                                workspace_id,
                                thread_id,
                                turn,
                            },
                            ids,
                        )
                        .await
                    }
                    TurnStatus::Blocked => {
                        self.send_notification_to_connections(
                            events::TURN_BLOCKED,
                            &TurnBlockedNotification {
                                workspace_id,
                                thread_id,
                                turn,
                                resume: None,
                            },
                            ids,
                        )
                        .await
                    }
                }
            }
            TaskUpdate::Blocks(mut data) => send!(data, events::THREAD_TIMELINE_BLOCKS_CHANGED),
            TaskUpdate::Items(mut data) => send!(data, events::TURN_WORK_ITEMS_CHANGED),
            TaskUpdate::Work(mut data) => send!(data, events::TURN_WORK_STATE_CHANGED),
        }
        Ok(())
    }

    // Virtual run threads are not owned by ThreadManager. Their access follows
    // the same root used by authorize_linked_view, including nested tasks.
    pub(super) async fn evict_linked_views(
        &self,
        id: ConnectionId,
        workspace: &str,
        root: Option<&str>,
    ) {
        let removed = {
            let mut readers = self.linked_views.readers.lock().await;
            let mut removed = Vec::new();
            readers.retain(|(connection, thread), reader| {
                if *connection == id
                    && reader.workspace == workspace
                    && root.is_none_or(|root| root == reader.root)
                {
                    removed.push(thread.clone());
                    return false;
                }
                true
            });
            removed
        };
        for thread_id in &removed {
            self.send_notification_to_connections(
                events::THREAD_CLOSED,
                &ThreadClosedNotification {
                    workspace_id: workspace.to_owned(),
                    thread_id: thread_id.clone(),
                },
                vec![id],
            )
            .await;
        }
        for thread in removed {
            self.release_linked_observation(&thread).await;
        }
    }

    pub(super) async fn close_linked_views(&self, id: ConnectionId) {
        let keys = self
            .linked_views
            .readers
            .lock()
            .await
            .keys()
            .filter(|(c, _)| *c == id)
            .cloned()
            .collect::<Vec<_>>();
        for key in keys {
            self.unsubscribe_linked_view(key).await;
        }
    }

    async fn unsubscribe_linked_view(&self, key: (ConnectionId, String)) {
        if self
            .linked_views
            .readers
            .lock()
            .await
            .remove(&key)
            .is_some()
        {
            self.release_linked_observation(&key.1).await;
        }
    }

    async fn release_linked_observation(&self, thread: &str) {
        if self
            .linked_views
            .readers
            .lock()
            .await
            .keys()
            .any(|(_, t)| t == thread)
        {
            return;
        }
        let Some((id, run)) = route(thread) else {
            return;
        };
        if let Ok(Some(r)) = self.crud_store.linked_task_reference(id).await {
            let _ = self
                .forward_linked_task(
                    &r,
                    TaskOperation::Observe {
                        run_id: run.into(),
                        subscribe: false,
                    },
                )
                .await;
        }
    }

    pub(super) async fn dispatch_linked_view(
        &self,
        c: &RequestContext,
        request: &JsonRpcRequest,
    ) -> bool {
        if request.method == methods::AUTHORIZATION_CAPABILITIES {
            return false;
        }
        let Some(p) = request.params.as_ref() else {
            return false;
        };
        if matches!(
            request.method.as_str(),
            methods::TURN_PERMISSION_REQUEST_RESPOND | methods::CLI_RUNTIME_REQUEST_RESPOND
        ) && let Some(key) = p
            .get("request_id")
            .and_then(|v| v.as_str())
            .filter(|s| s.starts_with("linked/") || s.starts_with("linked-turn/"))
        {
            match self.answer_linked_interaction(c, request, key).await {
                Ok(reply) => {
                    let _ = self.send_json(c.connection_id(), &reply).await;
                }
                Err(_) => {
                    self.send_error(
                        c.connection_id(),
                        AuthorizationExternalError::NotFound.response(request.id.clone()),
                    )
                    .await
                }
            }
            return true;
        }
        let Some(thread) = p
            .get("threadId")
            .or_else(|| p.get("thread_id"))
            .and_then(|v| v.as_str())
        else {
            return false;
        };
        let Some((id, run)) = route(thread) else {
            return false;
        };
        let response = self.linked_view_response(c, request, thread, id, run).await;
        if let Err(error) = &response
            && matches!(
                request.method.as_str(),
                methods::TURN_START | methods::TURN_START_LINKED
            )
        {
            tracing::warn!(
                reason = error
                    .downcast_ref::<&'static str>()
                    .copied()
                    .unwrap_or("unclassified"),
                "linked continuation rejected"
            );
        }
        match response {
            Ok(data) => {
                let _ = self.send_json(c.connection_id(), &data).await;
            }
            Err(_) => {
                self.send_error(
                    c.connection_id(),
                    AuthorizationExternalError::NotFound.response(request.id.clone()),
                )
                .await
            }
        }
        true
    }

    async fn linked_view_response(
        &self,
        c: &RequestContext,
        request: &JsonRpcRequest,
        thread: &str,
        id: &str,
        run: &str,
    ) -> Result<JsonRpcResponse> {
        use TaskOperation as Op;
        let p = request.params.clone().context("missing parameters")?;
        let key = (c.connection_id(), thread.to_owned());
        let rid = request.id.clone();
        if request.method == methods::THREAD_UNSUBSCRIBE {
            self.unsubscribe_linked_view(key).await;
            return Ok(JsonRpcResponse::from_result(
                rid,
                &ThreadUnsubscribeResponse {
                    status: ThreadUnsubscribeStatus::Unsubscribed,
                },
            )?);
        }
        let r = self
            .crud_store
            .linked_task_reference(id)
            .await?
            .context("missing reference")?;
        if matches!(
            request.method.as_str(),
            methods::TURN_START | methods::TURN_START_LINKED
        ) {
            let response = self
                .continue_linked_view(c, &r, thread, run, request.method.as_str(), p)
                .await?;
            return Ok(JsonRpcResponse::from_result(rid, &response)?);
        }
        if matches!(
            request.method.as_str(),
            methods::COMPOSER_TARGETS | methods::TARGET_CAPABILITIES
        ) {
            self.authorize_linked_view(c, &r, ResourceAction::AgentTurnStart)
                .await?;
            let data = self
                .composer_targets(c, &r.workspace_id, serde_json::from_value(p)?)
                .await
                .map_err(|_| anyhow::anyhow!("unavailable composer targets"))?;
            return Ok(JsonRpcResponse::from_result(rid, &data)?);
        }
        let action = if request.method == methods::TURN_CANCEL {
            ResourceAction::AgentExecutionCancel
        } else {
            ResourceAction::AgentExecutionObserve
        };
        self.authorize_linked_view(c, &r, action).await?;
        let run_id = run.to_owned();
        let op = match request.method.as_str() {
            methods::THREAD_START => {
                let input: ThreadStartParams = serde_json::from_value(p)?;
                ensure!(
                    input.thread_id == thread
                        && input.workspace_id == r.workspace_id
                        && input.visibility.is_none(),
                    "wrong workspace"
                );
                Op::Observe {
                    run_id,
                    subscribe: true,
                }
            }
            methods::THREAD_OPEN | methods::THREAD_GET => {
                let input: ThreadGetParams = serde_json::from_value(p)?;
                ensure!(input.thread_id == thread, "wrong task view");
                Op::Observe {
                    run_id,
                    subscribe: true,
                }
            }
            methods::TURN_GET => Op::ReadTurn {
                run_id,
                turn_id: serde_json::from_value::<TurnGetParams>(p)?.turn_id,
            },
            methods::THREAD_TIMELINE_PAGE => Op::Timeline {
                run_id,
                page: serde_json::from_value(p)?,
            },
            methods::TURN_WORK_PAGE => Op::Work {
                run_id,
                page: serde_json::from_value(p)?,
            },
            methods::TURN_WORK_ITEMS_GET => Op::Items {
                run_id,
                page: serde_json::from_value(p)?,
            },
            methods::TURN_CANCEL => Op::StopTurn {
                run_id,
                turn_id: serde_json::from_value::<TurnCancelParams>(p)?.turn_id,
            },
            _ => bail!("not a linked task view operation"),
        };
        let opening = matches!(op, Op::Observe { .. });
        if opening {
            self.linked_views.readers.lock().await.insert(
                key.clone(),
                LinkedReader {
                    context: c.clone(),
                    workspace: r.workspace_id.clone(),
                    root: r.root_thread_id.clone(),
                },
            );
        }
        let reply = match self.forward_linked_task(&r, op).await {
            Ok(reply) => reply,
            Err(e) => {
                if opening {
                    self.linked_views.readers.lock().await.remove(&key);
                }
                return Err(e);
            }
        };
        // Access can change between admission and the peer's open response.
        if let Err(error) = self.authorize_linked_view(c, &r, action).await {
            if opening {
                self.unsubscribe_linked_view(key).await;
            }
            return Err(error);
        }
        let workspace_id = r.workspace_id.clone();
        let thread_id = thread.to_owned();
        match reply {
            TaskReply::Open(mut data) => {
                let name = data
                    .name
                    .as_deref()
                    .filter(|name| !name.trim().is_empty())
                    .map(str::to_owned)
                    .or_else(|| {
                        serde_json::from_str::<TaskTurnItem>(r.anchor.as_deref()?)
                            .ok()
                            .map(|item| item.title)
                    });
                data.name = Some(
                    name.map(|title| format!("{title} · {}", r.gateway_name))
                        .unwrap_or_else(|| r.gateway_name.clone()),
                );
                data.id = thread_id;
                data.workspace_id = workspace_id.clone();
                if request.method == methods::THREAD_GET {
                    return Ok(JsonRpcResponse::from_result(
                        rid,
                        &ThreadGetResponse {
                            thread: *data,
                            unread_count: 0,
                        },
                    )?);
                }
                self.session_manager
                    .set_connection_workspace(c.connection_id(), Some(workspace_id))
                    .await;
                let _ = self.replay_linked_requests(c, &r, run).await;
                Ok(JsonRpcResponse::from_result(
                    rid,
                    &ThreadStartResponse {
                        thread: *data,
                        root_thread_id: Some(r.root_thread_id),
                        sandbox: SandboxPolicy::from_mode(SandboxMode::FullAccess),
                    },
                )?)
            }
            TaskReply::Timeline(mut data) => {
                let approvals = self
                    .authorize_linked_view(c, &r, ResourceAction::AgentRequestObserve)
                    .await
                    .is_ok();
                data.blocks.retain_mut(|b| {
                    b.thread_id = thread_id.clone();
                    b.workspace_id = workspace_id.clone();
                    if let TimelineBlockKind::PendingRequest { request_id, .. } = &mut b.kind {
                        if !approvals {
                            return false;
                        }
                        *request_id = format!("{thread}/{request_id}");
                    }
                    true
                });
                data.thread_id = thread_id;
                data.workspace_id = workspace_id;
                Ok(JsonRpcResponse::from_result(rid, &data)?)
            }
            TaskReply::Work(mut data) => {
                data.thread_id = thread_id;
                data.workspace_id = workspace_id;
                Ok(JsonRpcResponse::from_result(rid, &data)?)
            }
            TaskReply::Items(mut data) => {
                data.thread_id = thread_id;
                data.workspace_id = workspace_id;
                Ok(JsonRpcResponse::from_result(rid, &data)?)
            }
            TaskReply::Turn(turn) if request.method == methods::TURN_GET => {
                Ok(JsonRpcResponse::from_result(
                    rid,
                    &TurnGetResponse {
                        workspace_id,
                        thread_id,
                        turn: *turn,
                    },
                )?)
            }
            TaskReply::Turn(turn) => Ok(JsonRpcResponse::from_result(
                rid,
                &TurnCancelResponse {
                    workspace_id,
                    thread_id,
                    turn: *turn,
                },
            )?),
            _ => bail!("unexpected task view reply"),
        }
    }
}

pub(super) struct ReplyScope<'a> {
    pub(super) connection_id: Option<ConnectionId>,
    pub(super) workspace_id: &'a str,
    pub(super) thread_id: &'a str,
    pub(super) turn_id: &'a str,
    pub(super) principal_id: &'a PrincipalId,
    pub(super) session_id: &'a AuthSessionId,
    pub(super) kind: PrincipalKind,
    pub(super) role_key: Option<RoleKey>,
}
impl<'a> ReplyScope<'a> {
    pub(super) fn local(
        c: &'a RequestContext,
        a: &'a crate::authorization::AuthorizedTurn,
    ) -> Self {
        let p = c.principal();
        Self {
            connection_id: Some(c.connection_id()),
            workspace_id: a.workspace_id(),
            thread_id: a.thread_id(),
            turn_id: a.turn_id(),
            principal_id: &p.principal_id,
            session_id: &p.session_id,
            kind: p.kind,
            role_key: p.role_key.clone(),
        }
    }
}

impl MessageProcessor {
    async fn owns_linked_interaction(
        &self,
        o: &Origin,
        thread: &str,
        turn: &str,
        run: &str,
    ) -> Result<bool> {
        if let Some(t) = self
            .crud_store
            .get_task_run_turn_by_turn(thread, turn)
            .await?
        {
            return Ok(t.task_id == o.id
                && t.run_id == run
                && t.status == TaskRunTurnStatus::InProgress);
        }
        Ok(self
            .crud_store
            .linked_turn_binding(turn)
            .await?
            .is_some_and(|b| {
                b.history_owner
                    && b.executor
                    && !b.revoked
                    && !b.settled
                    && b.thread_id == thread
                    && b.run_id.as_deref() == Some(run)
                    && b.pairing == o.pairing
                    && b.address() == o.address()
            }))
    }
    pub(super) async fn linked_pending(
        &self,
        workspace: &str,
        thread: &str,
        source: InteractionSource<'_>,
    ) -> Result<TaskReply> {
        let mut native = vec![];
        let mut cli = vec![];
        let mut after = None;
        loop {
            let rows = self
                .crud_store
                .list_cli_runtime_pending_requests(
                    pioneer_crud::CliRuntimePendingRequestListFilter {
                        workspace_id: Some(workspace.to_owned()),
                        thread_id: Some(thread.to_owned()),
                        open_only: true,
                        after,
                        limit: Some(pioneer_crud::CLI_RUNTIME_PENDING_REQUEST_PAGE_MAX),
                        ..Default::default()
                    },
                )
                .await?;
            if rows.is_empty() {
                break;
            }
            after = rows
                .last()
                .map(|row| (row.created_at, row.request_id.clone()));
            for row in rows {
                let Some(turn) = row.turn_id.as_deref() else {
                    continue;
                };
                let allowed = match &source {
                    InteractionSource::Run(origin, run) => {
                        self.owns_linked_interaction(origin, thread, turn, run)
                            .await?
                    }
                    InteractionSource::Turn(exact_turn) => turn == *exact_turn,
                };
                if !allowed {
                    continue;
                }
                if let Some(request) =
                    super::permission_handlers::durable_native_permission_request(&row)
                {
                    // The delivery queue also contains accepted responses.
                    // Only an unanswered request belongs in the UI.
                    if row.status == pioneer_crud::CliRuntimePendingRequestStatus::Pending {
                        native.push(TurnPermissionRequestOpenedNotification { request });
                    }
                } else if row.authorization_binding.is_some()
                    && row.runtime_id != constants::runtime_ids::WORKFLOW
                {
                    let request = super::cli_runtime::cli_runtime_pending_request_from_record(&row);
                    cli.push(CLIRuntimeRequestOpenedNotification {
                        request,
                        workspace_id: row.workspace_id,
                        runtime_id: row.runtime_id,
                        request_id: row.request_id,
                        thread_id: Some(thread.into()),
                        turn_id: row.turn_id,
                        item_id: row.native_item_id,
                        visible_thread_ids: vec![],
                    });
                }
            }
        }
        Ok(TaskReply::Pending { native, cli })
    }
    pub(super) async fn linked_interaction(
        &self,
        o: &Origin,
        thread: &str,
        op: TaskOperation,
    ) -> Result<TaskReply> {
        use TaskOperation as Op;
        let (run, actor, id) = match &op {
            Op::Pending { run_id } => {
                return self
                    .linked_pending(&o.workspace_id, thread, InteractionSource::Run(o, run_id))
                    .await;
            }
            Op::Permission {
                run_id,
                actor,
                response,
            } => (run_id, actor, &response.request_id),
            Op::CliPermission {
                run_id,
                actor,
                response,
            } => (run_id, actor, &response.request_id),
            _ => bail!("invalid pending request"),
        };
        let row = self
            .crud_store
            .get_cli_runtime_pending_request(id)
            .await?
            .context("unknown action")?;
        let turn_id = row.turn_id.as_deref().context("action has no turn")?;
        ensure!(
            row.workspace_id == o.workspace_id
                && row.thread_id == thread
                && self
                    .owns_linked_interaction(o, thread, turn_id, run)
                    .await?,
            "different task action"
        );
        let actor = actor.clone();
        let run = run.clone();
        let scope = ReplyScope {
            connection_id: None,
            workspace_id: &o.workspace_id,
            thread_id: thread,
            turn_id,
            principal_id: &actor.principal_id,
            session_id: &actor.session_id,
            kind: PrincipalKind::User,
            role_key: Some(RoleKey::member()),
        };
        match op {
            Op::Permission { response, .. } => {
                let reply = self
                    .apply_turn_permission_request_respond(scope, actor.request.clone(), response)
                    .await
                    .map_err(|_| anyhow::anyhow!("approval rejected"))?;
                if matches!(
                    reply.resolution,
                    TurnPermissionApprovalResolution::Cancelled
                ) {
                    if let Some(b) = self.crud_store.linked_turn_binding(turn_id).await? {
                        self.stop_foreground(&b).await?;
                    } else {
                        self.stop_linked_run(o, &run, thread, turn_id).await?;
                    }
                }
                Ok(TaskReply::Permission(Box::new(reply)))
            }
            Op::CliPermission { mut response, .. } => {
                response.workspace_id = o.workspace_id.clone();
                let reply = self
                    .apply_cli_runtime_request_respond(scope, actor.request.clone(), response)
                    .await
                    .map_err(|_| anyhow::anyhow!("runtime approval rejected"))?;
                if matches!(reply.resolution, CLIRuntimeRequestResolution::Cancelled) {
                    if let Some(b) = self.crud_store.linked_turn_binding(turn_id).await? {
                        self.stop_foreground(&b).await?;
                    } else {
                        self.stop_linked_run(o, &run, thread, turn_id).await?;
                    }
                }
                Ok(TaskReply::CliPermission(Box::new(reply)))
            }
            _ => bail!("invalid response"),
        }
    }

    async fn answer_linked_interaction(
        &self,
        c: &RequestContext,
        request: &JsonRpcRequest,
        key: &str,
    ) -> Result<JsonRpcResponse> {
        if let Some(route) = key.strip_prefix("linked-turn/") {
            return self
                .answer_foreground_interaction(c, request, route, key)
                .await;
        }
        let mut parts = key.splitn(4, '/');
        let (Some("linked"), Some(id), Some(run), Some(original)) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            bail!("invalid approval route")
        };
        ensure!(
            !original.is_empty() && !id.is_empty() && !run.is_empty(),
            "empty approval address"
        );
        let r = self
            .crud_store
            .linked_task_reference(id)
            .await?
            .context("missing reference")?;
        self.authorize_linked_view(c, &r, ResourceAction::AgentRequestRespond)
            .await?;
        let p = c.principal();
        let actor = ReplyActor {
            principal_id: p.principal_id.clone(),
            session_id: p.session_id.clone(),
            request: request.id.clone(),
        };
        let params = request.params.clone().context("invalid response")?;
        let run_id = run.to_string();
        let op = if request.method == methods::TURN_PERMISSION_REQUEST_RESPOND {
            let mut response: TurnPermissionRequestRespondParams = serde_json::from_value(params)?;
            let cap = AuthorizationService::new()
                .approval_scope_cap(p.kind, p.role_key.as_ref())
                .context("no approval authority")?;
            ensure!(
                match response.resolution {
                    TurnPermissionApprovalResolution::AllowOnce => cap.allow_once,
                    TurnPermissionApprovalResolution::AllowForTurn => cap.allow_for_turn,
                    TurnPermissionApprovalResolution::Deny
                    | TurnPermissionApprovalResolution::Cancelled => true,
                    _ => false,
                },
                "approval scope exceeded"
            );
            if matches!(
                response.resolution,
                TurnPermissionApprovalResolution::Cancelled
            ) {
                self.authorize_linked_view(c, &r, ResourceAction::AgentExecutionCancel)
                    .await?;
            }
            response.request_id = original.into();
            TaskOperation::Permission {
                actor,
                run_id,
                response,
            }
        } else {
            let mut response: CLIRuntimeRequestRespondParams = serde_json::from_value(params)?;
            ensure!(response.workspace_id == r.workspace_id, "wrong workspace");
            if matches!(response.resolution, CLIRuntimeRequestResolution::Cancelled) {
                self.authorize_linked_view(c, &r, ResourceAction::AgentExecutionCancel)
                    .await?;
            }
            response.request_id = original.into();
            TaskOperation::CliPermission {
                actor,
                run_id,
                response,
            }
        };
        match self.forward_linked_task(&r, op).await? {
            TaskReply::Permission(mut data) => {
                data.request_id = key.to_string();
                Ok(JsonRpcResponse::from_result(request.id.clone(), &data)?)
            }
            TaskReply::CliPermission(mut data) => {
                data.request_id = key.to_string();
                data.workspace_id = r.workspace_id;
                data.thread_id = Some(format!("linked/{id}/{run}"));
                Ok(JsonRpcResponse::from_result(request.id.clone(), &data)?)
            }
            _ => bail!("invalid approval reply"),
        }
    }

    pub(super) async fn replay_linked_thread_requests(
        &self,
        c: &RequestContext,
        workspace: &str,
        thread: &str,
    ) -> Result<()> {
        if self.gateway_links.is_none() {
            return Ok(());
        }
        if let Some(turn) = self
            .thread_manager
            .thread_get(thread)
            .await
            .and_then(|t| t.turns.into_iter().last())
            && turn.status == TurnStatus::InProgress
            && let Some(binding) = self.crud_store.linked_turn_binding(&turn.id).await?
            && binding.thread_id == thread
            && binding.workspace_id == workspace
            && binding.history_owner
            && binding.consumer
            && !binding.executor
            && !binding.revoked
            && !binding.settled
        {
            self.refresh_foreground_projection(&binding).await;
        }
        let mut after = String::new();
        loop {
            let page = self
                .crud_store
                .linked_thread_references(workspace, thread, &after)
                .await?;
            if page.is_empty() {
                return Ok(());
            }
            for r in page {
                after = r.id.clone();
                let Some(anchor) = r.anchor.as_deref() else {
                    continue;
                };
                let item: TaskTurnItem = serde_json::from_str(anchor)?;
                if !item.status.is_terminal()
                    && let Some(run) = item.run_id
                {
                    let _ = self.replay_linked_requests(c, &r, &run).await;
                }
            }
        }
    }
    async fn replay_linked_requests(
        &self,
        c: &RequestContext,
        r: &Reference,
        run: &str,
    ) -> Result<()> {
        self.authorize_linked_view(c, r, ResourceAction::AgentRequestObserve)
            .await?;
        let TaskReply::Pending { native, cli } = self
            .forward_linked_task(r, TaskOperation::Pending { run_id: run.into() })
            .await?
        else {
            bail!("invalid approvals")
        };
        let thread = format!("linked/{}/{}", r.id, run);
        for mut n in native {
            n.request.workspace_id = r.workspace_id.clone();
            n.request.thread_id = thread.clone();
            n.request.visible_thread_ids = vec![r.thread_id.clone(), r.root_thread_id.clone()];
            n.request.request_id = format!("{thread}/{}", n.request.request_id);
            self.send_notification_to_connections(
                events::TURN_PERMISSION_REQUEST_OPENED,
                &n,
                vec![c.connection_id()],
            )
            .await;
        }
        for mut n in cli {
            n.workspace_id = r.workspace_id.clone();
            n.thread_id = Some(thread.clone());
            n.visible_thread_ids = vec![r.thread_id.clone(), r.root_thread_id.clone()];
            n.request_id = format!("{thread}/{}", n.request_id);
            self.send_notification_to_connections(
                events::CLI_RUNTIME_REQUEST_OPENED,
                &n,
                vec![c.connection_id()],
            )
            .await;
        }
        Ok(())
    }
}

impl MessageProcessor {
    pub(super) async fn forward_linked_interaction<T: serde::Serialize>(
        &self,
        thread: &str,
        turn: &str,
        method: &str,
        data: &T,
    ) -> bool {
        let Some(links) = self.gateway_links.clone() else {
            return false;
        };
        let (origin, run_id) = if let Ok(Some(binding)) = self
            .crud_store
            .get_task_run_turn_by_turn(thread, turn)
            .await
        {
            let Ok(Some(origin)) = self.crud_store.linked_task_origin(&binding.task_id).await
            else {
                return false;
            };
            (origin, binding.run_id)
        } else if let Ok(Some(binding)) = self.crud_store.linked_turn_binding(turn).await {
            if !binding.executor
                || binding.thread_id != thread
                || binding.settled
                || binding.revoked
            {
                return true;
            }
            if !binding.history_owner {
                return self
                    .forward_foreground_interaction(&binding, method, data)
                    .await;
            }
            let Some(run) = binding.run_id.clone() else {
                return true;
            };
            let Ok(Some(origin)) = self
                .crud_store
                .incoming_linked_task(&binding.pairing, &binding.request_id)
                .await
            else {
                return true;
            };
            if origin.address() != binding.address() {
                return true;
            }
            (origin, run)
        } else {
            return false;
        };
        if origin.revoked {
            return true;
        }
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
        let operation = TaskOperation::Update {
            run_id,
            update: Box::new(update),
        };
        let _ = links
            .task(
                &origin.pairing,
                TaskRequest {
                    address: origin.address(),
                    operation,
                },
            )
            .await;
        true
    }

    async fn relay_approval<T: serde::Serialize>(&self, r: &Reference, method: &str, n: &T) {
        self.send_execution_collaborator_notification_for_threads(
            &[&r.root_thread_id, &r.thread_id],
            ResourceAction::AgentRequestObserve,
            method,
            n,
        )
        .await;
    }
}
