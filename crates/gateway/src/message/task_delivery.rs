use super::*;
use crate::authorization::AuthorizationExternalError;
use anyhow::{Result, anyhow, bail};
use pioneer_observability::closing::{Closing, Fact, Phase};
use pioneer_protocol::{TaskRunStatus, ThreadMode};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

struct PreparedTaskDeliveryAgentAction {
    presentation: pioneer_protocol::AgentPresentationSnapshot,
    author: pioneer_protocol::TurnAuthorSnapshot,
    actor: pioneer_protocol::PersistedActorRef,
    plan: crate::authorization::AgentActionCommitPlan,
}

impl MessageProcessor {
    pub(super) async fn task_user_notification_list(
        &self,
        request_context: &RequestContext,
        workspace: &crate::authorization::AuthorizedWorkspace,
        request_id: RequestId,
        params: pioneer_protocol::TaskUserNotificationListParams,
    ) {
        let connection_id = request_context.connection_id();
        if params.workspace_id.trim().is_empty()
            || params.workspace_id.trim() != workspace.workspace_id()
        {
            self.send_error(
                connection_id,
                JsonRpcErrorResponse::new(
                    Some(request_id),
                    INVALID_PARAMS_CODE,
                    "invalid task notification workspace",
                ),
            )
            .await;
            return;
        }
        const DEFAULT_LIMIT: usize = 50;
        const HARD_LIMIT: usize = 100;
        let limit = params
            .limit
            .map(|value| value as usize)
            .unwrap_or(DEFAULT_LIMIT)
            .clamp(1, HARD_LIMIT);
        let principal_id = request_context.principal().principal_id.as_str();
        let before = match params.cursor.as_deref() {
            Some(cursor) if cursor.trim().is_empty() => {
                self.send_error(
                    connection_id,
                    JsonRpcErrorResponse::new(
                        Some(request_id),
                        INVALID_PARAMS_CODE,
                        "invalid task notification cursor",
                    ),
                )
                .await;
                return;
            }
            Some(cursor) => match pioneer_crud::find_user_notification_for_recipient(
                &self.crud_store.database_connection(),
                workspace.workspace_id(),
                principal_id,
                cursor,
            )
            .await
            {
                Ok(Some(row)) => Some((row.created_at.timestamp(), row.id)),
                Ok(None) => {
                    self.send_error(
                        connection_id,
                        AuthorizationExternalError::NotFound.response(request_id),
                    )
                    .await;
                    return;
                }
                Err(error) => {
                    tracing::warn!(
                        failure_class = "task_notification_cursor_resolution_failed",
                        "failed to resolve task notification cursor"
                    );
                    let _ = error;
                    self.send_error(
                        connection_id,
                        AuthorizationExternalError::Unavailable.response(request_id),
                    )
                    .await;
                    return;
                }
            },
            None => None,
        };
        let rows = match pioneer_crud::list_user_notifications_for_recipient(
            &self.crud_store.database_connection(),
            workspace.workspace_id(),
            principal_id,
            before
                .as_ref()
                .map(|(created_at, id)| (*created_at, id.as_str())),
            limit.saturating_add(1),
        )
        .await
        {
            Ok(rows) => rows,
            Err(error) => {
                tracing::warn!(
                    failure_class = "task_notification_list_failed",
                    "failed to list task notifications"
                );
                let _ = error;
                self.send_error(
                    connection_id,
                    AuthorizationExternalError::Unavailable.response(request_id),
                )
                .await;
                return;
            }
        };
        let has_more = rows.len() > limit;
        let mut notifications = Vec::with_capacity(rows.len().min(limit));
        for row in rows.into_iter().take(limit) {
            match task_user_notification_from_row(row) {
                Ok(notification) => notifications.push(notification),
                Err(error) => {
                    tracing::warn!(
                        failure_class = "task_notification_projection_invalid",
                        "durable task notification is invalid"
                    );
                    let _ = error;
                    self.send_error(
                        connection_id,
                        AuthorizationExternalError::Unavailable.response(request_id),
                    )
                    .await;
                    return;
                }
            }
        }
        let next_cursor = has_more
            .then(|| {
                notifications
                    .last()
                    .map(|item| item.notification_id.clone())
            })
            .flatten();
        let response = pioneer_protocol::TaskUserNotificationListResponse {
            notifications,
            next_cursor,
        };
        match JsonRpcResponse::from_result(request_id.clone(), &response) {
            Ok(response) => {
                if let Err(error) = self.send_json(connection_id, &response).await {
                    tracing::warn!(
                        failure_class = "task_notification_response_delivery_failed",
                        "failed to send task notification inbox"
                    );
                    let _ = error;
                }
            }
            Err(error) => {
                tracing::warn!(
                    failure_class = "task_notification_response_encoding_failed",
                    "failed to encode task notification inbox"
                );
                let _ = error;
                self.send_error(
                    connection_id,
                    AuthorizationExternalError::Unavailable.response(request_id),
                )
                .await;
            }
        }
    }

    pub(super) async fn task_user_notification_acknowledge(
        &self,
        request_context: &RequestContext,
        workspace: &crate::authorization::AuthorizedWorkspace,
        request_id: RequestId,
        params: pioneer_protocol::TaskUserNotificationAcknowledgeParams,
    ) {
        let connection_id = request_context.connection_id();
        if params.workspace_id.trim().is_empty()
            || params.workspace_id.trim() != workspace.workspace_id()
            || params.notification_id.trim().is_empty()
        {
            self.send_error(
                connection_id,
                JsonRpcErrorResponse::new(
                    Some(request_id),
                    INVALID_PARAMS_CODE,
                    "invalid task notification acknowledgement",
                ),
            )
            .await;
            return;
        }
        let row = match pioneer_crud::acknowledge_user_notification(
            &self.crud_store.database_connection(),
            workspace.workspace_id(),
            request_context.principal().principal_id.as_str(),
            params.notification_id.trim(),
            now_timestamp_secs(),
        )
        .await
        {
            Ok(Some(row)) => row,
            Ok(None) => {
                self.send_error(
                    connection_id,
                    AuthorizationExternalError::NotFound.response(request_id),
                )
                .await;
                return;
            }
            Err(error) => {
                tracing::warn!(
                    failure_class = "task_notification_acknowledgement_failed",
                    "failed to acknowledge task notification"
                );
                let _ = error;
                self.send_error(
                    connection_id,
                    AuthorizationExternalError::Unavailable.response(request_id),
                )
                .await;
                return;
            }
        };
        let notification = match task_user_notification_from_row(row) {
            Ok(notification) => notification,
            Err(error) => {
                tracing::warn!(
                    failure_class = "task_notification_projection_invalid",
                    "acknowledged task notification is invalid"
                );
                let _ = error;
                self.send_error(
                    connection_id,
                    AuthorizationExternalError::Unavailable.response(request_id),
                )
                .await;
                return;
            }
        };
        self.notify_task_completion_inbox_read(request_context, workspace.workspace_id())
            .await;
        let response = pioneer_protocol::TaskUserNotificationAcknowledgeResponse { notification };
        match JsonRpcResponse::from_result(request_id.clone(), &response) {
            Ok(response) => {
                if let Err(error) = self.send_json(connection_id, &response).await {
                    tracing::warn!(
                        failure_class = "task_notification_response_delivery_failed",
                        "failed to send task notification acknowledgement"
                    );
                    let _ = error;
                }
            }
            Err(error) => {
                tracing::warn!(
                    failure_class = "task_notification_response_encoding_failed",
                    "failed to encode task notification acknowledgement"
                );
                let _ = error;
                self.send_error(
                    connection_id,
                    AuthorizationExternalError::Unavailable.response(request_id),
                )
                .await;
            }
        }
    }

    pub(super) async fn task_run_awaits_occurrence_thread_delivery(
        &self,
        task_response: &pioneer_crud::TaskEventContext,
        run_id: &str,
    ) -> Result<bool> {
        let Some(current_run) = self.crud_store.get_task_run(run_id).await? else {
            return Ok(false);
        };
        if current_run.task_id != task_response.task.id
            || current_run.status != TaskRunStatus::Succeeded
        {
            return Ok(false);
        }
        let occurrence_thread_id = self
            .crud_store
            .get_turn_location(run_id)
            .await?
            .map(|(thread_id, _)| thread_id);
        self.crud_store
            .task_run_has_pending_thread_delivery(
                &task_response.task.workspace_id,
                &task_response.task.id,
                run_id,
                occurrence_thread_id.as_deref(),
            )
            .await
    }

    pub(super) async fn process_due_task_deliveries(&self, now: i64, limit: u64) -> Result<()> {
        let task_service = self.task_runtime.background_control_service();
        let recovery_error = task_service
            .recover_stuck_deliveries(now, limit)
            .await
            .err();
        if recovery_error.is_some() {
            warn!(
                failure_class = "task_delivery_recovery_gateway_discovery_failed",
                "delivery recovery unavailable; continuing independent due deliveries"
            );
        }
        let deliveries = self.crud_store.list_due_task_deliveries(now, limit).await?;
        for delivery in deliveries {
            let bus = self.task_runtime.event_bus();
            bus.observe_closing_delivery(&delivery);
            let parent = bus.closing_delivery_parent(&delivery.id, delivery.attempt_count);
            let mut closing = Closing::start(Phase::DestinationAttempt, &parent);
            closing.delivery_schedule(
                now.saturating_sub(delivery.created_at).max(0) as u64,
                delivery.attempt_count,
            );
            let pioneer_crud::TaskDeliveryTransitionOutcome::Applied((delivery, attempt)) = closing
                .correlation()
                .scope(task_service.start_delivery(delivery.id.as_str(), now))
                .await
                .map_err(|error| anyhow!("{error:#}"))?
            else {
                closing.finish(Fact::Superseded);
                continue;
            };
            // Delivery can enter a deep CRUD projection chain. Run one
            // attempt from a fresh standard Tokio task so that chain does not
            // inherit the resilience worker or request-handler poll stack.
            let processor = self.clone();
            let delivery_execution = delivery.clone();
            let attempt_execution = attempt.clone();
            let correlation = closing.correlation();
            let failure_correlation = correlation.clone();
            let execution_result = tokio::time::timeout(
                Duration::from_secs(60),
                message_fresh_task(async move {
                    correlation
                        .scope(
                            processor.execute_task_delivery(delivery_execution, attempt_execution),
                        )
                        .await
                }),
            )
            .await;
            closing.finish(match &execution_result {
                Ok(Ok(Ok(pioneer_crud::TaskDeliveryTransitionOutcome::Superseded))) => {
                    Fact::Superseded
                }
                Ok(Ok(Ok(_))) => Fact::Returned, // webhook rejection also returns Applied
                _ => Fact::Unconfirmed, // timeout/join/error cannot disprove a late destination commit
            });
            let failure_class = match execution_result {
                Ok(Ok(Ok(pioneer_crud::TaskDeliveryTransitionOutcome::Applied(()))))
                | Ok(Ok(Ok(pioneer_crud::TaskDeliveryTransitionOutcome::Superseded))) => None,
                Ok(Ok(Err(error))) => Some(task_delivery_execution_failure_class(&error)),
                Ok(Err(_)) => Some("task_delivery_worker_join_failed"),
                Err(_) => Some("task_delivery_execution_timed_out"),
            };
            if let Some(failure_class) = failure_class {
                let failed_at = now_timestamp_secs();
                failure_correlation
                    .scope(task_service.fail_delivery(
                        delivery,
                        attempt,
                        failure_class.to_owned(),
                        None,
                        None,
                        failed_at,
                    ))
                    .await
                    .map_err(|error| anyhow!("{error:#}"))?;
            }
        }
        if let Some(error) = recovery_error {
            return Err(anyhow!("{error:#}"));
        }
        Ok(())
    }

    async fn execute_task_delivery(
        &self,
        delivery: TaskDelivery,
        attempt: TaskDeliveryAttempt,
    ) -> Result<pioneer_crud::TaskDeliveryTransitionOutcome<()>> {
        if delivery.mode != TaskDeliveryMode::None {
            let mut authorization = Closing::current(Phase::DeliveryAuthorization);
            let result = authorization
                .correlation()
                .scope(self.ensure_task_delivery_still_authorized(&delivery))
                .await;
            authorization.finish(if result.is_ok() {
                Fact::Confirmed
            } else {
                Fact::Unconfirmed
            });
            result?;
        }
        match delivery.mode {
            TaskDeliveryMode::LinkedGateway => {
                self.send_linked_task_result(&delivery).await?;
                self.complete_delivery(delivery, attempt, None, None, None, None)
                    .await
            }
            TaskDeliveryMode::None => {
                self.complete_delivery(delivery, attempt, None, None, None, None)
                    .await
            }
            TaskDeliveryMode::Thread => {
                delivery
                    .thread_target
                    .context("thread delivery has no thread_target")?;
                let title_recovery = self.composer_title_recovery_target(&delivery).await;
                let (turn_id, appended) =
                    match self.deliver_to_occurrence_thread(&delivery, &attempt).await {
                        Err(error) if error.is::<pioneer_crud::ThreadDeliverySuperseded>() => {
                            return Ok(pioneer_crud::TaskDeliveryTransitionOutcome::Superseded);
                        }
                        result => result?,
                    };
                if let Some(event) = appended {
                    let mut delivered = delivery;
                    delivered.delivered_turn_id = Some(turn_id);
                    self.task_runtime.event_bus().publish(event).await;
                    self.notify_confirmed_delivery(&delivered, title_recovery)
                        .await;
                    Ok(pioneer_crud::TaskDeliveryTransitionOutcome::Applied(()))
                } else {
                    // Retry an already materialized destination, or confirm an error-only Task card.
                    self.complete_delivery(delivery, attempt, Some(turn_id), None, None, None)
                        .await
                }
            }
            TaskDeliveryMode::UserNotification => {
                let notification = self.deliver_user_notification(&delivery).await?;
                let notification_id = notification.notification_id.clone();
                let outcome = self
                    .complete_delivery(
                        delivery.clone(),
                        attempt,
                        None,
                        Some(notification_id),
                        None,
                        None,
                    )
                    .await?;
                if matches!(
                    outcome,
                    pioneer_crud::TaskDeliveryTransitionOutcome::Applied(())
                ) {
                    // Live fanout follows the owned completion. The exact
                    // recipient inbox remains the durable notification receipt.
                    let _ = self
                        .send_task_user_notification(
                            delivery.workspace_id.as_str(),
                            delivery
                                .target_user_id
                                .as_deref()
                                .context("user notification delivery has no recipient")?,
                            events::TASK_USER_NOTIFICATION_DELIVERED,
                            &notification,
                        )
                        .await;
                }
                Ok(outcome)
            }
            TaskDeliveryMode::Webhook => self.deliver_webhook(delivery, attempt).await,
        }
    }

    async fn ensure_task_delivery_still_authorized(&self, delivery: &TaskDelivery) -> Result<()> {
        let Some(task_response) = self.crud_store.get_task(delivery.task_id.as_str()).await? else {
            bail!("task delivery root task is unavailable");
        };
        let task = task_response.task;
        if delivery.mode == TaskDeliveryMode::LinkedGateway {
            let origin = self.active_linked_origin(&delivery.task_id).await?;
            let actor = self
                .crud_store
                .get_task_actor_contract(&delivery.task_id)
                .await?
                .context("missing linked task actor")?;
            anyhow::ensure!(
                origin.workspace_id == task.workspace_id
                    && actor.delivery.linked_request_id.as_ref() == Some(&origin.request_id),
                "wrong linked task destination"
            );
            return Ok(());
        }
        if task.executor_kind == pioneer_protocol::TaskExecutorKind::System {
            return ensure_system_task_delivery_boundary(&task, delivery);
        }
        let admission = self
            .crud_store
            .get_task_execution_admission(task.id.as_str())
            .await?
            .context("Agent Task delivery has no durable execution admission")?;
        let context = crate::authorization::ExecutionAuthorizationContext::load_for_task_admission(
            self.crud_store.as_ref(),
            &admission,
        )
        .await
        .context("agent Task delivery execution admission is invalid")?;
        if admission.workspace_id != task.workspace_id
            || admission.workspace_id != delivery.workspace_id
            || admission.workspace_id != context.workspace_id()
            || admission.root_thread_id != context.root_thread_id()
            || admission.initiating_principal_id != context.initiating_principal_id().as_str()
        {
            bail!("task delivery differs from its durable execution boundary");
        }
        let current = self
            .execution_leases
            .revalidate_context(
                self.crud_store.as_ref(),
                &context,
                crate::authorization::ResourceAction::MessageCreate,
                self.current_authorization_revision().await?,
            )
            .await
            .context("task delivery has no current collaboration authority")?;
        let actor_contract = self
            .crud_store
            .get_task_actor_contract(task.id.as_str())
            .await?
            .context("Agent Task delivery has no actor contract")?;
        actor_contract
            .validate()
            .map_err(|error| anyhow!("Agent Task delivery actor contract is invalid: {error:?}"))?;

        match delivery.mode {
            TaskDeliveryMode::LinkedGateway => {
                bail!("linked return cannot use local delivery authority")
            }
            TaskDeliveryMode::None => {}
            TaskDeliveryMode::UserNotification => {
                if delivery.target_user_id.as_deref()
                    != Some(context.initiating_principal_id().as_str())
                {
                    bail!("task delivery target does not match the initiating principal");
                }
            }
            TaskDeliveryMode::Webhook => {
                let role_key = pioneer_protocol::RoleKey::new(context.role_key().to_owned())
                    .context("task delivery execution role is invalid")?;
                let definition = crate::authorization::RoleDefinitionRegistry::new()
                    .resolve_key(&role_key)
                    .context("task delivery execution role is not registered")?;
                if definition.runtime_principal
                    != crate::authorization::RuntimePrincipalPolicy::Absolute
                {
                    bail!("webhook task delivery is unavailable to a scoped execution");
                }
            }
            TaskDeliveryMode::Thread => {
                let target_thread_id = delivery
                    .target_thread_id
                    .as_deref()
                    .ok_or_else(|| anyhow!("task delivery has no target thread"))?;
                // A durable cross-capsule route is the destination authority.
                // Do not accidentally add the personal target access of one
                // currently selected source collaborator as a second gate:
                // the canonical DeliverResult plan below validates the exact
                // route/target/disclosure and the commit transaction repeats
                // its generation, expiry and destination checks.  Unrouted
                // same-capsule delivery still needs a current direct proof.
                if actor_contract.delivery.route_id.is_some() {
                    return Ok(());
                }
                let action = crate::authorization::ResourceAction::MessageCreate;
                let gate = crate::authorization::AuthorizationService::new().authorize_action(
                    current.principal()?.kind,
                    current.principal()?.role_key.as_ref(),
                    action,
                );
                let resolver = crate::authorization::AuthorizationResolver::new(
                    self.crud_store.as_ref().clone(),
                );
                let mut resolution = resolver
                    .authorize_thread(
                        current.principal()?,
                        &gate,
                        action,
                        target_thread_id,
                        Some(delivery.workspace_id.as_str()),
                    )
                    .await?;
                if matches!(
                    resolution.denial(),
                    Some(crate::authorization::AuthorizationDecision::Deny {
                        reason: crate::authorization::DenyReason::MissingAuthoritativeResource,
                        ..
                    })
                ) {
                    resolution = resolver
                        .authorize_internal_thread_via_root(
                            current.principal()?,
                            &gate,
                            action,
                            target_thread_id,
                            Some(delivery.workspace_id.as_str()),
                        )
                        .await?;
                }
                match resolution {
                    crate::authorization::ProofResolution::Authorized(proof) => {
                        crate::authorization::record_task_tool_decision(action, proof.decision());
                    }
                    crate::authorization::ProofResolution::Denied(decision) => {
                        crate::authorization::record_task_tool_decision(action, &decision);
                        bail!("task delivery target is no longer authorized");
                    }
                }
            }
        }
        Ok(())
    }

    pub(super) async fn complete_delivery(
        &self,
        delivery: TaskDelivery,
        attempt: TaskDeliveryAttempt,
        delivered_turn_id: Option<String>,
        delivered_notification_id: Option<String>,
        http_status: Option<u16>,
        response_fingerprint: Option<String>,
    ) -> Result<pioneer_crud::TaskDeliveryTransitionOutcome<()>> {
        let mut closing = Closing::current(Phase::DestinationCommit);
        let promised = delivery.mode != TaskDeliveryMode::None;
        let title_recovery = self.composer_title_recovery_target(&delivery).await;
        let outcome = closing
            .correlation()
            .scope(
                self.task_runtime
                    .background_control_service()
                    .complete_delivery(
                        delivery,
                        attempt,
                        delivered_turn_id,
                        delivered_notification_id,
                        http_status,
                        response_fingerprint,
                        now_timestamp_secs(),
                    ),
            )
            .await
            .map_err(|error| anyhow!("{error:#}"))?;
        Ok(match outcome {
            pioneer_crud::TaskDeliveryTransitionOutcome::Applied(delivered) => {
                closing.finish(if promised {
                    Fact::Confirmed
                } else {
                    Fact::Returned
                });
                self.notify_confirmed_delivery(&delivered, title_recovery)
                    .await;
                pioneer_crud::TaskDeliveryTransitionOutcome::Applied(())
            }
            pioneer_crud::TaskDeliveryTransitionOutcome::Superseded => {
                closing.finish(Fact::Superseded);
                pioneer_crud::TaskDeliveryTransitionOutcome::Superseded
            }
        })
    }

    async fn notify_confirmed_delivery(
        &self,
        delivered: &TaskDelivery,
        title_recovery: Option<String>,
    ) {
        if delivered.mode == TaskDeliveryMode::Thread
            && delivered.error_snapshot.is_none()
            && let (Some(thread), Some(turn)) = (
                delivered.target_thread_id.as_deref(),
                delivered.delivered_turn_id.as_deref(),
            )
        {
            // The final text may already be visible. The acknowledged
            // delivery now authorizes its inline HTML publications.
            let item = pioneer_protocol::task_delivery_result_item_id(&delivered.id);
            self.notify_semantic_timeline_blocks_changed(
                &delivered.workspace_id,
                thread,
                vec![pioneer_crud::assistant_block_id(turn, &item)],
                Vec::new(),
            )
            .await;
        }
        if let Some(thread_id) = title_recovery {
            self.recover_thread_title(thread_id).await;
        }
    }

    async fn composer_title_recovery_target(&self, delivery: &TaskDelivery) -> Option<String> {
        if delivery.mode != TaskDeliveryMode::Thread || delivery.error_snapshot.is_some() {
            return None;
        }
        let target = delivery.target_thread_id.as_deref()?;
        if !matches!(
            self.title_job_runtime.lock().await.get(target),
            Some(ThreadTitleJobState::AwaitingSuccessfulTurn(_))
        ) {
            return None;
        }
        let background = self.crud_store.with_maintenance_access();
        let task = background.get_task(&delivery.task_id).await.ok()??;
        if !task.runs.iter().any(|run| {
            run.id == delivery.run_id && run.status == pioneer_protocol::TaskRunStatus::Succeeded
        }) {
            return None;
        }
        let work = task.task.metadata.as_ref()?.composer_work.as_ref()?;
        // Only the saved Composer launch identifies the user conversation.
        // Arbitrary task lineage and the hidden execution thread do not.
        let launch = &work.launch;
        if target != launch.thread_id {
            return None;
        }
        let (_, turn) = background
            .get_turn(&launch.thread_id, &launch.turn_id)
            .await
            .ok()??;
        (turn.status == TurnStatus::Completed
            && turn.origin == pioneer_protocol::TurnOrigin::User
            && turn.turn_kind == pioneer_protocol::TurnKind::Conversation)
            .then(|| launch.thread_id.clone())
    }

    async fn prepare_task_delivery_agent_action(
        &self,
        delivery: &TaskDelivery,
        target_thread_id: Option<&str>,
    ) -> Result<Option<PreparedTaskDeliveryAgentAction>> {
        let task_response = self
            .crud_store
            .get_task(delivery.task_id.as_str())
            .await?
            .context("Task delivery root is unavailable")?;
        if task_response.task.executor_kind == pioneer_protocol::TaskExecutorKind::System {
            return Ok(None);
        }
        let actor_contract = self
            .crud_store
            .get_task_actor_contract(delivery.task_id.as_str())
            .await?
            .context("Agent Task delivery has no actor contract")?;
        // Failed/cancelled/blocked runs remain visibly System-authored.  A
        // routed diagnostic nevertheless needs the same exact route action
        // and transactional receipt as successful cross-capsule delivery;
        // otherwise a revoke between execution and delivery could be
        // bypassed by the lifecycle path.
        if delivery.error_snapshot.is_some() && actor_contract.delivery.route_id.is_none() {
            return Ok(None);
        }
        let occurrence = self
            .crud_store
            .get_task_occurrence_contract_by_run(delivery.run_id.as_str())
            .await?
            .context("Agent Task delivery has no durable occurrence")?;
        let execution_id = occurrence
            .agent_execution_id
            .as_deref()
            .context("Agent Task result has no exact source execution")?;
        let database = self.crud_store.database_connection();
        let execution = pioneer_crud::load_agent_execution(&database, execution_id)
            .await?
            .context("Agent Task delivery source execution is unavailable")?;
        if execution.workspace_id != delivery.workspace_id
            || execution.parent_task_id.as_deref() != Some(delivery.task_id.as_str())
            || execution.work_graph_root_execution_id
                != occurrence
                    .work_graph_root_execution_id
                    .as_deref()
                    .context("Agent Task occurrence has no work-graph root")?
        {
            bail!("Agent Task delivery source differs from its occurrence boundary");
        }
        let source_fence =
            super::agent_action_tools::current_agent_identity_source_fence(self, execution_id)
                .await?;
        let agent_spec =
            super::task_agent_executor::select_agent_spec(&task_response, delivery.run_id.as_str())
                .context("Agent Task delivery has no execution specification")?;
        let policy_generation = self.current_authorization_revision().await?;
        let mut adapter = super::task_agent_executor::restore_task_delivery_agent_action_binding(
            self,
            &task_response.task,
            &agent_spec,
            execution_id,
            delivery.run_id.as_str(),
            execution
                .home_root_thread_id
                .as_deref()
                .context("delivery requires a local root")?,
            policy_generation,
        )
        .await
        .context("failed to restore exact Task delivery actor")?;

        let route_id = actor_contract.delivery.route_id.as_deref();
        let target = if let Some(route_id) = route_id {
            let route = pioneer_crud::load_agent_delegation_route(&database, route_id)
                .await?
                .context("Task delivery route is unavailable")?;
            let projection = pioneer_crud::agent_delegation_route_projection(&route)?;
            let route_facts = crate::authorization::AgentRouteFacts::from_projection(&projection)
                .map_err(|message| anyhow!(message))?;
            let exact_surface_target = match delivery.mode {
                TaskDeliveryMode::Thread => {
                    target_thread_id == Some(projection.destination_thread_id.as_str())
                }
                TaskDeliveryMode::UserNotification => target_thread_id.is_none(),
                TaskDeliveryMode::LinkedGateway
                | TaskDeliveryMode::None
                | TaskDeliveryMode::Webhook => false,
            };
            if !exact_surface_target {
                bail!("Task delivery route target differs from the immutable destination");
            }
            adapter
                .bind_persisted_route(route_facts)
                .map_err(|error| anyhow!("Task delivery route is invalid: {error:?}"))?;
            pioneer_protocol::AgentStartTarget::RoutedThread {
                route_id: projection.id,
                thread_id: projection.destination_thread_id,
            }
        } else {
            let target_thread_id = target_thread_id.unwrap_or(
                execution
                    .home_root_thread_id
                    .as_deref()
                    .context("delivery requires a local root")?,
            );
            if Some(target_thread_id) == execution.home_root_thread_id.as_deref() {
                pioneer_protocol::AgentStartTarget::SameCapsuleThread {
                    thread_id: target_thread_id.to_owned(),
                }
            } else if execution.parent_thread_id.as_deref() == Some(target_thread_id) {
                pioneer_protocol::AgentStartTarget::CurrentThread
            } else {
                bail!("Task result delivery outside its source capsule requires a durable route");
            }
        };
        let action_id = pioneer_protocol::AgentActionId::new(pioneer_crud::canonical_agent_id(
            'A',
            &format!("task-delivery-action\0{}", delivery.id),
        ))
        .map_err(|error| anyhow!("Task delivery action id is invalid: {error:?}"))?;
        let intent = pioneer_protocol::AgentActionIntent::DeliverResult {
            action_id,
            execution_id: pioneer_protocol::AgentExecutionId::new(execution_id.to_owned())
                .map_err(|error| anyhow!("Task delivery execution id is invalid: {error:?}"))?,
            route_id: route_id
                .map(|route_id| pioneer_protocol::AgentDelegationRouteId::new(route_id.to_owned()))
                .transpose()
                .map_err(|error| anyhow!("Task delivery route id is invalid: {error:?}"))?,
            target,
            result_reference: pioneer_protocol::task_delivery_result_item_id(delivery.id.as_str()),
            idempotency_key: delivery.delivery_key.clone(),
        };
        let prepared = adapter
            .prepare(&intent)
            .map_err(|error| anyhow!("Task delivery action was denied: {error:?}"))?;
        let mut plan = adapter
            .prepare_commit(
                &prepared,
                Some(
                    json!({
                        "deliveryId": delivery.id,
                        "taskId": delivery.task_id,
                        "runId": delivery.run_id,
                    })
                    .to_string(),
                ),
                adapter.policy_fingerprint(),
                policy_generation,
            )
            .map_err(|error| anyhow!("Task delivery action commit was denied: {error:?}"))?;
        if route_id.is_some()
            && task_response
                .task
                .delivery_policy
                .as_ref()
                .is_some_and(|policy| {
                    !policy.include_result
                        || policy.format == pioneer_protocol::TaskDeliveryFormat::Summary
                })
        {
            plan.input.disclosure_class = "routed_result_summary".to_owned();
        }
        super::agent_action_tools::apply_current_identity_source_fence(&mut plan, &source_fence);
        let presentation = adapter.presentation_snapshot();
        let author = presentation.to_turn_author_snapshot();
        let actor = author.actor.clone();
        Ok(Some(PreparedTaskDeliveryAgentAction {
            presentation,
            author,
            actor,
            plan,
        }))
    }

    async fn deliver_user_notification(
        &self,
        delivery: &TaskDelivery,
    ) -> Result<pioneer_protocol::TaskUserNotificationDeliveredNotification> {
        let recipient_principal_id = delivery
            .target_user_id
            .as_deref()
            .context("user notification delivery has no recipient")?;
        let agent_action = self
            .prepare_task_delivery_agent_action(delivery, None)
            .await?;
        let notification_id = task_user_notification_id(delivery.id.as_str());
        let notification = pioneer_protocol::TaskUserNotificationDeliveredNotification {
            notification_id: notification_id.clone(),
            workspace_id: delivery.workspace_id.clone(),
            recipient_principal_id: recipient_principal_id.to_owned(),
            task_id: delivery.task_id.clone(),
            run_id: delivery.run_id.clone(),
            delivery_id: delivery.id.clone(),
            author: agent_action
                .as_ref()
                .filter(|_| delivery.error_snapshot.is_none())
                .map(|prepared| prepared.presentation.clone()),
            delivery_action_receipt_id: agent_action
                .as_ref()
                .map(|prepared| prepared.plan.projection.receipt_id.clone()),
            result: delivery
                .result_snapshot
                .as_ref()
                .map(crate::task_projection::project_result),
            error: delivery
                .error_snapshot
                .as_ref()
                .map(crate::task_projection::project_error),
            created_at: delivery.created_at,
        };
        let payload_json = serde_json::to_string(&notification)
            .context("failed to encode durable user notification")?;
        let persisted = self
            .crud_store
            .materialize_task_notification(
                pioneer_crud::NewUserNotificationOutbox {
                    id: notification_id,
                    task_delivery_id: delivery.id.clone(),
                    workspace_id: delivery.workspace_id.clone(),
                    recipient_principal_id: recipient_principal_id.to_owned(),
                    task_id: delivery.task_id.clone(),
                    run_id: delivery.run_id.clone(),
                    payload_json,
                    created_at_unix: now_timestamp_secs(),
                },
                agent_action.map(|prepared| prepared.plan.input),
            )
            .await?;
        let notification = serde_json::from_value(persisted.payload_json)
            .context("durable user notification payload is invalid")?;
        if persisted.status != "delivered" {
            bail!("durable user notification receipt is not delivered");
        }
        Ok(notification)
    }

    async fn deliver_to_occurrence_thread(
        &self,
        delivery: &TaskDelivery,
        attempt: &TaskDeliveryAttempt,
    ) -> Result<(String, Option<pioneer_crud::AppendedTaskEvent>)> {
        let thread_id = delivery
            .target_thread_id
            .as_deref()
            .ok_or_else(|| anyhow!("thread delivery has no target_thread_id"))?;

        let parent_turn_id = self
            .lineage_occurrence_turn_for_delivery(delivery, thread_id)
            .await?;
        let destination = parent_turn_id.clone().unwrap_or_else(|| {
            pioneer_crud::canonical_agent_id('T', &format!("task-delivery-turn\0{}", delivery.id))
        });
        let completion = self
            .task_runtime
            .background_control_service()
            .prepare_delivery_completion(
                delivery.clone(),
                attempt.clone(),
                Some(destination),
                None,
                None,
                None,
                now_timestamp_secs(),
            )
            .await?;
        if let Some(parent_turn_id) = parent_turn_id {
            let agent_action = self
                .prepare_task_delivery_agent_action(delivery, Some(thread_id))
                .await?;
            self.ensure_thread_loaded(thread_id, delivery.workspace_id.as_str())
                .await?;
            // The task card on the occurrence Turn is already the canonical
            // failed-state presentation. Do not duplicate its internal error
            // as an agent work item beside the card.
            if delivery.error_snapshot.is_none() {
                let event = self
                    .persist_delivery_item(
                        delivery.workspace_id.as_str(),
                        thread_id,
                        parent_turn_id.as_str(),
                        delivery_result_item(delivery),
                        agent_action.map(|prepared| prepared.plan.input),
                        completion,
                    )
                    .await?;
                return Ok((parent_turn_id, event));
            }
            return Ok((parent_turn_id, None));
        }

        self.deliver_to_thread(delivery, None, Some(completion))
            .await
    }

    pub(super) async fn lineage_occurrence_turn_for_delivery(
        &self,
        delivery: &TaskDelivery,
        target_thread_id: &str,
    ) -> Result<Option<String>> {
        if let Some(binding) = self
            .crud_store
            .get_task_run_primary_thread_binding(delivery.run_id.as_str())
            .await?
            && let Some(lineage) = self
                .crud_store
                .get_task_thread_lineage(binding.thread_id.as_str())
                .await?
        {
            let parent_thread_id = lineage
                .created_by_thread_id
                .as_deref()
                .unwrap_or(lineage.parent_thread_id.as_str());
            if parent_thread_id == target_thread_id {
                return Ok(lineage.created_by_turn_id);
            }
        }

        // Agent runs materialize their visible TaskRun occurrence before the
        // hidden child is admitted. If admission fails at that boundary there
        // is deliberately no child lineage yet, but the occurrence is already
        // the canonical error presentation in the parent thread. Reuse it so
        // delivery does not add a second, generic failure Turn beside the card.
        if let Some((workspace_id, occurrence)) = self
            .crud_store
            .get_turn(target_thread_id, delivery.run_id.as_str())
            .await?
            && workspace_id == delivery.workspace_id
            && occurrence.turn_kind == pioneer_protocol::TurnKind::TaskRun
        {
            return Ok(Some(delivery.run_id.clone()));
        }

        Ok(None)
    }

    pub(super) async fn deliver_to_thread(
        &self,
        delivery: &TaskDelivery,
        linked_author: Option<pioneer_protocol::TurnAuthorSnapshot>,
        completion: Option<pioneer_protocol::TaskEventPayload>,
    ) -> Result<(String, Option<pioneer_crud::AppendedTaskEvent>)> {
        let thread_id = delivery
            .target_thread_id
            .as_deref()
            .ok_or_else(|| anyhow!("thread delivery has no target_thread_id"))?;
        let agent_action = if delivery.mode == TaskDeliveryMode::LinkedGateway {
            None
        } else {
            self.prepare_task_delivery_agent_action(delivery, Some(thread_id))
                .await?
        };
        self.ensure_thread_loaded(thread_id, delivery.workspace_id.as_str())
            .await?;
        let turn_id =
            pioneer_crud::canonical_agent_id('T', &format!("task-delivery-turn\0{}", delivery.id));
        let public_failure = delivery
            .error_snapshot
            .as_ref()
            .map(task_delivery_failure_message);
        let item = delivery
            .error_snapshot
            .is_none()
            .then(|| delivery_result_item(delivery));
        // A crash after the atomic destination commit but before Task delivery
        // acknowledgement must reuse the same Turn and unread projection.
        if let Some((workspace_id, existing_turn)) = self
            .crud_store
            .get_turn(thread_id, turn_id.as_str())
            .await?
        {
            let existing_item = self
                .crud_store
                .get_turn_item(
                    turn_id.as_str(),
                    pioneer_protocol::task_delivery_result_item_id(delivery.id.as_str()).as_str(),
                )
                .await?;
            if workspace_id != delivery.workspace_id
                || match (delivery.error_snapshot.as_ref(), &public_failure, &item) {
                    (Some(error), Some(message), None) => {
                        existing_turn.status != pioneer_protocol::TurnStatus::Failed
                            || !matches_saved_task_delivery_failure(
                                error,
                                message,
                                existing_turn.error.as_deref(),
                            )
                            || existing_item.is_some()
                    }
                    (None, None, Some(item)) => {
                        existing_turn.status != pioneer_protocol::TurnStatus::Completed
                            || existing_turn.error.is_some()
                            || existing_item.as_ref() != Some(item)
                    }
                    _ => true,
                }
            {
                bail!("deterministic Task delivery Turn conflicts with its immutable result");
            }
            if let Some(prepared) = agent_action.as_ref() {
                let action = pioneer_crud::load_agent_action(
                    &self.crud_store.database_connection(),
                    prepared.plan.projection.action_id.as_str(),
                )
                .await?;
                if action.as_ref().is_none_or(|action| {
                    action.status != "committed"
                        || action.action_kind != "deliver_result"
                        || action.execution_id != prepared.plan.input.action.execution_id
                        || action.idempotency_key != delivery.delivery_key
                }) {
                    bail!("agent-authored Task delivery Turn has no canonical action receipt");
                }
            }
            return Ok((turn_id, None));
        }
        self.publish_background_result(
            &delivery.workspace_id,
            thread_id,
            turn_id,
            item,
            public_failure,
            agent_action,
            linked_author,
            completion,
        )
        .await
    }

    /// A stable destination turn makes retries safe even after the destination
    /// commit succeeds and the queue acknowledgement is lost.
    pub(super) async fn publish_app_update_result(
        &self,
        workspace: &str,
        thread_id: &str,
        update_id: &str,
        text: String,
    ) -> Result<()> {
        let turn_id =
            pioneer_crud::canonical_agent_id('T', &format!("app-update-turn\0{update_id}"));
        let id = pioneer_crud::canonical_agent_id('I', &format!("app-update-item\0{update_id}"));
        self.ensure_thread_loaded(thread_id, workspace).await?;
        if let Some((actual, turn)) = self.crud_store.get_turn(thread_id, &turn_id).await? {
            anyhow::ensure!(
                actual == workspace
                    && turn.status == pioneer_protocol::TurnStatus::Completed
                    && matches!(
                        self.crud_store.get_turn_item(&turn_id, &id).await?,
                        Some(TurnItem::AgentMessage { .. })
                    ),
                "conflicting update result"
            );
            return Ok(());
        }
        let item = TurnItem::AgentMessage {
            id,
            phase: Default::default(),
            markdown: Some(super::markdown::parse_markdown_document(&text)),
            markdown_version: Some(MARKDOWN_AST_VERSION),
            text,
        };
        self.publish_background_result(
            workspace,
            thread_id,
            turn_id,
            Some(item),
            None,
            None,
            None,
            None,
        )
        .await?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn publish_background_result(
        &self,
        workspace: &str,
        thread_id: &str,
        turn_id: String,
        item: Option<TurnItem>,
        public_failure: Option<String>,
        agent_action: Option<PreparedTaskDeliveryAgentAction>,
        linked_author: Option<pioneer_protocol::TurnAuthorSnapshot>,
        completion: Option<pioneer_protocol::TaskEventPayload>,
    ) -> Result<(String, Option<pioneer_crud::AppendedTaskEvent>)> {
        let turn_params = TurnStartParams {
            service_mode: None,
            context_authority: None,
            context_window: None,
            agent_delegation_routes: Vec::new(),
            thread_id: thread_id.to_owned(),
            turn_id: turn_id.clone(),
            input: Vec::new(),
            capabilities: Vec::new(),
            model: None,
            model_provider: None,
            sandbox_policy: None,
            // Delivery is an internal system projection, not a user-authored ordinary
            // Message. Keep the pre-Epic-6 execution-free Chat semantics explicit so a
            // target thread whose composer default is Message cannot reclassify it.
            mode: Some(ThreadMode::Chat),
            agent_launch: None,
            reply_to_turn_id: None,
            mentioned_principal_ids: Vec::new(),
            execution_backend: None,
            reasoning: None,
            permission_profile: None,
            cli_runtime_options: None,
        };
        let permission_profile = pioneer_protocol::system_turn_permission_profile_snapshot(
            pioneer_protocol::TurnPermissionMode::FullAccess,
        );
        let visibly_agent_authored = agent_action.is_some() && public_failure.is_none();
        let turn_outcome = match agent_action.as_ref().filter(|_| visibly_agent_authored) {
            Some(prepared) => {
                self.thread_manager
                    .agent_turn_start_with_permission_profile_and_origin(
                        turn_params,
                        permission_profile,
                        prepared.author.clone(),
                        pioneer_protocol::TurnOrigin::TaskDelivery,
                    )
                    .await?
            }
            None => {
                self.thread_manager
                    .system_turn_start_with_permission_profile_and_origin(
                        turn_params,
                        permission_profile,
                        pioneer_protocol::TurnOrigin::TaskDelivery,
                    )
                    .await?
            }
        };
        let sidebar_visible = turn_outcome.materialization.thread.sidebar_visibility
            == pioneer_protocol::ThreadSidebarVisibility::Visible;
        let profile_selected_audit = match self.turn_profile_selected_audit_event(&turn_outcome) {
            Ok(event) => event,
            Err(error) => {
                self.thread_manager
                    .rollback_turn_start(turn_outcome.rollback_context)
                    .await;
                return Err(anyhow!(
                    "failed to resolve delivery turn permission profile: {error:#}"
                ));
            }
        };
        let projection_actor = match turn_outcome.materialization.turn.author.as_ref() {
            Some(author) => author.actor.clone(),
            None if visibly_agent_authored => {
                self.thread_manager
                    .rollback_turn_start(turn_outcome.rollback_context)
                    .await;
                bail!("Agent Task delivery Turn has no exact author snapshot");
            }
            None => pioneer_protocol::PersistedActorRef::System,
        };
        if visibly_agent_authored
            && agent_action
                .as_ref()
                .is_some_and(|prepared| prepared.actor != projection_actor)
        {
            self.thread_manager
                .rollback_turn_start(turn_outcome.rollback_context)
                .await;
            bail!("Task delivery projection actor differs from its canonical action");
        }
        let finish = match self
            .thread_manager
            .turn_finish(
                thread_id,
                turn_id.as_str(),
                if public_failure.is_some() {
                    pioneer_protocol::TurnStatus::Failed
                } else {
                    pioneer_protocol::TurnStatus::Completed
                },
                public_failure.clone(),
            )
            .await
        {
            Ok(finish) => finish,
            Err(error) => {
                self.thread_manager
                    .rollback_turn_start(turn_outcome.rollback_context)
                    .await;
                return Err(error);
            }
        };
        let started_notification = turn_outcome.started_notification.clone();
        let appended;
        match item {
            Some(item) => {
                let item_started = pioneer_protocol::ItemStartedNotification {
                    workspace_id: workspace.to_owned(),
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.clone(),
                    item: item.clone(),
                };
                let item_completed = pioneer_protocol::ItemCompletedNotification {
                    workspace_id: workspace.to_owned(),
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.clone(),
                    item,
                };
                let completed = pioneer_protocol::TurnCompletedNotification {
                    workspace_id: finish.workspace_id.clone(),
                    thread_id: finish.thread_id.clone(),
                    turn: finish.turn.clone(),
                };
                let materialized = self
                    .crud_store
                    .materialize_completed_task_delivery_turn_with_completion(
                        pioneer_crud::CompletedTaskDeliveryTurnWrite {
                            linked_author,
                            thread: &turn_outcome.materialization.thread,
                            sandbox_mode: turn_outcome.materialization.sandbox_mode,
                            started_turn: &turn_outcome.materialization.turn,
                            actor: projection_actor,
                            audit_event: profile_selected_audit,
                            item_started: item_started.clone(),
                            item_completed: item_completed.clone(),
                            completed: completed.clone(),
                            agent_action: agent_action.map(|prepared| prepared.plan.input),
                        },
                        completion,
                    )
                    .await;
                appended = match materialized {
                    Ok(event) => event,
                    Err(error) => {
                        self.thread_manager
                            .rollback_turn_finish(finish.rollback_context)
                            .await;
                        self.thread_manager
                            .rollback_turn_start(turn_outcome.rollback_context)
                            .await;
                        return Err(error);
                    }
                };
                if sidebar_visible {
                    self.dirty_push(workspace, Some(thread_id), None, None, false, None);
                }
                self.send_notification_to_authorized_thread_connections(
                    thread_id,
                    events::TURN_STARTED,
                    &started_notification,
                    turn_outcome.started_notification_connection_ids.clone(),
                )
                .await;
                self.send_notification_to_thread_subscribers(
                    thread_id,
                    events::ITEM_STARTED,
                    &item_started,
                )
                .await;
                self.notify_semantic_timeline_item_changed(
                    item_started.workspace_id.as_str(),
                    item_started.thread_id.as_str(),
                    item_started.turn_id.as_str(),
                    &item_started.item,
                    Some("in_progress"),
                )
                .await;
                self.kick_native_turn_event_deliveries();
                self.send_notification_to_thread_subscribers(
                    thread_id,
                    events::ITEM_COMPLETED,
                    &item_completed,
                )
                .await;
                self.notify_semantic_timeline_item_changed_after_indicator_commit(
                    item_completed.workspace_id.as_str(),
                    item_completed.thread_id.as_str(),
                    item_completed.turn_id.as_str(),
                    &item_completed.item,
                    Some("completed"),
                )
                .await;
                self.send_notification_to_thread_subscribers(
                    thread_id,
                    events::TURN_COMPLETED,
                    &completed,
                )
                .await;
            }
            None => {
                let failed = pioneer_protocol::TurnFailedNotification {
                    workspace_id: finish.workspace_id.clone(),
                    thread_id: finish.thread_id.clone(),
                    turn: finish.turn.clone(),
                };
                let materialized = self
                    .crud_store
                    .materialize_failed_task_delivery_turn_with_completion(
                        pioneer_crud::FailedTaskDeliveryTurnWrite {
                            thread: &turn_outcome.materialization.thread,
                            sandbox_mode: turn_outcome.materialization.sandbox_mode,
                            started_turn: &turn_outcome.materialization.turn,
                            actor: projection_actor,
                            audit_event: profile_selected_audit,
                            failed: failed.clone(),
                            agent_action: agent_action.map(|prepared| prepared.plan.input),
                        },
                        completion,
                    )
                    .await;
                appended = match materialized {
                    Ok(event) => event,
                    Err(error) => {
                        self.thread_manager
                            .rollback_turn_finish(finish.rollback_context)
                            .await;
                        self.thread_manager
                            .rollback_turn_start(turn_outcome.rollback_context)
                            .await;
                        return Err(error);
                    }
                };
                if sidebar_visible {
                    self.dirty_push(workspace, Some(thread_id), None, None, false, None);
                }
                self.send_notification_to_authorized_thread_connections(
                    thread_id,
                    events::TURN_STARTED,
                    &started_notification,
                    turn_outcome.started_notification_connection_ids.clone(),
                )
                .await;
                self.send_notification_to_thread_subscribers(
                    thread_id,
                    events::TURN_FAILED,
                    &failed,
                )
                .await;
                self.notify_semantic_timeline_turn_state_changed(
                    failed.workspace_id.as_str(),
                    failed.thread_id.as_str(),
                    failed.turn.id.as_str(),
                )
                .await;
            }
        }
        if sidebar_visible {
            self.notify_thread_unread_legacy(workspace, thread_id).await;
        }
        Ok((turn_id, appended))
    }

    pub(super) async fn ensure_thread_loaded(
        &self,
        thread_id: &str,
        workspace_id: &str,
    ) -> Result<()> {
        if self.thread_manager.thread_get(thread_id).await.is_some() {
            return Ok(());
        }
        let thread = self
            .crud_store
            .get_thread_model(thread_id)
            .await?
            .ok_or_else(|| anyhow!("delivery target thread `{thread_id}` not found"))?;
        let sandbox = self.crud_store.get_thread_sandbox_mode(thread_id).await?;
        self.thread_manager
            .system_thread_start_seeded(
                workspace_id.to_owned(),
                ThreadStartParams {
                    thread_id: thread.id.clone(),
                    workspace_id: workspace_id.to_owned(),
                    name: thread.name.clone(),
                    model: Some(thread.model.clone()),
                    model_provider: Some(thread.model_provider.clone()),
                    sandbox,
                    mode: Some(thread.mode),
                    origin_kind: Some(thread.origin_kind),
                    sidebar_visibility: Some(thread.sidebar_visibility),
                    visibility: None,
                    agent_nickname: thread.agent_nickname.clone(),
                    agent_role: thread.agent_role.clone(),
                },
                Some(thread),
                sandbox,
            )
            .await?;
        Ok(())
    }

    async fn persist_delivery_item(
        &self,
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
        item: TurnItem,
        agent_action: Option<pioneer_crud::AgentCommitInput>,
        completion: pioneer_protocol::TaskEventPayload,
    ) -> Result<Option<pioneer_crud::AppendedTaskEvent>> {
        // The destination was loaded above. Reuse its materialized visibility;
        // only an unloaded target needs a single row in this operation's scope.
        let sidebar_visible = match self
            .thread_manager
            .loaded_thread_sidebar_visibility(workspace_id, thread_id)
            .await
        {
            Some(visibility) => visibility == pioneer_protocol::ThreadSidebarVisibility::Visible,
            None => {
                let thread = self
                    .crud_store
                    .get_thread_by_id(thread_id)
                    .await?
                    .ok_or_else(|| anyhow!("delivery target thread not found"))?;
                anyhow::ensure!(
                    thread.workspace_id == workspace_id,
                    "delivery workspace changed"
                );
                thread.sidebar_visibility == "visible"
            }
        };
        let started = pioneer_protocol::ItemStartedNotification {
            workspace_id: workspace_id.to_owned(),
            thread_id: thread_id.to_owned(),
            turn_id: turn_id.to_owned(),
            item: item.clone(),
        };
        let completed = pioneer_protocol::ItemCompletedNotification {
            workspace_id: workspace_id.to_owned(),
            thread_id: thread_id.to_owned(),
            turn_id: turn_id.to_owned(),
            item,
        };
        let now = now_timestamp_secs();
        let appended = self
            .crud_store
            .materialize_task_delivery_item_with_completion(
                started.clone(),
                completed.clone(),
                now,
                agent_action,
                Some(completion),
            )
            .await?;
        if sidebar_visible {
            self.dirty_push(workspace_id, Some(thread_id), None, None, false, None);
        }
        self.send_notification_to_thread_subscribers(thread_id, events::ITEM_STARTED, &started)
            .await;
        self.notify_semantic_timeline_item_changed(
            started.workspace_id.as_str(),
            started.thread_id.as_str(),
            started.turn_id.as_str(),
            &started.item,
            Some("in_progress"),
        )
        .await;

        // The canonical transaction already saved an episodic delivery. Wake
        // that consumer once; a direct ingest here would duplicate delivery.
        self.kick_native_turn_event_deliveries();
        self.send_notification_to_thread_subscribers(thread_id, events::ITEM_COMPLETED, &completed)
            .await;
        self.notify_semantic_timeline_item_changed_after_indicator_commit(
            completed.workspace_id.as_str(),
            completed.thread_id.as_str(),
            completed.turn_id.as_str(),
            &completed.item,
            Some("completed"),
        )
        .await;
        if sidebar_visible {
            self.notify_thread_unread_legacy(workspace_id, thread_id)
                .await;
        }
        Ok(appended)
    }

    async fn deliver_webhook(
        &self,
        delivery: TaskDelivery,
        attempt: TaskDeliveryAttempt,
    ) -> Result<pioneer_crud::TaskDeliveryTransitionOutcome<()>> {
        let webhook_url = delivery
            .webhook_url
            .as_deref()
            .ok_or_else(|| anyhow!("webhook delivery has no webhook_url"))?;
        validate_webhook_url(webhook_url)?;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()?;
        let payload = self.webhook_payload(&delivery).await?;
        let response = client
            .post(webhook_url)
            .header("idempotency-key", delivery.delivery_key.as_str())
            .header("x-pioneer-delivery-id", delivery.id.as_str())
            .json(&payload)
            .send()
            .await?;
        let status = response.status();
        if status.is_success() {
            self.complete_delivery(delivery, attempt, None, None, Some(status.as_u16()), None)
                .await
        } else {
            let outcome = self
                .task_runtime
                .background_control_service()
                .fail_delivery(
                    delivery,
                    attempt,
                    "task_webhook_delivery_rejected".to_owned(),
                    Some(status.as_u16()),
                    None,
                    now_timestamp_secs(),
                )
                .await
                .map_err(|error| anyhow!("{error:#}"))?;
            Ok(match outcome {
                pioneer_crud::TaskDeliveryTransitionOutcome::Applied(_) => {
                    pioneer_crud::TaskDeliveryTransitionOutcome::Applied(())
                }
                pioneer_crud::TaskDeliveryTransitionOutcome::Superseded => {
                    pioneer_crud::TaskDeliveryTransitionOutcome::Superseded
                }
            })
        }
    }

    async fn webhook_payload(&self, delivery: &TaskDelivery) -> Result<JsonValue> {
        let child_anchor = self
            .crud_store
            .get_task_run_child_anchor(delivery.run_id.as_str())
            .await?;
        Ok(json!({
            "event": if delivery.error_snapshot.is_some() { "task.run.failed" } else { "task.run.completed" },
            "deliveryId": delivery.id.clone(),
            "taskId": delivery.task_id.clone(),
            "runId": delivery.run_id.clone(),
            "status": if delivery.error_snapshot.is_some() { "failed" } else { "completed" },
            "result": delivery.result_snapshot.clone(),
            "error": delivery.error_snapshot.clone(),
            "childThreadId": child_anchor.child_thread_id,
            "childTurnId": child_anchor.child_turn_id,
            "occurredAt": delivery.updated_at,
        }))
    }
}

fn task_delivery_execution_failure_class(error: &anyhow::Error) -> &'static str {
    for cause in error.chain() {
        match cause.downcast_ref::<pioneer_crud::TerminalTaskDeliveryCommitError>() {
            Some(pioneer_crud::TerminalTaskDeliveryCommitError::OccurrenceActorMismatch) => {
                return "task_delivery_occurrence_actor_mismatch";
            }
            Some(
                pioneer_crud::TerminalTaskDeliveryCommitError::OccurrenceTerminalStatusMismatch,
            ) => return "task_delivery_occurrence_terminal_mismatch",
            None => {}
        }
    }
    "task_delivery_execution_failed"
}

#[cfg(test)]
mod delivery_failure_class_tests {
    use super::task_delivery_execution_failure_class;

    #[test]
    fn occurrence_mismatch_keeps_a_safe_low_cardinality_failure_class() {
        let error = anyhow::Error::new(
            pioneer_crud::TerminalTaskDeliveryCommitError::OccurrenceTerminalStatusMismatch,
        )
        .context("projection commit failed");

        assert_eq!(
            task_delivery_execution_failure_class(&error),
            "task_delivery_occurrence_terminal_mismatch"
        );

        let actor_error = anyhow::Error::new(
            pioneer_crud::TerminalTaskDeliveryCommitError::OccurrenceActorMismatch,
        );
        assert_eq!(
            task_delivery_execution_failure_class(&actor_error),
            "task_delivery_occurrence_actor_mismatch"
        );
    }
}

fn task_user_notification_from_row(
    row: pioneer_entity::user_notification_outbox::Model,
) -> Result<pioneer_protocol::TaskUserNotification> {
    let payload: pioneer_protocol::TaskUserNotificationDeliveredNotification =
        serde_json::from_value(row.payload_json)
            .context("durable user notification payload is invalid")?;
    if payload.notification_id != row.id
        || payload.workspace_id != row.workspace_id
        || payload.task_id != row.task_id
        || payload.run_id != row.run_id
        || payload.delivery_id != row.task_delivery_id
        || payload.recipient_principal_id != row.recipient_principal_id
    {
        bail!("durable user notification payload differs from its recipient envelope");
    }
    Ok(pioneer_protocol::TaskUserNotification {
        notification_id: payload.notification_id,
        workspace_id: payload.workspace_id,
        task_id: payload.task_id,
        run_id: payload.run_id,
        delivery_id: payload.delivery_id,
        author: payload.author,
        delivery_action_receipt_id: payload.delivery_action_receipt_id,
        result: payload.result,
        error: payload.error,
        created_at: payload.created_at,
        acknowledged_at: row.acknowledged_at.map(|value| value.timestamp()),
    })
}

/// System tasks are a Gateway-owned execution class, not a principal grant.
/// They cannot carry an Agent execution admission (enforced by `pioneer-tasks`)
/// and collaborative RPC callers cannot select this executor. Revalidate the
/// immutable delivery boundary here so an internal worker cannot redirect a
/// persisted System task to another workspace, owner, or thread.
fn ensure_system_task_delivery_boundary(
    task: &pioneer_protocol::Task,
    delivery: &TaskDelivery,
) -> Result<()> {
    if task.workspace_id != delivery.workspace_id {
        bail!("System Task delivery belongs to another workspace");
    }
    let policy = task
        .delivery_policy
        .as_ref()
        .context("System Task has no durable delivery policy")?;
    if policy.mode != delivery.mode {
        bail!("System Task delivery mode differs from its durable policy");
    }
    if policy.thread_target != delivery.thread_target {
        bail!("System Task delivery thread target differs from its durable policy");
    }
    match delivery.mode {
        TaskDeliveryMode::LinkedGateway => {
            bail!("linked return cannot use local delivery authority")
        }
        TaskDeliveryMode::None => {}
        TaskDeliveryMode::Thread => {
            if policy.thread_id.as_deref() != delivery.target_thread_id.as_deref() {
                bail!("System Task thread delivery target is invalid");
            }
        }
        TaskDeliveryMode::UserNotification => {
            let expected = (task.owner_kind == pioneer_protocol::TaskOwnerKind::User)
                .then_some(task.owner_id.as_deref())
                .flatten();
            if expected != delivery.target_user_id.as_deref() {
                bail!("System Task notification recipient is invalid");
            }
        }
        TaskDeliveryMode::Webhook => {
            if policy.webhook_url.as_deref() != delivery.webhook_url.as_deref() {
                bail!("System Task webhook delivery target is invalid");
            }
        }
    }
    Ok(())
}

fn task_user_notification_id(delivery_id: &str) -> String {
    let digest = Sha256::digest(delivery_id.as_bytes());
    format!("un_{}", hex::encode(&digest[..9]))
}

fn delivery_result_item(delivery: &TaskDelivery) -> TurnItem {
    debug_assert!(delivery.error_snapshot.is_none());
    let text = delivery
        .result_snapshot
        .as_ref()
        .map(delivery_result_display_text)
        .filter(|text| !text.trim().is_empty())
        .unwrap_or_else(|| "Task completed.".to_owned());
    TurnItem::AgentMessage {
        id: pioneer_protocol::task_delivery_result_item_id(delivery.id.as_str()),
        phase: Default::default(),
        markdown: Some(super::markdown::parse_markdown_document(text.as_str())),
        markdown_version: Some(MARKDOWN_AST_VERSION),
        text,
    }
}

fn task_delivery_failure_message(error: &pioneer_protocol::TaskError) -> String {
    crate::task_projection::task_failure_detail(error)
        .unwrap_or_else(|| legacy_task_delivery_failure_message(error))
}

fn matches_saved_task_delivery_failure(
    error: &pioneer_protocol::TaskError,
    current: &str,
    saved: Option<&str>,
) -> bool {
    // A destination commit can outlive its acknowledgement and a Gateway upgrade.
    // Accept the exact previous rendering for this immutable error snapshot.
    saved.is_some_and(|saved| {
        saved == current || saved == legacy_task_delivery_failure_message(error)
    })
}

fn legacy_task_delivery_failure_message(error: &pioneer_protocol::TaskError) -> String {
    if let Some(message) = error.recovery_public_message() {
        return message;
    }
    match error.code.as_str() {
        "task_executor_start_failed" => "Scheduled task could not start.".to_owned(),
        _ => "Scheduled task failed.".to_owned(),
    }
}

fn delivery_result_display_text(result: &pioneer_protocol::TaskResult) -> String {
    result
        .data
        .as_ref()
        .and_then(task_value_raw_text)
        .or(result.summary.as_deref())
        .unwrap_or("Task completed.")
        .to_owned()
}

fn task_value_raw_text(value: &pioneer_protocol::TaskValue) -> Option<&str> {
    match value {
        pioneer_protocol::TaskValue::String(text) => Some(text.as_str()),
        pioneer_protocol::TaskValue::Object(values) => values.get("rawText").and_then(|value| {
            if let pioneer_protocol::TaskValue::String(text) = value {
                Some(text.as_str())
            } else {
                None
            }
        }),
        _ => None,
    }
}

fn validate_webhook_url(url: &str) -> Result<()> {
    let parsed = reqwest::Url::parse(url)?;
    if parsed.scheme() != "https" {
        bail!("webhook URL must use https");
    }
    let Some(host) = parsed.host_str() else {
        bail!("webhook URL must include a host");
    };
    let normalized = host.trim_matches(['[', ']']).to_ascii_lowercase();
    if normalized == "localhost" || normalized.ends_with(".localhost") {
        bail!("webhook URL targets localhost");
    }
    if let Ok(ip) = normalized.parse::<IpAddr>()
        && is_private_ip(ip)
    {
        bail!("webhook URL targets a private network");
    }
    Ok(())
}

fn is_private_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            ip.is_private()
                || ip.is_loopback()
                || ip.is_link_local()
                || ip == Ipv4Addr::UNSPECIFIED
                || ip.octets()[0] == 100 && (64..=127).contains(&ip.octets()[1])
        }
        IpAddr::V6(ip) => {
            ip.is_loopback()
                || ip.is_unspecified()
                || matches!(ip.segments()[0] & 0xfe00, 0xfc00)
                || matches!(ip.segments()[0] & 0xffc0, 0xfe80)
                || ip == Ipv6Addr::LOCALHOST
        }
    }
}

#[cfg(test)]
mod recovery_failure_tests {
    #[test]
    fn revision_failure_delivery_uses_public_detail_and_replays_the_legacy_turn() {
        use pioneer_protocol::{
            TASK_REVISION_RETRY_REQUIRED, TaskError, TaskErrorClass, TaskRevisionRetryBlocker,
        };

        for (code, allows_restart) in [
            (TASK_REVISION_RETRY_REQUIRED, true),
            (TaskRevisionRetryBlocker::MissingBinding.code(), false),
        ] {
            let error = TaskError {
                code: code.to_owned(),
                message: "private response /secret".to_owned(),
                class: TaskErrorClass::Internal,
                details: None,
                failed_run_id: None,
                recovery_diagnostic: None,
            };
            let message = super::task_delivery_failure_message(&error);
            assert_eq!(
                message,
                crate::task_projection::project_error(&error).error.message
            );
            assert_eq!(message.contains("task_resume"), allows_restart);
            assert!(!message.contains("/secret"));
            for saved in [message.as_str(), "Scheduled task failed."] {
                assert!(super::matches_saved_task_delivery_failure(
                    &error,
                    &message,
                    Some(saved)
                ));
            }
            for saved in [
                None,
                Some("Scheduled task could not start."),
                Some(error.message.as_str()),
            ] {
                assert!(!super::matches_saved_task_delivery_failure(
                    &error, &message, saved
                ));
            }
        }
    }

    #[test]
    fn existing_delivery_turn_uses_typed_recovery_reason_and_keeps_fallback() {
        let mut error = pioneer_protocol::TaskError {
            code: "child_turn_failed".to_owned(),
            message: "private response /secret HTTP 401".to_owned(),
            class: pioneer_protocol::TaskErrorClass::Unknown,
            details: None,
            failed_run_id: None,
            recovery_diagnostic: None,
        };
        assert_eq!(
            super::task_delivery_failure_message(&error),
            "Scheduled task failed."
        );
        let diagnostic = pioneer_protocol::RecoveryDiagnostic {
            last_failure: Some(pioneer_protocol::RecoveryProviderFailure {
                raw_response: None,
                error_reason: None,
                request_id: None,
                class: pioneer_protocol::ProviderFailureClass::AuthOrPermission,
                stage: pioneer_protocol::ProviderFailureStage::Connect,
                transport: pioneer_protocol::ProviderTransportKind::NonStream,
                http_status: Some(403),
                retry_after_ms: None,
            }),
            stop_reason: Some(pioneer_protocol::RecoveryStopReason::AttemptsExhausted),
        };
        error.recovery_diagnostic = Some(diagnostic.clone());
        assert_eq!(
            super::task_delivery_failure_message(&error),
            diagnostic.public_message()
        );
        let public = crate::task_projection::project_error(&error);
        assert_eq!(public.error.message, diagnostic.public_message());
        assert_eq!(public.class, pioneer_protocol::TaskErrorClass::Unknown);
        assert_eq!(
            public.error.code,
            pioneer_protocol::PublicErrorCode::Internal
        );
        assert!(!public.error.retryable);
        assert!(!serde_json::to_string(&public).unwrap().contains("/secret"));
        error.recovery_diagnostic.as_mut().unwrap().stop_reason = None;
        assert_eq!(
            super::task_delivery_failure_message(&error),
            "Scheduled task failed."
        );
        assert!(
            !crate::task_projection::project_error(&error)
                .error
                .message
                .contains("HTTP")
        );
    }
}

#[cfg(test)]
pub(super) mod push_tests;

#[cfg(test)]
mod historical_grant_delivery_tests {
    use super::*;
    use crate::message::tests::task_launch_continuity::{
        historical_task_fixture, historical_task_fixture_with_delivery_target,
    };
    use pioneer_protocol::{TaskDeliveryStatus, TurnItem, TurnItemEventPayload};
    use sea_orm::{
        ActiveModelTrait, ColumnTrait, EntityTrait, IntoActiveModel, PaginatorTrait, QueryFilter,
        Set,
    };

    #[pioneer_postgres_test::postgres_test]
    async fn thread_delivery_result_and_confirmation_rollback_and_replay_together_on_origin() {
        check_thread_delivery_rollback_and_replay("continuity-root").await;
    }

    #[pioneer_postgres_test::postgres_test]
    async fn thread_delivery_result_and_confirmation_rollback_and_replay_together_on_other_thread()
    {
        check_thread_delivery_rollback_and_replay("historical-delivery-target").await;
    }

    async fn check_thread_delivery_rollback_and_replay(destination: &str) {
        use sea_orm::ConnectionTrait;
        let fixture =
            historical_task_fixture_with_delivery_target(TaskDeliveryMode::Thread, destination)
                .await;
        let processor = &fixture.processor;
        let store = &processor.crud_store;
        fixture
            .install_historical_grants(&[&fixture.execution.id])
            .await;
        if destination != "continuity-root" {
            fixture.add_delivery_route().await;
        }
        let pending = fixture.complete().await;
        let pioneer_crud::TaskDeliveryTransitionOutcome::Applied((delivery, attempt)) = processor
            .task_runtime
            .service()
            .start_delivery(&pending.id, now_timestamp_secs())
            .await
            .unwrap()
        else {
            panic!("fixture must own its attempt")
        };
        let target = delivery.target_thread_id.as_deref().unwrap();
        let turn = processor
            .lineage_occurrence_turn_for_delivery(&delivery, target)
            .await
            .unwrap()
            .unwrap_or_else(|| {
                pioneer_crud::canonical_agent_id(
                    'T',
                    &format!("task-delivery-turn\0{}", delivery.id),
                )
            });
        let item = pioneer_protocol::task_delivery_result_item_id(&delivery.id);
        let count = || async {
            store.get_turn_item_events(target, &turn).await.unwrap().map_or(0, |events|
                events.events.iter().filter(|e| matches!(&e.payload,
                    TurnItemEventPayload::ItemCompleted { item: TurnItem::AgentMessage { id, .. }, .. } if id == &item)).count())
        };
        let db = store.database_connection();
        db.execute_unprepared("CREATE FUNCTION reject_thread_confirmation() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected confirmation failure'; END $$;
            CREATE TRIGGER reject_thread_confirmation BEFORE UPDATE OF status ON task_delivery FOR EACH ROW WHEN (NEW.status='delivered') EXECUTE FUNCTION reject_thread_confirmation()").await.unwrap();
        let error = processor
            .execute_task_delivery(delivery.clone(), attempt.clone())
            .await
            .unwrap_err();
        assert!(
            format!("{error:#}").contains("injected confirmation failure"),
            "{error:#}"
        );
        assert_eq!(count().await, 0);
        assert_eq!(
            store
                .get_task_delivery(&delivery.id)
                .await
                .unwrap()
                .unwrap()
                .status,
            TaskDeliveryStatus::Delivering
        );
        db.execute_unprepared("DROP TRIGGER reject_thread_confirmation ON task_delivery")
            .await
            .unwrap();
        let mut restarted = processor.as_ref().clone();
        restarted.thread_manager =
            Arc::new(crate::thread::ThreadManager::new("test-model", "openai"));
        assert!(matches!(
            restarted
                .execute_task_delivery(delivery.clone(), attempt.clone())
                .await
                .unwrap(),
            pioneer_crud::TaskDeliveryTransitionOutcome::Applied(())
        ));
        assert_eq!(count().await, 1);
        assert_eq!(
            store
                .get_task_delivery(&delivery.id)
                .await
                .unwrap()
                .unwrap()
                .status,
            TaskDeliveryStatus::Delivered
        );
        assert!(matches!(
            restarted
                .execute_task_delivery(delivery.clone(), attempt)
                .await
                .unwrap(),
            pioneer_crud::TaskDeliveryTransitionOutcome::Superseded
        ));
        assert_eq!(count().await, 1);
    }

    #[pioneer_postgres_test::postgres_test]
    async fn linked_result_keeps_its_remote_presentation_without_a_local_agent_action() {
        let fixture = historical_task_fixture(TaskDeliveryMode::Thread).await;
        let processor = &fixture.processor;
        fixture
            .install_historical_grants(&[&fixture.execution.id])
            .await;
        let mut delivery = fixture.complete().await;
        delivery.mode = TaskDeliveryMode::LinkedGateway;
        let thread = delivery.target_thread_id.as_deref().unwrap();
        let remote = pioneer_protocol::AgentPresentationSnapshot {
            agent_identity_id: pioneer_protocol::AgentIdentityId::new("AAAAAAAAAAAAAAAAAAAAA")
                .unwrap(),
            agent_execution_id: pioneer_protocol::AgentExecutionId::new("EAAAAAAAAAAAAAAAAAAAA")
                .unwrap(),
            identity_source_kind: pioneer_protocol::AgentIdentitySourceKind::NativeAgent,
            identity_source_revision: 1,
            display_name: "Remote Pioneer".into(),
            nickname: "remote".into(),
            avatar_revision: Some("remote-avatar".into()),
            role_label: None,
        }
        .to_turn_author_snapshot();
        let (id, _) = processor
            .deliver_to_thread(&delivery, Some(remote.clone()), None)
            .await
            .unwrap();
        let (replay, _) = processor
            .deliver_to_thread(&delivery, None, None)
            .await
            .unwrap();
        assert_eq!(id, replay);
        let (_, turn) = processor
            .crud_store
            .get_turn(thread, &id)
            .await
            .unwrap()
            .unwrap();
        assert!(
            turn.author
                .is_none_or(|a| a.actor == pioneer_protocol::PersistedActorRef::System)
        );
        assert_eq!(
            processor
                .timeline_agent_author_for_turn(thread, &id)
                .await
                .unwrap(),
            Some(remote)
        );
    }

    #[pioneer_postgres_test::postgres_test]
    async fn push_notification_only_confirmed_personal_results_enter_queue() {
        for (mode, failed) in [
            (TaskDeliveryMode::UserNotification, false),
            (TaskDeliveryMode::UserNotification, true),
            (TaskDeliveryMode::Thread, false),
        ] {
            let fixture = historical_task_fixture(mode).await;
            fixture
                .install_historical_grants(&[&fixture.execution.id])
                .await;
            let processor = &fixture.processor;
            let db = &processor.crud_store;
            let pending = fixture.finish_delivery(failed).await;
            let origin = Some("https://push.example");
            if let Some(target) = pending.target_user_id.as_deref() {
                super::push_tests::bind_phone(db, target).await;
            }
            let pioneer_crud::TaskDeliveryTransitionOutcome::Applied((delivery, attempt)) =
                processor
                    .task_runtime
                    .service()
                    .start_delivery(&pending.id, now_timestamp_secs())
                    .await
                    .unwrap()
            else {
                panic!("delivery was superseded")
            };
            let due = db.push_deadline(origin).await.unwrap();
            assert!(due.is_none_or(|deadline| deadline > now_timestamp_secs()));
            let _ = processor
                .execute_task_delivery(delivery, attempt)
                .await
                .unwrap();
            let n = now_timestamp_secs() + 1;
            if mode == TaskDeliveryMode::UserNotification {
                assert!(
                    db.push_deadline(origin)
                        .await
                        .unwrap()
                        .is_some_and(|due| due <= n)
                );
                db.push_page(origin, n).await.unwrap();
                let job = db.push_claim(n, false).await.unwrap().unwrap();
                assert_eq!(job.subscription_id, "phone");
                let permit = db
                    .push_permit(&job.claim, origin.unwrap())
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(permit.failed, failed);
                let message = processor
                    .prepare_push_for_test(&job, origin.unwrap())
                    .await
                    .unwrap();
                assert_eq!(
                    message["type"],
                    if failed {
                        "task.failed"
                    } else {
                        "task.completed"
                    }
                );
                assert_eq!(message["data"]["runId"], fixture.run.id);
                assert_eq!(message["data"]["taskId"], fixture.response.task.id);
                if !failed {
                    assert_eq!(message["body"], "saved historical answer");
                }
                assert!(
                    db.push_task_title(&fixture.response.task.id, permit.task_sequence)
                        .await
                        .unwrap()
                        .is_some()
                );
                assert!(db.push_finish(&job.claim, n, n + 2, "retry").await.unwrap());
                let retry = db.push_claim(n + 2, false).await.unwrap().unwrap();
                assert!(
                    !db.push_finish(&job.claim, n + 2, 0, "accepted")
                        .await
                        .unwrap()
                );
                assert!(
                    db.push_finish(&retry.claim, n + 2, 0, "accepted")
                        .await
                        .unwrap()
                );
                assert!(db.push_claim(n, false).await.unwrap().is_none());
                assert!(
                    db.push_deadline(origin)
                        .await
                        .unwrap()
                        .is_some_and(|due| due > n)
                );
            } else {
                assert!(db.push_deadline(None).await.unwrap().is_none());
            }
        }
    }

    #[pioneer_postgres_test::postgres_test]
    async fn historical_result_delivery_and_post_commit_replay_keep_author_receipt_and_originals() {
        for mode in [TaskDeliveryMode::Thread, TaskDeliveryMode::UserNotification] {
            let fixture = historical_task_fixture(mode).await;
            let processor = &fixture.processor;
            let store = &processor.crud_store;
            let db = store.database_connection();
            fixture
                .install_historical_grants(&[&fixture.execution.id])
                .await;
            let actor = store
                .get_task_actor_contract(&fixture.response.task.id)
                .await
                .unwrap()
                .unwrap();
            let original = pioneer_crud::load_agent_execution_grant(&db, &fixture.execution.id)
                .await
                .unwrap()
                .unwrap();
            let author = crate::message::task_agent_executor::exact_agent_execution_author(
                processor,
                &fixture.execution.id,
            )
            .await
            .unwrap();
            let execution_count = pioneer_entity::agent_execution::Entity::find()
                .count(&db)
                .await
                .unwrap();
            let pending = fixture.complete().await;
            assert_eq!(
                store
                    .get_task_run(&fixture.run.id)
                    .await
                    .unwrap()
                    .unwrap()
                    .status,
                TaskRunStatus::Succeeded
            );
            let pioneer_crud::TaskDeliveryTransitionOutcome::Applied((delivery, attempt)) =
                processor
                    .task_runtime
                    .service()
                    .start_delivery(&pending.id, now_timestamp_secs())
                    .await
                    .unwrap()
            else {
                panic!("fixture must own the delivery attempt")
            };
            assert!(delivery.error_snapshot.is_none());
            processor
                .ensure_task_delivery_still_authorized(&delivery)
                .await
                .unwrap();
            // Commit the real destination, deliberately leaving its delivery
            // acknowledgement outstanding as after a Gateway interruption.
            match mode {
                TaskDeliveryMode::Thread => {
                    let (turn_id, _) = processor
                        .deliver_to_thread(&delivery, None, None)
                        .await
                        .unwrap();
                    let (_, turn) = store
                        .get_turn("continuity-root", &turn_id)
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(turn.author.as_ref(), Some(&author));
                    assert_eq!(turn.status, pioneer_protocol::TurnStatus::Completed);
                }
                TaskDeliveryMode::UserNotification => {
                    let notification = processor
                        .deliver_user_notification(&delivery)
                        .await
                        .unwrap();
                    assert_eq!(notification.author.as_ref(), author.agent.as_ref());
                    assert!(notification.delivery_action_receipt_id.is_some());
                }
                _ => unreachable!(),
            }
            let action_id = pioneer_crud::canonical_agent_id(
                'A',
                &format!("task-delivery-action\0{}", delivery.id),
            );
            let receipt = pioneer_crud::load_agent_action_receipt(&db, &action_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                receipt.actor_id.as_deref(),
                Some(fixture.execution.id.as_str())
            );
            assert_eq!(receipt.actor_kind, "agent_execution");
            assert_eq!(receipt.decision, "allowed");
            assert_eq!(
                store
                    .get_task_delivery(&delivery.id)
                    .await
                    .unwrap()
                    .unwrap()
                    .status,
                TaskDeliveryStatus::Delivering
            );
            // Cold thread cache: recovery must read the committed destination
            // and authenticate the old author again before acknowledging it.
            let mut restarted = processor.as_ref().clone();
            restarted.thread_manager =
                Arc::new(crate::thread::ThreadManager::new("test-model", "openai"));
            assert!(matches!(
                restarted
                    .execute_task_delivery(delivery.clone(), attempt)
                    .await
                    .unwrap(),
                pioneer_crud::TaskDeliveryTransitionOutcome::Applied(())
            ));
            let delivered = store
                .get_task_delivery(&delivery.id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(delivered.status, TaskDeliveryStatus::Delivered);
            assert_eq!(delivered.result_snapshot, delivery.result_snapshot);
            assert_eq!(
                pioneer_crud::load_agent_action_receipt(&db, &action_id)
                    .await
                    .unwrap(),
                Some(receipt)
            );
            if let Some(turn_id) = delivered.delivered_turn_id.as_deref() {
                let events = store
                    .get_turn_item_events("continuity-root", turn_id)
                    .await
                    .unwrap()
                    .unwrap();
                let item_id = pioneer_protocol::task_delivery_result_item_id(&delivery.id);
                assert_eq!(events.events.iter().filter(|event| matches!(&event.payload,
                    TurnItemEventPayload::ItemCompleted { item: TurnItem::AgentMessage { id, .. }, .. } if id == &item_id)).count(), 1);
            } else {
                let notification = pioneer_entity::user_notification_outbox::Entity::find()
                    .filter(
                        pioneer_entity::user_notification_outbox::Column::TaskDeliveryId
                            .eq(&delivery.id),
                    )
                    .all(&db)
                    .await
                    .unwrap();
                assert_eq!(notification.len(), 1);
                let payload: pioneer_protocol::TaskUserNotificationDeliveredNotification =
                    serde_json::from_value(notification[0].payload_json.clone()).unwrap();
                assert_eq!(payload.author.as_ref(), author.agent.as_ref());
            }
            assert_eq!(
                store
                    .get_task_actor_contract(&fixture.response.task.id)
                    .await
                    .unwrap(),
                Some(actor)
            );
            assert_eq!(
                pioneer_crud::load_agent_execution_grant(&db, &fixture.execution.id)
                    .await
                    .unwrap(),
                Some(original)
            );
            assert_eq!(
                pioneer_entity::agent_execution::Entity::find()
                    .count(&db)
                    .await
                    .unwrap(),
                execution_count
            );
            fixture.assert_no_provider_requests();
        }
    }

    #[pioneer_postgres_test::postgres_test]
    async fn historical_delivery_still_rejects_corrupt_snapshots_and_revoked_authority() {
        for corruption in ["outer", "nested", "task", "identity", "route"] {
            let destination_thread_id = if corruption == "route" {
                "historical-delivery-target"
            } else {
                "continuity-root"
            };
            let fixture = historical_task_fixture_with_delivery_target(
                TaskDeliveryMode::Thread,
                destination_thread_id,
            )
            .await;
            let processor = &fixture.processor;
            let store = &processor.crud_store;
            let db = store.database_connection();
            fixture
                .install_historical_grants(&[&fixture.execution.id])
                .await;
            let route = if corruption == "route" {
                Some(fixture.add_delivery_route().await)
            } else {
                None
            };
            let pending = fixture.complete().await;
            let pioneer_crud::TaskDeliveryTransitionOutcome::Applied((delivery, attempt)) =
                processor
                    .task_runtime
                    .service()
                    .start_delivery(&pending.id, now_timestamp_secs())
                    .await
                    .unwrap()
            else {
                panic!("fixture must own the delivery attempt")
            };
            if let Some((id, authority, fingerprint, generation)) = route {
                assert!(
                    processor
                        .prepare_task_delivery_agent_action(&delivery, Some(destination_thread_id))
                        .await
                        .unwrap()
                        .is_some(),
                    "historical delivery must pass the active route before revocation"
                );
                assert!(
                    store
                        .revoke_agent_delegation_route(
                            &id,
                            1,
                            generation,
                            &authority,
                            &fingerprint,
                            pioneer_crud::utc_now()
                        )
                        .await
                        .unwrap()
                );
            }
            match corruption {
                "outer" | "nested" => {
                    let row = pioneer_crud::load_agent_execution_grant(&db, &fixture.execution.id)
                        .await
                        .unwrap()
                        .unwrap();
                    let mut value: serde_json::Value =
                        serde_json::from_str(&row.grant_json).unwrap();
                    if corruption == "outer" {
                        value["root_thread_id"] = json!("altered");
                    } else {
                        value["child_launch_grant"]["allowServerDerivedEphemeral"] = json!(true);
                    }
                    let encoded = value.to_string();
                    let mut row = row.into_active_model();
                    if corruption == "nested" {
                        row.grant_fingerprint =
                            Set(pioneer_crud::agent_execution_grant_fingerprint(&encoded).unwrap());
                    }
                    row.grant_json = Set(encoded);
                    row.update(&db).await.unwrap();
                }
                "task" => {
                    let row = pioneer_entity::task_actor_contract::Entity::find_by_id(
                        &fixture.response.task.id,
                    )
                    .one(&db)
                    .await
                    .unwrap()
                    .unwrap();
                    let mut value: serde_json::Value = serde_json::from_str(
                        row.derived_child_launch_grant_json.as_deref().unwrap(),
                    )
                    .unwrap();
                    value["child_launch_grant"]["allowServerDerivedEphemeral"] = json!(true);
                    let mut row = row.into_active_model();
                    row.derived_child_launch_grant_json = Set(Some(value.to_string()));
                    row.update(&db).await.unwrap();
                }
                "identity" => {
                    let row = pioneer_crud::load_agent_identity(&db, "A00000000000000000001")
                        .await
                        .unwrap()
                        .unwrap();
                    let mut row = row.into_active_model();
                    row.status = Set("retired".into());
                    row.retired_at = Set(Some(pioneer_crud::utc_now()));
                    row.update(&db).await.unwrap();
                }
                "route" => {}
                _ => unreachable!(),
            }
            assert!(
                processor
                    .execute_task_delivery(delivery.clone(), attempt)
                    .await
                    .is_err(),
                "{corruption}"
            );
            let action_id = pioneer_crud::canonical_agent_id(
                'A',
                &format!("task-delivery-action\0{}", delivery.id),
            );
            assert!(
                pioneer_crud::load_agent_action(&db, &action_id)
                    .await
                    .unwrap()
                    .is_none()
            );
            let turn_id = pioneer_crud::canonical_agent_id(
                'T',
                &format!("task-delivery-turn\0{}", delivery.id),
            );
            assert!(
                store
                    .get_turn(destination_thread_id, &turn_id)
                    .await
                    .unwrap()
                    .is_none()
            );
            fixture.assert_no_provider_requests();
        }
    }
}
