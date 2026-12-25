use super::{MessageProcessor, now_timestamp_secs};
use anyhow::{Context, ensure};
use pioneer_crud::CanonicalTurnEventPayload as Event;
use pioneer_crud::{CliRuntimePendingRequestStatus, WorkflowScope};
use pioneer_protocol::{
    CLIRuntimePendingRequest, CLIRuntimeRequestKind, CLIRuntimeRequestResolution,
    constants::runtime_ids::WORKFLOW,
};
use pioneer_protocol::{
    ItemCompletedNotification, ItemUpdatedNotification, SystemEventLevel, TurnItem,
};
use serde_json::{Value, json};

impl MessageProcessor {
    // The run snapshot is authoritative. The pending row is a replayable
    // projection shared by the timeline, ancestor threads and both clients.
    pub(crate) async fn publish_workflow_questions(
        &self,
        origin: &pioneer_workflows::Origin,
        scope: &WorkflowScope,
        run_id: &str,
        authority: &Value,
        form: pioneer_workflows::Questionnaire,
    ) -> anyhow::Result<()> {
        let Some(turn) = origin.turn.as_deref() else {
            return Ok(());
        };
        let now = chrono::Utc::now().fixed_offset();
        let previous = self
            .crud_store
            .get_cli_runtime_pending_request(&form.request_id)
            .await?;
        if let Some(old) = &previous {
            ensure!(
                old.runtime_id == WORKFLOW
                    && old.workspace_id == scope.workspace
                    && old.thread_id == origin.thread
                    && old.turn_id.as_deref() == Some(turn)
                    && old.native_turn_id.as_deref() == Some(run_id),
                "binding_changed"
            );
        }
        // A delayed worker must not reopen an already answered message.
        if previous
            .as_ref()
            .is_some_and(|old| old.is_workflow_message() && old.status.is_terminal())
            && !form.questions.is_empty()
        {
            return Ok(());
        }
        let message = form
            .questions
            .first()
            .is_some_and(|q| q["control"] == "message");
        if form.questions.is_empty() {
            let Some(mut record) = previous else {
                return Ok(());
            };
            let answer = form.answer.filter(|_| record.is_workflow_message());
            let status = if answer.is_some() {
                CliRuntimePendingRequestStatus::Answered
            } else {
                CliRuntimePendingRequestStatus::Resolved
            };
            let resolution = CLIRuntimeRequestResolution::Answered { response: answer };
            if record.status == CliRuntimePendingRequestStatus::Pending {
                record = self
                    .crud_store
                    .resolve_cli_runtime_pending_request(
                        pioneer_crud::ResolveCliRuntimePendingRequest {
                            request_id: form.request_id,
                            status,
                            response_json: Some(serde_json::to_string(&resolution)?),
                            updated_at: now,
                            resolved_at: now,
                        },
                    )
                    .await?
                    .context("missing workflow request")?;
            }
            self.emit_cli_runtime_request_resolved(
                record,
                CLIRuntimeRequestResolution::Answered { response: None },
            )
            .await;
            return Ok(());
        }
        let context = crate::authorization::ExecutionAuthorizationContext::from_persisted_json(
            authority.as_str().context("missing authority")?,
        )?;
        ensure!(
            context.root_thread_id() == scope.root
                && context.workspace_id() == scope.workspace
                && context.initiating_principal_id().as_str() == scope.owner,
            "binding_changed"
        );
        self.revalidate_post_turn_execution_authorization(
            &scope.workspace,
            &origin.thread,
            turn,
            Some(&scope.owner),
            crate::authorization::ResourceAction::AgentRequestObserve,
        )
        .await?;
        // Unrelated progress in another branch must not restart editing,
        // reset a validation error or clear an in-flight response.
        if let Some(old) = previous.as_ref()
            && old.status == CliRuntimePendingRequestStatus::Pending
            && let Ok(payload) = serde_json::from_str::<CLIRuntimePendingRequest>(&old.payload_json)
            && payload.payload.as_ref().is_some_and(|data| {
                data["sequence"].as_i64().is_some_and(|seq| {
                    (message && seq > form.sequence)
                        || (seq < form.sequence
                            && data["questions"].as_array() == Some(&form.questions))
                })
            })
        {
            return Ok(());
        }
        let binding = pioneer_crud::CliRuntimeRequestAuthorizationBinding {
            initiating_principal_id: scope.owner.clone(),
            initiating_session_id: context.initiating_session_id().to_string(),
            initiating_session_generation: 0,
            authorization_context_fingerprint: context.authorization_fingerprint()?,
        };
        let mut data = json!({"runId":run_id,"sequence":form.sequence,"questions":form.questions});
        if message {
            let question = &data["questions"][0];
            let body = [
                question["question"].as_str(),
                question["description"].as_str(),
            ]
            .into_iter()
            .flatten()
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join("\n\n");
            data["markdown"] = json!(super::markdown::parse_markdown_document(&body));
            data["owner"] = json!(scope.owner);
        }
        let payload = CLIRuntimePendingRequest {
            kind: CLIRuntimeRequestKind::UserInput,
            title: Some("Workflow".into()),
            message: None,
            native_request_id: Some(form.request_id.clone()),
            payload: Some(data),
        };
        let producer = self
            .pending_delivery_order
            .opened(&form.request_id)
            .context("workflow delivery unavailable")?;
        let request = pioneer_crud::NewCliRuntimePendingRequest {
            request_id: form.request_id,
            runtime_id: WORKFLOW.into(),
            runtime_kind: "workflow".into(),
            workspace_id: scope.workspace.clone(),
            thread_id: origin.thread.clone(),
            turn_id: Some(turn.into()),
            native_thread_id: Some(scope.root.clone()),
            native_turn_id: Some(run_id.into()),
            native_item_id: None,
            request_kind: if message {
                "workflow_message"
            } else {
                "workflow_questionnaire"
            }
            .into(),
            payload_json: serde_json::to_string(&payload)?,
            created_at: previous.as_ref().map_or(now, |old| old.created_at),
            updated_at: now,
        };
        let record = self
            .crud_store
            .open_cli_runtime_pending_request_with_authorization(
                request,
                binding,
                context
                    .human_interaction_budget()
                    .max_pending_requests_per_execution,
            )
            .await?;
        producer
            .run(self.emit_cli_runtime_request_opened(record))
            .await;
        Ok(())
    }

    pub(super) async fn answer_workflow_question(
        &self,
        pending: &pioneer_crud::CliRuntimePendingRequestRecord,
        principal: &str,
        response: &Value,
    ) -> anyhow::Result<()> {
        let binding = pending
            .authorization_binding
            .as_ref()
            .context("access_denied")?;
        let turn = pending.turn_id.as_deref().context("access_denied")?;
        ensure!(
            (pending.request_kind == "workflow_questionnaire" || pending.is_workflow_message())
                && pending.is_workflow_message() == (response["decision"] == "message")
                && binding.initiating_principal_id == principal,
            "access_denied"
        );
        let context = self.load_turn_execution_authorization_context(turn).await?;
        ensure!(
            context.authorization_fingerprint()? == binding.authorization_context_fingerprint,
            "access_denied"
        );
        self.revalidate_post_turn_execution_authorization(
            &pending.workspace_id,
            &pending.thread_id,
            turn,
            Some(principal),
            crate::authorization::ResourceAction::AgentRequestRespond,
        )
        .await?;
        let scope = WorkflowScope {
            workspace: pending.workspace_id.clone(),
            root: context.root_thread_id().to_owned(),
            owner: principal.to_owned(),
        };
        let mut response = response.clone();
        if pending.is_workflow_message() {
            // Validate the version actually delivered before reading files.
            // The engine compares again under the run CAS in case an update
            // wins during the artifact checks or has not been projected yet.
            let payload: CLIRuntimePendingRequest = serde_json::from_str(&pending.payload_json)?;
            let question =
                &payload.payload.as_ref().context("invalid_resume_data")?["questions"][0];
            ensure!(
                question["id"] == response["suspensionId"],
                "suspension_not_found"
            );
            ensure!(
                question["messageVersion"] == response["messageVersion"],
                "message_version_conflict"
            );
            let files = response["attachments"]
                .as_array_mut()
                .context("invalid_resume_data")?;
            ensure!(files.len() <= 32, "invalid_resume_data");
            if !files.is_empty() {
                use crate::authorization::{
                    AuthorizationResolver, AuthorizationService, ProofResolution, ResourceAction,
                };
                let action = ResourceAction::ArtifactRead;
                let current = self
                    .revalidate_post_turn_execution_authorization(
                        &scope.workspace,
                        &pending.thread_id,
                        turn,
                        Some(principal),
                        action,
                    )
                    .await?;
                let gate = AuthorizationService::new().authorize_action(
                    current.principal()?.kind,
                    current.principal()?.role_key.as_ref(),
                    action,
                );
                let resolver = AuthorizationResolver::new(self.crud_store.as_ref().clone());
                for file in files {
                    let id = file["artifactId"].as_str().context("invalid_resume_data")?;
                    let version = file["versionId"].as_str().context("invalid_resume_data")?;
                    let proof = resolver
                        .authorize_artifact(
                            current.principal()?,
                            &gate,
                            action,
                            id,
                            Some(&scope.workspace),
                            Some(&scope.root),
                        )
                        .await?;
                    ensure!(
                        matches!(proof, ProofResolution::Authorized(_)),
                        "access_denied"
                    );
                    let snapshot = self
                        .artifact_service
                        .exact_content_snapshot(&scope.workspace, id, version)
                        .await?;
                    *file = json!({"artifactId":id,"versionId":version,"displayName":snapshot.artifact().display_name});
                }
            }
        }
        pioneer_workflows::respond_to_questionnaire(
            &self.crud_store,
            &scope,
            pending.native_turn_id.as_deref().context("access_denied")?,
            &pending.thread_id,
            turn,
            &pending.request_id,
            &response,
        )
        .await
    }
}

impl MessageProcessor {
    pub(crate) async fn validate_trigger_grants(
        &self,
        context: &crate::authorization::ExecutionAuthorizationContext,
        read: bool,
        sources: Option<&pioneer_protocol::TaskDependencyTriggerPolicy>,
    ) -> anyhow::Result<bool> {
        use crate::authorization::ResourceAction;
        let generation = self.current_authorization_revision().await?;
        for action in [
            Some(ResourceAction::TaskScheduleManage),
            Some(ResourceAction::TaskCreate),
            read.then_some(ResourceAction::TaskRead),
        ]
        .into_iter()
        .flatten()
        {
            let current = match self
                .execution_leases
                .revalidate_context(&self.crud_store, context, action, generation)
                .await
            {
                Ok(auth) => auth,
                Err(e) if super::tasks::subscription_authority_storage_failure(&e) => {
                    return Err(e);
                }
                Err(_) => return Ok(false),
            };
            if action == ResourceAction::TaskRead
                && let Some(policy) = sources
            {
                let principal = match current.initiating_principal(&self.crud_store).await {
                    Ok(principal) => principal,
                    Err(e) if super::tasks::subscription_authority_storage_failure(&e) => {
                        return Err(e);
                    }
                    Err(_) => return Ok(false),
                };
                return self
                    .authorize_task_subscription_sources(
                        &principal,
                        context.workspace_id(),
                        context.root_thread_id(),
                        policy,
                    )
                    .await;
            }
        }
        Ok(true)
    }
    pub(crate) async fn validate_workflow_schedule(
        &self,
        context: &crate::authorization::ExecutionAuthorizationContext,
    ) -> anyhow::Result<()> {
        self.execution_leases
            .revalidate_context(
                &self.crud_store,
                context,
                crate::authorization::ResourceAction::TaskScheduleManage,
                self.current_authorization_revision().await?,
            )
            .await?;
        Ok(())
    }

    // Keep the same identity across restarts and terminal turn transitions.
    // Only the public summary may enter the shared timeline.
    pub(crate) async fn publish_workflow_card(
        &self,
        thread: &str,
        turn: &str,
        workspace: &str,
        id: &str,
        card: Value,
        initial: bool,
    ) -> anyhow::Result<()> {
        let key = format!("workflow:{id}");
        let (code, sequence) = if card["kind"] == "run" {
            ("workflow_run", "sequence")
        } else {
            ("workflow_created", "revision")
        };
        let version = card[sequence].as_i64();
        // Keep upstream error text and the card's user-supplied fields out of logs.
        let report = |stage: &'static str| {
            tracing::warn!(
                stage,
                kind = code,
                version,
                "Workflow card publication failed"
            );
        };
        let previous = self
            .crud_store
            .get_turn_item(turn, &key)
            .await
            .inspect_err(|_| report("read"))?;
        if let Some(TurnItem::SystemEvent {
            details: Some(last),
            ..
        }) = &previous
            && (last[sequence].as_i64() > version
                || (last[sequence].as_i64() == version
                    && (code == "workflow_run" || last["schedules"] == card["schedules"])))
        {
            return Ok(());
        }
        let title = card["title"].as_str().unwrap_or_default();
        let message = if code == "workflow_run" {
            format!(
                "{} · {} · {}/{}",
                title,
                card["status"].as_str().unwrap_or_default(),
                card["completed"],
                card["total"]
            )
        } else {
            format!("{} · v{}", title, card["revision"])
        };
        let item = TurnItem::SystemEvent {
            id: key,
            level: SystemEventLevel::Info,
            message,
            code: Some(code.into()),
            details: Some(card),
        };
        // A preceding card may already be durable while the Turn projector
        // is still catching up. Keep the event kind stable across replays.
        let event = if initial && previous.is_none() {
            Event::ItemCompleted(ItemCompletedNotification {
                workspace_id: workspace.into(),
                thread_id: thread.to_owned(),
                turn_id: turn.to_owned(),
                item,
            })
        } else {
            Event::ItemUpdated(ItemUpdatedNotification {
                workspace_id: workspace.into(),
                thread_id: thread.to_owned(),
                turn_id: turn.to_owned(),
                item,
            })
        };
        self.crud_store
            .materialize_workflow_card(event, now_timestamp_secs())
            .await
            .inspect_err(|_| report("append"))?;
        self.kick_native_turn_event_deliveries();
        Ok(())
    }
}

impl MessageProcessor {
    pub(super) async fn workflow_get(
        &self,
        context: &super::RequestContext,
        proof: &crate::authorization::AuthorizedThread,
        request_id: pioneer_protocol::RequestId,
        params: pioneer_protocol::WorkflowGetParams,
    ) {
        use crate::authorization::AuthorizationExternalError;
        let connection = context.connection_id();
        // Only the authenticated author's scope is addressable, even when
        // someone else can see the same card in a shared thread.
        let scope = WorkflowScope {
            workspace: proof.workspace_id().to_owned(),
            root: proof.collaboration_root_thread_id().to_owned(),
            owner: context.principal().principal_id.to_string(),
        };
        if params.thread_id != proof.thread_id() || params.workspace_id != scope.workspace {
            self.send_error(
                connection,
                AuthorizationExternalError::NotFound.response(request_id),
            )
            .await;
            return;
        }
        let Ok(snapshot) = pioneer_workflows::workflow_snapshot(
            &self.crud_store,
            &scope,
            &params.workflow_id,
            params.revision,
        )
        .await
        else {
            self.send_error(
                connection,
                AuthorizationExternalError::NotFound.response(request_id),
            )
            .await;
            return;
        };
        match super::JsonRpcResponse::from_result(request_id.clone(), &snapshot) {
            Ok(response) => {
                if let Err(error) = self.send_json(connection, &response).await {
                    tracing::warn!(%error, "failed to send workflow snapshot");
                }
            }
            Err(_) => {
                self.send_error(
                    connection,
                    AuthorizationExternalError::Unavailable.response(request_id),
                )
                .await
            }
        }
    }
}
