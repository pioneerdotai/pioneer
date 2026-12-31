use super::{
    MessageProcessor, agent_runtime::TurnFailureRecoveryKind, artifact_finalization_diagnostics,
};
use anyhow::{Context, Result};
use async_trait::async_trait;
use pioneer_agent::{
    SkillContinuationAuthorizationContext, TurnFinalizationContext, TurnFinalizationDecision,
    TurnFinalizationProvider, TurnToolContext, TurnToolMaterialization, TurnToolProvider,
};
use pioneer_artifacts::{
    ARTIFACT_CREATE_TOOL, ARTIFACT_PREPARE_TOOL, ARTIFACT_READ_TOOL, ARTIFACT_REGISTER_TOOL,
    ArtifactReadToolParams, ArtifactToolContext, ArtifactToolHandler, ArtifactToolNotification,
    ArtifactToolNotificationSink, ArtifactToolState, artifact_tool_specs,
};
use pioneer_observability::{
    closing::{Closing, Fact, Loss, Phase},
    live::WaitKind,
};
use pioneer_tools::{
    ToolError, ToolExtensionBundle, ToolHandler, ToolInvocation, ToolOutput, ToolPayload,
};
use std::sync::{Arc, Weak};
use tracing::warn;

pub(super) struct ArtifactClosing {
    correlation: pioneer_observability::scenario::Correlation,
    wait: Option<Closing>,
}

pub(super) struct GatewayCuaImageSink(pub Weak<MessageProcessor>);
impl std::fmt::Debug for GatewayCuaImageSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("GatewayCuaImageSink")
    }
}

#[async_trait]
impl pioneer_tools::handlers::computer_use::ComputerUseImageSink for GatewayCuaImageSink {
    async fn admit(
        &self,
        owner: &str,
        call_id: &str,
        index: usize,
        bytes: Vec<u8>,
        mime: &str,
        cancellation: tokio_util::sync::CancellationToken,
    ) -> Result<pioneer_provider::MessageAttachment, ToolError> {
        use pioneer_artifacts::{ArtifactBindingTarget, IngestArtifactBytesRequest};
        use pioneer_protocol::{
            ArtifactBindingDirection, ArtifactBindingKind, ArtifactCreatedByKind, ArtifactKind,
            ArtifactRole,
        };
        use sha2::{Digest, Sha256};
        let processor = self
            .0
            .upgrade()
            .ok_or_else(|| ToolError::execution_failed("CUA artifact service unavailable"))?;
        let (thread_id, workspace_id) = processor
            .crud_store
            .get_turn_location(owner)
            .await
            .map_err(|_| ToolError::execution_failed("CUA artifact turn lookup failed"))?
            .ok_or_else(|| ToolError::execution_failed("CUA artifact turn missing"))?;
        let mut generation = None;
        for action in [
            crate::authorization::ResourceAction::ArtifactCreateThread,
            crate::authorization::ResourceAction::ArtifactBindThread,
            crate::authorization::ResourceAction::ArtifactRead,
        ] {
            let authorized = processor
                .revalidate_tool_execution_authorization(
                    &workspace_id,
                    &thread_id,
                    owner,
                    None,
                    action,
                )
                .await
                .map_err(|_| {
                    ToolError::execution_failed(
                        "CUA artifact authorization denied; do not replay operation",
                    )
                })?;
            let current = authorized.validated_policy_generation();
            if generation.is_some_and(|previous| previous != current) {
                return Err(ToolError::execution_failed(
                    "CUA artifact authorization changed",
                ));
            }
            generation = Some(current);
        }
        // A CLI process generation may reuse a JSON-RPC request ID. Never let
        // same owner/call/part identity return different capture bytes from an
        // earlier generation's idempotent ArtifactService admission.
        let capture_digest = hex::encode(Sha256::digest(&bytes));
        let summary = processor
            .artifact_service
            .ingest_tool_bytes(
                IngestArtifactBytesRequest {
                    workspace_id: workspace_id.clone(),
                    primary_thread_id: Some(thread_id.clone()),
                    bytes,
                    display_name: "Computer capture".into(),
                    kind: ArtifactKind::Image,
                    mime_type: Some(mime.into()),
                    created_by_kind: ArtifactCreatedByKind::Tool,
                    created_by_actor_id: Some("cua_capture".into()),
                    binding: Some(ArtifactBindingTarget {
                        thread_id: Some(thread_id.clone()),
                        turn_id: Some(owner.into()),
                        message_id: None,
                        turn_item_id: None,
                        tool_call_id: Some(call_id.into()),
                        task_id: None,
                        task_run_id: None,
                        binding_kind: ArtifactBindingKind::ToolOutput,
                        direction: ArtifactBindingDirection::Output,
                        role: Some(ArtifactRole::Tool),
                        item_index: Some(index as i64),
                    }),
                    metadata: Default::default(),
                },
                hex::encode(Sha256::digest(
                    serde_json::to_vec(&serde_json::json!([
                        "cua_capture",
                        workspace_id,
                        thread_id,
                        owner,
                        call_id,
                        index,
                        mime,
                        capture_digest
                    ]))
                    .expect("CUA identity serializes"),
                )),
                generation.expect("artifact authorization actions"),
                cancellation.clone(),
            )
            .await
            .map_err(|_| {
                ToolError::execution_failed(
                    "CUA artifact admission failed; do not replay operation",
                )
            })?;
        processor
            .revalidate_tool_execution_authorization(
                &workspace_id,
                &thread_id,
                owner,
                None,
                crate::authorization::ResourceAction::ArtifactRead,
            )
            .await
            .map_err(|_| ToolError::execution_failed("CUA artifact read authorization changed"))?;
        if cancellation.is_cancelled() {
            return Err(ToolError::execution_failed(
                "CUA image admission cancelled; do not replay operation",
            ));
        }
        // Retain an artifact-backed original-byte path instead of duplicating
        // base64 in canonical history. CLI ignores this local representation and
        // performs its own bounded read using the exact artifact identity.
        let resolved = processor
            .artifact_service
            .resolve_provider_attachment(
                &workspace_id,
                &summary.artifact.artifact_id,
                summary.artifact.version_id.as_deref(),
            )
            .await
            .map_err(|_| {
                ToolError::execution_failed(
                    "CUA artifact resolution failed; do not replay operation",
                )
            })?;
        Ok(resolved.attachment)
    }
}

pub(crate) struct GatewayArtifactToolProvider {
    processor: Weak<MessageProcessor>,
}

pub(crate) struct GatewayArtifactFinalizationProvider {
    processor: Weak<MessageProcessor>,
}

impl GatewayArtifactToolProvider {
    pub(crate) fn new(processor: Weak<MessageProcessor>) -> Self {
        Self { processor }
    }

    fn processor(&self) -> Result<Arc<MessageProcessor>, String> {
        self.processor
            .upgrade()
            .ok_or_else(|| "message processor is no longer available".to_owned())
    }
}

impl GatewayArtifactFinalizationProvider {
    pub(crate) fn new(processor: Weak<MessageProcessor>) -> Self {
        Self { processor }
    }

    fn processor(&self) -> Result<Arc<MessageProcessor>, String> {
        self.processor
            .upgrade()
            .ok_or_else(|| "message processor is no longer available".to_owned())
    }
}

#[async_trait]
impl TurnToolProvider for GatewayArtifactToolProvider {
    async fn authorize_skill_invocation(
        &self,
        context: TurnToolContext,
        skill_id: pioneer_protocol::SkillId,
    ) -> Result<(), String> {
        let processor = self.processor()?;
        if !processor
            .crud_store
            .plugin_turn_child_available(
                &context.turn_id,
                "skill",
                skill_id.as_str(),
                &context.workspace_id,
            )
            .await
            .map_err(|_| "skill ownership unavailable".to_owned())?
        {
            return Err("plugin selection is unavailable for this turn".into());
        }
        Ok(())
    }
    async fn materialize_turn_tools(
        &self,
        context: TurnToolContext,
        skills: &[pioneer_protocol::TurnSkillBinding],
    ) -> Result<TurnToolMaterialization, String> {
        let processor = self.processor()?;
        let can_read = processor
            .revalidate_tool_execution_authorization(
                context.workspace_id.as_str(),
                context.thread_id.as_str(),
                context.turn_id.as_str(),
                None,
                crate::authorization::ResourceAction::ArtifactRead,
            )
            .await
            .is_ok();
        let can_prepare = processor
            .revalidate_tool_execution_authorization(
                context.workspace_id.as_str(),
                context.thread_id.as_str(),
                context.turn_id.as_str(),
                None,
                crate::authorization::ResourceAction::ArtifactCreateThread,
            )
            .await
            .is_ok();
        let can_register = processor
            .revalidate_tool_execution_authorization(
                context.workspace_id.as_str(),
                context.thread_id.as_str(),
                context.turn_id.as_str(),
                None,
                crate::authorization::ResourceAction::ArtifactBindThread,
            )
            .await
            .is_ok();
        let artifact_state = processor
            .artifact_tool_state_for_turn(context.turn_id.as_str())
            .await;
        let agent_tool_context = context.clone();
        let context_for_results = context.clone();
        let artifact_context = ArtifactToolContext {
            workspace_id: context.workspace_id,
            thread_id: context.thread_id,
            turn_id: context.turn_id,
        };
        let artifact_handler = Arc::new(GatewayAuthorizedArtifactToolHandler {
            processor: processor.clone(),
            context: artifact_context.clone(),
            inner: Arc::new(ArtifactToolHandler::new(
                processor.artifact_service.clone(),
                artifact_context,
                artifact_state,
                Arc::new(GatewayArtifactToolNotificationSink {
                    processor: processor.clone(),
                }),
            )),
        });

        let mut bundle = ToolExtensionBundle::default();
        for configured in artifact_tool_specs() {
            let name = configured.spec.name.clone();
            let allowed = match name.as_str() {
                ARTIFACT_READ_TOOL => can_read,
                ARTIFACT_CREATE_TOOL => can_prepare && can_register,
                ARTIFACT_PREPARE_TOOL => can_prepare,
                ARTIFACT_REGISTER_TOOL => can_register,
                _ => false,
            };
            if !allowed {
                continue;
            }
            bundle.specs.push(configured);
            bundle.handlers.push((name, artifact_handler.clone()));
        }

        let agent_actions = processor
            .materialize_agent_action_tools(agent_tool_context)
            .await?;
        let mut bundles = (!bundle.specs.is_empty())
            .then_some(bundle)
            .into_iter()
            .collect::<Vec<_>>();
        bundles.extend(agent_actions.bundles);
        if super::apps::tools::selected(skills) {
            bundles.extend(processor.apps_tools(context_for_results.clone()).await);
        }
        bundles.push(processor.html_tools(context_for_results.clone()));
        bundles.push(
            processor
                .shared_tools(context_for_results.clone(), false)
                .await,
        );
        // Hidden registration is a discoverable capability. Do not advertise
        // readers to a native execution that cannot read its source capsule.
        if processor
            .thread_read_authority(&context_for_results)
            .await
            .is_ok()
        {
            bundles.push(processor.thread_read_tools(context_for_results.clone()));
            bundles.push(processor.thread_search_tools(context_for_results.clone()));
            bundles.push(processor.thread_result_tools(context_for_results));
        }

        Ok(TurnToolMaterialization {
            bundles,
            diagnostics: agent_actions.diagnostics,
            initiating_thread_id: agent_actions.initiating_thread_id,
        })
    }

    async fn authorize_skill_continuation(
        &self,
        context: SkillContinuationAuthorizationContext,
    ) -> Result<(), String> {
        let processor = self.processor()?;
        if let Err(error) = processor
            .authorize_persisted_turn_skill_continuation(
                context.workspace_id.as_str(),
                context.thread_id.as_str(),
                context.turn_id.as_str(),
                &context.skill_id,
                context.fingerprint.as_str(),
            )
            .await
        {
            warn!(
                workspace_id = context.workspace_id,
                thread_id = context.thread_id,
                turn_id = context.turn_id,
                skill_id = %context.skill_id,
                error = %format!("{error:#}"),
                "skill continuation authorization failed"
            );
            return Err("skill is no longer authorized for this turn".to_owned());
        }
        Ok(())
    }
}

impl MessageProcessor {
    pub(super) fn shared_artifact_handler(
        self: &Arc<Self>,
        context: ArtifactToolContext,
        program: bool,
    ) -> Arc<dyn ToolHandler> {
        let handler = ArtifactToolHandler::new(
            self.artifact_service.clone(),
            context.clone(),
            Arc::new(ArtifactToolState::default()),
            Arc::new(GatewayArtifactToolNotificationSink {
                processor: self.clone(),
            }),
        );
        if program {
            return Arc::new(handler.for_program());
        }
        Arc::new(GatewayAuthorizedArtifactToolHandler {
            processor: self.clone(),
            context,
            inner: Arc::new(handler),
        })
    }
}

struct GatewayAuthorizedArtifactToolHandler {
    processor: Arc<MessageProcessor>,
    context: ArtifactToolContext,
    inner: Arc<ArtifactToolHandler>,
}

#[async_trait]
impl ToolHandler for GatewayAuthorizedArtifactToolHandler {
    async fn handle(
        &self,
        invocation: ToolInvocation,
        trace: pioneer_tools::ToolEventTrace,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        let artifact_action = match invocation.tool_name.as_str() {
            ARTIFACT_READ_TOOL => crate::authorization::ResourceAction::ArtifactRead,
            ARTIFACT_PREPARE_TOOL => crate::authorization::ResourceAction::ArtifactCreateThread,
            ARTIFACT_CREATE_TOOL | ARTIFACT_REGISTER_TOOL => {
                crate::authorization::ResourceAction::ArtifactBindThread
            }
            _ => return self.inner.handle(invocation, trace).await,
        };
        let current = self
            .processor
            .revalidate_tool_execution_authorization(
                self.context.workspace_id.as_str(),
                self.context.thread_id.as_str(),
                self.context.turn_id.as_str(),
                None,
                artifact_action,
            )
            .await
            .map_err(|_| artifact_tool_authorization_error())?;

        crate::authorization::record_tool_decision(
            artifact_action,
            "artifact",
            current
                .authorization()
                .map_err(|_| artifact_tool_authorization_error())?
                .decision(),
        );

        if invocation.tool_name == ARTIFACT_CREATE_TOOL {
            let grant = self
                .processor
                .revalidate_tool_execution_authorization(
                    &self.context.workspace_id,
                    &self.context.thread_id,
                    &self.context.turn_id,
                    None,
                    crate::authorization::ResourceAction::ArtifactCreateThread,
                )
                .await
                .map_err(|_| artifact_tool_authorization_error())?;
            if grant.validated_policy_generation() != current.validated_policy_generation() {
                return Err(artifact_tool_authorization_error());
            }
        }
        if invocation.tool_name == ARTIFACT_READ_TOOL {
            let artifact_id = artifact_read_id(&invocation)?;
            let action_gate = crate::authorization::AuthorizationService::new().authorize_action(
                current
                    .principal()
                    .map_err(|_| artifact_tool_authorization_error())?
                    .kind,
                current
                    .principal()
                    .map_err(|_| artifact_tool_authorization_error())?
                    .role_key
                    .as_ref(),
                crate::authorization::ResourceAction::ArtifactRead,
            );
            match crate::authorization::AuthorizationResolver::new(
                self.processor.crud_store.as_ref().clone(),
            )
            .authorize_artifact(
                current
                    .principal()
                    .map_err(|_| artifact_tool_authorization_error())?,
                &action_gate,
                crate::authorization::ResourceAction::ArtifactRead,
                artifact_id.as_str(),
                Some(
                    current
                        .authorization()
                        .map_err(|_| artifact_tool_authorization_error())?
                        .workspace_id(),
                ),
                Some(
                    current
                        .authorization()
                        .map_err(|_| artifact_tool_authorization_error())?
                        .thread_id(),
                ),
            )
            .await
            {
                Ok(crate::authorization::ProofResolution::Authorized(proof)) => {
                    crate::authorization::record_tool_decision(
                        crate::authorization::ResourceAction::ArtifactRead,
                        "artifact",
                        proof.decision(),
                    );
                }
                Ok(crate::authorization::ProofResolution::Denied(decision)) => {
                    crate::authorization::record_tool_decision(
                        crate::authorization::ResourceAction::ArtifactRead,
                        "artifact",
                        &decision,
                    );
                    return Err(artifact_tool_authorization_error());
                }
                Err(_) => {
                    crate::authorization::record_authorization_unavailable(
                        crate::authorization::ResourceAction::ArtifactRead.safe_name(),
                        "artifact",
                        "tool",
                    );
                    return Err(artifact_tool_authorization_error());
                }
            }
        }

        self.inner.handle(invocation, trace).await
    }
}

fn artifact_read_id(invocation: &ToolInvocation) -> Result<String, ToolError> {
    let ToolPayload::Function { arguments } = &invocation.payload else {
        return Err(ToolError::invalid_arguments(
            "artifact_read requires function arguments",
        ));
    };
    let params: ArtifactReadToolParams = serde_json::from_value(arguments.clone())
        .map_err(|_| ToolError::invalid_arguments("artifact_read arguments are invalid"))?;
    let artifact_id = params.artifact_id.trim();
    if artifact_id.is_empty() {
        return Err(ToolError::invalid_arguments("artifactId must not be empty"));
    }
    Ok(artifact_id.to_owned())
}

fn artifact_tool_authorization_error() -> ToolError {
    ToolError::execution_failed("artifact is unavailable for the current execution")
}

#[async_trait]
impl TurnFinalizationProvider for GatewayArtifactFinalizationProvider {
    async fn check_turn_finalization(
        &self,
        context: TurnFinalizationContext,
    ) -> Result<TurnFinalizationDecision, String> {
        let processor = self.processor()?;
        Ok(processor
            .artifact_finalization_decision(
                context.thread_id.as_str(),
                context.turn_id.as_str(),
                context.final_text.as_str(),
            )
            .await)
    }
}

struct GatewayArtifactToolNotificationSink {
    processor: Arc<MessageProcessor>,
}

#[async_trait]
impl ArtifactToolNotificationSink for GatewayArtifactToolNotificationSink {
    async fn send(&self, thread_id: &str, notification: ArtifactToolNotification) {
        let event_name = notification.event_name();
        match notification {
            ArtifactToolNotification::ArtifactCreated(payload) => {
                self.processor
                    .send_notification_to_thread_subscribers(thread_id, event_name, &payload)
                    .await;
            }
            ArtifactToolNotification::ThreadArtifactsChanged(payload) => {
                let workspace_id = payload.workspace_id;
                let source_thread_id = payload.thread_id;
                let artifact_ids = payload.artifact_ids;
                let reason = payload.reason;
                let generated_at = payload.generated_at;
                self.processor
                    .send_thread_artifacts_changed_to_thread_and_ancestors(
                        workspace_id.as_str(),
                        source_thread_id.as_str(),
                        artifact_ids,
                        reason.as_str(),
                        generated_at,
                    )
                    .await;
            }
            ArtifactToolNotification::ArtifactProjectionUpdated(payload) => {
                self.processor
                    .send_notification_to_thread_subscribers(thread_id, event_name, &payload)
                    .await;
            }
        }
    }
}

impl MessageProcessor {
    pub(super) async fn create_artifact_output_environment(
        &self,
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
    ) -> Result<std::collections::BTreeMap<String, String>> {
        let output_dir = pioneer_artifacts::create_artifact_output_dir(
            self.artifact_runtime_home.join("artifacts").as_path(),
            workspace_id,
            thread_id,
            turn_id,
        )
        .await
        .with_context(|| {
            format!(
                "failed to create artifact output directory for thread `{thread_id}` turn `{turn_id}`"
            )
        })?;

        let mut environment = std::collections::BTreeMap::new();
        environment.insert(
            pioneer_artifacts::PIONEER_ARTIFACT_OUTPUT_DIR_ENV.to_owned(),
            output_dir.path.display().to_string(),
        );
        self.artifact_output_dirs
            .lock()
            .await
            .insert(turn_id.to_owned(), output_dir);
        Ok(environment)
    }

    pub(crate) async fn bind_artifact_tool_bridge(self: &Arc<Self>) {
        *self
            .mcp_service
            .inner
            .native_tool_processor
            .write()
            .expect("HTML processor lock") = Arc::downgrade(self);
        self.agent_manager
            .set_turn_execution_providers(
                Some(Arc::new(GatewayArtifactToolProvider::new(Arc::downgrade(
                    self,
                )))),
                Some(Arc::new(GatewayArtifactFinalizationProvider::new(
                    Arc::downgrade(self),
                ))),
            )
            .await;
    }

    pub(crate) async fn artifact_tool_state_for_turn(
        &self,
        turn_id: &str,
    ) -> Arc<ArtifactToolState> {
        let mut states = self.artifact_tool_states.lock().await;
        states
            .entry(turn_id.to_owned())
            .or_insert_with(|| Arc::new(ArtifactToolState::default()))
            .clone()
    }

    pub(super) async fn artifact_finalization_decision(
        &self,
        thread_id: &str,
        turn_id: &str,
        final_text: &str,
    ) -> TurnFinalizationDecision {
        let parent = self.artifact_finalization_parent(turn_id).await;
        let mut gate = Closing::start(Phase::ArtifactCheck, &parent);
        let diagnostics = gate
            .correlation()
            .scope(self.artifact_finalization_diagnostics_for_final_text(turn_id, Some(final_text)))
            .await;
        if diagnostics.is_empty() {
            gate.finish(Fact::Confirmed);
            self.resolve_artifact_wait(turn_id, Fact::Confirmed, gate.correlation())
                .await;
            return TurnFinalizationDecision::Allow;
        }

        let retry_already_used = self
            .artifact_finalization_retry_turns
            .lock()
            .await
            .contains_key(turn_id);
        if let Some(instruction) =
            artifact_finalization_diagnostics::artifact_finalization_retry_instruction(
                diagnostics.as_slice(),
                retry_already_used,
            )
            && self
                .mark_artifact_finalization_retry_used(turn_id, gate.correlation())
                .await
        {
            gate.finish(Fact::Retrying);
            self.log_artifact_finalization_diagnostics(thread_id, turn_id, diagnostics.as_slice());
            return TurnFinalizationDecision::Retry { instruction };
        }

        gate.finish(Fact::Rejected);
        self.resolve_artifact_wait(turn_id, Fact::Rejected, gate.correlation())
            .await;
        self.log_artifact_finalization_diagnostics(thread_id, turn_id, diagnostics.as_slice());
        TurnFinalizationDecision::Fail {
            message: artifact_finalization_diagnostics::artifact_finalization_terminal_error(
                diagnostics.as_slice(),
            ),
        }
    }

    pub(super) async fn artifact_finalization_blocks_completion(
        &self,
        thread_id: &str,
        turn_id: &str,
    ) -> bool {
        let parent = self.artifact_finalization_parent(turn_id).await;
        let mut gate = Closing::start(Phase::ArtifactCheck, &parent);
        let final_text = self
            .turn_final_assistant_texts
            .lock()
            .await
            .get(turn_id)
            .cloned();
        let diagnostics =
            gate.correlation()
                .scope(self.artifact_finalization_diagnostics_for_final_text(
                    turn_id,
                    final_text.as_deref(),
                ))
                .await;
        if diagnostics.is_empty() {
            gate.finish(Fact::Confirmed);
            self.resolve_artifact_wait(turn_id, Fact::Confirmed, gate.correlation())
                .await;
            return false;
        }
        // This gate fails the turn immediately; it is not a deferred wait.
        gate.finish(Fact::Rejected);
        self.resolve_artifact_wait(turn_id, Fact::Rejected, gate.correlation())
            .await;
        self.log_artifact_finalization_diagnostics(thread_id, turn_id, diagnostics.as_slice());
        self.report_turn_failure(
            thread_id.to_owned(),
            turn_id.to_owned(),
            TurnFailureRecoveryKind::ArtifactFinalization,
            artifact_finalization_diagnostics::artifact_finalization_terminal_error(
                diagnostics.as_slice(),
            ),
        )
        .await;
        true
    }

    async fn artifact_finalization_diagnostics_for_final_text(
        &self,
        turn_id: &str,
        final_text: Option<&str>,
    ) -> Vec<artifact_finalization_diagnostics::ArtifactFinalizationDiagnostic> {
        let prepared_outputs = self
            .artifact_tool_states
            .lock()
            .await
            .get(turn_id)
            .map(|state| state.prepared_outputs())
            .unwrap_or_default();
        let output_dir = self
            .artifact_output_dirs
            .lock()
            .await
            .get(turn_id)
            .map(|output| output.path.display().to_string());

        artifact_finalization_diagnostics::diagnose_artifact_finalization(
            prepared_outputs.as_slice(),
            output_dir.as_deref(),
            final_text,
        )
    }

    fn log_artifact_finalization_diagnostics(
        &self,
        thread_id: &str,
        turn_id: &str,
        diagnostics: &[artifact_finalization_diagnostics::ArtifactFinalizationDiagnostic],
    ) {
        for diagnostic in diagnostics {
            warn!(
                thread_id,
                turn_id,
                code = diagnostic.code.as_str(),
                path = diagnostic.path.as_deref(),
                diagnostic = diagnostic.message.as_str(),
                "artifact finalization diagnostic"
            );
        }
    }

    pub(super) async fn artifact_finalization_ref(
        &self,
        turn_id: &str,
    ) -> Option<pioneer_observability::scenario::Correlation> {
        self.artifact_finalization_retry_turns
            .lock()
            .await
            .get(turn_id)
            .and_then(Option::as_ref)
            .map(|state| state.correlation.clone())
    }
    async fn artifact_finalization_parent(
        &self,
        turn_id: &str,
    ) -> pioneer_observability::scenario::Correlation {
        self.artifact_finalization_ref(turn_id)
            .await
            .map(|retained| Closing::continue_from(&retained))
            .unwrap_or_else(Closing::capture)
    }
    async fn resolve_artifact_wait(
        &self,
        turn_id: &str,
        fact: Fact,
        parent: pioneer_observability::scenario::Correlation,
    ) {
        let wait = {
            let mut turns = self.artifact_finalization_retry_turns.lock().await;
            turns
                .get_mut(turn_id)
                .and_then(Option::as_mut)
                .and_then(|state| {
                    state.correlation = parent;
                    state.wait.take()
                })
        };
        if let Some(mut wait) = wait {
            wait.finish(fact);
        }
    }

    async fn mark_artifact_finalization_retry_used(
        &self,
        turn_id: &str,
        parent: pioneer_observability::scenario::Correlation,
    ) -> bool {
        let mut retry_turns = self.artifact_finalization_retry_turns.lock().await;
        if retry_turns.contains_key(turn_id) {
            return false;
        }
        let wait = if retry_turns.len() < 64 {
            let mut wait = Closing::start(Phase::ArtifactWait, &parent);
            wait.wait(WaitKind::UserOrProvider);
            Some(ArtifactClosing {
                correlation: wait.correlation(),
                wait: Some(wait),
            })
        } else {
            Closing::loss(Loss::OwnerCapacity);
            None
        };
        retry_turns.insert(turn_id.to_owned(), wait);
        true
    }

    pub(super) async fn clear_artifact_finalization_state(&self, turn_id: &str) {
        self.artifact_tool_states.lock().await.remove(turn_id);
        self.artifact_output_dirs.lock().await.remove(turn_id);
        self.turn_final_assistant_texts.lock().await.remove(turn_id);
        self.artifact_finalization_retry_turns
            .lock()
            .await
            .remove(turn_id);
    }
}
