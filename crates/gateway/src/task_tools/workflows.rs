//! Adapter for existing Gateway Task admission, capabilities and timeline.
//! Graph parsing, commands, recovery and dispatch live in pioneer-workflows.
use super::*;
use crate::authorization::{ExecutionAuthorizationContext, ResourceAction};
use crate::message::agent_action_tools as agent;
use anyhow::{Context, ensure};
use pioneer_crud::WorkflowScope;
use pioneer_workflows::{Binding, Host, Origin, task::Ticket};

pub(crate) fn action(name: &str) -> ResourceAction {
    match name {
        "apply_patch" => ResourceAction::TaskScheduleManage,
        "artifact_read" => ResourceAction::ArtifactRead,
        "artifact_create" => ResourceAction::ArtifactCreateThread,
        "secrets_list" | "secrets_request" => ResourceAction::AgentRequestObserve,
        "workflow_create"
        | "workflow_run"
        | "workflow_run_fork"
        | "workflow_update"
        | "workflow_schedule_set" => ResourceAction::TaskCreate,
        "workflow_run_cancel" => ResourceAction::TaskCancel,
        "workflow_run_pause" | "workflow_message_update" | "workflow_run_resume" => {
            ResourceAction::TaskScheduleManage
        }
        _ => ResourceAction::TaskRead,
    }
}
pub(crate) fn visible(name: &str, caps: &BTreeSet<AgentToolCapability>) -> bool {
    use AgentToolCapability::*;
    if !name.starts_with("workflow_") {
        return true;
    }
    if matches!(name, "workflow_run_fork" | "workflow_message_update")
        && !caps.contains(&ResultRead)
    {
        return false;
    }
    match action(name) {
        ResourceAction::TaskCreate => caps.contains(&TaskCreate) && caps.contains(&TaskSchedule),
        ResourceAction::TaskRead => caps.contains(&ResultRead),
        _ => caps.contains(&TaskControl),
    }
}

pub(super) fn bundle(
    processor: &Arc<MessageProcessor>,
    ctx: &TaskTurnContext,
    auth: &TaskToolAuthorizationScope,
    caps: Option<&BTreeSet<AgentToolCapability>>,
    can_create: bool,
) -> ToolExtensionBundle {
    let mut bundle = ToolExtensionBundle::default();
    let Some(caps) = caps else { return bundle };
    bundle.specs = pioneer_workflows::specs()
        .into_iter()
        .filter(|spec| {
            let name = &spec.spec.name;
            let permission = action(name);
            (!matches!(
                name.as_str(),
                "workflow_run_fork" | "workflow_message_update"
            ) || auth.granted_actions.contains(&ResourceAction::TaskRead))
                && auth.granted_actions.contains(&permission)
                && visible(name, caps)
                && (permission != ResourceAction::TaskCreate
                    || (can_create
                        && auth
                            .granted_actions
                            .contains(&ResourceAction::TaskScheduleManage)))
        })
        .collect();
    let service = pioneer_workflows::WorkflowService {
        allowed: bundle.specs.iter().map(|s| s.spec.name.clone()).collect(),
        store: processor.crud_store.clone(),
        origin: Origin {
            thread: ctx.thread_id.clone(),
            turn: Some(ctx.turn_id.clone()),
        },
        host: Arc::new(Adapter {
            processor: Arc::downgrade(processor),
            foreground: Some(processor.clone()),
            workspace: ctx.workspace_id.clone(),
        }),
    };
    let handler = Arc::new(pioneer_workflows::Handler(service));
    for spec in &bundle.specs {
        bundle
            .handlers
            .push((spec.spec.name.clone(), handler.clone()));
    }
    bundle
}

// Only expose selection errors as a diagnostic on the offending workflow step.
// Authorization, storage and provider failures keep their own error handling.
fn selection_error(error: ToolError) -> anyhow::Error {
    match error {
        ToolError::InvalidArguments(_) => pioneer_workflows::LaunchDenied.into(),
        other => other.into(),
    }
}

pub(crate) struct Adapter {
    processor: std::sync::Weak<MessageProcessor>,
    foreground: Option<Arc<MessageProcessor>>,
    workspace: String,
}
impl Adapter {
    pub(crate) fn background(processor: std::sync::Weak<MessageProcessor>) -> Self {
        Self {
            processor,
            foreground: None,
            workspace: String::new(),
        }
    }
    fn foreground(&self) -> anyhow::Result<&Arc<MessageProcessor>> {
        self.foreground.as_ref().context("missing workflow turn")
    }
    fn background_processor(&self) -> anyhow::Result<Arc<MessageProcessor>> {
        let p = self.processor.upgrade().context("gateway stopped")?;
        Ok(Arc::new(p.scoped_with_crud_store(Arc::new(
            p.crud_store.with_maintenance_access(),
        ))))
    }
    fn context(&self, origin: &Origin) -> anyhow::Result<TaskTurnContext> {
        Ok(TaskTurnContext {
            workspace_id: self.workspace.clone(),
            thread_id: origin.thread.clone(),
            turn_id: origin.turn.clone().context("missing workflow turn")?,
        })
    }
    async fn read_workflow_artifact(
        &self,
        origin: &Origin,
        id: &str,
        version: &str,
        max_bytes: Option<u64>,
    ) -> anyhow::Result<Vec<u8>> {
        let action = ResourceAction::ArtifactRead;
        let p = self.foreground()?;
        let current = p
            .revalidate_tool_execution_authorization(
                &self.workspace,
                &origin.thread,
                origin.turn.as_deref().context("missing workflow turn")?,
                None,
                action,
            )
            .await?;
        let gate = crate::authorization::AuthorizationService::new().authorize_action(
            current.principal()?.kind,
            current.principal()?.role_key.as_ref(),
            action,
        );
        let proof = crate::authorization::AuthorizationResolver::new(p.crud_store.as_ref().clone())
            .authorize_artifact(
                current.principal()?,
                &gate,
                action,
                id,
                Some(&self.workspace),
                Some(current.authorization()?.thread_id()),
            )
            .await?;
        ensure!(
            matches!(proof, crate::authorization::ProofResolution::Authorized(_)),
            "access_denied"
        );
        let result = p
            .artifact_service
            .read_bounded_artifact(
                pioneer_artifacts::ArtifactBoundedReadRequest {
                    workspace_id: self.workspace.clone(),
                    artifact_id: id.into(),
                    version_id: Some(version.into()),
                    projection_kind: None,
                    offset: None,
                    max_bytes,
                },
                u64::MAX,
            )
            .await?;
        ensure!(
            result.total_size_bytes.min(max_bytes.unwrap_or(u64::MAX)) == result.bytes.len() as u64
                && (max_bytes.is_some() || !result.truncated),
            "incomplete_artifact_read"
        );
        Ok(result.bytes)
    }

    async fn admit(
        &self,
        scope: &WorkflowScope,
        ticket: &Ticket,
    ) -> anyhow::Result<pioneer_tasks::TaskExecutionAdmissionSeed> {
        let context = ExecutionAuthorizationContext::from_persisted_json(&ticket.admission)?;
        ensure!(
            context.root_thread_id() == scope.root
                && context.workspace_id() == scope.workspace
                && context.initiating_principal_id().as_str() == scope.owner,
            "binding_changed"
        );
        let (execution_resources, task_resources) = context.admitted_resource_budgets()?;
        let seed = pioneer_tasks::TaskExecutionAdmissionSeed {
            workspace_id: scope.workspace.clone(),
            root_thread_id: scope.root.clone(),
            initiating_principal_id: scope.owner.clone(),
            authorization_context_json: ticket.admission.clone(),
            role_key: context.role_key().into(),
            policy_fingerprint: context.policy_fingerprint().into(),
            execution_resources,
            task_resources,
        };
        let p = self.background_processor()?;
        p.validate_task_execution_admission_seed(&seed).await?;
        p.validate_workflow_schedule(&context).await?;
        let current = agent::current_agent_identity_source_fence(
            &p,
            ticket.creator.agent_execution_id.as_str(),
        )
        .await?;
        ensure!(
            current.revision == ticket.source_revision
                && current.fingerprint == ticket.source_fingerprint,
            "binding_changed"
        );
        Ok(seed)
    }
}

#[async_trait]
impl Host for Adapter {
    fn live_stream(&self) -> Option<Arc<pioneer_workflows::LiveStream>> {
        Some(self.processor.upgrade()?.workflow_stream.clone())
    }
    async fn workflow_usage(
        &self,
        scope: &WorkflowScope,
        query: pioneer_workflows::UsageScope,
    ) -> anyhow::Result<JsonValue> {
        self.foreground()?.workflow_usage(scope, query).await
    }
    async fn decision_models(&self, origin: &Origin, provider: &str) -> anyhow::Result<JsonValue> {
        let ctx = self.context(origin)?;
        let p = self.foreground()?;
        let auth = p
            .revalidate_execution_authorization_for_turn(
                &ctx.workspace_id,
                &ctx.thread_id,
                &ctx.turn_id,
                ResourceAction::TaskRead,
            )
            .await?;
        p.workflow_decision_models(&auth, provider).await
    }
    async fn decision_profile(
        &self,
        origin: &Origin,
        authority: Option<&JsonValue>,
        config: &JsonValue,
    ) -> anyhow::Result<JsonValue> {
        let Some(authority) = authority else {
            let p = self.foreground()?;
            let ctx = self.context(origin)?;
            let auth = p
                .revalidate_execution_authorization_for_turn(
                    &ctx.workspace_id,
                    &ctx.thread_id,
                    &ctx.turn_id,
                    ResourceAction::TaskRead,
                )
                .await?;
            return p
                .workflow_decision_profile(&auth, config, ResourceAction::TaskRead)
                .await;
        };
        let auth = ExecutionAuthorizationContext::from_persisted_json(
            authority.as_str().context("access_denied")?,
        )?;
        let p = match &self.foreground {
            Some(p) => p.clone(),
            None => self.background_processor()?,
        };
        p.workflow_decision_profile(&auth, config, ResourceAction::TaskScheduleManage)
            .await
    }
    async fn decide(&self, call: pioneer_workflows::DecisionCall) -> anyhow::Result<JsonValue> {
        self.background_processor()?.workflow_decide(call).await
    }

    async fn check_trigger(
        &self,
        scope: &WorkflowScope,
        authority: &JsonValue,
        read: bool,
        sources: Option<&pioneer_protocol::TaskDependencyTriggerPolicy>,
    ) -> anyhow::Result<bool> {
        let context = ExecutionAuthorizationContext::from_persisted_json(
            authority.as_str().context("access_denied")?,
        )?;
        ensure!(
            context.root_thread_id() == scope.root
                && context.workspace_id() == scope.workspace
                && context.initiating_principal_id().as_str() == scope.owner,
            "access_denied"
        );
        self.background_processor()?
            .validate_trigger_grants(&context, read, sources)
            .await
    }

    async fn webhook_endpoint(
        &self,
        id: &str,
        key: &str,
        create: bool,
    ) -> anyhow::Result<(String, String)> {
        let p = self.foreground()?;
        if create {
            p.gateway_secrets().ensure_webhook_secret(key)?;
        }
        let (url, scope) = p
            .webhook_endpoint(pioneer_protocol::WebhookTarget::Workflow, id, key)
            .await?;
        Ok((url, scope.to_owned()))
    }

    async fn catalog(&self, origin: &Origin) -> anyhow::Result<Vec<pioneer_tools::ProgramTool>> {
        let ctx = self.context(origin)?;
        let (auth, current) = self
            .foreground()?
            .revalidate_execution_authorization_projection_for_turn(
                &ctx.workspace_id,
                &ctx.thread_id,
                &ctx.turn_id,
                ResourceAction::TaskRead,
            )
            .await?;
        let policy = &current.effective_permission_profile().effective_policy;
        Ok(crate::message::program_tools::catalog(&auth)
            .into_iter()
            .filter(|spec| pioneer_tools::policy_denies_tool_name(policy, &spec.id).is_none())
            .collect())
    }
    async fn secret_names(&self, origin: &Origin) -> anyhow::Result<BTreeSet<String>> {
        let ctx = self.context(origin)?;
        let p = self.foreground()?;
        let (auth, current) = p
            .revalidate_execution_authorization_projection_for_turn(
                &ctx.workspace_id,
                &ctx.thread_id,
                &ctx.turn_id,
                ResourceAction::AgentRequestObserve,
            )
            .await?;
        ensure!(
            pioneer_tools::policy_denies_tool_name(
                &current.effective_permission_profile().effective_policy,
                "secrets_list"
            )
            .is_none(),
            "access_denied"
        );
        p.secret_names(&auth).await
    }
    async fn program_authority(&self, origin: &Origin) -> anyhow::Result<serde_json::Value> {
        let ctx = self.context(origin)?;
        let auth = self
            .foreground()?
            .revalidate_execution_authorization_for_turn(
                &ctx.workspace_id,
                &ctx.thread_id,
                &ctx.turn_id,
                ResourceAction::TaskScheduleManage,
            )
            .await?;
        Ok(serde_json::Value::String(auth.to_persisted_json()?))
    }
    fn code_available(&self) -> bool {
        crate::message::MessageProcessor::workflow_code_available()
    }
    #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
    fn code_image(&self, language: &str) -> Option<String> {
        MessageProcessor::workflow_code_image(language)
    }
    async fn execute_code(
        &self,
        call: pioneer_workflows::CodeInvocation,
    ) -> anyhow::Result<serde_json::Value> {
        self.background_processor()?
            .execute_workflow_code(call)
            .await
    }
    async fn applied_patch(
        &self,
        origin: &Origin,
        call_id: &str,
    ) -> anyhow::Result<Option<JsonValue>> {
        self.background_processor()?
            .applied_workflow_patch(origin, call_id)
            .await
    }
    async fn pin_patch(
        &self,
        scope: &WorkflowScope,
        origin: &Origin,
        authority: &JsonValue,
        patch: &str,
    ) -> anyhow::Result<String> {
        self.background_processor()?
            .pin_workflow_patch(scope, origin, authority, patch)
            .await
    }
    async fn invoke(
        &self,
        call: pioneer_workflows::Invocation,
    ) -> anyhow::Result<serde_json::Value> {
        self.background_processor()?.invoke_workflow(call).await
    }

    async fn authorize(&self, origin: &Origin, operation: &str) -> anyhow::Result<WorkflowScope> {
        let p = self.foreground()?;
        let ctx = self.context(origin)?;
        let authority = resolve_task_tool_action_scope(p, &ctx, action(operation)).await?;
        if operation == "workflow_schedule_set" {
            authority
                .authorize_root_action(&p.crud_store, ResourceAction::TaskScheduleManage)
                .await?;
        }
        let binding = p
            .agent_action_binding(&ctx.turn_id)
            .await
            .context("access_denied")?;
        ensure!(visible(operation, &binding.capabilities), "access_denied");
        authority
            .authorize_root_action(&p.crud_store, action(operation))
            .await?;
        Ok(WorkflowScope {
            workspace: authority.workspace_id,
            root: authority.root_thread_id,
            owner: authority.principal.principal_id.to_string(),
        })
    }

    async fn authorize_binding(
        &self,
        origin: &Origin,
        binding: &Binding,
        operation: &str,
    ) -> anyhow::Result<()> {
        let p = self.foreground()?;
        let action = action(operation);
        resolve_task_tool_action_scope(p, &self.context(origin)?, action)
            .await?
            .authorize_task(&p.crud_store, &binding.task, action)
            .await?;
        Ok(())
    }

    async fn artifact(&self, origin: &Origin, id: &str, version: &str) -> anyhow::Result<Vec<u8>> {
        self.read_workflow_artifact(origin, id, version, None).await
    }

    async fn verify_artifact(
        &self,
        origin: &Origin,
        id: &str,
        version: &str,
    ) -> anyhow::Result<()> {
        // Resolve the exact version and open its blob under the same ACL as
        // an ordinary read, without loading an entire attachment for preview.
        self.read_workflow_artifact(origin, id, version, Some(1))
            .await
            .map(drop)
    }

    async fn prepare(
        &self,
        origin: &Origin,
        role: &str,
        step: &str,
        schema: JsonValue,
        requested: Option<&AgentToolLaunchSelection>,
        nonce: &str,
    ) -> anyhow::Result<(JsonValue, Option<pioneer_crud::AgentCommitInput>)> {
        let p = self.foreground()?;
        let ctx = self.context(origin)?;
        let auth = resolve_task_tool_action_scope(p, &ctx, ResourceAction::TaskCreate).await?;
        auth.authorize_root_action(&p.crud_store, ResourceAction::TaskCreate)
            .await?;
        let turn = pioneer_agent::TurnToolContext {
            workspace_id: ctx.workspace_id.clone(),
            thread_id: ctx.thread_id.clone(),
            turn_id: ctx.turn_id.clone(),
        };
        let handler = TaskToolHandler {
            processor: p.clone(),
            context: ctx,
            mutation_cache: Default::default(),
            cli_replay: false,
        };
        let input =
            pioneer_workflows::task::template(role, step, &schema, nonce, now_timestamp_secs())?;
        let fingerprint = hex::encode(Sha256::digest(serde_json::to_vec(&input)?));
        let mut params = handler
            .create_params(serde_json::from_value(input)?, &auth)
            .await?;

        // Match task_create: an omitted launch inherits the parent settings.
        // Resolve the saved request anew for each run, before any step starts.
        let inherits_launch = requested.is_none();
        let requested = requested.cloned().unwrap_or_default();
        let inherit_current_model =
            matches!(requested.profile, AgentToolProfileChoice::InheritParent);
        let (selection, selected) = agent::resolve_tool_launch(p, &turn, requested, nonce)
            .await
            .map_err(selection_error)?;
        let mut launch = selection.clone().into_server_selection();
        let binding = p
            .agent_action_binding(&turn.turn_id)
            .await
            .context("access_denied")?;
        ensure!(
            visible("workflow_run", &binding.capabilities),
            "access_denied"
        );
        let execution = binding.adapter.lock().await.execution_id().to_string();
        let fence = agent::current_agent_identity_source_fence(p, &execution).await?;
        let (identity, profile, grant, creator, creator_root, commit) = {
            let mut adapter = binding.adapter.lock().await;
            let options = adapter.install_selected_launch_profiles(vec![selected]);
            if params.parent_task_id.is_some() {
                adapter
                    .require_source_actions([ResourceAction::ChildTaskCreate])
                    .map_err(agent::adapter_tool_error)?
            }
            let (identity, profile) = if matches!(
                launch.agent,
                pioneer_protocol::AgentIdentitySelection::ServerDerivedEphemeral { .. }
            ) {
                adapter.resolve_ephemeral_task_launch(&launch, nonce)
            } else {
                adapter.resolve_task_launch(&launch)
            }
            .map_err(agent::adapter_tool_error)?;
            let args = serde_json::to_value(AgentScheduleTaskToolInput {
                target_option_id: adapter.current_target_option_id(),
                task_template_id: fingerprint,
                schedule_option_id: "server-trigger:ScheduledAt".into(),
                launch: selection,
            })?;
            let intent = adapter
                .intent_from_model_call(
                    nonce,
                    AgentModelToolName::ScheduleTask,
                    args,
                    Some(&options),
                )
                .map_err(agent::adapter_tool_error)?
                .context("access_denied")?;
            let prepared = adapter
                .prepare(&intent)
                .map_err(agent::adapter_tool_error)?;
            let grant = adapter
                .task_authorization_grant_seed(&prepared, &identity, &profile)
                .map_err(agent::adapter_tool_error)?;
            let mut plan = adapter
                .prepare_commit(
                    &prepared,
                    None,
                    adapter.policy_fingerprint(),
                    adapter.current_policy_generation(),
                )
                .map_err(agent::adapter_tool_error)?;
            agent::apply_current_identity_source_fence(&mut plan, &fence);
            (
                identity,
                profile,
                grant,
                adapter.presentation_snapshot(),
                adapter.work_graph_root_execution_id().to_string(),
                plan.input,
            )
        };
        agent::validate_new_launch_model(
            p,
            &turn,
            &profile,
            launch.execution.reasoning.as_ref(),
            &p.load_turn_execution_authorization_context(&turn.turn_id)
                .await?,
            inherit_current_model,
        )
        .await
        .map_err(selection_error)?;
        let mut context = pioneer_tasks::TaskCreateContext {
            resolved_launch_profile: Some(profile.clone()),
            ..Default::default()
        };
        crate::compaction::native_budget::freeze_task_context(
            p,
            &self.workspace,
            Some(turn.turn_id.as_str()),
            inherits_launch,
            &mut context,
        )
        .await?;
        let codex_model_options = if inherits_launch {
            agent::inherited_codex_model_options(p, &turn, &profile).await?
        } else {
            None
        };
        let capabilities = handler.merged_immediate_task_capabilities(&launch).await?;
        agent::pin_immediate_task_capabilities(&mut launch, &capabilities.0)?;
        if capabilities.1.iter().any(|cap| {
            matches!(
                cap.kind,
                pioneer_protocol::TurnCapabilityKind::Plugin { .. }
                    | pioneer_protocol::TurnCapabilityKind::App { .. }
            )
        }) {
            launch.execution.selected_capabilities = capabilities.1;
        }
        params.launch = Some(launch);
        let spec = params.agent_spec.as_mut().context("missing agent spec")?;
        spec.model = Some(profile.model_id.clone());
        spec.model_provider = Some(profile.provider_id.clone());
        let seed = auth
            .authorize_execution_intent(p, &params, Some(&profile))
            .await?
            .context("access_denied")?;
        p.validate_task_execution_admission_seed(&seed).await?;
        p.validate_workflow_schedule(&ExecutionAuthorizationContext::from_persisted_json(
            &seed.authorization_context_json,
        )?)
        .await?;
        let grant = pioneer_protocol::TaskDerivedChildLaunchGrant::ResolvedTaskLaunch {
            native_context: context.native_context,
            native_summary: context.native_summary,
            codex_model_options,
            identity,
            profile,
            role_key: grant.role_key,
            agent_policy_generation: grant.policy_generation,
            allowed_actions: grant.allowed_actions,
            agent_authorization_fingerprint: grant.fingerprint,
            child_launch_grant: grant.child_launch_grant,
        };
        Ok((
            serde_json::to_value(Ticket {
                params,
                creator,
                creator_root,
                grant,
                admission: seed.authorization_context_json,
                source_revision: fence.revision,
                source_fingerprint: fence.fingerprint,
            })?,
            Some(commit),
        ))
    }

    async fn launch(
        &self,
        scope: &WorkflowScope,
        value: &JsonValue,
        prompt: &str,
        nonce: &str,
    ) -> anyhow::Result<Binding> {
        let mut ticket: Ticket =
            serde_json::from_value(value.clone()).map_err(|_| pioneer_workflows::LaunchDenied)?;
        let labels = &mut ticket
            .params
            .metadata
            .get_or_insert_with(Default::default)
            .labels;
        let marker = format!("pioneer.workflow.{nonce}");
        if let Some(label) = labels
            .first_mut()
            .filter(|label| label.starts_with("pioneer.workflow."))
        {
            *label = marker;
        } else {
            labels.insert(0, marker);
        }
        let seed = self.admit(scope, &ticket).await.map_err(|error| {
            if error.is::<pioneer_crud::ExecutionAdmissionQuotaExhausted>() {
                error
            } else {
                pioneer_workflows::LaunchDenied.into()
            }
        })?;
        ticket
            .start(
                &self
                    .background_processor()?
                    .task_runtime
                    .maintenance_service(),
                scope,
                seed,
                prompt,
                now_timestamp_secs(),
            )
            .await
    }

    async fn cancel(&self, scope: &WorkflowScope, binding: &Binding) -> anyhow::Result<()> {
        let ctx = pioneer_tasks::TaskMutationContext::user(scope.owner.clone());
        self.background_processor()?
            .task_runtime
            .maintenance_service()
            .cancel_task(
                ctx,
                TaskCancelParams {
                    task_id: binding.task.clone(),
                    reason: Some("workflow_cancelled".into()),
                    scope: TaskCancelScope::AttachedSubtree,
                },
            )
            .await?;
        Ok(())
    }

    async fn publish_questions(
        &self,
        origin: &Origin,
        scope: &WorkflowScope,
        run_id: &str,
        authority: &JsonValue,
        form: pioneer_workflows::Questionnaire,
    ) -> anyhow::Result<()> {
        self.background_processor()?
            .publish_workflow_questions(origin, scope, run_id, authority, form)
            .await
    }

    async fn publish(
        &self,
        origin: &Origin,
        workspace: &str,
        id: &str,
        card: JsonValue,
        initial: bool,
    ) -> anyhow::Result<()> {
        // A direct client has no agent turn to anchor a card to.
        let Some(turn) = origin.turn.as_deref() else {
            return Ok(());
        };
        self.background_processor()?
            .publish_workflow_card(&origin.thread, turn, workspace, id, card, initial)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workflow_schedule_requires_both_creation_and_scheduling() {
        use AgentToolCapability::*;
        let mut caps = BTreeSet::from([ResultRead, TaskCreate]);
        assert!(visible("workflow_run_result", &caps));
        assert!(visible("workflow_schedule_list", &caps));
        assert!(!visible("workflow_schedule_set", &caps));
        assert!(!visible("workflow_run", &caps));
        assert!(!visible("workflow_run_cancel", &caps));
        caps.insert(TaskSchedule);
        assert!(visible("workflow_run", &caps));
        assert!(visible("workflow_schedule_set", &caps));
        assert!(visible("workflow_run_fork", &caps));
        assert!(!visible(
            "workflow_run_fork",
            &BTreeSet::from([TaskCreate, TaskSchedule])
        ));
        caps.insert(TaskControl);
        assert!(visible("workflow_run_pause", &caps));
        assert!(visible("workflow_message_update", &caps));
        assert!(!visible(
            "workflow_message_update",
            &BTreeSet::from([TaskControl])
        ));
        assert!(!visible(
            "workflow_message_update",
            &BTreeSet::from([ResultRead])
        ));
        assert!(visible("workflow_run_cancel", &caps));
    }

    #[test]
    fn workflow_step_is_a_one_shot_task_with_explicit_input_and_default_tools() {
        let input = pioneer_workflows::task::template(
            "reviewer",
            "risk",
            &serde_json::json!({"type":"object"}),
            "abc",
            123,
        )
        .unwrap();
        let input: TaskCreateToolInput = serde_json::from_value(input).unwrap();
        assert!(matches!(
            input.trigger,
            Some(TaskTriggerToolInput::ScheduledAt {
                scheduled_at: 123,
                ..
            })
        ));
        assert!(!input.background);
        assert!(input.launch.is_none() && input.tool_policy.is_none());
        let policy = input.context_policy.unwrap();
        assert_eq!(policy.mode, pioneer_protocol::TaskAgentContextMode::Empty);
        assert!(!policy.include_parent_summary && !policy.include_artifacts);
        assert!(policy.max_turns.is_none() && policy.custom_context.is_none());
        assert!(input.result_contract.unwrap().required);
        assert!(matches!(
            input.delivery_policy.unwrap().mode,
            pioneer_protocol::TaskDeliveryMode::None
        ));
    }
}
