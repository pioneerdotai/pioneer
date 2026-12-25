use super::*;
use crate::authorization::ResourceAction;
use pioneer_observability::closing::{Closing, Fact, Phase};

struct TaskObservationAdmission {
    budget: pioneer_protocol::TaskResourceBudget,
    _permit: crate::authorization::ObservationAdmissionPermit,
}

fn task_authorization_unavailable(
    request_id: RequestId,
    action: ResourceAction,
    resource_kind: &'static str,
    audit_class: &'static str,
) -> JsonRpcErrorResponse {
    crate::authorization::record_authorization_unavailable(
        action.safe_name(),
        resource_kind,
        audit_class,
    );
    crate::authorization::AuthorizationExternalError::Unavailable.response(request_id)
}

// Shared Task completion also serves revision. Preserve its reporting ownership
// before the generic RPC path can format the internal source chain.
fn task_revision_error_response(
    request_id: RequestId,
    mut error: anyhow::Error,
) -> JsonRpcErrorResponse {
    if let Some(failure) = error.downcast_mut::<pioneer_tasks::TaskStartFailure>() {
        // Completion supplies a public error; retain a safe fallback for typed
        // preparation errors that reach this boundary before completion.
        if failure.public_error().is_none() {
            let mut public_error = crate::public_error::build_public_error(
                pioneer_protocol::PublicErrorCode::Internal,
                pioneer_protocol::PublicErrorStage::Admission,
            );
            if let Some(correlation) = &failure.descriptor().correlation_id {
                public_error.correlation_id = correlation.clone();
            }
            let placeholder = pioneer_tasks::TaskStartFailure::new(
                failure.descriptor().stage,
                failure.descriptor().cause,
            );
            *failure = std::mem::replace(failure, placeholder).with_public_error(public_error);
        }
        failure.report_in_place();
        return crate::public_error::rpc_error_from_public_error(
            Some(request_id),
            INVALID_REQUEST_CODE,
            failure
                .public_error()
                .expect("checked public error")
                .clone(),
        );
    }
    task_public_error(
        Some(request_id),
        pioneer_protocol::PublicErrorStage::Persistence,
        format!("failed to revise task result: {error:#}"),
    )
}

fn task_public_error(
    request_id: Option<RequestId>,
    stage: pioneer_protocol::PublicErrorStage,
    diagnostic: impl std::fmt::Display,
) -> JsonRpcErrorResponse {
    crate::public_error::agent_rpc_error(
        request_id,
        INVALID_REQUEST_CODE,
        pioneer_protocol::PublicErrorCode::Internal,
        stage,
        diagnostic,
    )
}

impl MessageProcessor {
    pub(crate) async fn task_execution_readmission_seed(
        &self,
        principal: &crate::auth::AuthenticatedSessionPrincipal,
        preferred_root_thread_id: Option<&str>,
        task_id: &str,
        source_actions: Option<&std::collections::BTreeSet<ResourceAction>>,
    ) -> anyhow::Result<Option<pioneer_tasks::TaskExecutionAdmissionSeed>> {
        let response = self
            .crud_store
            .get_task(task_id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("task `{task_id}` not found"))?;
        if response.task.status != pioneer_protocol::TaskStatus::Blocked
            || response.task.executor_kind != pioneer_protocol::TaskExecutorKind::Agent
        {
            return Ok(None);
        }
        self.task_execution_admission_seed_for_existing_task(
            principal,
            preferred_root_thread_id,
            &response,
            source_actions,
        )
        .await
        .map(Some)
    }

    pub(crate) async fn task_execution_admission_seed_for_existing_task(
        &self,
        principal: &crate::auth::AuthenticatedSessionPrincipal,
        preferred_root_thread_id: Option<&str>,
        response: &pioneer_protocol::TaskGetResponse,
        source_actions: Option<&std::collections::BTreeSet<ResourceAction>>,
    ) -> anyhow::Result<pioneer_tasks::TaskExecutionAdmissionSeed> {
        if response.task.executor_kind != pioneer_protocol::TaskExecutorKind::Agent {
            anyhow::bail!(
                "Task `{}` is not an Agent Task and cannot carry an execution admission",
                response.task.id
            );
        }
        let task_id = response.task.id.as_str();
        let authorization_policy = crate::authorization::AuthorizationService::new();
        let execution_resources = authorization_policy
            .execution_resource_policy(principal.kind, principal.role_key.as_ref())
            .ok_or_else(|| anyhow::anyhow!("Task role has no execution resource policy"))?;
        let task_resources = authorization_policy
            .task_resource_budget(principal.kind, principal.role_key.as_ref())
            .ok_or_else(|| anyhow::anyhow!("Task role has no Task resource budget"))?;
        if let Some(persisted) = self
            .crud_store
            .get_task_execution_admission(task_id)
            .await?
        {
            let context = crate::authorization::ExecutionAuthorizationContext::from_persisted_json(
                persisted.authorization_context_json.as_str(),
            )?;
            let seed = pioneer_tasks::TaskExecutionAdmissionSeed {
                workspace_id: persisted.workspace_id,
                root_thread_id: persisted.root_thread_id,
                initiating_principal_id: persisted.initiating_principal_id,
                authorization_context_json: persisted.authorization_context_json,
                role_key: context.role_key().to_owned(),
                policy_fingerprint: context.policy_fingerprint().to_owned(),
                execution_resources,
                task_resources,
            };
            self.validate_task_execution_admission_seed(&seed).await?;
            return Ok(seed);
        }
        let root_thread_id = preferred_root_thread_id
            .map(str::to_owned)
            .or_else(|| response.task.created_by_thread_id.clone())
            .or_else(|| {
                (response.task.owner_kind == pioneer_protocol::TaskOwnerKind::Thread)
                    .then(|| response.task.owner_id.clone())
                    .flatten()
            })
            .ok_or_else(|| {
                anyhow::anyhow!("blocked Agent Task `{task_id}` has no authoritative root thread")
            })?;
        let root_thread = self
            .crud_store
            .get_thread_by_id(root_thread_id.as_str())
            .await?
            .filter(|thread| thread.workspace_id == response.task.workspace_id)
            .ok_or_else(|| {
                anyhow::anyhow!("blocked Agent Task `{task_id}` root thread is unavailable")
            })?;
        let mut request = crate::authorization::ExecutionAdmissionRequest::for_existing_task(
            &response,
            root_thread_id.as_str(),
            root_thread.model_provider.as_str(),
            root_thread.model.as_str(),
            None,
        )?;
        let contract = self
            .crud_store
            .get_task_actor_contract(task_id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("Agent Task actor contract is unavailable"))?;
        let launch = contract
            .launch
            .ok_or_else(|| anyhow::anyhow!("Agent Task launch is unavailable"))?;
        request.capabilities = self
            .normalize_task_launch_capabilities(
                response.task.workspace_id.as_str(),
                &launch.execution,
            )
            .await?
            .execution;
        if !matches!(
            request.execution_backend,
            Some(pioneer_protocol::AgentExecutionBackend::CLIAgentRuntime { .. })
                | Some(pioneer_protocol::AgentExecutionBackend::ACPAgentRuntime { .. })
        ) {
            request.provider_authority_fingerprint = Some(
                self.provider_registry
                    .authority_fingerprint_for_workspace(
                        response.task.workspace_id.as_str(),
                        request.provider.as_str(),
                    )?
                    .as_str()
                    .to_owned(),
            );
        }
        let revision = self.current_authorization_revision().await?;
        let requested_permission_cap = response
            .agent_specs
            .iter()
            .rev()
            .find(|spec| spec.run_id.is_none())
            .and_then(|spec| spec.permission_cap.as_ref());
        let mut context =
            crate::authorization::ExecutionAdmissionService::new(self.crud_store.as_ref().clone())
                .admit_context(principal, revision, &request, requested_permission_cap)
                .await?;
        // Only a new legacy seed inherits this agent caller's ceiling. The
        // persisted branch above must preserve its original immutable JSON.
        if let Some(actions) = source_actions {
            context.constrain_thread_creation_grants(actions);
        }
        let seed = pioneer_tasks::TaskExecutionAdmissionSeed {
            workspace_id: context.workspace_id().to_owned(),
            root_thread_id: context.root_thread_id().to_owned(),
            initiating_principal_id: context.initiating_principal_id().to_string(),
            authorization_context_json: context.to_persisted_json()?,
            role_key: context.role_key().to_owned(),
            policy_fingerprint: context.policy_fingerprint().to_owned(),
            execution_resources,
            task_resources,
        };
        self.validate_task_execution_admission_seed(&seed).await?;
        Ok(seed)
    }

    async fn acquire_task_observation_page(
        &self,
        request_context: &RequestContext,
        request_id: &RequestId,
        workspace_id: &str,
    ) -> Option<TaskObservationAdmission> {
        let principal = request_context.principal();
        let policy = crate::authorization::AuthorizationService::new();
        let Some(role_key) = policy.resolved_role_key(principal.kind, principal.role_key.as_ref())
        else {
            self.send_error(
                request_context.connection_id(),
                crate::authorization::AuthorizationExternalError::Unavailable
                    .response(request_id.clone()),
            )
            .await;
            return None;
        };
        let Some(observation_policy) =
            policy.observation_resource_policy(principal.kind, principal.role_key.as_ref())
        else {
            self.send_error(
                request_context.connection_id(),
                crate::authorization::AuthorizationExternalError::Unavailable
                    .response(request_id.clone()),
            )
            .await;
            return None;
        };
        let Some(budget) = policy.task_resource_budget(principal.kind, principal.role_key.as_ref())
        else {
            self.send_error(
                request_context.connection_id(),
                crate::authorization::AuthorizationExternalError::Unavailable
                    .response(request_id.clone()),
            )
            .await;
            return None;
        };
        let permit = match self
            .observation_governor
            .acquire_page(
                principal.principal_id.as_str(),
                role_key,
                workspace_id,
                observation_policy,
            )
            .await
        {
            Ok(permit) => permit,
            Err(error) => {
                warn!(
                    principal_id = %principal.principal_id,
                    workspace_id,
                    error = %format!("{error:#}"),
                    "task observation page rejected by resource governor"
                );
                self.send_error(
                    request_context.connection_id(),
                    crate::authorization::AuthorizationExternalError::Unavailable
                        .response(request_id.clone()),
                )
                .await;
                return None;
            }
        };
        Some(TaskObservationAdmission {
            budget,
            _permit: permit,
        })
    }

    fn uses_scoped_task_policy(request_context: &RequestContext) -> bool {
        crate::authorization::AuthorizationService::new().runtime_principal_policy(
            request_context.principal().kind,
            request_context.principal().role_key.as_ref(),
        ) == Some(crate::authorization::RuntimePrincipalPolicy::ScopedCollaboration)
    }

    async fn require_scoped_task_delivery_policy(
        &self,
        request_context: &RequestContext,
        request_id: &RequestId,
        workspace_id: &str,
        policy: Option<&pioneer_protocol::TaskDeliveryPolicy>,
    ) -> bool {
        if !Self::uses_scoped_task_policy(request_context) {
            return true;
        }
        let Some(policy) = policy else {
            return true;
        };
        match policy.mode {
            pioneer_protocol::TaskDeliveryMode::None
            | pioneer_protocol::TaskDeliveryMode::UserNotification => true,
            pioneer_protocol::TaskDeliveryMode::LinkedGateway
            | pioneer_protocol::TaskDeliveryMode::Webhook => {
                self.send_error(
                    request_context.connection_id(),
                    crate::authorization::AuthorizationExternalError::Forbidden
                        .response(request_id.clone()),
                )
                .await;
                false
            }
            pioneer_protocol::TaskDeliveryMode::Thread => {
                let Some(thread_id) = policy
                    .thread_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                else {
                    self.send_error(
                        request_context.connection_id(),
                        crate::public_error::expected_agent_rpc_error(
                            Some(request_id.clone()),
                            INVALID_PARAMS_CODE,
                            pioneer_protocol::PublicErrorCode::InvalidInput,
                            pioneer_protocol::PublicErrorStage::Admission,
                            "task_create",
                            "invalid_delivery_policy",
                        ),
                    )
                    .await;
                    return false;
                };
                let action = ResourceAction::MessageCreate;
                let gate = crate::authorization::AuthorizationService::new().authorize_action(
                    request_context.principal().kind,
                    request_context.principal().role_key.as_ref(),
                    action,
                );
                let resolver = crate::authorization::AuthorizationResolver::new(
                    self.crud_store.as_ref().clone(),
                );
                let mut resolution = resolver
                    .authorize_thread(
                        request_context.principal(),
                        &gate,
                        action,
                        thread_id,
                        Some(workspace_id),
                    )
                    .await;
                if matches!(
                    resolution.as_ref().ok().and_then(|value| value.denial()),
                    Some(crate::authorization::AuthorizationDecision::Deny {
                        reason: crate::authorization::DenyReason::MissingAuthoritativeResource,
                        ..
                    })
                ) {
                    resolution = resolver
                        .authorize_internal_thread_via_root(
                            request_context.principal(),
                            &gate,
                            action,
                            thread_id,
                            Some(workspace_id),
                        )
                        .await;
                }
                match resolution {
                    Ok(crate::authorization::ProofResolution::Authorized(_)) => true,
                    Ok(crate::authorization::ProofResolution::Denied(_)) => {
                        self.send_error(
                            request_context.connection_id(),
                            crate::authorization::AuthorizationExternalError::NotFound
                                .response(request_id.clone()),
                        )
                        .await;
                        false
                    }
                    Err(_) => {
                        self.send_error(
                            request_context.connection_id(),
                            task_authorization_unavailable(
                                request_id.clone(),
                                action,
                                "thread",
                                "execution",
                            ),
                        )
                        .await;
                        false
                    }
                }
            }
        }
    }

    async fn require_scoped_task_proof(
        &self,
        request_context: &RequestContext,
        request_id: &RequestId,
        proof: Option<&crate::authorization::AuthorizedTask>,
        expected_task_id: &str,
        expected_action: ResourceAction,
    ) -> bool {
        if !Self::uses_scoped_task_policy(request_context) {
            if matches!(
                self.crud_store
                    .includes_incoming_task(&[expected_task_id.to_owned()], &[])
                    .await,
                Ok(false)
            ) {
                return true;
            }
            self.send_error(
                request_context.connection_id(),
                crate::authorization::AuthorizationExternalError::NotFound
                    .response(request_id.clone()),
            )
            .await;
            return false;
        }
        if proof.is_some_and(|proof| {
            proof.task_id() == expected_task_id && proof.action() == expected_action
        }) {
            return true;
        }
        self.send_error(
            request_context.connection_id(),
            crate::authorization::AuthorizationExternalError::NotFound.response(request_id.clone()),
        )
        .await;
        false
    }

    async fn require_scoped_task_batch_proof(
        &self,
        request_context: &RequestContext,
        request_id: &RequestId,
        proofs: Option<&[crate::authorization::AuthorizedTask]>,
        params: &TaskWaitParams,
        expected_action: ResourceAction,
    ) -> bool {
        if !Self::uses_scoped_task_policy(request_context) {
            if matches!(
                self.crud_store
                    .includes_incoming_task(&params.task_ids, &params.run_ids)
                    .await,
                Ok(false)
            ) {
                return true;
            }
            self.send_error(
                request_context.connection_id(),
                crate::authorization::AuthorizationExternalError::NotFound
                    .response(request_id.clone()),
            )
            .await;
            return false;
        }
        let Some(proofs) = proofs else {
            self.send_error(
                request_context.connection_id(),
                crate::authorization::AuthorizationExternalError::NotFound
                    .response(request_id.clone()),
            )
            .await;
            return false;
        };
        if !proofs.is_empty()
            && proofs.iter().all(|proof| proof.action() == expected_action)
            && params
                .task_ids
                .iter()
                .all(|task_id| proofs.iter().any(|proof| proof.task_id() == task_id))
        {
            return true;
        }
        self.send_error(
            request_context.connection_id(),
            crate::authorization::AuthorizationExternalError::NotFound.response(request_id.clone()),
        )
        .await;
        false
    }

    /// Resolves projection permissions against the exact Task. An action-level
    /// grant is final only for an absolute role; a future scoped operator role
    /// must pass the same authoritative Task facts as every mutation/read.
    async fn task_projection_action_allowed(
        &self,
        request_context: &RequestContext,
        task_id: Option<&str>,
        workspace_id: Option<&str>,
        action: ResourceAction,
    ) -> bool {
        let service = crate::authorization::AuthorizationService::new();
        let gate = service.authorize_action(
            request_context.principal().kind,
            request_context.principal().role_key.as_ref(),
            action,
        );
        match gate {
            crate::authorization::ActionGateDecision::AllowAbsolute => true,
            crate::authorization::ActionGateDecision::Deny { .. } => false,
            crate::authorization::ActionGateDecision::RequireResource { .. } => {
                let Some(task_id) = task_id else {
                    return false;
                };
                matches!(
                    crate::authorization::AuthorizationResolver::new(
                        self.crud_store.as_ref().clone(),
                    )
                    .authorize_task(
                        request_context.principal(),
                        &gate,
                        action,
                        task_id,
                        workspace_id,
                        None,
                    )
                    .await,
                    Ok(crate::authorization::ProofResolution::Authorized(_))
                )
            }
        }
    }

    async fn task_root_access_filter(
        &self,
        request_context: &RequestContext,
        workspace_id: &str,
    ) -> anyhow::Result<Option<pioneer_crud::TaskRootAccessFilter>> {
        if !Self::uses_scoped_task_policy(request_context) {
            return Ok(Some(pioneer_crud::TaskRootAccessFilter::Local));
        }
        let threads = pioneer_crud::list_accessible_threads_for_principal(
            &self.crud_store.database_connection(),
            &request_context.principal().principal_id,
            workspace_id,
            u64::MAX,
        )
        .await?;
        Ok(Some(pioneer_crud::TaskRootAccessFilter::Collaboration {
            allowed_root_thread_ids: threads.into_iter().map(|thread| thread.id).collect(),
        }))
    }

    fn task_mutation_context(
        request_context: &RequestContext,
    ) -> pioneer_tasks::TaskMutationContext {
        pioneer_tasks::TaskMutationContext::user(
            request_context.principal().principal_id.to_string(),
        )
    }

    #[cfg(test)]
    pub(crate) async fn task_create_context_for_params(
        &self,
        params: &TaskCreateParams,
    ) -> anyhow::Result<pioneer_tasks::TaskCreateContext> {
        self.task_create_context_for_destination(params, None, None)
            .await
    }

    pub(crate) async fn task_create_context_for_destination(
        &self,
        params: &TaskCreateParams,
        accepted_destination: Option<&str>,
        principal: Option<&crate::auth::AuthenticatedSessionPrincipal>,
    ) -> anyhow::Result<pioneer_tasks::TaskCreateContext> {
        if params.trigger.spec.kind() != pioneer_protocol::TaskTriggerKind::Immediate {
            return Ok(pioneer_tasks::TaskCreateContext::default());
        }
        // Keep snapshot identity identical to the executor's restoration rule:
        // Composer work is sourced by its replayed launch turn, while ordinary
        // Tasks fall back to the turn that created them.
        let source_turn_id = params
            .metadata
            .as_ref()
            .and_then(|metadata| metadata.composer_work.as_ref())
            .map(|composer_work| composer_work.launch.turn_id.as_str())
            .or(params.created_by_turn_id.as_deref());
        let conversation_thread_id = accepted_destination
            .map(str::to_owned)
            .or_else(|| params.created_by_thread_id.clone())
            .or_else(|| {
                (params.owner_kind == pioneer_protocol::TaskOwnerKind::Thread)
                    .then(|| params.owner_id.clone())
                    .flatten()
            });
        let Some(conversation_thread_id) = conversation_thread_id else {
            anyhow::ensure!(
                source_turn_id.is_none(),
                "Task creator turn has no conversation thread"
            );
            // Workspace-owned Tasks acquire their execution root at admission.
            return Ok(pioneer_tasks::TaskCreateContext::default());
        };
        let thread = self
            .crud_store
            .get_thread_by_id(conversation_thread_id.as_str())
            .await?
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Task conversation thread `{conversation_thread_id}` does not exist"
                )
            })?;
        if thread.workspace_id != params.workspace_id {
            anyhow::bail!(
                "Task conversation thread `{conversation_thread_id}` belongs to another workspace"
            );
        }
        let composer = params
            .metadata
            .as_ref()
            .and_then(|metadata| metadata.composer_work.as_ref());
        let default_policy = crate::compaction::frozen::default_task_context_policy();
        let policy = params
            .agent_spec
            .as_ref()
            .and_then(|spec| spec.context_policy.as_ref())
            .unwrap_or(&default_policy);
        let mut prepared_history = if let Some(principal) = principal {
            self.capture_authorized_task_basis_prepared(
                self.crud_store.as_ref(),
                principal,
                params.workspace_id.as_str(),
                conversation_thread_id.as_str(),
                source_turn_id,
                composer.map(|work| work.launch.turn_id.as_str()),
                composer.is_none().then_some(policy),
            )
            .await
        } else {
            // Unauthenticated fixture construction has no authority to adopt
            // foreign Task output. Product callers supply their current actor.
            crate::compaction::frozen::capture_execution_basis_prepared_with_outputs(
                self.crud_store.as_ref(),
                params.workspace_id.as_str(),
                conversation_thread_id.as_str(),
                source_turn_id,
                composer.map(|work| work.launch.turn_id.as_str()),
                composer.is_none().then_some(policy),
                None,
            )
            .await
        }
        .context("failed to freeze Task conversation sources")?;

        let history_json = serde_json::to_string(&prepared_history.descriptor)?;
        Ok(pioneer_tasks::TaskCreateContext {
            conversation_frozen_hold: prepared_history.frozen_hold.take().map(std::sync::Arc::new),
            conversation_snapshot: Some(pioneer_tasks::TaskRunConversationSnapshotSeed {
                conversation_thread_id,
                source_turn_id: source_turn_id.map(str::to_owned),
                history_json,
            }),
            ..Default::default()
        })
    }

    pub(super) async fn task_create(
        &self,
        request_context: &RequestContext,
        authorized_thread: Option<&crate::authorization::AuthorizedThread>,
        request_id: RequestId,
        mut params: TaskCreateParams,
    ) {
        let connection_id = request_context.connection_id();
        if crate::authorization::AuthorizationService::new().runtime_principal_policy(
            request_context.principal().kind,
            request_context.principal().role_key.as_ref(),
        ) == Some(crate::authorization::RuntimePrincipalPolicy::ScopedCollaboration)
        {
            // `System` tasks execute with Gateway-owned authority and therefore
            // are not a user-selectable escape hatch around execution admission.
            // Collaborative principals create Agent tasks; trusted internal
            // services may still create System tasks through the typed service
            // boundary.
            if params.executor_kind != pioneer_protocol::TaskExecutorKind::Agent {
                self.send_error(
                    connection_id,
                    crate::authorization::AuthorizationExternalError::Forbidden
                        .response(request_id),
                )
                .await;
                return;
            }
            let Some(authorized_thread) = authorized_thread else {
                self.send_error(
                    connection_id,
                    task_authorization_unavailable(
                        request_id,
                        ResourceAction::TaskCreate,
                        "thread",
                        "execution",
                    ),
                )
                .await;
                return;
            };
            if authorized_thread.action() != ResourceAction::TaskCreate {
                self.send_error(
                    connection_id,
                    crate::authorization::AuthorizationExternalError::NotFound.response(request_id),
                )
                .await;
                return;
            }
            params.workspace_id = authorized_thread.workspace_id().to_owned();
            params.created_by_thread_id = Some(authorized_thread.thread_id().to_owned());
            params.owner_kind = pioneer_protocol::TaskOwnerKind::User;
            params.owner_id = Some(request_context.principal().principal_id.to_string());
            if let Some(turn_id) = params.created_by_turn_id.as_deref() {
                match self
                    .crud_store
                    .get_turn(authorized_thread.thread_id(), turn_id)
                    .await
                {
                    Ok(Some((workspace_id, _)))
                        if workspace_id == authorized_thread.workspace_id() => {}
                    Ok(_) => {
                        self.send_error(
                            connection_id,
                            crate::public_error::expected_agent_rpc_error(
                                Some(request_id),
                                INVALID_REQUEST_CODE,
                                pioneer_protocol::PublicErrorCode::NotFound,
                                pioneer_protocol::PublicErrorStage::Admission,
                                "task_create",
                                "creator_turn_scope_mismatch",
                            ),
                        )
                        .await;
                        return;
                    }
                    Err(_) => {
                        self.send_error(
                            connection_id,
                            task_authorization_unavailable(
                                request_id,
                                ResourceAction::TaskCreate,
                                "turn",
                                "execution",
                            ),
                        )
                        .await;
                        return;
                    }
                }
            }
        }

        let trigger_kind = params.trigger.spec.kind();
        if params.delivery_policy.is_none() {
            let attachment = params
                .lifecycle_policy
                .as_ref()
                .map(|policy| policy.attachment)
                .unwrap_or_else(|| {
                    pioneer_tasks::default_lifecycle_policy(
                        trigger_kind,
                        params.created_by_turn_id.is_some(),
                    )
                    .attachment
                });
            params.delivery_policy = Some(pioneer_tasks::default_delivery_policy_for_trigger(
                &params.trigger.spec,
                attachment,
                params.owner_kind,
                params.owner_id.as_deref(),
                authorized_thread
                    .map(|proof| proof.collaboration_root_thread_id())
                    .or(params.created_by_thread_id.as_deref()),
            ));
        }
        let current_thread_id = authorized_thread
            .map(|proof| proof.thread_id())
            .or(params.created_by_thread_id.as_deref())
            .or_else(|| {
                (params.owner_kind == pioneer_protocol::TaskOwnerKind::Thread)
                    .then_some(params.owner_id.as_deref())
                    .flatten()
            });
        let collaboration_root_thread_id = authorized_thread
            .map(|proof| proof.collaboration_root_thread_id())
            .or(current_thread_id);
        if let Some(policy) = params.trigger.spec.dependency() {
            let allowed = if let Some(root) = collaboration_root_thread_id {
                self.authorize_task_subscription_sources(
                    request_context.principal(),
                    &params.workspace_id,
                    root,
                    policy,
                )
                .await
                .unwrap_or(false)
            } else {
                false
            };
            if !allowed {
                self.send_error(
                    connection_id,
                    crate::authorization::AuthorizationExternalError::Forbidden
                        .response(request_id),
                )
                .await;
                return;
            }
        }
        if let Some(policy) = params.delivery_policy.as_mut()
            && let Err(_error) = crate::task_delivery_policy::resolve_task_delivery_policy(
                policy,
                crate::task_delivery_policy::TaskDeliveryThreadContext {
                    current_thread_id,
                    origin_thread_id: collaboration_root_thread_id,
                    collaboration_root_thread_id,
                },
            )
        {
            self.send_error(
                connection_id,
                crate::public_error::expected_agent_rpc_error(
                    Some(request_id),
                    INVALID_PARAMS_CODE,
                    pioneer_protocol::PublicErrorCode::InvalidInput,
                    pioneer_protocol::PublicErrorStage::Admission,
                    "task_create",
                    "invalid_delivery_policy",
                ),
            )
            .await;
            return;
        }
        if !self
            .require_scoped_task_delivery_policy(
                request_context,
                &request_id,
                params.workspace_id.as_str(),
                params.delivery_policy.as_ref(),
            )
            .await
        {
            return;
        }
        let mut task_execution_admission = None;
        let mut resolved_task_launch = None;
        let mut task_agent_authorization_grant = None;
        if params.executor_kind == pioneer_protocol::TaskExecutorKind::Agent {
            let Some(root_thread_id) = authorized_thread
                .map(|proof| proof.collaboration_root_thread_id())
                .or(params.created_by_thread_id.as_deref())
            else {
                self.send_error(
                    connection_id,
                    crate::public_error::expected_agent_rpc_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        pioneer_protocol::PublicErrorCode::InvalidInput,
                        pioneer_protocol::PublicErrorStage::Admission,
                        "task_create",
                        "missing_initiating_thread",
                    ),
                )
                .await;
                return;
            };
            let root_thread = match self.crud_store.get_thread_by_id(root_thread_id).await {
                Ok(Some(thread)) if thread.workspace_id == params.workspace_id => thread,
                Ok(_) => {
                    self.send_error(
                        connection_id,
                        crate::authorization::AuthorizationExternalError::NotFound
                            .response(request_id),
                    )
                    .await;
                    return;
                }
                Err(_) => {
                    self.send_error(
                        connection_id,
                        task_authorization_unavailable(
                            request_id,
                            ResourceAction::TaskCreate,
                            "thread",
                            "execution",
                        ),
                    )
                    .await;
                    return;
                }
            };
            let (mut canonical_launch, resolved_launch) =
                match super::agent_action_tools::resolve_workspace_task_launch(
                    self,
                    params.workspace_id.as_str(),
                    root_thread.model_provider.as_str(),
                    root_thread.model.as_str(),
                    params.launch.as_ref(),
                    None,
                    request_id.as_str(),
                )
                .await
                {
                    Ok(resolved) => resolved,
                    Err(error) => {
                        self.send_error(
                            connection_id,
                            crate::public_error::agent_rpc_error(
                                Some(request_id),
                                INVALID_PARAMS_CODE,
                                pioneer_protocol::PublicErrorCode::InvalidInput,
                                pioneer_protocol::PublicErrorStage::Admission,
                                format!("invalid Task agent launch: {error:#}"),
                            ),
                        )
                        .await;
                        return;
                    }
                };
            let normalized_launch = match self
                .normalize_new_task_launch_capabilities(
                    params.workspace_id.as_str(),
                    &mut canonical_launch,
                )
                .await
            {
                Ok(normalized) => normalized,
                Err(error) => {
                    self.send_error(
                        connection_id,
                        crate::public_error::agent_rpc_error(
                            Some(request_id),
                            INVALID_PARAMS_CODE,
                            pioneer_protocol::PublicErrorCode::InvalidInput,
                            pioneer_protocol::PublicErrorStage::Admission,
                            format!("invalid Task capabilities: {error:#}"),
                        ),
                    )
                    .await;
                    return;
                }
            };
            params.launch = Some(canonical_launch);
            resolved_task_launch = resolved_launch;
            let mut execution_request =
                match crate::authorization::ExecutionAdmissionRequest::for_task(
                    &params,
                    root_thread_id,
                    root_thread.model_provider.as_str(),
                    root_thread.model.as_str(),
                    None,
                ) {
                    Ok(request) => request,
                    Err(_error) => {
                        self.send_error(
                            connection_id,
                            crate::public_error::expected_agent_rpc_error(
                                Some(request_id),
                                INVALID_REQUEST_CODE,
                                pioneer_protocol::PublicErrorCode::InvalidInput,
                                pioneer_protocol::PublicErrorStage::Admission,
                                "task_create",
                                "invalid_execution_intent",
                            ),
                        )
                        .await;
                        return;
                    }
                };
            execution_request.capabilities = normalized_launch.execution;
            if !matches!(
                execution_request.execution_backend,
                Some(pioneer_protocol::AgentExecutionBackend::CLIAgentRuntime { .. })
                    | Some(pioneer_protocol::AgentExecutionBackend::ACPAgentRuntime { .. })
            ) {
                let authority = match self.provider_registry.authority_fingerprint_for_workspace(
                    params.workspace_id.as_str(),
                    execution_request.provider.as_str(),
                ) {
                    Ok(authority) => authority,
                    Err(error) => {
                        tracing::warn!(
                            error = %format!("{error:#}"),
                            "provider authority resolution failed during task admission"
                        );
                        self.send_error(
                            connection_id,
                            task_authorization_unavailable(
                                request_id,
                                ResourceAction::TaskCreate,
                                "execution_intent",
                                "execution",
                            ),
                        )
                        .await;
                        return;
                    }
                };
                execution_request.provider_authority_fingerprint =
                    Some(authority.as_str().to_owned());
            }
            let policy_revision = match self.authorization_invalidation_hub.current_revision().await
            {
                Ok(revision) => revision,
                Err(_) => {
                    self.send_error(
                        connection_id,
                        task_authorization_unavailable(
                            request_id,
                            ResourceAction::TaskCreate,
                            "execution_intent",
                            "execution",
                        ),
                    )
                    .await;
                    return;
                }
            };
            let requested_permission_cap = params
                .agent_spec
                .as_ref()
                .and_then(|spec| spec.permission_cap.as_ref());
            let admitted_context = match crate::authorization::ExecutionAdmissionService::new(
                self.crud_store.as_ref().clone(),
            )
            .admit_context(
                request_context.principal(),
                policy_revision,
                &execution_request,
                requested_permission_cap,
            )
            .await
            {
                Ok(context) => context,
                Err(_) => {
                    self.send_error(
                        connection_id,
                        crate::authorization::AuthorizationExternalError::Forbidden
                            .response(request_id),
                    )
                    .await;
                    return;
                }
            };
            let authorization_context_json = match admitted_context.to_persisted_json() {
                Ok(json) => json,
                Err(_) => {
                    self.send_error(
                        connection_id,
                        task_authorization_unavailable(
                            request_id,
                            ResourceAction::TaskCreate,
                            "execution_intent",
                            "persistence",
                        ),
                    )
                    .await;
                    return;
                }
            };
            if let Some((identity, profile)) = resolved_task_launch.as_ref() {
                let child_skill_ids = match admitted_context
                    .granted_skill_ids()
                    .iter()
                    .map(|id| pioneer_protocol::SkillId::new(id.clone()))
                    .collect::<Result<Vec<_>, _>>()
                {
                    Ok(ids) => ids,
                    Err(_) => {
                        self.send_error(
                            connection_id,
                            task_authorization_unavailable(
                                request_id,
                                ResourceAction::TaskCreate,
                                "agent_authorization",
                                "child_launch_skill_grant",
                            ),
                        )
                        .await;
                        return;
                    }
                };
                let child_launch_grant =
                    match super::agent_action_tools::current_workspace_child_launch_ceiling(
                        self,
                        params.workspace_id.as_str(),
                        identity,
                        profile,
                        &admitted_context,
                        true,
                        child_skill_ids,
                        admitted_context
                            .granted_mcp_server_capability_ids()
                            .to_vec(),
                        admitted_context.permission_profile_cap().clone(),
                    )
                    .await
                    {
                        Ok(grant) => grant,
                        Err(_) => {
                            self.send_error(
                                connection_id,
                                task_authorization_unavailable(
                                    request_id,
                                    ResourceAction::TaskCreate,
                                    "agent_authorization",
                                    "child_launch_grant",
                                ),
                            )
                            .await;
                            return;
                        }
                    };
                task_agent_authorization_grant = Some(
                    match crate::authorization::derive_task_agent_authorization_grant_seed(
                        identity.id.clone(),
                        admitted_context.root_thread_id(),
                        "thread_agent",
                        policy_revision,
                        child_launch_grant,
                    ) {
                        Ok(grant) => grant,
                        Err(_) => {
                            self.send_error(
                                connection_id,
                                task_authorization_unavailable(
                                    request_id,
                                    ResourceAction::TaskCreate,
                                    "agent_authorization",
                                    "launch_grant",
                                ),
                            )
                            .await;
                            return;
                        }
                    },
                );
            }
            task_execution_admission = Some(pioneer_tasks::TaskExecutionAdmissionSeed {
                workspace_id: admitted_context.workspace_id().to_owned(),
                root_thread_id: admitted_context.root_thread_id().to_owned(),
                initiating_principal_id: admitted_context.initiating_principal_id().to_string(),
                authorization_context_json,
                role_key: admitted_context.role_key().to_owned(),
                policy_fingerprint: admitted_context.policy_fingerprint().to_owned(),
                execution_resources: crate::authorization::AuthorizationService::new()
                    .execution_resource_policy(
                        request_context.principal().kind,
                        request_context.principal().role_key.as_ref(),
                    )
                    .expect("admitted Task role must have execution resources"),
                task_resources: crate::authorization::AuthorizationService::new()
                    .task_resource_budget(
                        request_context.principal().kind,
                        request_context.principal().role_key.as_ref(),
                    )
                    .expect("admitted Task role must have a Task resource budget"),
            });
        }
        let mut context = match self
            .task_create_context_for_destination(&params, None, Some(request_context.principal()))
            .await
        {
            Ok(context) => context,
            Err(error) => {
                self.send_error(
                    connection_id,
                    task_public_error(
                        Some(request_id),
                        pioneer_protocol::PublicErrorStage::Preparation,
                        format!("failed to freeze task context: {error:#}"),
                    ),
                )
                .await;
                return;
            }
        };
        context.actor_id = Some(request_context.principal().principal_id.to_string());
        context.launch_selection = params.launch.clone();
        if let Some((identity, profile)) = resolved_task_launch {
            context.resolved_launch_identity = Some(identity);
            context.resolved_launch_profile = Some(profile);
        }
        if let Err(error) = crate::compaction::native_budget::freeze_task_context(
            self,
            &params.workspace_id,
            None,
            false,
            &mut context,
        )
        .await
        {
            self.send_error(
                connection_id,
                task_public_error(
                    Some(request_id),
                    pioneer_protocol::PublicErrorStage::Preparation,
                    format!("Native Task context: {error:#}"),
                ),
            )
            .await;
            return;
        }
        context.agent_authorization_grant = task_agent_authorization_grant;
        context.execution_admission = task_execution_admission;
        if let Some(seed) = context.execution_admission.as_ref()
            && self
                .validate_task_execution_admission_seed(seed)
                .await
                .is_err()
        {
            self.send_error(
                connection_id,
                task_authorization_unavailable(
                    request_id,
                    ResourceAction::TaskCreate,
                    "execution_intent",
                    "durable_start",
                ),
            )
            .await;
            return;
        }
        if crate::task_tools::is_webhook_trigger(&params.trigger.spec) {
            // Native RPC has no task-create mutation receipt. Keep this request's
            // provisioning outside the Task transaction, with a dedicated ref.
            let secret_ref = pioneer_protocol::generate_id(21);
            if self
                .gateway_secrets
                .ensure_webhook_secret(&secret_ref)
                .is_err()
            {
                self.send_error(
                    connection_id,
                    task_public_error(
                        Some(request_id),
                        pioneer_protocol::PublicErrorStage::Preparation,
                        "task webhook provisioning unavailable",
                    ),
                )
                .await;
                return;
            }
            context.webhook_secret_ref = Some(secret_ref);
        }
        match message_future(self.task_runtime.service().create_task(context, params)).await {
            Ok(response_payload) => {
                let output = async {
                    let mut output = serde_json::to_value(&response_payload)?;
                    crate::task_tools::enrich_task_webhook_output(
                        self,
                        std::slice::from_ref(&response_payload.trigger),
                        &mut output,
                    )
                    .await?;
                    anyhow::Ok(output)
                }
                .await;
                match output {
                    Ok(output) => {
                        self.send_task_response(connection_id, request_id, &output)
                            .await
                    }
                    Err(_) => {
                        self.send_error(
                            connection_id,
                            task_public_error(
                                Some(request_id),
                                pioneer_protocol::PublicErrorStage::Observation,
                                "task webhook address unavailable",
                            ),
                        )
                        .await
                    }
                }
            }
            Err(error) => {
                self.send_error(
                    connection_id,
                    task_public_error(
                        Some(request_id),
                        pioneer_protocol::PublicErrorStage::Persistence,
                        format!("failed to create task: {error:#}"),
                    ),
                )
                .await;
            }
        }
    }

    pub(super) async fn task_get(
        &self,
        request_context: &RequestContext,
        authorized_task: Option<&crate::authorization::AuthorizedTask>,
        request_id: RequestId,
        params: TaskGetParams,
    ) {
        if !self
            .require_scoped_task_proof(
                request_context,
                &request_id,
                authorized_task,
                params.task_id.as_str(),
                ResourceAction::TaskRead,
            )
            .await
        {
            return;
        }
        let Some(workspace_id) = authorized_task.map(|proof| proof.workspace_id()) else {
            self.send_error(
                request_context.connection_id(),
                task_authorization_unavailable(
                    request_id,
                    ResourceAction::TaskRead,
                    "task",
                    "observation",
                ),
            )
            .await;
            return;
        };
        let Some(_observation) = self
            .acquire_task_observation_page(request_context, &request_id, workspace_id)
            .await
        else {
            return;
        };
        let connection_id = request_context.connection_id();
        let operator_allowed = self
            .task_projection_action_allowed(
                request_context,
                Some(params.task_id.as_str()),
                None,
                ResourceAction::TaskReadOperator,
            )
            .await;
        match self.task_runtime.service().get_task(params).await {
            Ok(mut response_payload) => {
                if let Err(error) = crate::task_projection::observe_revision_recovery(
                    self.crud_store.as_ref(),
                    &mut response_payload,
                )
                .await
                {
                    self.send_error(
                        connection_id,
                        task_public_error(
                            Some(request_id),
                            pioneer_protocol::PublicErrorStage::Observation,
                            format!("failed to observe Task revision recovery: {error:#}"),
                        ),
                    )
                    .await;
                    return;
                }
                let mut projected =
                    crate::task_projection::project_task_get(&response_payload, operator_allowed);
                let review_allowed = self
                    .task_projection_action_allowed(
                        request_context,
                        Some(&response_payload.task.id),
                        None,
                        ResourceAction::TaskReview,
                    )
                    .await;
                let cancel_allowed = self
                    .task_projection_action_allowed(
                        request_context,
                        Some(&response_payload.task.id),
                        None,
                        ResourceAction::TaskCancel,
                    )
                    .await;
                for review in &mut projected.review_required {
                    review.allowed_actions = if review_allowed {
                        if let Some(candidate) = response_payload
                            .result_candidates
                            .iter()
                            .find(|candidate| candidate.id == review.candidate.id)
                        {
                            self.task_runtime
                                .service()
                                .candidate_review_actions(
                                    Self::task_mutation_context(request_context),
                                    candidate,
                                )
                                .await
                        } else {
                            Vec::new()
                        }
                    } else {
                        Vec::new()
                    };
                    if cancel_allowed {
                        review
                            .allowed_actions
                            .push(pioneer_protocol::TaskWaitReviewAction::TaskCancel);
                    }
                    if !review
                        .allowed_actions
                        .contains(&pioneer_protocol::TaskWaitReviewAction::TaskRevise)
                        && review.revision_blocked_reason.is_none()
                    {
                        review.revision_blocked_reason =
                            Some(pioneer_protocol::TaskWaitRevisionBlockedReason::ReviewNotAllowed);
                    }
                }
                let output = async {
                    let mut output = serde_json::to_value(&projected)?;
                    crate::task_tools::enrich_task_webhook_output(
                        self,
                        &response_payload.triggers,
                        &mut output,
                    )
                    .await?;
                    anyhow::Ok(output)
                }
                .await;
                match output {
                    Ok(output) => {
                        self.send_task_response(connection_id, request_id, &output)
                            .await
                    }
                    Err(_) => {
                        self.send_error(
                            connection_id,
                            task_public_error(
                                Some(request_id),
                                pioneer_protocol::PublicErrorStage::Observation,
                                "task webhook address unavailable",
                            ),
                        )
                        .await
                    }
                }
            }
            Err(error) => {
                self.send_error(
                    connection_id,
                    task_public_error(
                        Some(request_id),
                        pioneer_protocol::PublicErrorStage::Observation,
                        format!("failed to get task: {error:#}"),
                    ),
                )
                .await;
            }
        }
    }

    pub(super) async fn task_list(
        &self,
        request_context: &RequestContext,
        request_id: RequestId,
        params: TaskListParams,
    ) {
        let connection_id = request_context.connection_id();
        let Some(observation) = self
            .acquire_task_observation_page(
                request_context,
                &request_id,
                params.workspace_id.as_str(),
            )
            .await
        else {
            return;
        };
        let access = match self
            .task_root_access_filter(request_context, params.workspace_id.as_str())
            .await
        {
            Ok(access) => access,
            Err(_) => {
                self.send_error(
                    connection_id,
                    task_authorization_unavailable(
                        request_id,
                        ResourceAction::TaskRead,
                        "task",
                        "read",
                    ),
                )
                .await;
                return;
            }
        };
        let response = match access.as_ref() {
            Some(access) => {
                self.task_runtime
                    .service()
                    .list_tasks_scoped_with_budget(params, access, observation.budget)
                    .await
            }
            None => {
                self.task_runtime
                    .service()
                    .list_tasks_with_budget(params, observation.budget)
                    .await
            }
        };
        match response {
            Ok(response_payload) => {
                let projected = crate::task_projection::project_task_list(&response_payload);
                self.send_task_response(connection_id, request_id, &projected)
                    .await
            }
            Err(error) => {
                self.send_error(
                    connection_id,
                    task_public_error(
                        Some(request_id),
                        pioneer_protocol::PublicErrorStage::Observation,
                        format!("failed to list tasks: {error:#}"),
                    ),
                )
                .await;
            }
        }
    }

    pub(super) async fn task_tree(
        &self,
        request_context: &RequestContext,
        authorized_task: Option<&crate::authorization::AuthorizedTask>,
        request_id: RequestId,
        params: TaskTreeTaskParams,
    ) {
        if !self
            .require_scoped_task_proof(
                request_context,
                &request_id,
                authorized_task,
                params.task_id.as_str(),
                ResourceAction::TaskRead,
            )
            .await
        {
            return;
        }
        let Some(workspace_id) = authorized_task.map(|proof| proof.workspace_id()) else {
            self.send_error(
                request_context.connection_id(),
                task_authorization_unavailable(
                    request_id,
                    ResourceAction::TaskRead,
                    "task",
                    "observation",
                ),
            )
            .await;
            return;
        };
        let Some(observation) = self
            .acquire_task_observation_page(request_context, &request_id, workspace_id)
            .await
        else {
            return;
        };
        let connection_id = request_context.connection_id();
        let operator_allowed = self
            .task_projection_action_allowed(
                request_context,
                Some(params.task_id.as_str()),
                None,
                ResourceAction::TaskReadOperator,
            )
            .await;
        match self
            .task_runtime
            .service()
            .get_task_tree_with_budget(params, observation.budget)
            .await
        {
            Ok(response_payload) => {
                let projected =
                    crate::task_projection::project_task_tree(&response_payload, operator_allowed);
                self.send_task_response(connection_id, request_id, &projected)
                    .await
            }
            Err(error) => {
                self.send_error(
                    connection_id,
                    task_public_error(
                        Some(request_id),
                        pioneer_protocol::PublicErrorStage::Observation,
                        format!("failed to get task tree: {error:#}"),
                    ),
                )
                .await;
            }
        }
    }

    pub(super) async fn task_events(
        &self,
        request_context: &RequestContext,
        authorized_task: Option<&crate::authorization::AuthorizedTask>,
        request_id: RequestId,
        params: TaskEventsParams,
    ) {
        if !self
            .require_scoped_task_proof(
                request_context,
                &request_id,
                authorized_task,
                params.task_id.as_str(),
                ResourceAction::TaskRead,
            )
            .await
        {
            return;
        }
        let Some(workspace_id) = authorized_task.map(|proof| proof.workspace_id()) else {
            self.send_error(
                request_context.connection_id(),
                task_authorization_unavailable(
                    request_id,
                    ResourceAction::TaskRead,
                    "task",
                    "observation",
                ),
            )
            .await;
            return;
        };
        let Some(observation) = self
            .acquire_task_observation_page(request_context, &request_id, workspace_id)
            .await
        else {
            return;
        };
        let connection_id = request_context.connection_id();
        let operator_allowed = self
            .task_projection_action_allowed(
                request_context,
                Some(params.task_id.as_str()),
                None,
                ResourceAction::TaskReadOperator,
            )
            .await;
        match self
            .task_runtime
            .service()
            .get_task_events_with_budget(params, observation.budget)
            .await
        {
            Ok(response_payload) => {
                let projected = crate::task_projection::project_task_events(
                    &response_payload,
                    operator_allowed,
                );
                self.send_task_response(connection_id, request_id, &projected)
                    .await
            }
            Err(error) => {
                self.send_error(
                    connection_id,
                    task_public_error(
                        Some(request_id),
                        pioneer_protocol::PublicErrorStage::Observation,
                        format!("failed to get task events: {error:#}"),
                    ),
                )
                .await;
            }
        }
    }

    pub(super) async fn task_wait(
        &self,
        request_context: &RequestContext,
        authorized_tasks: Option<&[crate::authorization::AuthorizedTask]>,
        request_id: RequestId,
        params: TaskWaitParams,
    ) {
        if !self
            .require_scoped_task_batch_proof(
                request_context,
                &request_id,
                authorized_tasks,
                &params,
                ResourceAction::TaskRead,
            )
            .await
        {
            return;
        }
        let connection_id = request_context.connection_id();
        let wait_context = pioneer_tasks::TaskWaitContext {
            actor_id: Some(request_context.principal().principal_id.to_string()),
            task_resource_budget: crate::authorization::AuthorizationService::new()
                .task_resource_budget(
                    request_context.principal().kind,
                    request_context.principal().role_key.as_ref(),
                ),
            confirmed_activity: None,
        };
        let result = self
            .task_runtime
            .service()
            .wait_tasks(wait_context, params.clone())
            .await;
        match result {
            Ok(response_payload) => {
                let projected = crate::task_projection::project_task_wait(&response_payload);
                let encoded = match JsonRpcResponse::from_result(request_id.clone(), &projected)
                    .and_then(|response| serde_json::to_string(&response))
                {
                    Ok(encoded) => encoded,
                    Err(error) => {
                        self.send_error(
                            connection_id,
                            task_public_error(
                                None,
                                pioneer_protocol::PublicErrorStage::Delivery,
                                format!("failed to encode task response: {error}"),
                            ),
                        )
                        .await;
                        return;
                    }
                };
                // The initial proof only admits the wait. Re-resolve the same
                // targets after waiting AND encoding, under current access/policy.
                let Some(current) = self
                    .reauthorize_task_wait(request_context, &request_id, &params)
                    .await
                else {
                    return;
                };
                // No queue await after the final connection/access gate. An
                // overloaded or closed outbound retires the socket fail-closed.
                if !matches!(
                    self.session_manager
                        .try_send_wait_response(connection_id, current.principal(), encoded)
                        .await,
                    Ok(true)
                ) {
                    self.session_manager
                        .unregister_connection(connection_id)
                        .await;
                }
            }
            Err(error) => {
                if self
                    .reauthorize_task_wait(request_context, &request_id, &params)
                    .await
                    .is_none()
                {
                    return;
                }
                self.send_error(
                    connection_id,
                    task_public_error(
                        Some(request_id),
                        pioneer_protocol::PublicErrorStage::Observation,
                        format!("failed to wait for task: {error:#}"),
                    ),
                )
                .await;
            }
        }
    }

    async fn reauthorize_task_wait(
        &self,
        original: &RequestContext,
        request_id: &RequestId,
        params: &TaskWaitParams,
    ) -> Option<crate::request_context::ConnectionContext> {
        let current = self
            .session_manager
            .connection_context(original.connection_id())
            .await
            .ok()?;
        let expected = original.principal();
        let principal = current.principal();
        // Connection IDs are monotonic; additionally retain the original auth
        // identity. A same-socket access renewal is allowed, a new session isn't.
        if principal.gateway_id != expected.gateway_id
            || principal.principal_id != expected.principal_id
            || principal.device_id != expected.device_id
            || principal.session_id != expected.session_id
        {
            return None;
        }
        let termination = self
            .session_manager
            .connection_termination_receiver(original.connection_id())
            .await
            .ok()?;
        let expired = crate::helpers::unix_timestamp_secs()
            .map_or(true, |now| now >= principal.access_expires_at_unix);
        let invalid_lease = if let Some(auth) = &self.auth_service {
            auth.validate_session_lease(principal).await.is_err()
        } else {
            false
        };
        let terminated = termination.borrow().is_some();
        if terminated || expired || invalid_lease {
            self.send_error(
                original.connection_id(),
                crate::authorization::AuthorizationExternalError::NotFound
                    .response(request_id.clone()),
            )
            .await;
            return None;
        }
        let context = RequestContext::new(
            &current,
            Some(request_id.clone()),
            crate::request_context::CanonicalMethod::rpc(methods::TASK_WAIT),
        );
        let request = JsonRpcRequest {
            jsonrpc: JSONRPC_VERSION.to_owned(),
            id: request_id.clone(),
            method: methods::TASK_WAIT.to_owned(),
            params: Some(serde_json::to_value(params).ok()?),
        };
        match self.authorize_normal_request(&context, &request).await {
            Ok(_) => Some(current),
            Err(error) => {
                self.send_error(original.connection_id(), error).await;
                None
            }
        }
    }

    pub(super) async fn task_accept(
        &self,
        request_context: &RequestContext,
        authorized_task: Option<&crate::authorization::AuthorizedTask>,
        request_id: RequestId,
        params: TaskAcceptParams,
    ) {
        let mut closing = Closing::current(Phase::ReviewRequest);
        if !self
            .require_scoped_task_proof(
                request_context,
                &request_id,
                authorized_task,
                params.task_id.as_str(),
                ResourceAction::TaskReview,
            )
            .await
        {
            closing.finish(Fact::Rejected);
            return;
        }
        let connection_id = request_context.connection_id();
        let context = Self::task_mutation_context(request_context);
        match closing
            .correlation()
            .scope(message_future(
                self.task_runtime
                    .service()
                    .accept_task_result_candidate(context, params),
            ))
            .await
        {
            Ok(response_payload) => {
                closing.finish(Fact::Returned); // RPC service result alone is not destination delivery
                self.send_task_response(connection_id, request_id, &response_payload)
                    .await
            }
            Err(error) => {
                self.send_error(
                    connection_id,
                    task_public_error(
                        Some(request_id),
                        pioneer_protocol::PublicErrorStage::Persistence,
                        format!("failed to accept task result: {error:#}"),
                    ),
                )
                .await;
            }
        }
    }

    pub(super) async fn task_revise(
        &self,
        request_context: &RequestContext,
        authorized_task: Option<&crate::authorization::AuthorizedTask>,
        request_id: RequestId,
        params: TaskReviseParams,
    ) {
        if !self
            .require_scoped_task_proof(
                request_context,
                &request_id,
                authorized_task,
                params.task_id.as_str(),
                ResourceAction::TaskReview,
            )
            .await
        {
            return;
        }
        let connection_id = request_context.connection_id();
        let context = Self::task_mutation_context(request_context);
        let response_payload = match message_future(
            self.task_runtime
                .service()
                .revise_task_result_candidate(context, params),
        )
        .await
        {
            Ok(revised) => {
                let task_agent_executor = self.task_agent_executor.clone();
                message_fresh_task(async move {
                    task_agent_executor.dispatch_revision_turn(revised).await
                })
                .await
                .context("task revision dispatch task failed")
                .and_then(|result| result)
            }
            Err(error) => Err(error),
        };
        match response_payload {
            Ok(response_payload) => {
                self.send_task_response(connection_id, request_id, &response_payload)
                    .await
            }
            Err(error) => {
                self.send_error(
                    connection_id,
                    task_revision_error_response(request_id, error),
                )
                .await;
            }
        }
    }

    pub(super) async fn task_cancel(
        &self,
        request_context: &RequestContext,
        authorized_task: Option<&crate::authorization::AuthorizedTask>,
        request_id: RequestId,
        params: TaskCancelParams,
    ) {
        if !self
            .require_scoped_task_proof(
                request_context,
                &request_id,
                authorized_task,
                params.task_id.as_str(),
                ResourceAction::TaskCancel,
            )
            .await
        {
            return;
        }
        let connection_id = request_context.connection_id();
        match message_future(
            self.task_runtime
                .service()
                .cancel_task(Self::task_mutation_context(request_context), params),
        )
        .await
        {
            Ok(response_payload) => {
                self.send_task_response(connection_id, request_id, &response_payload)
                    .await
            }
            Err(error) => {
                self.send_error(
                    connection_id,
                    task_public_error(
                        Some(request_id),
                        pioneer_protocol::PublicErrorStage::Persistence,
                        format!("failed to cancel task: {error:#}"),
                    ),
                )
                .await;
            }
        }
    }

    pub(super) async fn task_finish(
        &self,
        request_context: &RequestContext,
        authorized_task: Option<&crate::authorization::AuthorizedTask>,
        request_id: RequestId,
        params: TaskFinishParams,
    ) {
        if !self
            .require_scoped_task_proof(
                request_context,
                &request_id,
                authorized_task,
                params.task_id.as_str(),
                ResourceAction::TaskScheduleManage,
            )
            .await
        {
            return;
        }
        let connection_id = request_context.connection_id();
        match message_future(
            self.task_runtime
                .service()
                .finish_task(Self::task_mutation_context(request_context), params),
        )
        .await
        {
            Ok(response_payload) => {
                self.send_task_response(connection_id, request_id, &response_payload)
                    .await
            }
            Err(error) => {
                self.send_error(
                    connection_id,
                    task_public_error(
                        Some(request_id),
                        pioneer_protocol::PublicErrorStage::Persistence,
                        format!("failed to finish task: {error:#}"),
                    ),
                )
                .await;
            }
        }
    }

    pub(super) async fn task_detach(
        &self,
        request_context: &RequestContext,
        authorized_task: Option<&crate::authorization::AuthorizedTask>,
        request_id: RequestId,
        params: TaskDetachParams,
    ) {
        if !self
            .require_scoped_task_proof(
                request_context,
                &request_id,
                authorized_task,
                params.task_id.as_str(),
                ResourceAction::TaskDetach,
            )
            .await
        {
            return;
        }
        let connection_id = request_context.connection_id();
        match message_future(
            self.task_runtime
                .service()
                .detach_task(Self::task_mutation_context(request_context), params),
        )
        .await
        {
            Ok(response_payload) => {
                self.send_task_response(connection_id, request_id, &response_payload)
                    .await
            }
            Err(error) => {
                self.send_error(
                    connection_id,
                    task_public_error(
                        Some(request_id),
                        pioneer_protocol::PublicErrorStage::Persistence,
                        format!("failed to detach task: {error:#}"),
                    ),
                )
                .await;
            }
        }
    }

    pub(super) async fn task_reschedule(
        &self,
        request_context: &RequestContext,
        authorized_task: Option<&crate::authorization::AuthorizedTask>,
        request_id: RequestId,
        params: TaskRescheduleParams,
    ) {
        if !self
            .require_scoped_task_proof(
                request_context,
                &request_id,
                authorized_task,
                params.task_id.as_str(),
                ResourceAction::TaskScheduleManage,
            )
            .await
        {
            return;
        }
        let connection_id = request_context.connection_id();
        if let Some(policy) = params.trigger.spec.dependency() {
            let allowed = match self
                .crud_store
                .get_task_execution_admission(&params.task_id)
                .await
            {
                Ok(Some(admission)) => self
                    .authorize_task_subscription_sources(
                        request_context.principal(),
                        &admission.workspace_id,
                        &admission.root_thread_id,
                        policy,
                    )
                    .await
                    .unwrap_or(false),
                _ => false,
            };
            if !allowed {
                self.send_error(
                    connection_id,
                    crate::authorization::AuthorizationExternalError::Forbidden
                        .response(request_id),
                )
                .await;
                return;
            }
        }
        match message_future(
            self.task_runtime
                .service()
                .reschedule_task(Self::task_mutation_context(request_context), params),
        )
        .await
        {
            Ok(response_payload) => {
                self.send_task_response(connection_id, request_id, &response_payload)
                    .await
            }
            Err(error) => {
                self.send_error(
                    connection_id,
                    task_public_error(
                        Some(request_id),
                        pioneer_protocol::PublicErrorStage::Persistence,
                        format!("failed to reschedule task: {error:#}"),
                    ),
                )
                .await;
            }
        }
    }

    pub(super) async fn task_pause(
        &self,
        request_context: &RequestContext,
        authorized_task: Option<&crate::authorization::AuthorizedTask>,
        request_id: RequestId,
        params: TaskPauseParams,
    ) {
        if !self
            .require_scoped_task_proof(
                request_context,
                &request_id,
                authorized_task,
                params.task_id.as_str(),
                ResourceAction::TaskScheduleManage,
            )
            .await
        {
            return;
        }
        let connection_id = request_context.connection_id();
        match message_future(
            self.task_runtime
                .service()
                .pause_task(Self::task_mutation_context(request_context), params),
        )
        .await
        {
            Ok(response_payload) => {
                self.send_task_response(connection_id, request_id, &response_payload)
                    .await
            }
            Err(error) => {
                self.send_error(
                    connection_id,
                    task_public_error(
                        Some(request_id),
                        pioneer_protocol::PublicErrorStage::Persistence,
                        format!("failed to pause task: {error:#}"),
                    ),
                )
                .await;
            }
        }
    }

    pub(super) async fn task_resume(
        &self,
        request_context: &RequestContext,
        authorized_task: Option<&crate::authorization::AuthorizedTask>,
        request_id: RequestId,
        params: TaskResumeParams,
    ) {
        if !self
            .require_scoped_task_proof(
                request_context,
                &request_id,
                authorized_task,
                params.task_id.as_str(),
                ResourceAction::TaskScheduleManage,
            )
            .await
        {
            return;
        }
        let connection_id = request_context.connection_id();
        if let Some(turn_id) = params.retry_revision_turn_id.as_deref() {
            match message_future(self.task_agent_executor.retry_blocked_revision(
                &params.task_id,
                turn_id,
                None,
            ))
            .await
            {
                Ok(response) => {
                    self.send_task_response(connection_id, request_id, &response)
                        .await
                }
                Err(error) => {
                    let response = if let Some(blocker) =
                        error.downcast_ref::<pioneer_protocol::TaskRevisionRetryBlocker>()
                    {
                        let mut public = crate::public_error::build_public_error(
                            pioneer_protocol::PublicErrorCode::Conflict,
                            pioneer_protocol::PublicErrorStage::Execution,
                        );
                        public.message = blocker.message().to_owned();
                        public.retryable = false;
                        crate::public_error::rpc_error_from_public_error(
                            Some(request_id),
                            INVALID_REQUEST_CODE,
                            public,
                        )
                    } else if error.is::<pioneer_crud::ExecutionAdmissionQuotaExhausted>() {
                        let mut public = crate::public_error::build_public_error(
                            pioneer_protocol::PublicErrorCode::ResourceExhausted,
                            pioneer_protocol::PublicErrorStage::Execution,
                        );
                        public.message =
                            "Task execution quota is full. Retry when capacity is available."
                                .to_owned();
                        public.retryable = true;
                        crate::public_error::rpc_error_from_public_error(
                            Some(request_id),
                            INVALID_REQUEST_CODE,
                            public,
                        )
                    } else {
                        task_public_error(
                            Some(request_id),
                            pioneer_protocol::PublicErrorStage::Execution,
                            format!("failed to restart Task revision: {error:#}"),
                        )
                    };
                    self.send_error(connection_id, response).await;
                }
            }
            return;
        }

        let execution_admission = match self
            .task_execution_readmission_seed(
                request_context.principal(),
                authorized_task.and_then(|proof| proof.root_thread_id()),
                params.task_id.as_str(),
                None,
            )
            .await
        {
            Ok(admission) => admission,
            Err(_) => {
                self.send_error(
                    connection_id,
                    task_authorization_unavailable(
                        request_id,
                        ResourceAction::TaskCreate,
                        "execution_intent",
                        "readmission",
                    ),
                )
                .await;
                return;
            }
        };
        let mut mutation_context = Self::task_mutation_context(request_context);
        mutation_context.execution_admission = execution_admission;
        match message_future(
            self.task_runtime
                .service()
                .resume_task(mutation_context, params),
        )
        .await
        {
            Ok(response_payload) => {
                self.send_task_response(connection_id, request_id, &response_payload)
                    .await
            }
            Err(error) => {
                self.send_error(
                    connection_id,
                    task_public_error(
                        Some(request_id),
                        pioneer_protocol::PublicErrorStage::Persistence,
                        format!("failed to resume task: {error:#}"),
                    ),
                )
                .await;
            }
        }
    }

    pub(super) async fn task_agenda(
        &self,
        request_context: &RequestContext,
        request_id: RequestId,
        params: TaskAgendaParams,
    ) {
        let connection_id = request_context.connection_id();
        let Some(observation) = self
            .acquire_task_observation_page(
                request_context,
                &request_id,
                params.workspace_id.as_str(),
            )
            .await
        else {
            return;
        };
        let access = match self
            .task_root_access_filter(request_context, params.workspace_id.as_str())
            .await
        {
            Ok(access) => access,
            Err(_) => {
                self.send_error(
                    connection_id,
                    task_authorization_unavailable(
                        request_id,
                        ResourceAction::TaskRead,
                        "task",
                        "read",
                    ),
                )
                .await;
                return;
            }
        };
        let response = match access.as_ref() {
            Some(access) => {
                message_future(self.task_runtime.service().list_agenda_scoped_with_budget(
                    params,
                    access,
                    observation.budget,
                ))
                .await
            }
            None => {
                message_future(
                    self.task_runtime
                        .service()
                        .list_agenda_with_budget(params, observation.budget),
                )
                .await
            }
        };
        match response {
            Ok(response_payload) => {
                let projected = crate::task_projection::project_task_agenda(&response_payload);
                self.send_task_response(connection_id, request_id, &projected)
                    .await
            }
            Err(error) => {
                self.send_error(
                    connection_id,
                    task_public_error(
                        Some(request_id),
                        pioneer_protocol::PublicErrorStage::Observation,
                        format!("failed to list task agenda: {error:#}"),
                    ),
                )
                .await;
            }
        }
    }

    pub(super) async fn task_deliveries(
        &self,
        request_context: &RequestContext,
        request_id: RequestId,
        params: TaskDeliveriesParams,
    ) {
        let connection_id = request_context.connection_id();
        let Some(observation) = self
            .acquire_task_observation_page(
                request_context,
                &request_id,
                params.workspace_id.as_str(),
            )
            .await
        else {
            return;
        };
        let operator_task_id = params.task_id.clone();
        let operator_workspace_id = params.workspace_id.clone();
        let operator_allowed = self
            .task_projection_action_allowed(
                request_context,
                operator_task_id.as_deref(),
                Some(operator_workspace_id.as_str()),
                ResourceAction::TaskReadOperator,
            )
            .await;
        let access = match self
            .task_root_access_filter(request_context, params.workspace_id.as_str())
            .await
        {
            Ok(access) => access,
            Err(_) => {
                self.send_error(
                    connection_id,
                    task_authorization_unavailable(
                        request_id,
                        ResourceAction::TaskRead,
                        "task",
                        "read",
                    ),
                )
                .await;
                return;
            }
        };
        let response = match access.as_ref() {
            Some(access) => {
                self.task_runtime
                    .service()
                    .list_deliveries_scoped_with_budget(params, access, observation.budget)
                    .await
            }
            None => {
                self.task_runtime
                    .service()
                    .list_deliveries_with_budget(params, observation.budget)
                    .await
            }
        };
        match response {
            Ok(response_payload) => {
                let projected = crate::task_projection::project_task_deliveries(
                    &response_payload,
                    operator_allowed,
                );
                self.send_task_response(connection_id, request_id, &projected)
                    .await
            }
            Err(error) => {
                self.send_error(
                    connection_id,
                    task_public_error(
                        Some(request_id),
                        pioneer_protocol::PublicErrorStage::Observation,
                        format!("failed to list task deliveries: {error:#}"),
                    ),
                )
                .await;
            }
        }
    }

    pub(super) fn send_task_response<'a, T: Serialize + Sync + 'a>(
        &'a self,
        connection_id: ConnectionId,
        request_id: RequestId,
        response_payload: &'a T,
    ) -> MessageFuture<'a, ()> {
        message_future(async move {
            let response = match JsonRpcResponse::from_result(request_id, response_payload) {
                Ok(response) => response,
                Err(error) => {
                    self.send_error(
                        connection_id,
                        task_public_error(
                            None,
                            pioneer_protocol::PublicErrorStage::Delivery,
                            format!("failed to encode task response: {error}"),
                        ),
                    )
                    .await;
                    return;
                }
            };

            if let Err(error) = self.send_json(connection_id, &response).await {
                warn!(
                    connection_id,
                    error = %format!("{error:#}"),
                    "failed to send task response"
                );
            }
        })
    }
}

#[cfg(test)]
mod task_revision_failure_tests {
    use super::*;
    use pioneer_tasks::{TaskStartCause, TaskStartFailure, TaskStartStage};

    #[test]
    fn revision_rpc_reports_unreported_typed_errors_once_and_keeps_projection() {
        for (cause, code, expected_events) in [
            (
                TaskStartCause::Unclassified,
                pioneer_protocol::PublicErrorCode::Internal,
                1,
            ),
            (
                TaskStartCause::Policy,
                pioneer_protocol::PublicErrorCode::PolicyDenied,
                0,
            ),
            (
                TaskStartCause::Validation,
                pioneer_protocol::PublicErrorCode::InvalidInput,
                0,
            ),
        ] {
            for already_reported in [false, true] {
                let ((response, public), events) =
                    crate::public_error::test_support::capture_events(|| {
                        let mut public = crate::public_error::build_public_error(
                            code,
                            pioneer_protocol::PublicErrorStage::Admission,
                        );
                        public.correlation_id = "revision-correlation".to_owned();
                        let failure = TaskStartFailure::new(TaskStartStage::CliAdmission, cause)
                            .with_correlation_id("revision-correlation".to_owned())
                            .with_public_error(public.clone());
                        let failure = if already_reported {
                            failure.report()
                        } else {
                            failure
                        };
                        let request_id = RequestId::new("R".repeat(21)).unwrap();
                        let response = task_revision_error_response(
                            request_id.clone(),
                            anyhow::Error::new(failure).context("PRIVATE_REVISION_CONTEXT"),
                        );
                        assert_eq!(response.id, Some(request_id));
                        (response, public)
                    });
                assert_eq!(events.len(), expected_events);
                assert_eq!(response.error.message, public.message);
                assert_eq!(
                    response.error.data.unwrap()["public_error"],
                    serde_json::to_value(&public).unwrap()
                );
                assert!(
                    !serde_json::to_string(&events)
                        .unwrap()
                        .contains("PRIVATE_REVISION_CONTEXT")
                );
            }
        }
    }

    #[test]
    fn independent_revision_failure_retains_its_own_error_diagnostic() {
        let (_, events) = crate::public_error::test_support::capture_events(|| {
            task_revision_error_response(
                RequestId::new("R".repeat(21)).unwrap(),
                anyhow::anyhow!("independent revision persistence failure"),
            );
        });
        assert_eq!(events.len(), 1);
        assert!(
            serde_json::to_string(&events)
                .unwrap()
                .contains("independent revision persistence failure")
        );
    }
}
