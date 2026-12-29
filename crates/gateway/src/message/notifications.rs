use super::*;
use std::time::Instant;

mod pre_serialization;

// Preserve failed checks until the union of relevant resources is known.
// An unavailable branch is recoverable unless another thread supplied a proof.
#[derive(Default)]
struct ExecutionRecipients {
    authorized: Vec<ConnectionId>,
    unavailable: Vec<(
        ConnectionId,
        Arc<crate::auth::AuthenticatedSessionPrincipal>,
    )>,
}

#[cfg(test)]
pub(super) struct ExecutionAuthFault {
    pub(super) connection: ConnectionId,
    pub(super) method: &'static str,
    pub(super) thread_id: String,
    pub(super) skip: usize,
    pub(super) entered: tokio::sync::oneshot::Sender<()>,
    pub(super) release: tokio::sync::oneshot::Receiver<()>,
}

fn markdown_notification_stream(
    method: &str,
) -> Option<pioneer_observability::GatewayMarkdownStreamKind> {
    match method {
        events::ITEM_AGENT_MESSAGE_DELTA => {
            Some(pioneer_observability::GatewayMarkdownStreamKind::AgentMessage)
        }
        events::ITEM_COMMAND_EXECUTION_OUTPUT_DELTA => {
            Some(pioneer_observability::GatewayMarkdownStreamKind::CommandOutput)
        }
        events::ITEM_FILE_CHANGE_OUTPUT_DELTA => {
            Some(pioneer_observability::GatewayMarkdownStreamKind::FileChange)
        }
        events::ITEM_TOOL_PROGRESS => {
            Some(pioneer_observability::GatewayMarkdownStreamKind::ToolProgress)
        }
        _ => None,
    }
}

fn record_markdown_notification_stage(
    stage: pioneer_observability::GatewayMarkdownStage,
    stream: pioneer_observability::GatewayMarkdownStreamKind,
    outcome: pioneer_observability::GatewayMarkdownOutcome,
    elapsed: std::time::Duration,
    output_bytes: Option<usize>,
) {
    pioneer_observability::record_gateway_markdown_stage(
        pioneer_observability::GatewayMarkdownStageMetric {
            stage,
            stream,
            outcome,
            elapsed,
            input_bytes: None,
            output_bytes,
            block_count: None,
        },
    );
}

impl MessageProcessor {
    pub(super) async fn send_cli_runtime_status_changed_notification(
        &self,
        workspace_id: &str,
        revision: u64,
        runtime: RuntimeSummary,
        removed: bool,
    ) {
        let candidates = self
            .session_manager
            .connection_ids_for_workspace(workspace_id)
            .await;
        if candidates.is_empty() {
            return;
        }

        let notification = CLIRuntimeStatusChangedNotification {
            workspace_id: workspace_id.to_owned(),
            revision,
            removed,
            runtime: runtime.clone(),
        };
        self.send_cli_runtime_notification_to_reauthorized_connections(
            workspace_id,
            runtime.runtime_id.as_str(),
            CliRuntimeNotificationDisclosure::Full,
            events::CLI_RUNTIME_STATUS_CHANGED,
            &notification,
            candidates.clone(),
        )
        .await;

        let collaborator_notification = CLIRuntimeStatusChangedNotification {
            workspace_id: workspace_id.to_owned(),
            revision,
            removed,
            runtime: super::cli_runtime::collaborator_safe_runtime_summary(runtime),
        };
        self.send_cli_runtime_notification_to_reauthorized_connections(
            workspace_id,
            collaborator_notification.runtime.runtime_id.as_str(),
            CliRuntimeNotificationDisclosure::Collaborator,
            events::CLI_RUNTIME_STATUS_CHANGED,
            &collaborator_notification,
            candidates,
        )
        .await;
    }

    async fn send_cli_runtime_notification_to_reauthorized_connections<T: Serialize>(
        &self,
        workspace_id: &str,
        runtime_id: &str,
        disclosure: CliRuntimeNotificationDisclosure,
        method: &str,
        payload: &T,
        candidate_connection_ids: Vec<ConnectionId>,
    ) {
        let serialization_connection_ids = self
            .authorized_cli_runtime_notification_recipients(
                workspace_id,
                runtime_id,
                disclosure,
                candidate_connection_ids,
            )
            .await;
        if serialization_connection_ids.is_empty() {
            return;
        }
        let Some(serialized) = self.serialize_notification(method, payload) else {
            return;
        };
        let connection_ids = self
            .authorized_cli_runtime_notification_recipients(
                workspace_id,
                runtime_id,
                disclosure,
                serialization_connection_ids,
            )
            .await;
        self.send_serialized_notification_to_connections(method, &serialized, connection_ids)
            .await;
    }

    async fn authorized_cli_runtime_notification_recipients(
        &self,
        workspace_id: &str,
        runtime_id: &str,
        disclosure: CliRuntimeNotificationDisclosure,
        candidate_connection_ids: Vec<ConnectionId>,
    ) -> Vec<ConnectionId> {
        let candidates = self
            .authorized_workspace_notification_recipients(workspace_id, candidate_connection_ids)
            .await;
        let authorization = crate::authorization::AuthorizationService::new();
        let mut recipients = Vec::with_capacity(candidates.len());
        for connection_id in candidates {
            let Ok(principal) = self
                .session_manager
                .connection_principal(connection_id)
                .await
            else {
                continue;
            };
            if !authorization.cli_runtime_allowed(
                principal.kind,
                principal.role_key.as_ref(),
                runtime_id,
            ) {
                continue;
            }
            let current_disclosure = match authorization
                .role_disclosure_policy(principal.kind, principal.role_key.as_ref())
            {
                Some(crate::authorization::RoleDisclosurePolicy::Administrative) => {
                    CliRuntimeNotificationDisclosure::Full
                }
                Some(crate::authorization::RoleDisclosurePolicy::Collaborator) => {
                    CliRuntimeNotificationDisclosure::Collaborator
                }
                None => continue,
            };
            if current_disclosure == disclosure {
                recipients.push(connection_id);
            }
        }
        recipients
    }

    pub(super) async fn send_principal_owned_notification<T: Serialize>(
        &self,
        owner_principal_id: &str,
        method: &str,
        payload: &T,
    ) {
        self.send_personal_notification(
            Some(owner_principal_id),
            crate::authorization::ResourceAction::MemoryRead,
            method,
            payload,
        )
        .await;
    }

    pub(super) async fn send_task_user_notification<T: Serialize>(
        &self,
        workspace_id: &str,
        recipient_principal_id: &str,
        method: &str,
        payload: &T,
    ) -> usize {
        let Ok(recipient_principal_id) =
            pioneer_protocol::PrincipalId::new(recipient_principal_id.trim())
        else {
            return 0;
        };
        let candidate_connection_ids = self
            .session_manager
            .connection_ids_for_principal(&recipient_principal_id)
            .await;
        let serialization_connection_ids = self
            .authorized_task_user_notification_recipients(
                workspace_id,
                recipient_principal_id.as_str(),
                candidate_connection_ids,
            )
            .await;
        if serialization_connection_ids.is_empty() {
            return 0;
        }
        let Some(serialized) = self.serialize_notification(method, payload) else {
            return 0;
        };
        let connection_ids = self
            .authorized_task_user_notification_recipients(
                workspace_id,
                recipient_principal_id.as_str(),
                serialization_connection_ids,
            )
            .await;
        self.send_serialized_notification_to_connections(method, &serialized, connection_ids)
            .await
    }

    async fn authorized_task_user_notification_recipients(
        &self,
        workspace_id: &str,
        recipient_principal_id: &str,
        candidate_connection_ids: Vec<ConnectionId>,
    ) -> Vec<ConnectionId> {
        use crate::authorization::{
            ActionGateDecision, AuthorizationDecision, AuthorizationResolver, AuthorizationService,
            DenyReason, DisclosurePolicy, ProofResolution, ResourceAction,
            record_authorization_unavailable, record_workspace_notification_decision,
        };

        let workspace_id = workspace_id.trim();
        let recipient_principal_id = recipient_principal_id.trim();
        if workspace_id.is_empty()
            || recipient_principal_id.is_empty()
            || candidate_connection_ids.is_empty()
        {
            return Vec::new();
        }

        let action = ResourceAction::NotificationReadOwn;
        let service = AuthorizationService::new();
        let resolver = AuthorizationResolver::new((*self.crud_store).clone());
        let mut recipients = Vec::with_capacity(candidate_connection_ids.len());
        for connection_id in candidate_connection_ids {
            let Ok(principal) = self
                .session_manager
                .connection_principal(connection_id)
                .await
            else {
                continue;
            };

            // This channel is principal-owned, including for absolute roles.
            // Superuser visibility into workspace resources must never turn an
            // exact-recipient task result into an administrative broadcast.
            if principal.principal_id.as_str() != recipient_principal_id {
                continue;
            }
            if let Some(auth_service) = self.auth_service.as_ref()
                && auth_service
                    .validate_session_lease(principal.as_ref())
                    .await
                    .is_err()
            {
                let decision = AuthorizationDecision::Deny {
                    reason: DenyReason::InactivePrincipal,
                    disclosure: DisclosurePolicy::AuthenticationTerminal,
                };
                record_workspace_notification_decision(action, &decision);
                continue;
            }

            let action_gate =
                service.authorize_action(principal.kind, principal.role_key.as_ref(), action);
            if let ActionGateDecision::Deny { reason, disclosure } = &action_gate {
                let decision = AuthorizationDecision::Deny {
                    reason: *reason,
                    disclosure: *disclosure,
                };
                record_workspace_notification_decision(action, &decision);
                continue;
            }

            match resolver
                .authorize_workspace(principal.as_ref(), &action_gate, action, workspace_id)
                .await
            {
                Ok(ProofResolution::Authorized(proof)) => {
                    record_workspace_notification_decision(action, proof.decision());
                    recipients.push(connection_id);
                }
                Ok(ProofResolution::Denied(decision)) => {
                    record_workspace_notification_decision(action, &decision);
                }
                Err(error) => {
                    record_authorization_unavailable(
                        action.safe_name(),
                        "workspace",
                        "task_user_notification",
                    );
                    let _ = error;
                    warn!(
                        failure_class = "task_user_notification_authorization_unavailable",
                        authorization_action = action.safe_name(),
                        authorization_resource_kind = "workspace",
                        "task user notification authorization unavailable"
                    );
                }
            }
        }
        recipients
    }

    pub(super) async fn send_superuser_personal_notification<T: Serialize>(
        &self,
        method: &str,
        payload: &T,
    ) {
        self.send_personal_notification(
            None,
            crate::authorization::ResourceAction::MemoryRead,
            method,
            payload,
        )
        .await;
    }

    async fn send_personal_notification<T: Serialize>(
        &self,
        owner_principal_id: Option<&str>,
        action: crate::authorization::ResourceAction,
        method: &str,
        payload: &T,
    ) -> usize {
        let candidate_connection_ids = self.session_manager.connection_ids().await;
        let initially_authorized_connection_ids = self
            .authorized_personal_notification_recipients(
                owner_principal_id,
                action,
                candidate_connection_ids,
            )
            .await;
        if initially_authorized_connection_ids.is_empty() {
            return 0;
        }
        let serialization_connection_ids = self
            .authorized_personal_notification_recipients(
                owner_principal_id,
                action,
                initially_authorized_connection_ids,
            )
            .await;
        if serialization_connection_ids.is_empty() {
            return 0;
        }
        let Some(serialized) = self.serialize_notification(method, payload) else {
            return 0;
        };
        let connection_ids = self
            .authorized_personal_notification_recipients(
                owner_principal_id,
                action,
                serialization_connection_ids,
            )
            .await;
        self.send_serialized_notification_to_connections(method, &serialized, connection_ids)
            .await
    }

    async fn authorized_personal_notification_recipients(
        &self,
        owner_principal_id: Option<&str>,
        action: crate::authorization::ResourceAction,
        candidate_connection_ids: Vec<ConnectionId>,
    ) -> Vec<ConnectionId> {
        use crate::authorization::{ActionGateDecision, AuthorizationService};

        let owner_principal_id = owner_principal_id
            .map(str::trim)
            .filter(|principal_id| !principal_id.is_empty());
        if candidate_connection_ids.is_empty() {
            return Vec::new();
        }

        let service = AuthorizationService::new();
        let mut recipients = Vec::with_capacity(candidate_connection_ids.len());
        for connection_id in candidate_connection_ids {
            let Ok(principal) = self
                .session_manager
                .connection_principal(connection_id)
                .await
            else {
                continue;
            };
            if let Some(auth_service) = self.auth_service.as_ref()
                && auth_service
                    .validate_session_lease(principal.as_ref())
                    .await
                    .is_err()
            {
                continue;
            }

            match service.authorize_action(principal.kind, principal.role_key.as_ref(), action) {
                ActionGateDecision::AllowAbsolute => recipients.push(connection_id),
                ActionGateDecision::RequireResource { .. }
                    if owner_principal_id
                        .is_some_and(|owner| principal.principal_id.as_str() == owner) =>
                {
                    recipients.push(connection_id);
                }
                ActionGateDecision::RequireResource { .. } | ActionGateDecision::Deny { .. } => {}
            }
        }
        recipients
    }

    pub(super) async fn send_execution_collaborator_notification_to_connections<T: Serialize>(
        &self,
        thread_id: &str,
        action: crate::authorization::ResourceAction,
        method: &str,
        payload: &T,
        candidate_connection_ids: Vec<ConnectionId>,
    ) {
        self.send_execution_scoped_notification(
            thread_id,
            action,
            method,
            payload,
            candidate_connection_ids,
        )
        .await;
    }

    #[allow(dead_code)]
    pub(super) async fn send_execution_collaborator_notification<T: Serialize>(
        &self,
        thread_id: &str,
        action: crate::authorization::ResourceAction,
        method: &str,
        payload: &T,
    ) {
        let candidate_connection_ids = self.session_manager.connection_ids().await;
        self.send_execution_scoped_notification(
            thread_id,
            action,
            method,
            payload,
            candidate_connection_ids,
        )
        .await;
    }

    pub(super) async fn send_execution_collaborator_notification_for_threads<T: Serialize>(
        &self,
        thread_ids: &[&str],
        action: crate::authorization::ResourceAction,
        method: &str,
        payload: &T,
    ) {
        let candidate_connection_ids = self.session_manager.connection_ids().await;
        let initially_authorized_connection_ids = self
            .authorized_execution_collaborator_notification_recipients_for_threads(
                thread_ids,
                action,
                method,
                candidate_connection_ids,
            )
            .await;
        if initially_authorized_connection_ids.is_empty() {
            return;
        }
        let serialization_connection_ids = self
            .authorized_execution_collaborator_notification_recipients_for_threads(
                thread_ids,
                action,
                method,
                initially_authorized_connection_ids,
            )
            .await;
        if serialization_connection_ids.is_empty() {
            return;
        }
        let Some(serialized) = self.serialize_notification(method, payload) else {
            return;
        };
        let mut expected = HashMap::new();
        for connection in &serialization_connection_ids {
            if let Ok(principal) = self.session_manager.connection_principal(*connection).await {
                expected.insert(*connection, principal);
            }
        }
        let connection_ids = self
            .authorized_execution_collaborator_notification_recipients_for_threads(
                thread_ids,
                action,
                method,
                serialization_connection_ids,
            )
            .await;
        for connection in connection_ids {
            if let Some(principal) = expected.get(&connection) {
                self.deliver_execution_notification_current(
                    thread_ids,
                    action,
                    method,
                    &serialized,
                    connection,
                    principal.clone(),
                )
                .await;
            }
        }
    }

    async fn send_execution_scoped_notification<T: Serialize>(
        &self,
        thread_id: &str,
        action: crate::authorization::ResourceAction,
        method: &str,
        payload: &T,
        candidate_connection_ids: Vec<ConnectionId>,
    ) {
        let initially_authorized_connection_ids = self
            .authorized_execution_collaborator_notification_recipients(
                thread_id,
                action,
                method,
                candidate_connection_ids,
            )
            .await;
        if initially_authorized_connection_ids.is_empty() {
            return;
        }
        let serialization_connection_ids = self
            .authorized_execution_collaborator_notification_recipients(
                thread_id,
                action,
                method,
                initially_authorized_connection_ids,
            )
            .await;
        if serialization_connection_ids.is_empty() {
            return;
        }
        let Some(serialized) = self.serialize_notification(method, payload) else {
            return;
        };
        let mut expected = HashMap::new();
        for connection in &serialization_connection_ids {
            if let Ok(principal) = self.session_manager.connection_principal(*connection).await {
                expected.insert(*connection, principal);
            }
        }
        let connection_ids = self
            .authorized_execution_collaborator_notification_recipients(
                thread_id,
                action,
                method,
                serialization_connection_ids,
            )
            .await;
        for connection in connection_ids {
            if let Some(principal) = expected.get(&connection) {
                self.deliver_execution_notification_current(
                    &[thread_id],
                    action,
                    method,
                    &serialized,
                    connection,
                    principal.clone(),
                )
                .await;
            }
        }
    }

    async fn deliver_execution_notification_current(
        &self,
        thread_ids: &[&str],
        action: crate::authorization::ResourceAction,
        method: &str,
        serialized: &str,
        connection: ConnectionId,
        mut expected: Arc<crate::auth::AuthenticatedSessionPrincipal>,
    ) {
        use crate::session::NotificationDelivery;
        let subject = expected.clone();
        // One original attempt plus two fresh resource authorizations. Rotation
        // never permits reuse of an old role decision or an unbounded retry.
        for attempt in 0..3 {
            if attempt != 0 {
                let Ok(current) = self.session_manager.connection_principal(connection).await
                else {
                    return;
                };
                if !current.same_subject(&subject) {
                    return;
                }
                expected = current;
                let recipients = self
                    .authorized_execution_collaborator_notification_recipients_for_threads(
                        thread_ids,
                        action,
                        method,
                        vec![connection],
                    )
                    .await;
                if !recipients.contains(&connection) {
                    // Denial/unavailability is fail-closed; the same observation
                    // cannot be silently marked complete after a lost frame.
                    self.session_manager
                        .recover_execution_delivery(connection, &subject, method)
                        .await;
                    return;
                }
            }
            match self
                .session_manager
                .try_send_execution_notification(
                    connection,
                    &expected,
                    serialized.to_owned(),
                    method,
                )
                .await
            {
                Ok(NotificationDelivery::Enqueued | NotificationDelivery::Discarded) => return,
                Ok(NotificationDelivery::Reauthorize) => {}
                Err(_) => {
                    self.session_manager
                        .recover_execution_delivery(connection, &subject, method)
                        .await;
                    return;
                }
            }
        }
        self.session_manager
            .recover_execution_delivery(connection, &subject, method)
            .await;
    }

    pub(super) async fn retire_pending_delivery_observers(&self, thread_id: &str) {
        let candidates = self.session_manager.connection_ids().await;
        let recipients = self
            .authorized_execution_collaborator_notification_recipients(
                thread_id,
                crate::authorization::ResourceAction::AgentRequestObserve,
                "",
                candidates,
            )
            .await;
        for connection in recipients {
            self.session_manager.unregister_connection(connection).await;
        }
    }

    async fn resolve_execution_collaborator_notification_recipients(
        &self,
        thread_id: &str,
        action: crate::authorization::ResourceAction,
        method: &str,
        candidate_connection_ids: Vec<ConnectionId>,
    ) -> ExecutionRecipients {
        use crate::authorization::{
            ActionGateDecision, AuthorizationDecision, AuthorizationResolver, AuthorizationService,
            DenyReason, DisclosurePolicy, ProofResolution, record_authorization_unavailable,
            record_thread_notification_decision,
        };

        let thread_id = thread_id.trim();
        if thread_id.is_empty() || candidate_connection_ids.is_empty() {
            return ExecutionRecipients::default();
        }

        let service = AuthorizationService::new();
        let resolver = AuthorizationResolver::new((*self.crud_store).clone());
        let mut recipients = ExecutionRecipients::default();
        for connection_id in candidate_connection_ids {
            let Ok(principal) = self
                .session_manager
                .connection_principal(connection_id)
                .await
            else {
                continue;
            };
            if let Some(auth_service) = self.auth_service.as_ref()
                && let Err(error) = auth_service
                    .validate_session_lease(principal.as_ref())
                    .await
            {
                if matches!(
                    error.code(),
                    crate::auth::AuthErrorCode::TemporarilyUnavailable
                        | crate::auth::AuthErrorCode::AuthNotReady
                        // Lease validation also maps a failed clock read to
                        // InvalidCredential: it is not proof of safe delivery.
                        | crate::auth::AuthErrorCode::InvalidCredential
                ) {
                    record_authorization_unavailable(
                        action.safe_name(),
                        "session",
                        "execution_notification",
                    );
                    recipients.unavailable.push((connection_id, principal));
                    continue;
                }
                let decision = AuthorizationDecision::Deny {
                    reason: DenyReason::InactivePrincipal,
                    disclosure: DisclosurePolicy::AuthenticationTerminal,
                };
                record_thread_notification_decision(action, &decision);
                continue;
            }
            let action_gate =
                service.authorize_action(principal.kind, principal.role_key.as_ref(), action);
            if action_gate == ActionGateDecision::AllowAbsolute {
                recipients.authorized.push(connection_id);
                continue;
            }
            if let ActionGateDecision::Deny { reason, disclosure } = &action_gate {
                let decision = AuthorizationDecision::Deny {
                    reason: *reason,
                    disclosure: *disclosure,
                };
                record_thread_notification_decision(action, &decision);
                continue;
            }
            let mut resolution = match async {
                #[cfg(test)]
                self.execution_auth_fault(connection_id, method, thread_id)
                    .await?;
                resolver
                    .authorize_thread(principal.as_ref(), &action_gate, action, thread_id, None)
                    .await
            }
            .await
            {
                Ok(resolution) => resolution,
                Err(error) => {
                    record_authorization_unavailable(
                        action.safe_name(),
                        "thread",
                        "execution_notification",
                    );
                    warn!(
                        connection_id,
                        method,
                        authorization_action = action.safe_name(),
                        authorization_resource_kind = "thread",
                        error = %format!("{error:#}"),
                        "execution notification authorization unavailable"
                    );
                    recipients.unavailable.push((connection_id, principal));
                    continue;
                }
            };
            if matches!(
                resolution.denial(),
                Some(AuthorizationDecision::Deny {
                    reason: DenyReason::MissingAuthoritativeResource,
                    ..
                })
            ) {
                resolution = match resolver
                    .authorize_internal_thread_via_root(
                        principal.as_ref(),
                        &action_gate,
                        action,
                        thread_id,
                        None,
                    )
                    .await
                {
                    Ok(resolution) => resolution,
                    Err(error) => {
                        record_authorization_unavailable(
                            action.safe_name(),
                            "thread_lineage",
                            "execution_notification",
                        );
                        warn!(
                            connection_id,
                            method,
                            authorization_action = action.safe_name(),
                            authorization_resource_kind = "thread_lineage",
                            error = %format!("{error:#}"),
                            "execution notification lineage authorization unavailable"
                        );
                        recipients.unavailable.push((connection_id, principal));
                        continue;
                    }
                };
            }
            match resolution {
                ProofResolution::Authorized(proof) => {
                    record_thread_notification_decision(action, proof.decision());
                    recipients.authorized.push(connection_id);
                }
                ProofResolution::Denied(decision) => {
                    record_thread_notification_decision(action, &decision);
                }
            }
        }
        recipients
    }

    async fn authorized_execution_collaborator_notification_recipients(
        &self,
        thread_id: &str,
        action: crate::authorization::ResourceAction,
        method: &str,
        candidates: Vec<ConnectionId>,
    ) -> Vec<ConnectionId> {
        self.authorized_execution_collaborator_notification_recipients_for_threads(
            &[thread_id],
            action,
            method,
            candidates,
        )
        .await
    }

    async fn authorized_execution_collaborator_notification_recipients_for_threads(
        &self,
        thread_ids: &[&str],
        action: crate::authorization::ResourceAction,
        method: &str,
        candidates: Vec<ConnectionId>,
    ) -> Vec<ConnectionId> {
        let mut recipients = Vec::new();
        let mut seen = HashSet::new();
        let mut unavailable = HashMap::new();
        for thread_id in thread_ids {
            let resolved = self
                .resolve_execution_collaborator_notification_recipients(
                    thread_id,
                    action,
                    method,
                    candidates.clone(),
                )
                .await;
            for connection in resolved.authorized {
                if seen.insert(connection) {
                    recipients.push(connection);
                }
            }
            for (connection, principal) in resolved.unavailable {
                unavailable.insert(connection, principal);
            }
        }
        for (connection, principal) in unavailable {
            if !seen.contains(&connection) {
                // No resource proof: never enqueue. Nor may a current pending
                // observation disappear as a successful empty recipient list.
                // The final exact token/producer gate keeps stale recovery from
                // aborting replacement or already superseded delivery.
                self.session_manager
                    .recover_execution_delivery(connection, &principal, method)
                    .await;
            }
        }
        recipients
    }

    #[cfg(test)]
    async fn execution_auth_fault(
        &self,
        connection: ConnectionId,
        method: &str,
        thread_id: &str,
    ) -> anyhow::Result<()> {
        let fault = {
            let mut slot = self.execution_auth_fault.lock().unwrap();
            match slot.as_mut() {
                Some(fault)
                    if fault.connection == connection
                        && fault.method == method
                        && fault.thread_id == thread_id =>
                {
                    if fault.skip != 0 {
                        fault.skip -= 1;
                        None
                    } else {
                        slot.take()
                    }
                }
                _ => None,
            }
        };
        if let Some(fault) = fault {
            let _ = fault.entered.send(());
            let _ = fault.release.await;
            anyhow::bail!("injected execution resource authorization unavailable");
        }
        Ok(())
    }

    pub(super) async fn send_gateway_management_notification<T: Serialize>(
        &self,
        method: &str,
        payload: &T,
    ) {
        let candidate_connection_ids = self.session_manager.connection_ids().await;
        let initially_authorized_connection_ids = self
            .authorized_gateway_management_notification_recipients(candidate_connection_ids)
            .await;
        if initially_authorized_connection_ids.is_empty() {
            return;
        }
        let serialization_connection_ids = self
            .authorized_gateway_management_notification_recipients(
                initially_authorized_connection_ids,
            )
            .await;
        if serialization_connection_ids.is_empty() {
            return;
        }
        let Some(serialized) = self.serialize_notification(method, payload) else {
            return;
        };
        let connection_ids = self
            .authorized_gateway_management_notification_recipients(serialization_connection_ids)
            .await;
        self.send_serialized_notification_to_connections(method, &serialized, connection_ids)
            .await;
    }

    pub(super) async fn send_scoped_invitation_changed_notification(
        &self,
        invitation_id: &pioneer_protocol::InvitationId,
        revision: u64,
    ) {
        let Some(invitation) =
            pioneer_crud::load_invitation(&self.crud_store.database_connection(), invitation_id)
                .await
                .ok()
                .flatten()
        else {
            tracing::warn!(
                invitation_id = %invitation_id,
                "committed invitation notification could not reload authoritative owner"
            );
            return;
        };
        let Ok(inviter_principal_id) =
            pioneer_protocol::PrincipalId::new(invitation.created_by_principal_id)
        else {
            tracing::warn!(
                invitation_id = %invitation_id,
                "committed invitation notification has invalid persisted owner"
            );
            return;
        };
        let candidates = self.session_manager.connection_ids().await;
        let initially_authorized = self
            .authorized_invitation_notification_recipients(&inviter_principal_id, candidates)
            .await;
        if initially_authorized.is_empty() {
            return;
        }
        let serialization_authorized = self
            .authorized_invitation_notification_recipients(
                &inviter_principal_id,
                initially_authorized,
            )
            .await;
        if serialization_authorized.is_empty() {
            return;
        }
        let Some(serialized) = self.serialize_notification(
            events::INVITATION_CHANGED,
            &pioneer_protocol::InvitationChangedNotification {
                revision,
                invitation_id: invitation_id.clone(),
            },
        ) else {
            return;
        };
        let authorized = self
            .authorized_invitation_notification_recipients(
                &inviter_principal_id,
                serialization_authorized,
            )
            .await;
        self.send_serialized_notification_to_connections(
            events::INVITATION_CHANGED,
            &serialized,
            authorized,
        )
        .await;
    }

    pub(super) async fn authorized_invitation_notification_recipients(
        &self,
        inviter_principal_id: &pioneer_protocol::PrincipalId,
        candidate_connection_ids: Vec<ConnectionId>,
    ) -> Vec<ConnectionId> {
        use crate::authorization::{ActionGateDecision, AuthorizationService, ResourceAction};

        let service = AuthorizationService::new();
        let mut recipients = Vec::with_capacity(candidate_connection_ids.len());
        for connection_id in candidate_connection_ids {
            let Ok(principal) = self
                .session_manager
                .connection_principal(connection_id)
                .await
            else {
                continue;
            };
            if let Some(auth_service) = self.auth_service.as_ref()
                && auth_service
                    .validate_session_lease(principal.as_ref())
                    .await
                    .is_err()
            {
                continue;
            }
            match service.authorize_action(
                principal.kind,
                principal.role_key.as_ref(),
                ResourceAction::InvitationList,
            ) {
                ActionGateDecision::AllowAbsolute => recipients.push(connection_id),
                ActionGateDecision::RequireResource { .. }
                    if &principal.principal_id == inviter_principal_id =>
                {
                    recipients.push(connection_id);
                }
                ActionGateDecision::Deny { .. } | ActionGateDecision::RequireResource { .. } => {}
            }
        }
        recipients
    }

    async fn authorized_gateway_management_notification_recipients(
        &self,
        candidate_connection_ids: Vec<ConnectionId>,
    ) -> Vec<ConnectionId> {
        use crate::authorization::{ActionGateDecision, AuthorizationService, ResourceAction};

        let service = AuthorizationService::new();
        let mut recipients = Vec::with_capacity(candidate_connection_ids.len());
        for connection_id in candidate_connection_ids {
            let Ok(principal) = self
                .session_manager
                .connection_principal(connection_id)
                .await
            else {
                continue;
            };
            if let Some(auth_service) = self.auth_service.as_ref()
                && auth_service
                    .validate_session_lease(principal.as_ref())
                    .await
                    .is_err()
            {
                continue;
            }
            if service.authorize_action(
                principal.kind,
                principal.role_key.as_ref(),
                ResourceAction::GatewayManage,
            ) == ActionGateDecision::AllowAbsolute
            {
                recipients.push(connection_id);
            }
        }
        recipients
    }

    pub(super) async fn send_notification_to_workspace_connections<T: Serialize>(
        &self,
        workspace_id: &str,
        method: &str,
        payload: &T,
    ) {
        let candidate_connection_ids = self
            .session_manager
            .connection_ids_for_workspace(workspace_id)
            .await;
        let connection_ids = self
            .authorized_workspace_notification_recipients(workspace_id, candidate_connection_ids)
            .await;
        self.send_notification_to_reauthorized_workspace_connections(
            workspace_id,
            method,
            payload,
            connection_ids,
        )
        .await;
    }

    pub(super) async fn send_notification_to_authorized_workspace_connections<T: Serialize>(
        &self,
        workspace_id: &str,
        method: &str,
        payload: &T,
    ) {
        let candidate_connection_ids = self.session_manager.connection_ids().await;
        let connection_ids = self
            .authorized_workspace_notification_recipients(workspace_id, candidate_connection_ids)
            .await;
        self.send_notification_to_reauthorized_workspace_connections(
            workspace_id,
            method,
            payload,
            connection_ids,
        )
        .await;
    }

    pub(super) async fn send_notification_to_authorized_member_connections<T: Serialize>(
        &self,
        target_principal_id: &pioneer_protocol::PrincipalId,
        method: &str,
        payload: &T,
    ) {
        let candidates = self.session_manager.connection_ids().await;
        let initially_authorized = self
            .authorized_member_notification_recipients(target_principal_id, candidates)
            .await;
        if initially_authorized.is_empty() {
            return;
        }
        let serialization_authorized = self
            .authorized_member_notification_recipients(target_principal_id, initially_authorized)
            .await;
        if serialization_authorized.is_empty() {
            return;
        }
        let Some(serialized) = self.serialize_notification(method, payload) else {
            return;
        };
        let authorized = self
            .authorized_member_notification_recipients(
                target_principal_id,
                serialization_authorized,
            )
            .await;
        self.send_serialized_notification_to_connections(method, &serialized, authorized)
            .await;
    }

    async fn authorized_member_notification_recipients(
        &self,
        target_principal_id: &pioneer_protocol::PrincipalId,
        candidate_connection_ids: Vec<ConnectionId>,
    ) -> Vec<ConnectionId> {
        use crate::authorization::{
            ActionGateDecision, AuthorizationResolver, AuthorizationService, ProofResolution,
            ResourceAction, record_authorization_unavailable,
        };

        let service = AuthorizationService::new();
        let resolver = AuthorizationResolver::new((*self.crud_store).clone());
        let database = self.crud_store.database_connection();
        let mut recipients = Vec::with_capacity(candidate_connection_ids.len());
        for connection_id in candidate_connection_ids {
            let Ok(principal) = self
                .session_manager
                .connection_principal(connection_id)
                .await
            else {
                continue;
            };
            if let Some(auth_service) = self.auth_service.as_ref()
                && auth_service
                    .validate_session_lease(principal.as_ref())
                    .await
                    .is_err()
            {
                continue;
            }
            let action = ResourceAction::MemberAvatarRead;
            let action_gate =
                service.authorize_action(principal.kind, principal.role_key.as_ref(), action);
            if matches!(action_gate, ActionGateDecision::Deny { .. }) {
                continue;
            }
            match resolver
                .authorize_member_avatar(
                    &database,
                    principal.as_ref(),
                    &action_gate,
                    target_principal_id,
                )
                .await
            {
                Ok(ProofResolution::Authorized(_)) => recipients.push(connection_id),
                Ok(ProofResolution::Denied(_)) => {}
                Err(error) => {
                    record_authorization_unavailable(
                        action.safe_name(),
                        "directory_principal",
                        "notification",
                    );
                    warn!(
                        connection_id,
                        error = %format!("{error:#}"),
                        "member notification authorization unavailable"
                    );
                }
            }
        }
        recipients
    }

    pub(super) async fn send_notification_to_reauthorized_workspace_connections<T: Serialize>(
        &self,
        workspace_id: &str,
        method: &str,
        payload: &T,
        initially_authorized_connection_ids: Vec<ConnectionId>,
    ) {
        if initially_authorized_connection_ids.is_empty() {
            return;
        }
        let serialization_connection_ids = self
            .authorized_workspace_notification_recipients(
                workspace_id,
                initially_authorized_connection_ids,
            )
            .await;
        if serialization_connection_ids.is_empty() {
            return;
        }
        let Some(serialized) = self.serialize_notification(method, payload) else {
            return;
        };
        let connection_ids = self
            .authorized_workspace_notification_recipients(
                workspace_id,
                serialization_connection_ids,
            )
            .await;
        self.send_serialized_notification_to_connections(method, &serialized, connection_ids)
            .await;
    }

    pub(super) async fn authorized_workspace_notification_recipients(
        &self,
        workspace_id: &str,
        candidate_connection_ids: Vec<ConnectionId>,
    ) -> Vec<ConnectionId> {
        use crate::authorization::{
            ActionGateDecision, AuthorizationDecision, AuthorizationResolver, AuthorizationService,
            DenyReason, DisclosurePolicy, ProofResolution, ResourceAction,
            record_authorization_unavailable, record_workspace_notification_decision,
        };

        let workspace_id = workspace_id.trim();
        if workspace_id.is_empty() || candidate_connection_ids.is_empty() {
            return Vec::new();
        }

        let service = AuthorizationService::new();
        let resolver = AuthorizationResolver::new((*self.crud_store).clone());
        let mut recipients = Vec::with_capacity(candidate_connection_ids.len());

        for connection_id in candidate_connection_ids {
            let Ok(principal) = self
                .session_manager
                .connection_principal(connection_id)
                .await
            else {
                continue;
            };

            if let Some(auth_service) = self.auth_service.as_ref()
                && auth_service
                    .validate_session_lease(principal.as_ref())
                    .await
                    .is_err()
            {
                let decision = AuthorizationDecision::Deny {
                    reason: DenyReason::InactivePrincipal,
                    disclosure: DisclosurePolicy::AuthenticationTerminal,
                };
                record_workspace_notification_decision(ResourceAction::WorkspaceRead, &decision);
                continue;
            }

            let action_gate = service.authorize_action(
                principal.kind,
                principal.role_key.as_ref(),
                ResourceAction::WorkspaceRead,
            );
            if let ActionGateDecision::Deny { reason, disclosure } = &action_gate {
                let decision = AuthorizationDecision::Deny {
                    reason: *reason,
                    disclosure: *disclosure,
                };
                record_workspace_notification_decision(ResourceAction::WorkspaceRead, &decision);
                continue;
            }

            match resolver
                .authorize_workspace(
                    principal.as_ref(),
                    &action_gate,
                    ResourceAction::WorkspaceRead,
                    workspace_id,
                )
                .await
            {
                Ok(ProofResolution::Authorized(proof)) => {
                    record_workspace_notification_decision(
                        ResourceAction::WorkspaceRead,
                        proof.decision(),
                    );
                    recipients.push(connection_id);
                }
                Ok(ProofResolution::Denied(decision)) => {
                    record_workspace_notification_decision(
                        ResourceAction::WorkspaceRead,
                        &decision,
                    );
                }
                Err(error) => {
                    record_authorization_unavailable(
                        ResourceAction::WorkspaceRead.safe_name(),
                        "workspace",
                        "notification",
                    );
                    warn!(
                        connection_id,
                        authorization_action = ResourceAction::WorkspaceRead.safe_name(),
                        authorization_resource_kind = "workspace",
                        error = %format!("{error:#}"),
                        "workspace notification authorization unavailable"
                    );
                }
            }
        }

        recipients
    }

    pub(super) async fn send_delegated_startup_outcome(
        &self,
        thread: &str,
        parent: &str,
        outcome: &str,
    ) {
        use pioneer_observability::turn_startup;
        let Some(owner) = turn_startup::delegated_owner(parent) else {
            return;
        };
        let params = serde_json::json!({"turn_id": parent, "outcome": outcome});
        let Some(result) = turn_startup::notification_outcome("turn/startup/outcome", &params)
        else {
            return;
        };
        self.send_execution_scoped_notification(
            thread,
            crate::authorization::ResourceAction::ThreadRead,
            "turn/startup/outcome",
            &params,
            vec![owner],
        )
        .await;
        turn_startup::finish(parent, result);
    }

    // Send only the first model event and first text (or a terminal without
    // output) to the startup owner even while their UI stays in the parent.
    // This does not create a subscription or grant access to the child.
    async fn send_delegated_startup_notification<T: Serialize>(
        &self,
        thread_id: &str,
        method: &str,
        payload: &T,
        subscribers: &[crate::thread::ThreadSubscriber],
    ) {
        use pioneer_observability::turn_startup;
        if !turn_startup::current_is_delegated() {
            return;
        }
        let Ok(params) = serde_json::to_value(payload) else {
            return;
        };
        let Some(owner) = turn_startup::delegated_delivery_candidate(method, &params) else {
            return;
        };
        if subscribers.iter().any(|s| s.connection_id == owner) {
            return;
        }
        self.send_execution_scoped_notification(
            thread_id,
            crate::authorization::ResourceAction::ChildObserve,
            method,
            payload,
            vec![owner],
        )
        .await;
    }

    pub(crate) async fn send_notification_to_thread_subscribers<T: Serialize>(
        &self,
        thread_id: &str,
        method: &str,
        payload: &T,
    ) {
        let subscribers = self.thread_manager.subscribed_connections(thread_id).await;
        self.send_delegated_startup_notification(thread_id, method, payload, &subscribers)
            .await;
        self.send_notification_to_authorized_thread_subscribers(
            thread_id,
            method,
            payload,
            subscribers,
        )
        .await;
    }

    /// Progress payloads are already bounded and coalesced before reaching the
    /// Gateway. They still require one current authorization check immediately
    /// before delivery, but serializing the same in-memory payload does not
    /// justify the two earlier duplicate database reauthorizations used by the
    /// general durable-notification path.
    pub(crate) async fn send_progress_notification_to_thread_subscribers<T: Serialize>(
        &self,
        thread_id: &str,
        method: &str,
        payload: &T,
    ) {
        let _startup_fanout = pioneer_observability::turn_startup::current_stage(
            pioneer_observability::turn_startup::Stage::Fanout,
        );
        let subscribers = self.thread_manager.subscribed_connections(thread_id).await;
        self.send_delegated_startup_notification(thread_id, method, payload, &subscribers)
            .await;
        if subscribers.is_empty() {
            return;
        }
        let candidate_connection_ids = subscribers
            .into_iter()
            .map(|subscriber| subscriber.connection_id)
            .collect();
        let Some(serialized) = self.serialize_notification(method, payload) else {
            return;
        };
        let subscribers = self
            .thread_manager
            .subscribed_connections_for_candidates(thread_id, candidate_connection_ids)
            .await;
        let connection_ids = self
            .authorized_thread_notification_recipients(thread_id, subscribers)
            .await;
        self.send_serialized_notification_to_connections(method, &serialized, connection_ids)
            .await;
    }

    pub(crate) async fn send_notification_to_authorized_thread_connections<T: Serialize>(
        &self,
        thread_id: &str,
        method: &str,
        payload: &T,
        candidate_connection_ids: Vec<ConnectionId>,
    ) {
        let subscribers = self
            .thread_manager
            .subscribed_connections_for_candidates(thread_id, candidate_connection_ids)
            .await;
        self.send_notification_to_authorized_thread_subscribers(
            thread_id,
            method,
            payload,
            subscribers,
        )
        .await;
    }

    pub(crate) async fn send_notification_to_authorized_thread_subscribers<T: Serialize>(
        &self,
        thread_id: &str,
        method: &str,
        payload: &T,
        subscribers: Vec<crate::thread::ThreadSubscriber>,
    ) {
        // A full Thread snapshot can carry a terminal Turn outside LIVE.
        // Its metadata invalidation is replaceable; the foreground publisher
        // dirties the thread after the start, and snapshot RPCs join that start.
        if method == events::THREAD_UPDATED && self.foreground_starts.pending_thread(thread_id) {
            return;
        }
        // Bound the state embedded in task/CLI callers across both authorization
        // stages and delivery. Poll inline so cancellation retains ownership.
        Box::pin(async move {
            // Keep the original identity as scope across both current membership
            // lookups. A lookup by connection ID alone can return a new subscriber.
            let identities = subscribers
                .into_iter()
                .map(|subscriber| (subscriber.connection_id, subscriber.identity))
                .collect::<HashMap<_, _>>();
            let serialization_subscribers = self
                .thread_manager
                .subscribed_connections_for_candidates(
                    thread_id,
                    identities.keys().copied().collect(),
                )
                .await
                .into_iter()
                .filter(|subscriber| {
                    identities.get(&subscriber.connection_id) == Some(&subscriber.identity)
                })
                .collect();
            // Only recipient IDs cross serialization; the stage drops its facts.
            let serialization_connection_ids = self
                .pre_serialization_thread_notification_recipients(
                    thread_id,
                    serialization_subscribers,
                )
                .await;
            if serialization_connection_ids.is_empty() {
                return;
            }
            let Some(serialized) = self.serialize_notification(method, payload) else {
                return;
            };
            let subscribers = self
                .thread_manager
                .subscribed_connections_for_candidates(thread_id, serialization_connection_ids)
                .await
                .into_iter()
                .filter(|subscriber| {
                    identities.get(&subscriber.connection_id) == Some(&subscriber.identity)
                })
                .collect();
            let connection_ids = self
                .authorized_thread_notification_recipients(thread_id, subscribers)
                .await;
            self.send_serialized_notification_to_connections(method, &serialized, connection_ids)
                .await;
        })
        .await;
    }

    pub(crate) async fn send_notification_to_removed_thread_subscribers<T: Serialize>(
        &self,
        thread_id: &str,
        method: &str,
        payload: &T,
        subscribers: Vec<crate::thread::ThreadSubscriber>,
    ) {
        let initially_authorized_connection_ids = self
            .authorized_thread_notification_recipients(thread_id, subscribers.clone())
            .await;
        let serialization_subscribers =
            retain_thread_subscribers(subscribers, &initially_authorized_connection_ids);
        let serialization_connection_ids = self
            .authorized_thread_notification_recipients(thread_id, serialization_subscribers.clone())
            .await;
        if serialization_connection_ids.is_empty() {
            return;
        }
        let Some(serialized) = self.serialize_notification(method, payload) else {
            return;
        };
        let final_subscribers =
            retain_thread_subscribers(serialization_subscribers, &serialization_connection_ids);
        let connection_ids = self
            .authorized_thread_notification_recipients(thread_id, final_subscribers)
            .await;
        self.send_serialized_notification_to_connections(method, &serialized, connection_ids)
            .await;
    }

    pub(crate) async fn send_notification_to_removed_runtime_draft_owner<T: Serialize>(
        &self,
        access: &crate::thread::RuntimeDraftAccess,
        method: &str,
        payload: &T,
        subscribers: Vec<crate::thread::ThreadSubscriber>,
    ) {
        let initially_authorized = self
            .authorized_removed_runtime_draft_recipients(access, subscribers.clone())
            .await;
        let serialization_subscribers =
            retain_thread_subscribers(subscribers, &initially_authorized);
        let serialization_authorized = self
            .authorized_removed_runtime_draft_recipients(access, serialization_subscribers.clone())
            .await;
        if serialization_authorized.is_empty() {
            return;
        }
        let Some(serialized) = self.serialize_notification(method, payload) else {
            return;
        };
        let final_subscribers =
            retain_thread_subscribers(serialization_subscribers, &serialization_authorized);
        let connection_ids = self
            .authorized_removed_runtime_draft_recipients(access, final_subscribers)
            .await;
        self.send_serialized_notification_to_connections(method, &serialized, connection_ids)
            .await;
    }

    async fn authorized_removed_runtime_draft_recipients(
        &self,
        access: &crate::thread::RuntimeDraftAccess,
        subscribers: Vec<crate::thread::ThreadSubscriber>,
    ) -> Vec<ConnectionId> {
        use crate::authorization::{
            AuthorizationResolver, AuthorizationService, ProofResolution, ResourceAction,
            record_authorization_unavailable, record_thread_notification_decision,
        };

        let owner = access.owner();
        let service = AuthorizationService::new();
        let resolver = AuthorizationResolver::new((*self.crud_store).clone());
        let mut recipients = Vec::with_capacity(1);
        for subscriber in subscribers {
            if &subscriber != owner {
                continue;
            }
            let Ok(principal) = self
                .session_manager
                .connection_principal(subscriber.connection_id)
                .await
            else {
                continue;
            };
            if principal.principal_id != owner.identity.principal_id
                || principal.session_id != owner.identity.session_id
            {
                continue;
            }
            if let Some(auth_service) = self.auth_service.as_ref()
                && auth_service
                    .validate_session_lease(principal.as_ref())
                    .await
                    .is_err()
            {
                continue;
            }

            let action = ResourceAction::ThreadRead;
            let gate =
                service.authorize_action(principal.kind, principal.role_key.as_ref(), action);
            match resolver
                .authorize_runtime_draft(principal.as_ref(), &gate, action, access)
                .await
            {
                Ok(ProofResolution::Authorized(proof)) => {
                    record_thread_notification_decision(action, proof.decision());
                    recipients.push(subscriber.connection_id);
                }
                Ok(ProofResolution::Denied(decision)) => {
                    record_thread_notification_decision(action, &decision);
                }
                Err(error) => {
                    record_authorization_unavailable(
                        action.safe_name(),
                        "runtime_draft",
                        "notification",
                    );
                    warn!(
                        connection_id = subscriber.connection_id,
                        error = %format!("{error:#}"),
                        "removed runtime draft notification authorization unavailable"
                    );
                }
            }
        }
        recipients
    }

    pub(super) async fn send_thread_scoped_notification_to_connections<T: Serialize>(
        &self,
        thread_id: &str,
        method: &str,
        payload: &T,
        candidate_connection_ids: Vec<ConnectionId>,
    ) {
        let serialization_connection_ids = self
            .authorized_thread_connection_recipients(thread_id, candidate_connection_ids)
            .await;
        if serialization_connection_ids.is_empty() {
            return;
        }
        let Some(serialized) = self.serialize_notification(method, payload) else {
            return;
        };
        let connection_ids = self
            .authorized_thread_connection_recipients(thread_id, serialization_connection_ids)
            .await;
        self.send_serialized_notification_to_connections(method, &serialized, connection_ids)
            .await;
    }

    pub(super) async fn send_retryable_thread_notification<T: Serialize>(
        &self,
        thread_id: &str,
        method: &str,
        payload: &T,
        candidates: Vec<ConnectionId>,
    ) -> anyhow::Result<()> {
        let (candidates, unavailable) = self
            .thread_connection_checks(thread_id, candidates, true)
            .await;
        anyhow::ensure!(
            !unavailable,
            "thread notification authorization unavailable"
        );
        if candidates.is_empty() {
            return Ok(());
        }
        let serialized = self
            .serialize_notification(method, payload)
            .ok_or_else(|| anyhow::anyhow!("thread notification serialization failed"))?;
        let (recipients, unavailable) = self
            .thread_connection_checks(thread_id, candidates, true)
            .await;
        anyhow::ensure!(
            !unavailable,
            "final thread notification authorization unavailable"
        );
        self.send_serialized_notification_to_connections(method, &serialized, recipients)
            .await;
        Ok(())
    }

    pub(super) async fn authorized_thread_notification_recipients(
        &self,
        thread_id: &str,
        subscribers: Vec<crate::thread::ThreadSubscriber>,
    ) -> Vec<ConnectionId> {
        let candidates = subscribers
            .into_iter()
            .map(|subscriber| (subscriber.connection_id, Some(subscriber.identity)))
            .collect();
        self.authorized_thread_notification_candidates(thread_id, candidates)
            .await
    }

    pub(super) async fn authorized_thread_connection_recipients(
        &self,
        thread_id: &str,
        connection_ids: Vec<ConnectionId>,
    ) -> Vec<ConnectionId> {
        self.thread_connection_checks(thread_id, connection_ids, false)
            .await
            .0
    }

    async fn thread_connection_checks(
        &self,
        thread_id: &str,
        connection_ids: Vec<ConnectionId>,
        retryable: bool,
    ) -> (Vec<ConnectionId>, bool) {
        let candidates = connection_ids
            .into_iter()
            .map(|connection_id| (connection_id, None))
            .collect();
        self.check_thread_notification_candidates(thread_id, candidates, retryable)
            .await
    }

    async fn authorized_thread_notification_candidates(
        &self,
        thread_id: &str,
        candidates: Vec<(
            ConnectionId,
            Option<crate::thread::ThreadSubscriptionIdentity>,
        )>,
    ) -> Vec<ConnectionId> {
        self.check_thread_notification_candidates(thread_id, candidates, false)
            .await
            .0
    }

    async fn check_thread_notification_candidates(
        &self,
        thread_id: &str,
        candidates: Vec<(
            ConnectionId,
            Option<crate::thread::ThreadSubscriptionIdentity>,
        )>,
        retryable: bool,
    ) -> (Vec<ConnectionId>, bool) {
        use crate::authorization::{
            ActionGateDecision, AuthorizationDecision, AuthorizationResolver, AuthorizationService,
            DenyReason, DisclosurePolicy, ProofResolution, ResourceAction,
            record_authorization_unavailable, record_thread_notification_decision,
        };

        let thread_id = thread_id.trim();
        if thread_id.is_empty() || candidates.is_empty() {
            return (Vec::new(), false);
        }

        let service = AuthorizationService::new();
        let resolver = AuthorizationResolver::new((*self.crud_store).clone());
        let mut recipients = Vec::with_capacity(candidates.len());
        let mut unavailable = false;

        for (connection_id, expected_identity) in candidates {
            let Ok(principal) = self
                .session_manager
                .connection_principal(connection_id)
                .await
            else {
                continue;
            };
            if expected_identity.as_ref().is_some_and(|identity| {
                principal.principal_id != identity.principal_id
                    || principal.session_id != identity.session_id
            }) {
                let decision = AuthorizationDecision::Deny {
                    reason: DenyReason::InactivePrincipal,
                    disclosure: DisclosurePolicy::AuthenticationTerminal,
                };
                record_thread_notification_decision(ResourceAction::ThreadRead, &decision);
                continue;
            }

            if let Some(auth_service) = self.auth_service.as_ref() {
                let db = self.crud_store.database_connection();
                let lease = if retryable {
                    auth_service
                        .validate_retryable_notification_lease(principal.as_ref(), &db)
                        .await
                } else {
                    auth_service
                        .validate_session_lease_with_database(principal.as_ref(), &db)
                        .await
                };
                if let Err(error) = lease {
                    if retryable
                        && error.code() == crate::auth::AuthErrorCode::TemporarilyUnavailable
                    {
                        unavailable = true;
                        record_authorization_unavailable(
                            ResourceAction::ThreadRead.safe_name(),
                            "thread",
                            "notification",
                        );
                    } else {
                        let decision = AuthorizationDecision::Deny {
                            reason: DenyReason::InactivePrincipal,
                            disclosure: DisclosurePolicy::AuthenticationTerminal,
                        };
                        record_thread_notification_decision(ResourceAction::ThreadRead, &decision);
                    }
                    continue;
                }
            }

            let action_gate = service.authorize_action(
                principal.kind,
                principal.role_key.as_ref(),
                ResourceAction::ThreadRead,
            );
            if let ActionGateDecision::Deny { reason, disclosure } = &action_gate {
                let decision = AuthorizationDecision::Deny {
                    reason: *reason,
                    disclosure: *disclosure,
                };
                record_thread_notification_decision(ResourceAction::ThreadRead, &decision);
                continue;
            }

            let identity = crate::thread::ThreadSubscriptionIdentity::new(
                principal.principal_id.clone(),
                principal.session_id.clone(),
            );
            if let Some(draft) = self
                .thread_manager
                .authorize_runtime_draft(connection_id, &identity, thread_id, None)
                .await
            {
                let action = ResourceAction::ThreadRead;
                let gate =
                    service.authorize_action(principal.kind, principal.role_key.as_ref(), action);
                match resolver
                    .authorize_runtime_draft(principal.as_ref(), &gate, action, &draft)
                    .await
                {
                    Ok(ProofResolution::Authorized(proof)) => {
                        record_thread_notification_decision(action, proof.decision());
                        recipients.push(connection_id);
                    }
                    Ok(ProofResolution::Denied(decision)) => {
                        record_thread_notification_decision(action, &decision);
                    }
                    Err(error) => {
                        unavailable = true;
                        record_authorization_unavailable(
                            action.safe_name(),
                            "runtime_draft",
                            "notification",
                        );
                        warn!(
                            connection_id,
                            error = %format!("{error:#}"),
                            "runtime draft notification authorization unavailable"
                        );
                    }
                }
                continue;
            }

            let mut resolution = match resolver
                .authorize_thread(
                    principal.as_ref(),
                    &action_gate,
                    ResourceAction::ThreadRead,
                    thread_id,
                    None,
                )
                .await
            {
                Ok(resolution) => resolution,
                Err(error) => {
                    unavailable = true;
                    record_authorization_unavailable(
                        ResourceAction::ThreadRead.safe_name(),
                        "thread",
                        "notification",
                    );
                    warn!(
                        connection_id,
                        authorization_action = ResourceAction::ThreadRead.safe_name(),
                        authorization_resource_kind = "thread",
                        error = %format!("{error:#}"),
                        "thread notification authorization unavailable"
                    );
                    continue;
                }
            };
            if matches!(
                resolution.denial(),
                Some(AuthorizationDecision::Deny {
                    reason: DenyReason::MissingAuthoritativeResource,
                    ..
                })
            ) {
                resolution = match resolver
                    .authorize_internal_thread_via_root(
                        principal.as_ref(),
                        &action_gate,
                        ResourceAction::ThreadRead,
                        thread_id,
                        None,
                    )
                    .await
                {
                    Ok(resolution) => resolution,
                    Err(error) => {
                        unavailable = true;
                        record_authorization_unavailable(
                            ResourceAction::ThreadRead.safe_name(),
                            "thread_lineage",
                            "notification",
                        );
                        warn!(
                            connection_id,
                            authorization_action = ResourceAction::ThreadRead.safe_name(),
                            authorization_resource_kind = "thread_lineage",
                            error = %format!("{error:#}"),
                            "thread notification lineage authorization unavailable"
                        );
                        continue;
                    }
                };
            }
            match resolution {
                ProofResolution::Authorized(proof) => {
                    record_thread_notification_decision(
                        ResourceAction::ThreadRead,
                        proof.decision(),
                    );
                    recipients.push(connection_id);
                }
                ProofResolution::Denied(decision) => {
                    record_thread_notification_decision(ResourceAction::ThreadRead, &decision);
                }
            }
        }

        (recipients, unavailable)
    }

    pub(crate) async fn send_notification_to_task_workspace_connections<T: Serialize>(
        &self,
        task_id: &str,
        workspace_id: &str,
        method: &str,
        payload: &T,
    ) {
        let candidate_connection_ids = self
            .session_manager
            .connection_ids_for_workspace(workspace_id)
            .await;
        let candidate_connection_ids = self.legacy_push_connections(
            candidate_connection_ids,
            method == events::THREAD_TREE_CHANGED,
            method == events::TASK_COMPLETION_INBOX_CHANGED,
        );
        let connection_ids = self
            .authorized_task_notification_recipients(
                task_id,
                workspace_id,
                candidate_connection_ids,
            )
            .await;
        self.send_notification_to_reauthorized_task_connections(
            task_id,
            workspace_id,
            method,
            payload,
            connection_ids,
        )
        .await;
    }

    pub(super) async fn send_notification_to_reauthorized_task_connections<T: Serialize>(
        &self,
        task_id: &str,
        workspace_id: &str,
        method: &str,
        payload: &T,
        initially_authorized_connection_ids: Vec<ConnectionId>,
    ) {
        if initially_authorized_connection_ids.is_empty() {
            return;
        }
        let serialization_connection_ids = self
            .authorized_task_notification_recipients(
                task_id,
                workspace_id,
                initially_authorized_connection_ids,
            )
            .await;
        if serialization_connection_ids.is_empty() {
            return;
        }
        let Some(serialized) = self.serialize_notification(method, payload) else {
            return;
        };
        let connection_ids = self
            .authorized_task_notification_recipients(
                task_id,
                workspace_id,
                serialization_connection_ids,
            )
            .await;
        self.send_serialized_notification_to_connections(method, &serialized, connection_ids)
            .await;
    }

    pub(super) async fn authorized_task_notification_recipients(
        &self,
        task_id: &str,
        workspace_id: &str,
        candidate_connection_ids: Vec<ConnectionId>,
    ) -> Vec<ConnectionId> {
        use crate::authorization::{
            ActionGateDecision, AuthorizationDecision, AuthorizationResolver, AuthorizationService,
            DenyReason, DisclosurePolicy, ProofResolution, ResourceAction,
            record_authorization_unavailable, record_task_notification_decision,
        };

        let task_id = task_id.trim();
        let workspace_id = workspace_id.trim();
        if task_id.is_empty() || workspace_id.is_empty() || candidate_connection_ids.is_empty() {
            return Vec::new();
        }

        let service = AuthorizationService::new();
        let resolver = AuthorizationResolver::new((*self.crud_store).clone());
        let mut recipients = Vec::with_capacity(candidate_connection_ids.len());
        for connection_id in candidate_connection_ids {
            let Ok(principal) = self
                .session_manager
                .connection_principal(connection_id)
                .await
            else {
                continue;
            };
            if let Some(auth_service) = self.auth_service.as_ref()
                && auth_service
                    .validate_session_lease_with_database(
                        principal.as_ref(),
                        &self.crud_store.database_connection(),
                    )
                    .await
                    .is_err()
            {
                let decision = AuthorizationDecision::Deny {
                    reason: DenyReason::InactivePrincipal,
                    disclosure: DisclosurePolicy::AuthenticationTerminal,
                };
                record_task_notification_decision(ResourceAction::TaskRead, &decision);
                continue;
            }
            let action_gate = service.authorize_action(
                principal.kind,
                principal.role_key.as_ref(),
                ResourceAction::TaskRead,
            );
            if let ActionGateDecision::Deny { reason, disclosure } = &action_gate {
                let decision = AuthorizationDecision::Deny {
                    reason: *reason,
                    disclosure: *disclosure,
                };
                record_task_notification_decision(ResourceAction::TaskRead, &decision);
                continue;
            }
            match resolver
                .authorize_task(
                    principal.as_ref(),
                    &action_gate,
                    ResourceAction::TaskRead,
                    task_id,
                    Some(workspace_id),
                    None,
                )
                .await
            {
                Ok(ProofResolution::Authorized(proof)) => {
                    record_task_notification_decision(ResourceAction::TaskRead, proof.decision());
                    recipients.push(connection_id);
                }
                Ok(ProofResolution::Denied(decision)) => {
                    record_task_notification_decision(ResourceAction::TaskRead, &decision);
                }
                Err(error) => {
                    record_authorization_unavailable(
                        ResourceAction::TaskRead.safe_name(),
                        "task",
                        "notification",
                    );
                    warn!(
                        connection_id,
                        authorization_action = ResourceAction::TaskRead.safe_name(),
                        authorization_resource_kind = "task",
                        error = %format!("{error:#}"),
                        "task notification authorization unavailable"
                    );
                }
            }
        }
        recipients
    }

    pub(super) async fn send_notification_to_connections<T: Serialize>(
        &self,
        method: &str,
        payload: &T,
        connection_ids: Vec<ConnectionId>,
    ) {
        if connection_ids.is_empty() {
            return;
        }

        let Some(serialized) = self.serialize_notification(method, payload) else {
            return;
        };
        self.send_serialized_notification_to_connections(method, &serialized, connection_ids)
            .await;
    }

    pub(super) fn serialize_notification<T: Serialize>(
        &self,
        method: &str,
        payload: &T,
    ) -> Option<String> {
        let mut encode = pioneer_observability::updates::StageObservation::start(
            pioneer_observability::updates::Stage::NotificationEncode,
        );
        let markdown_stream = markdown_notification_stream(method);
        let encode_started = markdown_stream.map(|_| Instant::now());
        let mut notification = match JsonRpcNotification::from_params(method, payload) {
            Ok(notification) => {
                if let (Some(stream), Some(started)) = (markdown_stream, encode_started.as_ref()) {
                    record_markdown_notification_stage(
                        pioneer_observability::GatewayMarkdownStage::NotificationEncode,
                        stream,
                        pioneer_observability::GatewayMarkdownOutcome::Ok,
                        started.elapsed(),
                        None,
                    );
                }
                notification
            }
            Err(error) => {
                if let (Some(stream), Some(started)) = (markdown_stream, encode_started.as_ref()) {
                    record_markdown_notification_stage(
                        pioneer_observability::GatewayMarkdownStage::NotificationEncode,
                        stream,
                        pioneer_observability::GatewayMarkdownOutcome::Error,
                        started.elapsed(),
                        None,
                    );
                }
                crate::epic5_observability::record_outcome(
                    crate::epic5_observability::Epic5Operation::Notification,
                    crate::epic5_observability::Epic5Outcome::Unavailable,
                );
                crate::thread::replay::fail_current();
                error!(method, error = %error, "failed to encode notification");
                encode.finish(pioneer_observability::updates::Fact::Rejected);
                return None;
            }
        };

        if let Some(params) = notification.params.as_mut() {
            pioneer_observability::turn_startup::decorate_notification(params);
            pioneer_observability::updates::decorate(method, params);
        }
        let serialize_started = markdown_stream.map(|_| Instant::now());
        match serde_json::to_string(&notification) {
            Ok(payload) => {
                if let (Some(stream), Some(started)) = (markdown_stream, serialize_started.as_ref())
                {
                    record_markdown_notification_stage(
                        pioneer_observability::GatewayMarkdownStage::NotificationSerialize,
                        stream,
                        pioneer_observability::GatewayMarkdownOutcome::Ok,
                        started.elapsed(),
                        Some(payload.len()),
                    );
                }
                encode.finish(pioneer_observability::updates::Fact::Returned);
                Some(payload)
            }
            Err(error) => {
                if let (Some(stream), Some(started)) = (markdown_stream, serialize_started.as_ref())
                {
                    record_markdown_notification_stage(
                        pioneer_observability::GatewayMarkdownStage::NotificationSerialize,
                        stream,
                        pioneer_observability::GatewayMarkdownOutcome::Error,
                        started.elapsed(),
                        None,
                    );
                }
                crate::epic5_observability::record_outcome(
                    crate::epic5_observability::Epic5Operation::Notification,
                    crate::epic5_observability::Epic5Outcome::Unavailable,
                );
                crate::thread::replay::fail_current();
                error!(method, error = %error, "failed to serialize notification");
                encode.finish(pioneer_observability::updates::Fact::Rejected);
                None
            }
        }
    }

    pub(super) async fn send_serialized_notification_to_connections(
        &self,
        method: &str,
        serialized: &str,
        connection_ids: Vec<ConnectionId>,
    ) -> usize {
        let startup_key = pioneer_observability::turn_startup::outgoing_key(serialized);
        let update = pioneer_observability::updates::outgoing(serialized);
        let mut accepted = 0usize;
        for target_connection_id in connection_ids {
            let mut admission = pioneer_observability::updates::StageObservation::start(
                pioneer_observability::updates::Stage::FanoutAdmission,
            );
            let mut delivery = update.as_ref().map(|context| {
                context.boundary(pioneer_observability::scenario::Boundary::Delivery)
            });
            if let Some(key) = startup_key.as_deref() {
                pioneer_observability::turn_startup::queued_on_connection(
                    key,
                    target_connection_id,
                );
            }
            let outcome = self
                .session_manager
                .try_send_classified_notification_text(
                    target_connection_id,
                    serialized.to_owned(),
                    method,
                )
                .await;
            if let Some(delivery) = delivery.as_mut() {
                use pioneer_observability::updates::DeliveryOutcome;
                pioneer_observability::updates::finish_delivery(
                    delivery,
                    match &outcome {
                        Ok(crate::session::NotificationDelivery::Enqueued) => {
                            DeliveryOutcome::Admitted
                        }
                        Ok(crate::session::NotificationDelivery::Discarded) => {
                            DeliveryOutcome::Discarded
                        }
                        Ok(crate::session::NotificationDelivery::Reauthorize) => {
                            DeliveryOutcome::Reauthorize
                        }
                        Err(_) => DeliveryOutcome::Unavailable,
                    },
                );
            }
            admission.finish(
                if matches!(&outcome, Ok(crate::session::NotificationDelivery::Enqueued)) {
                    pioneer_observability::updates::Fact::Accepted
                } else {
                    pioneer_observability::updates::Fact::Suppressed
                },
            );
            if let Err(error) = &outcome {
                crate::epic5_observability::record_outcome(
                    crate::epic5_observability::Epic5Operation::Notification,
                    crate::epic5_observability::Epic5Outcome::Unavailable,
                );
                warn!(
                    connection_id = target_connection_id,
                    method,
                    error = %format!("{error:#}"),
                    "failed to send notification"
                );
            } else if matches!(outcome, Ok(crate::session::NotificationDelivery::Enqueued)) {
                accepted = accepted.saturating_add(1);
            } // Retired token/lease or terminal/revision/TTL supersession is not enqueue.
        }
        accepted
    }

    pub(super) async fn send_error(
        &self,
        connection_id: ConnectionId,
        mut response: JsonRpcErrorResponse,
    ) {
        if super::APP_CONTEXT_SEND
            .try_with(|(connection, request, write_possible)| {
                *connection == connection_id
                    && response.id.as_ref() == Some(request)
                    && !write_possible.load(std::sync::atomic::Ordering::Relaxed)
            })
            .unwrap_or(false)
        {
            let data = response
                .error
                .data
                .get_or_insert_with(|| serde_json::json!({}));
            if let Some(fields) = data.as_object_mut() {
                fields.insert("turn_start_not_committed".into(), true.into());
            } else {
                *data =
                    serde_json::json!({"turn_start_not_committed": true, "detail": data.take()});
            }
        }
        if let Some(key) = pioneer_observability::turn_startup::current_key() {
            pioneer_observability::turn_startup::finish(
                &key,
                pioneer_observability::turn_startup::Outcome::Rejected,
            );
        }
        if let Err(error) = self.send_json(connection_id, &response).await {
            warn!(
                connection_id,
                error = %format!("{error:#}"),
                "failed to send JSON-RPC error response"
            );
        }
    }

    pub(super) async fn send_json<T: Serialize>(
        &self,
        connection_id: ConnectionId,
        value: &T,
    ) -> anyhow::Result<()> {
        self.send_encoded_json(connection_id, serde_json::to_string(value)?)
            .await
    }
    pub(super) async fn send_encoded_json(
        &self,
        connection_id: ConnectionId,
        payload: String,
    ) -> anyhow::Result<()> {
        if let Some(access) = super::catalog_reads::Access::for_reply(connection_id) {
            return Box::pin(access.deliver(self, payload)).await;
        }
        self.session_manager.send_text(connection_id, payload).await
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CliRuntimeNotificationDisclosure {
    Full,
    Collaborator,
}

fn retain_thread_subscribers(
    subscribers: Vec<crate::thread::ThreadSubscriber>,
    candidate_connection_ids: &[ConnectionId],
) -> Vec<crate::thread::ThreadSubscriber> {
    let candidate_connection_ids = candidate_connection_ids
        .iter()
        .copied()
        .collect::<HashSet<_>>();
    subscribers
        .into_iter()
        .filter(|subscriber| candidate_connection_ids.contains(&subscriber.connection_id))
        .collect()
}
