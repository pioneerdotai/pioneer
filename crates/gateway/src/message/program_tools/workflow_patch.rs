//! A workflow mutation uses the same guards, permission evaluator, file locks
//! and durable commit observer as an interactive apply_patch.
use super::*;
use crate::patch_history_observer::{PostgresPatchObserver, reserve_patch_history_capacity};
use pioneer_tools::{
    PermissionActionKind, PermissionApprovalBroker, PermissionDecisionReason, PermissionIntent,
    PermissionRequestKey, ToolCallSource, ToolEventBus, ToolOrchestrator,
    apply_patch::{
        OperationKind, ValidatedPatchDocument,
        file_mutation::{PatchLimits, PatchRequest, PatchRequestSource},
        history::{AppliedPatchRecordOutcome, InvocationIdentity, PostgresAppliedPatchStore},
        parse_validated, validate_guards,
    },
    handlers::{ApplyPatchHandler, ReadFileHandler},
};
use pioneer_workflows::{Invocation, Origin};

fn parse(text: &str) -> anyhow::Result<ValidatedPatchDocument> {
    let limits = PatchLimits::default();
    let invalid = || anyhow::anyhow!("invalid_patch");
    let request =
        PatchRequest::from_provider_text(text, PatchRequestSource::NativeFunction, limits)
            .map_err(|_| invalid())?;
    let doc = parse_validated(&request, limits).map_err(|_| invalid())?;
    validate_guards(doc).map_err(|_| invalid())
}

struct PatchConsent {
    call_id: String,
    arguments: Value,
}
#[async_trait]
impl PermissionApprovalBroker for PatchConsent {
    async fn request_approval(
        &self,
        _: &PermissionEvaluationContext,
        call: &ToolInvocation,
        intent: &PermissionIntent,
        _: &PermissionRequestKey,
        _: PermissionDecisionReason,
    ) -> PermissionApprovalResolution {
        if intent.action == PermissionActionKind::FileWrite
            && call.call_id == self.call_id
            && call.tool_name == "apply_patch"
            && matches!(&call.payload,ToolPayload::Function{arguments} if arguments==&self.arguments)
        {
            PermissionApprovalResolution::AllowOnce
        } else {
            PermissionApprovalResolution::Deny {
                message: "action_changed".into(),
            }
        }
    }
}

struct PatchContext<'a> {
    snapshot: &'a TurnExecutionSecuritySnapshot,
    scope: &'a pioneer_crud::WorkflowScope,
    origin: &'a Origin,
    turn: &'a str,
}
impl PatchContext<'_> {
    async fn authorize(
        &self,
        name: &str,
        id: &str,
        arguments: Value,
        approved: Option<&Invocation>,
    ) -> anyhow::Result<(ToolInvocation, ToolEventTrace)> {
        let orchestrator = if let Some(call) = approved {
            ensure!(
                call.approved() && call.call_id == id && call.arguments == arguments,
                "access_denied"
            );
            ToolOrchestrator::with_approval_broker(
                Default::default(),
                Arc::new(PatchConsent {
                    call_id: id.to_owned(),
                    arguments: arguments.clone(),
                }),
            )
        } else {
            ToolOrchestrator::new(Default::default())
        };
        let mut invocation = ToolInvocation {
            call_id: id.to_owned(),
            tool_name: name.to_owned(),
            source: ToolCallSource::Model,
            payload: ToolPayload::Function { arguments },
            workdir: self.snapshot.sandbox.cwd.clone().into(),
            environment: Default::default(),
            attempt_id: 1,
            idempotency_key: None,
            recovery: Default::default(),
            permission_metadata: Default::default(),
            execution_security_snapshot: Some(self.snapshot.clone()),
            apply_patch_preflight: None,
            cancellation: approved
                .map(|c| c.cancellation.child_token())
                .unwrap_or_default(),
        };
        let trace = ToolEventBus::default().start_trace(
            self.turn.to_owned(),
            id.to_owned(),
            name.to_owned(),
        );
        let context = PermissionEvaluationContext {
            pending_approvals: Default::default(),
            workspace_id: Some(self.scope.workspace.clone()),
            thread_id: Some(self.origin.thread.clone()),
            turn_id: Some(self.turn.to_owned()),
            permission_profile: self.snapshot.permission_profile.clone(),
        };
        orchestrator
            .authorize_direct_invocation(&mut invocation, &trace, &context)
            .await?;
        Ok((invocation, trace))
    }
}
fn applied(id: &str) -> Value {
    json!({"applied":true,"callId":id})
}
impl MessageProcessor {
    pub(crate) async fn pin_workflow_patch(
        &self,
        scope: &pioneer_crud::WorkflowScope,
        origin: &Origin,
        authority: &Value,
        patch: &str,
    ) -> anyhow::Result<String> {
        let access = self
            .revalidate_workflow_step(scope, origin, authority, Some("apply_patch"))
            .await?;
        let ctx = PatchContext {
            scope,
            origin,
            turn: access.turn,
            snapshot: &access.snapshot,
        };
        let doc = parse(patch)?;
        let mut guards = std::collections::BTreeMap::new();
        let mut written = BTreeSet::new();
        for op in doc.operations {
            // Add and move destinations default to absent. The native planner
            // guards sources produced earlier in this same patch itself.
            if op.kind() != OperationKind::Add && !written.contains(op.path()) {
                let (call, trace) = ctx
                    .authorize(
                        "read_file",
                        &uuid::Uuid::new_v4().to_string(),
                        json!({"path":op.path(),"start_line":1,"max_lines":1}),
                        None,
                    )
                    .await?;
                let result = ReadFileHandler.handle(call, trace).await?.raw_json();
                let version = result["version"].as_str().context("base_changed")?;
                if let Some(expected) = op.source_guard {
                    ensure!(expected.to_string() == version, "base_changed");
                } else {
                    guards.insert(op.operation.header_line, format!("*** If-Match: {version}"));
                }
            }
            written.insert(op.path().to_owned());
            if let Some(dest) = op.operation.move_to {
                written.insert(dest);
            }
        }
        if guards.is_empty() {
            return Ok(patch.to_owned());
        }
        let mut lines = Vec::new();
        for (i, line) in patch.split('\n').enumerate() {
            lines.push(line);
            if let Some(guard) = guards.get(&(i + 1)) {
                lines.push(guard.as_str())
            }
        }
        let pinned = lines.join("\n");
        parse(&pinned)?;
        Ok(pinned)
    }
    pub(crate) async fn applied_workflow_patch(
        &self,
        origin: &Origin,
        call_id: &str,
    ) -> anyhow::Result<Option<Value>> {
        let identity = InvocationIdentity::new(
            &origin.thread,
            origin.turn.as_deref().context("missing turn")?,
            call_id,
        )?;
        let history = PostgresAppliedPatchStore::new(self.crud_store.database_connection());
        Ok(history
            .get(&identity)
            .await?
            .filter(|prior| prior.record.outcome == AppliedPatchRecordOutcome::Applied)
            .map(|_| applied(call_id)))
    }
    pub(super) async fn apply_workflow_patch(
        &self,
        call: &Invocation,
        turn: &str,
        snapshot: &TurnExecutionSecuritySnapshot,
    ) -> anyhow::Result<Value> {
        let id = &call.call_id;
        let identity = InvocationIdentity::new(&call.origin.thread, turn, id)?;
        let db = self.crud_store.database_connection();
        let history = PostgresAppliedPatchStore::new(db.clone());
        ensure!(call.approved(), "access_denied");
        if let Some(prior) = history.get(&identity).await? {
            ensure!(
                prior.record.outcome == AppliedPatchRecordOutcome::Applied,
                "outcome_unknown"
            );
            return Ok(applied(id));
        }
        let ctx = PatchContext {
            scope: &call.scope,
            origin: &call.origin,
            turn,
            snapshot,
        };
        let (invocation, trace) = ctx
            .authorize("apply_patch", id, call.arguments.clone(), Some(call))
            .await?;
        let observer = Arc::new(PostgresPatchObserver::new(
            db,
            identity.clone(),
            reserve_patch_history_capacity().await?,
        ));
        let result = ApplyPatchHandler
            .handle_with_source_and_observer(
                invocation,
                trace,
                PatchRequestSource::NativeFunction,
                &identity,
                observer,
            )
            .await;
        if result.as_ref().is_ok_and(|r| r.success()) {
            return Ok(applied(id));
        }
        if let Some(value) = self.applied_workflow_patch(&call.origin, id).await? {
            return Ok(value);
        }
        if result.is_err() {
            anyhow::bail!("outcome_unknown")
        }
        anyhow::bail!("patch_failed")
    }
}
