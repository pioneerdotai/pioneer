use super::*;
use crate::contract::{InvalidArguments, operation, schema};
use pioneer_tools::{
    ConfiguredToolSpec, ExecutionClass, FunctionToolOutput, PayloadKind, ToolError, ToolHandler,
    ToolIdempotencyMode, ToolInvocation, ToolOutput, ToolOutputProjectionKind, ToolPayload,
    ToolRecoveryMetadata, ToolRetryClass, ToolSpec, dynamic_unknown_output_policy,
};

pub fn specs() -> Vec<ConfiguredToolSpec> {
    pioneer_tools::WORKFLOW_DOMAIN_TOOL_NAMES
        .iter()
        // Launch catalogs belong to the Gateway's shared agent-action handler.
        .filter(|name| pioneer_tools::launch_catalog_original(name).is_none())
        .map(|&name| {
            let (description, required, _) = operation(name);
            let mutation = required.contains("requestId");
            let spec = ConfiguredToolSpec::with_output_projection(
                ToolSpec::new(name, description, schema(name), PayloadKind::Function)
                    .with_recovery(ToolRecoveryMetadata {
                        retry_class: ToolRetryClass::Transient,
                        idempotency_mode: if mutation {
                            ToolIdempotencyMode::RequiresKey
                        } else {
                            ToolIdempotencyMode::Safe
                        },
                        max_attempts: if mutation { 1 } else { 2 },
                        can_resume: !mutation,
                        max_wall_clock_secs: None,
                    }),
                ExecutionClass::Shared,
                dynamic_unknown_output_policy(),
                ToolOutputProjectionKind::DynamicGeneric,
            );
            if name == "workflow_run_wait" {
                spec.with_turn_item_execution_class(
                    pioneer_protocol::TurnItemExecutionClass::DurableWait,
                )
            } else {
                spec
            }
        })
        .collect()
}

pub struct Handler(pub WorkflowService);

// Limit diagnostics to validation and domain errors. Driver, authorization
// and provider errors may contain private execution details.
pub fn public_failure(label: &str) -> String {
    match label {
        "not_found"
        | "decision_unavailable"
        | "missing_provider"
        | "invalid_trigger"
        | "webhook_unavailable"
        | "invalid scheduleId"
        | "request_conflict"
        | "sequence_conflict"
        | "revision_conflict"
        | "ambiguous_resume_label"
        | "suspension_not_found"
        | "suspension_expired"
        | "invalid_resume_data"
        | "human_approval_required"
        | "human_reply_required"
        | "message_closed"
        | "message_locked"
        | "message_version_conflict"
        | "invalid_message"
        | "invalid_transition"
        | "access_denied"
        | "archived"
        | "immutable_key"
        | "invalid_cursor"
        | "stream_unavailable"
        | "input_unavailable"
        | "history_in_use"
        | "history_not_ready"
        | "invalid_definition"
        | "unsupported_format"
        | "unknown_step"
        | "unsupported_view"
        | "unsupported_catalog"
        | "artifact_unavailable"
        | "incompatible-schema"
        | "ambiguous_update"
        | "invalid requestId"
        | "invalid otherRevision"
        | "invalid workflowId"
        | "invalid runId"
        | "invalid sourceRunId"
        | "invalid targetPath"
        | "checkpoint_unavailable"
        | "expected object"
        | "unexpected fields"
        | "invalid id or description"
        | "exactly one of definition and definitionRef is required" => label.to_owned(),
        _ => "workflow_operation_failed".into(),
    }
}
#[async_trait]
impl ToolHandler for Handler {
    async fn handle(
        &self,
        invocation: ToolInvocation,
        trace: pioneer_tools::ToolEventTrace,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        let name = invocation.tool_name;
        if !pioneer_tools::WORKFLOW_DOMAIN_TOOL_NAMES.contains(&name.as_str())
            || !self.0.allowed.contains(&name)
        {
            return Err(ToolError::NotFound(name));
        }
        let args = match invocation.payload {
            ToolPayload::Function { arguments } => arguments,
            ToolPayload::Custom { input } => parse_json(input.as_bytes())
                .map_err(|_| ToolError::invalid_arguments("invalid JSON"))?,
            _ => return Err(ToolError::invalid_arguments("expected workflow parameters")),
        };
        let activity = || trace.emit_heartbeat(invocation.attempt_id);
        let (result, success) =
            match Box::pin(self.0.command_with_activity(&name, &args, Some(&activity))).await {
                Ok(result) => (result, true),
                Err(e) => {
                    if let Some(invalid) = e.downcast_ref::<InvalidArguments>() {
                        return Err(ToolError::invalid_arguments(invalid.0.clone()));
                    }
                    if let Some(issue) = e.downcast_ref::<Issue>() {
                        // Preserve the typed payload through both CLI and native
                        // projections. Invalid writes still count as failed calls.
                        (json!({"error":issue.code,"issues":[issue]}), false)
                    } else {
                        return Err(ToolError::execution_failed(public_failure(&e.to_string())));
                    }
                }
            };
        Ok(Box::new(FunctionToolOutput::with_payload(
            result.to_string(),
            success,
            result,
        )))
    }
}
