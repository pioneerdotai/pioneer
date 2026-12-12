use crate::events::CanonicalTurnEventPayload;
use pioneer_protocol::{
    AgentMessagePhase, TurnItem, TurnPermissionAuditEvent, TurnPermissionAuditEventKind,
};

/// Portable text for an assistant message emitted before the turn's final answer.
/// The marker is added only when projecting a typed canonical item.
pub fn portable_commentary_text(text: &str) -> String {
    format!("[Intermediate assistant message (commentary); not the final answer]\n{text}")
}

/// Typed model-facing projection of a canonical event. Canonical events remain
/// durable and available to execution, audit and UI consumers; this policy
/// controls only whether and how their text enters model history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CanonicalEventModelProjection {
    Omit,
    Input,
    Assistant(String),
    Commentary(String),
    User(String),
    Default,
}

impl CanonicalEventModelProjection {
    pub fn is_omitted(&self) -> bool {
        matches!(self, Self::Omit)
    }
}

fn meaningful_reasoning(summary: &[String], content: &[String]) -> Vec<String> {
    content
        .iter()
        .chain(summary)
        .filter(|part| !part.trim().is_empty())
        .cloned()
        .collect()
}

fn technical_system_event(item: &TurnItem, service_filter: bool) -> bool {
    let TurnItem::SystemEvent { code, details, .. } = item else {
        return false;
    };
    match code.as_deref() {
        Some("agent_thread_status_changed" | "codex_request_retried") => true,
        Some(
            "agent_runtime_item_updated"
            | "cli_runtime_turn_steer"
            | "task.finalization.snapshot"
            | "provider_usage"
            | "provider_phase"
            | "runtime_operation",
        ) if service_filter => true,
        Some("agent_runtime_event") => {
            details
                .as_ref()
                .and_then(|details| details.get("nativeMethod"))
                .and_then(serde_json::Value::as_str)
                == Some("thread/tokenUsage/updated")
        }
        Some("agent_runtime_item") if service_filter => {
            details
                .as_ref()
                .and_then(|details| details.get("nativeItemKind"))
                .and_then(serde_json::Value::as_str)
                == Some("tokenUsage")
        }
        _ => false,
    }
}

fn permission_text(event: &TurnPermissionAuditEvent) -> String {
    let details = serde_json::json!({
        "event_kind": event.event_kind,
        "decision": event.decision,
        "reason": event.reason,
        "security_reason_code": event.security_reason_code,
        "security_capability": event.security_capability,
        "tool_name": event.tool_name,
        "action_kind": event.action_kind,
        "cached": event.cached,
    });
    format!("Historical permission event:\n{details}")
}

fn system_event_text(item: &TurnItem) -> Option<String> {
    let TurnItem::SystemEvent {
        level,
        message,
        code,
        details,
        ..
    } = item
    else {
        return None;
    };
    let event = serde_json::json!({
        "level": level,
        "message": message,
        "code": code,
        "details": details,
    });
    Some(format!("Recorded historical system event:\n{event}"))
}

pub fn canonical_item_model_projection(item: &TurnItem) -> CanonicalEventModelProjection {
    item_model_projection(item, true)
}

/// Historical representation of an item already accepted into a frozen or
/// compaction manifest. New execution/admission must use the current policy.
pub fn canonical_item_model_projection_before_service_filter(
    item: &TurnItem,
) -> CanonicalEventModelProjection {
    item_model_projection(item, false)
}

fn item_model_projection(item: &TurnItem, service_filter: bool) -> CanonicalEventModelProjection {
    match item {
        TurnItem::Reasoning {
            summary, content, ..
        } => {
            let parts = meaningful_reasoning(summary, content);
            if parts.is_empty() {
                CanonicalEventModelProjection::Omit
            } else {
                CanonicalEventModelProjection::Assistant(format!(
                    "Reasoning recorded for a previous response:\n{}",
                    parts.join("\n")
                ))
            }
        }
        TurnItem::SystemEvent { .. } if technical_system_event(item, service_filter) => {
            CanonicalEventModelProjection::Omit
        }
        TurnItem::SystemEvent { .. } => {
            CanonicalEventModelProjection::User(system_event_text(item).unwrap())
        }
        TurnItem::AgentMessage { text, .. } if text.trim().is_empty() => {
            CanonicalEventModelProjection::Omit
        }
        TurnItem::AgentMessage {
            text,
            phase: AgentMessagePhase::Commentary,
            ..
        } => CanonicalEventModelProjection::Commentary(text.clone()),
        TurnItem::AgentMessage { text, .. } => {
            CanonicalEventModelProjection::Assistant(text.clone())
        }
        TurnItem::UserMessage { attachments, .. } if attachments.is_empty() => {
            CanonicalEventModelProjection::Omit
        }
        _ => CanonicalEventModelProjection::Default,
    }
}

pub fn canonical_event_model_projection(
    event: &CanonicalTurnEventPayload,
) -> CanonicalEventModelProjection {
    event_model_projection(event, true)
}

/// Historical projection for authenticating frozen wire messages and reading
/// sources already accepted into an immutable compaction manifest.
pub fn canonical_event_model_projection_before_service_filter(
    event: &CanonicalTurnEventPayload,
) -> CanonicalEventModelProjection {
    event_model_projection(event, false)
}

fn event_model_projection(
    event: &CanonicalTurnEventPayload,
    service_filter: bool,
) -> CanonicalEventModelProjection {
    use CanonicalEventModelProjection as Projection;
    use CanonicalTurnEventPayload as Event;
    match event {
        Event::TurnStarted(value) if !value.input.is_empty() => Projection::Input,
        Event::TurnMessageEdited(value) if !value.input.is_empty() => Projection::Input,
        Event::TurnStarted(_) | Event::TurnMessageEdited(_) | Event::TurnMessageDeleted(_) => {
            Projection::Omit
        }
        Event::ItemStarted(value) if technical_system_event(&value.item, service_filter) => {
            Projection::Omit
        }
        Event::ItemCompleted(value) => item_model_projection(&value.item, service_filter),
        Event::ItemUpdated(value) => match &value.item {
            // An update is not a completed assistant reply. Keep its historical
            // status envelope, while an empty update has no model body at all.
            TurnItem::AgentMessage { text, .. } if !text.trim().is_empty() => Projection::Default,
            _ => item_model_projection(&value.item, service_filter),
        },
        // Retry scheduling/attempt bookkeeping is not a model action. The
        // actual tool result (including its error) and interrupted-round
        // projection carry the outcome. Keep exhausted/non-retryable states:
        // those change what the model may do next.
        Event::ItemRetryScheduled(_)
        | Event::ItemRetryAttemptStarted(_)
        | Event::ItemToolRetryScheduled(_)
        | Event::ItemRecoverySucceeded(_)
            if service_filter =>
        {
            Projection::Omit
        }
        Event::ItemToolRetryResolved(value)
            if service_filter
                && value.resolution == pioneer_protocol::ToolRetryResolution::Succeeded =>
        {
            Projection::Omit
        }
        Event::TurnExecutionWindowStarted(_)
        | Event::TurnExecutionWindowCheckpointed(_)
        | Event::TurnExecutionWindowContinued(_) => Projection::Omit,
        Event::TurnExecutionWindowExhausted(value) => Projection::User(format!(
            "Historical execution limit exhausted ({:?}, {}/{}): {}",
            value.exhaustion_reason, value.observed, value.limit, value.reason
        )),
        Event::TurnExecutionWindowBlocked(value) => {
            Projection::User(format!("Historical execution blocked: {}", value.reason))
        }
        // Automatic allows are audit receipts, not live model input. Keep the
        // old projection available when authenticating immutable manifests.
        Event::TurnPermissionAudit(value)
            if service_filter
                && value.event_kind == TurnPermissionAuditEventKind::DecisionAllowed =>
        {
            Projection::Omit
        }
        Event::TurnPermissionAudit(value)
            if matches!(
                value.event_kind,
                TurnPermissionAuditEventKind::ProfileSelected
                    | TurnPermissionAuditEventKind::SecuritySnapshotResolved
            ) =>
        {
            Projection::Omit
        }
        Event::TurnPermissionAudit(value) => Projection::User(permission_text(value)),
        Event::TurnCompleted(_) if service_filter => Projection::Omit,
        Event::TurnCompleted(value) => {
            Projection::User(format!("Historical turn status: {:?}", value.turn.status))
        }
        Event::TurnFailed(value) => Projection::User(format!(
            "Historical turn {:?}: {:?}",
            value.turn.status, value.turn.error
        )),
        Event::TurnBlocked(value) => {
            Projection::User(format!("Historical turn blocked: {:?}", value.turn.error))
        }
        _ => Projection::Default,
    }
}

/// Computed from the typed event before a writer is acquired. These identities
/// let projection skip technical copies without parsing their retained bodies.
pub fn event_projection_metadata(
    event: &CanonicalTurnEventPayload,
) -> (Option<String>, &'static str) {
    use CanonicalTurnEventPayload as Event;
    use pioneer_protocol::TurnItem;
    let (item, update) = match event {
        Event::ItemStarted(value) => {
            let kind = if matches!(&value.item, TurnItem::SystemEvent {code:Some(code), ..} if code=="agent_context_compaction")
            {
                "technical"
            } else {
                "start"
            };
            return (Some(value.item.item_id().into()), kind);
        }
        Event::ItemCompleted(value) => (&value.item, false),
        Event::ItemUpdated(value) => (&value.item, true),
        Event::TurnStarted(_) => return (None, "input"),
        Event::TurnMessageEdited(_) => return (None, "input_revision"),
        Event::TurnMessageDeleted(_) => return (None, "input_deleted"),
        _ => {
            let kind = if canonical_event_model_projection(event).is_omitted() {
                "technical"
            } else {
                "status"
            };
            return (None, kind);
        }
    };
    let kind = match item {
        TurnItem::SystemEvent { code, .. }
            if code.as_deref() == Some("agent_context_compaction") =>
        {
            "technical"
        }
        // Input-copy identities are structural even when their visible body is
        // empty. Revisions/deletions use them to suppress stale text and
        // attachment references.
        TurnItem::UserMessage { .. } => "input_copy",
        _ if canonical_event_model_projection(event).is_omitted() => "technical",
        TurnItem::Task { .. } if update => "task_card_update",
        _ if update => "update",
        TurnItem::Reasoning { .. } => "reasoning",
        TurnItem::AgentMessage { .. } => "assistant",
        TurnItem::SystemEvent { .. } => "observation",
        _ => "tool_observation",
    };
    (Some(item.item_id().into()), kind)
}

#[cfg(test)]
mod tests {
    use super::*;
    use pioneer_protocol::{
        ExecutionWindowExhaustionReason, ExecutionWindowStatus, ItemCompletedNotification,
        ItemUpdatedNotification, SystemEventLevel, TurnExecutionWindowBlockedNotification,
        TurnExecutionWindowCheckpointedNotification, TurnExecutionWindowContinuedNotification,
        TurnExecutionWindowExhaustedNotification, TurnExecutionWindowStartedNotification,
        TurnMessageDeletedEvent, TurnMessageEditedEvent, TurnPermissionAuditDecision,
        TurnPermissionMode, TurnPermissionProfileSnapshot, TurnPermissionProfileSource, TurnStatus,
    };

    fn completed(item: TurnItem) -> CanonicalTurnEventPayload {
        CanonicalTurnEventPayload::ItemCompleted(ItemCompletedNotification {
            workspace_id: "ws".into(),
            thread_id: "thread".into(),
            turn_id: "turn".into(),
            item,
        })
    }

    fn reasoning(summary: &[&str], content: &[&str]) -> TurnItem {
        TurnItem::Reasoning {
            id: "reasoning".into(),
            summary: summary.iter().map(|value| (*value).into()).collect(),
            content: content.iter().map(|value| (*value).into()).collect(),
        }
    }

    fn agent_message(text: &str) -> TurnItem {
        TurnItem::AgentMessage {
            id: "agent-message".into(),
            text: text.into(),
            phase: Default::default(),
            markdown: None,
            markdown_version: None,
        }
    }

    #[test]
    fn codex_retry_notice_is_technical_in_every_model_history_projection() {
        let item = TurnItem::SystemEvent {
            id: "retry-attempt-1".into(),
            level: SystemEventLevel::Warning,
            message: "Codex reported a request retry after a temporary failure.".into(),
            code: Some("codex_request_retried".into()),
            details: None,
        };
        assert!(canonical_item_model_projection(&item).is_omitted());
        for event in [
            CanonicalTurnEventPayload::ItemStarted(pioneer_protocol::ItemStartedNotification {
                workspace_id: "ws".into(),
                thread_id: "thread".into(),
                turn_id: "turn".into(),
                item: item.clone(),
            }),
            completed(item.clone()),
            CanonicalTurnEventPayload::ItemUpdated(ItemUpdatedNotification {
                workspace_id: "ws".into(),
                thread_id: "thread".into(),
                turn_id: "turn".into(),
                item,
            }),
        ] {
            assert!(canonical_event_model_projection(&event).is_omitted());
            assert!(canonical_event_model_projection_before_service_filter(&event).is_omitted());
            if !matches!(event, CanonicalTurnEventPayload::ItemStarted(_)) {
                assert_eq!(event_projection_metadata(&event).1, "technical");
            }
        }
    }

    #[test]
    fn commentary_projection_preserves_typed_phase_and_original_text() {
        let mut item = agent_message("Inspecting the tool result.");
        let TurnItem::AgentMessage { phase, .. } = &mut item else {
            unreachable!()
        };
        *phase = AgentMessagePhase::Commentary;
        let canonical = serde_json::to_string(&item).unwrap();
        assert_eq!(
            canonical_item_model_projection(&item),
            CanonicalEventModelProjection::Commentary("Inspecting the tool result.".into())
        );
        assert_eq!(
            canonical_event_model_projection(&completed(item.clone())),
            CanonicalEventModelProjection::Commentary("Inspecting the tool result.".into())
        );
        assert_eq!(serde_json::to_string(&item).unwrap(), canonical);
        assert_eq!(
            portable_commentary_text("Inspecting the tool result."),
            "[Intermediate assistant message (commentary); not the final answer]\nInspecting the tool result."
        );
        assert_eq!(
            canonical_item_model_projection(&agent_message("Final answer.")),
            CanonicalEventModelProjection::Assistant("Final answer.".into())
        );
        let legacy: TurnItem = serde_json::from_value(serde_json::json!({
            "type": "agentMessage", "id": "legacy", "text": "Older answer."
        }))
        .unwrap();
        assert_eq!(
            canonical_item_model_projection(&legacy),
            CanonicalEventModelProjection::Assistant("Older answer.".into())
        );
    }

    fn system(code: &str, details: Option<serde_json::Value>) -> TurnItem {
        TurnItem::SystemEvent {
            id: "system".into(),
            level: SystemEventLevel::Info,
            message: "synthetic system event".into(),
            code: Some(code.into()),
            details,
        }
    }

    fn permission(kind: TurnPermissionAuditEventKind) -> TurnPermissionAuditEvent {
        TurnPermissionAuditEvent {
            workspace_id: "ws".into(),
            thread_id: "thread".into(),
            turn_id: "turn".into(),
            event_kind: kind,
            profile_mode: TurnPermissionMode::FullAccess,
            profile_source: TurnPermissionProfileSource::Defaulted,
            security_snapshot_id: None,
            security_snapshot_version: None,
            security_reason_code: Some("synthetic_reason".into()),
            security_capability: None,
            item_id: None,
            tool_call_id: None,
            tool_name: Some("synthetic_tool".into()),
            action_kind: None,
            request_key: None,
            decision: Some(TurnPermissionAuditDecision::Deny),
            reason: None,
            cached: false,
        }
    }

    #[test]
    fn empty_reasoning_has_no_model_projection() {
        for item in [
            reasoning(&[], &[]),
            reasoning(&["", " \t"], &[]),
            reasoning(&[], &["\n", "   "]),
            reasoning(&[" "], &["\t"]),
        ] {
            assert_eq!(
                canonical_event_model_projection(&completed(item)),
                CanonicalEventModelProjection::Omit
            );
        }
    }

    #[test]
    fn meaningful_reasoning_is_preserved_from_each_field() {
        for (item, expected) in [
            (reasoning(&[], &["content"]), "content"),
            (reasoning(&["summary"], &[]), "summary"),
            (reasoning(&["summary"], &["content"]), "content\nsummary"),
        ] {
            assert_eq!(
                canonical_event_model_projection(&completed(item)),
                CanonicalEventModelProjection::Assistant(format!(
                    "Reasoning recorded for a previous response:\n{expected}"
                ))
            );
        }
    }

    #[test]
    fn empty_agent_messages_are_omitted_for_completed_updated_and_item_projection() {
        for text in ["", " ", "\n\t"] {
            let item = agent_message(text);
            assert!(canonical_item_model_projection(&item).is_omitted());
            assert!(canonical_event_model_projection(&completed(item.clone())).is_omitted());
            assert!(
                canonical_event_model_projection(&CanonicalTurnEventPayload::ItemUpdated(
                    ItemUpdatedNotification {
                        workspace_id: "ws".into(),
                        thread_id: "thread".into(),
                        turn_id: "turn".into(),
                        item,
                    }
                ))
                .is_omitted()
            );
        }
        assert_eq!(
            canonical_item_model_projection(&agent_message("meaningful answer")),
            CanonicalEventModelProjection::Assistant("meaningful answer".into())
        );
        assert_eq!(
            canonical_event_model_projection(&completed(agent_message("meaningful answer"))),
            CanonicalEventModelProjection::Assistant("meaningful answer".into())
        );
        assert_eq!(
            canonical_event_model_projection(&CanonicalTurnEventPayload::ItemUpdated(
                ItemUpdatedNotification {
                    workspace_id: "ws".into(),
                    thread_id: "thread".into(),
                    turn_id: "turn".into(),
                    item: agent_message("meaningful update"),
                }
            )),
            CanonicalEventModelProjection::Default
        );
    }

    #[test]
    fn only_structurally_identified_system_notifications_are_omitted() {
        assert_eq!(
            canonical_event_model_projection(&completed(system(
                "agent_thread_status_changed",
                None
            ))),
            CanonicalEventModelProjection::Omit
        );
        assert_eq!(
            canonical_event_model_projection(&completed(system(
                "agent_runtime_event",
                Some(
                    serde_json::json!({"nativeMethod":"thread/tokenUsage/updated","usage":"[REDACTED]"})
                )
            ))),
            CanonicalEventModelProjection::Omit
        );
        assert_eq!(
            canonical_event_model_projection(&completed(system(
                "agent_runtime_event",
                Some(serde_json::json!({
                    "nativeMethod": "thread/tokenUsage/updated",
                    "usage": {"inputTokens": 123, "outputTokens": 45}
                }))
            ))),
            CanonicalEventModelProjection::Omit
        );
        assert!(
            !canonical_event_model_projection(&completed(system(
                "quoted_user_text",
                Some(serde_json::json!({"text":"Thread status changed [REDACTED]"}))
            )))
            .is_omitted()
        );
        let plan = TurnItem::SystemEvent {
            id: "plan".into(),
            level: SystemEventLevel::Info,
            message: "Plan updated".into(),
            code: Some("agent_plan_updated".into()),
            details: Some(serde_json::json!({
                "plan": [{"step": "Preserve the real plan", "status": "in_progress"}]
            })),
        };
        let CanonicalEventModelProjection::User(text) = canonical_item_model_projection(&plan)
        else {
            panic!("plan event must remain model-visible");
        };
        assert!(text.contains("Preserve the real plan"));
    }

    #[test]
    fn provider_usage_is_omitted_from_current_history_with_legacy_digest_projection_retained() {
        let item = system(
            "provider_usage",
            Some(serde_json::json!({
                "schema_version": 1,
                "nativeMethod": "provider/usage/observed",
                "physical_attempt_id": "attempt",
                "usage": {"input_tokens": 100, "output_tokens": 0, "cache_read_input_tokens": 80}
            })),
        );
        assert!(canonical_item_model_projection(&item).is_omitted());
        for event in [
            CanonicalTurnEventPayload::ItemStarted(pioneer_protocol::ItemStartedNotification {
                workspace_id: "ws".into(),
                thread_id: "thread".into(),
                turn_id: "turn".into(),
                item: item.clone(),
            }),
            completed(item.clone()),
            CanonicalTurnEventPayload::ItemUpdated(ItemUpdatedNotification {
                workspace_id: "ws".into(),
                thread_id: "thread".into(),
                turn_id: "turn".into(),
                item: item.clone(),
            }),
        ] {
            assert!(canonical_event_model_projection(&event).is_omitted());
            assert!(!canonical_event_model_projection_before_service_filter(&event).is_omitted());
            let expected_kind = if matches!(&event, CanonicalTurnEventPayload::ItemStarted(_)) {
                "start"
            } else {
                "technical"
            };
            assert_eq!(event_projection_metadata(&event).1, expected_kind);
        }
    }

    #[test]
    fn routine_permission_snapshots_are_omitted_but_denials_and_sandbox_failures_remain() {
        for kind in [
            TurnPermissionAuditEventKind::ProfileSelected,
            TurnPermissionAuditEventKind::SecuritySnapshotResolved,
        ] {
            assert!(
                canonical_event_model_projection(&CanonicalTurnEventPayload::TurnPermissionAudit(
                    permission(kind)
                ))
                .is_omitted()
            );
        }
        for kind in [
            TurnPermissionAuditEventKind::DecisionDenied,
            TurnPermissionAuditEventKind::ApprovalRequested,
            TurnPermissionAuditEventKind::SecuritySandboxDegraded,
            TurnPermissionAuditEventKind::SecuritySandboxUnavailable,
        ] {
            assert!(
                !canonical_event_model_projection(&CanonicalTurnEventPayload::TurnPermissionAudit(
                    permission(kind)
                ))
                .is_omitted()
            );
        }
        for decision in [
            TurnPermissionAuditDecision::Allow,
            TurnPermissionAuditDecision::Deny,
            TurnPermissionAuditDecision::Cancelled,
            TurnPermissionAuditDecision::Expired,
        ] {
            let mut event = permission(TurnPermissionAuditEventKind::ApprovalResolved);
            event.decision = Some(decision);
            event.security_capability = Some(pioneer_protocol::TurnSecurityCapabilityKind::Network);
            let CanonicalEventModelProjection::User(text) = canonical_event_model_projection(
                &CanonicalTurnEventPayload::TurnPermissionAudit(event),
            ) else {
                panic!("permission resolution must remain visible");
            };
            assert!(text.contains(&serde_json::to_string(&decision).unwrap()));
            assert!(text.contains("network"));
            assert!(text.contains("synthetic_reason"));
        }
    }

    fn turn() -> pioneer_protocol::Turn {
        pioneer_protocol::Turn {
            work_owner: Default::default(),
            id: "turn".into(),
            status: TurnStatus::InProgress,
            turn_kind: Default::default(),
            origin: Default::default(),
            mode: pioneer_protocol::ThreadMode::Chat,
            author: None,
            reply_to_turn_id: None,
            mentions: vec![],
            message_revision: 1,
            message_deleted: false,
            error: None,
            prompt_manifest: None,
            permission_profile: TurnPermissionProfileSnapshot::from_mode(
                TurnPermissionMode::FullAccess,
                TurnPermissionProfileSource::Defaulted,
            ),
        }
    }

    #[test]
    fn service_events_only_leave_the_current_model_projection() {
        use CanonicalTurnEventPayload as Event;
        use pioneer_protocol::{
            ItemRetryAttemptStartedNotification, TurnCompletedNotification, TurnItemType,
        };

        let completed_turn = CanonicalTurnEventPayload::TurnCompleted(TurnCompletedNotification {
            workspace_id: "ws".into(),
            thread_id: "thread".into(),
            turn: turn(),
        });
        let retry = CanonicalTurnEventPayload::ItemRetryAttemptStarted(
            ItemRetryAttemptStartedNotification {
                workspace_id: "ws".into(),
                thread_id: "thread".into(),
                turn_id: "turn".into(),
                item_id: "tool".into(),
                item_type: TurnItemType::CommandExecution,
                recovery_job_id: "recovery".into(),
                attempt_number: 2,
            },
        );
        let scheduled =
            Event::ItemRetryScheduled(pioneer_protocol::ItemRetryScheduledNotification {
                workspace_id: "ws".into(),
                thread_id: "thread".into(),
                turn_id: "turn".into(),
                item_id: "tool".into(),
                item_type: TurnItemType::CommandExecution,
                recovery_job_id: "recovery".into(),
                attempt_number: 2,
                next_run_at_unix: 1,
                reason: Some("retry".into()),
            });
        let recovered =
            Event::ItemRecoverySucceeded(pioneer_protocol::ItemRecoverySucceededNotification {
                workspace_id: "ws".into(),
                thread_id: "thread".into(),
                turn_id: "turn".into(),
                item_id: "tool".into(),
                item_type: TurnItemType::CommandExecution,
                recovery_job_id: "recovery".into(),
                attempt_number: 2,
            });
        let tool_scheduled =
            Event::ItemToolRetryScheduled(pioneer_protocol::ItemToolRetryScheduledNotification {
                workspace_id: "ws".into(),
                thread_id: "thread".into(),
                turn_id: "turn".into(),
                item_id: "tool".into(),
                item_type: TurnItemType::CommandExecution,
                tool_retry_episode_id: "episode".into(),
                tool_name: "read_file".into(),
                attempt_number: 2,
                error_class: pioneer_protocol::ToolRetryErrorClass::NotFound,
                retry_hint: "retry".into(),
                budgets: vec![],
                failure_signature_fingerprint: "fingerprint".into(),
                reason: "retry".into(),
            });
        let mut allowed = permission(TurnPermissionAuditEventKind::DecisionAllowed);
        allowed.decision = Some(TurnPermissionAuditDecision::Allow);
        for event in [
            completed_turn,
            retry,
            scheduled,
            recovered,
            tool_scheduled,
            Event::TurnPermissionAudit(allowed),
        ] {
            assert!(canonical_event_model_projection(&event).is_omitted());
            assert!(!canonical_event_model_projection_before_service_filter(&event).is_omitted());
            assert_eq!(event_projection_metadata(&event).1, "technical");
        }
        for code in [
            "agent_runtime_item_updated",
            "cli_runtime_turn_steer",
            "task.finalization.snapshot",
            "runtime_operation",
        ] {
            let item = system(code, Some(serde_json::json!({"synthetic": true})));
            assert!(canonical_item_model_projection(&item).is_omitted());
            let started =
                CanonicalTurnEventPayload::ItemStarted(pioneer_protocol::ItemStartedNotification {
                    workspace_id: "ws".into(),
                    thread_id: "thread".into(),
                    turn_id: "turn".into(),
                    item: item.clone(),
                });
            assert!(canonical_event_model_projection(&started).is_omitted());
            assert!(!canonical_event_model_projection_before_service_filter(&started).is_omitted());
            for event in [
                completed(item.clone()),
                CanonicalTurnEventPayload::ItemUpdated(ItemUpdatedNotification {
                    workspace_id: "ws".into(),
                    thread_id: "thread".into(),
                    turn_id: "turn".into(),
                    item,
                }),
            ] {
                assert!(canonical_event_model_projection(&event).is_omitted());
                assert!(
                    !canonical_event_model_projection_before_service_filter(&event).is_omitted()
                );
                assert_eq!(event_projection_metadata(&event).1, "technical");
            }
        }
        for code in ["diff_updated", "agent_plan_updated", "tool_result", "error"] {
            assert!(!canonical_event_model_projection(&completed(system(code, None))).is_omitted());
        }
        assert!(
            !canonical_event_model_projection(&completed(reasoning(&[], &["why it failed"])))
                .is_omitted()
        );
        assert!(
            !canonical_event_model_projection(&completed(agent_message("Final answer.")))
                .is_omitted()
        );
    }

    #[test]
    fn model_omission_does_not_erase_input_revision_or_deletion_markers() {
        let edited = CanonicalTurnEventPayload::TurnMessageEdited(TurnMessageEditedEvent {
            workspace_id: "ws".into(),
            thread_id: "thread".into(),
            turn: turn(),
            input: vec![],
            changed_by: pioneer_protocol::PersistedActorRef::System,
            changed_at: 1,
        });
        let deleted = CanonicalTurnEventPayload::TurnMessageDeleted(TurnMessageDeletedEvent {
            workspace_id: "ws".into(),
            thread_id: "thread".into(),
            turn: turn(),
            deleted_by: pioneer_protocol::PersistedActorRef::System,
            deleted_at: 2,
        });
        assert!(canonical_event_model_projection(&edited).is_omitted());
        assert!(canonical_event_model_projection(&deleted).is_omitted());
        assert_eq!(event_projection_metadata(&edited), (None, "input_revision"));
        assert_eq!(event_projection_metadata(&deleted), (None, "input_deleted"));
        let empty_copy = completed(TurnItem::UserMessage {
            id: "copy".into(),
            text: String::new(),
            attachments: vec![],
        });
        assert!(canonical_event_model_projection(&empty_copy).is_omitted());
        assert_eq!(
            event_projection_metadata(&empty_copy),
            (Some("copy".into()), "input_copy")
        );
    }

    #[test]
    fn routine_execution_window_lifecycle_is_omitted_but_blocking_is_retained() {
        let started = TurnExecutionWindowStartedNotification {
            workspace_id: "ws".into(),
            thread_id: "thread".into(),
            turn_id: "turn".into(),
            window_id: "internal-window".into(),
            window_index: 1,
            status: ExecutionWindowStatus::Running,
            started_at_unix_ms: 1,
        };
        let checkpointed = TurnExecutionWindowCheckpointedNotification {
            workspace_id: "ws".into(),
            thread_id: "thread".into(),
            turn_id: "turn".into(),
            window_id: "internal-window".into(),
            window_index: 1,
            status: ExecutionWindowStatus::Checkpointed,
            checkpoint_id: "internal-checkpoint".into(),
            checkpoint_kind: "synthetic".into(),
            payload_bytes: 10,
            created_at_unix_ms: 2,
        };
        let continued = TurnExecutionWindowContinuedNotification {
            workspace_id: "ws".into(),
            thread_id: "thread".into(),
            turn_id: "turn".into(),
            window_id: "internal-window-2".into(),
            window_index: 2,
            status: ExecutionWindowStatus::Continued,
            previous_window_id: "internal-window".into(),
            previous_window_index: 1,
            checkpoint_id: "internal-checkpoint".into(),
            continued_at_unix_ms: 3,
        };
        for event in [
            CanonicalTurnEventPayload::TurnExecutionWindowStarted(started),
            CanonicalTurnEventPayload::TurnExecutionWindowCheckpointed(checkpointed),
            CanonicalTurnEventPayload::TurnExecutionWindowContinued(continued),
        ] {
            assert!(canonical_event_model_projection(&event).is_omitted());
        }
        let blocked = TurnExecutionWindowBlockedNotification {
            workspace_id: "ws".into(),
            thread_id: "thread".into(),
            turn_id: "turn".into(),
            window_id: "must-not-render".into(),
            window_index: 2,
            status: ExecutionWindowStatus::Blocked,
            exhaustion_reason: Some(ExecutionWindowExhaustionReason::MaxToolCallsPerWindow),
            checkpoint_id: Some("must-not-render".into()),
            total_windows: 2,
            total_tool_calls: 20,
            reason: "user action required".into(),
            blocked_at_unix_ms: 4,
        };
        assert_eq!(
            canonical_event_model_projection(
                &CanonicalTurnEventPayload::TurnExecutionWindowBlocked(blocked)
            ),
            CanonicalEventModelProjection::User(
                "Historical execution blocked: user action required".into()
            )
        );
        let exhausted = TurnExecutionWindowExhaustedNotification {
            workspace_id: "ws".into(),
            thread_id: "thread".into(),
            turn_id: "turn".into(),
            window_id: "must-not-render".into(),
            window_index: 2,
            status: ExecutionWindowStatus::Exhausted,
            exhaustion_reason: ExecutionWindowExhaustionReason::MaxProviderTokensPerWindow,
            limit: 100,
            observed: 101,
            agent_round_count: 4,
            tool_call_count: 5,
            provider_token_count: Some(101),
            started_at_unix_ms: 1,
            exhausted_at_unix_ms: 5,
            reason: "continue after user confirmation".into(),
        };
        let CanonicalEventModelProjection::User(text) = canonical_event_model_projection(
            &CanonicalTurnEventPayload::TurnExecutionWindowExhausted(exhausted),
        ) else {
            panic!("execution exhaustion must remain visible");
        };
        assert!(text.contains("continue after user confirmation"));
        assert!(!text.contains("must-not-render"));
    }
}
