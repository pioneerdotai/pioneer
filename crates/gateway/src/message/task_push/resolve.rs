//! A tap is a fresh read, never an acknowledgement, mutation or URL.
use super::*;
use crate::authorization::AuthorizationResolver;
use pioneer_crud::TaskCompletionInboxAccess;
use pioneer_protocol::push::{RequestState, Resolve, Target};

impl MessageProcessor {
    pub(super) async fn resolve_push_target(
        &self,
        ctx: &RequestContext,
        service: &PushService,
        query: &Resolve,
    ) -> anyhow::Result<Target> {
        let Some(origin) = service.origin.as_deref() else {
            return Ok(Target::Unavailable);
        };
        if !valid_id(&query.event_id) || !valid_id(&query.subscription_id) {
            return Ok(Target::Unavailable);
        }
        let user = ctx.principal();
        let db = self.crud_store.as_ref();
        let snapshot = || {
            db.push_target(
                Subject {
                    gateway: user.gateway_id.as_str(),
                    principal: user.principal_id.as_str(),
                    device: user.device_id.as_str(),
                    session: user.session_id.as_str(),
                },
                origin,
                &query.subscription_id,
                &query.event_id,
            )
        };
        let revision = self.current_authorization_revision().await?;
        let Some(saved) = snapshot().await? else {
            return Ok(Target::Unavailable);
        };
        let workspace_id = saved.workspace.clone();
        let src = &saved.source;
        let field = |key: &str| {
            src.get(key)
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned()
        };
        let thread_id = field("threadId");
        let turn_id = field("turnId");
        let event_type = field("type");
        let task_id = field("taskId");
        let run_id = field("runId");
        let target = if event_type == "task" {
            let service = AuthorizationService::new();
            let mut absolute = true;
            for action in [
                ResourceAction::NotificationReadOwn,
                ResourceAction::TaskRead,
            ] {
                match service.authorize_action(user.kind, user.role_key.as_ref(), action) {
                    ActionGateDecision::Deny { .. } => return Ok(Target::Unavailable),
                    ActionGateDecision::RequireResource { .. } => absolute = false,
                    ActionGateDecision::AllowAbsolute => {}
                }
            }
            let access = TaskCompletionInboxAccess {
                workspace_id: &workspace_id,
                principal_id: user.principal_id.as_str(),
                absolute,
            };
            let entry = pioneer_crud::find_task_completion_inbox_entry(
                &db.database_connection(),
                &access,
                &run_id,
            )
            .await?;
            let Some(entry) = entry
                .filter(|r| r.task_id == task_id && r.run_id == run_id && !r.thread_id.is_empty())
            else {
                return Ok(Target::Unavailable);
            };
            // Only expose occurrences in the authorized presentation thread.
            let result_turn_ids = saved.details["occurrences"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|row| row["threadId"].as_str() == Some(entry.thread_id.as_str()))
                .filter_map(|row| row["turnId"].as_str().map(str::to_owned))
                .collect();
            Target::Task {
                workspace_id,
                task_id,
                run_id,
                result_turn_ids,
            }
        } else {
            let pending = saved.details["pending"] == true;
            let action = match event_type.as_str() {
                "message.mentioned" => ResourceAction::ThreadRead,
                "turn.completed" | "turn.failed" => ResourceAction::AgentExecutionObserve,
                "workflow.completed" | "workflow.failed" => ResourceAction::TaskRead,
                "task.review_requested" => ResourceAction::TaskReview,
                "input.requested" | "approval.requested" if pending => {
                    ResourceAction::AgentRequestRespond
                }
                "input.requested" | "approval.requested" => ResourceAction::ThreadRead,
                _ => return Ok(Target::Unavailable),
            };
            if !AuthorizationResolver::new(db.clone())
                .allows_push_source(
                    &user.principal_id,
                    user.kind,
                    user.role_key.as_ref(),
                    &workspace_id,
                    &thread_id,
                    action,
                    (action == ResourceAction::TaskReview).then_some(task_id.as_str()),
                    src["executionThreadId"].as_str().filter(|_| pending),
                )
                .await?
            {
                return Ok(Target::Unavailable);
            }
            match event_type.as_str() {
                "task.review_requested" => {
                    let Some(candidate) = saved.details["candidateId"].as_str() else {
                        return Ok(Target::Unavailable);
                    };
                    if !db.push_user_review(&task_id, &run_id).await? {
                        return Ok(Target::Unavailable);
                    }
                    Target::Review {
                        workspace_id,
                        thread_id,
                        task_id,
                        run_id,
                        candidate_id: candidate.into(),
                        anchor_turn_id: saved.details["anchorTurnId"].as_str().map(str::to_owned),
                    }
                }
                "workflow.completed" | "workflow.failed" => Target::Workflow {
                    workspace_id,
                    thread_id,
                    turn_id,
                    workflow_id: field("workflowId"),
                    outcome: field("outcome"),
                    nested: saved.details["nested"] == true,
                    run_id,
                },
                "input.requested" | "approval.requested" => {
                    if pending
                        && !worker::sources::request_is_live(
                            self,
                            src,
                            &saved.details,
                            &workspace_id,
                            user.principal_id.as_str(),
                        )
                        .await?
                    {
                        return Ok(Target::Unavailable);
                    }
                    Target::Request {
                        workspace_id,
                        thread_id,
                        turn_id,
                        request_id: field("requestId"),
                        runtime_id: field("runtimeId"),
                        state: if pending {
                            RequestState::Pending
                        } else {
                            RequestState::Resolved
                        },
                    }
                }
                _ => Target::Thread {
                    workspace_id,
                    thread_id,
                    turn_id,
                    event_type,
                },
            }
        };
        if snapshot().await?.as_ref() != Some(&saved)
            || self.current_authorization_revision().await? != revision
        {
            return Ok(Target::Unavailable);
        }
        Ok(target)
    }
}
