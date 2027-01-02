//! Only committed domain events are candidates. Nothing here accepts a
//! destination, response or deep link supplied by an agent or client.
use super::*;
use crate::authorization::AuthorizationResolver;
use pioneer_crud::push::LiveSource;
use pioneer_protocol::{PrincipalId, TurnItem, UserInput, constants::runtime_ids};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Source {
    Approval,
    Input,
    Completed,
    Failed,
    Review,
    Workflow,
    Mention,
}
fn string<'a>(object: &'a Value, field: &str) -> Option<&'a str> {
    object
        .get(field)?
        .as_str()
        .filter(|value| !value.trim().is_empty())
}

impl Source {
    fn parse(source: &Value) -> Option<Self> {
        string(source, "threadId")?;
        let turn = string(source, "turnId");
        match string(source, "type")? {
            kind @ ("approval.requested" | "input.requested") => {
                turn?;
                string(source, "requestId")?;
                string(source, "executionThreadId")?;
                string(source, "runtimeId")?;
                source["createdMicros"].as_i64()?;
                Some(if kind == "input.requested" {
                    Self::Input
                } else {
                    Self::Approval
                })
            }
            "turn.completed" => turn.map(|_| Self::Completed),
            "turn.failed" => turn.map(|_| Self::Failed),
            "message.mentioned" => turn.map(|_| Self::Mention),
            "task.review_requested" => {
                string(source, "taskId")?;
                string(source, "runId")?;
                source["sequence"].as_i64()?;
                Some(Self::Review)
            }
            "workflow.completed" | "workflow.failed" => {
                turn?;
                string(source, "workflowId")?;
                string(source, "runId")?;
                Some(Self::Workflow)
            }
            _ => None,
        }
    }
    fn action(self) -> ResourceAction {
        match self {
            Self::Input | Self::Approval => ResourceAction::AgentRequestRespond,
            Self::Review => ResourceAction::TaskReview,
            Self::Mention => ResourceAction::ThreadRead,
            Self::Workflow => ResourceAction::TaskRead,
            Self::Completed | Self::Failed => ResourceAction::AgentExecutionObserve,
        }
    }
    fn category(self) -> Option<&'static str> {
        match self {
            Self::Approval => Some("APPROVAL"),
            Self::Input => Some("INPUT"),
            Self::Review => Some("TASK_RESULT"),
            _ => None,
        }
    }
}

pub(in crate::message::task_push) async fn request_is_live(
    processor: &MessageProcessor,
    route: &Value,
    details: &Value,
    workspace: &str,
    principal: &str,
) -> anyhow::Result<bool> {
    let (Some(thread), Some(turn), Some(runtime)) = (
        string(route, "executionThreadId"),
        string(route, "turnId"),
        string(route, "runtimeId"),
    ) else {
        return Ok(false);
    };
    let action = ResourceAction::AgentRequestRespond;
    let context = if runtime == runtime_ids::WORKFLOW {
        if processor
            .revalidate_post_turn_execution_authorization(
                workspace,
                thread,
                turn,
                Some(principal),
                action,
            )
            .await
            .is_err()
        {
            return Ok(false);
        }
        processor
            .load_turn_execution_authorization_context(turn)
            .await
    } else {
        processor
            .revalidate_execution_authorization_for_turn(workspace, thread, turn, action)
            .await
    };
    let Ok(context) = context else {
        return Ok(false);
    };
    if !matches!(
        runtime,
        runtime_ids::WORKFLOW | runtime_ids::NATIVE_PERMISSION
    ) {
        let Some(kind) = string(details, "runtimeKind") else {
            return Ok(false);
        };
        if !processor.cli_request_runtime_current(&context, workspace, runtime, kind)? {
            return Ok(false);
        }
    }
    // As in the response handlers, revalidate the original grant. Other
    // devices of that principal may only answer under their own current ACL.
    Ok(context.initiating_principal_id().as_str() == principal
        && Some(context.initiating_session_id().as_str()) == string(details, "initiatorSession")
        && context
            .authorization_fingerprint()
            .is_ok_and(|v| Some(v.as_str()) == string(details, "fingerprint")))
}

impl PushService {
    pub(super) async fn source_notification(
        &self,
        processor: &MessageProcessor,
        job: &Claim,
        origin: &str,
        event: &str,
        workspace: &str,
        principal: &str,
    ) -> anyhow::Result<Option<(String, Value)>> {
        let db = processor.crud_store.as_ref();
        let Some(live) = db.push_live_source(&job.claim, origin).await? else {
            return Ok(None);
        };
        let route = &live.source;
        if string(route, "type") == Some("notification.dismiss") {
            let ids: Vec<String> = serde_json::from_value(route["eventIds"].clone())?;
            if !valid_batch(&ids) || ids.iter().any(|id| id == event) {
                return Ok(None);
            }
            let Some(token) = self.load(&live.secret_ref).await? else {
                return Ok(None);
            };
            if db.push_live_source(&job.claim, origin).await?.as_ref() != Some(&live) {
                return Ok(None);
            }
            return Ok(Some((
                token,
                json!({
                    "type":"notification.dismiss", "subscriptionId":job.subscription_id,
                    "eventId":event, "expiresAt":job.expires_at, "data":{"eventIds":ids}
                }),
            )));
        }
        let Some(kind) = Source::parse(route) else {
            return Ok(None);
        };
        let Some(thread) = string(route, "threadId") else {
            return Ok(None);
        };
        let actor = match live.principal_kind.as_str() {
            "user" => PrincipalKind::User,
            "superuser" => PrincipalKind::Superuser,
            _ => return Ok(None),
        };
        let Ok(role) = live.role_key.clone().map(RoleKey::new).transpose() else {
            return Ok(None);
        };
        let Ok(id) = PrincipalId::new(principal.to_owned()) else {
            return Ok(None);
        };
        let revision = processor.current_authorization_revision().await?;
        let resolver = AuthorizationResolver::new(db.clone());
        if !resolver
            .allows_push_source(
                &id,
                actor,
                role.as_ref(),
                workspace,
                thread,
                kind.action(),
                string(route, "taskId"),
                string(route, "executionThreadId"),
            )
            .await?
        {
            return Ok(None);
        }
        let mut text = None;
        match kind {
            Source::Approval | Source::Input => {
                if !request_is_live(processor, route, &live.details, workspace, principal).await? {
                    return Ok(None);
                }
                text = string(&live.details, "question")
                    .or_else(|| string(&live.details, "message"))
                    .map(str::to_owned);
            }
            Source::Review => {
                let (Some(task), Some(run)) = (string(route, "taskId"), string(route, "runId"))
                else {
                    return Ok(None);
                };
                if !db.push_user_review(task, run).await? {
                    return Ok(None);
                }
                text = string(&live.details, "message").map(str::to_owned);
            }
            Source::Mention => {
                let Some(turn) = string(route, "turnId") else {
                    return Ok(None);
                };
                // Edits replace the input projection. Never reuse an older timeline item.
                text = Some(
                    db.get_turn_inputs(turn)
                        .await?
                        .into_iter()
                        .filter_map(|input| match input {
                            UserInput::Text { text, .. } => Some(text),
                            _ => None,
                        })
                        .collect::<Vec<_>>()
                        .join("\n"),
                );
            }
            Source::Completed => {
                let Some(turn) = string(route, "turnId") else {
                    return Ok(None);
                };
                text = db
                    .list_turn_items_by_type(turn, "agent_message")
                    .await?
                    .into_iter()
                    .rev()
                    .find_map(|item| match item {
                        TurnItem::AgentMessage { text, phase, .. } if phase.is_final_answer() => {
                            Some(text)
                        }
                        _ => None,
                    });
            }
            // Raw runtime failures and private Workflow state are not public
            // presentation text. Use the localized outcome with a title preview.
            Source::Failed | Source::Workflow => {}
        }
        let Some(token) = self.load(&live.secret_ref).await? else {
            db.push_forget(&live.secret_ref).await?;
            return Ok(None);
        };
        if db.push_live_source(&job.claim, origin).await?.as_ref() != Some(&live) {
            return Ok(None);
        }
        // A membership or role edit during projection calls for a fresh
        // authorization pass under this same delivery identity.
        anyhow::ensure!(
            processor.current_authorization_revision().await? == revision,
            "push authorization changed"
        );
        Ok(Some((
            token,
            notification(
                kind,
                &live,
                &job.subscription_id,
                event,
                workspace,
                job.expires_at,
                text.as_deref(),
            ),
        )))
    }
}

fn notification(
    kind: Source,
    live: &LiveSource,
    subscription: &str,
    event: &str,
    workspace: &str,
    expires: i64,
    body: Option<&str>,
) -> Value {
    let mut data = json!({"workspaceId":workspace});
    for field in [
        "threadId",
        "executionThreadId",
        "turnId",
        "taskId",
        "workflowId",
        "runId",
        "requestId",
        "runtimeId",
        "sequence",
        "createdMicros",
    ] {
        if let Some(value) = live.source.get(field) {
            data[field] = value.clone()
        }
    }
    if let Some(candidate) = string(&live.details, "candidateId") {
        data["candidateId"] = json!(candidate);
    }
    let title = live
        .label
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| string(&live.details, "title"))
        .unwrap_or("Pioneer");
    let mut message = json!({"subscriptionId":subscription,"eventId":event,"expiresAt":expires,
        "type":live.source["type"],"channelId":"default","sound":"default","data":data});
    if let Some(category) = kind.category() {
        message["categoryId"] = json!(category);
    }
    let author = match kind {
        Source::Mention => string(&live.details, "author"),
        _ => None,
    };
    with_preview(message, title, body, author)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn push_notification_sources_require_an_exact_target() {
        for (name, fields, kind) in [
            (
                "approval.requested",
                json!({"executionThreadId":"t","requestId":"q","runtimeId":"r","createdMicros":5,"turnId":"v"}),
                Source::Approval,
            ),
            (
                "input.requested",
                json!({"executionThreadId":"t","requestId":"q","runtimeId":"r","createdMicros":8,"turnId":"v"}),
                Source::Input,
            ),
            ("turn.completed", json!({"turnId":"v"}), Source::Completed),
            ("turn.failed", json!({"turnId":"v"}), Source::Failed),
            ("message.mentioned", json!({"turnId":"v"}), Source::Mention),
            (
                "task.review_requested",
                json!({"taskId":"x","runId":"y","sequence":2}),
                Source::Review,
            ),
            (
                "workflow.completed",
                json!({"turnId":"v","workflowId":"w","runId":"y"}),
                Source::Workflow,
            ),
            (
                "workflow.failed",
                json!({"turnId":"v","workflowId":"w","runId":"y"}),
                Source::Workflow,
            ),
        ] {
            let mut route = fields.clone();
            route["threadId"] = json!("t");
            route["type"] = json!(name);
            assert_eq!(Source::parse(&route), Some(kind));
            for field in fields.as_object().unwrap().keys() {
                let mut missing = route.clone();
                missing.as_object_mut().unwrap().remove(field);
                assert_eq!(Source::parse(&missing), None);
            }
            let live = LiveSource {
                source: route,
                details: json!({"fingerprint":"private","initiatorSession":"private","author":"Ada"}),
                session: "private".into(),
                principal_kind: "user".into(),
                role_key: None,
                secret_ref: "private".into(),
                label: Some("Project".into()),
            };
            let message = notification(
                kind,
                &live,
                "phone",
                "event",
                "workspace",
                42,
                Some("public text"),
            );
            assert_eq!(message["type"], name);
            assert_eq!(message["body"], "public text");
            assert_eq!(message["data"]["workspaceId"], "workspace");
            assert_eq!(message["data"]["threadId"], "t");
            assert!(!message.to_string().contains("private"));
            assert_eq!(message["categoryId"].as_str(), kind.category());

            let mut long = live;
            long.label = Some("📌".repeat(500));
            long.details["author"] = json!("人".repeat(500));
            let answer = "🚀".repeat(5000);
            let body = match kind {
                Source::Failed | Source::Workflow => None,
                _ => Some(answer.as_str()),
            };
            let bounded = notification(kind, &long, "phone", "event", "workspace", 42, body);
            assert!(bounded.to_string().len() <= MAX_GATEWAY_BYTES);
            assert_eq!(bounded["data"], message["data"]);
            assert_eq!(bounded["type"], name);
            if body.is_some() {
                assert_eq!(bounded["title"], "📌".repeat(79) + "…");
                assert_eq!(bounded["body"], "🚀".repeat(199) + "…");
            } else {
                assert_eq!(bounded["context"], "📌".repeat(79) + "…");
                assert!(bounded.get("body").is_none());
            }
            if kind == Source::Mention {
                assert_eq!(bounded["subtitle"], "人".repeat(47) + "…");
            } else {
                assert!(bounded.get("subtitle").is_none());
            }
        }
        for name in [
            "turn.interrupted",
            "workflow.cancelled",
            "invitation.received",
            "turn.progress",
        ] {
            assert_eq!(
                Source::parse(&json!({"type":name,"threadId":"t","turnId":"v"})),
                None
            );
        }
    }
}
