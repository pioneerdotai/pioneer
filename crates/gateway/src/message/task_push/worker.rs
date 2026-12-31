use super::*;
pub(super) mod sources;
use pioneer_crud::{
    TaskCompletionInboxAccess,
    push::{Claim, Work},
};
use pioneer_protocol::{PrincipalKind, RoleKey, TaskRunStatus};

impl MessageProcessor {
    pub(in crate::message) async fn start_push_worker(self: &Arc<Self>) {
        let Some(service) = self.push_service.clone() else {
            return;
        };
        let mut guard = self.push_worker.lock().await;
        if guard.is_some() {
            return;
        }
        let db = self.crud_store.with_maintenance_access();
        let processor = self.scoped_with_crud_store(Arc::new(db.clone()));
        let database = db.database_connection();
        let mut changes = database.work_signal("tasks.push").subscribe();
        *guard = Some(tokio::spawn(async move {
            let mut startup = true;
            loop {
                let pass: anyhow::Result<Option<i64>> = async {
                    changes.begin_pass(&database).await?;
                    if startup {
                        service.reconcile(&db).await?;
                        startup = false;
                    }
                    db.push_page(service.origin.as_deref(), now()).await?;
                    // One revoke lane, then three notification lanes. No detached HTTP
                    // tasks or database guards survive shutdown.
                    let (revocations, first, second, third) = tokio::join!(
                        service.process_one(&processor, true),
                        service.process_one(&processor, false),
                        service.process_one(&processor, false),
                        service.process_one(&processor, false),
                    );
                    revocations?;
                    first?;
                    second?;
                    third?;
                    db.push_deadline(service.origin.as_deref()).await
                }
                .await;
                match pass {
                    Ok(next) => changes.wait(next).await,
                    Err(_) => {
                        tracing::warn!("Push queue temporarily unavailable");
                        tokio::time::sleep(Duration::from_secs(5)).await;
                    }
                }
                tokio::task::yield_now().await;
            }
        }));
    }
}

#[derive(Debug, PartialEq)]
enum Outcome {
    Done,
    Skip,
    Gone,
    Retry(i64),
    Rejected,
}
enum Handoff {
    Send(reqwest::RequestBuilder),
    Finish(Outcome),
}

fn retry_at(attempt: i64, after: i64, n: i64, expires: i64, delete: bool) -> i64 {
    if n >= expires || (!delete && attempt >= 8) {
        return 0;
    }
    let cap = if delete { 3600 } else { 300 };
    let base = (2i64.pow(attempt.clamp(1, 12) as u32)).min(cap);
    let jitter = i64::from(Uuid::new_v4().as_bytes()[0]) % (base / 4 + 1);
    let due = n.saturating_add((base + jitter).min(cap).max(after));
    if delete {
        due.min(expires)
    } else if due < expires {
        due
    } else {
        0
    }
}

impl PushService {
    async fn process_one(
        &self,
        processor: &MessageProcessor,
        prefer_delete: bool,
    ) -> anyhow::Result<()> {
        let db = processor.crud_store.as_ref();
        let Some(job) = db.push_claim(now(), prefer_delete).await? else {
            return Ok(());
        };
        let revoke = matches!(&job.kind, Work::Revoke { .. });
        let outcome = if job.expires_at <= now() || (!revoke && job.attempts > 8) {
            Outcome::Skip
        } else {
            match self.prepare_handoff(processor, &job).await? {
                Handoff::Send(request) => self.submit(request, &job).await,
                Handoff::Finish(outcome) => outcome,
            }
        };
        let n = now();
        let (due, class) = match outcome {
            Outcome::Retry(after) => (
                retry_at(job.attempts, after, n, job.expires_at, revoke),
                "retry",
            ),
            Outcome::Done => (0, "accepted"),
            Outcome::Skip => (0, "obsolete"),
            Outcome::Gone => (0, "gone"),
            Outcome::Rejected => (0, "rejected"),
        };
        if db.push_finish(&job.claim, n, due, class).await? && due == 0 {
            if let Work::Revoke { secret_ref, .. } = &job.kind {
                if !matches!(outcome, Outcome::Done | Outcome::Gone) {
                    tracing::warn!("Push revocation ended without confirmation");
                }
                self.remove(secret_ref).await?;
            } else if matches!(outcome, Outcome::Rejected | Outcome::Retry(_)) {
                tracing::warn!("Push delivery ended without acceptance");
            }
        }
        Ok(())
    }
    async fn prepare_handoff(
        &self,
        processor: &MessageProcessor,
        job: &Claim,
    ) -> anyhow::Result<Handoff> {
        let db = processor.crud_store.as_ref();
        let sub = &job.subscription_id;
        let request = match &job.kind {
            Work::Revoke { origin, secret_ref } => {
                if trusted_origin(origin).as_ref() != Some(origin) || !valid_id(sub) {
                    return Ok(Handoff::Finish(Outcome::Rejected));
                }
                let Some(token) = self.load(secret_ref).await? else {
                    return Ok(Handoff::Finish(Outcome::Skip));
                };
                self.client
                    .delete(format!("{origin}/v1/subscriptions/{sub}"))
                    .bearer_auth(token)
            }
            Work::Deliver {
                event_id,
                principal_id,
                workspace_id,
                run_id,
                task_id,
            } => {
                let Some(origin) = &self.origin else {
                    return Ok(Handoff::Finish(Outcome::Skip));
                };
                let (Some(run_id), Some(task_id)) = (run_id, task_id) else {
                    let Some((token, body)) = self
                        .source_notification(
                            processor,
                            job,
                            origin,
                            event_id,
                            workspace_id,
                            principal_id,
                        )
                        .await?
                    else {
                        return Ok(Handoff::Finish(Outcome::Skip));
                    };
                    return Ok(Handoff::Send(
                        self.client
                            .post(format!("{origin}/v1/notifications"))
                            .bearer_auth(token)
                            .json(&body),
                    ));
                };
                let Some(permit) = db.push_permit(&job.claim, origin).await? else {
                    return Ok(Handoff::Finish(Outcome::Skip));
                };
                let Some(token) = self.load(&permit.secret_ref).await? else {
                    return Ok(Handoff::Finish(Outcome::Gone));
                };
                let kind = match permit.principal_kind.as_str() {
                    "user" => PrincipalKind::User,
                    "superuser" => PrincipalKind::Superuser,
                    _ => return Ok(Handoff::Finish(Outcome::Skip)),
                };
                let revision = processor.current_authorization_revision().await?;
                let Ok(role) = permit.role_key.clone().map(RoleKey::new).transpose() else {
                    return Ok(Handoff::Finish(Outcome::Skip));
                };
                // Inbox dispatch requires NotificationReadOwn on the workspace,
                // then completion_inbox_access checks TaskRead on the result.
                let service = AuthorizationService::new();
                let mut absolute = true;
                for action in [
                    ResourceAction::NotificationReadOwn,
                    ResourceAction::TaskRead,
                ] {
                    match service.authorize_action(kind, role.as_ref(), action) {
                        ActionGateDecision::Deny { .. } => {
                            return Ok(Handoff::Finish(Outcome::Skip));
                        }
                        ActionGateDecision::RequireResource { .. } => absolute = false,
                        ActionGateDecision::AllowAbsolute => {}
                    }
                }
                let access = TaskCompletionInboxAccess {
                    principal_id,
                    workspace_id,
                    absolute,
                };
                let Some(title) = db.push_task_title(task_id, permit.task_sequence).await? else {
                    return Ok(Handoff::Finish(Outcome::Skip));
                };
                let entries = pioneer_crud::find_unread_task_completion_inbox_entries(
                    &db.database_connection(),
                    &access,
                    std::slice::from_ref(run_id),
                )
                .await?;
                let Some(row) = entries.first() else {
                    return Ok(Handoff::Finish(Outcome::Skip));
                };
                if row.task_id != *task_id || row.read_at.is_some() {
                    return Ok(Handoff::Finish(Outcome::Skip));
                }
                let failed = match row.status {
                    TaskRunStatus::Succeeded => permit.failed,
                    TaskRunStatus::Failed | TaskRunStatus::TimedOut => true,
                    _ => return Ok(Handoff::Finish(Outcome::Skip)),
                };
                if db.push_permit(&job.claim, origin).await?.as_ref() != Some(&permit) {
                    return Ok(Handoff::Finish(Outcome::Skip));
                }
                if processor.current_authorization_revision().await? != revision {
                    return Ok(Handoff::Finish(Outcome::Retry(0)));
                }
                let body = task_message(
                    &title,
                    permit.summary.as_deref(),
                    failed,
                    sub,
                    event_id,
                    job.expires_at,
                    workspace_id,
                    task_id,
                    run_id,
                );
                self.client
                    .post(format!("{origin}/v1/notifications"))
                    .bearer_auth(token)
                    .json(&body)
            }
        };
        Ok(Handoff::Send(request))
    }
    async fn submit(&self, request: reqwest::RequestBuilder, job: &Claim) -> Outcome {
        let Ok(res) = request.send().await else {
            return Outcome::Retry(0);
        };
        let delete = matches!(&job.kind, Work::Revoke { .. });
        let after = res
            .headers()
            .get("retry-after")
            .and_then(|h| h.to_str().ok())
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0);
        match res.status().as_u16() {
            204 if delete => Outcome::Done,
            202 if !delete => match res
                .json::<Value>()
                .await
                .ok()
                .and_then(|v| v["result"].as_str().map(str::to_owned))
                .as_deref()
            {
                Some("queued" | "suppressed") => Outcome::Done,
                _ => Outcome::Retry(after),
            },
            410 if !delete && now() >= job.expires_at => Outcome::Skip,
            401 | 403 | 404 | 410 => Outcome::Gone,
            408 | 429 | 500..=599 => Outcome::Retry(after),
            _ => Outcome::Rejected,
        }
    }
}

const BODY_CHARS: usize = 200;
const TITLE_CHARS: usize = 80;
const SUBTITLE_CHARS: usize = 48;
// Leave room for the relay's localized fallback and the provider envelope.
const MAX_GATEWAY_BYTES: usize = 3072;

fn preview(text: &str, limit: usize) -> String {
    let mut space = true;
    let mut chars = text.chars().filter_map(|ch| {
        let separator = ch.is_whitespace() || ch.is_control();
        let skip = space && separator;
        space = separator;
        (!skip).then_some(if separator { ' ' } else { ch })
    });
    let mut result: String = chars.by_ref().take(limit).collect();
    let truncated = chars.any(|ch| ch != ' ');
    if truncated {
        result.pop();
    }
    result.truncate(result.trim_end().len());
    if truncated {
        result.push('…');
    }
    result
}

fn with_preview(
    mut message: Value,
    title: &str,
    body: Option<&str>,
    subtitle: Option<&str>,
) -> Value {
    let title = preview(title, TITLE_CHARS);
    let title = if title.is_empty() { "Pioneer" } else { &title };
    let body = preview(body.unwrap_or_default(), BODY_CHARS);
    if body.is_empty() {
        // The relay supplies a localized description for this event type.
        message["context"] = json!(title);
    } else {
        message["title"] = json!(title);
        message["body"] = Value::String(body);
    }
    if let Some(author) = subtitle {
        let author = preview(author, SUBTITLE_CHARS);
        if !author.is_empty() {
            message["subtitle"] = Value::String(author);
        }
    }
    // Unusually long external request IDs can exceed the budget on their own.
    // The app uses data only to suppress a banner for an already visible item.
    // Taps resolve the full target via subscriptionId and eventId.
    if message.to_string().len() > MAX_GATEWAY_BYTES
        && let Some(fields) = message.as_object_mut()
    {
        fields.remove("data");
    }
    message
}

#[allow(clippy::too_many_arguments)]
fn task_message(
    title: &str,
    summary: Option<&str>,
    failed: bool,
    sub: &str,
    event: &str,
    expires: i64,
    workspace: &str,
    task: &str,
    run: &str,
) -> Value {
    let message = json!({
        "subscriptionId": sub,
        "eventId": event,
        "expiresAt": expires,
        "type": if failed { "task.failed" } else { "task.completed" },
        "sound": "default",
        "categoryId": "TASK_RESULT",
        "channelId": "default",
        "data": { "workspaceId": workspace, "taskId": task, "runId": run }
    });
    with_preview(message, title, summary, None)
}

// Use the real pre-send checks and payload builder, with an isolated sender
// capability and no HTTP request. This fixture never opens the OS keystore.
#[cfg(test)]
impl MessageProcessor {
    pub(in crate::message) async fn prepare_push_for_test(
        &self,
        job: &Claim,
        origin: &str,
    ) -> Option<Value> {
        let vault = Arc::new(pioneer_keystore::MemorySecretStore::new());
        vault
            .put_string(
                &SecretId::push_sender("key").unwrap(),
                "fixture-sender",
                SecretMeta::new(SecretKind::PushSender, None, now()),
            )
            .unwrap();
        let service = PushService {
            mode: Mode::Custom,
            origin: Some(origin.into()),
            client: reqwest::Client::new(),
            vault,
            key_prefix: String::new(),
            staging: Mutex::new(()),
        };
        let Handoff::Send(builder) = service.prepare_handoff(self, job).await.unwrap() else {
            return None;
        };
        let request = builder.build().unwrap();
        let body = request.body().unwrap().as_bytes().unwrap();
        Some(serde_json::from_slice(body).unwrap())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn push_notification_retries_respect_lease_budget_and_expiration() {
        assert_eq!(retry_at(1, 60, 100, 200, false), 160);
        assert_eq!(retry_at(8, 0, 100, 200, false), 0);
        assert_eq!(retry_at(1, 100, 100, 200, false), 0);
        assert_eq!(retry_at(12, 0, 100, 200, true), 200);
    }
    #[test]
    fn push_preview_keeps_short_text_and_counts_the_ellipsis_in_the_limit() {
        assert_eq!(preview("  Hello\r\n\t  world!  ", 12), "Hello world!");
        assert_eq!(preview(" \n\0\t", 10), "");
        assert_eq!(preview("你好🚀", 3), "你好🚀");
        assert_eq!(preview("你好🚀！", 3), "你好…");
        assert_eq!(preview("abc def", 5), "abc…");
        let exact = "я".repeat(200);
        assert_eq!(preview(&format!("{exact}   "), BODY_CHARS), exact);
        assert_eq!(
            preview(&format!("{exact} x"), BODY_CHARS),
            "я".repeat(199) + "…"
        );
    }

    #[test]
    fn push_preview_preserves_task_fallback_and_bounds_failure_text() {
        let title = "🚀".repeat(500);
        let build = |body: &str| {
            task_message(
                &title,
                Some(body),
                true,
                "sub",
                "event",
                100,
                "ws",
                "task",
                "run",
            )
        };
        let fallback = build("  \n ");
        assert_eq!(fallback["context"], "🚀".repeat(79) + "…");
        assert!(fallback.get("body").is_none());
        assert!(fallback.get("title").is_none());
        let failure = build(&"ошибка".repeat(5000));
        assert_eq!(failure["type"], "task.failed");
        assert_eq!(failure["title"], fallback["context"]);
        assert_eq!(failure["body"].as_str().unwrap().chars().count(), 200);
        assert_eq!(failure["data"]["taskId"], "task");
    }

    #[test]
    fn oversized_push_hints_never_truncate_the_event_identity() {
        let message = with_preview(
            json!({"subscriptionId":"sub","eventId":"event","type":"input.requested",
                   "data":{"requestId":"界".repeat(2000)}}),
            "Project",
            Some("Continue?"),
            None,
        );
        assert!(message.to_string().len() <= MAX_GATEWAY_BYTES);
        assert!(message.get("data").is_none());
        assert_eq!(message["eventId"], "event");
        assert_eq!(message["subscriptionId"], "sub");
        assert_eq!(message["body"], "Continue?");
    }

    #[test]
    fn push_notification_previews_result_and_preserves_route_without_credentials() {
        let summary = "полный результат".repeat(20);
        let value = task_message(
            "Report",
            Some(&summary),
            false,
            "sub",
            "event",
            100,
            "ws",
            "task",
            "run",
        );
        let prefix = summary.chars().take(199).collect::<String>();
        assert_eq!(value["body"], format!("{}…", prefix.trim_end()));
        assert!(value.to_string().len() <= MAX_GATEWAY_BYTES);
        assert_eq!(value["data"]["runId"], "run");
        assert_eq!(value["type"], "task.completed");
        assert_eq!(value["title"], "Report");
        assert!(value.get("sendToken").is_none());
        assert_eq!(
            task_message(
                "Report", None, true, "sub", "event", 100, "ws", "task", "run"
            )["type"],
            "task.failed"
        );
    }
}
