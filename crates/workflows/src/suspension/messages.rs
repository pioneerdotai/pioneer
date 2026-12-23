//! The waiting run owns the message. An anchor only points to its suspension.
//! A writer checks the run snapshot and saves the edit, its private version
//! and the producing command/run together. No report text goes in the journal.
use super::*;
use crate::{
    batch::Tick,
    service::{load, string},
};

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Policy {
    Locked,
    Append,
    Replace,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Edit {
    pub(super) policy: Policy,
    key: Option<String>,
    pub(super) version: u64,
    pub(super) updated_at: Option<u64>,
    pub(super) notify: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) notify_path: Option<String>,
    #[serde(skip)]
    pub(super) lead_bytes: usize,
}

impl Prompt {
    pub(crate) fn configure_updates(
        &mut self,
        policy: Option<Policy>,
        key: Option<String>,
        notify: Option<bool>,
        notify_path: Option<String>,
        path: &str,
        id: &str,
    ) -> Result<()> {
        let editable = matches!(policy, Some(Policy::Append | Policy::Replace));
        ensure!((self.message() || policy.is_none())
            && (editable || (key.is_none() && notify.is_none() && notify_path.is_none()))
            && notify_path.as_ref().is_none_or(|p| notify.is_none() && p.starts_with('/'))
            && key.as_ref().is_none_or(|k| !k.is_empty() && k.len() <= 128 && k.trim() == k
                && !k.chars().any(char::is_control) && path.split('.').count() == 2),
            Issue::new("invalid-message-update",path,
                "Use append or replace on control=message. A messageKey belongs on an ordered review step.").step(id));
        if editable {
            self.edit = Some(Edit {
                policy: policy.context("missing policy")?,
                key,
                version: 1,
                updated_at: None,
                notify: notify.unwrap_or(false),
                notify_path,
                lead_bytes: 0,
            });
            // The consumer gets exactly what the human saw, even when the
            // original producer's output has since been superseded.
            self.schema.0["required"]
                .as_array_mut()
                .context("missing message fields")?
                .push(json!("reviewedMessage"));
            self.schema.0["properties"]["reviewedMessage"] = json!({
                "type":"object","required":["version","question","markdown","actions"],
                "properties":{"version":{"type":"integer"},"question":{"type":"string"},
                    "markdown":{"type":"string"},"actions":{"type":"array","items":{"type":"object"}}}
            });
        }
        Ok(())
    }

    pub(crate) fn message_key(&self) -> Option<&str> {
        self.edit.as_ref()?.key.as_deref()
    }

    pub(super) fn reviewed(&self, edit: &Edit) -> Value {
        json!({"question":self.question, "markdown":self.description.as_deref().unwrap_or_default(),
            "actions":self.actions, "version":edit.version})
    }
}

pub(crate) fn update_result() -> Value {
    json!({"kind":"message_updated"})
}

#[derive(Serialize, Deserialize)]
struct Anchor {
    run: String,
    suspension: String,
}

fn version_id(id: &str, version: u64) -> String {
    format!("message_{id}_{version:020}")
}

impl Suspension {
    fn version_record(&self, scope: &Scope, run: &str, source: &str) -> Result<Record> {
        let edit = self.prompt.edit.as_ref().context("message_locked")?;
        let body = json!({"runId":run,"suspensionId":self.id,"source":source,
            "createdAtMs":edit.updated_at.unwrap_or_else(execution::now_ms),
            "message":self.prompt.reviewed(edit)});
        Ok(record(
            scope,
            "message_version",
            &version_id(&self.id, edit.version),
            run,
            edit.version.try_into()?,
            body.to_string(),
            false,
        ))
    }

    fn revise(&mut self, markdown: &str, notify: bool) -> Result<()> {
        ensure!(
            self.pending() && self.message() && !self.approval(),
            "message_closed"
        );
        ensure!(!self.prompt.expired(), "suspension_expired");
        let edit = self.prompt.edit.as_mut().context("message_locked")?;
        ensure!(!markdown.trim().is_empty(), "invalid_message");
        let text = match edit.policy {
            Policy::Append => match self.prompt.description.as_deref().filter(|s| !s.is_empty()) {
                Some(before) => format!("{before}\n\n{markdown}"),
                None => markdown.to_owned(),
            },
            Policy::Replace => markdown.to_owned(),
            Policy::Locked => anyhow::bail!("message_locked"),
        };
        edit.version = edit
            .version
            .checked_add(1)
            .context("message_version_conflict")?;
        edit.updated_at = Some(execution::now_ms());
        edit.notify = notify;
        self.prompt.description = Some(text);
        Ok(())
    }
}

impl Run {
    fn pending_message_mut(&mut self, id: &str) -> Option<&mut Suspension> {
        if !self.can_answer() {
            return None;
        }
        self.waits
            .iter_mut()
            .chain(
                self.batch
                    .frames
                    .values_mut()
                    .filter(|r| r.can_answer())
                    .flat_map(|r| &mut r.waits),
            )
            .find(|w| w.id == id && w.pending() && w.message() && !w.approval())
    }
}

type Writes = Vec<(Record, Option<i64>)>;

fn save_edit(scope: &Scope, row: &Record, run: &mut Run, version: Record) -> Result<Writes> {
    let (next, event) = run.snapshot(scope, &row.id, &row.workflow_id, row.version + 1)?;
    let mut writes = triggers::transition(next, event)?;
    writes.push((version, None));
    Ok(writes)
}

impl WorkflowService {
    pub(crate) async fn message_version(&self, scope: &Scope, args: &Value) -> Result<Value> {
        self.require_read(scope, "workflow_run_result").await?;
        let run = string(args, "runId")?;
        let root = load(&self.store, scope, run, "run").await?;
        let tree: Run = serde_json::from_str(&root.body)?;
        self.authorize_tree(&tree).await?;
        let version = args["messageVersion"].as_u64().context("invalid_message")?;
        let id = string(args, "suspensionId")?;
        let row = load(
            &self.store,
            scope,
            &version_id(id, version),
            "message_version",
        )
        .await?;
        ensure!(row.workflow_id == run, "not_found");
        Ok(serde_json::from_str(&row.body)?)
    }

    pub(crate) async fn update_message(&self, scope: &Scope, args: &Value) -> Result<Value> {
        self.require_read(scope, "workflow_run_get").await?;
        self.require_read(scope, "workflow_run_result").await?;
        let (key, signature) = service::request_identity(scope, "workflow_message_update", args)?;
        let rid = string(args, "runId")?;
        let id = string(args, "suspensionId")?;
        let expected = args["expectedVersion"]
            .as_u64()
            .context("invalid_message")?;
        let markdown = string(args, "markdown")?;
        for _ in 0..3 {
            if let Some(view) = self.receipt(scope, &key, &signature).await? {
                return Ok(view);
            }
            let row = load(&self.store, scope, rid, "run").await?;
            let mut run: Run = serde_json::from_str(&row.body)?;
            self.authorize_tree(&run).await?;
            let prepared = (|| -> Result<_> {
                let w = run.pending_message_mut(id).context("message_closed")?;
                let edit = w.prompt.edit.as_ref().context("message_locked")?;
                ensure!(edit.version == expected, "message_version_conflict");
                w.revise(markdown, args["notify"] == true)?;
                w.version_record(scope, rid, "agent")
            })();
            let version = match prepared {
                Ok(v) => v,
                Err(error) => return self.receipt(scope, &key, &signature).await?.ok_or(error),
            };
            let result = json!({"runId":rid,"suspensionId":id,"messageVersion":version.version});
            let mut writes = save_edit(scope, &row, &mut run, version)?;
            writes.push((
                record(
                    scope,
                    "receipt",
                    &key,
                    &row.workflow_id,
                    1,
                    json!({"signature":signature,"result":result}).to_string(),
                    false,
                ),
                None,
            ));
            if self.store.workflow_commit(scope, None, writes).await? {
                return Ok(result);
            }
        }
        self.receipt(scope, &key, &signature)
            .await?
            .context("message_version_conflict")
    }
}

fn anchor_id(scope: &Scope, workflow: &str, key: &str) -> String {
    format!(
        "review_{}",
        hash(&[&scope.workspace, &scope.owner, &scope.root, workflow, key])
    )
}

struct ReviewSlot {
    id: String,
    version: Option<i64>,
    owner: Option<(Record, Run, String)>,
}

impl Worker {
    async fn review_slot(&self, scope: &Scope, workflow: &str, key: &str) -> Result<ReviewSlot> {
        let id = anchor_id(scope, workflow, key);
        let mut slot = ReviewSlot {
            id,
            version: None,
            owner: None,
        };
        let Some(row) = self.store.workflow_record(scope, &slot.id).await? else {
            return Ok(slot);
        };
        ensure!(
            row.kind == "message_anchor" && row.workflow_id == workflow,
            "binding_changed"
        );
        slot.version = Some(row.version);
        let target: Anchor = serde_json::from_str(&row.body)?;
        if let Some(owner) = self.store.workflow_record(scope, &target.run).await? {
            ensure!(
                owner.kind == "run" && owner.workflow_id == workflow,
                "binding_changed"
            );
            let mut run: Run = serde_json::from_str(&owner.body)?;
            if run
                .pending_message_mut(&target.suspension)
                .is_some_and(|w| !w.prompt.expired())
            {
                slot.owner = Some((owner, run, target.suspension));
            }
        }
        Ok(slot)
    }

    pub(crate) async fn read_review(
        &self,
        scope: &Scope,
        workflow: &str,
        revision: i64,
        key: &str,
    ) -> Result<Value> {
        let slot = self.review_slot(scope, workflow, key).await?;
        if let Some((_, mut run, id)) = slot.owner
            && run.revision == revision
            && let Some(w) = run.pending_message_mut(&id)
            && w.prompt.message_key() == Some(key)
            && let Some(edit) = &w.prompt.edit
        {
            return Ok(json!({"open":true,"suspensionId":id,"version":edit.version,
                "markdown":w.prompt.description.as_deref().unwrap_or_default()}));
        }
        Ok(json!({"open":false,"suspensionId":"","version":0,"markdown":""}))
    }

    // Only the owner executes the steps after the human decision. The
    // producer and the new revision commit together or neither is saved.
    pub(crate) async fn publish_review(
        &self,
        scope: &Scope,
        tick: &mut Tick<'_>,
        run: &mut Run,
        step: &str,
        prompt: Prompt,
    ) -> Result<()> {
        let row = tick.base;
        let mut writes = Vec::new();
        let mut anchor = None;
        if let Some(key) = prompt.message_key() {
            if tick.local.is_some() || run.branches().is_some() {
                run.reject(step, Status::Failed, "invalid_message_scope");
                self.save_tick(scope, tick, run).await?;
                return Ok(());
            }
            let slot = self.review_slot(scope, &row.workflow_id, key).await?;
            // If this report was based on a snapshot, never rebase its edits
            // on a different human decision, even across a close and reopen.
            let read = tick
                .plan
                .steps
                .iter()
                .zip(&run.outputs)
                .find(|(s, _)| matches!(&s.op,Op::ReadMessage(k) if k==key))
                .map(|(_, value)| value);
            if let Some((owner, mut waiting, id)) = slot.owner {
                let compatible = waiting.revision == run.revision;
                let w = waiting.pending_message_mut(&id).context("message_closed")?;
                let edit = w.prompt.edit.as_ref().context("message_locked")?;
                let producer = prompt.edit.as_ref().context("message_locked")?;
                let notify = producer.notify;
                let body = prompt
                    .description
                    .as_deref()
                    .unwrap_or_default()
                    .get(producer.lead_bytes..)
                    .context("invalid_message")?;
                if !compatible || w.step != step || w.prompt.message_key() != Some(key) {
                    run.reject(step, Status::Failed, "message_definition_conflict");
                } else if read
                    .is_some_and(|v| v["suspensionId"] != id || v["version"] != edit.version)
                {
                    run.reject(step, Status::Failed, "message_version_conflict");
                } else if edit.policy == Policy::Replace
                    && w.prompt.description == prompt.description
                {
                    // An unchanged scan is silent and does not invalidate drafts.
                    run.finish_early(tick.plan, step, "message_updated", update_result());
                } else if w.revise(body, notify).is_err() {
                    run.reject(step, Status::Failed, "invalid_message");
                } else {
                    let version = w.version_record(scope, &owner.id, &row.id)?;
                    writes.extend(save_edit(scope, &owner, &mut waiting, version)?);
                    run.finish_early(tick.plan, step, "message_updated", update_result());
                }
                return self.commit_review(scope, tick, run, writes).await;
            }
            if read.is_some_and(|v| v["open"] != false) {
                run.reject(step, Status::Failed, "message_version_conflict");
                return self.commit_review(scope, tick, run, writes).await;
            }
            anchor = Some((slot.id, slot.version));
        }
        run.suspend(step, prompt, None);
        let wait = run.waits.last().context("missing message")?;
        writes.push((wait.version_record(scope, &row.id, &row.id)?, None));
        if let Some((id, previous)) = anchor {
            let target = Anchor {
                run: row.id.clone(),
                suspension: wait.id.clone(),
            };
            writes.push((
                record(
                    scope,
                    "message_anchor",
                    &id,
                    &row.workflow_id,
                    previous.unwrap_or(0) + 1,
                    serde_json::to_string(&target)?,
                    false,
                ),
                previous,
            ));
        }
        self.commit_review(scope, tick, run, writes).await
    }

    async fn commit_review(
        &self,
        scope: &Scope,
        tick: &mut Tick<'_>,
        run: &mut Run,
        mut writes: Writes,
    ) -> Result<()> {
        let (next, event) = tick.snapshot(scope, run)?;
        writes.extend(triggers::transition(next, event)?);
        // As with save_tick, a competing writer invalidates the whole tick.
        // Its commit wakes the worker to rediscover both records.
        self.store.workflow_commit(scope, None, writes).await?;
        Ok(())
    }
}
