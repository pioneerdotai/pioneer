use super::*;
use anyhow::{Context, ensure};
use pioneer_crud::{CrudStore, WORKFLOW_PAGE, WORKFLOW_SIGNAL};
use pioneer_protocol::{TaskResultCandidateStatus, TaskRunStatus, TaskValue};
use std::{sync::Arc, time::Duration};

/// One dispatcher per Gateway database. A durable claim fences command races.
/// Only this owner dispatches, and it never retries an ambiguous launch.
pub struct Worker {
    store: CrudStore,
    host: Arc<dyn Host>,
}

impl Worker {
    pub fn new(store: &CrudStore, host: Arc<dyn Host>) -> Self {
        Self {
            store: store.with_maintenance_access(),
            host,
        }
    }
    pub async fn run(self) {
        let db = self.store.database_connection();
        let mut own = db.work_signal(WORKFLOW_SIGNAL).subscribe();
        let mut tasks = db.work_signal("tasks.lifecycle").subscribe();
        loop {
            let result: Result<()> = async {
                own.begin_pass(&db).await?;
                tasks.begin_pass(&db).await?;
                let Some(through) = self.store.workflow_frontier().await? else {
                    return Ok(());
                };
                let mut after = String::new();
                let mut failed = false;
                loop {
                    let batch = self.store.workflow_ready(&after, &through).await?;
                    let full = batch.len() == WORKFLOW_PAGE as usize;
                    for row in batch {
                        after = row.id.clone();
                        if self.process(row).await.is_err() {
                            failed = true
                        }
                    }
                    if !full {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                ensure!(!failed, "workflow recovery pending");
                Ok(())
            }
            .await;
            if result.is_err() {
                // Errors can contain upstream payloads and user input.
                tracing::warn!("Workflow recovery pass incomplete, retrying in five seconds");
                // Only for a failed pass. Idle work parks on the two signals.
                tokio::time::sleep(Duration::from_secs(5)).await;
                continue;
            }
            tokio::select! {_=own.changed()=>{},_=tasks.changed()=>{}}
        }
    }

    async fn publish_head(&self, scope: &Scope, row: &Record) -> Result<()> {
        let head: Head = serde_json::from_str(&row.body)?;
        self.host
            .publish(
                &head.origin,
                &scope.workspace,
                &row.id,
                head.view(row),
                row.version == 1,
            )
            .await?;
        self.store.workflow_card_published(row).await
    }
    pub(crate) async fn process(&self, row: Record) -> Result<()> {
        let scope = Scope::of(&row);
        if row.kind == "workflow" {
            return self.publish_head(&scope, &row).await;
        }
        ensure!(row.kind == "run", "invalid work record");
        let mut run: Run = serde_json::from_str(&row.body)?;
        let mut retry_card = false;
        if row.pending_card {
            // A combined create+start is one commit. Preserve its presentation
            // order even though run IDs sort before definition IDs.
            if row.version == 1
                && let Some(head) = self.store.workflow_record(&scope, &row.workflow_id).await?
                && head.pending_card
                && self.publish_head(&scope, &head).await.is_err()
            {
                retry_card = true;
            }
            if self
                .host
                .publish(
                    &run.origin,
                    &scope.workspace,
                    &row.id,
                    run.view(&row),
                    row.version == 1,
                )
                .await
                .is_ok()
            {
                self.store.workflow_card_published(&row).await?;
            } else {
                retry_card = true
            }
        }
        if row.active {
            self.advance(&scope, &row, &mut run).await?;
        }
        ensure!(!retry_card, "card publication pending");
        Ok(())
    }

    async fn save(&self, scope: &Scope, row: &Record, run: &mut Run) -> Result<bool> {
        let next = run.snapshot(scope, &row.id, &row.workflow_id, row.version + 1)?;
        self.store
            .workflow_commit(scope, None, vec![(next, Some(row.version))])
            .await
    }

    async fn advance(&self, scope: &Scope, row: &Record, run: &mut Run) -> Result<()> {
        let plan = service::definition(&self.store, scope, &row.workflow_id, run.revision).await?;
        let step = plan
            .steps
            .get(run.outputs.len())
            .context("bad workflow cursor")?;
        run.start_step(&step.id);
        match &step.op {
            Op::Map(exprs) => match graph::mapping(exprs, &run.input, &run.outputs) {
                Ok(v) => run.checkpoint(v),
                Err(_) => fail(run, Status::Failed, "mapping_failed"),
            },
            Op::Agent { schema, .. } => {
                let launch = run
                    .launches
                    .iter()
                    .find(|l| l.step == step.id)
                    .context("missing ticket")?;
                if run.dispatching {
                    // The original call completed or the Gateway restarted before
                    // storing its response. Resolve by immutable source and nonce.
                    let marker = format!("pioneer.workflow.{}", launch.nonce);
                    let tasks = if let Some(turn) = &run.origin.turn {
                        self.store
                            .list_tasks_created_by_turn(&scope.workspace, &run.origin.thread, turn)
                            .await?
                    } else {
                        // No agent turn to search. Never infer a match from a different turn.
                        Vec::new()
                    };
                    let found = tasks
                        .iter()
                        .filter(|t| {
                            t.owner_id.as_deref() == Some(scope.owner.as_str())
                                && t.metadata
                                    .as_ref()
                                    .is_some_and(|m| m.labels.contains(&marker))
                        })
                        .collect::<Vec<_>>();
                    let mut binding = None;
                    if let [task] = found.as_slice() {
                        binding = Some(Binding {
                            task: task.id.clone(),
                            run: None,
                        });
                    }
                    if let Some(b) = binding {
                        run.bind(&step.id, b);
                    } else if run.reconcile_to.is_some() {
                        // No new evidence. Park until the next Task lifecycle signal.
                        return Ok(());
                    } else {
                        run.reconcile_to = Some(run.status);
                        fail(run, Status::Blocked, "outcome_unknown")
                    }
                } else if let Some(binding) = run.binding().cloned() {
                    let observation = self
                        .host
                        .observe(&self.store, scope, &run.origin, &binding)
                        .await?;
                    // A terminal Task with no occurrence has no TaskRun outcome.
                    if binding.run.is_some()
                        && let Observation::Finished(status, _) = &observation
                    {
                        run.observe_task(&step.id, *status);
                    }
                    match observation {
                        Observation::Missing => fail(run, Status::Blocked, "task_unavailable"),
                        Observation::Ambiguous => fail(run, Status::Blocked, "ambiguous_task_run"),
                        Observation::Pin(id) => {
                            run.bindings.insert(
                                step.id.clone(),
                                Binding {
                                    task: binding.task,
                                    run: Some(id),
                                },
                            );
                        }
                        Observation::Pending
                            if run.status == Status::Cancelling && !run.cancel_sent =>
                        {
                            match self.host.cancel(scope, &binding).await {
                                Ok(()) => run.cancel_sent = true,
                                Err(_) => fail(run, Status::Blocked, "cancellation_unconfirmed"),
                            }
                        }
                        Observation::Pending => return Ok(()),
                        Observation::Finished(_, _) if run.status == Status::Cancelling => {
                            run.transition(Status::Cancelled, Some("cancelled_by_request"));
                            run.error = None;
                            run.status = Status::Cancelled
                        }
                        Observation::Finished(status, value) => match status {
                            TaskRunStatus::Succeeded => match value {
                                Some(v)
                                    if v.get("fallbackUsed") != Some(&Value::Bool(true))
                                        && v.get("schemaValid") != Some(&Value::Bool(false))
                                        && schema.check(&v).is_ok() =>
                                {
                                    run.checkpoint(v)
                                }
                                invalid => {
                                    if let Some(value) = invalid {
                                        run.invalid_output(&step.id, schema.invalid_fields(&value));
                                    }
                                    fail(run, Status::Failed, "output_schema_failed")
                                }
                            },
                            TaskRunStatus::Cancelled => {
                                fail(run, Status::Cancelled, "task_cancelled")
                            }
                            TaskRunStatus::TimedOut => {
                                fail(run, Status::TimedOut, "task_timed_out")
                            }
                            TaskRunStatus::Blocked => fail(run, Status::Blocked, "task_blocked"),
                            _ => fail(run, Status::Failed, "task_failed"),
                        },
                    }
                } else {
                    let prompt = run.outputs.last().unwrap_or(&run.input)["prompt"]
                        .as_str()
                        .context("missing prompt")?
                        .to_owned();
                    if prompt.trim().is_empty() {
                        fail(run, Status::Failed, "empty_prompt");
                        self.save(scope, row, run).await?;
                        return Ok(());
                    }
                    let ticket = launch.ticket.clone();
                    let marker = record(
                        scope,
                        "dispatch",
                        &format!("dispatch_{}", launch.nonce),
                        &row.workflow_id,
                        1,
                        json!({"run":row.id,"step":step.id}).to_string(),
                        false,
                    );
                    run.dispatching = true;
                    run.status = Status::Running;
                    let next = run.snapshot(scope, &row.id, &row.workflow_id, row.version + 1)?;
                    if !self
                        .store
                        .workflow_commit(
                            scope,
                            None,
                            vec![(next, Some(row.version)), (marker, None)],
                        )
                        .await?
                    {
                        return Ok(());
                    }
                    let result = self.host.launch(scope, &ticket, &prompt).await;
                    // A pause/cancel can land while TaskService is starting.
                    // Always merge the returned binding with the latest command.
                    let latest = service::load(&self.store, scope, &row.id, "run").await?;
                    let mut current: Run = serde_json::from_str(&latest.body)?;
                    if !current.dispatching || current.current() != Some(step.id.as_str()) {
                        return Ok(());
                    }
                    match result {
                        Ok(binding) => {
                            current.bind(&step.id, binding);
                        }
                        Err(e) if e.is::<LaunchDenied>() => {
                            current.dispatching = false;
                            current.reconcile_to = None;
                            fail(&mut current, Status::Blocked, "access_denied");
                        }
                        Err(_) => {
                            tracing::warn!(run_id = %row.id, "Task launch outcome unknown, reconciling the existing claim");
                            return Ok(());
                        }
                    }
                    self.save(scope, &latest, &mut current).await?;
                    return Ok(());
                }
            }
        }
        self.save(scope, row, run).await?;
        Ok(())
    }
}

#[derive(Debug)]
pub struct LaunchDenied;
impl std::fmt::Display for LaunchDenied {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("workflow launch denied")
    }
}
impl std::error::Error for LaunchDenied {}

fn fail(run: &mut Run, status: Status, code: &str) {
    run.transition(status, Some(code));
    run.status = status;
    run.error = Some(code.into());
}
fn output(v: &TaskValue) -> Value {
    match v {
        TaskValue::Null => Value::Null,
        TaskValue::Bool(x) => json!(x),
        TaskValue::String(x) => json!(x),
        TaskValue::Integer(x) => json!(x),
        TaskValue::Number(x) => json!(x),
        TaskValue::Object(object) => {
            Value::Object(object.iter().map(|(k, v)| (k.clone(), output(v))).collect())
        }
        TaskValue::List(xs) => Value::Array(xs.iter().map(output).collect()),
    }
}

pub enum Observation {
    Missing,
    Ambiguous,
    Pin(String),
    Pending,
    Finished(TaskRunStatus, Option<Value>),
}

pub(crate) async fn observe(
    store: &CrudStore,
    scope: &Scope,
    origin: &Origin,
    binding: &Binding,
) -> Result<Observation> {
    use Observation::*;
    let Some(response) = store.get_task(&binding.task).await? else {
        return Ok(Missing);
    };
    let task = &response.task;
    if task.workspace_id != scope.workspace
        || task.owner_id.as_deref() != Some(scope.owner.as_str())
        || task.created_by_turn_id.as_deref() != origin.turn.as_deref()
        || task.created_by_thread_id.as_deref() != Some(origin.thread.as_str())
    {
        return Ok(Missing);
    }
    let Some(id) = binding.run.as_deref() else {
        // A one-shot Task may be visible before its first occurrence.
        return Ok(match response.runs.as_slice() {
            [run] => Pin(run.id.clone()),
            [] if task.status.is_terminal() => Finished(TaskRunStatus::Failed, None),
            [] => Pending,
            _ => Ambiguous,
        });
    };
    let Some(run) = response.runs.iter().find(|r| r.id == id) else {
        return Ok(Missing);
    };
    let status = run.effective_status(task);
    if !status.is_terminal() {
        return Ok(Pending);
    }
    let candidate = response
        .result_candidates
        .iter()
        .rev()
        .find(|c| c.run_id == id && c.status == TaskResultCandidateStatus::Accepted);
    let data = match candidate {
        Some(c) if c.extraction_error.is_some() => None,
        Some(c) => c.result.as_ref(),
        None => run.result.as_ref(),
    }
    .filter(|r| r.completed_by_run_id.as_deref().is_none_or(|rid| rid == id))
    .and_then(|r| r.data.as_ref())
    .map(output);
    Ok(Finished(status, data))
}
