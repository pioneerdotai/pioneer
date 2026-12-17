use super::*;
use anyhow::{Context, ensure};
use pioneer_crud::{CrudStore, WORKFLOW_PAGE, WORKFLOW_SIGNAL};
use pioneer_protocol::{TaskResultCandidateStatus, TaskRunStatus, TaskValue};
use std::{sync::Arc, time::Duration};

// Reuse only immutable definitions seen in the active set. Never cache
// credentials, mutable runs, Task statuses or authorization decisions.
type Plans = BTreeMap<(String, i64), Arc<Plan>>;

/// One dispatcher per Gateway database. A durable claim fences command races.
/// Only this owner dispatches, and it never retries an ambiguous launch.
pub struct Worker {
    store: CrudStore,
    host: Arc<dyn Host>,
    jobs: program::Jobs,
}

impl Worker {
    pub fn new(store: &CrudStore, host: Arc<dyn Host>) -> Self {
        Self {
            store: store.with_maintenance_access(),
            host,
            jobs: Default::default(),
        }
    }
    pub async fn run(self) {
        let db = self.store.database_connection();
        let mut plans = Plans::new();
        let mut own = db.work_signal(WORKFLOW_SIGNAL).subscribe();
        let mut tasks = db.work_signal("tasks.lifecycle").subscribe();
        loop {
            let result: Result<()> = async {
                own.begin_pass(&db).await?;
                tasks.begin_pass(&db).await?;
                let Some(through) = self.store.workflow_frontier().await? else {
                    plans.clear();
                    return Ok(());
                };
                let mut active = Plans::new();
                let mut after = String::new();
                let mut failed = false;
                loop {
                    let batch = self.store.workflow_ready(&after, &through).await?;
                    let full = batch.len() == WORKFLOW_PAGE as usize;
                    for row in batch {
                        after = row.id.clone();
                        if self
                            .process_with_plans(row, &plans, &mut active)
                            .await
                            .is_err()
                        {
                            failed = true
                        }
                    }
                    if !full {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                plans = active;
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
            tokio::select! {_=own.changed()=>{},_=tasks.changed()=>{},_=self.jobs.ready.notified()=>{}}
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
    #[cfg(test)]
    pub(crate) async fn process(&self, row: Record) -> Result<()> {
        self.process_with_plans(row, &Plans::new(), &mut Plans::new())
            .await
    }
    async fn process_with_plans(
        &self,
        row: Record,
        previous: &Plans,
        active: &mut Plans,
    ) -> Result<()> {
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
            let key = (row.workflow_id.clone(), run.revision);
            let plan = match active.get(&key).or_else(|| previous.get(&key)) {
                Some(plan) => plan.clone(),
                None => Arc::new(
                    service::definition(&self.store, &scope, &row.workflow_id, run.revision)
                        .await?,
                ),
            };
            active.insert(key, plan.clone());
            if !retry_card {
                run.published = Some(run.view(&row));
            }
            self.advance(&scope, &row, &mut run, &plan).await?;
        }
        ensure!(!retry_card, "card publication pending");
        Ok(())
    }

    async fn save(&self, scope: &Scope, row: &Record, run: &mut Run) -> Result<bool> {
        let (mut next, event) = run.snapshot(scope, &row.id, &row.workflow_id, row.version + 1)?;
        // A pin, cancellation acknowledgement or local checkpoint can advance
        // the journal without changing anything visible in the thread.
        if let Some(prior) = run.published.take()
            && prior == run.view(row)
        {
            next.pending_card = false;
        }
        self.store
            .workflow_commit(scope, None, vec![(next, Some(row.version)), (event, None)])
            .await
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

use graph::Step;

impl Worker {
    async fn advance(&self, scope: &Scope, row: &Record, run: &mut Run, plan: &Plan) -> Result<()> {
        let stage = plan
            .steps
            .get(run.outputs.len())
            .context("bad workflow cursor")?;
        run.start_step(&stage.id);
        if let Op::Map(map) = &stage.op {
            match graph::mapping(map, &run.input, &run.outputs) {
                Ok(v) => complete(run, plan, v),
                Err(_) => fail(run, Status::Failed, "mapping_failed"),
            }
            self.save(scope, row, run).await?;
            return Ok(());
        }
        let steps = match &stage.op {
            Op::Parallel(children) => children.as_slice(),
            _ => std::slice::from_ref(stage),
        };
        if stage.predicates.is_some() && !run.decisions.contains_key(&stage.id) {
            let skipped = plan.skipped(stage, &run.input, &run.outputs);
            run.decisions.insert(stage.id.clone(), skipped);
            run.changed_step = Some(stage.id.clone());
            run.status = Status::Running;
            self.save(scope, row, run).await?;
            return Ok(());
        }
        for id in run.programs.clone() {
            let Some(done) = self.jobs.outcome(row, &id, run.cancelling()) else {
                continue;
            };
            run.programs.remove(&id);
            if run.cancelling() {
                run.transition_at(&id, Status::Cancelled, Some("cancelled_by_request"));
                if run.branches().is_none() {
                    run.status = Status::Cancelled;
                    run.error = None;
                }
            } else {
                match done.get().expect("completed call") {
                    Ok(data) if run.branches().is_some() => {
                        run.partial.insert(id.clone(), data.clone());
                        run.transition_at(&id, Status::Succeeded, None)
                    }
                    Ok(data) => complete(run, plan, data.clone()),
                    Err(error) => {
                        let code = if let Some(failure) =
                            error.downcast_ref::<program::CallFailure>()
                        {
                            run.diagnostics.insert(id.clone(),json!({"toolId":failure.tool,"callId":failure.id,"reason":failure.reason}));
                            failure.reason
                        } else if error.is::<Issue>() {
                            "output_schema_failed"
                        } else {
                            match error.to_string().as_str() {
                                "outcome_unknown" => "outcome_unknown",
                                "access_denied" => "access_denied",
                                "secret_unavailable" => "secret_unavailable",
                                "tool_changed" => "tool_changed",
                                "code_unavailable" => "code_unavailable",
                                "code_execution_failed" => "code_execution_failed",
                                "sandbox_cleanup_failed" => "sandbox_cleanup_failed",
                                "sandbox_start_failed" => "sandbox_start_failed",
                                _ => "program_failed",
                            }
                        };
                        run.reject(&id, Status::Failed, code);
                    }
                }
            }
            if self.save(scope, row, run).await? {
                self.jobs.clear(row, &id);
            }
            return Ok(());
        }
        if let Some(id) = run.dispatch_id().map(str::to_owned)
            && self.reconcile(scope, run, &id).await?
        {
            self.save(scope, row, run).await?;
            return Ok(());
        }
        // A pending Task never prevents admission of its siblings. Consume
        // each observed outcome in a separate CAS before opening the join.
        for step in steps {
            if !run.finished(&step.id)
                && let Some(binding) = run.bindings.get(&step.id).cloned()
                && self.observe_step(scope, run, plan, step, binding).await?
            {
                self.save(scope, row, run).await?;
                return Ok(());
            }
        }
        if run.dispatching || !run.blocked_bindings.is_empty() {
            return Ok(());
        }
        if run.branches().is_some() {
            let draining = run.accepted();
            if run.cancelling() {
                if draining {
                    return Ok(());
                }
                run.transition(Status::Cancelled, Some("cancelled_by_request"));
                run.status = Status::Cancelled;
                run.error = None;
            } else if let Some((_, code)) = run.first_failure() {
                if draining {
                    return Ok(());
                }
                let code = code.to_owned();
                fail(run, Status::Failed, &code);
            } else if steps
                .iter()
                .all(|s| run.success(&s.id) || run.skipped(&s.id))
            {
                let mut joined = serde_json::Map::new();
                for step in steps {
                    if run.skipped(&step.id) {
                        continue;
                    }
                    joined.insert(
                        step.id.clone(),
                        run.partial
                            .remove(&step.id)
                            .context("missing branch result")?,
                    );
                }
                let joined = Value::Object(joined);
                if run.outputs.len() + 1 == plan.steps.len()
                    && plan.doc.output_schema.check(&joined).is_err()
                {
                    if let Value::Object(map) = joined {
                        run.partial.extend(map);
                    }
                    fail(run, Status::Failed, "output_schema_failed");
                } else {
                    run.checkpoint(joined);
                }
            } else if run.status == Status::Pausing {
                if draining {
                    return Ok(());
                }
                run.status = Status::Paused;
            } else if let Some(next) = steps.iter().find(|s| {
                !run.skipped(&s.id)
                    && !run.finished(&s.id)
                    && !run.programs.contains(&s.id)
                    && !run.bindings.contains_key(&s.id)
            }) {
                if !draining
                    && !steps.iter().any(|s| run.bindings.contains_key(&s.id))
                    && let Err(error) =
                        steps
                            .iter()
                            .filter(|s| !run.skipped(&s.id))
                            .try_for_each(|s| {
                                graph::check_inputs(
                                    std::slice::from_ref(s),
                                    &run.input,
                                    &run.outputs,
                                )
                            })
                {
                    let issue = Issue::from_error(&error);
                    let id = issue.step_id.as_deref().unwrap_or(&next.id);
                    run.start_step(id);
                    run.reject(
                        id,
                        Status::Failed,
                        if issue.code == "invalid-map-reference" {
                            "mapping_failed"
                        } else {
                            "input_schema_failed"
                        },
                    );
                    self.save(scope, row, run).await?;
                    return Ok(());
                }
                return self.admit(scope, row, run, next).await;
            } else {
                return Ok(());
            }
            self.save(scope, row, run).await?;
        } else if !run.accepted() {
            self.admit(scope, row, run, stage).await?;
        }
        Ok(())
    }

    async fn reconcile(&self, scope: &Scope, run: &mut Run, id: &str) -> Result<bool> {
        let launch = run
            .launches
            .iter()
            .find(|l| l.step == id)
            .context("missing ticket")?;
        let marker = format!("pioneer.workflow.{}", launch.nonce);
        let tasks = if let Some(turn) = &run.origin.turn {
            self.store
                .list_tasks_created_by_turn(&scope.workspace, &run.origin.thread, turn)
                .await?
        } else {
            Vec::new()
        };
        let mut found = tasks.iter().filter(|t| {
            t.owner_id.as_deref() == Some(scope.owner.as_str())
                && t.metadata
                    .as_ref()
                    .is_some_and(|m| m.labels.contains(&marker))
        });
        if let (Some(task), None) = (found.next(), found.next()) {
            run.bind(
                id,
                Binding {
                    task: task.id.clone(),
                    run: None,
                },
            );
        } else if run.reconcile_to.is_none() {
            run.reconcile_to = Some(run.status);
            run.transition_at(id, Status::Blocked, Some("outcome_unknown"));
            run.status = Status::Blocked;
            run.error = Some("outcome_unknown".into());
        } else {
            // Still observe accepted siblings while this claim is unresolved.
            return Ok(false);
        }
        Ok(true)
    }
    async fn observe_step(
        &self,
        scope: &Scope,
        run: &mut Run,
        plan: &Plan,
        step: &Step,
        binding: Binding,
    ) -> Result<bool> {
        let id = &step.id;
        let Op::Agent { schema, .. } = &step.op else {
            anyhow::bail!("expected agent")
        };
        let observation = self
            .host
            .observe(&self.store, scope, &run.origin, &binding)
            .await?;
        if binding.run.is_some()
            && let Observation::Finished(status, _) = &observation
        {
            run.observe_task(id, *status);
        }
        if run.blocked_bindings.contains(id)
            && matches!(observation, Observation::Missing | Observation::Ambiguous)
        {
            return Ok(false);
        }
        let recovered = matches!(observation, Observation::Finished(..) | Observation::Pin(_))
            || (matches!(observation, Observation::Pending) && !run.cancellations.contains(id));
        let recovered = recovered && run.blocked_bindings.remove(id);
        if recovered {
            run.transition_at(id, Status::Running, None);
            if run.blocked_bindings.is_empty() && run.reconcile_to.is_none() {
                let prior = run.blocked_from.take();
                run.status = if run.cancelling() {
                    Status::Cancelling
                } else {
                    prior.unwrap_or(Status::Running)
                };
                run.error = run.first_failure().map(|(_, code)| code.to_owned());
            }
        }
        match observation {
            Observation::Pin(task_run) => {
                run.bindings.insert(
                    id.clone(),
                    Binding {
                        task: binding.task,
                        run: Some(task_run),
                    },
                );
                run.changed_step = Some(id.clone());
            }
            Observation::Pending
                if run.cancelling() && !run.cancellations.contains(id) && !run.cancel_sent =>
            {
                if self.host.cancel(scope, &binding).await.is_ok() {
                    run.cancellations.insert(id.clone());
                    run.changed_step = Some(id.clone());
                } else {
                    run.cancellations.insert(id.clone());
                    run.unconfirmed(id, "cancellation_unconfirmed");
                }
            }
            Observation::Pending => return Ok(recovered),
            Observation::Missing => run.unconfirmed(id, "task_unavailable"),
            Observation::Ambiguous => run.unconfirmed(id, "ambiguous_task_run"),
            Observation::Finished(_, _) if run.cancelling() => {
                run.transition_at(id, Status::Cancelled, Some("cancelled_by_request"));
                if run.branches().is_none() {
                    run.error = None;
                    run.status = Status::Cancelled;
                }
            }
            Observation::Finished(status, value) => match status {
                TaskRunStatus::Succeeded => {
                    let data = value
                        .as_ref()
                        .filter(|v| {
                            v.get("fallbackUsed") != Some(&Value::Bool(true))
                                && v.get("schemaValid") != Some(&Value::Bool(false))
                        })
                        .and_then(|v| if run.wrapped { v.get("value") } else { Some(v) });
                    if let Some(data) = data
                        && schema.check(data).is_ok()
                    {
                        if run.branches().is_some() {
                            run.partial.insert(id.clone(), data.clone());
                            run.transition_at(id, Status::Succeeded, None);
                        } else {
                            complete(run, plan, data.clone());
                        }
                    } else {
                        if let Some(v) = data {
                            run.invalid_output(id, schema.invalid_fields(v));
                        }
                        run.reject(id, Status::Failed, "output_schema_failed");
                    }
                }
                TaskRunStatus::Cancelled => run.reject(id, Status::Cancelled, "task_cancelled"),
                TaskRunStatus::TimedOut => run.reject(id, Status::TimedOut, "task_timed_out"),
                TaskRunStatus::Blocked => run.reject(id, Status::Blocked, "task_blocked"),
                _ => run.reject(id, Status::Failed, "task_failed"),
            },
        }
        Ok(true)
    }

    async fn admit(&self, scope: &Scope, row: &Record, run: &mut Run, step: &Step) -> Result<()> {
        ensure!(
            matches!(run.status, Status::Running | Status::Queued) && run.error.is_none(),
            "closed admission"
        );
        if let Some(local) = &step.local
            && !run.partial.contains_key(&local.id)
        {
            let Op::Map(mapping) = &local.op else {
                anyhow::bail!("expected local mapping")
            };
            run.start_step(&local.id);
            run.status = Status::Running;
            match graph::mapping(mapping, &run.input, &run.outputs) {
                Ok(value) => {
                    run.partial.insert(local.id.clone(), value);
                    run.transition_at(&local.id, Status::Succeeded, None);
                }
                Err(_) => run.reject(&local.id, Status::Failed, "mapping_failed"),
            }
            self.save(scope, row, run).await?;
            return Ok(());
        }
        let id = &step.id;
        run.start_step(id);
        let value = step
            .local
            .as_ref()
            .and_then(|m| run.partial.get(&m.id))
            .or_else(|| run.outputs.last())
            .unwrap_or(&run.input);
        if let Some(constraint) = step.input_schema()
            && constraint.check(value).is_err()
        {
            run.reject(id, Status::Failed, "input_schema_failed");
            self.save(scope, row, run).await?;
            return Ok(());
        }
        if matches!(step.op, Op::Tool(_) | Op::Code { .. }) {
            let input = value.clone();
            run.status = Status::Running;
            run.changed_step = Some(id.clone());
            run.programs.insert(id.clone());
            let metadata = match &step.op {
                Op::Code {
                    language, source, ..
                } => {
                    json!({"revision":run.revision,"runtime":"microsandbox","language":language,"sourceSha256":hex::encode(Sha256::digest(source.as_bytes()))})
                }
                Op::Tool(spec) => {
                    json!({"revision":run.revision,"toolId":spec.id,"version":spec.version,"effect":spec.effect})
                }
                _ => unreachable!(),
            };
            run.executions
                .get_mut(id)
                .context("missing execution")?
                .program = Some(metadata);
            // The claim precedes any external effect. Losing the process after
            // this commit is an unknown outcome, never permission to replay.
            if self.save(scope, row, run).await? {
                self.jobs
                    .start(self.host.clone(), scope, row, run, step, input);
            }
            return Ok(());
        }
        let prompt = match value
            .as_object()
            .filter(|o| o.len() == 1)
            .and_then(|o| o.get("prompt"))
            .and_then(Value::as_str)
        {
            Some(text) if !text.trim().is_empty() => text.to_owned(),
            _ => serde_json::to_string(value)?,
        };
        let launch = run
            .launches
            .iter()
            .find(|l| l.step == *id)
            .context("missing ticket")?;
        let ticket = launch.ticket.clone();
        let marker = record(
            scope,
            "dispatch",
            &format!("dispatch_{}", launch.nonce),
            &row.workflow_id,
            1,
            json!({"run":row.id,"step":id}).to_string(),
            false,
        );
        run.dispatching = true;
        run.sending = Some(id.clone());
        run.changed_step = Some(id.clone());
        run.status = Status::Running;
        let (next, event) = run.snapshot(scope, &row.id, &row.workflow_id, row.version + 1)?;
        if !self
            .store
            .workflow_commit(
                scope,
                None,
                vec![(next, Some(row.version)), (event, None), (marker, None)],
            )
            .await?
        {
            return Ok(());
        }
        let result = self.host.launch(scope, &ticket, &prompt).await;
        // Merge a concurrent command without ever resending the external call.
        loop {
            let latest = service::load(&self.store, scope, &row.id, "run").await?;
            let mut current: Run = serde_json::from_str(&latest.body)?;
            if current.dispatch_id() != Some(id.as_str()) {
                return Ok(());
            }
            match &result {
                Ok(binding) => current.bind(id, binding.clone()),
                Err(err) if err.is::<LaunchDenied>() => {
                    current.dispatching = false;
                    current.sending = None;
                    current.reconcile_to = None;
                    current.reject(id, Status::Blocked, "access_denied");
                }
                Err(_) => {
                    tracing::warn!(run_id=%row.id,"Task launch outcome unknown, reconciling the existing claim");
                    return Ok(());
                }
            }
            if self.save(scope, &latest, &mut current).await? {
                return Ok(());
            }
            tokio::task::yield_now().await;
        }
    }
}

impl Run {
    fn cancelling(&self) -> bool {
        self.cancel_requested
            || self.status == Status::Cancelling
            || self.reconcile_to == Some(Status::Cancelling)
    }
    fn reject(&mut self, id: &str, status: Status, code: &str) {
        if self.branches().is_none() {
            fail(self, status, code);
            return;
        }
        self.transition_at(id, status, Some(code));
        if self.reconcile_to.is_none() {
            self.error = self.first_failure().map(|(_, code)| code.to_owned());
            if self.status == Status::Queued {
                self.status = Status::Running;
            }
        }
    }
    fn unconfirmed(&mut self, id: &str, code: &str) {
        self.transition_at(id, Status::Blocked, Some(code));
        self.error = Some(code.into());
        if self.status != Status::Blocked {
            self.blocked_from = Some(self.status);
        }
        self.blocked_bindings.insert(id.to_owned());
        self.status = Status::Blocked;
    }
}
fn complete(run: &mut Run, plan: &Plan, value: Value) {
    if run.outputs.len() + 1 == plan.steps.len() && plan.doc.output_schema.check(&value).is_err() {
        fail(run, Status::Failed, "output_schema_failed");
    } else {
        run.checkpoint(value);
    }
}
