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
    pub(super) store: CrudStore,
    host: Arc<dyn Host>,
    jobs: program::Jobs,
    clocks: triggers::Clocks,
}

impl Worker {
    pub fn new(store: &CrudStore, host: Arc<dyn Host>) -> Self {
        Self {
            store: store.with_maintenance_access(),
            host,
            clocks: Default::default(),
            jobs: Default::default(),
        }
    }
    pub async fn run(self) {
        let db = self.store.database_connection();
        let mut plans = Plans::new();
        let mut own = db.work_signal(WORKFLOW_SIGNAL).subscribe();
        let mut tasks = db.work_signal("tasks.lifecycle").subscribe();
        loop {
            let mut deadline = None;
            let result: Result<()> = async {
                own.begin_pass(&db).await?;
                tasks.begin_pass(&db).await?;
                let Some(through) = self.store.workflow_frontier().await? else {
                    self.clocks.retain(&BTreeSet::new());
                    plans.clear();
                    return Ok(());
                };
                let mut observed = BTreeSet::new();
                let mut active = Plans::new();
                let mut after = String::new();
                let mut failed = false;
                loop {
                    let batch = self.store.workflow_ready(&after, &through).await?;
                    let full = batch.len() == WORKFLOW_PAGE as usize;
                    for row in batch {
                        after = row.id.clone();
                        if row.kind == "trigger" {
                            observed.insert(row.id.clone());
                        }
                        if self
                            .process_with_plans(row, &plans, &mut active, &mut deadline)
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
                self.clocks.retain(&observed);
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
            let expiry = async {
                if let Some(at) = deadline {
                    tokio::time::sleep(Duration::from_millis(
                        at.saturating_sub(execution::now_ms()),
                    ))
                    .await;
                } else {
                    std::future::pending::<()>().await;
                }
            };
            tokio::select! {_=own.changed()=>{},_=tasks.changed()=>{},_=self.jobs.ready.notified()=>{},_=expiry=>{}}
        }
    }

    async fn publish_head(&self, scope: &Scope, row: &Record) -> Result<()> {
        let head: Head = serde_json::from_str(&row.body)?;
        let mut view = head.view(row);
        let summary = triggers::summary(&self.store, scope, &row.id).await?;
        if !summary.is_null() {
            view["schedules"] = summary;
        }
        self.host
            .publish(
                &head.origin,
                &scope.workspace,
                &row.id,
                view,
                row.version == 1 && row.pending_card,
            )
            .await?;
        if row.pending_card {
            self.store.workflow_card_published(row).await?;
        }
        Ok(())
    }
    #[cfg(test)]
    pub(crate) async fn process(&self, row: Record) -> Result<()> {
        self.process_with_plans(row, &Plans::new(), &mut Plans::new(), &mut None)
            .await
    }
    async fn process_with_plans(
        &self,
        row: Record,
        previous: &Plans,
        active: &mut Plans,
        deadline: &mut Option<u64>,
    ) -> Result<()> {
        let scope = Scope::of(&row);
        if row.kind == "trigger" {
            // A broken timeline must not prevent a scheduled start. Publish
            // the current summary after dispatch, with a version-fenced ACK.
            triggers::advance(&self.store, &*self.host, &row, &self.clocks, deadline).await?;
            if row.pending_card {
                let head = service::load(&self.store, &scope, &row.workflow_id, "workflow").await?;
                self.publish_head(&scope, &head).await?;
                self.store.workflow_card_published(&row).await?;
            }
            return Ok(());
        }
        if row.kind == "workflow" {
            return self.publish_head(&scope, &row).await;
        }
        ensure!(row.kind == "run", "invalid work record");
        let mut run: Run = serde_json::from_str(&row.body)?;
        if let Some(at) = run.next_expiry() {
            if run.expire(execution::now_ms()) {
                self.save(&scope, &row, &mut run).await?;
                return Ok(());
            }
            *deadline = Some(deadline.map_or(at, |t| t.min(at)));
        }
        // A blocked child does not stop timers in independent siblings.
        if row.active && !matches!(run.status, Status::Paused | Status::Suspended) {
            if let Some(at) = run
                .all_runs()
                .filter(|r| r.status == Status::Running)
                .flat_map(|r| r.wake_at.values().copied())
                .filter(|at| *at > execution::now_ms())
                .min()
            {
                *deadline = Some(deadline.map_or(at, |t| t.min(at)));
            }
        }
        if let Some(at) = run.all_runs().filter_map(Run::retry_deadline).min()
            && at > execution::now_ms()
        {
            *deadline = Some(deadline.map_or(at, |t| t.min(at)));
        }
        let mut retry_card = false;
        if row.pending_card {
            // Acknowledge the entire projection only after both publications.
            for form in run.forms(row.version) {
                if self
                    .host
                    .publish_questions(&run.origin, &scope, &row.id, &run.authority, form)
                    .await
                    .is_err()
                {
                    retry_card = true;
                }
            }
            // A combined create+start is one commit. Preserve its presentation
            // order even though run IDs sort before definition IDs.
            if row.version == 1
                && let Some(head) = self.store.workflow_record(&scope, &row.workflow_id).await?
                && head.pending_card
                && self.publish_head(&scope, &head).await.is_err()
            {
                retry_card = true;
            }
            // Scheduled traffic updates one definition card. Questions keep
            // their own run identity and the normal questionnaire projection.
            let published = if run.trigger.is_some() {
                let head = service::load(&self.store, &scope, &row.workflow_id, "workflow").await?;
                self.publish_head(&scope, &head).await
            } else {
                self.host
                    .publish(
                        &run.origin,
                        &scope.workspace,
                        &row.id,
                        run.view(&row),
                        row.version == 1,
                    )
                    .await
            };
            if published.is_ok() {
                if !retry_card {
                    self.store.workflow_card_published(&row).await?;
                }
            } else {
                retry_card = true
            }
        }
        if !retry_card {
            run.closed_forms.clear();
            run.message_answers.clear();
        }
        if row.active && !matches!(run.status, Status::Suspended | Status::Paused) {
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
            self.advance_tree(&scope, &row, &mut run, &plan).await?;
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
            .workflow_commit(scope, None, triggers::transition(next, event)?)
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

use batch::Tick;
use graph::Step;

impl Worker {
    pub(super) async fn save_tick(
        &self,
        scope: &Scope,
        tick: &mut Tick<'_>,
        run: &mut Run,
    ) -> Result<bool> {
        let (next, event) = tick.snapshot(scope, run)?;
        self.store
            .workflow_commit(scope, None, triggers::transition(next, event)?)
            .await
    }

    async fn advance_tree(
        &self,
        scope: &Scope,
        row: &Record,
        root: &mut Run,
        plan: &Plan,
    ) -> Result<()> {
        if root.batch.blocked && root.blocked_child().is_none() && !root.cancel_requested {
            root.batch.blocked = false;
            root.status = Status::Running;
            root.error = root.first_failure().map(|(_, code)| code.to_owned());
            self.save(scope, row, root).await?;
            return Ok(());
        }
        // Give every active item a turn. A pending effect never monopolizes
        // the worker. Only a committed transition requests another pass.
        let mut ids = root
            .batch
            .frames
            .iter()
            .filter(|(_, r)| r.status.active() || r.status == Status::Blocked)
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>();
        ids.insert(0, String::new());
        if let Some(last) = &root.batch.cursor {
            let n = ids.partition_point(|key| key <= last);
            ids.rotate_left(n);
        }
        for id in ids {
            if id.is_empty() {
                if root.batch.blocked && !root.cancel_requested && !root.locally_accepted() {
                    continue;
                }
                let mut tick = Tick {
                    base: row,
                    local: None,
                    root: None,
                    written: false,
                    plan,
                };
                self.advance(scope, &mut tick, root, plan).await?;
                if tick.written {
                    return Ok(());
                }
            } else {
                let mut child = root.batch.frames[&id].clone();
                let addr = child
                    .batch
                    .address
                    .as_ref()
                    .context("missing call address")?;
                let local = record(
                    scope,
                    "run",
                    &id,
                    &addr.workflow_id,
                    row.version,
                    String::new(),
                    true,
                );
                let sub = plan.frame_plan(row, &child)?;
                let mut tick = Tick {
                    base: row,
                    local: Some(local),
                    root: Some(&mut *root),
                    written: false,
                    plan,
                };
                self.advance(scope, &mut tick, &mut child, sub).await?;
                if tick.written {
                    return Ok(());
                }
            }
        }
        if !root.cancel_requested
            && root.status == Status::Running
            && let Some(code) = root.blocked_child().map(str::to_owned)
        {
            root.status = Status::Blocked;
            root.error = Some(code);
            root.batch.blocked = true;
            self.save(scope, row, root).await?;
            return Ok(());
        }
        if root.batch.frames.is_empty() {
            return Ok(());
        }
        // The flat table includes all descendants. Park only when no leaf
        // has a Task, VM, claim or retry that can make independent progress.
        if root.all_runs().any(|r| {
            r.locally_accepted()
                || (r.status == Status::Running
                    && (r.retry_deadline().is_some() || !r.wake_at.is_empty()))
        }) {
            return Ok(());
        }
        if root.status == Status::Pausing {
            for child in root
                .batch
                .frames
                .values_mut()
                .filter(|c| c.status == Status::Pausing)
            {
                child.status = Status::Paused;
            }
            root.status = Status::Paused;
        } else if root.status == Status::Running
            && root.all_runs().any(|r| r.waits.iter().any(|w| w.pending()))
        {
            root.status = Status::Suspended;
        } else {
            return Ok(());
        }
        self.save(scope, row, root).await?;
        Ok(())
    }

    async fn advance(
        &self,
        scope: &Scope,
        row: &mut Tick<'_>,
        run: &mut Run,
        plan: &Plan,
    ) -> Result<()> {
        let stage = plan
            .steps
            .get(run.outputs.len())
            .context("bad workflow cursor")?;
        // A lost checkpoint closes new admissions. Already claimed Tasks
        // and VMs still need observation, cancellation and teardown.
        let checkpoint_missing = match run.hydrate(&self.store, scope, &row.workflow_id).await {
            Ok(()) => false,
            Err(error) if error.to_string() == "checkpoint_unavailable" => true,
            Err(error) => return Err(error),
        };
        if checkpoint_missing && !run.accepted() && !run.cancelling() {
            fail(run, Status::Failed, "checkpoint_unavailable");
            self.save_tick(scope, row, run).await?;
            return Ok(());
        }
        run.start_step(&stage.id);
        if matches!(&stage.op, Op::Map(_) | Op::Parallel(_))
            && !run.accepted()
            && !run.cancelling()
            && stage.check_context(run).is_err()
        {
            fail(run, Status::Failed, "step_context_failed");
            self.save_tick(scope, row, run).await?;
            return Ok(());
        }
        run.capture(stage, &*self.host);
        if matches!(&stage.op, Op::Map(_) | Op::Parallel(_))
            && !run.step_inputs.contains_key(&stage.id)
        {
            run.remember_input(stage, None);
        }
        if let Op::Map(map) = &stage.op {
            match run.mapped(stage, map) {
                Ok(v) => complete(run, plan, v),
                Err(_) => fail(run, Status::Failed, "mapping_failed"),
            }
            self.save_tick(scope, row, run).await?;
            return Ok(());
        }
        let steps = match &stage.op {
            Op::Parallel(children) => children.as_slice(),
            _ => std::slice::from_ref(stage),
        };
        if stage.predicates.is_some() && !run.decisions.contains_key(&stage.id) {
            let skipped = plan.skipped_context(
                stage,
                &run.input,
                &run.outputs,
                run.block_input(),
                Some(&run.data.lookup(&stage.id)),
            );
            run.decisions.insert(stage.id.clone(), skipped);
            run.changed_step = Some(stage.id.clone());
            run.status = Status::Running;
            self.save_tick(scope, row, run).await?;
            return Ok(());
        }
        for id in run.programs.clone() {
            let Some(done) = self.jobs.outcome(row, &id, run.cancelling()) else {
                continue;
            };
            let step = steps
                .iter()
                .find(|s| s.id == id)
                .context("missing program step")?;
            run.programs.remove(&id);
            if run.cancelling() {
                run.transition_at(&id, Status::Cancelled, Some("cancelled_by_request"));
                if run.branches().is_none() {
                    run.status = Status::Cancelled;
                    run.error = None;
                }
            } else {
                let result = done.get().expect("completed call");
                // After a crash the job no longer exists. Reconcile by the same
                // durable invocation identity, without resending the mutation.
                let recovered = if result
                    .as_ref()
                    .is_err_and(|e| e.to_string() == "outcome_unknown")
                    && steps
                        .iter()
                        .any(|s| s.id == id && matches!(&s.op,Op::Tool(t) if t.id=="apply_patch"))
                {
                    self.host
                        .applied_patch(&run.origin, &run.invocation_id(&row.id, &id))
                        .await?
                        .map(Ok)
                } else {
                    None
                };
                match recovered.as_ref().unwrap_or(result) {
                    Ok(data) => finish_invocation(run, plan, step, data.clone()),
                    Err(error) => {
                        let code = if let Some(failure) =
                            error.downcast_ref::<program::CallFailure>()
                        {
                            run.diagnostics.insert(id.clone(),json!({"toolId":failure.tool,"callId":failure.id,"reason":failure.reason}));
                            failure.reason
                        } else if error.is::<pioneer_crud::ExecutionAdmissionQuotaExhausted>() {
                            "quota_exhausted"
                        } else if error.is::<Issue>() {
                            "output_schema_failed"
                        } else {
                            match error.to_string().as_str() {
                                "decision_failed" => "decision_failed",
                                "binding_changed" => "binding_changed",
                                "decision_unavailable" => "decision_unavailable",
                                "invalid_decision" => "invalid_decision",
                                "temporarily_unavailable" => "temporarily_unavailable",
                                "quota_exhausted" => "quota_exhausted",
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
                        run.failed_invocation(step, Status::Failed, code);
                    }
                }
            }
            if self.save_tick(scope, row, run).await? {
                self.jobs.clear(row, &id);
            }
            return Ok(());
        }
        if let Some(id) = run.dispatch_id().map(str::to_owned)
            && self.reconcile(scope, run, &id).await?
        {
            self.save_tick(scope, row, run).await?;
            return Ok(());
        }
        // A pending Task never prevents admission of its siblings. Consume
        // each observed outcome in a separate CAS before opening the join.
        for step in steps {
            if !run.finished(&step.id)
                && let Some(binding) = run.bindings.get(&step.id).cloned()
                && self.observe_step(scope, run, plan, step, binding).await?
            {
                self.save_tick(scope, row, run).await?;
                return Ok(());
            }
        }
        for step in steps {
            if run.batch.open(&step.id) && row.poll_group(run, plan, step)? {
                self.save_tick(scope, row, run).await?;
                return Ok(());
            }
        }
        if run.dispatching
            || !run.blocked_bindings.is_empty()
            || (checkpoint_missing && !run.cancelling())
        {
            return Ok(());
        }
        if run.branches().is_some() {
            let draining = run.accepted();
            let failure = run.first_failure().map(|(_, code)| code.to_owned());
            if run.cancelling() {
                if draining {
                    return Ok(());
                }
                run.transition(Status::Cancelled, Some("cancelled_by_request"));
                run.status = Status::Cancelled;
                run.error = None;
            } else if run.status != Status::Pausing
                && let Some(next) = steps.iter().find(|s| run.answered(&s.id))
            {
                return self.admit(scope, row, run, plan, next).await;
            } else if failure.is_some() || run.has_declined_branch() {
                // Finish outstanding decisions independently. A real sibling
                // failure takes precedence over a user decline at the join.
                if !draining
                    && run
                        .waits
                        .iter()
                        .any(|w| w.pending() || run.answered(&w.step))
                {
                    run.status = if run.status == Status::Pausing {
                        Status::Paused
                    } else {
                        Status::Suspended
                    };
                    self.save_tick(scope, row, run).await?;
                    return Ok(());
                }
                if draining {
                    return Ok(());
                }
                if let Some(code) = failure {
                    let status = if run
                        .first_failure()
                        .and_then(|(id, _)| run.executions.get(id))
                        .is_some_and(|e| e.tripwire.is_some())
                    {
                        Status::Tripwire
                    } else {
                        Status::Failed
                    };
                    fail(run, status, &code);
                } else {
                    run.transition(Status::Declined, None);
                    run.status = Status::Declined;
                }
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
                    let updates = steps
                        .iter()
                        .filter_map(|s| run.data.pending.remove(&s.id))
                        .flatten()
                        .collect();
                    if run
                        .data
                        .merge(plan, updates, run.outputs.len() + 1)
                        .is_err()
                    {
                        fail(run, Status::Failed, "state_schema_failed");
                    } else {
                        run.checkpoint(joined);
                    }
                }
            } else if run.status == Status::Pausing {
                if draining {
                    return Ok(());
                }
                run.status = Status::Paused;
            } else if let Some((_, next)) = steps
                .iter()
                .filter(|s| {
                    !run.skipped(&s.id)
                        && !run.waiting(&s.id)
                        && !run.programs.contains(&s.id)
                        && !run.batch.open(&s.id)
                        && (!run.bindings.contains_key(&s.id) || run.pending_next(&s.id))
                })
                .filter_map(|s| {
                    run.admission_order(&s.id, execution::now_ms())
                        .map(|order| (order, s))
                })
                .min_by_key(|(order, _)| *order)
            {
                if !draining
                    && !steps
                        .iter()
                        .any(|s| run.bindings.contains_key(&s.id) && !run.inherited(&s.id))
                    && let Err(error) = steps
                        .iter()
                        .filter(|s| !run.skipped(&s.id) && !run.finished(&s.id))
                        .try_for_each(|s| run.check_input_at(stage, s, &run.outputs))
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
                    self.save_tick(scope, row, run).await?;
                    return Ok(());
                }
                return self.admit(scope, row, run, plan, next).await;
            } else if !draining
                && run.retry_deadline().is_none()
                && run.wake_at.is_empty()
                && run.waits.iter().any(|w| w.pending())
            {
                run.status = Status::Suspended;
            } else {
                return Ok(());
            }
            self.save_tick(scope, row, run).await?;
        } else if run.waiting(&stage.id) {
            run.status = Status::Suspended;
            self.save_tick(scope, row, run).await?;
        } else if !run.accepted()
            && run
                .admission_order(&stage.id, execution::now_ms())
                .is_some()
        {
            self.admit(scope, row, run, plan, stage).await?;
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
        let matches = (found.next(), found.next());
        if let (Some(task), None) = matches {
            run.bind(
                id,
                Binding {
                    task: task.id.clone(),
                    run: None,
                },
            );
        } else if matches.0.is_none() && task::oversized_title(&launch.ticket) {
            // Legacy workers passed this exact title to admission, which
            // rejected it before any write. Only that proven no-op can be
            // retired without a binding. Never retry an ambiguous dispatch.
            run.reject_dispatch(id, Status::Failed, "task_title_too_long");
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
                        finish_invocation(run, plan, step, data.clone());
                    } else {
                        if let Some(v) = data {
                            run.invalid_output(id, schema.invalid_fields(v));
                        }
                        run.reject(id, Status::Failed, "output_schema_failed");
                    }
                }
                TaskRunStatus::Cancelled => run.reject(id, Status::Cancelled, "task_cancelled"),
                TaskRunStatus::TimedOut => {
                    run.failed_invocation(step, Status::TimedOut, "task_timed_out")
                }
                TaskRunStatus::Blocked => run.reject(id, Status::Blocked, "task_blocked"),
                _ => run.reject(id, Status::Failed, "task_failed"),
            },
        }
        Ok(true)
    }

    async fn start_program(
        &self,
        scope: &Scope,
        row: &mut Tick<'_>,
        run: &mut Run,
        step: &Step,
        input: Value,
        approval: Option<String>,
    ) -> Result<()> {
        let id = &step.id;
        run.status = Status::Running;
        run.changed_step = Some(id.clone());
        run.programs.insert(id.clone());
        let mut metadata = match &step.op {
            Op::Classifier(config) => {
                let profile = &run.data.profiles[id];
                json!({"classifierId":config["classifierId"],"classifierRevision":config["revision"],"revision":run.revision,"callId":run.invocation_id(&row.id,id),"provider":profile["provider"],"model":profile["model"],"runtime":profile["runtime"],"source":profile["source"]})
            }
            Op::Code {
                language, source, ..
            } => {
                json!({"revision":run.revision,"runtime":"microsandbox","language":language,"runtimeImage":self.host.code_image(language),"sourceSha256":hex::encode(Sha256::digest(source.as_bytes()))})
            }
            Op::Tool(spec) => {
                json!({"revision":run.revision,"toolId":spec.id,"version":spec.version,"effect":spec.effect,"callId":run.invocation_id(&row.id,id)})
            }
            _ => unreachable!(),
        };
        if let Some(digest) = &approval {
            metadata["approvedActionHash"] = json!(digest);
        }
        run.executions
            .get_mut(id)
            .context("missing execution")?
            .program = Some(metadata);
        // The claim precedes any external effect. Losing the process after
        // this commit is an unknown outcome, never permission to replay.
        if self.save_tick(scope, row, run).await? {
            self.jobs
                .start(self.host.clone(), scope, row, run, step, input, approval);
        }
        Ok(())
    }

    async fn admit(
        &self,
        scope: &Scope,
        row: &mut Tick<'_>,
        run: &mut Run,
        plan: &Plan,
        step: &Step,
    ) -> Result<()> {
        ensure!(
            matches!(run.status, Status::Running | Status::Queued)
                && (run.error.is_none() || run.answered(&step.id)),
            "closed admission"
        );
        if step.check_context(run).is_err() {
            run.start_step(&step.id);
            run.reject(&step.id, Status::Failed, "step_context_failed");
            self.save_tick(scope, row, run).await?;
            return Ok(());
        }
        run.begin_invocation(step);
        // A restored classifier must use the admitted binding. A missing
        // profile cannot be reconstructed from today's workspace default.
        if matches!(&step.op, Op::Classifier(_)) && !run.data.profiles.contains_key(&step.id) {
            run.start_step(&step.id);
            run.reject(&step.id, Status::Failed, "decision_unavailable");
            self.save_tick(scope, row, run).await?;
            return Ok(());
        }
        run.capture(step, &*self.host);
        if let Some(local) = &step.local
            && !run.partial.contains_key(&local.id)
        {
            let Op::Map(mapping) = &local.op else {
                anyhow::bail!("expected local mapping")
            };
            run.start_step(&local.id);
            run.remember_input(local, Some(&step.id));
            run.status = Status::Running;
            match run.mapped_for(local, mapping, &step.id) {
                Ok(value) => {
                    run.partial.insert(local.id.clone(), value);
                    run.transition_at(&local.id, Status::Succeeded, None);
                }
                Err(_) => run.reject(&local.id, Status::Failed, "mapping_failed"),
            }
            self.save_tick(scope, row, run).await?;
            return Ok(());
        }
        run.remember_input(step, None);
        let id = &step.id;
        // An absolute deadline is part of the same CAS as starting the step.
        // No lease, task or VM is held during a sleep. A resumed invocation
        // keeps the original deadline, including after Gateway restart.
        if let Op::Timer(timer) = &step.op {
            let now = execution::now_ms();
            if !run.wake_at.contains_key(id) {
                run.start_step(id);
                let Ok(at) = timer.deadline(now, run, step) else {
                    run.reject(id, Status::Failed, "invalid_timer");
                    self.save_tick(scope, row, run).await?;
                    return Ok(());
                };
                if at > now {
                    run.wake_at.insert(id.clone(), at);
                    run.status = Status::Running;
                    run.transition_at(id, Status::Running, None);
                    self.save_tick(scope, row, run).await?;
                    return Ok(());
                }
            }
            if run.wake_at.get(id).is_some_and(|at| *at > now) {
                return Ok(());
            }
            run.wake_at.remove(id);
            let input = run.step_argument(step).clone();
            finish_invocation(run, plan, step, input);
            self.save_tick(scope, row, run).await?;
            return Ok(());
        }
        run.start_step(id);
        let value = run.step_argument(step);
        if let Some(constraint) = step.input_schema()
            && constraint.check(value).is_err()
        {
            run.reject(id, Status::Failed, "input_schema_failed");
            self.save_tick(scope, row, run).await?;
            return Ok(());
        }
        if let Op::ReadMessage(key) = &step.op {
            if row.local.is_some() {
                run.reject(id, Status::Failed, "invalid_message_scope");
            } else {
                let snapshot = self
                    .read_review(scope, &row.workflow_id, run.revision, key)
                    .await?;
                finish_invocation(run, plan, step, snapshot);
            }
            self.save_tick(scope, row, run).await?;
            return Ok(());
        }
        if let Op::Bail(predicate, _) | Op::Tripwire(predicate, _) = &step.op {
            let input = value.clone();
            let extra = run.data.lookup(id);
            let mut ctx = plan.predicate_context(&run.input, &run.outputs, Some(&input));
            ctx.extra = Some(&extra);
            if !ctx.matches(predicate) {
                complete(run, plan, input);
            } else if let Op::Tripwire(_, details) = &step.op {
                run.stop_at_guard(id, details.clone());
            } else {
                let result = match &step.op {
                    Op::Bail(_, Some(map)) => run.mapped(step, map),
                    _ => Ok(input),
                };
                let Ok(result) = result else {
                    fail(run, Status::Failed, "mapping_failed");
                    self.save_tick(scope, row, run).await?;
                    return Ok(());
                };
                if plan.doc.output_schema.check(&result).is_err() {
                    fail(run, Status::Failed, "output_schema_failed");
                    self.save_tick(scope, row, run).await?;
                    return Ok(());
                }
                run.finish_early(plan, id, "bail", result);
            }
            self.save_tick(scope, row, run).await?;
            return Ok(());
        }
        if let Op::State { action, path } = &step.op {
            let input = value.clone();
            let update = context::Change {
                boundary: 0,
                step: id.clone(),
                action: action.clone(),
                path: path.clone(),
                value: input.clone(),
            };
            if run
                .data
                .save_changes(plan, step, vec![update], run.outputs.len())
                .is_err()
            {
                run.reject(id, Status::Failed, "state_schema_failed");
            } else {
                finish_invocation(run, plan, step, input);
            }
            self.save_tick(scope, row, run).await?;
            return Ok(());
        }
        if matches!(step.op, Op::Workflow(_) | Op::Foreach { .. }) {
            if run.open_group(step).is_err() {
                run.reject(id, Status::Failed, "invalid_batch_input");
            }
            self.save_tick(scope, row, run).await?;
            return Ok(());
        }
        if matches!(step.op, Op::Input(_)) || step.approval.is_some() {
            use suspension::{Prompt, Reply};
            let mut value = value.clone();
            let reply = if let Op::Input(prompt) = &step.op
                && !prompt.message()
                && run.feedback(id).is_none()
                && let Some(data) = run.override_for(id, "resumeData").cloned()
            {
                // The input was schema-checked at admission. It is local to
                // this run and requires no pending questionnaire or form ID.
                if prompt.expired() {
                    run.reject(id, Status::TimedOut, "suspension_expired");
                    self.save_tick(scope, row, run).await?;
                    return Ok(());
                }
                if let Some(exec) = run.executions.get_mut(id) {
                    exec.resolution = Some("answered".into());
                }
                Some(Reply::Data(data))
            } else {
                run.take_reply(id)
            };
            if matches!(reply, Some(Reply::Decline)) {
                run.transition_at(id, Status::Declined, None);
                if run.branches().is_none() {
                    run.status = Status::Declined;
                }
                self.save_tick(scope, row, run).await?;
                return Ok(());
            }
            let action = if let Op::Tool(tool) = &step.op {
                if tool.id == "apply_patch" {
                    let Some(patch) = value["patch"].as_str() else {
                        run.reject(id, Status::Failed, "invalid_patch");
                        self.save_tick(scope, row, run).await?;
                        return Ok(());
                    };
                    match self
                        .host
                        .pin_patch(scope, &run.origin, &run.authority, patch)
                        .await
                    {
                        Ok(pinned) => value["patch"] = json!(pinned),
                        Err(e) => {
                            let code = match e.to_string().as_str() {
                                "invalid_patch" => "invalid_patch",
                                "base_changed" => "base_changed",
                                _ => "access_denied",
                            };
                            run.reject(id, Status::Failed, code);
                            self.save_tick(scope, row, run).await?;
                            return Ok(());
                        }
                    }
                }
                Some(program::approval_action(
                    &row.id,
                    run.revision,
                    id,
                    tool,
                    &value,
                    &run.invocation_id(&row.id, id),
                ))
            } else {
                None
            };
            match reply {
                None => {
                    let prompt = match &step.op {
                        Op::Input(p) => {
                            let Some(prompt) = p.render(&value) else {
                                run.reject(id, Status::Failed, "invalid_message_path");
                                self.save_tick(scope, row, run).await?;
                                return Ok(());
                            };
                            prompt
                        }
                        _ => {
                            Prompt::for_action(step.approval.as_ref().context("missing approval")?)
                        }
                    };
                    if prompt.edit.is_some() {
                        return self.publish_review(scope, row, run, id, prompt).await;
                    }
                    run.suspend(id, prompt, action);
                }

                Some(Reply::Data(data)) if action.is_none() => {
                    finish_invocation(run, plan, step, data)
                }
                Some(Reply::Approve(digest))
                    if action
                        .as_ref()
                        .is_some_and(|a| hash(&[&a.to_string()]) == digest) =>
                {
                    run.transition_at(id, Status::Running, None);
                    return self
                        .start_program(scope, row, run, step, value, Some(digest))
                        .await;
                }
                _ => run.reject(
                    id,
                    Status::Failed,
                    if action
                        .as_ref()
                        .is_some_and(|a| a["toolId"] == "apply_patch")
                    {
                        "base_changed"
                    } else {
                        "action_changed"
                    },
                ),
            }
            self.save_tick(scope, row, run).await?;
            return Ok(());
        }
        if matches!(step.op, Op::Classifier(_) | Op::Tool(_) | Op::Code { .. }) {
            let input = value.clone();
            return self.start_program(scope, row, run, step, input, None).await;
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
            .iter_mut()
            .find(|l| l.step == *id)
            .context("missing ticket")?;
        // Persist the corrected title with the claim, including for old
        // schedules and runs that were already awaiting user input.
        if task::oversized_title(&launch.ticket) {
            launch.ticket["params"]["title"] = json!(task::step_title(id));
        }
        let ticket = launch.ticket.clone();
        let nonce = launch.nonce.clone();
        let marker = record(
            scope,
            "dispatch",
            &format!("dispatch_{}", launch.nonce),
            &row.workflow_id,
            1,
            json!({"run":row.base.id,"child":row.local.as_ref().map(|r|&r.id),"step":id})
                .to_string(),
            false,
        );
        run.dispatching = true;
        run.sending = Some(id.clone());
        run.changed_step = Some(id.clone());
        run.status = Status::Running;
        let (next, event) = row.snapshot(scope, run)?;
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
        let result = self.host.launch(scope, &ticket, &prompt, &nonce).await;
        // Merge a concurrent command without ever resending the external call.
        loop {
            let latest = service::load(&self.store, scope, &row.base.id, "run").await?;
            let mut tree: Run = serde_json::from_str(&latest.body)?;
            let current = if let Some(local) = &row.local {
                tree.batch.changed = Some(local.id.clone());
                tree.batch
                    .frames
                    .get_mut(&local.id)
                    .context("missing claimed frame")?
            } else {
                &mut tree
            };
            if current.dispatch_id() != Some(id.as_str())
                || !current
                    .launches
                    .iter()
                    .any(|l| l.step == *id && l.nonce == nonce)
            {
                return Ok(());
            }
            match &result {
                Ok(binding) => current.bind(id, binding.clone()),
                Err(err) if err.is::<pioneer_crud::ExecutionAdmissionQuotaExhausted>() => {
                    current.reject_dispatch(id, Status::Failed, "quota_exhausted");
                }
                Err(err) if err.is::<pioneer_tasks::TaskContractLimit>() => {
                    current.reject_dispatch(id, Status::Failed, "task_contract_too_large");
                }
                Err(err) if err.is::<LaunchDenied>() => {
                    current.reject_dispatch(id, Status::Blocked, "access_denied");
                }
                Err(_) => {
                    tracing::warn!(run_id=%row.id,"Task launch outcome unknown, reconciling the existing claim");
                    return Ok(());
                }
            }
            if self.save(scope, &latest, &mut tree).await? {
                return Ok(());
            }
            tokio::task::yield_now().await;
        }
    }
}

impl Run {
    pub(super) fn cancelling(&self) -> bool {
        self.cancel_requested
            || self.status == Status::Cancelling
            || self.reconcile_to == Some(Status::Cancelling)
    }
    pub(super) fn finish_early(&mut self, plan: &Plan, id: &str, reason: &str, result: Value) {
        self.checkpoint(result);
        self.status = Status::Succeeded;
        self.step_boundary = false;
        self.early_exit = Some(reason.into());
        let tail = plan
            .steps
            .iter()
            .skip(self.outputs.len())
            .flat_map(|s| {
                let branches = match &s.op {
                    Op::Parallel(children) => children.as_slice(),
                    _ => &[],
                };
                std::iter::once(s.id.clone()).chain(branches.iter().map(|b| b.id.clone()))
            })
            .collect();
        self.decisions.insert(id.to_owned(), tail);
    }

    pub(super) fn reject_dispatch(&mut self, id: &str, status: Status, code: &str) {
        let cancelling = self.cancelling();
        self.clear_dispatch();
        if cancelling {
            self.transition_at(id, Status::Cancelled, Some("cancelled_by_request"));
            if !self.accepted() {
                self.transition(Status::Cancelled, Some("cancelled_by_request"));
                self.status = Status::Cancelled;
                self.error = None;
            }
        } else {
            self.reject(id, status, code);
        }
    }

    pub(super) fn reject(&mut self, id: &str, status: Status, code: &str) {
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
pub(super) fn finish_invocation(run: &mut Run, plan: &Plan, step: &Step, value: Value) {
    if run.continue_loop(plan, step, &value) {
        return;
    }
    if run.branches().is_some() {
        run.partial.insert(step.id.clone(), value);
        run.transition_at(&step.id, Status::Succeeded, None);
    } else {
        complete(run, plan, value);
    }
}
fn complete(run: &mut Run, plan: &Plan, value: Value) {
    if run.outputs.len() + 1 == plan.steps.len() && plan.doc.output_schema.check(&value).is_err() {
        fail(run, Status::Failed, "output_schema_failed");
    } else {
        run.checkpoint(value);
    }
}
