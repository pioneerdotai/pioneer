//! The run retains each step's latest execution. Each committed transition
//! records its iteration and technical attempt in the event journal.
use super::*;
use pioneer_protocol::TaskRunStatus;

// Refer to immutable checkpoints instead of copying results into every
// snapshot a second time. Only transient mappings/feedback need their own value.
#[derive(Clone, Serialize, Deserialize)]
pub(super) enum SavedInput {
    Initial,
    Output(usize),
    Local(Value),
}
impl Run {
    pub(super) fn remember_input(&mut self, step: &graph::Step, mapping_for: Option<&str>) {
        let value = if let Some(id) = mapping_for {
            self.feedback(id)
                .or_else(|| self.override_for(&step.id, "inputData"))
                .or_else(|| self.block_input())
                .or_else(|| self.outputs.last())
                .unwrap_or(&self.input)
        } else {
            self.step_argument(step)
        };
        let saved = if std::ptr::eq(value, &self.input) {
            SavedInput::Initial
        } else if self
            .outputs
            .last()
            .is_some_and(|output| std::ptr::eq(output, value))
        {
            SavedInput::Output(self.outputs.len() - 1)
        } else {
            SavedInput::Local(value.clone())
        };
        self.step_inputs.insert(step.id.clone(), saved);
    }
    pub(super) fn saved_input(&self, id: &str) -> Option<&Value> {
        match self.step_inputs.get(id)? {
            SavedInput::Initial => Some(&self.input),
            SavedInput::Output(i) => self.outputs.get(*i),
            SavedInput::Local(value) => Some(value),
        }
    }
}
pub(super) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Execution {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) suspension_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) resolution: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) program: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) tripwire: Option<Value>,
    attempt_no: u64,
    status: Status,
    started_at: Option<u64>,
    finished_at: Option<u64>,
    error: Option<String>,
    task_status: Option<TaskRunStatus>,
    invalid_fields: Vec<String>,
    #[serde(default)]
    checkpoint: Option<i64>,
}

impl Execution {
    pub(super) fn stop_reason(&self) -> Option<&str> {
        self.finished_at?;
        Some(self.error.as_deref().unwrap_or(match self.status {
            Status::Succeeded => "succeeded",
            Status::Declined => "declined",
            Status::Cancelled => "cancelled_by_request",
            _ => "failed",
        }))
    }

    pub(super) fn inherited() -> Self {
        let mut exec = Self::new(None);
        exec.attempt_no = 0;
        exec.transition(Status::Succeeded, None);
        exec
    }

    fn new(started_at: Option<u64>) -> Self {
        Self {
            suspension_id: None,
            resolution: None,
            program: None,
            tripwire: None,
            attempt_no: 1,
            status: Status::Running,
            started_at,
            finished_at: None,
            error: None,
            task_status: None,
            invalid_fields: Vec::new(),
            checkpoint: None,
        }
    }

    pub(super) fn transition(&mut self, status: Status, error: Option<&str>) {
        self.status = status;
        self.error = error.map(str::to_owned);
        if status.terminal()
            || (status == Status::Blocked
                && matches!(error, Some("access_denied" | "task_blocked")))
        {
            self.finished_at
                .get_or_insert_with(|| now_ms().max(self.started_at.unwrap_or(0)));
        }
    }
}

impl Run {
    pub(super) fn start_step(&mut self, id: &str) {
        let already_started = self.bindings.contains_key(id) || self.dispatch_id() == Some(id);
        let attempt = self.repetitions.get(id).map_or(1, |p| p.attempt);
        self.executions.entry(id.to_owned()).or_insert_with(|| {
            let mut exec = Execution::new((!already_started).then(now_ms));
            exec.attempt_no = attempt;
            exec
        });
    }

    pub(super) fn observe_task(&mut self, id: &str, status: TaskRunStatus) {
        if let Some(exec) = self.executions.get_mut(id) {
            exec.task_status = Some(status);
        }
    }

    pub(super) fn invalid_output(&mut self, id: &str, fields: Vec<String>) {
        if let Some(exec) = self.executions.get_mut(id) {
            exec.invalid_fields = fields;
        }
    }

    pub(super) fn transition(&mut self, status: Status, error: Option<&str>) {
        if let Some(id) = self.current().map(str::to_owned) {
            self.transition_at(&id, status, error);
        }
    }
    pub(super) fn transition_at(&mut self, id: &str, status: Status, error: Option<&str>) {
        self.executions
            .entry(id.to_owned())
            .or_insert_with(|| Execution::new(None))
            .transition(status, error);
        self.changed_step = Some(id.to_owned());
    }

    pub(super) fn stop_at_guard(&mut self, id: &str, cause: Value) {
        self.executions
            .entry(id.to_owned())
            .or_insert_with(|| Execution::new(None))
            .tripwire = Some(cause);
        self.reject(id, Status::Tripwire, "tripwire");
    }
    pub(super) fn success(&self, id: &str) -> bool {
        !self.pending_next(id)
            && self
                .executions
                .get(id)
                .is_some_and(|e| e.status == Status::Succeeded)
    }
    pub(super) fn finished(&self, id: &str) -> bool {
        self.executions
            .get(id)
            .is_some_and(|e| e.finished_at.is_some())
    }
    pub(super) fn has_declined_branch(&self) -> bool {
        self.branches().is_some_and(|branches| {
            branches.iter().any(|branch| {
                self.executions
                    .get(&branch.id)
                    .is_some_and(|exec| exec.status == Status::Declined)
            })
        })
    }
    pub(super) fn first_failure(&self) -> Option<(&str, &str)> {
        self.branches()?.iter().find_map(|b| {
            b.mapping
                .iter()
                .chain(std::iter::once(&b.id))
                .find_map(|id| {
                    if self.pending_next(id) {
                        return None;
                    }
                    let exec = self.executions.get(id)?;
                    Some((id.as_str(), exec.error.as_deref()?))
                })
        })
    }
    pub(super) fn tripwire(&self) -> Option<&Value> {
        if self.status != Status::Tripwire {
            return None;
        }
        self.executions.get(self.failure_path()?)?.tripwire.as_ref()
    }

    pub(super) fn failure_path(&self) -> Option<&str> {
        self.error.as_ref()?;
        if self.reconcile_to.is_some() {
            return self.dispatch_id();
        }
        self.first_failure()
            .map(|(id, _)| id)
            .or_else(|| self.current())
    }
    pub(super) fn event(&mut self, sequence: i64) -> Value {
        let changed = self.changed_step.take();
        let frame = self.batch.changed.take();
        if let Some(id) = &changed
            && !self.pending_next(id)
            && let Some(exec) = self.executions.get_mut(id)
            && exec.status == Status::Succeeded
        {
            exec.checkpoint.get_or_insert(sequence);
        }
        let path = changed.as_deref().or_else(|| {
            self.current()
                .filter(|id| self.executions.contains_key(*id))
        });
        let exec = path.and_then(|id| self.executions.get(id));
        let block = path
            .filter(|id| self.blocks.contains_key(*id))
            .or_else(|| self.branches().and_then(|_| self.current()));
        let mut event = json!({"sequence":sequence,"suspensionId":exec.and_then(|e|e.suspension_id.as_deref()),"resolution":exec.and_then(|e|e.resolution.as_deref()),"status":self.status,"stepId":if self.status.terminal(){None}else{self.current()},
            "stepPath":path,"skippedStepIds":path.and_then(|id|self.decisions.get(id)),"attemptNo":exec.map(|e|e.attempt_no),"stepStatus":exec.map(|e|e.status),
            "timestamp":now_ms(),"blockId":block,"stepError":exec.and_then(|e|e.error.as_deref()),"completedSteps":self.outputs.len(),"error":self.error,
            "taskAccepted":path.is_some_and(|id|self.bindings.contains_key(id))});
        event["kind"] = json!(if sequence == 1 {
            if self.fork.is_some() {
                "forked"
            } else {
                "created"
            }
        } else if frame.is_some() {
            "child"
        } else if self.status.terminal() {
            "finished"
        } else if changed.is_some() {
            "step"
        } else {
            "control"
        });
        if let Some(cause) = self
            .tripwire()
            .or_else(|| exec.and_then(|e| e.tripwire.as_ref()))
        {
            event["tripwire"] = cause.clone();
        }
        if let Some(reason) = self.stop_reason() {
            event["stopReason"] = json!(reason);
        }
        if sequence == 1
            && let Some(trigger) = &self.trigger
        {
            event["trigger"] = trigger.clone();
        }
        if let Some(id) = &changed {
            if let Some(attempt) = self.data.attempts.get(id) {
                event["time"] = attempt["time"].clone();
            }
            if let Some(at) = self.wake_at.get(id) {
                event["wakeAtMs"] = json!(at);
            }
            self.record_repetition(id, sequence, &mut event);
        }
        if sequence == 1
            && let Some(fork) = &self.fork
        {
            event["fork"] = fork.summary();
        }
        if let Some(rid) = frame
            && let Some(child) = self.batch.frames.get_mut(&rid)
        {
            let mut nested = child.event(sequence);
            nested["childRunId"] = json!(rid);
            nested["address"] = json!(child.batch.address);
            event["child"] = nested;
        }
        event
    }

    pub(super) async fn step_page(
        &self,
        host: &dyn Host,
        reader: &Origin,
        offset: usize,
        limit: usize,
    ) -> (Vec<Value>, bool) {
        // Finish the borrowed iterator before awaiting Task authorization.
        // Only the requested page and its continuation flag cross the await.
        let (page, more) = {
            let mut order = self
                .ids
                .iter()
                .enumerate()
                .flat_map(|(i, id)| {
                    let children = self
                        .blocks
                        .get(id)
                        .into_iter()
                        .flatten()
                        .flat_map(move |b| {
                            b.mapping
                                .iter()
                                .chain(std::iter::once(&b.id))
                                .map(move |child| (i, child, Some(id), Some(&b.id)))
                        });
                    std::iter::once((i, id, None, None)).chain(children)
                })
                .skip(offset);
            let page = order.by_ref().take(limit).collect::<Vec<_>>();
            (page, order.next().is_some())
        };
        let mut steps = Vec::with_capacity(page.len());
        for (i, id, parent, branch) in page {
            let done = if parent.is_some() {
                self.success(id)
            } else {
                i < self.outputs.len()
            };
            let current = parent.is_none() && i == self.outputs.len();
            let binding = self.bindings.get(id);
            let exec = self.executions.get(id);
            // Old snapshots prove completed outputs and the active binding.
            // They do not provide trustworthy timestamps or a Task outcome.
            let legacy = if done {
                Some(Status::Succeeded)
            } else if current && (self.accepted() || self.error.is_some()) {
                Some(if self.status.active() {
                    Status::Running
                } else {
                    self.status
                })
            } else {
                None
            };
            let status = exec.map(|e| e.status).or(legacy);
            let error = exec
                .and_then(|e| e.error.as_deref())
                .or_else(|| if current { self.error.as_deref() } else { None });
            let mut item = json!({
                "id":id,"stepId":id,"stepPath":id,
                "blockId":parent,"branchId":branch,"type":if self.blocks.contains_key(id){"parallel"}else if self.launches.iter().any(|l|l.step==*id){"agent"}else{"mapping"},
                "attemptNo":exec.map(|e|e.attempt_no).or_else(||legacy.map(|_|1)),
                "status":status.map(|s|json!(s)).unwrap_or_else(||json!("not_started")),
                "startedAt":exec.and_then(|e|e.started_at),"finishedAt":exec.and_then(|e|e.finished_at),
                "completed":done,"checkpoint":if parent.is_some(){exec.and_then(|e|e.checkpoint)}else{done.then_some((i+1) as i64)},
                "error":error.map(|code|json!({"code":code,"stepPath":id})),
            });
            if let Some(cause) = exec.and_then(|e| e.tripwire.as_ref()) {
                item["tripwire"] = cause.clone();
            }
            if let Some(attempt) = self.data.attempts.get(id) {
                item["time"] = attempt["time"].clone();
            }
            if let Some(at) = self.wake_at.get(id) {
                item["wakeAtMs"] = json!(at);
            }
            item["beforeCheckpointId"] = json!(i);
            if done && parent.is_none() {
                item["checkpointId"] = json!(i + 1);
            }
            if let Some(origin) = self.inherited_from(id) {
                item["inheritedFrom"] = origin;
            }
            if let Some(wait) = exec.filter(|e| e.suspension_id.is_some() || e.resolution.is_some())
            {
                item["suspensionId"] = json!(wait.suspension_id);
                item["resolution"] = json!(wait.resolution);
            }
            if let Some(program) = exec.and_then(|e| e.program.as_ref()) {
                item["program"] = program.clone();
            }
            if let Some(kind) = self.kinds.get(id) {
                item["type"] = json!(kind);
            }
            if self.loops.contains(id) {
                item["bodyType"] = item["type"].clone();
                item["type"] = json!("loop");
            }
            if let Some(p) = self.repetitions.get(id) {
                item["repetition"] = p.view(id);
                if self.pending_next(id) {
                    item["status"] = json!("queued");
                    item["finishedAt"] = Value::Null;
                    item["error"] = Value::Null;
                }
            }
            if let Some(skipped) = self.decisions.get(id) {
                item["skippedStepIds"] = json!(skipped);
            }
            if let Some(branch) = branch
                && self.skipped(branch)
            {
                item["status"] = json!("skipped");
            }
            if self.skipped(id) {
                item["status"] = json!("skipped");
            }
            if let Some(details) = self.diagnostics.get(id) {
                item["diagnostic"] = details.clone();
            }
            if let Some(b) = binding {
                // Links and Task metadata are protected separately. Revocation
                // must leave the workflow's own progress available.
                if host
                    .authorize_binding(reader, b, "workflow_run_get")
                    .await
                    .is_ok()
                {
                    item["binding"] = json!(b);
                    item["taskId"] = json!(b.task);
                    item["taskRunId"] = json!(b.run);
                    item["taskStatus"] = json!(exec.and_then(|e| e.task_status));
                    if let Some(e) = exec
                        && !e.invalid_fields.is_empty()
                        && error.is_some()
                    {
                        item["error"]["fields"] = json!(e.invalid_fields);
                    }
                } else {
                    item["bindingRestricted"] = json!(true);
                }
            }
            item["durationMs"] = json!(
                item["finishedAt"]
                    .as_u64()
                    .zip(item["startedAt"].as_u64())
                    .map(|(end, start)| end.saturating_sub(start))
            );
            item["inputAvailable"] = json!(self.step_inputs.contains_key(id));
            item["outputAvailable"] =
                json!(self.result(id).is_ok_and(|v| v.is_some()) && !self.skipped(id));
            steps.push(item);
        }
        (steps, more)
    }
}
