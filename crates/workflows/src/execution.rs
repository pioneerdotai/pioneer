//! Each step path has one attempt. Execution facts belong to the run, so a
//! truncated event window or a later edit cannot erase an earlier outcome.
use super::*;
use pioneer_protocol::TaskRunStatus;

pub(super) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Execution {
    attempt_no: u32,
    status: Status,
    started_at: Option<u64>,
    finished_at: Option<u64>,
    error: Option<String>,
    task_status: Option<TaskRunStatus>,
    invalid_fields: Vec<String>,
}

impl Execution {
    fn new(started_at: Option<u64>) -> Self {
        Self {
            attempt_no: 1,
            status: Status::Running,
            started_at,
            finished_at: None,
            error: None,
            task_status: None,
            invalid_fields: Vec::new(),
        }
    }

    fn transition(&mut self, status: Status, error: Option<&str>) {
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
        let already_started = self.accepted();
        self.executions
            .entry(id.to_owned())
            .or_insert_with(|| Execution::new((!already_started).then(now_ms)));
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
            // A pre-upgrade in-flight execution might have no recorded start.
            self.executions
                .entry(id.clone())
                .or_insert_with(|| Execution::new(None))
                .transition(status, error);
            self.changed_step = Some(id);
        }
    }

    pub(super) fn failure_path(&self) -> Option<&str> {
        self.error.as_ref()?;
        self.ids
            .iter()
            .rev()
            .find(|id| self.executions.get(*id).is_some_and(|e| e.error.is_some()))
            .map(String::as_str)
            .or_else(|| self.current())
    }

    pub(super) fn push_event(&mut self, sequence: i64) {
        let changed = self.changed_step.take();
        let path = changed.as_deref().or_else(|| {
            self.current()
                .filter(|id| self.executions.contains_key(*id))
        });
        let exec = path.and_then(|id| self.executions.get(id));
        let event = json!({"sequence":sequence,"status":self.status,"stepId":if self.status.terminal(){None}else{self.current()},
            "stepPath":path,"attemptNo":exec.map(|e|e.attempt_no),"stepStatus":exec.map(|e|e.status),
            "timestamp":now_ms(),"completedSteps":self.outputs.len(),"error":self.error,
            "taskAccepted":path.is_some_and(|id|self.bindings.contains_key(id))});
        self.events.push(event);
        if self.events.len() > 128 {
            self.events.remove(0);
        }
    }

    pub(super) async fn step_views(&self, host: &dyn Host, reader: &Origin) -> Vec<Value> {
        let mut steps = Vec::with_capacity(self.ids.len());
        for (i, id) in self.ids.iter().enumerate() {
            let done = i < self.outputs.len();
            let current = i == self.outputs.len();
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
                "type":if self.launches.iter().any(|l|l.step==*id){"agent"}else{"mapping"},
                "attemptNo":exec.map(|e|e.attempt_no).or_else(||legacy.map(|_|1)),
                "status":status.map(|s|json!(s)).unwrap_or_else(||json!("not_started")),
                "startedAt":exec.and_then(|e|e.started_at),"finishedAt":exec.and_then(|e|e.finished_at),
                "completed":done,"checkpoint":done.then_some(i+1),
                "error":error.map(|code|json!({"code":code,"stepPath":id})),
            });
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
            steps.push(item);
        }
        steps
    }
}
