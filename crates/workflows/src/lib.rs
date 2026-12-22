//! Headless Workflows. The Gateway supplies authenticated ports; this crate
//! owns the graph, command protocol, run lifecycle and recovery.
mod transfer;
mod triggers;
pub use triggers::{accept_webhook, webhook_binding};
mod batch;
mod bundle;
mod context;
mod contract;
pub use context::DecisionCall;
mod execution;
mod fork;
mod graph;
mod history;
mod journal;
mod usage;
pub use usage::UsageScope;
mod stream;
pub use stream::LiveStream;
mod predicate;
mod program;
mod repeat;
use pioneer_tools::ProgramTool;
pub use program::{CodeInvocation, Invocation};
mod issue;
mod script;
pub use issue::Issue;
pub use service::WorkflowService;
pub use service::workflow_snapshot;
mod service;
pub mod task;
mod tools;
mod wait;
mod worker;
use anyhow::Result;
use async_trait::async_trait;
pub use graph::parse_json;
use std::collections::{BTreeMap, BTreeSet};
mod schema;
mod suspension;
mod syntax;
use graph::{Op, Plan};
use pioneer_crud::{WorkflowRecord as Record, WorkflowScope as Scope};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
pub use suspension::{Questionnaire, respond_to_questionnaire};
pub use tools::{Handler, public_failure, specs};
pub use worker::{LaunchDenied, Observation, Worker};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Origin {
    pub thread: String,
    /// Only the agent adapter requires a turn. A user session is authenticated by its host.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Binding {
    pub task: String,
    pub run: Option<String>,
}

/// A ticket contains server-resolved launch data, never conversation content
/// or credentials. It is private to the run and never serialized to a tool.
#[async_trait]
pub trait Host: Send + Sync {
    async fn workflow_usage(&self, _scope: &Scope, _query: UsageScope) -> Result<Value> {
        Ok(json!({"coverage":"missing","totalTokens":null,"costs":[]}))
    }
    fn live_stream(&self) -> Option<std::sync::Arc<LiveStream>> {
        None
    }
    async fn check_trigger(
        &self,
        _scope: &Scope,
        _authority: &Value,
        _read: bool,
        _sources: Option<&pioneer_protocol::TaskDependencyTriggerPolicy>,
    ) -> Result<bool> {
        Ok(false)
    }
    async fn webhook_endpoint(
        &self,
        _id: &str,
        _key: &str,
        _create: bool,
    ) -> Result<(String, String)> {
        anyhow::bail!("webhook_unavailable")
    }
    async fn decision_models(&self, _origin: &Origin, _provider: &str) -> Result<Value> {
        Ok(json!([]))
    }
    async fn decision_profile(
        &self,
        _origin: &Origin,
        _authority: Option<&Value>,
        _config: &Value,
    ) -> Result<Value> {
        anyhow::bail!("decision_unavailable")
    }
    async fn decide(&self, _call: DecisionCall) -> Result<Value> {
        anyhow::bail!("decision_unavailable")
    }
    async fn catalog(&self, _origin: &Origin) -> Result<Vec<ProgramTool>> {
        Ok(vec![])
    }
    async fn secret_names(&self, _origin: &Origin) -> Result<BTreeSet<String>> {
        Ok(Default::default())
    }
    async fn program_authority(&self, _origin: &Origin) -> Result<Value> {
        Ok(Value::Null)
    }
    fn code_available(&self) -> bool {
        false
    }
    fn code_image(&self, _language: &str) -> Option<String> {
        None
    }
    async fn execute_code(&self, _call: CodeInvocation) -> Result<Value> {
        anyhow::bail!("code_unavailable")
    }
    async fn applied_patch(&self, _origin: &Origin, _call_id: &str) -> Result<Option<Value>> {
        Ok(None)
    }
    async fn pin_patch(
        &self,
        _scope: &Scope,
        _origin: &Origin,
        _authority: &Value,
        _patch: &str,
    ) -> Result<String> {
        anyhow::bail!("access_denied")
    }
    async fn invoke(&self, _call: Invocation) -> Result<Value> {
        anyhow::bail!("access_denied")
    }
    async fn authorize(&self, origin: &Origin, operation: &str) -> Result<Scope>;
    /// Restrict the role catalog without changing the meaning of saved documents.
    fn role_available(&self, _role: &str) -> bool {
        true
    }
    async fn artifact(&self, origin: &Origin, id: &str, version: &str) -> Result<Vec<u8>>;

    async fn verify_artifact(&self, origin: &Origin, id: &str, version: &str) -> Result<()> {
        self.artifact(origin, id, version).await.map(drop)
    }
    async fn prepare(
        &self,
        origin: &Origin,
        agent: &str,
        step: &str,
        schema: Value,
        launch: Option<&pioneer_protocol::AgentToolLaunchSelection>,
        nonce: &str,
    ) -> Result<(Value, Option<pioneer_crud::AgentCommitInput>)>;
    // The ticket pins the executor. The nonce identifies exactly one
    // invocation for dispatch recovery, including retries of the same step.
    async fn launch(
        &self,
        scope: &Scope,
        ticket: &Value,
        prompt: &str,
        nonce: &str,
    ) -> Result<Binding>;
    async fn observe(
        &self,
        store: &pioneer_crud::CrudStore,
        scope: &Scope,
        origin: &Origin,
        binding: &Binding,
    ) -> Result<Observation> {
        worker::observe(store, scope, origin, binding).await
    }
    async fn cancel(&self, scope: &Scope, binding: &Binding) -> Result<()>;
    async fn authorize_binding(
        &self,
        origin: &Origin,
        binding: &Binding,
        operation: &str,
    ) -> Result<()>;
    async fn publish_questions(
        &self,
        _origin: &Origin,
        _scope: &Scope,
        _run_id: &str,
        _authority: &Value,
        _form: Questionnaire,
    ) -> Result<()> {
        Ok(())
    }
    async fn publish(
        &self,
        origin: &Origin,
        workspace: &str,
        id: &str,
        card: Value,
        initial: bool,
    ) -> Result<()>;
}

fn hash(parts: &[&str]) -> String {
    let mut sha = Sha256::new();
    for p in parts {
        sha.update((p.len() as u64).to_be_bytes());
        sha.update(p.as_bytes());
    }
    hex::encode(sha.finalize())
}

#[derive(Serialize, Deserialize)]
struct Head {
    origin: Origin,
    key: String,
    title: String,
    archived: bool,
    agents: usize,
    digest: String,
}
impl Head {
    fn view(&self, row: &Record) -> Value {
        json!({"kind":"workflow","workflowId":row.id,"revision":row.version,
            "key":self.key,"title":self.title,"archived":self.archived,
            "agentCount":self.agents,"hash":self.digest,
            "availableActions":if self.archived{vec!["get","update"]}else{vec!["get","update","run"]}})
    }
}

#[derive(Clone, Copy, Serialize, Deserialize, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Status {
    Queued,
    Running,
    Suspended,
    Pausing,
    Paused,
    Cancelling,
    Cancelled,
    Declined,
    Failed,
    Tripwire,
    Succeeded,
    Blocked,
    TimedOut,
}
impl Status {
    fn active(self) -> bool {
        matches!(
            self,
            Self::Queued | Self::Running | Self::Pausing | Self::Cancelling
        )
    }
    fn terminal(self) -> bool {
        matches!(
            self,
            Self::Cancelled
                | Self::Declined
                | Self::Failed
                | Self::Tripwire
                | Self::Succeeded
                | Self::TimedOut
        )
    }
}
#[derive(Clone, Serialize, Deserialize)]
struct Launch {
    step: String,
    nonce: String,
    ticket: Value,
}
#[derive(Clone, Serialize, Deserialize)]
struct Branch {
    id: String,
    mapping: Option<String>,
}
#[derive(Clone, Serialize, Deserialize)]
struct Run {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    resource_id: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    step_inputs: BTreeMap<String, execution::SavedInput>,
    #[serde(default)]
    per_step: bool,
    #[serde(default)]
    step_boundary: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    early_exit: Option<String>,
    #[serde(default)]
    data: context::RunData,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    wake_at: BTreeMap<String, u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    trigger: Option<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    trigger_path: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    emitted: Option<Status>,
    #[serde(default, skip_serializing_if = "batch::State::empty")]
    batch: batch::State,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    repetitions: BTreeMap<String, repeat::Progress>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    fork: Option<fork::Fork>,
    #[serde(default)]
    waits: Vec<suspension::Suspension>,
    #[serde(default)]
    closed_forms: BTreeSet<String>,
    // Outbox until the pending request and both timeline rows are committed.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    message_answers: BTreeMap<String, Value>,
    // Set before the first task starts. A live delta can be the source of a
    // future report, even before that report has a suspension ID.
    #[serde(default)]
    message_workflow: bool,
    #[serde(default)]
    authority: Value,
    #[serde(default)]
    programs: BTreeSet<String>,
    #[serde(default)]
    kinds: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    loops: BTreeSet<String>,
    #[serde(default)]
    decisions: BTreeMap<String, BTreeSet<String>>,
    #[serde(default)]
    diagnostics: BTreeMap<String, Value>,
    #[serde(default)]
    blocks: BTreeMap<String, Vec<Branch>>,
    // Only unjoined results and local mappings need separate storage.
    #[serde(default)]
    partial: BTreeMap<String, Value>,
    #[serde(default)]
    sending: Option<String>,
    #[serde(default)]
    cancellations: BTreeSet<String>,
    #[serde(default)]
    wrapped: bool,
    #[serde(default)]
    blocked_bindings: BTreeSet<String>,
    #[serde(default)]
    cancel_requested: bool,
    #[serde(default)]
    blocked_from: Option<Status>,
    revision: i64,
    origin: Origin,
    title: String,
    status: Status,
    input: Value,
    launches: Vec<Launch>,
    // Append once in plan order. The output count is the checkpoint boundary.
    outputs: Vec<Value>,
    ids: Vec<String>,
    bindings: std::collections::BTreeMap<String, Binding>,
    dispatching: bool,
    // Preserve a concurrent pause or cancellation when Task publication was
    // ambiguous. Never treat a missing response as permission to re-dispatch.
    #[serde(default)]
    reconcile_to: Option<Status>,
    cancel_sent: bool,
    error: Option<String>,
    reason: Option<String>,
    #[serde(default)]
    events: Vec<Value>,
    #[serde(default)]
    executions: std::collections::BTreeMap<String, execution::Execution>,
    #[serde(skip)]
    changed_step: Option<String>,
    #[serde(skip)]
    published: Option<Value>,
}
impl Run {
    fn current(&self) -> Option<&str> {
        self.ids.get(self.outputs.len()).map(String::as_str)
    }

    fn dispatch_id(&self) -> Option<&str> {
        if self.dispatching {
            self.sending.as_deref().or_else(|| self.current())
        } else {
            None
        }
    }
    fn branches(&self) -> Option<&[Branch]> {
        self.blocks.get(self.current()?).map(Vec::as_slice)
    }
    fn open_bindings(&self) -> impl Iterator<Item = (&str, &Binding)> {
        let children = self.branches().into_iter().flatten().map(|b| b.id.as_str());
        self.current().into_iter().chain(children).filter_map(|id| {
            let binding = self.bindings.get(id)?;
            (!self.finished(id)).then_some((id, binding))
        })
    }
    fn active_ids(&self) -> Vec<&str> {
        self.open_bindings()
            .map(|(id, _)| id)
            .chain(self.programs.iter().map(String::as_str))
            .chain(self.wake_at.keys().map(String::as_str))
            .chain(self.dispatch_id())
            .chain(
                self.batch
                    .groups
                    .iter()
                    .filter(|(_, g)| !g.joined)
                    .map(|(id, _)| id.as_str()),
            )
            .collect()
    }
    fn accepted(&self) -> bool {
        self.batch.in_flight() || self.locally_accepted()
    }
    fn locally_accepted(&self) -> bool {
        !self.programs.is_empty() || self.dispatching || self.open_bindings().next().is_some()
    }
    fn result(&self, id: &str) -> Result<Option<&Value>> {
        if let Some(v) = self.partial.get(id) {
            return Ok(Some(v));
        }
        for (i, key) in self.ids.iter().enumerate() {
            if key == id {
                return Ok(self.outputs.get(i));
            }
            if let Some(children) = self.blocks.get(key) {
                for branch in children {
                    if branch.id == id {
                        return Ok(self.outputs.get(i).and_then(|out| out.get(id)));
                    }
                    if branch.mapping.as_deref() == Some(id) {
                        return Ok(None);
                    }
                }
            }
        }
        anyhow::bail!("unknown_step")
    }
    fn skipped(&self, id: &str) -> bool {
        self.decisions.values().any(|ids| ids.contains(id))
    }
    fn block_view(&self) -> Option<Value> {
        let branches = self.branches()?;
        Some(
            json!({"id":self.current(),"total":branches.len(),"skipped":branches.iter().filter(|b|self.skipped(&b.id)).count(),"completed":branches.iter().filter(|b|self.success(&b.id)).count()}),
        )
    }
    fn stop_reason(&self) -> Option<&str> {
        self.error
            .as_deref()
            .or(self.early_exit.as_deref())
            .or(match self.status {
                Status::Paused if self.step_boundary => Some("per_step"),
                Status::Paused => Some("operator_pause"),
                Status::Declined => Some("declined"),
                Status::Cancelled => Some("cancelled_by_request"),
                _ => None,
            })
    }
    fn view(&self, row: &Record) -> Value {
        let mut actions = vec!["get", "result", "fork"];
        use Status::*;
        match self.status {
            Suspended => actions.extend(["pause", "cancel"]),
            Queued | Running => actions.extend(["wait", "pause", "cancel"]),
            Pausing => actions.extend(["wait", "cancel"]),
            Paused => actions.extend(["resume", "cancel"]),
            Cancelling => actions.push("wait"),
            Blocked if !self.cancel_requested && self.reconcile_to != Some(Cancelling) => {
                actions.push("cancel")
            }
            _ => {}
        }
        if !actions.contains(&"resume")
            && self.can_answer()
            && self.all_runs().any(|r| {
                r.waits
                    .iter()
                    .any(|w| w.pending() && !w.approval() && !w.message())
            })
        {
            actions.push("resume");
        }
        let mut work = self
            .launches
            .iter()
            .filter(|t| self.kinds.is_empty() || self.kinds.contains_key(&t.step))
            .map(|t| t.step.as_str())
            .collect::<BTreeSet<_>>();
        work.extend(
            self.kinds
                .iter()
                .filter(|(_, kind)| {
                    matches!(
                        kind.as_str(),
                        "agent"
                            | "classifier"
                            | "state"
                            | "input"
                            | "code"
                            | "tool"
                            | "workflow"
                            | "foreach"
                            | "sleep"
                            | "bail"
                            | "tripwire"
                            | "sleepUntil"
                    )
                })
                .map(|(id, _)| id.as_str()),
        );
        let completed = work
            .iter()
            .copied()
            .filter(|&id| {
                self.success(id)
                    || self.skipped(id)
                    || (!self.executions.contains_key(id)
                        && self.ids.iter().take(self.outputs.len()).any(|s| s == id))
            })
            .count();
        let stop_reason = self.stop_reason();
        let mut view = json!({"kind":"run","runId":row.id,"createdAt":history::created_at(&row.id),"resourceId":self.resource_id,"checkpointId":self.outputs.len(),"workflowId":row.workflow_id,"revision":self.revision,
               "title":self.title,"status":self.status,"sequence":row.version,
               "stepId":if self.status.terminal(){None}else{self.current()},
               "errorStepPath":self.failure_path(),
               "stopReason":stop_reason,"perStep":self.per_step,
               "pauseRequested":!self.cancel_requested && (self.status==Pausing || self.reconcile_to==Some(Pausing)||self.blocked_from==Some(Pausing)),
               "completed":if work.is_empty(){self.outputs.len()}else{completed},
               "total":if work.is_empty(){self.ids.len()}else{work.len()},
               "suspensions":self.wait_views(),
               "parallel":self.block_view(),"activeStepIds":self.active_ids(),
               "error":self.error,"cancelRequested":self.cancel_requested || self.status==Cancelling || self.reconcile_to==Some(Cancelling),
               "availableActions":actions});
        if let Some(cause) = self.tripwire() {
            view["tripwire"] = cause.clone();
        }
        self.batch.project(&mut view, &self.batch);
        if let Some(trigger) = &self.trigger {
            view["trigger"] = trigger.clone();
        }
        if !self.status.terminal() {
            if let Some(at) = self
                .all_runs()
                .filter(|r| !r.status.terminal())
                .flat_map(|r| r.wake_at.values())
                .min()
            {
                view["wakeAtMs"] = json!(at);
            }
        }
        if !self.repetitions.is_empty() {
            view["repetitions"] =
                Value::Array(self.repetitions.iter().map(|(id, p)| p.view(id)).collect());
        }
        if let Some(fork) = &self.fork {
            view["fork"] = fork.summary();
        }
        view
    }
    fn control(&mut self, name: &str, reason: Option<String>) -> Result<()> {
        use Status::*;
        self.step_boundary = false;
        self.status = match (name, self.status) {
            ("workflow_run_pause", Queued | Running | Suspended) => {
                if self.accepted()
                    || self.error.is_some()
                    || self.branches().is_some_and(|bs| {
                        bs.iter()
                            .all(|b| self.success(&b.id) || self.skipped(&b.id))
                    })
                {
                    Pausing
                } else {
                    Paused
                }
            }
            ("workflow_run_resume", Paused)
                if self.branches().is_none()
                    && self.current().is_some_and(|id| self.waiting(id)) =>
            {
                Suspended
            }
            ("workflow_run_resume", Paused) => Running,
            ("workflow_run_cancel", s) if !s.terminal() && s != Cancelling => {
                self.reason = reason;
                self.cancel_requested = true;
                if self.reconcile_to.is_some() {
                    self.reconcile_to = Some(Cancelling);
                    Blocked
                } else if !self.blocked_bindings.is_empty() {
                    Blocked
                } else if self.accepted() {
                    self.cancel_sent = false;
                    Cancelling
                } else {
                    if self.branches().is_some() {
                        self.transition(Cancelled, Some("cancelled_by_request"));
                    }
                    self.error = None;
                    Cancelled
                }
            }
            _ => anyhow::bail!("invalid_transition"),
        };
        Ok(())
    }
    fn snapshot(
        &mut self,
        scope: &Scope,
        id: &str,
        wf: &str,
        sequence: i64,
    ) -> Result<(Record, Record)> {
        self.settle_forms(sequence);
        self.stop_repetitions();
        if self.status.terminal() {
            for (step, _) in std::mem::take(&mut self.wake_at) {
                if let Some(exec) = self.executions.get_mut(&step) {
                    exec.transition(Status::Cancelled, None);
                }
            }
        }
        let mut journal = self.event(sequence);
        journal["runId"] = json!(id);
        if self.emitted != Some(self.status)
            && (self.status.terminal() || self.status == Status::Blocked)
        {
            if !self.trigger_path.is_empty() {
                journal["via"] = json!(self.trigger_path);
            }
            journal["outcome"] = json!({"workflowId":wf,"revision":self.revision,"runId":id,"status":self.status,"sequence":sequence});
        }
        self.emitted = Some(self.status);
        let event = record(
            scope,
            "event",
            &format!("event_{id}_{sequence:020}"),
            id,
            sequence,
            journal.to_string(),
            false,
        );
        Ok((
            record(
                scope,
                "run",
                id,
                wf,
                sequence,
                self.stored_body()?,
                self.status.active()
                    || self.batch.blocked && !self.status.terminal()
                    || self.next_expiry().is_some()
                    || self.reconcile_to.is_some()
                    || (!self.blocked_bindings.is_empty() && self.accepted()),
            ),
            event,
        ))
    }
    fn clear_dispatch(&mut self) {
        self.dispatching = false;
        self.sending = None;
        if let Some(status) = self.reconcile_to.take() {
            if self.blocked_bindings.is_empty() {
                self.status = status;
            } else {
                self.blocked_from = Some(status);
                self.status = Status::Blocked;
            }
            self.error = None;
        }
    }

    fn bind(&mut self, id: &str, binding: Binding) {
        self.clear_dispatch();
        self.transition_at(id, Status::Running, None);
        self.bindings.insert(id.to_owned(), binding);
        if let Some((_, code)) = self.first_failure() {
            self.error = Some(code.to_owned());
        }
    }
    fn checkpoint(&mut self, v: Value) {
        self.transition(Status::Succeeded, None);
        self.outputs.push(v);
        self.status = if self.status == Status::Cancelling {
            Status::Cancelled
        } else if self.current().is_none() {
            Status::Succeeded
        } else if self.status == Status::Pausing || self.per_step {
            self.step_boundary = self.status != Status::Pausing;
            Status::Paused
        } else {
            Status::Running
        };
    }
}

fn revision_key(id: &str, revision: i64) -> String {
    format!("rev_{id}_{revision}")
}
fn record(
    scope: &Scope,
    kind: &str,
    id: &str,
    wf: &str,
    version: i64,
    body: String,
    active: bool,
) -> Record {
    Record {
        id: id.into(),
        thread_id: scope.root.clone(),
        workspace_id: scope.workspace.clone(),
        principal_id: scope.owner.clone(),
        workflow_id: wf.into(),
        kind: kind.into(),
        version,
        body,
        active,
        pending_card: matches!(kind, "run" | "workflow"),
    }
}
impl Plan {
    async fn prepare(
        &self,
        host: &dyn Host,
        origin: &Origin,
        revision: i64,
        title: String,
        input: Value,
        actions: &mut Vec<pioneer_crud::AgentCommitInput>,
    ) -> Result<Run> {
        self.check_input(&input)?;
        self.prepare_run(host, origin, revision, title, input, actions, None)
            .await
    }

    // The publication can include independently reusable definitions. Prepare
    // only definitions reachable from this run, once per immutable revision.
    fn invoked_slots(&self, fork: Option<&fork::Fork>) -> BTreeSet<String> {
        let mut todo = self
            .leaves()
            .filter(|s| !fork.is_some_and(|f| f.inherits(&s.id)))
            .filter_map(|s| match &s.executable().op {
                Op::Workflow(pin) => Some(pin.slot()),
                _ => None,
            })
            .collect::<Vec<_>>();
        let mut slots = BTreeSet::new();
        while let Some(slot) = todo.pop() {
            if slots.insert(slot.clone())
                && let Some(dep) = self.children.get(&slot)
            {
                todo.extend(dep.executables().filter_map(|s| match &s.op {
                    Op::Workflow(pin) => Some(pin.slot()),
                    _ => None,
                }));
            }
        }
        slots
    }

    // Forks validate the restored boundary and the actual target input before
    // admission. Never schedule a Task grant for a result being inherited.
    async fn prepare_run(
        &self,
        host: &dyn Host,
        origin: &Origin,
        revision: i64,
        title: String,
        input: Value,
        actions: &mut Vec<pioneer_crud::AgentCommitInput>,
        fork: Option<fork::Fork>,
    ) -> Result<Run> {
        let mut run = self
            .prepare_local(host, origin, revision, title, input, actions, fork)
            .await?;
        let needed = self.invoked_slots(run.fork.as_ref());
        for key in self.invoked_slots(None) {
            let dep = self
                .children
                .get(&key)
                .ok_or_else(|| anyhow::anyhow!("missing pinned definition"))?;
            let rev = key.rsplit_once('_').expect("revision slot").1.parse()?;
            let title = dep
                .doc
                .description
                .clone()
                .unwrap_or_else(|| dep.doc.id.clone());
            // Resolve inherited executors for compatibility checks only.
            let mut grants = Vec::new();
            let template = dep
                .prepare_local(host, origin, rev, title, Value::Null, &mut grants, None)
                .await?;
            if needed.contains(&key) {
                actions.extend(grants);
            }
            if needed.contains(&key) && run.authority.is_null() {
                run.authority = template.authority.clone();
            }
            run.message_workflow |= template.message_workflow;
            run.batch.templates.insert(key, template);
        }
        Ok(run)
    }
    async fn prepare_local(
        &self,
        host: &dyn Host,
        origin: &Origin,
        revision: i64,
        title: String,
        input: Value,
        actions: &mut Vec<pioneer_crud::AgentCommitInput>,
        fork: Option<fork::Fork>,
    ) -> Result<Run> {
        let mut launches = vec![];
        for outer in self.leaves() {
            let step = outer.executable();
            if let Op::Agent {
                agent,
                schema,
                launch,
                ..
            } = &step.op
            {
                let nonce = uuid::Uuid::new_v4().simple().to_string();
                let (ticket, action) = host
                    .prepare(
                        origin,
                        agent,
                        &step.id,
                        serde_json::to_value(schema)?,
                        launch.as_deref(),
                        &nonce,
                    )
                    .await
                    .map_err(|error| {
                        if launch.is_some() && error.is::<LaunchDenied>() {
                            return anyhow::Error::new(Issue::new(
                                "launch-unavailable",
                                format!("{}.launch", step.path),
                                "Check this step's identity, model and reasoning with workflow_start_options and workflow_identity_models_list.",
                            ).step(&step.id));
                        }
                        error
                    })?;
                if let Some(action) = action
                    && !fork.as_ref().is_some_and(|f| f.inherits(&outer.id))
                {
                    actions.push(action)
                }
                launches.push(Launch {
                    step: step.id.clone(),
                    nonce,
                    ticket,
                });
            }
        }
        let authority = if self.executables().any(|s| {
            matches!(
                s.op,
                Op::Input(_) | Op::Tool(_) | Op::Classifier(_) | Op::Code { .. }
            )
        }) {
            host.program_authority(origin).await?
        } else {
            Value::Null
        };
        let mut run = self.new_run(origin, revision, title, input, launches, authority, fork);
        run.resolve_decisions(host, self).await?;
        Ok(run)
    }
    fn new_run(
        &self,
        origin: &Origin,
        revision: i64,
        title: String,
        input: Value,
        launches: Vec<Launch>,
        authority: Value,
        fork: Option<fork::Fork>,
    ) -> Run {
        let blocks = self
            .steps
            .iter()
            .filter_map(|s| match &s.op {
                Op::Parallel(steps) => Some((
                    s.id.clone(),
                    steps
                        .iter()
                        .map(|child| Branch {
                            id: child.id.clone(),
                            mapping: child.local.as_ref().map(|m| m.id.clone()),
                        })
                        .collect(),
                )),
                _ => None,
            })
            .collect();
        Run {
            per_step: false,
            step_boundary: false,
            early_exit: None,
            data: context::RunData::new(&self.doc.id),
            wake_at: Default::default(),
            trigger: None,
            trigger_path: vec![],
            emitted: None,
            batch: Default::default(),
            repetitions: Default::default(),
            fork,
            waits: vec![],
            closed_forms: Default::default(),
            message_answers: Default::default(),
            message_workflow: self
                .executables()
                .any(|s| matches!(&s.op,Op::Input(p) if p.message())),
            authority,
            programs: Default::default(),
            decisions: Default::default(),
            resource_id: None,
            step_inputs: Default::default(),
            diagnostics: Default::default(),
            loops: self
                .leaves()
                .filter(|s| s.repeat.is_some())
                .map(|s| s.id.clone())
                .collect(),
            kinds: self
                .steps
                .iter()
                .chain(self.leaves())
                .map(|s| (s.id.clone(), s.kind().into()))
                .collect(),
            blocks,
            partial: BTreeMap::new(),
            sending: None,
            cancellations: BTreeSet::new(),
            wrapped: true,
            blocked_bindings: BTreeSet::new(),
            cancel_requested: false,
            blocked_from: None,
            origin: origin.clone(),
            revision,
            title,
            input,
            launches,
            status: Status::Queued,
            ids: self.steps.iter().map(|s| s.id.clone()).collect(),
            outputs: vec![],
            bindings: Default::default(),
            dispatching: false,
            reconcile_to: None,
            cancel_sent: false,
            error: None,
            reason: None,
            events: vec![],
            executions: Default::default(),
            changed_step: None,
            published: None,
        }
    }
}

#[cfg(test)]
mod tests;
