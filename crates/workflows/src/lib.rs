//! Headless Workflows. The Gateway supplies authenticated ports; this crate
//! owns the graph, command protocol, run lifecycle and recovery.
mod contract;
mod execution;
mod graph;
mod issue;
pub use issue::Issue;
pub use service::WorkflowService;
mod service;
pub mod task;
mod tools;
mod wait;
mod worker;
use anyhow::Result;
use async_trait::async_trait;
pub use graph::{MAX_DEFINITION, parse_json};
use graph::{Op, Plan};
use pioneer_crud::{WorkflowRecord as Record, WorkflowScope as Scope};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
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
    async fn authorize(&self, origin: &Origin, operation: &str) -> Result<Scope>;
    /// Restrict the role catalog without changing the meaning of saved documents.
    fn role_available(&self, _role: &str) -> bool {
        true
    }
    async fn artifact(&self, origin: &Origin, id: &str, version: &str) -> Result<Vec<u8>>;
    async fn prepare(
        &self,
        origin: &Origin,
        agent: &str,
        step: &str,
        schema: Value,
        launch: Option<&pioneer_protocol::AgentToolLaunchSelection>,
        nonce: &str,
    ) -> Result<(Value, Option<pioneer_crud::AgentCommitInput>)>;
    async fn launch(&self, scope: &Scope, ticket: &Value, prompt: &str) -> Result<Binding>;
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
    Pausing,
    Paused,
    Cancelling,
    Cancelled,
    Failed,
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
            Self::Cancelled | Self::Failed | Self::Succeeded | Self::TimedOut
        )
    }
}
#[derive(Serialize, Deserialize)]
struct Launch {
    step: String,
    nonce: String,
    ticket: Value,
}
#[derive(Serialize, Deserialize)]
struct Run {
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
}
impl Run {
    fn current(&self) -> Option<&str> {
        self.ids.get(self.outputs.len()).map(String::as_str)
    }
    fn binding(&self) -> Option<&Binding> {
        self.current().and_then(|id| self.bindings.get(id))
    }
    fn accepted(&self) -> bool {
        self.dispatching || self.binding().is_some()
    }
    fn view(&self, row: &Record) -> Value {
        let mut actions = vec!["get", "result"];
        use Status::*;
        match self.status {
            Queued | Running => actions.extend(["wait", "pause", "cancel"]),
            Pausing => actions.extend(["wait", "cancel"]),
            Paused => actions.extend(["resume", "cancel"]),
            Cancelling => actions.push("wait"),
            Blocked if self.reconcile_to != Some(Cancelling) => actions.push("cancel"),
            _ => {}
        }
        let completed = self
            .launches
            .iter()
            .filter(|t| self.ids[..self.outputs.len()].contains(&t.step))
            .count();
        json!({"kind":"run","runId":row.id,"workflowId":row.workflow_id,"revision":self.revision,
               "title":self.title,"status":self.status,"sequence":row.version,
               "stepId":if self.status.terminal(){None}else{self.current()},
               "errorStepPath":self.failure_path(),
               "stopReason":self.error.as_deref().or((self.status==Cancelled).then_some("cancelled_by_request")),
               "pauseRequested":self.status==Pausing || self.reconcile_to==Some(Pausing),
               "completed":completed,"total":self.launches.len(),
               "error":self.error,"cancelRequested":self.status==Cancelling || self.reconcile_to==Some(Cancelling),
               "availableActions":actions})
    }
    fn control(&mut self, name: &str, reason: Option<String>) -> Result<()> {
        use Status::*;
        self.status = match (name, self.status) {
            ("workflow_run_pause", Queued | Running) => {
                if self.accepted() {
                    Pausing
                } else {
                    Paused
                }
            }
            ("workflow_run_resume", Paused) => Running,
            ("workflow_run_cancel", s) if !s.terminal() && s != Cancelling => {
                self.reason = reason;
                if self.reconcile_to.is_some() {
                    self.reconcile_to = Some(Cancelling);
                    Blocked
                } else if self.accepted() {
                    self.cancel_sent = false;
                    Cancelling
                } else {
                    Cancelled
                }
            }
            _ => anyhow::bail!("invalid_transition"),
        };
        Ok(())
    }
    fn snapshot(&mut self, scope: &Scope, id: &str, wf: &str, sequence: i64) -> Result<Record> {
        self.push_event(sequence);
        Ok(record(
            scope,
            "run",
            id,
            wf,
            sequence,
            serde_json::to_string(self)?,
            self.status.active() || self.reconcile_to.is_some(),
        ))
    }
    fn bind(&mut self, id: &str, binding: Binding) {
        self.dispatching = false;
        if let Some(status) = self.reconcile_to.take() {
            self.status = status;
            self.error = None;
        }
        self.transition(Status::Running, None);
        self.bindings.insert(id.to_owned(), binding);
    }
    fn checkpoint(&mut self, v: Value) {
        self.transition(Status::Succeeded, None);
        self.outputs.push(v);
        self.status = if self.status == Status::Cancelling {
            Status::Cancelled
        } else if self.current().is_none() {
            Status::Succeeded
        } else if self.status == Status::Pausing {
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
        self.doc.input_schema.check(&input)?;
        let mut launches = vec![];
        for (index, step) in self.steps.iter().enumerate() {
            if let Op::Agent {
                agent,
                schema,
                launch,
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
                                format!("graph.{index}.launch"),
                                "Check this step's identity, model and reasoning with workflow_start_options and workflow_identity_models_list.",
                            ).step(&step.id));
                        }
                        error
                    })?;
                if let Some(action) = action {
                    actions.push(action)
                }
                launches.push(Launch {
                    step: step.id.clone(),
                    nonce,
                    ticket,
                });
            }
        }
        Ok(Run {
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
        })
    }
}

#[cfg(test)]
mod tests;
