use super::*;
use anyhow::{Context, ensure};
use std::sync::{Arc, Mutex, OnceLock};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

pub(super) fn call_id(run: &str, step: &str) -> String {
    format!("workflow-{}", hash(&[run, step]))
}
// Keep legacy single-call approvals valid. Repeating steps bind the
// decision to one invocation even when all arguments are identical.
pub(super) fn approval_action(
    run: &str,
    revision: i64,
    step: &str,
    tool: &ProgramTool,
    arguments: &Value,
    invocation: &str,
) -> Value {
    let mut action = json!({"runId":run,"revision":revision,"stepPath":step,"toolId":tool.id,"version":tool.version,"arguments":arguments});
    if invocation != call_id(run, step) {
        action["callId"] = json!(invocation);
    }
    action
}

pub struct Invocation {
    pub scope: Scope,
    pub origin: Origin,
    pub authority: Value,
    pub run_id: String,
    pub revision: i64,
    pub step: String,
    pub call_id: String,
    pub attempt_no: u64,
    pub tool: ProgramTool,
    approval: Option<String>,
    pub arguments: Value,
    pub cancellation: CancellationToken,
}

impl Invocation {
    pub fn approved(&self) -> bool {
        let Some(proof) = &self.approval else {
            return false;
        };
        let action = approval_action(
            &self.run_id,
            self.revision,
            &self.step,
            &self.tool,
            &self.arguments,
            &self.call_id,
        );
        *proof == hash(&[&action.to_string()])
    }
}

pub(super) fn uses_tools(nodes: &Value) -> bool {
    nodes.as_array().is_some_and(|xs| {
        xs.iter()
            .any(|s| s["type"] == "tool" || s["step"]["type"] == "tool" || uses_tools(&s["steps"]))
    })
}
pub(super) const UNAVAILABLE: &str = "Workflow code requires a supported MicroSandbox host. On Mac, use Apple silicon and macOS 26 or later. Intel Macs are unsupported.";

pub struct CodeInvocation {
    pub run_id: String,
    pub step: String,
    pub iteration: u64,
    pub attempt_no: u64,
    pub scope: Scope,
    pub origin: Origin,
    pub authority: Value,
    pub language: String,
    pub source: String,
    pub secrets: BTreeSet<String>,
    pub input: Value,
    pub cancellation: CancellationToken,
}

impl Plan {
    pub(super) async fn preflight(&self, host: &dyn Host, origin: &Origin) -> Result<Value> {
        let mut uses = BTreeMap::<String, Vec<Value>>::new();
        let mut dynamic = vec![];
        for step in self
            .executables()
            .chain(self.children.values().flat_map(Plan::executables))
        {
            let Op::Code {
                language,
                source,
                secrets,
                ..
            } = &step.op
            else {
                continue;
            };
            let path = format!("{}.source", step.path);
            let references = script::references(language, source, &path, &step.id)?;
            for name in secrets {
                uses.entry(name.clone())
                    .or_default()
                    .push(json!({"stepId":step.id,"path":format!("{}.secrets",step.path)}));
            }
            for (name, line) in references {
                let at = json!({"stepId":step.id,"path":path,"line":line});
                if let Some(name) = name {
                    uses.entry(name).or_default().push(at)
                } else {
                    dynamic.push(at)
                }
            }
        }
        let mut available = vec![];
        let mut missing = vec![];
        let mut warnings = vec![];
        if !uses.is_empty() {
            match host.secret_names(origin).await {
                Ok(names) => {
                    for (name, places) in &uses {
                        if names.contains(name) {
                            available.push(name)
                        } else {
                            missing.push(name);
                            for at in places {
                                let mut at = at.clone();
                                at["code"] = json!("missing-secret");
                                at["reference"] = json!(name);
                                warnings.push(at)
                            }
                        }
                    }
                }
                Err(_) => warnings.push(json!({"code":"keystore-unavailable"})),
            }
        }
        for at in &dynamic {
            let mut at = at.clone();
            at["code"] = json!("dynamic-secret");
            warnings.push(at);
        }
        Ok(
            json!({"warnings":warnings,"secrets":{"available":available,"missing":missing,"dynamic":dynamic,"references":uses}}),
        )
    }
}
pub(super) fn report(out: &mut Value, analysis: Value) {
    if let Value::Object(map) = analysis {
        out.as_object_mut().unwrap().extend(map);
    }
}

#[derive(Clone)]
struct CallContext {
    invocation_id: String,
    attempt_no: u64,
    approval: Option<String>,
    host: Arc<dyn Host>,
    scope: Scope,
    origin: Origin,
    authority: Value,
    run_id: String,
    revision: i64,
    step: String,
    cancellation: CancellationToken,
}
#[derive(Debug)]
pub(super) struct CallFailure {
    pub id: String,
    pub tool: String,
    pub reason: &'static str,
}
impl std::fmt::Display for CallFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.reason)
    }
}
impl std::error::Error for CallFailure {}

impl CallContext {
    async fn call(&self, tool: ProgramTool, arguments: Value) -> Result<Value> {
        let call_id = self.invocation_id.clone();
        let tool_id = tool.id.clone();
        let fail = |reason| CallFailure {
            id: call_id.clone(),
            tool: tool_id.clone(),
            reason,
        };
        ensure!(!self.cancellation.is_cancelled(), "cancelled");
        schema::Schema(tool.input_schema.clone())
            .check(&arguments)
            .map_err(|_| fail("input_schema_failed"))?;
        let output = schema::Schema(tool.output_schema.clone());
        let result = self
            .host
            .invoke(Invocation {
                attempt_no: self.attempt_no,
                approval: self.approval.clone(),
                scope: self.scope.clone(),
                authority: self.authority.clone(),
                origin: self.origin.clone(),
                run_id: self.run_id.clone(),
                revision: self.revision,
                step: self.step.clone(),
                call_id: call_id.clone(),
                tool,
                arguments,
                cancellation: self.cancellation.clone(),
            })
            .await
            .map_err(|err| {
                use pioneer_tools::ToolError;
                let reason = match err.downcast_ref::<ToolError>() {
                    Some(ToolError::Rejected(_) | ToolError::NotVisible(_)) => "access_denied",
                    Some(ToolError::InvalidArguments(_)) => "invalid_tool_arguments",
                    Some(ToolError::Cancelled(_)) => "cancelled",
                    Some(ToolError::ExecutionFailed(reason))
                        if reason == "temporarily_unavailable" =>
                    {
                        "temporarily_unavailable"
                    }
                    Some(ToolError::ExecutionFailed(reason)) if reason == "quota_exhausted" => {
                        "quota_exhausted"
                    }
                    _ if err.is::<pioneer_crud::ExecutionAdmissionQuotaExhausted>() => {
                        "quota_exhausted"
                    }
                    _ => match err.to_string().as_str() {
                        "temporarily_unavailable" => "temporarily_unavailable",
                        "quota_exhausted" => "quota_exhausted",
                        "invalid_decision" => "invalid_decision",
                        "decision_failed" => "decision_failed",
                        "decision_unavailable" => "decision_unavailable",
                        "cancelled" => "cancelled",
                        "tool_changed" => "tool_changed",
                        "base_changed" => "base_changed",
                        "patch_failed" => "patch_failed",
                        "outcome_unknown" => "outcome_unknown",
                        "access_denied" | "binding_changed" => "access_denied",
                        _ => "tool_failed",
                    },
                };
                fail(reason)
            })?;
        output
            .check(&result)
            .map_err(|_| fail("output_schema_failed"))?;
        Ok(result)
    }
}

type JobKey = (String, String);
pub(super) struct Job {
    cancel: CancellationToken,
    handle: tokio::task::JoinHandle<()>,
    drain_on_cancel: bool,
    result: Arc<OnceLock<Result<Value>>>,
}
impl Drop for Job {
    fn drop(&mut self) {
        self.cancel.cancel();
        if !self.drain_on_cancel {
            self.handle.abort();
        }
    }
}
#[derive(Default)]
pub(super) struct Jobs {
    active: Mutex<BTreeMap<JobKey, Job>>,
    pub ready: Arc<Notify>,
}
struct Finished(Arc<Notify>, Arc<OnceLock<Result<Value>>>);
impl Drop for Finished {
    fn drop(&mut self) {
        self.1.get_or_init(|| Err(anyhow::anyhow!("worker_failed")));
        self.0.notify_one();
    }
}
impl Jobs {
    pub fn start(
        &self,
        host: Arc<dyn Host>,
        scope: &Scope,
        row: &Record,
        run: &Run,
        step: &graph::Step,
        input: Value,
        approval: Option<String>,
    ) {
        let cancel = CancellationToken::new();
        let iteration = run.repetitions.get(&step.id).map_or(1, |p| p.iteration);
        let ctx = CallContext {
            invocation_id: run.invocation_id(&row.id, &step.id),
            attempt_no: run.repetitions.get(&step.id).map_or(1, |p| p.attempt),
            approval,
            host,
            scope: scope.clone(),
            origin: run.origin.clone(),
            authority: run.authority.clone(),
            run_id: row.id.clone(),
            revision: run.revision,
            step: step.id.clone(),
            cancellation: cancel.clone(),
        };
        let decision = if let Op::Classifier(config) = &step.op {
            let active = &run.data.attempts[&step.id];
            Some((
                config.clone(),
                run.data.profiles[&step.id].clone(),
                json!({
                    "workflowId":row.workflow_id,"revision":run.revision,"runId":row.id,
                    "rootRunId":run.data.base["run"]["rootRunId"],"stepPath":active["step"]["path"],"attempt":ctx.attempt_no,
                    "iteration":active["step"]["iteration"],"itemIndex":active["step"]["itemIndex"],
                    "classifierId":config["classifierId"],"classifierRevision":config["revision"],
                    "invocation":ctx.invocation_id
                }),
            ))
        } else {
            None
        };
        let code = match &step.op {
            Op::Code {
                language,
                source,
                secrets,
                output,
                ..
            } => Some((
                language.clone(),
                source.clone(),
                secrets.clone(),
                output.clone(),
            )),
            _ => None,
        };
        let direct = match &step.op {
            Op::Tool(t) => Some(t.clone()),
            _ => None,
        };
        let result = Arc::new(OnceLock::new());
        let done = Finished(self.ready.clone(), result.clone());
        let drain_on_cancel = decision.is_some()
            || code.is_some()
            || direct.as_ref().is_some_and(|t| t.id == "apply_patch");
        let handle = tokio::spawn(async move {
            let outcome = async {
                if let Some((config, profile, coordinates)) = decision {
                    let request = pioneer_provider::DecisionRequest {
                        native: serde_json::from_value(profile["nativeProtocol"].clone())
                            .context("decision_unavailable")?,
                        model: profile["model"]
                            .as_str()
                            .context("decision_unavailable")?
                            .to_owned(),
                        input,
                        questions: config["questions"].clone(),
                        temperature: config["options"]["temperature"].as_f64().map(|x| x as f32),
                        max_tokens: config["options"]["maxTokens"].as_u64().map(|x| x as u32),
                    };
                    let result = ctx
                        .host
                        .decide(DecisionCall {
                            scope: ctx.scope,
                            origin: ctx.origin,
                            authority: ctx.authority,
                            profile,
                            request,
                            coordinates,
                            cancellation: ctx.cancellation,
                        })
                        .await?;
                    pioneer_provider::decision::validate_answers(
                        &config["questions"],
                        &result["answers"],
                    )
                    .map_err(|_| anyhow::anyhow!("invalid_decision"))?;
                    return Ok(result);
                }
                if let Some(t) = direct {
                    return ctx.call(t, input).await;
                }
                let (language, source, declared, output) = code.context("missing_code")?;
                let secrets = declared
                    .into_iter()
                    .chain(
                        script::references(&language, &source, "source", &ctx.step)?
                            .into_iter()
                            .filter_map(|(name, _)| name),
                    )
                    .collect();
                let data = ctx
                    .host
                    .execute_code(CodeInvocation {
                        run_id: ctx.run_id,
                        step: ctx.step,
                        iteration,
                        attempt_no: ctx.attempt_no,
                        scope: ctx.scope,
                        origin: ctx.origin,
                        authority: ctx.authority,
                        language,
                        source,
                        secrets,
                        input,
                        cancellation: ctx.cancellation,
                    })
                    .await?;
                output.check(&data)?;
                Ok(data)
            }
            .await;
            let _ = done.1.set(outcome);
            drop(done);
        });
        self.active.lock().unwrap().insert(
            (row.id.clone(), step.id.clone()),
            Job {
                handle,
                drain_on_cancel,
                cancel,
                result,
            },
        );
    }
    pub fn outcome(
        &self,
        row: &Record,
        id: &str,
        cancel: bool,
    ) -> Option<Arc<OnceLock<Result<Value>>>> {
        let key = (row.id.clone(), id.to_string());
        let jobs = self.active.lock().unwrap();
        let Some(job) = jobs.get(&key) else {
            return Some(Arc::new(OnceLock::from(Err(anyhow::anyhow!(
                "outcome_unknown"
            )))));
        };
        if cancel {
            job.cancel.cancel();
            if !job.drain_on_cancel {
                job.handle.abort();
            }
        }
        job.result.get().map(|_| job.result.clone())
    }
    pub fn clear(&self, row: &Record, id: &str) {
        self.active
            .lock()
            .unwrap()
            .remove(&(row.id.clone(), id.to_string()));
    }
}
