//! Compile Mastra-style graphs. Resolve branch references only after joining.
use crate::{Issue, ProgramTool, predicate};
use anyhow::{Context, Result, ensure};
use pioneer_protocol::{AgentToolLaunchSelection, AgentToolProfileChoice};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

use crate::schema::{Schema, compatible, select};
pub use crate::syntax::parse_json;
pub const AGENTS: &[&str] = &["default", "analyst", "reviewer", "developer"];
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Definition {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<serde_json::Map<String, Value>>,
    pub input_schema: Schema,
    pub output_schema: Schema,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_config: Option<RetryConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_context_schema: Option<Schema>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_schema: Option<Schema>,
    pub graph: Vec<Value>,
}

// Mastra counts retries *after* the initial call. Missing settings stay
// absent on serialization so the immutable submitted definition round trips.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempts: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delay: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backoff: Option<Backoff>,
}
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Backoff {
    Fixed,
    Exponential,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum LoopMode {
    DoWhile,
    DoUntil,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LoopSpec {
    pub body_id: String,
    pub loop_type: LoopMode,
    pub predicate: Value,
}

fn compile_launch(raw: &Value, path: &str, id: &str) -> Result<Box<AgentToolLaunchSelection>> {
    let invalid =
        |message| Issue::new("invalid-launch", format!("{path}.launch"), message).step(id);
    let selection: AgentToolLaunchSelection = serde_json::from_value(raw.clone())
        .map_err(|_| invalid("Use the Task launch fields on this agent step."))?;
    ensure!(
        !(selection.use_default_reasoning && selection.reasoning.is_some()),
        invalid("Choose either reasoning or useDefaultReasoning.")
    );
    if let Some(reasoning) = &selection.reasoning {
        ensure!(
            pioneer_protocol::normalize_metadata_reasoning_effort(&reasoning.effort).is_some(),
            invalid("Choose an effort from workflow_identity_models_list.")
        );
    }
    if let AgentToolProfileChoice::Model {
        provider_id,
        model_id,
    } = &selection.profile
    {
        ensure!(
            !model_id.trim().is_empty()
                && provider_id.as_ref().is_none_or(|id| !id.trim().is_empty()),
            invalid("Supply nonempty model and provider IDs from workflow_identity_models_list.")
        );
    }
    Ok(Box::new(selection))
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
enum Node {
    #[serde(rename = "readMessage")]
    ReadMessage {
        #[serde(rename = "messageKey")]
        key: String,
    },
    Bail {
        predicate: Value,
        output: Option<Source>,
    },
    Tripwire {
        predicate: Value,
        reason: Option<String>,
        retry: Option<bool>,
        #[serde(rename = "processorId")]
        processor_id: Option<String>,
    },
    Classifier {
        questions: Option<Value>,
        #[serde(rename = "classifierId")]
        classifier_id: Option<String>,
        revision: Option<i64>,
        model: Option<Value>,
        #[serde(rename = "inputMapping")]
        local: Option<Value>,
        options: Option<Value>,
    },
    State {
        action: String,
        path: Option<Value>,
        #[serde(rename = "inputMapping")]
        local: Option<Value>,
    },
    Sleep {
        duration: Value,
    },
    #[serde(rename = "sleepUntil")]
    SleepUntil {
        date: Value,
    },
    Agent {
        #[serde(rename = "agentId")]
        agent: String,
        #[serde(rename = "inputSchema")]
        input: Option<Schema>,
        #[serde(rename = "outputSchema")]
        output: Option<Schema>,
        #[serde(rename = "inputMapping")]
        local: Option<Value>,
        launch: Option<Value>,
    },
    Workflow {
        #[serde(rename = "workflowId")]
        workflow: String,
        #[serde(rename = "requestContext")]
        request: Option<Source>,
        #[serde(rename = "initialState")]
        state: Option<Source>,
        revision: Option<i64>,
        #[serde(rename = "inputMapping")]
        local: Option<Value>,
    },
    Mapping {
        #[serde(rename = "mapConfig")]
        fields: Option<BTreeMap<String, Source>>,
        source: Option<Source>,
    },
    Parallel {
        steps: Vec<Value>,
    },
    Conditional {
        steps: Vec<Value>,
        #[serde(rename = "predicates")]
        _predicates: Vec<Value>,
    },
    Input {
        #[serde(rename = "resumeLabel")]
        label: Option<String>,
        #[serde(rename = "suspendData")]
        suspend_data: Option<Value>,
        #[serde(rename = "suspendSchema")]
        suspend_schema: Option<Schema>,
        question: String,
        #[serde(rename = "messagePath")]
        message_path: Option<String>,
        #[serde(rename = "updatePolicy")]
        update_policy: Option<crate::suspension::messages::Policy>,
        #[serde(rename = "messageKey")]
        message_key: Option<String>,
        #[serde(rename = "notifyOnUpdate")]
        notify_on_update: Option<bool>,
        #[serde(rename = "notifyPath")]
        notify_path: Option<String>,
        #[serde(default)]
        actions: Vec<crate::suspension::MessageAction>,
        #[serde(default)]
        control: Option<String>,
        #[serde(rename = "resumeSchema")]
        schema: Option<Schema>,
        #[serde(rename = "expiresAt")]
        expires: Option<u64>,
    },
    Tool {
        approval: Option<crate::suspension::Approval>,
        #[serde(rename = "toolId")]
        tool: String,
        #[serde(rename = "inputMapping")]
        local: Option<Value>,
    },
    Code {
        language: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        secrets: Option<Vec<String>>,
        source: String,
        #[serde(rename = "inputSchema")]
        input: Schema,
        #[serde(rename = "outputSchema")]
        output: Schema,
        #[serde(rename = "inputMapping")]
        local: Option<Value>,
    },
}
#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Source {
    Request {
        #[serde(rename = "requestContextPath")]
        key: Value,
    },
    System {
        #[serde(rename = "systemContextPath")]
        key: Value,
    },
    State {
        #[serde(rename = "statePath")]
        key: Value,
    },
    Literal {
        value: Value,
    },
    Template {
        template: String,
    },
    Initial {
        #[serde(rename = "initData")]
        init: bool,
        path: Value,
    },
    Input {
        #[serde(rename = "inputData")]
        input: bool,
        path: Value,
    },
    First {
        step: Vec<String>,
        path: Value,
    },
    Step {
        step: String,
        path: Value,
    },
}

#[derive(Debug)]
struct Reference {
    context: Option<&'static str>,
    current: bool,
    index: Option<usize>,
    keys: Vec<String>,
}
#[derive(Debug)]
struct Candidate {
    index: usize,
    branch: Option<String>,
}

#[derive(Debug)]
enum Part {
    Text(String),
    Ref(Reference),
}
#[derive(Debug)]
enum Expr {
    Literal(Value),
    Ref(Reference),
    Template(Vec<Part>),
    First(Vec<Candidate>, Vec<String>),
}
#[derive(Debug)]
pub struct Mapping(Vec<(Option<String>, Expr)>);
impl Mapping {
    fn context_paths(&self, paths: &mut BTreeSet<Vec<String>>) {
        let mut add = |r: &Reference| {
            if let Some(ns) = r.context {
                let mut path = vec![ns.to_owned()];
                path.extend(r.keys.iter().cloned());
                paths.insert(path);
            }
        };
        for (_, expr) in &self.0 {
            match expr {
                Expr::Ref(r) => add(r),
                Expr::Template(parts) => {
                    for part in parts {
                        if let Part::Ref(r) = part {
                            add(r)
                        }
                    }
                }
                _ => {}
            }
        }
    }
    pub fn contextual(&self) -> bool {
        self.0.iter().any(|(_, e)| match e {
            Expr::Ref(r) => r.context.is_some(),
            Expr::Template(parts) => parts
                .iter()
                .any(|p| matches!(p,Part::Ref(r) if r.context.is_some())),
            _ => false,
        })
    }
}
/// Reuse mapping resolution and dependency tracking. Evaluate once when a
/// timer or batch opens. Its persisted deadline or width wins after recovery.
#[derive(Debug)]
pub struct Setting {
    raw: Value,
    mapping: Option<Mapping>,
}
impl Setting {
    fn resolve(&self, run: &crate::Run, step: &Step) -> Result<Value> {
        match &self.mapping {
            Some(map) => run.mapped(step, map),
            None => Ok(self.raw.clone()),
        }
    }
    pub(super) fn width(&self, run: &crate::Run, step: &Step) -> Result<u64> {
        self.resolve(run, step)?
            .as_u64()
            .filter(|n| *n > 0)
            .context("invalid_concurrency")
    }
}
fn timestamp(value: &Value) -> Option<u64> {
    Some(
        chrono::DateTime::parse_from_rfc3339(value.as_str()?)
            .ok()?
            .timestamp_millis()
            .max(0) as u64,
    )
}
#[derive(Debug)]
pub enum Timer {
    Delay(Setting),
    Until(Setting),
}
impl Timer {
    pub(super) fn deadline(&self, now: u64, run: &crate::Run, step: &Step) -> Result<u64> {
        match self {
            Self::Delay(v) => now
                .checked_add(v.resolve(run, step)?.as_u64().context("invalid_duration")?)
                .context("invalid_duration"),
            Self::Until(v) => timestamp(&v.resolve(run, step)?).context("invalid_date"),
        }
    }
}
#[derive(Debug)]
pub enum Op {
    ReadMessage(String),
    Bail(Value, Option<Mapping>),
    Tripwire(Value, Value),
    Classifier(Value),
    State {
        action: String,
        path: Vec<String>,
    },
    Timer(Timer),
    Workflow(crate::bundle::Pin),
    Foreach {
        body: Box<Plan>,
        concurrency: Setting,
    },
    Map(Mapping),
    Agent {
        agent: String,
        schema: Schema,
        input: Option<Schema>,
        launch: Option<Box<AgentToolLaunchSelection>>,
    },
    Parallel(Vec<Step>),
    Input(crate::suspension::Prompt),
    Tool(ProgramTool),
    Code {
        language: String,
        secrets: Vec<String>,
        source: String,
        input: Schema,
        output: Schema,
    },
}
#[derive(Debug)]
pub struct Step {
    pub repeat: Option<LoopSpec>,
    pub retry: RetryConfig,
    pub id: String,
    pub path: String,
    pub op: Op,
    pub approval: Option<crate::suspension::Approval>,
    pub predicates: Option<Vec<Value>>,
    pub local: Option<Box<Step>>,
    pub child_context: Option<Mapping>,
    state_schema: Option<Schema>,
    request_schema: Option<Schema>,
}
#[derive(Debug)]
pub struct Plan {
    pub doc: Definition,
    pub steps: Vec<Step>,
    pub tools: Vec<ProgramTool>,
    pub pins: crate::bundle::Pins,
    // Flat registry of immutable dependencies, populated only on the root.
    pub children: BTreeMap<String, Plan>,
    pub(crate) outputs: BTreeMap<String, Value>,
    pub(crate) connections: Vec<Value>,
}
fn source(id: Option<&str>, path: &Value, via: &str) -> Value {
    json!({"kind":if id.is_some(){"step"}else{"input"},"stepId":id,"path":path,"via":via})
}
struct Location {
    index: usize,
    branch: bool,
    schema: Value,
}
#[derive(Default)]
struct Compiler {
    pins: crate::bundle::Pins,
    retry: RetryConfig,
    variant: Option<(Schema, String)>,
    tools: Vec<ProgramTool>,
    conditional: BTreeSet<String>,
    optional: BTreeSet<String>,
    seen: BTreeSet<String>,
    prior: BTreeMap<String, Location>,
    outputs: BTreeMap<String, Value>,
    connections: Vec<Value>,
}
struct Input<'a> {
    previous: Option<&'a str>,
    initial: &'a Value,
    shape: &'a Value,
    index: usize,
}
impl Compiler {
    fn setting(
        &mut self,
        raw: Value,
        input: &Input<'_>,
        id: &str,
        path: &str,
        field: &str,
    ) -> Result<Setting> {
        let key = format!("{path}.{field}");
        let error = || {
            let (code, hint) = match field {
                "date" => ("invalid-date", "Use an RFC 3339 date or a mapping source."),
                "duration" => ("invalid-duration", "Use milliseconds or a mapping source."),
                _ => (
                    "invalid-concurrency",
                    "Supply a positive integer or a mapping source.",
                ),
            };
            Issue::new(code, &key, hint).step(id)
        };
        let mapping = if raw.is_object() {
            let src: Source = serde_json::from_value(raw.clone()).map_err(|_| error())?;
            ensure!(
                !matches!(src, Source::Literal { .. } | Source::Template { .. }),
                error()
            );
            let (expr, _, kind, sources) = self.expression(src, input, id, &key)?;
            self.connections
                .push(json!({"target":{"stepId":id,"path":field},"kind":kind,"sources":sources}));
            Some(Mapping(vec![(None, expr)]))
        } else {
            ensure!(
                match field {
                    "date" => timestamp(&raw).is_some(),
                    "duration" => raw.is_u64(),
                    _ => raw.as_u64().is_some_and(|n| n > 0),
                },
                error()
            );
            None
        };
        Ok(Setting { raw, mapping })
    }
    fn expression(
        &self,
        src: Source,
        input: &Input<'_>,
        id: &str,
        path: &str,
    ) -> Result<(Expr, Value, &'static str, Vec<Value>)> {
        let invalid = || {
            Issue::new(
                "invalid-map-reference",
                path,
                "Choose the common input or a value from an earlier completed step.",
            )
            .step(id)
        };
        let mut sources = vec![];
        let mut resolve = |via: &str,
                           step: Option<&str>,
                           key: Value,
                           label: &str|
         -> Result<(Reference, Value)> {
            if let Some(ns) = ["requestContext", "systemContext", "state"]
                .into_iter()
                .find(|s| *s == via)
            {
                let (keys, shape) = select(&Value::Bool(true), &key).ok_or_else(invalid)?;
                sources.push(source(None, &key, via));
                return Ok((
                    Reference {
                        context: Some(ns),
                        current: false,
                        index: None,
                        keys,
                    },
                    shape,
                ));
            }
            let loc = step
                .map(|name| {
                    self.prior
                        .get(name)
                        .ok_or_else(|| invalid().reference(label))
                })
                .transpose()?;
            let schema = if via == "inputData" {
                input.shape
            } else {
                loc.map(|l| &l.schema).unwrap_or(input.initial)
            };
            let (mut keys, shape) =
                select(schema, &key).ok_or_else(|| invalid().reference(label))?;
            if let Some(name) = step
                && (self.optional.contains(name)
                    || (self.conditional.contains(name) && !keys.is_empty()))
            {
                return Err(Issue::new("optional-branch",path,"Use an ordered step array for alternatives or check the joined object for the branch key.").step(id).reference(label).into());
            }
            if let Some(name) = step
                && loc.is_some_and(|l| l.branch)
            {
                keys.insert(0, name.to_owned());
            }
            sources.push(source(step, &key, via));
            Ok((
                Reference {
                    context: None,
                    current: via == "inputData",
                    index: loc.map(|l| l.index),
                    keys,
                },
                shape,
            ))
        };
        let initial = matches!(src, Source::Initial { .. });
        let namespace = match &src {
            Source::Request { .. } => "requestContext",
            Source::System { .. } => "systemContext",
            _ => "state",
        };
        let (expr, shape, kind) = match src {
            Source::Request { key } | Source::System { key } | Source::State { key } => {
                let (r, _) = resolve(namespace, None, key, namespace)?;
                (Expr::Ref(r), json!(true), namespace)
            }
            Source::Literal { value } => {
                let shape = crate::schema::literal(&value);
                (Expr::Literal(value), shape, "value")
            }
            Source::Initial {
                init: true,
                path: key,
            }
            | Source::Input {
                input: true,
                path: key,
            } => {
                let (via, prev) = if initial {
                    ("initData", None)
                } else {
                    ("inputData", input.previous)
                };
                let (r, s) = resolve(via, prev, key, via)?;
                (Expr::Ref(r), s, via)
            }
            Source::Step { step, path: key } => {
                let label = format!("{step}.{}", key.as_str().unwrap_or(""));
                let (r, s) = resolve("step", Some(&step), key, &label)?;
                (Expr::Ref(r), s, "step")
            }
            Source::First { step, path: key } => {
                ensure!(!step.is_empty(), invalid());
                let (keys, _) = select(&Value::Bool(true), &key).ok_or_else(invalid)?;
                let mut shapes = Vec::new();
                let mut refs = Vec::new();
                for name in step {
                    let loc = self
                        .prior
                        .get(&name)
                        .ok_or_else(|| invalid().reference(&name))?;
                    let (_, shape) =
                        select(&loc.schema, &key).ok_or_else(|| invalid().reference(&name))?;
                    if !shapes.contains(&shape) {
                        shapes.push(shape);
                    }
                    sources.push(source(Some(&name), &key, "first"));
                    refs.push(Candidate {
                        index: loc.index,
                        branch: loc.branch.then_some(name),
                    });
                }
                let shape = if shapes.len() == 1 {
                    shapes.remove(0)
                } else {
                    json!({"anyOf":shapes})
                };
                (Expr::First(refs, keys), shape, "first")
            }
            Source::Template { template } => {
                if template.split("{{").skip(1).any(|s| {
                    s.split_once("}}").is_some_and(|(token, _)| {
                        !token.trim().is_empty() && !token.contains(['{', '}'])
                    })
                }) {
                    return Err(Issue::new(
                        "invalid-template",
                        path,
                        "Use ${inputData.field} or ${stepResults.id.field} for interpolation.",
                    )
                    .step(id)
                    .into());
                }
                let mut parts = Vec::new();
                let mut tail = template.as_str();
                while let Some((literal, rest)) = tail.split_once("${") {
                    let (token, next) = rest.split_once('}').ok_or_else(invalid)?;
                    let (via, key) = token.split_once('.').unwrap_or((token, ""));
                    let (step, key) = match via {
                        "initData" | "requestContext" | "systemContext" | "state" => (None, key),
                        "inputData" => (input.previous, key),
                        "stepResults" => {
                            let (s, k) = key.split_once('.').unwrap_or((key, ""));
                            (Some(s), k)
                        }
                        _ => return Err(invalid().into()),
                    };
                    let (r, _) = resolve(via, step, json!(key), token)?;
                    parts.push(Part::Text(literal.to_owned()));
                    parts.push(Part::Ref(r));
                    tail = next;
                }
                parts.push(Part::Text(tail.to_owned()));
                (Expr::Template(parts), json!({"type":"string"}), "template")
            }
            _ => return Err(invalid().into()),
        };
        Ok((expr, shape, kind, sources))
    }

    fn step(
        &mut self,
        raw: &mut Value,
        path: String,
        input: &Input<'_>,
        expected: Option<&str>,
    ) -> Result<(Step, Value)> {
        let (step, shape) = self.compile_step(raw, path, input, expected)?;
        self.outputs.insert(step.id.clone(), shape.clone());
        Ok((step, shape))
    }

    fn compile_step(
        &mut self,
        raw: &mut Value,
        path: String,
        input: &Input<'_>,
        expected: Option<&str>,
    ) -> Result<(Step, Value)> {
        let id = raw["id"]
            .as_str()
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| {
                Issue::new(
                    "invalid-step-id",
                    format!("{path}.id"),
                    "Supply a stable step ID.",
                )
            })?
            .to_owned();
        ensure!(
            self.seen.insert(id.clone()),
            Issue::new(
                "duplicate-step-id",
                format!("{path}.id"),
                "Step IDs must be unique."
            )
        );
        let ty = raw["type"].as_str().unwrap_or("");
        ensure!(
            matches!(
                ty,
                "input"
                    | "readMessage"
                    | "bail"
                    | "tripwire"
                    | "sleep"
                    | "sleepUntil"
                    | "agent"
                    | "classifier"
                    | "state"
                    | "mapping"
                    | "parallel"
                    | "conditional"
                    | "tool"
                    | "code"
                    | "loop"
                    | "foreach"
                    | "workflow"
            ) && expected.is_none_or(|x| x == ty
                || (x == "branch" && matches!(ty, "loop" | "foreach"))
                || (matches!(x, "branch" | "body")
                    && matches!(
                        ty,
                        "input"
                            | "sleep"
                            | "sleepUntil"
                            | "tool"
                            | "code"
                            | "agent"
                            | "workflow"
                            | "classifier"
                            | "state"
                    ))),
            Issue::new(
                "unsupported_feature",
                format!("{path}.type"),
                "Unexpected step type here."
            )
            .step(&id)
        );
        let bad = || {
            Issue::new(
                "invalid-step",
                &path,
                "Check step fields and required parameters.",
            )
            .step(&id)
        };
        ensure!(
            raw.get("description").is_none_or(Value::is_string)
                && raw.get("metadata").is_none_or(Value::is_object)
                && raw
                    .as_object()
                    .is_some_and(|obj| obj.values().all(|v| !v.is_null())),
            bad()
        );
        ensure!(
            raw.get("inputMapping").is_none() || expected != Some("mapping"),
            bad()
        );
        let read_schema = |name: &str| -> Result<Option<Schema>> {
            let Some(value) = raw.get(name) else {
                return Ok(None);
            };
            ensure!(ty != "loop", bad());
            let schema = Schema(value.clone());
            schema.validate(&format!("{path}.{name}"))?;
            Ok(Some(schema))
        };
        let state_schema = read_schema("stateSchema")?;
        let request_schema = read_schema("requestContextSchema")?;
        let mut retry = self.retry;
        if let Some(count) = raw.get("retries") {
            ensure!(
                matches!(ty, "agent" | "code" | "tool" | "loop" | "classifier"),
                bad()
            );
            retry.attempts = Some(count.as_u64().ok_or_else(bad)?);
        }
        if ty == "foreach" {
            ensure!(
                raw.as_object().is_some_and(|o| o.keys().all(|k| matches!(
                    k.as_str(),
                    "id" | "type"
                        | "description"
                        | "metadata"
                        | "step"
                        | "opts"
                        | "requestContextSchema"
                        | "stateSchema"
                ))),
                bad()
            );
            if let Some(opts) = raw.get("opts") {
                ensure!(
                    opts.as_object()
                        .is_some_and(|o| o.keys().all(|k| k == "concurrency")),
                    bad()
                );
            }
            let concurrency = self.setting(
                raw["opts"].get("concurrency").cloned().unwrap_or(json!(1)),
                input,
                &id,
                &path,
                "opts.concurrency",
            )?;
            compatible(&json!({"type":"array"}), input.shape, &path, Some(&id))?;
            let item = input.shape.get("items").cloned().unwrap_or(json!(true));
            let argument = Input {
                shape: &item,
                initial: &item,
                previous: None,
                index: 0,
            };
            let (step, output) = self.step(
                &mut raw["step"],
                format!("{path}.step"),
                &argument,
                Some("body"),
            )?;
            self.connections.push(json!({"target":{"stepId":step.id,"path":""},"kind":"foreach","sources":[source(input.previous,&json!(""),"inputData")]}));
            self.connections.push(json!({"target":{"stepId":id,"path":""},"kind":"collect","sources":[source(Some(&step.id),&json!(""),"step")]}));
            let shape = json!({"type":"array","items":output});
            let outputs = BTreeMap::from([(step.id.clone(), output)]);
            // Inline items use the same execution path as a one-step definition.
            // The executable checks its own schema, including local $refs.
            let body = Box::new(Plan {
                doc: Definition {
                    id: step.id.clone(),
                    description: None,
                    metadata: None,
                    input_schema: Schema(json!(true)),
                    output_schema: Schema(json!(true)),
                    retry_config: None,
                    request_context_schema: None,
                    state_schema: None,
                    graph: vec![raw["step"].clone()],
                },
                steps: vec![step],
                outputs,
                connections: vec![],
                tools: vec![],
                pins: Default::default(),
                children: Default::default(),
            });
            return Ok((
                Step {
                    id,
                    path,
                    op: Op::Foreach { body, concurrency },
                    local: None,
                    child_context: None,
                    state_schema,
                    request_schema,
                    approval: None,
                    predicates: None,
                    repeat: None,
                    retry: Default::default(),
                },
                shape,
            ));
        }
        if ty == "loop" {
            ensure!(
                raw.as_object().is_some_and(|o| o.keys().all(|k| matches!(
                    k.as_str(),
                    "id" | "description"
                        | "metadata"
                        | "type"
                        | "loopType"
                        | "step"
                        | "predicate"
                        | "retries"
                ))),
                bad()
            );
            let loop_type: LoopMode =
                serde_json::from_value(raw["loopType"].clone()).map_err(|_| bad())?;
            let predicate = raw["predicate"].clone();
            let (mut body, shape) = self.step(
                &mut raw["step"],
                format!("{path}.step"),
                input,
                Some("body"),
            )?;
            ensure!(
                predicate::valid(&predicate, &|s| s == body.id || self.prior.contains_key(s)),
                Issue::new(
                    "invalid-predicate",
                    format!("{path}.predicate"),
                    "Use the body result, initial input or earlier steps."
                )
                .step(&id)
            );
            if let Some(schema) = body.input_schema() {
                compatible(
                    &schema.0,
                    &shape,
                    &format!("{path}.step.inputSchema"),
                    Some(&body.id),
                )?;
            }
            if raw["step"].get("retries").is_none() {
                body.retry = retry;
            }
            // The loop owns the graph position and the final result. Keep
            // the executable's own ID inside each iteration's address.
            let body_id = std::mem::replace(&mut body.id, id);
            self.connections.push(json!({"target":{"stepId":body_id,"path":""},"kind":"feedback","loopId":body.id,"sources":[source(Some(&body_id),&json!(""),"inputData")]}));
            self.connections.push(json!({"target":{"stepId":body.id,"path":""},"kind":"loopExit","sources":[source(Some(&body_id),&json!(""),"step")]}));
            body.repeat = Some(LoopSpec {
                body_id,
                loop_type,
                predicate,
            });
            return Ok((body, shape));
        }
        if let Some(config) = raw.get_mut("mapConfig")
            && let Some(text) = config.as_str()
        {
            *config = parse_json(text.as_bytes()).map_err(|_| bad())?;
        }
        let mut data = raw.clone();
        let obj = data.as_object_mut().ok_or_else(bad)?;
        obj.remove("retries");
        obj.remove("id");
        obj.remove("description");
        obj.remove("metadata");
        obj.remove("stateSchema");
        obj.remove("requestContextSchema");
        let node: Node = serde_json::from_value(data).map_err(|_| bad())?;
        let mut local = None;
        let mut child_context = None;
        let mut predicates = None;
        let mut incoming = input.shape.clone();
        if let Node::Workflow { local: Some(_), .. }
        | Node::Tool { local: Some(_), .. }
        | Node::Code { local: Some(_), .. }
        | Node::Classifier { local: Some(_), .. }
        | Node::State { local: Some(_), .. }
        | Node::Agent { local: Some(_), .. } = &node
        {
            let (m, shape) = self.step(
                &mut raw["inputMapping"],
                format!("{path}.inputMapping"),
                input,
                Some("mapping"),
            )?;
            local = Some(Box::new(m));
            incoming = shape;
        }
        let previous = local.as_ref().map(|m| m.id.as_str()).or(input.previous);
        if matches!(
            &node,
            Node::State { .. }
                | Node::Tool { .. }
                | Node::Code { .. }
                | Node::Bail { .. }
                | Node::Tripwire { .. }
                | Node::Sleep { .. }
                | Node::SleepUntil { .. }
        ) {
            self.connections.push(json!({"target":{"stepId":id,"path":""},"kind":"inputData","sources":[source(previous,&json!(""),"inputData")]}));
        }
        let check = |constraint: &Schema| -> Result<()> {
            constraint.validate(&format!("{path}.inputSchema"))?;
            compatible(&constraint.0, &incoming, &path, Some(&id))
        };
        if let Node::Bail { predicate, .. } | Node::Tripwire { predicate, .. } = &node {
            ensure!(
                predicate::valid(predicate, &|s| self.prior.contains_key(s)),
                Issue::new(
                    "invalid-predicate",
                    format!("{path}.predicate"),
                    "Use the current input, context or a previous step."
                )
                .step(&id)
            );
        }
        let mut approval = None;
        let (op, shape) = match node {
            Node::Classifier {
                questions,
                classifier_id,
                revision,
                model,
                options,
                ..
            } => {
                let mut config = match (questions, classifier_id) {
                    (Some(q), None) if revision.is_none() => json!({"questions":q}),
                    (None, Some(key)) => {
                        let pin = self
                            .pins
                            .get(&id)
                            .filter(|p| {
                                (p.key == key || p.workflow_id == key)
                                    && revision.is_none_or(|v| p.revision == v)
                            })
                            .ok_or_else(bad)?;
                        let mut c = pin.classifier.clone().ok_or_else(bad)?;
                        c["classifierId"] = json!(pin.workflow_id);
                        c["revision"] = json!(pin.revision);
                        c
                    }
                    _ => return Err(bad().into()),
                };
                if let Some(m) = model {
                    config["model"] = m
                }
                if let Some(o) = options {
                    config["options"] = o
                }
                let output = crate::context::classifier_output(&config).map_err(|_| {
                    Issue::new(
                        "invalid-classifier",
                        &path,
                        "Supply valid questions and an optional Decision model.",
                    )
                    .step(&id)
                })?;
                self.connections.push(json!({"target":{"stepId":id,"path":""},"kind":"classifier","sources":[source(previous,&json!(""),"inputData")]}));
                (Op::Classifier(config), output)
            }
            Node::ReadMessage { key } => (
                Op::ReadMessage(key),
                json!({
                    "type":"object","required":["open","suspensionId","version","markdown"],
                    "properties":{"open":{"type":"boolean"},"suspensionId":{"type":"string"},
                        "version":{"type":"integer"},"markdown":{"type":"string"}}
                }),
            ),
            Node::State {
                action, path: key, ..
            } => {
                ensure!(
                    matches!(action.as_str(), "set" | "merge" | "increment" | "append"),
                    bad()
                );
                let (keys, _) = select(&json!(true), &key.unwrap_or(json!(""))).ok_or_else(bad)?;
                (Op::State { action, path: keys }, incoming.clone())
            }
            Node::Bail { predicate, output } => {
                let map = if let Some(src) = output {
                    let (expr, shape, kind, sources) =
                        self.expression(src, input, &id, &format!("{path}.output"))?;
                    if let Some((schema, _)) = &self.variant {
                        compatible(&schema.0, &shape, &format!("{path}.output"), Some(&id))?;
                    }
                    self.connections.push(json!({"target":{"stepId":id,"path":"output"},"kind":kind,"sources":sources}));
                    Some(Mapping(vec![(None, expr)]))
                } else {
                    if let Some((output, _)) = &self.variant {
                        check(output)?;
                    }
                    None
                };
                (Op::Bail(predicate, map), incoming.clone())
            }
            Node::Tripwire {
                predicate,
                reason,
                retry,
                processor_id,
            } => {
                ensure!(
                    reason.as_ref().is_none_or(|s| !s.trim().is_empty())
                        && processor_id.as_ref().is_none_or(|s| !s.trim().is_empty()),
                    bad()
                );
                let details = json!({"stepId":id,"reason":reason.as_deref().unwrap_or("tripwire"),
                    "metadata":raw["metadata"],"retry":retry.unwrap_or(false),"processorId":processor_id});
                (Op::Tripwire(predicate, details), incoming.clone())
            }
            Node::Sleep { duration } => (
                Op::Timer(Timer::Delay(
                    self.setting(duration, input, &id, &path, "duration")?,
                )),
                incoming.clone(),
            ),
            Node::SleepUntil { date } => (
                Op::Timer(Timer::Until(self.setting(date, input, &id, &path, "date")?)),
                incoming.clone(),
            ),
            Node::Workflow {
                workflow,
                revision,
                request,
                state,
                ..
            } => {
                let mut fields = vec![];
                let argument = Input {
                    shape: &incoming,
                    ..*input
                };
                for (name, src) in [("requestContext", request), ("initialState", state)] {
                    if let Some(src) = src {
                        let (expr, _, kind, sources) =
                            self.expression(src, &argument, &id, &path)?;
                        self.connections.push(json!({"target":{"stepId":id,"path":name},"kind":kind,"sources":sources}));
                        fields.push((Some(name.into()), expr));
                    }
                }
                if !fields.is_empty() {
                    child_context = Some(Mapping(fields));
                }
                let pin = self
                    .pins
                    .get(&id)
                    .filter(|p| {
                        (p.key == workflow || p.workflow_id == workflow)
                            && revision.is_none_or(|n| n == p.revision)
                    })
                    .ok_or_else(|| {
                        Issue::new(
                            "missing-workflow",
                            format!("{path}.workflowId"),
                            "Use a bundle key or a saved workflow ID and revision.",
                        )
                        .step(&id)
                    })?
                    .clone();
                check(&pin.input)?;
                self.connections.push(json!({"target":{"stepId":id,"path":""},"kind":"workflow","sources":[source(previous,&json!(""),"inputData")]}));
                let shape = pin.output.0.clone();
                (Op::Workflow(pin), shape)
            }
            Node::Mapping {
                fields,
                source: root,
            } => {
                let entries = match (fields, root) {
                    (Some(fields), None) => fields
                        .into_iter()
                        .map(|(k, v)| (Some(k), v))
                        .collect::<Vec<_>>(),
                    (None, Some(src)) => vec![(None, src)],
                    _ => return Err(bad().into()),
                };
                let mut expressions = vec![];
                let mut issues = vec![];
                let mut props = BTreeMap::new();
                let mut single = None;
                for (key, src) in entries {
                    let address = key.as_ref().map_or_else(
                        || format!("{path}.source"),
                        |k| format!("{path}.mapConfig.{k}"),
                    );
                    let (expr, shape, kind, sources) =
                        match self.expression(src, input, &id, &address) {
                            Ok(parts) => parts,
                            Err(error) => {
                                issues.push(Issue::from_error(&error));
                                continue;
                            }
                        };
                    self.connections.push(json!({"target":{"stepId":id,"path":key.as_deref().unwrap_or("")},"kind":kind,"sources":sources}));
                    if let Some(k) = &key {
                        props.insert(k.clone(), shape);
                    } else {
                        single = Some(shape);
                    }
                    expressions.push((key, expr));
                }
                Issue::check(issues)?;
                (
                    Op::Map(Mapping(expressions)),
                    single.unwrap_or_else(|| crate::schema::object(props)),
                )
            }
            Node::Agent {
                agent,
                input: constraint,
                output,
                launch,
                local: _,
            } => {
                ensure!(
                    !agent.trim().is_empty(),
                    Issue::new(
                        "invalid-agent",
                        format!("{path}.agentId"),
                        "Describe this step's specialization."
                    )
                    .step(&id)
                );
                if let Some(c) = &constraint {
                    check(c)?;
                }
                let prev = previous;
                let shape = &incoming;
                let key = if shape["properties"]
                    .as_object()
                    .is_some_and(|p| p.len() == 1 && p.contains_key("prompt"))
                {
                    "prompt"
                } else {
                    ""
                };
                self.connections.push(json!({"target":{"stepId":id,"path":key},"kind":"inputData","sources":[source(prev,&json!(key),"inputData")]}));
                let schema = output.unwrap_or_else(Schema::text);
                schema.validate(&format!("{path}.outputSchema"))?;
                let shape = schema.0.clone();
                (
                    Op::Agent {
                        agent,
                        input: constraint,
                        schema,
                        launch: launch
                            .as_ref()
                            .map(|l| compile_launch(l, &path, &id))
                            .transpose()?,
                    },
                    shape,
                )
            }
            Node::Input {
                label,
                suspend_data,
                suspend_schema,
                question,
                message_path,
                update_policy,
                message_key,
                notify_on_update,
                notify_path,
                actions,
                control,
                schema,
                expires,
            } => {
                let message = control.as_deref() == Some("message");
                ensure!(if message {
                    schema.is_none() && crate::suspension::valid_message(&actions, message_path.as_deref())
                } else {
                    actions.is_empty() && message_path.is_none()
                }, Issue::new("invalid-control",format!("{path}.control"),
                    "Use control=message with unique action IDs and an optional JSON pointer messagePath. Its response schema is fixed.").step(&id));
                let mut prompt = crate::suspension::Prompt::new(
                    question,
                    raw["description"].as_str(),
                    control,
                    schema,
                    expires,
                    &path,
                    &id,
                )?;
                ensure!(
                    label.as_ref().is_none_or(|s| !s.trim().is_empty()),
                    Issue::new(
                        "invalid-label",
                        format!("{path}.resumeLabel"),
                        "Use a nonempty suspension label."
                    )
                    .step(&id)
                );
                if let Some(schema) = suspend_schema {
                    schema.validate(&format!("{path}.suspendSchema"))?;
                    ensure!(
                        suspend_data
                            .as_ref()
                            .is_some_and(|data| schema.check(data).is_ok()),
                        Issue::new(
                            "invalid-suspend-data",
                            format!("{path}.suspendData"),
                            "Supply suspendData matching suspendSchema."
                        )
                        .step(&id)
                    );
                }
                // Both pointers address the incoming value, including the empty
                // pointer (the entire value). A static description has no source.
                for (field, pointer) in
                    [("messagePath", &message_path), ("notifyPath", &notify_path)]
                {
                    if let Some(pointer) = pointer {
                        self.connections.push(json!({
                            "target":{"stepId":id,"path":field},"kind":"inputData",
                            "sources":[source(previous, &json!(pointer), "inputData")]
                        }));
                    }
                }
                prompt.configure_updates(
                    update_policy,
                    message_key,
                    notify_on_update,
                    notify_path,
                    &path,
                    &id,
                )?;
                prompt.actions = actions;
                prompt.message_path = message_path;
                prompt.suspend_data = suspend_data;
                prompt.resume_label = label;
                let shape = prompt.schema.0.clone();
                (Op::Input(prompt), shape)
            }
            Node::Tool {
                ref tool,
                approval: None,
                ..
            } if tool == "choose-variant" => {
                let (schema, title) = self.variant.clone().ok_or_else(bad)?;
                let prompt = crate::suspension::Prompt::new(
                    raw["description"]
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or(title),
                    None,
                    Some("select".into()),
                    Some(schema),
                    None,
                    &path,
                    &id,
                )?;
                let shape = prompt.schema.0.clone();
                (Op::Input(prompt), shape)
            }
            Node::Tool {
                tool,
                approval: gate,
                ..
            } => {
                if let Some(gate) = gate {
                    ensure!(!gate.question.trim().is_empty(), bad());
                    approval = Some(gate);
                } else if tool == "apply_patch" {
                    approval = Some(crate::suspension::Approval {
                        question: "Apply this patch?".into(),
                        description: raw["description"].as_str().map(str::to_owned),
                        expires_at: None,
                    });
                }
                let spec = self.tools.iter().find(|t| t.id == tool).ok_or_else(|| {
                    Issue::new(
                        "missing-tool",
                        format!("{path}.toolId"),
                        "Choose an available tool from workflow_catalog.",
                    )
                    .step(&id)
                    .reference(&tool)
                })?;
                check(&Schema(spec.input_schema.clone()))?;
                Schema(spec.output_schema.clone()).validate(&format!("{path}.outputSchema"))?;
                (Op::Tool(spec.clone()), spec.output_schema.clone())
            }
            Node::Code {
                language,
                secrets,
                source,
                input,
                output,
                ..
            } => {
                ensure!(
                    matches!(language.as_str(), "python" | "node") && !source.trim().is_empty(),
                    Issue::new(
                        "invalid-code",
                        format!("{path}.source"),
                        "Supply a nonempty script and set language to python or node."
                    )
                    .step(&id)
                );
                check(&input)?;
                output.validate(&format!("{path}.outputSchema"))?;
                let shape = output.0.clone();
                (
                    Op::Code {
                        language,
                        secrets: secrets.unwrap_or_default(),
                        source,
                        input,
                        output,
                    },
                    shape,
                )
            }
            Node::Conditional { steps, .. } | Node::Parallel { steps } => {
                if raw["type"] == "conditional" {
                    let ps = raw["predicates"].as_array().ok_or_else(bad)?;
                    ensure!(
                        ps.len() == steps.len(),
                        Issue::new(
                            "invalid-conditional",
                            format!("{path}.predicates"),
                            "Provide one predicate for each branch in the same order."
                        )
                        .step(&id)
                    );
                    for (i, p) in ps.iter().enumerate() {
                        ensure!(predicate::valid(p,&|s|self.prior.contains_key(s)),Issue::new("invalid-predicate",format!("{path}.predicates.{i}"),"Check the operator, operands and paths. Only earlier steps are available.").step(&id));
                    }
                    predicates = Some(ps.clone());
                    self.conditional.insert(id.clone());
                }
                ensure!(!steps.is_empty(), bad());
                let mut children = Vec::new();
                let mut props = BTreeMap::new();
                // Do not publish *any* child symbol while compiling siblings.
                for (j, child) in raw["steps"]
                    .as_array_mut()
                    .ok_or_else(bad)?
                    .iter_mut()
                    .enumerate()
                {
                    let (step, shape) =
                        self.step(child, format!("{path}.steps.{j}"), input, Some("branch"))?;
                    props.insert(step.id.clone(), shape);
                    children.push(step);
                }
                for child in &children {
                    if predicates.is_some() {
                        self.optional.insert(child.id.clone());
                    }
                    self.prior.insert(
                        child.id.clone(),
                        Location {
                            index: input.index,
                            branch: true,
                            schema: props[&child.id].clone(),
                        },
                    );
                    self.connections.push(json!({"target":{"stepId":id,"path":child.id},"kind":"join","sources":[source(Some(&child.id),&json!(""),"step")]}));
                }
                let mut shape = crate::schema::object(props);
                if predicates.is_some() {
                    shape["required"] = json!([]);
                    shape["x-pioneer-conditional"] = json!(true);
                }
                (Op::Parallel(children), shape)
            }
        };
        Ok((
            Step {
                repeat: None,
                retry,
                id,
                path,
                op,
                approval,
                predicates,
                local,
                child_context,
                state_schema,
                request_schema,
            },
            shape,
        ))
    }
}

impl Plan {
    #[cfg(test)]
    pub fn parse(raw: Value) -> Result<Self> {
        Self::compile(raw, vec![])
    }
    #[cfg(test)]
    pub fn compile(raw: Value, tools: Vec<ProgramTool>) -> Result<Self> {
        Self::compile_pinned(raw, tools, Default::default())
    }
    pub fn compile_pinned(
        raw: Value,
        tools: Vec<ProgramTool>,
        pins: crate::bundle::Pins,
    ) -> Result<Self> {
        let invalid = || {
            Issue::new(
                "invalid_definition",
                "definition",
                "Check required fields and remove unsupported properties.",
            )
        };
        let mut doc: Definition = serde_json::from_value(raw.clone()).map_err(|_| invalid())?;
        ensure!(serde_json::to_value(&doc)? == raw, invalid());
        ensure!(
            !doc.id.trim().is_empty(),
            Issue::new("invalid-id", "id", "Supply a workflow key.")
        );
        ensure!(
            !doc.graph.is_empty(),
            Issue::new("invalid-graph", "graph", "Expected a nonempty graph.")
        );
        let schemas = [
            ("requestContextSchema", doc.request_context_schema.as_ref()),
            ("stateSchema", doc.state_schema.as_ref()),
            ("inputSchema", Some(&doc.input_schema)),
            ("outputSchema", Some(&doc.output_schema)),
        ];
        Issue::check(
            schemas
                .into_iter()
                .filter_map(|(path, schema)| {
                    schema?.validate(path).err().map(|e| Issue::from_error(&e))
                })
                .collect(),
        )?;
        let mut compiler = Compiler {
            pins,
            retry: doc.retry_config.unwrap_or_default(),
            variant: Some((
                doc.output_schema.clone(),
                doc.description.clone().unwrap_or_else(|| doc.id.clone()),
            )),
            tools,
            ..Default::default()
        };
        let mut shape = doc.input_schema.0.clone();
        let mut steps: Vec<Step> = Vec::new();
        let mut errors = Vec::new();
        for (index, node) in doc.graph.iter_mut().enumerate() {
            let input = Input {
                index,
                shape: &shape,
                initial: &doc.input_schema.0,
                previous: steps.last().map(|s| s.id.as_str()),
            };
            let (step, next) = match compiler.step(node, format!("graph.{index}"), &input, None) {
                Ok(result) => result,
                Err(error) => {
                    if error.downcast_ref::<Issue>().is_none() {
                        return Err(error);
                    }
                    errors.extend(Issue::from_error(&error).all());
                    // Continue with an unknown output so a bad step doesn't
                    // produce spurious type mismatches in the next stage.
                    shape = Value::Bool(true);
                    if let Some(id) = node["id"].as_str() {
                        compiler
                            .prior
                            .entry(id.to_owned())
                            .or_insert_with(|| Location {
                                index,
                                branch: false,
                                schema: shape.clone(),
                            });
                    }
                    continue;
                }
            };
            shape = next;
            compiler.prior.insert(
                step.id.clone(),
                Location {
                    index,
                    branch: false,
                    schema: shape.clone(),
                },
            );
            steps.push(step);
        }
        Issue::check(errors)?;
        let mut keys = BTreeSet::new();
        for step in &steps {
            if let Op::Input(prompt) = &step.op
                && let Some(key) = prompt.message_key()
            {
                ensure!(
                    keys.insert(key),
                    Issue::new(
                        "duplicate-message-key",
                        &step.path,
                        "Use a different messageKey for each review step."
                    )
                    .step(&step.id)
                );
                ensure!(doc.output_schema.check(&crate::suspension::messages::update_result()).is_ok(),
                    Issue::new("invalid-message-output", "outputSchema",
                        "Allow the early result with kind=message_updated for runs that refresh an open message.").step(&step.id));
            }
        }
        let mut reads = BTreeSet::new();
        for step in &steps {
            match &step.op {
                Op::ReadMessage(key) => {
                    ensure!(
                        keys.contains(key.as_str()) && reads.insert(key.as_str()),
                        Issue::new(
                            "invalid-message-read",
                            &step.path,
                            "Read a key once, before the matching editable message step."
                        )
                        .step(&step.id)
                    );
                }
                Op::Input(prompt) => {
                    if let Some(key) = prompt.message_key() {
                        keys.remove(key);
                    }
                }
                _ => {}
            }
        }
        compatible(&doc.output_schema.0, &shape, "outputSchema", None)?;
        let last = steps.last().map(|s| s.id.as_str());
        let mut keys = doc.output_schema.0["properties"]
            .as_object()
            .into_iter()
            .flat_map(|o| o.keys().map(String::as_str))
            .collect::<Vec<_>>();
        if keys.is_empty() {
            keys.push("");
        }
        for k in keys {
            compiler.connections.push(json!({"target":{"kind":"output","path":k},"kind":"output","sources":[source(last,&json!(k),"output")]}));
        }
        Ok(Self {
            doc,
            steps,
            outputs: compiler.outputs,
            connections: compiler.connections,
            tools: compiler.tools,
            pins: compiler.pins,
            children: Default::default(),
        })
    }
    pub fn agents(&self) -> impl Iterator<Item = &Step> {
        self.executables()
            .filter(|s| matches!(s.op, Op::Agent { .. }))
    }
    pub fn executables(&self) -> impl Iterator<Item = &Step> {
        self.leaves().map(Step::executable)
    }
    pub fn leaves(&self) -> impl Iterator<Item = &Step> {
        self.steps.iter().flat_map(|step| match &step.op {
            Op::Parallel(children) => children.as_slice(),
            Op::Classifier(_)
            | Op::ReadMessage(_)
            | Op::State { .. }
            | Op::Bail(..)
            | Op::Tripwire(..)
            | Op::Timer(_)
            | Op::Workflow(_)
            | Op::Foreach { .. }
            | Op::Input(_)
            | Op::Agent { .. }
            | Op::Code { .. }
            | Op::Tool(_) => std::slice::from_ref(step),
            Op::Map(_) => &[],
        })
    }
    pub fn resource_issues(&self, host: &dyn crate::Host) -> Vec<Issue> {
        self.executables()
            .chain(self.children.values().flat_map(Plan::executables))
            .filter_map(|s| match &s.op {
                Op::Code { .. } if !host.code_available() => Some(
                    Issue::new("code-unavailable", &s.path, crate::program::UNAVAILABLE)
                        .step(&s.id),
                ),
                Op::Agent { agent, .. } if !host.role_available(agent) => Some(
                    Issue::new(
                        "missing-reference",
                        format!("{}.agentId", s.path),
                        "The selected role is unavailable.",
                    )
                    .step(&s.id),
                ),
                _ => None,
            })
            .collect()
    }
    pub fn require_resources(&self, host: &dyn crate::Host) -> Result<()> {
        Issue::check(self.resource_issues(host))
    }
    pub fn agent_count(&self) -> usize {
        self.agents().count()
            + self
                .invoked_slots(None)
                .iter()
                .filter_map(|key| self.children.get(key))
                .map(|dep| dep.agents().count())
                .sum::<usize>()
    }
    pub fn summary(&self) -> Value {
        fn collect_metadata<'a>(step: &'a Value, fields: &mut BTreeMap<&'a str, &'a Value>) {
            if let (Some(id), Some(metadata)) = (step["id"].as_str(), step.get("metadata")) {
                fields.insert(id, metadata);
            }
            for child in step["steps"]
                .as_array()
                .into_iter()
                .flatten()
                .chain(step.get("step"))
                .chain(step.get("inputMapping"))
            {
                collect_metadata(child, fields);
            }
        }
        let mut metadata = BTreeMap::new();
        for step in &self.doc.graph {
            collect_metadata(step, &mut metadata);
        }
        let mut blocks = Vec::new();
        let mut branches = 0;
        for (index, step) in self.steps.iter().enumerate() {
            if let Op::Parallel(children) = &step.op {
                branches += children.len();
                let prior = index.checked_sub(1).map(|i| self.steps[i].id.as_str());
                let members = children
                    .iter()
                    .map(|c| json!({"id":c.id,"inputMapping":c.local.as_ref().map(|m|&m.id)}))
                    .collect::<Vec<_>>();
                blocks.push(json!({
                    "id":step.id,"steps":members,"join":"all","predicates":step.predicates,
                    "input":source(prior,&json!(""),"inputData")
                }));
            }
        }
        // Scores are explicit Decision steps. Expose the resolved inputs
        // alongside the scorer so editors can list them without another call.
        let mut scorers = Vec::new();
        for step in self.executables() {
            let Op::Classifier(config) = &step.op else {
                continue;
            };
            let Some(questions) = config["questions"].as_object() else {
                continue;
            };
            let source_id = step.local.as_deref().unwrap_or(step).id.as_str();
            let inputs = self
                .connections
                .iter()
                .filter(|link| link["target"]["stepId"] == source_id)
                .flat_map(|link| link["sources"].as_array().into_iter().flatten())
                .collect::<Vec<_>>();
            for (key, question) in questions {
                if question["type"] == "score" {
                    scorers.push(json!({"stepId":step.id,"question":key,"sources":inputs}));
                }
            }
        }
        let agents = self.agent_count();
        let dependencies = self
            .executables()
            .filter_map(|s| match &s.op {
                Op::Classifier(c)=>Some(json!({"stepId":s.id,"effect":"decision","classifierId":c["classifierId"],"revision":c["revision"],"model":c["model"]})),
                Op::ReadMessage(key)=>Some(json!({"stepId":s.id,"effect":"readMessage","messageKey":key})),
                Op::State{action,path}=>Some(json!({"stepId":s.id,"effect":"state","action":action,"path":path})),
                Op::Workflow(pin)=>Some(json!({"stepId":s.id,"workflowId":pin.workflow_id,"revision":pin.revision,"effect":"workflow"})),
                Op::Input(p)=>Some(json!({"stepId":s.id,"effect":"input","resumeSchema":p.schema,"resumeLabel":p.resume_label})),
                Op::Tool(spec)=>Some(json!({"stepId":s.id,"requiresApproval":s.approval.is_some(),"toolId":spec.id,"version":spec.version,"effect":spec.effect})),
                Op::Code{language,..}=>Some(json!({"stepId":s.id,"runtime":"microsandbox","language":language})),
                Op::Agent { agent, .. } => {
                    Some(json!({"stepId":s.id,"agentId":agent,"effect":"task","version":1}))
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        json!({
            "metadata":self.doc.metadata,"stepMetadata":metadata,"stepOutputs":self.outputs,
            "finalOutput":self.steps.last().and_then(|s|self.outputs.get(&s.id)),
            "steps":self.steps.iter().map(|s|&s.id).collect::<Vec<_>>(),
            "foreach":self.leaves().filter_map(|s| match &s.op{Op::Foreach{body,concurrency}=>Some(json!({"id":s.id,"bodyId":body.steps[0].id,"bodyType":body.steps[0].kind(),"concurrency":concurrency.raw})),_=>None}).collect::<Vec<_>>(),
            "parallel":blocks, "branches":branches,
            "loops": self.leaves().filter_map(|s| s.repeat.as_ref().map(|r|json!({"id":s.id,"bodyType":s.kind(),"loop":r}))).collect::<Vec<_>>(),
            "retryPolicies": self.leaves().filter(|s|s.retry.attempts.is_some() && !matches!(s.op,Op::Input(_))).map(|s|json!({"stepId":s.id,"retryConfig":s.retry})).collect::<Vec<_>>(),
            "nodes":self.steps.len()+branches+self.leaves().filter(|s|s.local.is_some() || s.repeat.is_some() || matches!(s.op, Op::Foreach{..})).count(),
            "requires":if agents>0{vec!["task_create","task_schedule_manage"]}else{vec![]},
            "agents":agents,"scorers":scorers, "connections":self.connections, "dependencies":dependencies
        })
    }
}
#[cfg(test)]
pub fn mapping(map: &Mapping, initial: &Value, outputs: &[Value]) -> Result<Value> {
    mapping_with_input(map, initial, outputs, None)
}
pub fn mapping_with_input(
    map: &Mapping,
    initial: &Value,
    outputs: &[Value],
    current: Option<&Value>,
) -> Result<Value> {
    map_context(map, initial, outputs, current, None)
}
pub fn map_context(
    map: &Mapping,
    initial: &Value,
    outputs: &[Value],
    current: Option<&Value>,
    context: Option<&Value>,
) -> Result<Value> {
    fn descend<'a>(mut v: &'a Value, keys: &[String]) -> Result<&'a Value> {
        for key in keys {
            v = if v.is_array() {
                v.get(key.parse::<usize>()?)
            } else {
                v.get(key)
            }
            .context("invalid-map-reference")?;
        }
        Ok(v)
    }
    let get = |r: &Reference| -> Result<&Value> {
        let v = if let Some(key) = r.context {
            context
                .and_then(|v| v.get(key))
                .context("context_unavailable")?
        } else {
            match (current, r.current, r.index) {
                (Some(value), true, _) => value,
                (_, _, Some(i)) => outputs.get(i).context("missing step")?,
                (_, _, None) => initial,
            }
        };
        descend(v, &r.keys)
    };
    let mut result = serde_json::Map::new();
    for (key, expr) in &map.0 {
        let value = match expr {
            Expr::Literal(v) => v.clone(),
            Expr::Ref(r) => get(r)?.clone(),
            Expr::First(candidates, keys) => {
                // Select the branch before reading its path. Missing fields in a
                // selected result are mapping errors, not a reason to switch.
                let mut selected = None;
                for candidate in candidates {
                    let output = outputs.get(candidate.index).context("missing step")?;
                    let value = match &candidate.branch {
                        Some(id) => output.get(id),
                        None => Some(output),
                    };
                    if let Some(v) = value.filter(|v| !v.is_null()) {
                        selected = Some(v);
                        break;
                    }
                }
                let selected = selected.context("invalid-map-reference")?;
                descend(selected, keys)?.clone()
            }
            Expr::Template(parts) => {
                let mut text = String::new();
                for part in parts {
                    match part {
                        Part::Text(s) => text.push_str(s),
                        Part::Ref(r) => match get(r)? {
                            Value::Null => {}
                            Value::String(s) => text.push_str(s),
                            value => text.push_str(&value.to_string()),
                        },
                    }
                }
                Value::String(text)
            }
        };
        if let Some(key) = key {
            result.insert(key.clone(), value);
        } else {
            return Ok(value);
        }
    }
    Ok(Value::Object(result))
}

// Evaluate the deterministic prefix before creating any Tasks. Later blocks
// repeat this check with their actual shared input, before the first dispatch.
impl Plan {
    pub fn skipped(&self, stage: &Step, initial: &Value, outputs: &[Value]) -> BTreeSet<String> {
        self.skipped_with_input(stage, initial, outputs, None)
    }
    pub fn predicate_context<'a>(
        &'a self,
        initial: &'a Value,
        outputs: &'a [Value],
        current: Option<&'a Value>,
    ) -> predicate::Context<'a> {
        let mut ctx = predicate::Context {
            initial,
            current: current.or_else(|| outputs.last()).unwrap_or(initial),
            extra: None,
            results: Default::default(),
        };
        for (prev, value) in self.steps.iter().zip(outputs) {
            ctx.results.insert(&prev.id, value);
            if let Op::Parallel(children) = &prev.op {
                for c in children {
                    if let Some(v) = value.get(&c.id) {
                        ctx.results.insert(&c.id, v);
                    }
                }
            }
        }
        ctx
    }

    pub fn skipped_with_input(
        &self,
        stage: &Step,
        initial: &Value,
        outputs: &[Value],
        current: Option<&Value>,
    ) -> BTreeSet<String> {
        self.skipped_context(stage, initial, outputs, current, None)
    }
    pub fn skipped_context(
        &self,
        stage: &Step,
        initial: &Value,
        outputs: &[Value],
        current: Option<&Value>,
        extra: Option<&Value>,
    ) -> BTreeSet<String> {
        let (Op::Parallel(branches), Some(ps)) = (&stage.op, &stage.predicates) else {
            return Default::default();
        };
        let mut ctx = self.predicate_context(initial, outputs, current);
        ctx.extra = extra;
        branches
            .iter()
            .zip(ps)
            .filter(|(_, p)| !ctx.matches(p))
            .map(|(b, _)| b.id.clone())
            .collect()
    }
    pub fn check_input(&self, input: &Value) -> Result<()> {
        self.doc.input_schema.check(input)?;
        let mut outputs = Vec::new();
        for step in &self.steps {
            match &step.op {
                Op::Map(map) if map.contextual() => return Ok(()),
                Op::Map(map) => outputs.push(evaluate(step, map, input, &outputs, None)?),
                Op::Classifier(_)
                | Op::ReadMessage(_)
                | Op::State { .. }
                | Op::Bail(..)
                | Op::Tripwire(..)
                | Op::Timer(_)
                | Op::Workflow(_)
                | Op::Foreach { .. }
                | Op::Input(_)
                | Op::Code { .. }
                | Op::Tool(_)
                | Op::Agent { .. } => {
                    return step.check_input(input, &outputs, None, None);
                }
                Op::Parallel(branches) => {
                    // A predicate that reads a runtime fact cannot select its
                    // branch until that attempt has an observation.
                    if step.predicates.is_some() && !step.context_paths().is_empty() {
                        return Ok(());
                    }
                    let skipped = self.skipped(step, input, &outputs);
                    for branch in branches.iter().filter(|s| !skipped.contains(&s.id)) {
                        branch.check_input(input, &outputs, None, None)?;
                    }
                    return Ok(());
                }
            }
        }
        if let Some(value) = outputs.last() {
            self.doc.output_schema.check(value)?;
        }
        Ok(())
    }
}
pub fn evaluate(
    step: &Step,
    map: &Mapping,
    initial: &Value,
    outputs: &[Value],
    current: Option<&Value>,
) -> Result<Value> {
    mapping_with_input(map, initial, outputs, current).map_err(|_| {
        Issue::new(
            "invalid-map-reference",
            &step.path,
            "The selected value is absent from this input.",
        )
        .step(&step.id)
        .into()
    })
}
impl Step {
    pub(super) fn check_context(&self, run: &crate::Run) -> Result<()> {
        if let Some(local) = &self.local {
            local.check_context(run)?;
        }
        if let Op::Foreach { body, .. } = &self.op
            && matches!(&body.steps[0].op, Op::Workflow(_))
        {
            body.steps[0].check_context(run)?;
        }
        if let Some(schema) = &self.request_schema {
            schema.check(&run.data.request)?;
        }
        if let Some(schema) = &self.state_schema {
            schema.check(&run.data.lookup(&self.id)["state"])?;
        }
        Ok(())
    }
    pub(super) fn context_paths(&self) -> BTreeSet<Vec<String>> {
        let mut paths = BTreeSet::new();
        if self.state_schema.is_some() {
            paths.insert(vec!["state".into()]);
        }
        if self.request_schema.is_some() {
            paths.insert(vec!["requestContext".into()]);
        }
        if let Op::Timer(Timer::Delay(setting) | Timer::Until(setting))
        | Op::Foreach {
            concurrency: setting,
            ..
        } = &self.op
            && let Some(map) = &setting.mapping
        {
            map.context_paths(&mut paths);
        }
        if let Op::Map(map) = &self.op {
            map.context_paths(&mut paths);
        }
        if let Some(local) = &self.local {
            paths.extend(local.context_paths());
        }
        if let Op::Foreach { body, .. } = &self.op
            && matches!(&body.steps[0].op, Op::Workflow(_))
        {
            paths.extend(body.steps[0].context_paths());
        }
        if let Some(map) = &self.child_context {
            map.context_paths(&mut paths);
        }
        if let Op::Bail(_, Some(map)) = &self.op {
            map.context_paths(&mut paths);
        }
        if let Op::Bail(p, _) | Op::Tripwire(p, _) = &self.op {
            predicate::context_paths(p, &mut paths);
        }
        if let Some(spec) = &self.repeat {
            predicate::context_paths(&spec.predicate, &mut paths);
        }
        if let Some(ps) = &self.predicates {
            for pred in ps {
                predicate::context_paths(pred, &mut paths);
            }
        }
        if let Op::Foreach { body, .. } = &self.op {
            paths.extend(body.steps[0].context_paths());
        }
        paths
    }
}
impl Step {
    pub fn executable(&self) -> &Step {
        match &self.op {
            Op::Foreach { body, .. } => &body.steps[0],
            _ => self,
        }
    }
    pub fn check_input(
        &self,
        initial: &Value,
        outputs: &[Value],
        common: Option<&Value>,
        argument: Option<&Value>,
    ) -> Result<()> {
        let local = match self.local.as_deref() {
            Some(m) if let Op::Map(map) = &m.op => {
                if map.contextual() {
                    return Ok(());
                }
                Some(evaluate(m, map, initial, outputs, common)?)
            }
            _ => None,
        };
        let value = argument
            .or(local.as_ref())
            .or(common)
            .or_else(|| outputs.last())
            .unwrap_or(initial);
        if let Op::Foreach { body, .. } = &self.op
            && let Some(items) = value.as_array()
        {
            for item in items {
                body.steps[0].check_input(item, &[], None, None)?;
            }
        }
        if let Some(schema) = self.input_schema() {
            schema.check(value).map_err(|_| {
                Issue::new(
                    "incompatible-schema",
                    &self.path,
                    "The mapped input does not satisfy this step's input schema.",
                )
                .step(&self.id)
            })?;
        }
        Ok(())
    }

    pub fn input_schema(&self) -> Option<Schema> {
        match &self.op {
            Op::Workflow(pin) => Some(pin.input.clone()),
            Op::Foreach { .. } => Some(Schema(json!({"type":"array"}))),
            Op::Code { input, .. } => Some(input.clone()),
            Op::Tool(t) => Some(Schema(t.input_schema.clone())),
            Op::Agent { input, .. } => input.clone(),
            _ => None,
        }
    }
    pub fn kind(&self) -> &'static str {
        match &self.op {
            Op::Bail(..) => "bail",
            Op::Tripwire(..) => "tripwire",
            Op::Timer(Timer::Delay(_)) => "sleep",
            Op::Timer(Timer::Until(_)) => "sleepUntil",
            Op::Workflow(_) => "workflow",
            Op::Foreach { .. } => "foreach",
            Op::Input(_) => "input",
            Op::Map(_) => "mapping",
            Op::Classifier(_) => "classifier",
            Op::ReadMessage(_) => "readMessage",
            Op::State { .. } => "state",
            Op::Agent { .. } => "agent",
            Op::Tool(_) => "tool",
            Op::Code { .. } => "code",
            Op::Parallel(_) if self.predicates.is_some() => "conditional",
            Op::Parallel(_) => "parallel",
        }
    }
}
