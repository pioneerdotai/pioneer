//! Compile Mastra-style graphs. Resolve branch references only after joining.
use crate::Issue;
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
    pub input_schema: Schema,
    pub output_schema: Schema,
    pub graph: Vec<Value>,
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
    Mapping {
        #[serde(rename = "mapConfig")]
        fields: Option<BTreeMap<String, Source>>,
        source: Option<Source>,
    },
    Parallel {
        steps: Vec<Value>,
    },
}
#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Source {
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
    Step {
        step: String,
        path: Value,
    },
}

#[derive(Debug)]
struct Reference {
    index: Option<usize>,
    keys: Vec<String>,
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
}
#[derive(Debug)]
pub struct Mapping(Vec<(Option<String>, Expr)>);
#[derive(Debug)]
pub enum Op {
    Map(Mapping),
    Agent {
        agent: String,
        schema: Schema,
        input: Option<Schema>,
        launch: Option<Box<AgentToolLaunchSelection>>,
    },
    Parallel(Vec<Step>),
}
#[derive(Debug)]
pub struct Step {
    pub id: String,
    pub path: String,
    pub op: Op,
    pub local: Option<Box<Step>>,
}
#[derive(Debug)]
pub struct Plan {
    pub doc: Definition,
    pub steps: Vec<Step>,
    connections: Vec<Value>,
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
    seen: BTreeSet<String>,
    prior: BTreeMap<String, Location>,
    connections: Vec<Value>,
}
struct Input<'a> {
    previous: Option<&'a str>,
    initial: &'a Value,
    shape: &'a Value,
    index: usize,
}
impl Compiler {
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
            let loc = step
                .map(|name| {
                    self.prior
                        .get(name)
                        .ok_or_else(|| invalid().reference(label))
                })
                .transpose()?;
            let (mut keys, shape) = select(loc.map(|l| &l.schema).unwrap_or(input.initial), &key)
                .ok_or_else(|| invalid().reference(label))?;
            if let Some(name) = step
                && loc.is_some_and(|l| l.branch)
            {
                keys.insert(0, name.to_owned());
            }
            sources.push(source(step, &key, via));
            Ok((
                Reference {
                    index: loc.map(|l| l.index),
                    keys,
                },
                shape,
            ))
        };
        let initial = matches!(src, Source::Initial { .. });
        let (expr, shape, kind) = match src {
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
            Source::Template { template } => {
                let mut parts = Vec::new();
                let mut tail = template.as_str();
                while let Some((literal, rest)) = tail.split_once("${") {
                    let (token, next) = rest.split_once('}').ok_or_else(invalid)?;
                    let (via, key) = token.split_once('.').unwrap_or((token, ""));
                    let (step, key) = match via {
                        "initData" => (None, key),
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
            matches!(ty, "agent" | "mapping" | "parallel") && expected.is_none_or(|x| x == ty),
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
                && raw
                    .as_object()
                    .is_some_and(|obj| obj.values().all(|v| !v.is_null())),
            bad()
        );
        ensure!(
            raw.get("inputMapping").is_none() || expected == Some("agent"),
            bad()
        );
        if let Some(config) = raw.get_mut("mapConfig")
            && let Some(text) = config.as_str()
        {
            *config = parse_json(text.as_bytes()).map_err(|_| bad())?;
        }
        let mut data = raw.clone();
        let obj = data.as_object_mut().ok_or_else(bad)?;
        obj.remove("id");
        obj.remove("description");
        let node: Node = serde_json::from_value(data).map_err(|_| bad())?;
        let mut local = None;
        let (op, shape) = match node {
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
                let mut props = BTreeMap::new();
                let mut single = None;
                for (key, src) in entries {
                    let address = key.as_ref().map_or_else(
                        || format!("{path}.source"),
                        |k| format!("{path}.mapConfig.{k}"),
                    );
                    let (expr, shape, kind, sources) =
                        self.expression(src, input, &id, &address)?;
                    self.connections.push(json!({"target":{"stepId":id,"path":key.as_deref().unwrap_or("")},"kind":kind,"sources":sources}));
                    if let Some(k) = &key {
                        props.insert(k.clone(), shape);
                    } else {
                        single = Some(shape);
                    }
                    expressions.push((key, expr));
                }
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
                local: map,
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
                let mut shape = input.shape.clone();
                let mut prev = input.previous;
                if map.is_some() {
                    let (m, s) = self.step(
                        &mut raw["inputMapping"],
                        format!("{path}.inputMapping"),
                        input,
                        Some("mapping"),
                    )?;
                    local = Some(Box::new(m));
                    prev = local.as_ref().map(|m| m.id.as_str());
                    shape = s;
                }
                if let Some(c) = &constraint {
                    c.validate(&format!("{path}.inputSchema"))?;
                    compatible(&c.0, &shape, &path, Some(&id))?;
                }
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
            Node::Parallel { steps } => {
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
                        self.step(child, format!("{path}.steps.{j}"), input, Some("agent"))?;
                    props.insert(step.id.clone(), shape);
                    children.push(step);
                }
                for child in &children {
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
                (Op::Parallel(children), crate::schema::object(props))
            }
        };
        Ok((
            Step {
                id,
                path,
                op,
                local,
            },
            shape,
        ))
    }
}

impl Plan {
    pub fn parse(raw: Value) -> Result<Self> {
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
        doc.input_schema.validate("inputSchema")?;
        doc.output_schema.validate("outputSchema")?;
        let mut compiler = Compiler::default();
        let mut shape = doc.input_schema.0.clone();
        let mut steps: Vec<Step> = Vec::new();
        for (index, node) in doc.graph.iter_mut().enumerate() {
            let input = Input {
                index,
                shape: &shape,
                initial: &doc.input_schema.0,
                previous: steps.last().map(|s| s.id.as_str()),
            };
            let (step, next) = compiler.step(node, format!("graph.{index}"), &input, None)?;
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
            connections: compiler.connections,
        })
    }
    pub fn agents(&self) -> impl Iterator<Item = &Step> {
        self.steps.iter().flat_map(|step| match &step.op {
            Op::Parallel(children) => children.as_slice(),
            Op::Agent { .. } => std::slice::from_ref(step),
            Op::Map(_) => &[],
        })
    }
    pub fn resource_issues(&self, host: &dyn crate::Host) -> Vec<Issue> {
        self.agents()
            .filter_map(|s| match &s.op {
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
        if let Some(issue) = self.resource_issues(host).into_iter().next() {
            return Err(issue.into());
        }
        Ok(())
    }
    pub fn agent_count(&self) -> usize {
        self.agents().count()
    }
    pub fn summary(&self) -> Value {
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
                    "id":step.id,"steps":members,"join":"all",
                    "input":source(prior,&json!(""),"inputData")
                }));
            }
        }
        let agents = self.agent_count();
        let dependencies = self
            .agents()
            .filter_map(|s| match &s.op {
                Op::Agent { agent, .. } => {
                    Some(json!({"stepId":s.id,"agentId":agent,"effect":"task","version":1}))
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        json!({
            "steps":self.steps.iter().map(|s|&s.id).collect::<Vec<_>>(),
            "parallel":blocks, "branches":branches,
            "nodes":self.steps.len()+branches+self.agents().filter(|s|s.local.is_some()).count(),
            "requires":if agents>0{vec!["task_create","task_schedule_manage"]}else{vec![]},
            "agents":agents, "connections":self.connections, "dependencies":dependencies
        })
    }
}
pub fn mapping(map: &Mapping, initial: &Value, outputs: &[Value]) -> Result<Value> {
    let get = |r: &Reference| -> Result<&Value> {
        let mut v = match r.index {
            Some(i) => outputs.get(i).context("missing step")?,
            None => initial,
        };
        for key in &r.keys {
            v = if v.is_array() {
                v.get(key.parse::<usize>()?)
            } else {
                v.get(key)
            }
            .context("invalid-map-reference")?;
        }
        Ok(v)
    };
    let mut result = serde_json::Map::new();
    for (key, expr) in &map.0 {
        let value = match expr {
            Expr::Literal(v) => v.clone(),
            Expr::Ref(r) => get(r)?.clone(),
            Expr::Template(parts) => {
                let mut text = String::new();
                for part in parts {
                    match part {
                        Part::Text(s) => text.push_str(s),
                        Part::Ref(r) => match get(r)? {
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
    pub fn check_input(&self, input: &Value) -> Result<()> {
        self.doc.input_schema.check(input)?;
        let mut outputs = Vec::new();
        for step in &self.steps {
            match &step.op {
                Op::Map(map) => outputs.push(evaluate(step, map, input, &outputs)?),
                Op::Agent { .. } => {
                    return check_inputs(std::slice::from_ref(step), input, &outputs);
                }
                Op::Parallel(branches) => return check_inputs(branches, input, &outputs),
            }
        }
        if let Some(value) = outputs.last() {
            self.doc.output_schema.check(value)?;
        }
        Ok(())
    }
}
fn evaluate(step: &Step, map: &Mapping, initial: &Value, outputs: &[Value]) -> Result<Value> {
    mapping(map, initial, outputs).map_err(|_| {
        Issue::new(
            "invalid-map-reference",
            &step.path,
            "The selected value is absent from this input.",
        )
        .step(&step.id)
        .into()
    })
}
pub fn check_inputs(steps: &[Step], initial: &Value, outputs: &[Value]) -> Result<()> {
    for step in steps {
        let local = match step.local.as_deref() {
            Some(m) if let Op::Map(map) = &m.op => Some(evaluate(m, map, initial, outputs)?),
            _ => None,
        };
        let value = local.as_ref().or_else(|| outputs.last()).unwrap_or(initial);
        if let Op::Agent {
            input: Some(schema),
            ..
        } = &step.op
        {
            schema.check(value).map_err(|_| {
                Issue::new(
                    "incompatible-schema",
                    &step.path,
                    "The mapped input does not satisfy this agent's inputSchema.",
                )
                .step(&step.id)
            })?;
        }
    }
    Ok(())
}
