//! Sequential subset of Mastra's dynamic builder. Both preflight and execution use
//! the same compiled mappings. No eval, recursive substitution or ambient data.
use crate::Issue;
use anyhow::{Context, Result, bail, ensure};
use pioneer_protocol::{AgentToolLaunchSelection, AgentToolProfileChoice};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

pub const MAX_DEFINITION: usize = 256 * 1024;
pub const MAX_VALUE: usize = 64 * 1024;
pub const AGENTS: &[&str] = &["default", "analyst", "reviewer", "developer"];
const RESERVED: &[&str] = &["__proto__", "constructor", "prototype"];

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Definition {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub input_schema: Schema,
    pub output_schema: Schema,
    pub graph: Vec<Node>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
pub enum Node {
    Agent {
        id: String,
        #[serde(rename = "agentId")]
        agent_id: String,
        // Keep the author's omitted defaults intact when a revision is read back.
        // The compiler decodes this into the same launch selection as task_create.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        launch: Option<Value>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "outputSchema"
        )]
        output_schema: Option<Schema>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
    },
    Mapping {
        id: String,
        #[serde(rename = "mapConfig")]
        map: BTreeMap<String, Source>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum Source {
    Literal {
        value: Value,
    },
    Template {
        template: String,
    },
    Initial {
        #[serde(rename = "initData")]
        init: bool,
        path: String,
    },
    Step {
        step: String,
        path: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Schema {
    #[serde(rename = "type")]
    kind: String,
    properties: BTreeMap<String, Property>,
    required: Vec<String>,
    additional_properties: bool,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Property {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    description: Option<String>,
}
type Shape = BTreeMap<String, String>;

fn field(s: &str) -> bool {
    !RESERVED.contains(&s)
        && s.len() <= 63
        && s.starts_with(|c: char| c.is_ascii_alphabetic())
        && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}
fn identifier(s: &str) -> bool {
    s.len() <= 63
        && s.starts_with(|c: char| c.is_ascii_lowercase())
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && !RESERVED.contains(&s)
}
fn scalar(v: &Value) -> Result<&'static str> {
    Ok(match v {
        Value::Bool(_) => "boolean",
        Value::String(_) => "string",
        Value::Number(n) => {
            let x = n.as_f64().context("invalid number")?;
            ensure!(x.is_finite(), "invalid number");
            if x.fract() == 0.0 {
                ensure!(x.abs() <= 9_007_199_254_740_991.0, "unsafe integer");
                "integer"
            } else {
                "number"
            }
        }
        _ => bail!("expected a scalar"),
    })
}
fn compatible(expected: &Shape, actual: &Shape) -> Result<()> {
    for (field, kind) in expected {
        let got = actual
            .get(field)
            .with_context(|| format!("missing field {field}"))?;
        ensure!(
            got == kind || (kind == "number" && got == "integer"),
            "invalid type for {field}"
        );
    }
    ensure!(expected.len() == actual.len(), "unexpected fields");
    Ok(())
}
impl Schema {
    pub fn text() -> Self {
        Self {
            kind: "object".into(),
            additional_properties: false,
            required: vec!["text".into()],
            properties: BTreeMap::from([(
                "text".into(),
                Property {
                    kind: "string".into(),
                    description: None,
                },
            )]),
        }
    }
    fn shape(&self) -> Result<Shape> {
        ensure!(
            self.kind == "object"
                && !self.additional_properties
                && (1..=32).contains(&self.properties.len())
                && self.required.len() == self.properties.len()
                && self.required.iter().collect::<BTreeSet<_>>()
                    == self.properties.keys().collect::<BTreeSet<_>>(),
            "expected closed object with all fields required"
        );
        self.properties
            .iter()
            .map(|(name, p)| {
                ensure!(
                    field(name)
                        && matches!(p.kind.as_str(), "string" | "number" | "integer" | "boolean")
                        && p.description
                            .as_ref()
                            .is_none_or(|s| s.chars().count() <= 512),
                    "invalid property {name}"
                );
                Ok((name.clone(), p.kind.clone()))
            })
            .collect()
    }
    // Only report declared field names. Never echo arbitrary keys or
    // values from a provider's invalid output into run history.
    pub fn invalid_fields(&self, value: &Value) -> Vec<String> {
        self.properties
            .iter()
            .filter(|(name, prop)| {
                let Ok(kind) = scalar(&value[name.as_str()]) else {
                    return true;
                };
                prop.kind != kind && !(prop.kind == "number" && kind == "integer")
            })
            .map(|(name, _)| name.clone())
            .collect()
    }
    pub fn check(&self, value: &Value) -> Result<()> {
        self.validate_at(value, "inputData")
    }
    pub fn validate_at(&self, value: &Value, path: &str) -> Result<()> {
        ensure!(
            serde_json::to_vec(value)?.len() <= MAX_VALUE,
            Issue::new("value_too_large", path, "Value exceeds 64 KiB.")
        );
        let fields = value
            .as_object()
            .ok_or_else(|| Issue::new("incompatible-schema", path, "Expected an object."))?;
        let expected = self.shape().map_err(|_| invalid_schema(path))?;
        ensure!(
            fields.len() <= 32 && fields.keys().all(|key| field(key)),
            Issue::new(
                "incompatible-schema",
                path,
                "Expected up to 32 named scalar fields."
            )
        );
        let actual = fields
            .iter()
            .map(|(key, v)| (key.clone(), scalar(v).unwrap_or("invalid").to_owned()))
            .collect::<Shape>();
        ensure!(
            compatible(&expected, &actual).is_ok(),
            Issue::new(
                "incompatible-schema",
                path,
                "The value does not match the declared schema."
            )
            .schema(&expected, &actual)
        );
        Ok(())
    }
}

/// Runtime references use offsets only within this plan. The public projection
/// resolves them back to node IDs and preserves relative vs named addressing.
#[derive(Debug)]
pub struct Reference {
    index: Option<usize>,
    path: String,
    via: &'static str,
}
#[derive(Debug)]
pub enum Part {
    Text(String),
    Ref(Reference),
}
#[derive(Debug)]
pub enum Expr {
    Literal(Value),
    Ref(Reference),
    Template(Vec<Part>),
}
#[derive(Debug)]
pub enum Op {
    Map(BTreeMap<String, Expr>),
    Agent {
        agent: String,
        schema: Schema,
        launch: Option<Box<AgentToolLaunchSelection>>,
    },
}
#[derive(Debug)]
pub struct Step {
    pub id: String,
    pub op: Op,
}
#[derive(Debug)]
pub struct Plan {
    pub doc: Definition,
    pub steps: Vec<Step>,
}

struct Sources<'a> {
    initial: &'a Shape,
    prior: &'a BTreeMap<String, (usize, Shape)>,
    previous: Option<&'a str>,
}
impl Sources<'_> {
    fn resolve(
        &self,
        via: &'static str,
        step: Option<&str>,
        key: &str,
        issue: Issue,
    ) -> Result<(Reference, String)> {
        let (index, fields) = match step {
            Some(id) => {
                let (i, shape) = self.prior.get(id).ok_or_else(|| issue.clone())?;
                (Some(*i), shape)
            }
            None => (None, self.initial),
        };
        let kind = fields.get(key).ok_or(issue)?;
        Ok((
            Reference {
                index,
                path: key.to_owned(),
                via,
            },
            kind.clone(),
        ))
    }
    fn compile(&self, src: &Source, id: &str, path: &str) -> Result<(Expr, String)> {
        let invalid = || {
            Issue::new(
                "invalid-map-reference",
                path,
                "Use a field from the input or an earlier step.",
            )
            .step(id)
        };
        Ok(match src {
            Source::Literal { value } => {
                let kind = scalar(value).map_err(|_| {
                    Issue::new("invalid-value", path, "Expected a finite scalar value.").step(id)
                })?;
                (Expr::Literal(value.clone()), kind.into())
            }
            Source::Initial { init, path: key } => {
                ensure!(*init, invalid());
                let (r, kind) = self.resolve(
                    "initData",
                    None,
                    key,
                    invalid().reference(&format!("initData.{key}")),
                )?;
                (Expr::Ref(r), kind)
            }
            Source::Step { step, path: key } => {
                let (r, kind) = self.resolve(
                    "step",
                    Some(step),
                    key,
                    invalid().reference(&format!("{step}.{key}")),
                )?;
                (Expr::Ref(r), kind)
            }
            Source::Template { template } => {
                ensure!(
                    !template.is_empty() && template.chars().count() <= 8192,
                    Issue::new("invalid-template", path, "Expected 1 to 8192 characters.").step(id)
                );
                let mut parts = Vec::new();
                let mut tail = template.as_str();
                while let Some((literal, rest)) = tail.split_once("${") {
                    let (expr, next) = rest.split_once('}').ok_or_else(invalid)?;
                    let segments = expr.split('.').collect::<Vec<_>>();
                    let (via, name, key) = match segments.as_slice() {
                        ["initData", key] => ("initData", None, *key),
                        ["inputData", key] => ("inputData", self.previous, *key),
                        ["stepResults", step, key] => ("stepResults", Some(*step), *key),
                        _ => return Err(invalid().reference(expr).into()),
                    };
                    let (r, kind) = self.resolve(via, name, key, invalid().reference(expr))?;
                    ensure!(
                        kind == "string",
                        Issue::new(
                            "incompatible-schema",
                            path,
                            "Template substitutions must be strings."
                        )
                        .step(id)
                        .reference(expr)
                        .schema(
                            &Shape::from([(key.into(), "string".into())]),
                            &Shape::from([(key.into(), kind)])
                        )
                    );
                    parts.push(Part::Text(literal.to_owned()));
                    parts.push(Part::Ref(r));
                    tail = next;
                }
                parts.push(Part::Text(tail.to_owned()));
                (Expr::Template(parts), "string".into())
            }
        })
    }
}

fn invalid_schema(path: &str) -> Issue {
    Issue::new(
        "invalid-schema",
        path,
        "Expected a closed object of required scalar fields.",
    )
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

impl Plan {
    /// Compile independently of the role catalog so that saved definitions
    /// and accepted runs remain readable when roles change.
    pub fn parse(mut raw: Value) -> Result<Self> {
        ensure!(
            serde_json::to_vec(&raw)?.len() <= MAX_DEFINITION,
            Issue::new(
                "definition_too_large",
                "definition",
                "The document exceeds the byte limit."
            )
        );
        let nodes = raw
            .get_mut("graph")
            .and_then(Value::as_array_mut)
            .ok_or_else(|| Issue::new("invalid-graph", "graph", "Expected an array of steps."))?;
        ensure!(
            (1..=16).contains(&nodes.len()),
            Issue::new("invalid-graph", "graph", "Expected 1 to 16 steps.")
        );
        let mut seen = BTreeSet::new();
        for (i, node) in nodes.iter_mut().enumerate() {
            let path = format!("graph.{i}");
            let id = node["id"]
                .as_str()
                .filter(|s| identifier(s))
                .ok_or_else(|| {
                    Issue::new(
                        "invalid-step-id",
                        format!("{path}.id"),
                        "Supply a stable step ID.",
                    )
                })?
                .to_owned();
            ensure!(
                seen.insert(id.clone()),
                Issue::new(
                    "duplicate-step-id",
                    format!("{path}.id"),
                    "Step IDs must be unique."
                )
            );
            ensure!(
                matches!(node["type"].as_str(), Some("agent" | "mapping")),
                Issue::new(
                    "unsupported_feature",
                    format!("{path}.type"),
                    "Unsupported workflow node."
                )
                .step(&id)
            );
            if let Some(v) = node.get_mut("mapConfig") {
                if let Some(s) = v.as_str() {
                    *v = parse_json(s.as_bytes()).map_err(|_| {
                        Issue::new(
                            "invalid-mapping",
                            format!("{path}.mapConfig"),
                            "Expected a JSON object with unique keys.",
                        )
                        .step(&id)
                    })?;
                }
                if let Some(fields) = v.as_object() {
                    for (key, source) in fields {
                        ensure!(
                            field(key),
                            Issue::new(
                                "invalid-field",
                                format!("{path}.mapConfig"),
                                "Invalid destination field."
                            )
                            .step(&id)
                        );
                        ensure!(
                            serde_json::from_value::<Source>(source.clone()).is_ok(),
                            Issue::new(
                                "invalid-mapping",
                                format!("{path}.mapConfig.{key}"),
                                "Choose exactly one value, reference or template."
                            )
                            .step(&id)
                        );
                    }
                }
            }
            if let Some(schema) = node.get("outputSchema") {
                serde_json::from_value::<Schema>(schema.clone())
                    .map_err(|_| invalid_schema(&format!("{path}.outputSchema")).step(&id))?;
            }
            serde_json::from_value::<Node>(node.clone()).map_err(|_| {
                Issue::new(
                    "invalid-step",
                    path,
                    "Check step fields and required parameters.",
                )
                .step(&id)
            })?;
        }
        for key in ["inputSchema", "outputSchema"] {
            serde_json::from_value::<Schema>(raw[key].clone()).map_err(|_| invalid_schema(key))?;
        }
        let doc: Definition = serde_json::from_value(raw.clone()).map_err(|_| {
            Issue::new(
                "invalid_definition",
                "definition",
                "Check required fields and remove unsupported properties.",
            )
        })?;
        // Reject lossy input (for example explicit null in an optional string).
        ensure!(
            serde_json::to_value(&doc)? == raw,
            Issue::new(
                "invalid_definition",
                "definition",
                "The document cannot be preserved without changes."
            )
        );
        ensure!(
            identifier(&doc.id),
            Issue::new("invalid-id", "id", "Invalid workflow key.")
        );
        ensure!(
            doc.description
                .as_ref()
                .is_none_or(|d| d.chars().count() <= 512),
            Issue::new(
                "invalid-description",
                "description",
                "Description exceeds 512 characters."
            )
        );
        let initial = doc
            .input_schema
            .shape()
            .map_err(|_| invalid_schema("inputSchema"))?;
        let mut previous = initial.clone();
        let mut prior = BTreeMap::new();
        let mut steps: Vec<Step> = vec![];
        let mut count = 0;
        for (i, node) in doc.graph.iter().enumerate() {
            let (id, description) = match node {
                Node::Agent {
                    id, description, ..
                }
                | Node::Mapping {
                    id, description, ..
                } => (id, description),
            };
            let path = format!("graph.{i}");
            ensure!(
                description
                    .as_ref()
                    .is_none_or(|d| d.chars().count() <= 512),
                Issue::new(
                    "invalid-description",
                    format!("{path}.description"),
                    "Description exceeds 512 characters."
                )
                .step(id)
            );
            let (op, shape) = match node {
                Node::Agent {
                    agent_id,
                    launch,
                    output_schema,
                    ..
                } => {
                    count += 1;
                    ensure!(
                        count <= 4,
                        Issue::new(
                            "agent-limit",
                            &path,
                            "At most four agent steps are supported."
                        )
                        .step(id)
                    );
                    ensure!(
                        !agent_id.is_empty() && agent_id.chars().count() <= 256,
                        Issue::new(
                            "invalid-agent",
                            format!("{path}.agentId"),
                            "Expected a role identifier."
                        )
                        .step(id)
                    );
                    let expected = Shape::from([("prompt".into(), "string".into())]);
                    if compatible(&expected, &previous).is_err() {
                        let mut issue = Issue::new(
                            "incompatible-schema",
                            &path,
                            "Map the preceding output to a single string field named prompt.",
                        )
                        .step(id)
                        .schema(&expected, &previous);
                        if let Some(Step {
                            op: Op::Agent { schema, .. },
                            ..
                        }) = steps.last()
                        {
                            issue.actual = Some(schema.required.clone());
                        }
                        return Err(issue.into());
                    }
                    let schema = output_schema.clone().unwrap_or_else(Schema::text);
                    let shape = schema
                        .shape()
                        .map_err(|_| invalid_schema(&format!("{path}.outputSchema")).step(id))?;
                    if let Some(k) = shape.keys().find(|k| {
                        matches!(k.as_str(), "schemaValid" | "fallbackUsed" | "artifacts")
                    }) {
                        return Err(Issue::new(
                            "reserved-output-field",
                            format!("{path}.outputSchema.properties.{k}"),
                            "This field is reserved by Task results.",
                        )
                        .step(id)
                        .into());
                    }
                    (
                        Op::Agent {
                            agent: agent_id.clone(),
                            schema,
                            launch: launch
                                .as_ref()
                                .map(|v| compile_launch(v, &path, id))
                                .transpose()?,
                        },
                        shape,
                    )
                }
                Node::Mapping { map, .. } => {
                    ensure!(
                        (1..=32).contains(&map.len()),
                        Issue::new(
                            "invalid-mapping",
                            format!("{path}.mapConfig"),
                            "Map 1 to 32 fields."
                        )
                        .step(id)
                    );
                    let sources = Sources {
                        initial: &initial,
                        prior: &prior,
                        previous: steps.last().map(|s| s.id.as_str()),
                    };
                    let mut fields = BTreeMap::new();
                    let mut shape = Shape::new();
                    for (key, src) in map {
                        let (expr, kind) =
                            sources.compile(src, id, &format!("{path}.mapConfig.{key}"))?;
                        fields.insert(key.clone(), expr);
                        shape.insert(key.clone(), kind);
                    }
                    (Op::Map(fields), shape)
                }
            };
            prior.insert(id.clone(), (i, shape.clone()));
            previous = shape;
            steps.push(Step { id: id.clone(), op });
        }
        ensure!(
            count > 0,
            Issue::new("invalid-graph", "graph", "Expected at least one agent.")
        );
        let expected = doc
            .output_schema
            .shape()
            .map_err(|_| invalid_schema("outputSchema"))?;
        ensure!(
            compatible(&expected, &previous).is_ok(),
            Issue::new(
                "incompatible-schema",
                "outputSchema",
                "The last step must produce the declared output."
            )
            .schema(&expected, &previous)
        );
        Ok(Self { doc, steps })
    }

    pub fn resource_issues(&self, host: &dyn crate::Host) -> Vec<Issue> {
        self.steps
            .iter()
            .enumerate()
            .filter_map(|(i, s)| match &s.op {
                Op::Agent { agent, .. }
                    if !AGENTS.contains(&agent.as_str()) || !host.role_available(agent) =>
                {
                    Some(
                        Issue::new(
                            "missing-reference",
                            format!("graph.{i}.agentId"),
                            "The selected role is unavailable.",
                        )
                        .step(&s.id),
                    )
                }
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
        self.steps
            .iter()
            .filter(|s| matches!(s.op, Op::Agent { .. }))
            .count()
    }
    pub fn summary(&self) -> Value {
        json!({"steps":self.steps.iter().map(|s|&s.id).collect::<Vec<_>>(),
            "requires":["task_create","task_schedule_manage"],
            "agents":self.agent_count(),
            "connections":self.connections(),
            "dependencies":self.steps.iter().filter_map(|s|match &s.op {
                Op::Agent{agent,..}=>Some(json!({"stepId":s.id,"agentId":agent,"effect":"task","version":1})),_=>None,
            }).collect::<Vec<_>>()})
    }

    // Each target field has one transformation and zero or more ordered
    // sources. Text, literal values and labels live only in the definition.
    fn connections(&self) -> Vec<Value> {
        let source = |index: Option<usize>, path: &str, via: &str| {
            let id = index.map(|i| self.steps[i].id.as_str());
            json!({"kind":if id.is_some(){"step"}else{"input"},"stepId":id,"path":path,"via":via})
        };
        let resolve = |r: &Reference| source(r.index, &r.path, r.via);
        let mut connections = vec![];
        for (i, step) in self.steps.iter().enumerate() {
            let mut connect = |path: &str, kind: &str, sources: Vec<Value>| {
                connections.push(
                    json!({"target":{"stepId":step.id,"path":path},"kind":kind,"sources":sources}),
                );
            };
            match &step.op {
                Op::Agent { .. } => connect(
                    "prompt",
                    "inputData",
                    vec![source(i.checked_sub(1), "prompt", "inputData")],
                ),
                Op::Map(fields) => {
                    for (key, expr) in fields {
                        match expr {
                            Expr::Literal(_) => connect(key, "value", vec![]),
                            Expr::Ref(r) => connect(key, r.via, vec![resolve(r)]),
                            Expr::Template(parts) => connect(
                                key,
                                "template",
                                parts
                                    .iter()
                                    .filter_map(|part| match part {
                                        Part::Ref(r) => Some(resolve(r)),
                                        Part::Text(_) => None,
                                    })
                                    .collect(),
                            ),
                        }
                    }
                }
            }
        }
        for key in &self.doc.output_schema.required {
            connections.push(
                json!({"target":{"kind":"output","path":key},"kind":"output",
                "sources":[source(self.steps.len().checked_sub(1),key,"output")]}),
            );
        }
        connections
    }
}

pub fn mapping(
    fields: &BTreeMap<String, Expr>,
    initial: &Value,
    outputs: &[Value],
) -> Result<Value> {
    let get = |idx: Option<usize>, key: &str| -> Result<&Value> {
        let object = match idx {
            Some(i) => outputs.get(i).context("missing step")?,
            None => initial,
        };
        object.get(key).context("invalid-map-reference")
    };
    let mut result = serde_json::Map::new();
    let mut size = 1;
    for (key, expr) in fields {
        let value = match expr {
            Expr::Literal(v) => v.clone(),
            Expr::Ref(r) => get(r.index, &r.path)?.clone(),
            Expr::Template(parts) => {
                let mut s = String::new();
                for part in parts {
                    let fragment = match part {
                        Part::Text(t) => t.as_str(),
                        Part::Ref(r) => {
                            get(r.index, &r.path)?.as_str().context("expected string")?
                        }
                    };
                    ensure!(s.len() + fragment.len() <= MAX_VALUE, "value_too_large");
                    s.push_str(fragment);
                }
                Value::String(s)
            }
        };
        size += serde_json::to_vec(&value)?.len() + key.len() + 4;
        ensure!(size <= MAX_VALUE, "value_too_large");
        result.insert(key.clone(), value);
    }
    Ok(Value::Object(result))
}

// Preserve duplicate-key diagnostics for raw artifact bytes and string mapConfig.
pub fn parse_json(bytes: &[u8]) -> Result<Value> {
    use serde::de::{self, Deserializer, MapAccess, SeqAccess, Visitor};
    struct Unique(Value);
    struct Check;
    impl<'de> Deserialize<'de> for Unique {
        fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
            d.deserialize_any(Check)
        }
    }
    impl<'de> Visitor<'de> for Check {
        type Value = Unique;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("JSON")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut a: A) -> std::result::Result<Unique, A::Error> {
            let mut out = serde_json::Map::new();
            while let Some(k) = a.next_key::<String>()? {
                if out.contains_key(&k) {
                    return Err(de::Error::custom("duplicate key"));
                }
                out.insert(k, a.next_value::<Unique>()?.0);
            }
            Ok(Unique(Value::Object(out)))
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut a: A) -> std::result::Result<Unique, A::Error> {
            let mut out = vec![];
            while let Some(v) = a.next_element::<Unique>()? {
                out.push(v.0)
            }
            Ok(Unique(Value::Array(out)))
        }
        fn visit_unit<E>(self) -> std::result::Result<Unique, E> {
            Ok(Unique(Value::Null))
        }
        fn visit_str<E>(self, v: &str) -> std::result::Result<Unique, E> {
            Ok(Unique(v.into()))
        }
        fn visit_bool<E>(self, v: bool) -> std::result::Result<Unique, E> {
            Ok(Unique(v.into()))
        }
        fn visit_i64<E>(self, v: i64) -> std::result::Result<Unique, E> {
            Ok(Unique(v.into()))
        }
        fn visit_u64<E>(self, v: u64) -> std::result::Result<Unique, E> {
            Ok(Unique(v.into()))
        }
        fn visit_f64<E>(self, v: f64) -> std::result::Result<Unique, E> {
            Ok(Unique(v.into()))
        }
    }
    ensure!(bytes.len() <= MAX_DEFINITION, "definition_too_large");
    Ok(serde_json::from_slice::<Unique>(bytes)?.0)
}
