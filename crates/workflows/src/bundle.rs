//! Resolve local names only at publication. Later runs read immutable scoped
//! revisions. The registry is flat even when definitions form a long chain.
use super::*;
use crate::{
    schema::Schema,
    service::{Revision, load, string},
};
use anyhow::{Context, ensure};
use pioneer_crud::{CrudStore, WORKFLOW_PAGE};

pub(super) type Pins = BTreeMap<String, Pin>;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(super) struct Pin {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub classifier: Option<Value>,
    pub workflow_id: String,
    pub revision: i64,
    pub key: String,
    pub input: Schema,
    pub output: Schema,
}
impl Pin {
    pub fn slot(&self) -> String {
        revision_key(&self.workflow_id, self.revision)
    }
    fn new(id: &str, revision: i64, doc: &graph::Definition) -> Self {
        Self {
            classifier: match doc.graph.as_slice() {
                [step] if step["type"] == "classifier" && step.get("questions").is_some() => {
                    let mut config = json!({"questions":step["questions"]});
                    for key in ["model", "options"] {
                        if let Some(v) = step.get(key) {
                            config[key] = v.clone()
                        }
                    }
                    Some(config)
                }
                _ => None,
            },
            workflow_id: id.into(),
            revision,
            key: doc.id.clone(),
            input: doc.input_schema.clone(),
            output: doc.output_schema.clone(),
        }
    }
}
fn invalid() -> Issue {
    Issue::new(
        "invalid-bundle",
        "bundle",
        "Use unique local keys and one definition per workflow in the package.",
    )
}
fn cycle() -> Issue {
    Issue::new(
        "workflow-cycle",
        "graph",
        "A workflow cannot call itself directly or through other workflows.",
    )
}
fn missing() -> Issue {
    Issue::new(
        "missing-workflow",
        "graph",
        "Use a local key or an accessible workflow ID and revision from the catalog.",
    )
}

fn references(doc: &Value) -> Vec<&Value> {
    let mut result = vec![];
    let mut todo: Vec<_> = doc["graph"].as_array().into_iter().flatten().collect();
    while let Some(node) = todo.pop() {
        match node["type"].as_str() {
            Some("workflow") => result.push(node),
            Some("classifier") if node.get("classifierId").is_some() => result.push(node),
            Some("loop" | "foreach") => todo.push(&node["step"]),
            Some("parallel" | "conditional") => {
                todo.extend(node["steps"].as_array().into_iter().flatten())
            }
            _ => {}
        }
    }
    result
}

// Published documents can share descendants. Visit each immutable revision
// once and check the logical workflow IDs too, including older revisions.
pub(super) async fn link(
    store: &CrudStore,
    scope: &Scope,
    plan: &mut Plan,
    root: Option<&str>,
    mut local: BTreeMap<String, (Pin, Plan)>,
) -> Result<()> {
    let mut todo: Vec<_> = plan.pins.values().cloned().collect();
    let mut edges = BTreeMap::<String, BTreeSet<String>>::new();
    if let Some(id) = root {
        edges.insert(
            id.into(),
            todo.iter().map(|p| p.workflow_id.clone()).collect(),
        );
    }
    // Validate every definition in the package, including transitive
    // dependencies of definitions that the root does not call.
    todo.extend(local.values().map(|(pin, _)| pin.clone()));
    while let Some(pin) = todo.pop() {
        let key = pin.slot();
        if plan.children.contains_key(&key) {
            continue;
        }
        let dep = if let Some((_, child)) = local.remove(&key) {
            child
        } else {
            let row = load(store, scope, &key, "revision").await?;
            ensure!(
                row.workflow_id == pin.workflow_id && row.version == pin.revision,
                "revision_corrupt"
            );
            Revision::decode(&row)?.compile()?
        };
        ensure!(
            Pin::new(&pin.workflow_id, pin.revision, &dep.doc) == pin,
            "revision_corrupt"
        );
        edges
            .entry(pin.workflow_id)
            .or_default()
            .extend(dep.pins.values().map(|p| p.workflow_id.clone()));
        todo.extend(dep.pins.values().cloned());
        plan.children.insert(key, dep);
    }
    let mut incoming = BTreeMap::<String, usize>::new();
    for (id, children) in &edges {
        incoming.entry(id.clone()).or_default();
        for child in children {
            *incoming.entry(child.clone()).or_default() += 1;
        }
    }
    let mut ready: Vec<_> = incoming
        .iter()
        .filter(|(_, n)| **n == 0)
        .map(|(id, _)| id.clone())
        .collect();
    let mut visited = 0;
    while let Some(id) = ready.pop() {
        visited += 1;
        for child in edges.get(&id).into_iter().flatten() {
            let count = incoming.get_mut(child).expect("counted edge");
            *count -= 1;
            if *count == 0 {
                ready.push(child.clone())
            }
        }
    }
    ensure!(visited == incoming.len(), cycle());
    Ok(())
}

impl WorkflowService {
    pub(super) async fn catalog_workflows(&self, scope: &Scope, args: &Value) -> Result<Value> {
        let mut out = vec![];
        let mut after = String::new();
        let q = args["query"].as_str().unwrap_or("").to_lowercase();
        loop {
            let rows = self
                .store
                .workflow_history(scope, "workflow", None, &after)
                .await?;
            for r in &rows {
                let h: Head = serde_json::from_str(&r.body)?;
                if h.archived
                    || !format!("{} {}", h.key, h.title).to_lowercase().contains(&q)
                    || args["ids"]
                        .as_array()
                        .is_some_and(|ids| !ids.iter().any(|id| id == &r.id || id == &h.key))
                {
                    continue;
                }
                out.push(
                    json!({"workflowId":r.id,"key":h.key,"title":h.title,"revision":r.version,
                    "revisions":(1..=r.version).rev().collect::<Vec<_>>() }),
                );
            }
            if rows.len() < WORKFLOW_PAGE as usize {
                break;
            }
            after = rows.last().context("empty batch")?.id.clone();
        }
        Ok(Value::Array(out))
    }

    pub(super) async fn compile_bundle(
        &self,
        scope: &Scope,
        raw: Value,
        args: &Value,
        root_pins: Pins,
        writes: &mut Vec<(Record, Option<i64>)>,
    ) -> Result<Plan> {
        let root_id = args["workflowId"].as_str();
        let mut docs = vec![raw];
        let mut prior = vec![root_pins];
        let mut targets = Vec::new();
        let mut keys = Pins::new();
        let mut ids = BTreeSet::new();
        if let Some(id) = root_id {
            ids.insert(id.to_owned());
        }
        for entry in args["bundle"]["workflows"].as_array().into_iter().flatten() {
            let (doc, id, revision, previous) = if let Some(doc) = entry.get("definition") {
                ensure!(
                    root_id.is_some() && entry.as_object().is_some_and(|o| o.len() == 3),
                    invalid()
                );
                let id = string(entry, "workflowId")?;
                let row = load(&self.store, scope, id, "workflow").await?;
                ensure!(
                    entry["expectedRevision"].as_i64() == Some(row.version),
                    "revision_conflict"
                );
                let h: Head = serde_json::from_str(&row.body)?;
                ensure!(!h.archived, "archived");
                ensure!(doc["id"] == h.key, "immutable_key");
                let base = Revision::decode(
                    &load(
                        &self.store,
                        scope,
                        &revision_key(id, row.version),
                        "revision",
                    )
                    .await?,
                )?
                .compile()?;
                (doc, id.to_owned(), row.version + 1, base.pins)
            } else {
                // Validation exposes the local key, never a fictitious saved ID.
                let id = if args.get("requestId").is_none() {
                    string(entry, "id")?.to_owned()
                } else {
                    format!("wf_{}", uuid::Uuid::new_v4().simple())
                };
                (entry, id, 1, Pins::new())
            };
            let parsed: graph::Definition =
                serde_json::from_value(doc.clone()).map_err(|_| invalid())?;
            ensure!(
                docs[0]["id"] != parsed.id && ids.insert(id.clone()),
                invalid()
            );
            let target = Pin::new(&id, revision, &parsed);
            ensure!(keys.insert(parsed.id, target.clone()).is_none(), invalid());
            targets.push(target);
            docs.push(doc.clone());
            prior.push(previous);
        }
        let tools = if docs.iter().any(|doc| program::uses_tools(&doc["graph"])) {
            self.host.catalog(&self.origin).await?
        } else {
            vec![]
        };
        let mut plans = vec![];
        let mut external = BTreeMap::<(String, Option<i64>), Pin>::new();
        for (doc, previous) in docs.iter().zip(prior) {
            let mut pins = Pins::new();
            for node in references(doc) {
                let name = string(
                    node,
                    if node["type"] == "classifier" {
                        "classifierId"
                    } else {
                        "workflowId"
                    },
                )
                .map_err(|_| missing())?;
                let requested = node
                    .get("revision")
                    .map(|v| v.as_i64().filter(|n| *n > 0).ok_or_else(missing))
                    .transpose()?;
                ensure!(Some(name) != root_id && name != docs[0]["id"], cycle());
                let step = string(node, "id")?;
                // Editing the parent alone must not retarget calls to a newer
                // child head, including calls originally written with local keys.
                let saved = previous
                    .get(step)
                    .filter(|p| name == p.key || name == p.workflow_id);
                let target = saved.map_or(name, |p| p.workflow_id.as_str());
                let key = (target.to_owned(), requested);
                let pin = if let Some(p) = keys.get(name) {
                    ensure!(requested.is_none_or(|r| r == p.revision), missing());
                    p.clone()
                } else if let Some(p) = saved.filter(|p| requested.is_none_or(|r| r == p.revision))
                {
                    p.clone()
                } else if let Some(p) = external.get(&key) {
                    p.clone()
                } else {
                    let head = load(&self.store, scope, target, "workflow")
                        .await
                        .map_err(|_| missing())?;
                    ensure!(
                        !serde_json::from_str::<Head>(&head.body)?.archived,
                        missing()
                    );
                    let rev = requested.unwrap_or(head.version);
                    let row = load(&self.store, scope, &revision_key(target, rev), "revision")
                        .await
                        .map_err(|_| missing())?;
                    let dep = Revision::decode(&row)?.compile()?;
                    let p = Pin::new(target, rev, &dep.doc);
                    external.insert(key, p.clone());
                    p
                };
                pins.insert(step.into(), pin);
            }
            let used = if program::uses_tools(&doc["graph"]) {
                tools.clone()
            } else {
                vec![]
            };
            let plan = Plan::compile_pinned(doc.clone(), used, pins)?;
            plan.require_resources(&*self.host)?;
            plans.push(plan);
        }
        let mut root = plans.remove(0);
        let mut local = BTreeMap::new();
        // Publication is a single compare-and-swap with the root, receipt,
        // optional first run and grants. No I/O or compilation inside the lock.
        for (pin, child) in targets.into_iter().zip(plans) {
            let id = &pin.workflow_id;
            let rev = pin.revision;
            let document = serde_json::to_string(&child.doc)?;
            let head = Head {
                origin: self.origin.clone(),
                key: pin.key.clone(),
                title: child
                    .doc
                    .description
                    .clone()
                    .unwrap_or_else(|| pin.key.clone()),
                archived: false,
                agents: child.agent_count(),
                digest: Revision::digest(&document, &child.pins)?,
            };
            let mut row = record(
                scope,
                "workflow",
                id,
                id,
                rev,
                serde_json::to_string(&head)?,
                false,
            );
            row.pending_card = false;
            writes.push((row, (rev > 1).then_some(rev - 1)));
            writes.push((
                record(
                    scope,
                    "revision",
                    &pin.slot(),
                    id,
                    rev,
                    Revision::encode(scope, document, &child.tools, &child.pins)?,
                    false,
                ),
                None,
            ));
            local.insert(pin.slot(), (pin, child));
        }
        link(&self.store, scope, &mut root, root_id, local).await?;
        root.require_resources(&*self.host)?;
        Ok(root)
    }
}
