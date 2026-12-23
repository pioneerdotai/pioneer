//! A fork is a new run admitted at a verified checkpoint. Only successful
//! immutable values are shared. Dispatch claims, permissions and waits are local.
use super::*;
use crate::graph::Step;
use anyhow::{Context, ensure};
use pioneer_crud::CrudStore;

#[derive(Serialize, Deserialize, Clone)]
struct ResultRef {
    // Always point straight to the producing run, including across repeated forks.
    run_id: String,
    digest: String,
    executor: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Fork {
    source_run_id: String,
    source_revision: i64,
    source: Origin,
    source_card: Value,
    checkpoint_id: usize,
    target: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    item_index: Option<usize>,
    values: BTreeMap<String, ResultRef>,
    overrides: Value,
}

fn digest(value: &Value) -> String {
    let mut stable = value.clone();
    stable.sort_all_objects();
    hash(&[&stable.to_string()])
}

impl Fork {
    pub fn inherits(&self, path: &str) -> bool {
        self.values.contains_key(path)
    }

    pub fn summary(&self) -> Value {
        json!({"sourceRunId":self.source_run_id,"sourceRevision":self.source_revision,
            "sourceThreadId":self.source.thread,"sourceTurnId":self.source.turn,
            "sourceItemId":format!("workflow:{}",self.source_run_id),"sourceCard":self.source_card,
            "checkpointId":self.checkpoint_id,"targetPath":self.target,"itemIndex":self.item_index})
    }

    fn remember(&mut self, source: &Run, id: &str) -> Result<()> {
        let value = source.result(id)?.context("checkpoint_unavailable")?;
        let reference = source
            .fork
            .as_ref()
            .and_then(|f| f.values.get(id))
            .cloned()
            .unwrap_or_else(|| ResultRef {
                run_id: self.source_run_id.clone(),
                digest: digest(value),
                executor: source
                    .launches
                    .iter()
                    .find(|l| l.step == id)
                    .map(|l| digest(&executor(&l.ticket)))
                    .or_else(|| {
                        source.executions.get(id)?.program.as_ref()?["runtimeImage"]
                            .as_str()
                            .map(str::to_owned)
                    }),
            });
        self.values.insert(id.to_owned(), reference);
        Ok(())
    }
}

impl Run {
    // The same branch value moves from partial to the joined object. Keep
    // references outside user JSON so a literal null or object cannot forge one.
    fn visit_inherited(&mut self, mut visit: impl FnMut(&str, &mut Value)) {
        let Some(fork) = &self.fork else { return };
        for (id, value) in self.ids.iter().zip(&mut self.outputs) {
            if fork.inherits(id) {
                visit(id, value);
            } else if self.blocks.contains_key(id)
                && let Some(children) = value.as_object_mut()
            {
                for (key, child) in children {
                    if fork.inherits(key) {
                        visit(key, child);
                    }
                }
            }
        }
        for (key, value) in &mut self.partial {
            if fork.inherits(key) {
                visit(key, value);
            }
        }
    }

    pub(super) fn stored_body(&mut self) -> Result<String> {
        if self.fork.is_none() {
            return Ok(serde_json::to_string(self)?);
        }
        let mut values = BTreeMap::new();
        self.visit_inherited(|id, value| {
            values.insert(id.to_owned(), value.take());
        });
        let mut nested = BTreeMap::new();
        for (rid, frame) in &mut self.batch.frames {
            if frame.fork.is_none() {
                continue;
            }
            let mut slots = BTreeMap::new();
            frame.visit_inherited(|id, v| {
                slots.insert(id.to_owned(), v.take());
            });
            nested.insert(rid.clone(), slots);
        }
        let encoded = serde_json::to_string(self);
        for (rid, mut slots) in nested {
            self.batch
                .frames
                .get_mut(&rid)
                .expect("same frame")
                .visit_inherited(|id, v| {
                    *v = slots.remove(id).expect("same nested checkpoint slots")
                });
        }
        self.visit_inherited(|id, value| {
            *value = values.remove(id).expect("same checkpoint slots")
        });
        Ok(encoded?)
    }

    pub(super) async fn hydrate(
        &mut self,
        store: &CrudStore,
        scope: &Scope,
        workflow: &str,
    ) -> Result<()> {
        self.hydrate_selected(store, scope, workflow, None).await
    }

    /// Reads need only the selected result and possibly the checkpoint
    /// referenced by its saved input. Worker/replay paths hydrate all slots.
    pub(super) async fn hydrate_result(
        &mut self,
        store: &CrudStore,
        scope: &Scope,
        workflow: &str,
        args: &Value,
    ) -> Result<()> {
        if self.fork.is_none() {
            return Ok(());
        }
        let mut paths = BTreeSet::new();
        if let Some(path) = args["stepPath"].as_str() {
            paths.insert(path.to_owned());
            if args["includeInput"] == true
                && let Some(execution::SavedInput::Output(index)) = self.step_inputs.get(path)
            {
                paths.insert(
                    self.ids
                        .get(*index)
                        .context("checkpoint_unavailable")?
                        .clone(),
                );
            }
        } else if self.status == Status::Succeeded {
            let index = self
                .outputs
                .len()
                .checked_sub(1)
                .context("missing output")?;
            paths.insert(
                self.ids
                    .get(index)
                    .context("checkpoint_unavailable")?
                    .clone(),
            );
        }
        // A block may be inherited whole or assembled from inherited leaves.
        let mut selected = paths.clone();
        for (block, branches) in &self.blocks {
            if paths.contains(block) {
                selected.extend(branches.iter().map(|b| b.id.clone()));
            } else if branches.iter().any(|b| paths.contains(&b.id)) {
                selected.insert(block.clone());
            }
        }
        self.hydrate_selected(store, scope, workflow, Some(&selected))
            .await
    }

    async fn hydrate_selected(
        &mut self,
        store: &CrudStore,
        scope: &Scope,
        workflow: &str,
        selected: Option<&BTreeSet<String>>,
    ) -> Result<()> {
        let Some(fork) = &self.fork else {
            return Ok(());
        };
        let mut grouped = BTreeMap::<&str, Vec<(&str, &str)>>::new();
        for (id, reference) in &fork.values {
            if selected.is_some_and(|paths| !paths.contains(id)) {
                continue;
            }
            grouped
                .entry(&reference.run_id)
                .or_default()
                .push((id, &reference.digest));
        }
        let mut values = BTreeMap::new();
        for (run_id, keys) in grouped {
            let root_id = run_id.split_once(':').map_or(run_id, |(id, _)| id);
            let row = store
                .workflow_record(scope, root_id)
                .await?
                .filter(|r| r.kind == "run")
                .context("checkpoint_unavailable")?;
            let tree: Run = serde_json::from_str(&row.body).context("checkpoint_unavailable")?;
            let producer = if root_id == run_id {
                ensure!(row.workflow_id == workflow, "checkpoint_unavailable");
                &tree
            } else {
                tree.batch
                    .frames
                    .get(run_id)
                    .filter(|child| {
                        child
                            .batch
                            .address
                            .as_ref()
                            .is_some_and(|a| a.workflow_id == workflow)
                    })
                    .context("checkpoint_unavailable")?
            };
            for (id, expected) in keys {
                let value = producer
                    .result(id)
                    .context("checkpoint_unavailable")?
                    .context("checkpoint_unavailable")?;
                ensure!(digest(value) == expected, "checkpoint_unavailable");
                values.insert(id.to_owned(), value.clone());
            }
        }
        self.visit_inherited(|id, value| {
            if let Some(v) = values.remove(id) {
                *value = v;
            }
        });
        ensure!(values.is_empty(), "checkpoint_unavailable");
        Ok(())
    }

    pub(super) fn inherited(&self, id: &str) -> bool {
        self.fork.as_ref().is_some_and(|f| f.inherits(id))
    }
    pub(super) fn inherited_from(&self, path: &str) -> Option<Value> {
        let fork = self.fork.as_ref()?;
        let producer = fork.values.get(path);
        if producer.is_none()
            && !self
                .ids
                .iter()
                .take(fork.checkpoint_id)
                .any(|id| id == path)
        {
            return None;
        }
        let mut origin =
            json!({"runId":fork.source_run_id,"stepPath":path,"revision":fork.source_revision});
        if let Some(reference) = producer {
            origin["producerRunId"] = json!(reference.run_id);
        }
        Some(origin)
    }

    pub(super) fn override_for(&self, id: &str, key: &str) -> Option<&Value> {
        let fork = self.fork.as_ref()?;
        if fork.target == id {
            fork.overrides.get(key)
        } else {
            None
        }
    }

    // A block override replaces the common input, a leaf override replaces
    // only its own argument after any local mapping.
    pub(super) fn block_input(&self) -> Option<&Value> {
        self.branches()?;
        self.override_for(self.current()?, "inputData")
    }
    pub(super) fn mapped(&self, step: &Step, map: &graph::Mapping) -> Result<Value> {
        self.mapped_for(step, map, &step.id)
    }
    pub(super) fn mapped_for(&self, step: &Step, map: &graph::Mapping, id: &str) -> Result<Value> {
        graph::map_context(
            map,
            &self.input,
            &self.outputs,
            self.feedback(id)
                .or_else(|| self.override_for(&step.id, "inputData"))
                .or_else(|| self.block_input()),
            Some(&self.data.lookup(id)),
        )
    }
    pub(super) fn step_argument<'a>(&'a self, step: &Step) -> &'a Value {
        self.override_for(&step.id, "inputData")
            .filter(|_| self.feedback(&step.id).is_none())
            .or_else(|| step.local.as_ref().and_then(|m| self.partial.get(&m.id)))
            .or_else(|| self.feedback(&step.id))
            .or_else(|| self.block_input())
            .or_else(|| self.outputs.last())
            .unwrap_or(&self.input)
    }
    pub(super) fn check_input_at(
        &self,
        stage: &Step,
        step: &Step,
        outputs: &[Value],
    ) -> Result<()> {
        let common = self.override_for(&stage.id, "inputData");
        let mapped = step
            .local
            .as_ref()
            .and_then(|m| self.override_for(&m.id, "inputData"));
        step.check_input(
            &self.input,
            outputs,
            mapped.or(common),
            self.override_for(&step.id, "inputData"),
        )
    }
}

// Return only structural information. Values and launch tickets never go into
// the preview, the receipt, or the timeline.
fn incompatible(code: &'static str, message: &'static str, step: &str, at: usize) -> Issue {
    let mut issue = Issue::new(code, "checkpointId", message).step(step);
    issue
        .diagnostic
        .insert("suggestedCheckpointId".into(), json!(at));
    issue
        .diagnostic
        .insert("suggestedTargetPath".into(), json!(step));
    issue
}

fn members(stage: &Step) -> &[Step] {
    match &stage.op {
        Op::Parallel(children) => children,
        _ => std::slice::from_ref(stage),
    }
}

fn matches_target(s: &Step, id: &str) -> bool {
    s.id == id || s.local.as_ref().is_some_and(|m| m.id == id)
}

// Only display descriptions are immaterial. Leave prompts, mapping literals,
// user property names, versions and schemas intact.
fn normalized(node: &Value) -> Value {
    let mut v = node.clone();
    if let Some(obj) = v.as_object_mut() {
        obj.remove("description");
        if obj.get("type").and_then(Value::as_str) != Some("tripwire") {
            obj.remove("metadata");
        }
        if let Some(body) = obj.get_mut("step") {
            *body = normalized(body);
        }
        if let Some(local) = obj.get_mut("inputMapping") {
            *local = normalized(local);
        }
        if let Some(children) = obj.get_mut("steps").and_then(Value::as_array_mut) {
            for child in children {
                *child = normalized(child);
            }
        }
    }
    v.sort_all_objects();
    v
}

fn compatible_step(old: &Step, new: &Step) -> bool {
    if old.id != new.id || old.kind() != new.kind() {
        return false;
    }
    match (&old.op, &new.op) {
        (Op::Classifier(a), Op::Classifier(b)) => a == b,
        (Op::Workflow(a), Op::Workflow(b)) => a == b,
        (Op::Foreach { body: a, .. }, Op::Foreach { body: b, .. }) => {
            normalized(&a.doc.graph[0]) == normalized(&b.doc.graph[0])
                && compatible_step(&a.steps[0], &b.steps[0])
        }
        (Op::Tool(a), Op::Tool(b)) => a == b,
        (Op::Input(a), Op::Input(b)) => json!(a) == json!(b),
        (Op::Parallel(left), Op::Parallel(right)) => {
            left.len() == right.len() && left.iter().zip(right).all(|(a, b)| compatible_step(a, b))
        }
        _ => true,
    }
}

fn artifact_refs<'a>(value: &'a Value, out: &mut BTreeSet<(&'a str, &'a str)>) {
    match value {
        Value::Array(items) => {
            for item in items {
                artifact_refs(item, out);
            }
        }
        Value::Object(map) => {
            if let (Some(id), Some(version)) =
                (value["artifactId"].as_str(), value["versionId"].as_str())
            {
                out.insert((id, version));
            }
            for item in map.values() {
                artifact_refs(item, out);
            }
        }
        _ => {}
    }
}

pub(super) struct Prepared {
    pub workflow: String,
    pub head_version: i64,
    pub run_id: String,
    pub run: Run,
    pub preview: Value,
}

fn executor(ticket: &Value) -> Value {
    // The grant nonce, trigger time, turn and task IDs are unique per launch.
    // Compare the effective model and identity source, never the grant itself.
    json!([
        ticket["source_revision"],
        ticket["source_fingerprint"],
        ticket.pointer("/params/agentSpec/modelProvider"),
        ticket.pointer("/params/agentSpec/model"),
        ticket.pointer("/params/launch/execution/reasoning")
    ])
}

// Store only executor identities, never a reusable ticket. A nested workflow
// may have executed several models or images before its result was joined.
#[derive(Clone, Serialize, Deserialize, Eq, PartialEq, Ord, PartialOrd)]
pub(super) enum Executor {
    Decision {
        slot: Option<String>,
        step: String,
        fingerprint: String,
    },
    Agent {
        slot: Option<String>,
        step: String,
        fingerprint: String,
    },
    Image {
        language: String,
        image: String,
    },
}

impl Run {
    pub(super) fn item_executors(&self, root: &str) -> BTreeSet<Executor> {
        let mut used = self
            .batch
            .executors
            .values()
            .flatten()
            .cloned()
            .collect::<BTreeSet<_>>();
        let slot = self
            .batch
            .address
            .as_ref()
            .filter(|a| a.workflow_id != root)
            .map(|a| revision_key(&a.workflow_id, a.revision));
        for (id, profile) in &self.data.profiles {
            if self.success(id) {
                used.insert(Executor::Decision {
                    slot: slot.clone(),
                    step: id.clone(),
                    fingerprint: digest(profile),
                });
            }
        }
        for launch in &self.launches {
            if self.bindings.contains_key(&launch.step) {
                used.insert(Executor::Agent {
                    slot: slot.clone(),
                    step: launch.step.clone(),
                    fingerprint: digest(&executor(&launch.ticket)),
                });
            }
        }
        for p in self.executions.values().filter_map(|e| e.program.as_ref()) {
            if let (Some(language), Some(image)) =
                (p["language"].as_str(), p["runtimeImage"].as_str())
            {
                used.insert(Executor::Image {
                    language: language.into(),
                    image: image.into(),
                });
            }
        }
        used
    }

    fn matches_executor(&self, host: &dyn Host, used: &Executor) -> bool {
        match used {
            Executor::Decision {
                slot,
                step,
                fingerprint,
            } => {
                let owner = match slot {
                    Some(key) => self.batch.templates.get(key),
                    None => Some(self),
                };
                owner
                    .and_then(|r| r.data.profiles.get(step))
                    .is_some_and(|v| digest(v) == *fingerprint)
            }
            Executor::Image { language, image } => {
                host.code_image(language).as_ref() == Some(image)
            }
            Executor::Agent {
                slot,
                step,
                fingerprint,
            } => {
                let owner = match slot {
                    Some(key) => self.batch.templates.get(key),
                    None => Some(self),
                };
                owner.is_some_and(|r| {
                    r.launches
                        .iter()
                        .any(|l| l.step == *step && digest(&executor(&l.ticket)) == *fingerprint)
                })
            }
        }
    }
}

fn inherit_leaf(fork: &mut Fork, source: &Run, s: &Step) -> Result<()> {
    if let Some(local) = &s.local {
        fork.remember(source, &local.id)?;
    }
    fork.remember(source, &s.id)
}

impl Fork {
    fn select(&mut self, source: &Run, old: &Plan, plan: &Plan, input: &Value) -> Result<()> {
        let n = plan
            .steps
            .iter()
            .position(|s| {
                s.id == self.target || members(s).iter().any(|c| matches_target(c, &self.target))
            })
            .ok_or_else(|| {
                Issue::new(
                    "unknown_step",
                    "targetPath",
                    "Choose an existing step in the requested revision.",
                )
            })?;
        if source.early_exit.is_some() && n >= source.outputs.len() {
            return Err(incompatible(
                "checkpoint_unavailable",
                "Restart at or before the early exit.",
                &self.target,
                n,
            )
            .into());
        }
        if n > 0 && (input != &source.input || old.doc.input_schema.0 != plan.doc.input_schema.0) {
            return Err(incompatible(
                "checkpoint_incompatible",
                "The initial input or input schema changed.",
                &plan.steps[0].id,
                0,
            )
            .into());
        }
        for (i, step) in plan.steps[..n].iter().enumerate() {
            if i >= source.outputs.len() {
                return Err(incompatible(
                    "checkpoint_unavailable",
                    "The source never completed this step.",
                    &step.id,
                    i,
                )
                .into());
            }
            if !old
                .steps
                .get(i)
                .is_some_and(|prev| compatible_step(prev, step))
                || normalized(&old.doc.graph[i]) != normalized(&plan.doc.graph[i])
            {
                return Err(incompatible(
                    "checkpoint_incompatible",
                    "A dependency changed. Restart at this step.",
                    &step.id,
                    i,
                )
                .into());
            }
            for leaf in members(step) {
                if !source.skipped(&leaf.id) {
                    inherit_leaf(self, source, leaf).map_err(|_| {
                        incompatible(
                            "checkpoint_unavailable",
                            "A saved output is unavailable.",
                            &step.id,
                            i,
                        )
                    })?;
                }
            }
        }
        if n != self.checkpoint_id {
            return Err(incompatible(
                "checkpoint_mismatch",
                "Use the checkpoint immediately before the target.",
                &self.target,
                n,
            )
            .into());
        }
        let stage = &plan.steps[n];
        let selected = members(stage).iter().find(|s| s.id == self.target);
        if let Some(answer) = self.overrides.get("resumeData") {
            let Some(Step {
                op: Op::Input(question),
                ..
            }) = selected
            else {
                return Err(Issue::new("invalid_resume_data","overrides.resumeData","Only input steps accept data answers. Approvals require a fresh human decision.").into());
            };
            ensure!(
                !question.message(),
                Issue::new(
                    "invalid_resume_data",
                    "overrides.resumeData",
                    "A timeline message requires a fresh human reply."
                )
            );
            ensure!(
                !question.expired(),
                Issue::new(
                    "suspension_expired",
                    "overrides.resumeData",
                    "This question has expired."
                )
                .step(&self.target)
            );
            ensure!(
                question.schema.check(answer).is_ok(),
                Issue::new(
                    "invalid_resume_data",
                    "overrides.resumeData",
                    "The answer does not match the question schema."
                )
                .step(&self.target)
            );
        }
        let Op::Parallel(children) = &stage.op else {
            return Ok(());
        };
        if self.target == stage.id {
            return Ok(());
        }
        let mut snapshot = source.data.lookup(&stage.id);
        snapshot["state"] = source.data.state_at(n)?;
        let skipped =
            plan.skipped_context(stage, input, &source.outputs[..n], None, Some(&snapshot));
        if children
            .iter()
            .any(|s| matches_target(s, &self.target) && skipped.contains(&s.id))
        {
            return Err(incompatible(
                "target_skipped",
                "The condition excludes this branch. Select the block or change its input.",
                &stage.id,
                n,
            )
            .into());
        }
        // Each sibling reads the same pre-join state. Restore its updates by stable ID.
        let Some(previous) = old
            .steps
            .get(n)
            .filter(|s| s.id == stage.id && s.kind() == stage.kind())
        else {
            return Ok(());
        };
        if input != &source.input
            || old.doc.input_schema.0 != plan.doc.input_schema.0
            || source.override_for(&stage.id, "inputData").is_some()
        {
            return Ok(());
        }
        for (j, child) in children.iter().enumerate() {
            if matches_target(child, &self.target)
                || skipped.contains(&child.id)
                || !source.success(&child.id)
            {
                continue;
            }
            let Some((k, prior)) = members(previous)
                .iter()
                .enumerate()
                .find(|(_, p)| p.id == child.id)
            else {
                continue;
            };
            if compatible_step(prior, child)
                && normalized(&old.doc.graph[n]["steps"][k])
                    == normalized(&plan.doc.graph[n]["steps"][j])
                && previous.predicates.as_ref().map(|ps| &ps[k])
                    == stage.predicates.as_ref().map(|ps| &ps[j])
            {
                inherit_leaf(self, source, child).map_err(|_| {
                    incompatible(
                        "checkpoint_unavailable",
                        "A branch output is unavailable.",
                        &stage.id,
                        n,
                    )
                })?;
            }
        }
        Ok(())
    }
}

impl Run {
    fn check_context_dependencies(&self, source: &Run, plan: &Plan) -> Result<()> {
        fn read<'a>(mut v: &'a Value, path: &[String]) -> Option<&'a Value> {
            for k in path {
                v = if v.is_array() {
                    v.get(k.parse::<usize>().ok()?)?
                } else {
                    v.get(k)?
                };
            }
            Some(v)
        }
        let fork = self.fork.as_ref().context("missing fork")?;
        for (i, stage) in plan.steps.iter().enumerate().take(fork.checkpoint_id + 1) {
            let inherited =
                |id: &str| fork.inherits(id) || fork.item_index.is_some() && id == fork.target;
            let reuse = members(stage).iter().any(|s| inherited(&s.id));
            if i == fork.checkpoint_id && !reuse {
                continue;
            }
            let mut paths = stage.context_paths();
            for step in members(stage).iter().filter(|s| inherited(&s.id)) {
                if let Some(nested) = source.data.nested_paths.get(&step.id) {
                    paths.extend(nested.iter().cloned());
                }
            }
            if let Op::Parallel(branches) = &stage.op {
                for step in branches.iter().filter(|s| inherited(&s.id)) {
                    paths.extend(step.context_paths());
                }
            }
            if paths.is_empty() {
                continue;
            }
            let mut before = source.data.lookup(&stage.id);
            before["state"] = source.data.state_at(i)?;
            let mut after = self.data.lookup(&stage.id);
            after["state"] = self.data.state_at(i)?;
            for path in paths {
                // Attempt facts travel with the accepted result. Provider,
                // model and image identity are checked independently.
                if path[0] == "systemContext"
                    && path
                        .get(1)
                        .is_some_and(|k| matches!(k.as_str(), "step" | "execution" | "time"))
                {
                    continue;
                }
                if read(&before, &path) != read(&after, &path) {
                    return Err(incompatible("checkpoint_incompatible","A referenced context or state value changed. Restart at the consuming step.",&stage.id,i).into());
                }
            }
        }
        Ok(())
    }

    fn restore_prefix(&mut self, source: &Run, plan: &Plan) -> Result<()> {
        let fork = self.fork.as_ref().context("missing fork")?;
        let n = fork.checkpoint_id;
        self.data
            .configure(plan, &fork.overrides, Some(&source.data))?;
        self.data.merge(
            plan,
            source
                .data
                .changes
                .iter()
                .filter(|c| c.boundary <= n)
                .cloned()
                .collect(),
            n,
        )?;
        self.data.changes = source
            .data
            .changes
            .iter()
            .filter(|c| c.boundary <= n)
            .cloned()
            .collect();
        self.outputs = source.outputs[..n].to_vec();
        for step in &plan.steps[..n] {
            if let Some(skipped) = source.decisions.get(&step.id) {
                self.decisions.insert(step.id.clone(), skipped.clone());
            }
            if self.blocks.contains_key(&step.id) {
                self.executions
                    .insert(step.id.clone(), execution::Execution::inherited());
            }
        }
        for id in fork.values.keys() {
            if let Some(paths) = source.data.nested_paths.get(id) {
                self.data.nested_paths.insert(id.clone(), paths.clone());
            }
            if let Some(a) = source.data.attempts.get(id) {
                self.data.attempts.insert(id.clone(), a.clone());
            }
            if let Some(changes) = source.data.pending.get(id) {
                if let Some(branch) = members(&plan.steps[n])
                    .iter()
                    .find(|branch| branch.id == *id)
                {
                    self.data.save_changes(plan, branch, changes.clone(), n)?;
                }
            }
            self.executions
                .insert(id.clone(), execution::Execution::inherited());
            if let Some(used) = source.batch.executors.get(id) {
                self.batch.executors.insert(id.clone(), used.clone());
            }
            if let Some(bindings) = source.batch.dependencies.get(id) {
                self.batch.dependencies.insert(id.clone(), bindings.clone());
            }
            if let Some(progress) = source.repetitions.get(id) {
                self.repetitions.insert(id.clone(), progress.clone());
            }
            if let Some(binding) = source.bindings.get(id) {
                // Retain the binding for result ACLs. The inherited execution
                // is already finished and can never be observed or cancelled.
                self.bindings.insert(id.clone(), binding.clone());
            }
            if let Some(v) = source.partial.get(id) {
                self.partial.insert(id.clone(), v.clone());
            }
        }
        let stage = &plan.steps[n];
        if let Op::Parallel(children) = &stage.op {
            for child in children.iter().filter(|s| fork.inherits(&s.id)) {
                let updates = source
                    .data
                    .changes
                    .iter()
                    .filter(|c| c.boundary == n + 1 && c.step == child.id)
                    .cloned()
                    .collect::<Vec<_>>();
                if !updates.is_empty() {
                    self.data.save_changes(plan, child, updates, n)?;
                }
                self.partial.insert(
                    child.id.clone(),
                    source
                        .result(&child.id)?
                        .context("checkpoint_unavailable")?
                        .clone(),
                );
            }
        }
        Ok(())
    }

    fn preview(&self, plan: &Plan, registry: &Plan) -> Result<Value> {
        let fork = self.fork.as_ref().context("missing fork")?;
        let mut reused = vec![];
        let mut repeat = vec![];
        let mut approvals = vec![];
        let mut conditional = vec![];
        let mut skipped = vec![];
        let mut effects = vec![];
        let mut repetitions = vec![];
        let mut unpinned = vec![];
        let mut outputs = self.outputs.clone();
        let mut known = true;
        for (i, stage) in plan.steps.iter().enumerate() {
            let before = i < fork.checkpoint_id;
            let excluded = if before {
                self.decisions.get(&stage.id).cloned().unwrap_or_default()
            } else if known {
                plan.skipped_context(
                    stage,
                    &self.input,
                    &outputs,
                    self.override_for(&stage.id, "inputData"),
                    Some(&self.data.lookup(&stage.id)),
                )
            } else {
                BTreeSet::new()
            };
            for step in members(stage) {
                if excluded.contains(&step.id) {
                    if let Some(local) = &step.local {
                        skipped.push(&local.id);
                    }
                    skipped.push(&step.id);
                    continue;
                }
                let list = if fork.inherits(&step.id) {
                    &mut reused
                } else {
                    &mut repeat
                };
                if let Some(local) = &step.local {
                    list.push(&local.id);
                }
                list.push(&step.id);
                if fork.inherits(&step.id) {
                    if matches!(step.op, Op::Code { .. })
                        && fork.values[&step.id].executor.is_none()
                    {
                        unpinned.push(&step.id);
                    }
                    continue;
                }
                if !known && stage.predicates.is_some() {
                    if let Some(local) = &step.local {
                        conditional.push(&local.id);
                    }
                    conditional.push(&step.id);
                }
                if step.repeat.is_some()
                    || step.retry.attempts.unwrap_or(0) > 0 && !matches!(step.op, Op::Input(_))
                {
                    repetitions.push(
                        json!({"stepPath":step.id,"loop":step.repeat,"retryConfig":step.retry}),
                    );
                }
                if step.executable().approval.is_some() {
                    approvals.push(step.id.clone());
                }
                if let Op::Workflow(pin) = &step.executable().op {
                    let mut todo = vec![pin.clone()];
                    let mut visited = BTreeSet::new();
                    while let Some(dep) = todo.pop() {
                        let key = dep.slot();
                        if !visited.insert(key.clone()) {
                            continue;
                        }
                        let child = registry
                            .children
                            .get(&key)
                            .context("missing pinned definition")?;
                        todo.extend(child.pins.values().cloned());
                        for sub in child.executables() {
                            let path = format!("{}/{}/{}", step.id, dep.workflow_id, sub.id);
                            if sub.approval.is_some() {
                                approvals.push(path.clone());
                            }
                            let mut effect = json!({"stepPath":path, "workflowId":dep.workflow_id,"revision":dep.revision});
                            match &sub.op {
                                Op::Tool(t) => {
                                    effect["toolId"] = json!(t.id);
                                    effect["effect"] = json!(t.effect);
                                }
                                Op::Classifier(_) | Op::Code { .. } | Op::Agent { .. } => {
                                    effect["effect"] = json!(sub.kind())
                                }
                                _ => continue,
                            }
                            effects.push(effect);
                        }
                    }
                }
                match &step.executable().op {
                    Op::Tool(t) => {
                        effects.push(json!({"stepPath":step.id,"toolId":t.id,"effect":t.effect}))
                    }
                    Op::Classifier(_) | Op::Code { .. } | Op::Agent { .. } | Op::Workflow(_) => {
                        effects.push(json!({"stepPath":step.id,"effect":step.executable().kind()}))
                    }
                    _ => {}
                }
                if known && !matches!(step.op, Op::Map(_)) {
                    self.check_input_at(stage, step, &outputs)?;
                }
            }
            if before {
                continue;
            }
            if known && let Op::Map(map) = &stage.op {
                if map.contextual() {
                    known = false;
                    continue;
                }
                let v = graph::evaluate(
                    stage,
                    map,
                    &self.input,
                    &outputs,
                    self.override_for(&stage.id, "inputData"),
                )?;
                outputs.push(v);
            } else {
                known = false;
            }
        }
        if known && let Some(v) = outputs.last() {
            plan.doc.output_schema.check(v)?;
        }
        let mut preview = json!({"preview":true,"valid":true,"issues":[],"revision":self.revision,"fork":fork.summary(),
            "reusedSteps":reused,"repeatedSteps":repeat,"conditionalSteps":conditional,
            "skippedSteps":skipped,"approvals":approvals,"effects":effects,"unverifiedRuntimeSteps":unpinned});
        if !repetitions.is_empty() {
            preview["repetitions"] = Value::Array(repetitions);
        }
        if let Some(index) = fork.item_index
            && let Some(group) = self.batch.groups.get(&fork.target)
        {
            preview["itemIndex"] = json!(index);
            preview["reusedItems"] = json!(
                group
                    .items
                    .iter()
                    .enumerate()
                    .filter_map(|(i, rid)| rid
                        .as_ref()
                        .map(|id| json!({"index":i,"childRunId":id})))
                    .collect::<Vec<_>>()
            );
            preview["repeatedItems"] = json!(
                group
                    .items
                    .iter()
                    .enumerate()
                    .filter_map(|(i, rid)| rid.is_none().then_some(i))
                    .collect::<Vec<_>>()
            );
        }
        let models = self
            .launches
            .iter()
            .chain(self.batch.templates.values().flat_map(|r| &r.launches))
            .map(|l| executor(&l.ticket))
            .collect::<Vec<_>>();
        // An unrelated progress update of the source should not invalidate
        // a preview. New reusable siblings or changed dependencies must.
        let signature = digest(&json!([
            self.revision,
            fork.source_run_id,
            fork.checkpoint_id,
            fork.target,
            fork.item_index,
            preview["reusedItems"],
            preview["repeatedItems"],
            preview["effects"],
            preview["approvals"],
            preview["skippedSteps"],
            &fork.values,
            &fork.overrides,
            &self.input,
            &self.data.profiles,
            self.batch
                .templates
                .iter()
                .map(|(key, r)| (key, &r.data.profiles))
                .collect::<BTreeMap<_, _>>(),
            models
        ]));
        preview["previewHash"] = json!(signature);
        Ok(preview)
    }
}

impl WorkflowService {
    pub(super) async fn prepare_fork(
        &self,
        scope: &Scope,
        args: &Value,
        actions: &mut Vec<pioneer_crud::AgentCommitInput>,
    ) -> Result<Prepared> {
        ensure!(
            self.host
                .authorize(&self.origin, "workflow_run_result")
                .await?
                == *scope,
            "access_denied"
        );
        let source_id = service::string(args, "sourceRunId")?;

        let row = service::load(&self.store, scope, source_id, "run").await?;
        let mut source: Run = serde_json::from_str(&row.body)?;
        let wf = &row.workflow_id;
        let head = service::load(&self.store, scope, wf, "workflow").await?;
        ensure!(
            !serde_json::from_str::<Head>(&head.body)?.archived,
            "archived"
        );
        let revision = args["revision"].as_i64().context("revision required")?;
        let plan = service::definition(&self.store, scope, wf, revision).await?;
        let old = if source.revision != revision {
            Some(service::definition(&self.store, scope, wf, source.revision).await?)
        } else {
            None
        };
        plan.require_resources(&*self.host)?;
        let run_id = service::new_run_id()?;
        let frames = std::mem::take(&mut source.batch.frames);
        let mut route = Vec::new();
        if args.get("childRunId").is_some() {
            ensure!(args["childRunId"] != source_id, nested_mismatch());
        }
        let mut cursor = args["childRunId"].as_str().unwrap_or(source_id);
        while cursor != source_id {
            let at = frames
                .get(cursor)
                .and_then(|child| child.batch.address.as_ref())
                .filter(|a| a.inherited_from.is_none())
                .ok_or_else(nested_mismatch)?;
            ensure!(
                route.len() < frames.len() && revision == source.revision,
                nested_mismatch()
            );
            route.push((cursor, at));
            cursor = &at.parent_run_id;
        }
        route.reverse();
        let root_args = level_args(args, &plan, route.first().map(|(_, a)| *a))?;
        let mut admission = Admission {
            scope,
            row: &row,
            registry: &plan,
            frames: &frames,
            nested: !route.is_empty(),
            actions,
        };
        let (mut run, mut preview) = self
            .prepare_level(
                &mut admission,
                &root_args,
                source_id,
                source,
                &plan,
                old.as_ref(),
                &run_id,
                None,
            )
            .await?;
        let mut previews = vec![];
        let mut parent_id = run_id.clone();
        let mut parent_plan = &plan;
        for (i, (rid, address)) in route.iter().copied().enumerate() {
            let child = &frames[rid];
            let sub = plan.frame_plan(&row, child)?;
            let next_args = level_args(args, sub, route.get(i + 1).map(|(_, a)| *a))?;
            let next_id = format!("{run_id}:replay_{i:020}");
            // Reusing earlier loop iterations also requires compatible pinned
            // executors and current access to their artifacts and Task results.
            if let Some(iteration) = address.iteration {
                for previous in frames.values().filter(|r| {
                    r.batch.address.as_ref().is_some_and(|a| {
                        a.parent_run_id == address.parent_run_id
                            && a.step_id == address.step_id
                            && a.iteration.is_some_and(|n| n < iteration)
                    })
                }) {
                    ensure!(
                        previous
                            .item_executors(wf)
                            .iter()
                            .all(|e| run.matches_executor(&*self.host, e)),
                        nested_mismatch()
                    );
                    let mut refs = BTreeSet::new();
                    artifact_refs(
                        previous.outputs.last().ok_or_else(nested_mismatch)?,
                        &mut refs,
                    );
                    for (id, version) in refs {
                        self.host.verify_artifact(&self.origin, id, version).await?;
                    }
                }
            }
            let parent = if i == 0 {
                &mut run
            } else {
                run.batch
                    .frames
                    .get_mut(&parent_id)
                    .ok_or_else(nested_mismatch)?
            };
            self.connect_replay(parent, parent_plan, address, &admission, &next_id)
                .await?;
            let parent = if i == 0 {
                &run
            } else {
                run.batch
                    .frames
                    .get(&parent_id)
                    .ok_or_else(nested_mismatch)?
            };
            let (mut restored, detail) = self
                .prepare_level(
                    &mut admission,
                    &next_args,
                    rid,
                    child.clone(),
                    sub,
                    None,
                    &next_id,
                    Some((&run, parent)),
                )
                .await?;
            let mut inherited = std::mem::take(&mut restored.batch.frames);
            run.batch.frames.append(&mut inherited);
            run.batch.frames.insert(next_id.clone(), restored);
            previews.push(detail);
            parent_id = next_id;
            parent_plan = sub;
        }
        if !previews.is_empty() {
            preview["childRunId"] = args["childRunId"].clone();
            preview["previewHash"] = json!(digest(&json!([
                preview["previewHash"],
                previews
                    .iter()
                    .map(|v| &v["previewHash"])
                    .collect::<Vec<_>>()
            ])));
            preview["nested"] = Value::Array(previews);
            run.batch.changed = Some(parent_id);
        }
        run.per_step = args["perStep"] == true;
        for child in run
            .batch
            .frames
            .values_mut()
            .filter(|child| !child.status.terminal())
        {
            child.per_step = run.per_step;
        }
        preview["perStep"] = json!(run.per_step);
        if run.per_step {
            preview["previewHash"] = json!(digest(&json!([preview["previewHash"], "perStep"])));
        }
        if let Some(expected) = args.get("previewHash") {
            ensure!(
                expected == &preview["previewHash"],
                Issue::new(
                    "preview_changed",
                    "previewHash",
                    "Recalculate the preview before continuing."
                )
            );
        }
        Ok(Prepared {
            workflow: wf.clone(),
            head_version: head.version,
            run_id,
            run,
            preview,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn prepare_level(
        &self,
        admission: &mut Admission<'_>,
        args: &Value,
        source_id: &str,
        mut source: Run,
        plan: &Plan,
        old: Option<&Plan>,
        run_id: &str,
        parents: Option<(&Run, &Run)>,
    ) -> Result<(Run, Value)> {
        let row = admission.row;
        let scope = admission.scope;
        let target = service::string(args, "targetPath")?;
        let wf = source
            .batch
            .address
            .as_ref()
            .map(|a| a.workflow_id.clone())
            .unwrap_or_else(|| row.workflow_id.clone());
        let wf = &wf;
        let revision = if parents.is_some() {
            source.revision
        } else {
            args["revision"].as_i64().context("revision required")?
        };
        let checkpoint_id = args["checkpointId"]
            .as_u64()
            .context("invalid checkpoint")? as usize;
        let input = args["overrides"]
            .get("initData")
            .unwrap_or(&source.input)
            .clone();
        plan.doc.input_schema.check(&input)?;
        let view = source.view(row);
        let mut fork = Fork {
            source_card: json!({"title":source.title,"status":source.status,"completed":view["completed"],"total":view["total"],"sequence":row.version}),
            source_run_id: source_id.into(),
            source_revision: source.revision,
            source: source.origin.clone(),
            checkpoint_id,
            target: target.into(),
            item_index: args["itemIndex"]
                .as_u64()
                .map(usize::try_from)
                .transpose()?,
            values: Default::default(),
            overrides: args["overrides"].clone(),
        };
        // A missing old reference beyond the chosen boundary must not
        // prevent an earlier restart. Narrow this in-memory copy only.
        if let Some(parent) = &mut source.fork {
            let mut needed = BTreeSet::new();
            for stage in &plan.steps {
                let at_target =
                    stage.id == target || members(stage).iter().any(|s| matches_target(s, target));
                for leaf in members(stage) {
                    if at_target && (target == stage.id || matches_target(leaf, target)) {
                        continue;
                    }
                    needed.insert(leaf.id.as_str());
                    if let Some(local) = &leaf.local {
                        needed.insert(local.id.as_str());
                    }
                }
                if at_target {
                    break;
                }
            }
            parent.values.retain(|id, _| needed.contains(id.as_str()));
        }
        source
            .hydrate(&self.store, scope, wf)
            .await
            .map_err(|error| {
                if error.to_string() == "checkpoint_unavailable" {
                    Issue::new(
                        "checkpoint_unavailable",
                        "sourceRunId",
                        "An inherited result is no longer available.",
                    )
                    .into()
                } else {
                    error
                }
            })?;
        fork.select(&source, old.unwrap_or(plan), plan, &input)?;
        // Nested replay promises isolation. A sibling that has already
        // dispatched work must have a reusable result before we can fork.
        if admission.nested
            && let Op::Parallel(children) = &plan.steps[checkpoint_id].op
            && plan.steps[checkpoint_id].id != target
        {
            for sibling in children {
                if !matches_target(sibling, target)
                    && !fork.inherits(&sibling.id)
                    && !source.skipped(&sibling.id)
                    && source.started_effect(&sibling.id)
                {
                    return Err(sibling_conflict(&sibling.id, checkpoint_id).into());
                }
            }
        }

        let tools = if plan
            .executables()
            .chain(plan.children.values().flat_map(Plan::executables))
            .any(|s| matches!(s.op, Op::Tool(_)))
        {
            self.host.catalog(&self.origin).await?
        } else {
            vec![]
        };
        for dep in plan.children.values() {
            for s in dep.executables() {
                if let Op::Tool(t) = &s.op
                    && !tools.contains(t)
                {
                    return Err(Issue::new(
                        "tool_changed",
                        &s.path,
                        "A tool required by the nested workflow has changed.",
                    )
                    .step(&s.id)
                    .into());
                }
            }
        }
        let mut artifacts = BTreeSet::new();
        artifact_refs(&input, &mut artifacts);
        artifact_refs(&args["overrides"], &mut artifacts);
        let mut checked = BTreeSet::new();
        for (i, stage) in plan.steps.iter().enumerate() {
            for leaf in members(stage) {
                if let Op::Tool(spec) = &leaf.executable().op
                    && !tools.contains(spec)
                {
                    return Err(incompatible(
                        "tool_changed",
                        "The pinned tool is unavailable or has changed.",
                        &stage.id,
                        i,
                    )
                    .step(&leaf.id)
                    .into());
                }
                if !fork.inherits(&leaf.id) {
                    continue;
                }
                if let Op::Code { language, .. } = &leaf.op
                    && let Some(pin) = &fork.values[&leaf.id].executor
                    && self.host.code_image(language).as_ref() != Some(pin)
                {
                    return Err(incompatible(
                        "checkpoint_incompatible",
                        "The sandbox image changed. Recompute this result on the current image.",
                        &stage.id,
                        i,
                    )
                    .step(&leaf.id)
                    .into());
                }
                for binding in source.result_bindings(&leaf.id) {
                    self.host
                        .authorize_binding(&self.origin, binding, "workflow_run_result")
                        .await
                        .map_err(|_| {
                            incompatible(
                                "access_denied",
                                "Access to a saved task result has been withdrawn.",
                                &stage.id,
                                i,
                            )
                            .step(&leaf.id)
                        })?;
                }
                for id in leaf
                    .local
                    .iter()
                    .map(|m| &m.id)
                    .chain(std::iter::once(&leaf.id))
                {
                    artifact_refs(
                        source.result(id)?.context("checkpoint_unavailable")?,
                        &mut artifacts,
                    );
                }
            }
            for (id, version) in std::mem::take(&mut artifacts) {
                if checked.insert((id, version)) {
                    self.host
                        .verify_artifact(&self.origin, id, version)
                        .await
                        .map_err(|err| {
                            if err.to_string() == "access_denied" {
                                incompatible(
                                    "access_denied",
                                    "Access to a referenced artifact was withdrawn.",
                                    &stage.id,
                                    i,
                                )
                            } else {
                                incompatible(
                                    "checkpoint_unavailable",
                                    "A referenced artifact version is unavailable.",
                                    &stage.id,
                                    i,
                                )
                            }
                        })?;
                }
            }
        }
        let title = plan
            .doc
            .description
            .clone()
            .unwrap_or_else(|| plan.doc.id.clone());
        let mut run = if let Some((root, parent)) = parents {
            let mut address = source.batch.address.clone().ok_or_else(nested_mismatch)?;
            address.parent_run_id = parent.data.base["run"]["id"]
                .as_str()
                .ok_or_else(nested_mismatch)?
                .to_owned();
            let selected = if address.inline {
                batch::ChildSource::Inline(plan)
            } else {
                batch::ChildSource::Pinned(revision_key(wf, source.revision))
            };
            let mut child = parent.instantiate_child(&root.batch, selected)?;
            child.batch.address = Some(address);
            child.input = input;
            child.fork = Some(fork);
            child
        } else {
            plan.prepare_run(
                &*self.host,
                &self.origin,
                revision,
                title,
                input,
                admission.actions,
                Some(fork),
            )
            .await?
        };
        run.resource_id = source.resource_id.clone();
        let fork = run.fork.as_ref().context("missing fork")?;
        for launch in run.launches.iter().filter(|l| fork.inherits(&l.step)) {
            let resolved = digest(&executor(&launch.ticket));
            if fork.values[&launch.step].executor.as_ref() != Some(&resolved) {
                let i = plan
                    .steps
                    .iter()
                    .position(|s| members(s).iter().any(|m| m.id == launch.step))
                    .context("unknown_step")?;
                return Err(incompatible(
                    "checkpoint_incompatible",
                    "The resolved agent or model changed.",
                    &plan.steps[i].id,
                    i,
                )
                .step(&launch.step)
                .into());
            }
        }
        for (i, stage) in plan.steps.iter().enumerate() {
            for leaf in members(stage).iter().filter(|s| fork.inherits(&s.id)) {
                if source
                    .batch
                    .executors
                    .get(&leaf.id)
                    .into_iter()
                    .flatten()
                    .any(|e| {
                        !parents
                            .map_or(&run, |(root, _)| root)
                            .matches_executor(&*self.host, e)
                    })
                {
                    return Err(incompatible(
                        "checkpoint_incompatible",
                        "A nested executor changed. Restart at this step.",
                        &stage.id,
                        i,
                    )
                    .step(&leaf.id)
                    .into());
                }
            }
        }
        for (i, stage) in plan.steps.iter().enumerate() {
            for leaf in members(stage).iter().filter(|s| fork.inherits(&s.id)) {
                let key = &leaf.executable().id;
                if source.data.profiles.get(key) != run.data.profiles.get(key) {
                    return Err(incompatible(
                        "checkpoint_incompatible",
                        "Decision profile changed.",
                        &stage.id,
                        i,
                    )
                    .into());
                }
            }
        }
        let needed = plan.invoked_slots(Some(fork));
        run.batch.templates.retain(|key, _| needed.contains(key));
        // Keep only the executor fingerprint for inherited actions. A
        // reference can never be used as a new Task launch or dispatch.
        run.launches.retain(|launch| {
            !fork.inherits(&launch.step)
                && !plan
                    .leaves()
                    .any(|s| s.executable().id == launch.step && fork.inherits(&s.id))
        });
        run.start_context(scope, wf, run_id, parents.map(|(_, parent)| parent));
        run.restore_prefix(&source, plan)?;
        run.check_context_dependencies(&source, plan)?;
        if let Some(index) = run.fork.as_ref().and_then(|f| f.item_index) {
            let stage = &plan.steps[checkpoint_id];
            let bad = || {
                incompatible(
                    "checkpoint_incompatible",
                    "Select an existing foreach item with the same input and pinned body.",
                    target,
                    checkpoint_id,
                )
            };
            let step = members(stage)
                .iter()
                .find(|s| s.id == target)
                .ok_or_else(bad)?;
            let Op::Foreach { concurrency, .. } = &step.op else {
                return Err(bad().into());
            };
            let prev = old
                .unwrap_or(plan)
                .steps
                .get(checkpoint_id)
                .and_then(|s| members(s).iter().find(|c| c.id == target))
                .ok_or_else(bad)?;
            let prior = source
                .batch
                .groups
                .get(target)
                .filter(|g| g.each)
                .ok_or_else(bad)?;
            let values = run.step_argument(step).as_array().ok_or_else(bad)?;
            ensure!(
                index < values.len()
                    && prior.items.len() == values.len()
                    && compatible_step(prev, step),
                bad()
            );
            let mut items = vec![None; values.len()];
            let mut inherited_frames = BTreeMap::new();
            for (i, rid) in prior.items.iter().enumerate() {
                let Some(rid) = rid else { continue };
                let child = admission.frames.get(rid).ok_or_else(bad)?;
                if admission.nested
                    && i != index
                    && child.status != Status::Succeeded
                    && child.kinds.keys().any(|id| child.started_effect(id))
                {
                    return Err(sibling_conflict(target, checkpoint_id).into());
                }
                if i == index || child.status != Status::Succeeded {
                    continue;
                }
                let (mapped, args) = run
                    .child_arguments(step, &values[i], Some(i), source.data.attempts.get(target))
                    .map_err(|_| bad())?;
                ensure!(child.input == mapped, bad());
                if matches!(step.executable().op, Op::Workflow(_)) {
                    let empty = json!({});
                    ensure!(
                        args.get("requestContext").unwrap_or(&empty) == &child.data.request
                            && args.get("initialState").unwrap_or(&empty) == &child.data.initial,
                        bad()
                    );
                }
                let used = child.item_executors(&row.workflow_id);
                ensure!(
                    used.iter().all(|e| parents
                        .map_or(&run, |(root, _)| root)
                        .matches_executor(&*self.host, e)),
                    bad()
                );
                self.authorize_result(child, None).await?;
                let mut refs = BTreeSet::new();
                artifact_refs(child.outputs.last().ok_or_else(bad)?, &mut refs);
                for (id, version) in refs {
                    self.host.verify_artifact(&self.origin, id, version).await?;
                }
                // Keep the original childRunId as the immutable producer link.
                // No source launch ticket or authority is reused in this run.
                let mut inherited = child.clone();
                inherited.authority = Value::Null;
                inherited.launches.clear();
                if !used.is_empty() {
                    inherited.batch.executors.insert(target.to_owned(), used);
                }
                inherited
                    .batch
                    .address
                    .as_mut()
                    .ok_or_else(bad)?
                    .inherited_from = Some(source_id.to_owned());
                inherited_frames.insert(rid.clone(), inherited);
                items[i] = Some(rid.clone());
            }
            run.batch.frames.extend(inherited_frames);
            run.start_step(target);
            run.status = Status::Running;
            let width = concurrency.width(&run, step)?;
            run.batch
                .groups
                .insert(target.into(), batch::Group::new(step, width, items));
        }
        let mut preview = run.preview(plan, admission.registry)?;
        preview["workflowId"] = json!(wf);
        Ok((run, preview))
    }
}

// Every level is planned from the same immutable snapshot. Only the root
// allocates launch grants, and publication remains one root compare-and-swap.
struct Admission<'a> {
    scope: &'a Scope,
    row: &'a Record,
    registry: &'a Plan,
    frames: &'a BTreeMap<String, Run>,
    nested: bool,
    actions: &'a mut Vec<pioneer_crud::AgentCommitInput>,
}
fn sibling_conflict(step: &str, at: usize) -> Issue {
    incompatible(
        "checkpoint_incompatible",
        "This replay could repeat a sibling action. Inspect the sibling and its outcome first.",
        step,
        at,
    )
}

impl Run {
    fn started_effect(&self, id: &str) -> bool {
        self.bindings.contains_key(id)
            || self.programs.contains(id)
            || self.batch.groups.contains_key(id)
            || (self.executions.contains_key(id)
                && self.kinds.get(id).is_some_and(|kind| {
                    matches!(
                        kind.as_str(),
                        "agent" | "code" | "tool" | "workflow" | "foreach" | "loop" | "classifier"
                    )
                }))
    }
}

fn nested_mismatch() -> Issue {
    Issue::new(
        "checkpoint_incompatible",
        "childRunId",
        "Use an execution from this source tree and its pinned root revision.",
    )
}

fn level_args(args: &Value, plan: &Plan, next: Option<&batch::Address>) -> Result<Value> {
    let Some(at) = next else {
        return Ok(args.clone());
    };
    let boundary = plan
        .steps
        .iter()
        .position(|s| members(s).iter().any(|leaf| leaf.id == at.step_id))
        .ok_or_else(nested_mismatch)?;
    Ok(
        json!({"revision":args["revision"],"checkpointId":boundary,"targetPath":at.step_id,"itemIndex":at.index}),
    )
}

impl WorkflowService {
    async fn connect_replay(
        &self,
        parent: &mut Run,
        plan: &Plan,
        at: &batch::Address,
        admission: &Admission<'_>,
        next: &str,
    ) -> Result<()> {
        let boundary = parent.outputs.len();
        let stage = plan.steps.get(boundary).ok_or_else(nested_mismatch)?;
        let step = members(stage)
            .iter()
            .find(|s| s.id == at.step_id)
            .ok_or_else(nested_mismatch)?;
        let id = &step.id;
        parent.start_step(&stage.id);
        parent.capture(stage, &*self.host);
        parent.begin_invocation(step);
        // Earlier iterations have already produced effects. Restore their
        // state and provenance without opening a new dispatch for any of them.
        if let Some(iteration) = at.iteration {
            let mut earlier = admission
                .frames
                .values()
                .filter_map(|r| {
                    let a = r.batch.address.as_ref()?;
                    let n = a.iteration?;
                    (a.parent_run_id == at.parent_run_id && a.step_id == *id && n < iteration)
                        .then_some((n, r))
                })
                .collect::<Vec<_>>();
            earlier.sort_by_key(|(n, _)| *n);
            ensure!(earlier.len() as u64 + 1 == iteration, nested_mismatch());
            let mut feedback = Value::Null;
            for (i, (n, child)) in earlier.into_iter().enumerate() {
                ensure!(
                    n == i as u64 + 1 && child.status == Status::Succeeded,
                    nested_mismatch()
                );
                self.authorize_result(child, None).await?;
                let child_plan = admission.registry.frame_plan(admission.row, child)?;
                parent.data.record_child_reads(id, child, child_plan);
                let used = child.item_executors(&admission.row.workflow_id);
                parent
                    .batch
                    .executors
                    .entry(id.clone())
                    .or_default()
                    .extend(used);
                for key in child.kinds.keys() {
                    parent
                        .batch
                        .dependencies
                        .entry(id.clone())
                        .or_default()
                        .extend(child.result_bindings(key).cloned());
                }
                parent
                    .data
                    .save_changes(plan, step, child.data.changes.clone(), boundary)?;
                feedback = child.outputs.last().cloned().ok_or_else(nested_mismatch)?;
            }
            parent.repetitions.insert(
                id.clone(),
                repeat::Progress::replay(step, iteration, feedback),
            );
        }
        parent.start_step(id);
        parent.capture(step, &*self.host);
        if at.index.is_none() {
            parent.open_group(step)?;
        }
        let group = parent
            .batch
            .groups
            .get_mut(id)
            .ok_or_else(nested_mismatch)?;
        let slot = group
            .items
            .get_mut(at.index.unwrap_or(0))
            .ok_or_else(nested_mismatch)?;
        ensure!(slot.is_none(), nested_mismatch());
        *slot = Some(next.to_owned());
        parent.status = Status::Running;
        Ok(())
    }
}
