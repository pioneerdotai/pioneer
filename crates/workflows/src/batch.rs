//! Every call is a distinct execution, including two calls of the same
//! revision. All live frames share the root CAS, journal and questionnaire.
//! The frame table is flat: neither decoding nor dispatch walks a call stack.
use super::*;
use anyhow::Context;
use graph::Step;

pub(super) enum ChildSource<'a> {
    Inline(&'a Plan),
    Pinned(String),
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Address {
    pub parent_run_id: String,
    pub step_id: String,
    pub workflow_id: String,
    pub revision: i64,
    pub index: Option<usize>,
    pub iteration: Option<u64>,
    pub body_id: Option<String>,
    pub inline: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inherited_from: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Group {
    pub concurrency: u64,
    pub items: Vec<Option<String>>,
    pub joined: bool,
    pub each: bool,
    pub target: Option<(String, i64)>,
}

impl Group {
    pub fn new(step: &Step, concurrency: u64, items: Vec<Option<String>>) -> Self {
        Self {
            concurrency,
            items,
            joined: false,
            each: matches!(step.op, Op::Foreach { .. }),
            target: match &step.executable().op {
                Op::Workflow(pin) => Some((pin.workflow_id.clone(), pin.revision)),
                _ => None,
            },
        }
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct State {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub templates: BTreeMap<String, Run>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub dependencies: BTreeMap<String, Vec<Binding>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub executors: BTreeMap<String, BTreeSet<fork::Executor>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub frames: BTreeMap<String, Run>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub groups: BTreeMap<String, Group>,
    pub address: Option<Address>,
    pub cursor: Option<String>,
    pub form: Option<String>,
    #[serde(default)]
    pub blocked: bool,
    #[serde(skip)]
    pub changed: Option<String>,
}
impl State {
    pub fn empty(&self) -> bool {
        self.address.is_none()
            && self.dependencies.is_empty()
            && self.executors.is_empty()
            && self.groups.is_empty()
            && self.frames.is_empty()
            && self.templates.is_empty()
    }
    pub fn in_flight(&self) -> bool {
        self.groups.values().any(|g| !g.joined)
    }
    pub fn open(&self, id: &str) -> bool {
        self.groups.get(id).is_some_and(|g| !g.joined)
    }
    // Immediate descendants only. Follow a child ID for the next level.
    // Do not inline results, prompts, task grants, or sibling subtrees.
    pub(super) fn children_of(&self, parent: &str) -> Value {
        Value::Array(self.frames.iter().filter_map(|(id, child)| {
            let address = child.batch.address.as_ref()?;
            (address.parent_run_id == parent).then(|| json!({"runId":id,"address":address,
                "status":child.status,"checkpointId":child.outputs.len(),"errorStepPath":child.failure_path(),"error":child.error}))
        }).collect())
    }
    pub fn project(&self, v: &mut Value, tree: &State) {
        if let Some(addr) = &self.address {
            v["address"] = json!(addr);
            v["availableActions"] = json!(["get", "result"]);
        }
        if self.groups.is_empty() {
            return;
        }
        let mut groups = vec![];
        for (id, g) in &self.groups {
            let frames = g
                .items
                .iter()
                .flatten()
                .filter_map(|key| tree.frames.get(key));
            let mut failed_indices = vec![];
            let mut completed = 0usize;
            let mut failed = 0usize;
            let mut tripwires = 0usize;
            let mut active = 0usize;
            for child in frames {
                match child.status {
                    Status::Succeeded => completed += 1,
                    Status::Tripwire => tripwires += 1,
                    Status::Failed | Status::TimedOut => {
                        failed += 1;
                        if let Some(i) = child.batch.address.as_ref().and_then(|a| a.index) {
                            failed_indices.push(i);
                        }
                    }
                    Status::Declined | Status::Cancelled => {}
                    _ => active += 1,
                }
            }
            let mut summary = json!({"stepId":id,"type":if g.each{"foreach"}else{"workflow"},"concurrency":g.concurrency,
                "completed":completed,"failed":failed,"active":active,"total":g.items.len()});
            if tripwires > 0 {
                summary["tripwires"] = json!(tripwires);
            }
            if !failed_indices.is_empty() {
                summary["failedIndices"] = json!(failed_indices);
            }
            if let Some((workflow, revision)) = &g.target {
                summary["workflowId"] = json!(workflow);
                summary["revision"] = json!(revision);
            }
            if !g.each
                && let Some(key) = g.items.iter().flatten().next()
                && let Some(addr) = tree
                    .frames
                    .get(key)
                    .and_then(|child| child.batch.address.as_ref())
            {
                summary["childRunId"] = json!(key);
                summary["address"] = json!(addr);
            }
            groups.push(summary);
        }
        v["calls"] = Value::Array(groups);
    }
}

impl Run {
    // A named foreach dispatches its pinned workflow directly. There is no
    // inline frame to evaluate the item mapping. Use the same input boundary
    // for dispatch and for checking inherited items during a fork.
    pub(super) fn child_arguments(
        &self,
        step: &Step,
        input: &Value,
        index: Option<usize>,
        observation: Option<&Value>,
    ) -> Result<(Value, Value)> {
        let body = step.executable();
        if !matches!(body.op, Op::Workflow(_)) {
            return Ok((
                input.clone(),
                json!({"requestContext":self.data.request,"initialState":self.data.state}),
            ));
        }
        if body.child_context.is_none() && (index.is_none() || body.local.is_none()) {
            return Ok((input.clone(), json!({})));
        }
        let mut context = self.data.lookup(&step.id);
        if let Some(fields) = observation.and_then(Value::as_object)
            && let Some(system) = context["systemContext"].as_object_mut()
        {
            system.extend(fields.clone());
        }
        if let Some(i) = index {
            let id = &step.id;
            context["systemContext"]["step"]["itemIndex"] = json!(i);
            context["systemContext"]["step"]["id"] = json!(body.id);
            context["systemContext"]["step"]["type"] = json!(body.kind());
            let parent = context["systemContext"]["step"]["path"]
                .as_str()
                .unwrap_or(id);
            let path = format!("{parent}[{i}].{}", body.id);
            context["systemContext"]["step"]["path"] = json!(path);
        }
        let mapped = if index.is_some()
            && let Some(local) = &body.local
            && let Op::Map(mapping) = &local.op
        {
            graph::map_context(mapping, input, &[], Some(input), Some(&context))?
        } else {
            input.clone()
        };
        let args = if let Some(mapping) = &body.child_context {
            graph::map_context(
                mapping,
                if index.is_some() { input } else { &self.input },
                if index.is_some() { &[] } else { &self.outputs },
                Some(&mapped),
                Some(&context),
            )?
        } else {
            json!({})
        };
        Ok((mapped, args))
    }

    // Normal admission and replay share the same authority and launch
    // template. A new execution never inherits a producer's dispatch nonce.
    pub(super) fn instantiate_child(&self, tree: &State, source: ChildSource<'_>) -> Result<Run> {
        let mut child = match source {
            ChildSource::Inline(body) => {
                let id = &body.steps[0].id;
                let launches = self
                    .launches
                    .iter()
                    .filter(|l| l.step == *id)
                    .cloned()
                    .collect();
                let mut item = body.new_run(
                    &self.origin,
                    self.revision,
                    id.clone(),
                    Value::Null,
                    launches,
                    self.authority.clone(),
                    None,
                );
                item.data.profiles = self.data.profiles.clone();
                item.data.key = self.data.key.clone();
                item
            }
            ChildSource::Pinned(slot) => tree
                .templates
                .get(&slot)
                .cloned()
                .context("missing launch template")?,
        };
        child.per_step = self.per_step;
        for launch in &mut child.launches {
            launch.nonce = uuid::Uuid::new_v4().simple().to_string();
        }
        Ok(child)
    }

    pub fn all_runs(&self) -> impl Iterator<Item = &Run> {
        std::iter::once(self).chain(self.batch.frames.values())
    }
    pub fn blocked_child(&self) -> Option<&str> {
        self.batch
            .frames
            .values()
            .find(|c| c.status == Status::Blocked)
            .and_then(|c| c.error.as_deref())
    }
    pub fn all_open_bindings(&self) -> impl Iterator<Item = (&str, &Binding)> {
        self.all_runs().flat_map(Run::open_bindings)
    }
    pub fn tree_control(&mut self, name: &str, reason: Option<String>) -> Result<()> {
        self.control(name, reason.clone())?;
        for child in self.batch.frames.values_mut() {
            if child.status.terminal() {
                continue;
            }
            let applies = match name {
                "workflow_run_resume" => child.status == Status::Paused,
                "workflow_run_pause" => matches!(
                    child.status,
                    Status::Running | Status::Queued | Status::Suspended
                ),
                "workflow_run_cancel" => !child.cancel_requested,
                _ => false,
            };
            if name == "workflow_run_resume" {
                child.per_step = self.per_step;
            }
            if applies {
                child.control(name, reason.clone())?;
            }
        }
        Ok(())
    }
    pub fn describe_items(&self, root: &Run, id: &str) -> Option<Value> {
        let group = self.batch.groups.get(id)?;
        let mut items = Vec::with_capacity(group.items.len());
        for (i, rid) in group.items.iter().enumerate() {
            let index = group.each.then_some(i);
            let Some(child) = rid.as_ref().and_then(|rid| root.batch.frames.get(rid)) else {
                items.push(json!({"index":index, "status":"not_started"}));
                continue;
            };
            items.push(json!({
                "index":index, "childRunId":rid, "address":child.batch.address,
                "status":child.status, "stepId":child.current(), "error":child.error, "tripwire":child.tripwire(),
                "errorStepPath":child.failure_path(), "completed":child.outputs.len(),
                "total":child.ids.len()
            }));
        }
        let mut call = json!({"concurrency":group.concurrency, "items":items});
        if let Some((workflow, revision)) = &group.target {
            call["workflowId"] = json!(workflow);
            call["revision"] = json!(revision);
        }
        Some(call)
    }
    pub fn open_group(&mut self, step: &Step) -> Result<()> {
        let (concurrency, len) = match &step.op {
            Op::Workflow(_) => (1, 1),
            Op::Foreach { concurrency, .. } => (
                concurrency.width(self, step)?,
                self.step_argument(step)
                    .as_array()
                    .context("invalid collection")?
                    .len(),
            ),
            _ => unreachable!(),
        };
        self.batch.groups.insert(
            step.id.clone(),
            Group::new(step, concurrency, vec![None; len]),
        );
        self.changed_step = Some(step.id.clone());
        self.status = Status::Running;
        Ok(())
    }
}

// A tick commits at most one transition. When a child claims an external
// effect its claim and the updated root sequence must succeed together.
pub(super) struct Tick<'a> {
    pub base: &'a Record,
    pub root: Option<&'a mut Run>,
    pub local: Option<Record>,
    pub written: bool,
    pub plan: &'a Plan,
}
impl std::ops::Deref for Tick<'_> {
    type Target = Record;
    fn deref(&self) -> &Record {
        self.local.as_ref().unwrap_or(self.base)
    }
}
impl Tick<'_> {
    pub fn snapshot(&mut self, scope: &Scope, run: &mut Run) -> Result<(Record, Record)> {
        self.written = true;
        let row = self.base;
        let tree = if let Some(root) = self.root.as_deref_mut() {
            let id = &self.local.as_ref().context("missing frame")?.id;
            // A nested admission belongs to the newly created execution.
            let changed = run.batch.changed.take().unwrap_or_else(|| id.clone());
            root.batch.frames.append(&mut run.batch.frames);
            root.batch.frames.insert(id.clone(), run.clone());
            root.batch.cursor = Some(id.clone());
            root.batch.changed = Some(changed);
            // A nested checkpoint is a pause barrier for the entire tree.
            // Drain already accepted work via the normal pause path.
            if run.status == Status::Paused
                && run.step_boundary
                && root.per_step
                && root.status == Status::Running
            {
                root.tree_control("workflow_run_pause", None)?;
                root.step_boundary = true;
            }
            root
        } else {
            run.batch.cursor = None;
            run
        };
        let (mut next, event) = tree.snapshot(scope, &row.id, &row.workflow_id, row.version + 1)?;
        if let Some(prior) = tree.published.take()
            && prior == tree.view(row)
        {
            next.pending_card = false;
        }
        Ok((next, event))
    }

    // The caller holds the entire graph at an immutable version. Resolve
    // only by the pinned registry entry, never by the current mutable head.
    pub fn poll_group(&self, run: &mut Run, plan: &Plan, step: &Step) -> Result<bool> {
        let id = &step.id;
        let group = &run.batch.groups[id];
        let tree = self.root.as_deref().map_or(&run.batch, |root| &root.batch);
        let mut active = 0u64;
        let mut failure = None;
        let mut waiting = false;
        for rid in group.items.iter().flatten() {
            let child = tree.frames.get(rid).context("missing child")?;
            match child.status {
                Status::Succeeded => {}
                s if s.terminal() => {
                    // A failed operation takes precedence over a simultaneous
                    // decline, just as it does at a parallel join.
                    if failure.is_none()
                        || (matches!(failure, Some((Status::Declined, _, _)))
                            && s != Status::Declined)
                    {
                        failure = Some((s, child.error.clone(), child.tripwire().cloned()));
                    }
                }
                Status::Paused => waiting = true,
                _ => active += 1u64,
            }
        }
        let cancelling = run.cancelling();
        let pausing = run.status == Status::Pausing;
        let next = group.items.iter().position(Option::is_none);
        let stopped = cancelling
            || failure.is_some()
            || run.first_failure().is_some()
            || run.has_declined_branch();
        if !stopped
            && !pausing
            && run.status != Status::Blocked
            && active < group.concurrency
            && let Some(i) = next
        {
            let each = group.each;
            let argument = run.step_argument(step);
            let input = if each {
                argument[i].clone()
            } else {
                argument.clone()
            };
            let body = step.executable();
            let (mut child, workflow_id, inline) = if let Op::Workflow(pin) = &body.op {
                (
                    run.instantiate_child(tree, ChildSource::Pinned(pin.slot()))?,
                    pin.workflow_id.clone(),
                    false,
                )
            } else {
                let Op::Foreach { body: inner, .. } = &step.op else {
                    unreachable!()
                };
                (
                    run.instantiate_child(tree, ChildSource::Inline(inner))?,
                    self.workflow_id.clone(),
                    true,
                )
            };
            let args = run.child_arguments(step, &input, each.then_some(i), None);
            child.batch.address = Some(Address {
                parent_run_id: self.id.clone(),
                step_id: id.clone(),
                workflow_id: workflow_id.clone(),
                revision: child.revision,
                index: each.then_some(i),
                iteration: run.repetitions.get(id).map(|p| p.iteration),
                body_id: if each {
                    Some(body.id.clone())
                } else {
                    step.repeat.as_ref().map(|r| r.body_id.clone())
                },
                inline,
                inherited_from: None,
            });
            let rid = format!(
                "{}:{:020}_{}",
                self.base.id,
                self.base.version + 1,
                uuid::Uuid::new_v4().simple()
            );
            let child_plan = self.plan.frame_plan(self.base, &child)?;
            child.start_context(&Scope::of(self.base), &workflow_id, &rid, Some(run));
            if args
                .and_then(|(mapped, a)| {
                    child.input = mapped;
                    child.data.configure(child_plan, &a, None)
                })
                .is_err()
                || child_plan.check_input(&child.input).is_err()
            {
                child.status = Status::Failed;
                child.error = Some("input_schema_failed".into());
            }
            run.batch.groups.get_mut(id).expect("current group").items[i] = Some(rid.clone());
            run.batch.frames.insert(rid.clone(), child);
            run.batch.changed = Some(rid);
            run.changed_step = Some(id.clone());
            return Ok(true);
        }
        if active != 0 || waiting || (!stopped && next.is_some()) {
            return Ok(false);
        }
        let output = if !stopped {
            let mut values = group
                .items
                .iter()
                .flatten()
                .map(|rid| {
                    tree.frames[rid]
                        .outputs
                        .last()
                        .cloned()
                        .context("missing output")
                })
                .collect::<Result<Vec<_>>>()?;
            Some(if group.each {
                Value::Array(values)
            } else {
                values.pop().context("missing call")?
            })
        } else {
            None
        };
        let mut updates = Vec::new();
        let mut consumed = vec![];
        let mut executors = BTreeSet::new();
        for rid in group.items.iter().flatten() {
            let child = &tree.frames[rid];
            let child_plan = self.plan.frame_plan(self.base, child)?;
            run.data.record_child_reads(id, child, child_plan);
            updates.extend(child.data.changes.iter().cloned());
            executors.extend(child.item_executors(&self.base.workflow_id));
            for key in child.kinds.keys() {
                consumed.extend(child.result_bindings(key).cloned());
            }
        }
        if !executors.is_empty() {
            run.batch
                .executors
                .entry(id.clone())
                .or_default()
                .extend(executors);
        }
        if !consumed.is_empty() {
            run.batch
                .dependencies
                .entry(id.clone())
                .or_default()
                .extend(consumed);
        }
        run.batch.groups.get_mut(id).expect("current group").joined = true;
        if cancelling {
            run.transition_at(id, Status::Cancelled, Some("cancelled_by_request"));
            if run.branches().is_none() {
                run.status = Status::Cancelled;
                run.error = None;
            }
        } else if let Some((status, code, tripwire)) = failure {
            if let Some(cause) = tripwire {
                run.stop_at_guard(id, cause);
            } else if status == Status::Declined {
                run.transition_at(id, Status::Declined, None);
                if run.branches().is_none() {
                    run.status = Status::Declined;
                }
            } else {
                run.reject(id, status, code.as_deref().unwrap_or("child_failed"));
            }
        } else if let Some(data) = output {
            if run
                .data
                .save_changes(plan, step, updates, run.outputs.len())
                .is_err()
            {
                run.reject(id, Status::Failed, "state_schema_failed");
            } else {
                worker::finish_invocation(run, plan, step, data);
            }
        } else {
            run.transition_at(id, Status::Cancelled, None);
        }
        Ok(true)
    }
}
impl Plan {
    pub fn frame_plan<'a>(&'a self, root: &Record, run: &Run) -> Result<&'a Plan> {
        let Some(addr) = &run.batch.address else {
            return Ok(self);
        };
        let plan = if addr.workflow_id == root.workflow_id {
            self
        } else {
            self.children
                .get(&revision_key(&addr.workflow_id, addr.revision))
                .context("missing pinned definition")?
        };
        if addr.inline {
            let step = plan
                .leaves()
                .find(|s| s.id == addr.step_id)
                .context("missing foreach")?;
            let Op::Foreach { body, .. } = &step.op else {
                anyhow::bail!("expected foreach")
            };
            Ok(body)
        } else {
            Ok(plan)
        }
    }
}
