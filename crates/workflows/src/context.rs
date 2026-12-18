//! Run-owned data. The only path into a step's arguments is a graph mapping.
use super::*;
use crate::graph::Step;
use anyhow::{Context, bail, ensure};
use chrono::{SecondsFormat, TimeZone, Utc};

pub struct DecisionCall {
    pub scope: Scope,
    pub origin: Origin,
    pub authority: Value,
    pub profile: Value,
    pub request: pioneer_provider::DecisionRequest,
    pub coordinates: Value,
    pub cancellation: tokio_util::sync::CancellationToken,
}

pub(super) fn classifier_output(config: &Value) -> Result<Value> {
    if let Some(m) = config.get("model") {
        ensure!(m.as_object().is_some_and(|o| o.len() == 2), "invalid_model");
        for k in ["provider", "model"] {
            ensure!(
                m[k].as_str().is_some_and(|s| !s.trim().is_empty()),
                "invalid_model"
            );
        }
    }
    if let Some(v) = config.get("options") {
        ensure!(
            v.as_object()
                .is_some_and(|o| o.iter().all(|(k, v)| match k.as_str() {
                    "maxTokens" => v.as_u64().is_some_and(|u| u > 0 && u <= u32::MAX as u64),
                    "temperature" => v.as_f64().is_some_and(|x| (x as f32).is_finite()),
                    _ => false,
                })),
            "invalid_options"
        );
    }
    let answers = pioneer_provider::decision::result_schema(&config["questions"])?;
    let usage =
        json!({"type":["object","null"],"additionalProperties":{"type":["integer","null"]}});
    Ok(crate::schema::object(BTreeMap::from([
        ("answers".into(), answers),
        ("usage".into(), usage),
    ])))
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub(super) struct RunData {
    pub key: String,
    pub path_prefix: String,
    pub request: Value,
    pub initial: Value,
    pub state: Value,
    pub base: Value,
    pub trigger_details: Option<Value>,
    pub profiles: BTreeMap<String, Value>,
    pub attempts: BTreeMap<String, Value>,
    pub pending: BTreeMap<String, Vec<Change>>,
    // System paths read inside accepted child calls that depend on the parent.
    pub nested_paths: BTreeMap<String, BTreeSet<Vec<String>>>,
    pub changes: Vec<Change>,
}
#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Change {
    pub boundary: usize,
    pub step: String,
    pub action: String,
    pub path: Vec<String>,
    pub value: Value,
}
impl Change {
    fn apply(&self, state: &mut Value) -> Result<()> {
        let mut dest = state;
        for key in &self.path {
            if dest.is_null() {
                *dest = json!({})
            }
            dest = if dest.is_array() {
                dest.get_mut(key.parse::<usize>()?)
                    .context("invalid_state_path")?
            } else {
                dest.as_object_mut()
                    .context("invalid_state_path")?
                    .entry(key.clone())
                    .or_insert(Value::Null)
            };
        }
        match self.action.as_str() {
            "set" => *dest = self.value.clone(),
            "merge" => {
                if dest.is_null() {
                    *dest = json!({})
                }
                dest.as_object_mut()
                    .context("state_not_object")?
                    .extend(self.value.as_object().context("expected_object")?.clone())
            }
            "append" => {
                if dest.is_null() {
                    *dest = json!([])
                }
                dest.as_array_mut()
                    .context("state_not_array")?
                    .push(self.value.clone())
            }
            "increment" => {
                if dest.is_null() {
                    *dest = json!(0)
                }
                *dest = if let (Some(a), Some(b)) = (dest.as_i64(), self.value.as_i64()) {
                    json!(a.checked_add(b).context("state_overflow")?)
                } else {
                    let n = dest.as_f64().context("state_not_numeric")?
                        + self.value.as_f64().context("expected_number")?;
                    ensure!(n.is_finite(), "state_overflow");
                    json!(n)
                };
            }
            _ => bail!("unknown_state_action"),
        }
        Ok(())
    }
}

fn timestamp(ms: u64) -> String {
    Utc.timestamp_millis_opt(ms as i64)
        .single()
        .expect("system clock")
        .to_rfc3339_opts(SecondsFormat::Millis, true)
}

impl RunData {
    pub fn new(key: &str) -> Self {
        Self {
            key: key.into(),
            request: json!({}),
            state: json!({}),
            initial: json!({}),
            ..Default::default()
        }
    }
    pub fn configure(&mut self, plan: &Plan, args: &Value, prior: Option<&RunData>) -> Result<()> {
        let request = args
            .get("requestContext")
            .or_else(|| prior.map(|p| &p.request))
            .cloned()
            .unwrap_or_else(|| json!({}));
        let state = args
            .get("initialState")
            .or_else(|| prior.map(|p| &p.initial))
            .cloned()
            .unwrap_or_else(|| json!({}));
        if let Some(schema) = &plan.doc.request_context_schema {
            schema.check(&request).map_err(|_| {
                Issue::new(
                    "invalid-request-context",
                    "requestContext",
                    "The supplied context does not match requestContextSchema.",
                )
            })?;
        }
        if let Some(schema) = &plan.doc.state_schema {
            schema.check(&state).map_err(|_| {
                Issue::new(
                    "invalid-initial-state",
                    "initialState",
                    "The supplied state does not match stateSchema.",
                )
            })?;
        }
        self.request = request;
        self.initial = state.clone();
        self.state = state;
        Ok(())
    }

    pub fn record_child_reads(&mut self, id: &str, child: &Run, plan: &Plan) {
        let reads = plan
            .steps
            .iter()
            .flat_map(|stage| {
                std::iter::once(stage).chain(match &stage.op {
                    Op::Parallel(branches) => branches.as_slice(),
                    _ => &[],
                })
            })
            .filter(|step| child.success(&step.id))
            .flat_map(Step::context_paths)
            .chain(child.data.nested_paths.values().flatten().cloned());
        for path in reads {
            if path.first().is_none_or(|ns| ns != "systemContext") {
                continue;
            }
            let key = match path.get(1).map(String::as_str) {
                None | Some("workspace" | "conversation" | "trigger") => path,
                Some("run")
                    if path.get(2).is_none_or(|k| {
                        matches!(k.as_str(), "rootRunId" | "parentRunId" | "id" | "startedAt")
                    }) =>
                {
                    vec!["systemContext".into(), "run".into(), "rootRunId".into()]
                }
                _ => continue,
            };
            self.nested_paths
                .entry(id.to_owned())
                .or_default()
                .insert(key);
        }
    }

    pub fn state_at(&self, boundary: usize) -> Result<Value> {
        let mut state = self.initial.clone();
        for change in self.changes.iter().filter(|c| c.boundary <= boundary) {
            change.apply(&mut state)?;
        }
        Ok(state)
    }
    pub fn merge(&mut self, plan: &Plan, updates: Vec<Change>, boundary: usize) -> Result<()> {
        if updates.is_empty() {
            return Ok(());
        }
        let mut state = self.state.clone();
        for change in &updates {
            change.apply(&mut state)?;
        }
        if let Some(schema) = &plan.doc.state_schema {
            schema.check(&state)?;
        }
        self.state = state;
        self.changes.extend(updates.into_iter().map(|mut u| {
            u.boundary = boundary;
            u
        }));
        Ok(())
    }
    pub fn save_changes(
        &mut self,
        plan: &Plan,
        step: &Step,
        updates: Vec<Change>,
        boundary: usize,
    ) -> Result<()> {
        if updates.is_empty() {
            return Ok(());
        }
        let mut updates = updates;
        for change in &mut updates {
            change.step = step.id.clone();
        }
        if matches!(&plan.steps[boundary].op, Op::Parallel(_)) {
            let mut snapshot = self.state.clone();
            for change in self
                .pending
                .get(&step.id)
                .into_iter()
                .flatten()
                .chain(&updates)
            {
                change.apply(&mut snapshot)?;
            }
            self.pending
                .entry(step.id.clone())
                .or_default()
                .extend(updates);
            Ok(())
        } else {
            self.merge(plan, updates, boundary + 1)
        }
    }
    pub fn lookup(&self, id: &str) -> Value {
        let mut system = self.base.clone();
        if let Some(fields) = self.attempts.get(id).and_then(Value::as_object) {
            if let Some(map) = system.as_object_mut() {
                map.extend(fields.clone());
            }
        }
        let mut state = self.state.clone();
        if let Some(changes) = self.pending.get(id) {
            for change in changes {
                change.apply(&mut state).expect("validated branch update");
            }
        }
        json!({"requestContext":self.request,"systemContext":system,"state":state})
    }
}

impl Plan {
    pub(super) async fn decision_profiles(
        &self,
        host: &dyn Host,
        origin: &Origin,
        authority: Option<&Value>,
    ) -> Result<BTreeMap<String, Value>> {
        let mut profiles = BTreeMap::new();
        for step in self.executables() {
            let Op::Classifier(config) = &step.op else {
                continue;
            };
            let profile=host.decision_profile(origin,authority,config).await.map_err(|error|{
                let source=match error.to_string().as_str(){
                    "workspace"=>"workspace",
                    "initiator"=>"initiator",
                    "explicit"=>"explicit",
                    _=>"model",
                };
                Issue::new("decision-unavailable",&step.path,
                    "Selected Decision model unavailable or incompatible. Check workflow_catalog kind=decisions.")
                    .step(&step.id).reference(source)
            })?;
            profiles.insert(step.id.clone(), profile);
        }
        Ok(profiles)
    }
}
impl Run {
    pub(super) async fn resolve_decisions(&mut self, host: &dyn Host, plan: &Plan) -> Result<()> {
        self.data.profiles = plan
            .decision_profiles(host, &self.origin, Some(&self.authority))
            .await?;
        Ok(())
    }
    pub(super) fn start_context(
        &mut self,
        scope: &Scope,
        workflow: &str,
        id: &str,
        parent: Option<&Run>,
    ) {
        let ms = execution::now_ms();
        let mut base = if let Some(parent) = parent {
            if let Some(address) = &self.batch.address {
                let mut prefix = parent
                    .data
                    .attempts
                    .get(&address.step_id)
                    .and_then(|attempt| attempt["step"]["path"].as_str())
                    .unwrap_or(&address.step_id)
                    .to_owned();
                if let Some(index) = address.index {
                    prefix.push_str(&format!("[{index}]"));
                    if !address.inline
                        && let Some(body) = &address.body_id
                    {
                        prefix.push('.');
                        prefix.push_str(body);
                    }
                }
                self.data.path_prefix = prefix;
            }
            parent.data.base.clone()
        } else {
            let mut trigger = self
                .trigger
                .clone()
                .unwrap_or_else(|| json!({"kind":"manual"}));
            if let Some(details) = &self.data.trigger_details {
                for key in ["kind", "timezone", "cronExpr", "intervalSeconds"] {
                    if let Some(v) = details.get(key) {
                        trigger[key] = v.clone();
                    }
                }
            }
            if let Some(obj) = trigger.as_object_mut() {
                obj.remove("generation");
            }
            if let Some(t) = trigger["scheduledAt"]
                .as_i64()
                .and_then(|s| Utc.timestamp_opt(s, 0).single())
            {
                trigger["scheduledAt"] = json!(t.to_rfc3339_opts(SecondsFormat::Secs, true));
            }
            json!({"workspace":{"id":scope.workspace},"conversation":{"rootThreadId":scope.root,"initiatingThreadId":self.origin.thread,"initiatingTurnId":self.origin.turn},"trigger":trigger})
        };
        if !self.batch.address.as_ref().is_some_and(|a| a.inline) {
            base["workflow"] = json!({"id":workflow,"revision":self.revision,"key":self.data.key,"title":self.title});
        }
        let root = parent
            .and_then(|p| p.data.base["run"]["rootRunId"].as_str())
            .unwrap_or(id);
        base["run"] = json!({"id":id,"rootRunId":root,"parentRunId":self.batch.address.as_ref().map(|a|&a.parent_run_id),"sourceRunId":self.fork.as_ref().map(|f|f.summary()["sourceRunId"].clone()),"startedAt":timestamp(ms)});
        self.data.base = base;
    }

    pub(super) fn capture(&mut self, step: &Step, host: &dyn Host) {
        let id = &step.id;
        let progress = self.repetitions.get(id);
        let attempt = progress.map_or(1, |p| p.attempt);
        let iteration = step
            .repeat
            .as_ref()
            .map(|_| progress.map_or(1, |p| p.iteration))
            .or_else(|| self.batch.address.as_ref().and_then(|a| a.iteration));
        if self.data.attempts.get(id).is_some_and(|v| {
            v["step"]["attempt"] == attempt && v["step"]["iteration"] == json!(iteration)
        }) {
            return;
        }
        let ms = execution::now_ms();
        let stamp = timestamp(ms);
        let now = Utc
            .timestamp_millis_opt(ms as i64)
            .single()
            .expect("system clock");
        let local = now.with_timezone(&chrono::Local);
        let time = json!({"now":stamp,"date":local.format("%Y-%m-%d").to_string(),"timezone":iana_time_zone::get_timezone().ok(),"utcOffset":local.format("%:z").to_string()});
        let mut execution = match &step.op {
            Op::Classifier(_) => {
                // Stage capture can precede branch selection. Admission handles
                // a missing binding only if the classifier will actually run.
                let Some(profile) = self.data.profiles.get(id) else {
                    return;
                };
                json!({"runtime":profile["runtime"],"provider":profile["provider"],"model":profile["model"]})
            }
            Op::Agent { .. } => {
                let spec = self
                    .launches
                    .iter()
                    .find(|l| l.step == *id)
                    .map(|l| &l.ticket["params"]["agentSpec"]);
                let provider = spec
                    .and_then(|s| s.get("modelProvider"))
                    .and_then(Value::as_str);
                json!({"runtime":provider.map(|id|if id.starts_with("cli_runtime:"){"cli"}else{"api"}),"provider":provider,"model":spec.and_then(|s|s.get("model"))})
            }
            Op::Code { language, .. } => {
                json!({"runtime":"microsandbox","language":language,"imageDigest":host.code_image(language)})
            }
            Op::Tool(t) => json!({"runtime":"tool","toolId":t.id}),
            _ => json!({}),
        };
        // Facts absent before dispatch stay empty, including on a mapping
        // step. Never copy the initiating chat's model, identity or cwd.
        if let Some(fields) = execution.as_object_mut() {
            for field in [
                "runtime",
                "provider",
                "model",
                "threadId",
                "turnId",
                "actorId",
                "cwd",
                "language",
                "imageDigest",
                "toolId",
            ] {
                fields.entry(field).or_insert(Value::Null);
            }
        }
        let mut path = if self.data.path_prefix.is_empty() {
            id.clone()
        } else {
            format!("{}.{id}", self.data.path_prefix)
        };
        if let Some(spec) = &step.repeat {
            path.push('.');
            path.push_str(&spec.body_id);
        }
        self.data.attempts.insert(id.clone(),json!({"step":{"id":step.repeat.as_ref().map(|r|&r.body_id).unwrap_or(id),"path":path,"type":step.kind(),"attempt":attempt,"iteration":iteration,"itemIndex":self.batch.address.as_ref().and_then(|a|a.index),"startedAt":stamp},"execution":execution,"time":time}));
    }
}
