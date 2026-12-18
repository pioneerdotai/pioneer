//! A question belongs to a pinned step. A questionnaire is only a projection
//! of the questions still open in this run, never a unit of execution.
use super::*;
use crate::schema::Schema;
use anyhow::{Context, ensure};

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Approval {
    pub question: String,
    pub description: Option<String>,
    pub expires_at: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Prompt {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suspend_data: Option<Value>,
    question: String,
    description: Option<String>,
    control: String,
    #[serde(rename = "resumeSchema")]
    pub schema: Schema,
    expires_at: Option<u64>,
}

impl Prompt {
    pub(super) fn expired(&self) -> bool {
        self.expires_at.is_some_and(|at| at <= execution::now_ms())
    }

    pub fn new(
        question: String,
        description: Option<&str>,
        control: Option<String>,
        schema: Option<Schema>,
        expires_at: Option<u64>,
        path: &str,
        id: &str,
    ) -> Result<Self> {
        let schema = schema.unwrap_or_else(|| Schema(json!({"type":"string"})));
        schema.validate(&format!("{path}.resumeSchema"))?;
        let options = Self::choices(&schema.0).map(|(_, values)| values);
        let control =
            control.unwrap_or_else(|| if options.is_some() { "select" } else { "input" }.into());
        ensure!(
            !question.trim().is_empty(),
            Issue::new(
                "invalid-question",
                format!("{path}.question"),
                "Provide a question for the user."
            )
            .step(id)
        );
        ensure!(
            matches!(control.as_str(), "input" | "textarea")
                || (control == "select" && options.is_some_and(|x| !x.is_empty())),
            Issue::new(
                "invalid-control",
                format!("{path}.control"),
                "Choose input, textarea or select with resumeSchema.enum."
            )
            .step(id)
        );
        Ok(Self {
            resume_label: None,
            suspend_data: None,
            question,
            description: description.map(str::to_owned),
            control,
            schema,
            expires_at,
        })
    }
    // A choice can represent the entire response or the sole field of
    // a structured response (the choose-variant tool in the proposal).
    fn choices(schema: &Value) -> Option<(Option<&str>, &[Value])> {
        if let Some(values) = schema["enum"].as_array() {
            return Some((None, values));
        }
        let props = schema["properties"].as_object()?;
        if props.len() != 1 {
            return None;
        }
        let (key, field) = props.iter().next()?;
        Some((Some(key.as_str()), field["enum"].as_array()?))
    }
    pub fn for_action(approval: &Approval) -> Self {
        Self {
            resume_label: None,
            suspend_data: None,
            question: approval.question.clone(),
            description: approval.description.clone(),
            control: "approval".into(),
            schema: Schema(json!({"type":"boolean"})),
            expires_at: approval.expires_at,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) enum Reply {
    Data(Value),
    Approve(String),
    Decline,
    Text(String),
    Choice(usize),
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Suspension {
    pub id: String,
    #[serde(default)]
    opened_at: Option<i64>,
    form: String,
    pub step: String,
    prompt: Prompt,
    action: Option<Value>,
    reply: Option<Reply>,
    consumed: bool,
}
impl Suspension {
    pub fn pending(&self) -> bool {
        self.reply.is_none() && !self.consumed
    }
    pub fn approval(&self) -> bool {
        self.action.is_some()
    }
    fn view(&self, enabled: bool) -> Value {
        let mut v = json!(self.prompt);
        v["suspensionId"] = json!(self.id);
        v["stepPath"] = json!(self.step);
        v["kind"] = json!(if self.approval() { "approval" } else { "input" });
        v["availableActions"] = if !enabled {
            json!([])
        } else if self.approval() {
            json!(["approve", "decline"])
        } else {
            json!(["answer", "decline"])
        };
        if let Some(action) = &self.action {
            v["actionHash"] = json!(hash(&[&action.to_string()]));
        }
        v
    }
    fn form_item(&self) -> Value {
        let mut v = self.view(true);
        v["id"] = json!(self.id);
        if let Some(action) = &self.action {
            v["action"] = action.clone();
        }
        if self.prompt.control == "select" {
            if let Some((key, choices)) = Prompt::choices(&self.prompt.schema.0) {
                let options = choices.iter().map(|choice| {
                    let value = if let Some(key) = key {
                        json!({ (key): choice })
                    } else {
                        choice.clone()
                    };
                    let label = choice
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| choice.to_string());
                    json!({ "label": label, "value": value })
                });
                v["options"] = Value::Array(options.collect());
            }
        }
        v
    }
}

pub struct Questionnaire {
    pub request_id: String,
    pub sequence: i64,
    pub questions: Vec<Value>,
}

impl Run {
    pub(super) fn can_answer(&self) -> bool {
        !self.cancel_requested
            && matches!(
                self.status,
                Status::Running
                    | Status::Suspended
                    | Status::Pausing
                    | Status::Paused
                    | Status::Blocked
            )
    }
    fn questions(&self, form: bool) -> Vec<Value> {
        let mut values = vec![];
        for (rid, child) in
            std::iter::once((None, self)).chain(self.batch.frames.iter().map(|(k, c)| (Some(k), c)))
        {
            for w in child.waits.iter().filter(|w| w.pending()) {
                let mut v = if form {
                    w.form_item()
                } else {
                    w.view(self.can_answer() && child.can_answer())
                };
                if let Some(addr) = &child.batch.address {
                    v["childRunId"] = json!(rid);
                    v["address"] = json!(addr);
                    let mut label = vec![];
                    let mut at = Some(addr);
                    while let Some(a) = at {
                        label.push(match a.index {
                            Some(i) => format!("{} #{}", a.step_id, i + 1),
                            None => a.step_id.clone(),
                        });
                        at = self
                            .batch
                            .frames
                            .get(&a.parent_run_id)
                            .and_then(|r| r.batch.address.as_ref());
                    }
                    label.reverse();
                    v["question"] = json!(format!("{} · {}", label.join(" / "), w.prompt.question));
                }
                values.push((w.opened_at, v));
            }
        }
        values.sort_by_key(|(sequence, _)| *sequence);
        values.into_iter().map(|(_, v)| v).collect()
    }
    pub(super) fn wait_views(&self) -> Vec<Value> {
        self.questions(false)
    }
    pub(super) fn next_expiry(&self) -> Option<u64> {
        self.all_runs()
            .flat_map(|r| &r.waits)
            .filter(|w| w.pending())
            .filter_map(|w| w.prompt.expires_at)
            .min()
    }
    pub(super) fn settle_forms(&mut self, sequence: i64) {
        for w in self
            .waits
            .iter_mut()
            .chain(self.batch.frames.values_mut().flat_map(|r| &mut r.waits))
        {
            w.opened_at.get_or_insert(sequence);
        }
        self.close_inactive_forms();
        if self.batch.frames.is_empty() {
            return;
        }
        for child in self.batch.frames.values_mut() {
            child.stop_repetitions();
            child.close_inactive_forms();
            self.closed_forms.append(&mut child.closed_forms);
        }
        let pending = self
            .all_runs()
            .flat_map(|r| &r.waits)
            .find(|w| w.pending())
            .map(|w| w.form.clone());
        if let Some(first) = pending {
            let form = self.batch.form.get_or_insert(first).clone();
            self.closed_forms.remove(&form);
            for w in self
                .waits
                .iter_mut()
                .chain(self.batch.frames.values_mut().flat_map(|r| &mut r.waits))
                .filter(|w| w.pending())
            {
                w.form.clone_from(&form);
            }
        } else if let Some(form) = self.batch.form.take() {
            self.closed_forms.insert(form);
        }
    }
    pub(super) fn close_inactive_forms(&mut self) {
        for w in &mut self.waits {
            if self.status.terminal() || self.cancel_requested {
                if !w.consumed
                    && let Some(e) = self.executions.get_mut(&w.step)
                {
                    e.resolution.get_or_insert_with(|| "cancelled".into());
                    e.transition(Status::Cancelled, Some("cancelled_by_request"));
                }
                w.consumed = true;
            }
        }
        let open = self
            .waits
            .iter()
            .find(|w| w.pending())
            .map(|w| w.form.clone());
        for w in &self.waits {
            if open.as_ref() != Some(&w.form)
                && (!w.consumed || self.status.terminal() || self.cancel_requested)
            {
                self.closed_forms.insert(w.form.clone());
            }
        }
        self.waits.retain(|w| !w.consumed);
    }
    pub(super) fn forms(&self, sequence: i64) -> Vec<Questionnaire> {
        let mut forms: Vec<_> = self
            .closed_forms
            .iter()
            .map(|id| Questionnaire {
                request_id: id.clone(),
                sequence,
                questions: vec![],
            })
            .collect();
        if let Some(first) = self.all_runs().flat_map(|r| &r.waits).find(|w| w.pending()) {
            forms.push(Questionnaire {
                request_id: first.form.clone(),
                sequence,
                questions: self.questions(true),
            });
        }
        forms
    }
    pub(super) fn waiting(&self, step: &str) -> bool {
        self.waits.iter().any(|w| w.step == step && w.pending())
    }
    pub(super) fn answered(&self, step: &str) -> bool {
        self.waits
            .iter()
            .any(|w| w.step == step && w.reply.is_some() && !w.consumed)
    }
    pub(super) fn suspend(&mut self, step: &str, prompt: Prompt, action: Option<Value>) {
        let id = format!("susp_{}", uuid::Uuid::new_v4().simple());
        let form = self
            .waits
            .iter()
            .find(|w| w.pending())
            .map(|w| w.form.clone())
            .unwrap_or_else(|| format!("workflow:{id}"));
        self.transition_at(step, Status::Suspended, None);
        if let Some(exec) = self.executions.get_mut(step) {
            exec.suspension_id = Some(id.clone());
        }
        self.waits.push(Suspension {
            id,
            opened_at: None,
            form,
            step: step.into(),
            prompt,
            action,
            reply: None,
            consumed: false,
        });
        self.status = if self.branches().is_some() {
            Status::Running
        } else {
            Status::Suspended
        };
    }
    pub(super) fn take_reply(&mut self, id: &str) -> Option<Reply> {
        let w = self
            .waits
            .iter_mut()
            .find(|w| w.step == id && !w.consumed)?;
        let reply = w.reply.take()?;
        w.consumed = true;
        Some(reply)
    }
    pub(super) fn expire(&mut self, now: u64) -> bool {
        for (id, child) in &mut self.batch.frames {
            if child.expire_local(now) {
                self.batch.changed = Some(id.clone());
                if self.status == Status::Suspended {
                    self.status = Status::Running;
                }
                return true;
            }
        }
        self.expire_local(now)
    }
    fn expire_local(&mut self, now: u64) -> bool {
        let Some(w) = self
            .waits
            .iter_mut()
            .find(|w| w.pending() && w.prompt.expires_at.is_some_and(|t| t <= now))
        else {
            return false;
        };
        let step = w.step.clone();
        let form = w.form.clone();
        w.consumed = true;
        if !self.waits.iter().any(|w| w.pending()) {
            self.closed_forms.insert(form);
        }
        if self.status == Status::Suspended {
            self.status = Status::Running;
        }
        if let Some(exec) = self.executions.get_mut(&step) {
            exec.resolution = Some("expired".into());
        }
        self.reject(&step, Status::TimedOut, "suspension_expired");
        true
    }
    pub(super) fn suspension_by_label(&self, label: &str) -> Result<String> {
        let mut matches = self.all_runs().flat_map(|r| &r.waits).filter(|w| {
            w.pending() && !w.approval() && w.prompt.resume_label.as_deref() == Some(label)
        });
        let selected = matches.next().context("suspension_not_found")?;
        ensure!(matches.next().is_none(), "ambiguous_resume_label");
        Ok(selected.id.clone())
    }
    pub(super) fn answer(&mut self, id: &str, reply: Reply, form: Option<&str>) -> Result<()> {
        ensure!(self.can_answer(), "invalid_transition");
        if let Some((rid, child)) = self
            .batch
            .frames
            .iter_mut()
            .find(|(_, r)| r.waits.iter().any(|w| w.id == id && w.pending()))
        {
            child.answer_local(id, reply, form)?;
            self.batch.changed = Some(rid.clone());
            if self.status == Status::Suspended {
                self.status = Status::Running;
            }
            return Ok(());
        }
        self.answer_local(id, reply, form)
    }
    fn answer_local(&mut self, id: &str, reply: Reply, form: Option<&str>) -> Result<()> {
        ensure!(self.can_answer(), "invalid_transition");
        let w = self
            .waits
            .iter_mut()
            .find(|w| w.pending() && w.id == id && form.is_none_or(|f| w.form == f))
            .context("suspension_not_found")?;
        ensure!(!w.prompt.expired(), "suspension_expired");
        let reply = match reply {
            Reply::Text(text) if form.is_some() && w.prompt.control != "select" => {
                let value = if matches!(
                    w.prompt.schema.0["type"].as_str(),
                    Some("boolean" | "object" | "array" | "number" | "integer" | "null")
                ) {
                    parse_json(text.as_bytes())
                        .map_err(|_| anyhow::anyhow!("invalid_resume_data"))?
                } else {
                    Value::String(text)
                };
                Reply::Data(value)
            }
            Reply::Choice(index) if form.is_some() && w.prompt.control == "select" => {
                let item = w.form_item();
                Reply::Data(
                    item["options"][index]
                        .get("value")
                        .context("invalid_resume_data")?
                        .clone(),
                )
            }
            other => other,
        };
        match (&w.action, &reply) {
            (_, Reply::Decline) if form.is_some() => {}
            (Some(action), Reply::Approve(digest))
                if form.is_some() && *digest == hash(&[&action.to_string()]) => {}
            (Some(_), _) => anyhow::bail!("human_approval_required"),
            (None, Reply::Data(data)) => {
                ensure!(w.prompt.schema.check(data).is_ok(), "invalid_resume_data")
            }
            _ => anyhow::bail!("invalid_resume_data"),
        }
        if let Some(exec) = self.executions.get_mut(&w.step) {
            exec.resolution = Some(
                match &reply {
                    Reply::Approve(_) => "approved",
                    Reply::Decline => "declined",
                    _ => "answered",
                }
                .into(),
            );
        }
        w.reply = Some(reply);
        self.changed_step = Some(w.step.clone());
        if self.status == Status::Suspended {
            self.status = Status::Running;
        }
        Ok(())
    }
}

// Only the authenticated human-interaction handler calls this entry point.
// The scope, run, originating turn and request ID come from the durable record.
pub async fn respond_to_questionnaire(
    store: &pioneer_crud::CrudStore,
    scope: &Scope,
    run_id: &str,
    thread: &str,
    turn: &str,
    form: &str,
    response: &Value,
) -> Result<()> {
    let id = response["suspensionId"]
        .as_str()
        .context("invalid_resume_data")?;
    let reply = match response["decision"].as_str() {
        Some("decline") => Reply::Decline,
        Some("approve") => Reply::Approve(
            response["actionHash"]
                .as_str()
                .context("invalid_resume_data")?
                .into(),
        ),
        Some("answer") => Reply::Text(
            response["text"]
                .as_str()
                .context("invalid_resume_data")?
                .into(),
        ),
        Some("choose") => Reply::Choice(
            response["optionIndex"]
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
                .context("invalid_resume_data")?,
        ),
        _ => anyhow::bail!("invalid_resume_data"),
    };
    loop {
        let row = service::load(store, scope, run_id, "run").await?;
        let mut run: Run = serde_json::from_str(&row.body)?;
        ensure!(
            run.origin.thread == thread && run.origin.turn.as_deref() == Some(turn),
            "access_denied"
        );
        run.answer(id, reply.clone(), Some(form))?;
        let (next, event) = run.snapshot(scope, run_id, &row.workflow_id, row.version + 1)?;
        if store
            .workflow_commit(scope, None, crate::triggers::transition(next, event)?)
            .await?
        {
            return Ok(());
        }
        tokio::task::yield_now().await;
    }
}
