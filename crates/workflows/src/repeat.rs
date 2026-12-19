//! One durable cursor per repeating graph position. A decision and the
//! completed invocation are journalled together before the next claim.
use super::*;
use graph::{Backoff, LoopMode, Step};

#[derive(Clone, Serialize, Deserialize)]
struct PreviousTask {
    nonce: String,
    binding: Binding,
}

#[derive(Clone, Serialize, Deserialize)]
enum Next {
    Iteration,
    Retry(u64),
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Progress {
    body: Option<(String, LoopMode)>,
    pub(super) iteration: u64,
    pub(super) attempt: u64,
    // The iteration determines whether this value exists. JSON null is valid.
    feedback: Value,
    next: Option<Next>,
    predicate_result: Option<bool>,
    matched_conditions: Vec<usize>,
    check_passed: Option<bool>,
    exit_reason: Option<String>,
    previous: Vec<PreviousTask>,
    last_sequence: i64,
}

impl Progress {
    fn new(step: &Step) -> Self {
        Self {
            body: step
                .repeat
                .as_ref()
                .map(|r| (r.body_id.clone(), r.loop_type)),
            iteration: 1,
            attempt: 1,
            feedback: Value::Null,
            next: None,
            predicate_result: None,
            matched_conditions: vec![],
            check_passed: None,
            exit_reason: None,
            previous: vec![],
            last_sequence: 0,
        }
    }

    pub(super) fn replay(step: &Step, iteration: u64, feedback: Value) -> Self {
        Self {
            iteration,
            feedback,
            ..Self::new(step)
        }
    }
    pub(super) fn view(&self, id: &str) -> Value {
        let mut v = json!({"stepId":id,"attemptNo":self.attempt,"exitReason":self.exit_reason});
        if let Some((body, mode)) = &self.body {
            v["address"] = json!([id, self.iteration, body]);
            v["bodyId"] = json!(body);
            v["iteration"] = json!(self.iteration);
            v["loopType"] = json!(mode);
            v["predicateResult"] = json!(self.predicate_result);
            v["matchedConditions"] = json!(self.matched_conditions);
            if let Some(passed) = self.check_passed {
                v["checkPassed"] = json!(passed);
            }
        }
        if let Some(next) = &self.next {
            match next {
                Next::Iteration => v["nextIteration"] = json!(self.iteration + 1),
                Next::Retry(at) => v["retryAt"] = json!(at),
            }
        }
        v
    }
}

impl Run {
    pub(super) fn feedback(&self, id: &str) -> Option<&Value> {
        self.repetitions
            .get(id)
            .filter(|p| p.iteration > 1)
            .map(|p| &p.feedback)
    }

    pub(super) fn local_bindings<'a>(
        &'a self,
        id: &str,
    ) -> impl Iterator<Item = &'a Binding> + use<'a> {
        self.repetitions
            .get(id)
            .into_iter()
            .flat_map(|p| p.previous.iter().map(|t| &t.binding))
            .chain(self.bindings.get(id))
    }
    pub(super) fn result_bindings<'a>(
        &'a self,
        id: &str,
    ) -> impl Iterator<Item = &'a Binding> + use<'a> {
        self.local_bindings(id)
            .chain(self.batch.dependencies.get(id).into_iter().flatten())
    }

    pub(super) fn previous_task(&self, id: &str, nonce: &str, task: &str) -> bool {
        self.repetitions.get(id).is_some_and(|p| {
            p.previous
                .iter()
                .any(|t| t.nonce == nonce && t.binding.task == task)
        })
    }

    pub(super) fn invocation_id(&self, run: &str, id: &str) -> String {
        match self.repetitions.get(id) {
            Some(p) => format!(
                "workflow-{}",
                hash(&[run, id, &p.iteration.to_string(), &p.attempt.to_string()])
            ),
            None => program::call_id(run, id),
        }
    }

    pub(super) fn pending_next(&self, id: &str) -> bool {
        self.repetitions.get(id).is_some_and(|p| p.next.is_some())
    }

    pub(super) fn retry_deadline(&self) -> Option<u64> {
        if self.status != Status::Running || self.error.is_some() || self.has_declined_branch() {
            return None;
        }
        self.repetitions
            .values()
            .filter_map(|p| match p.next {
                Some(Next::Retry(at)) => Some(at),
                _ => None,
            })
            .min()
    }

    // Prefer unstarted siblings and then the oldest pending decision.
    pub(super) fn admission_order(&self, id: &str, now: u64) -> Option<i64> {
        if self.wake_at.get(id).is_some_and(|at| *at > now) {
            return None;
        }
        let Some(p) = self.repetitions.get(id) else {
            return (!self.finished(id)).then_some(0);
        };
        match p.next {
            Some(Next::Retry(at)) if at > now => None,
            Some(_) => Some(p.last_sequence),
            None => (!self.finished(id)).then_some(0),
        }
    }

    pub(super) fn record_repetition(&mut self, id: &str, sequence: i64, event: &mut Value) {
        if let Some(p) = self.repetitions.get_mut(id) {
            if p.next.is_some() {
                p.last_sequence = sequence;
            }
            event["repetition"] = p.view(id);
            if let Some(program) = self.executions.get(id).and_then(|e| e.program.as_ref()) {
                event["program"] = program.clone();
            }
        }
    }

    pub(super) fn begin_invocation(&mut self, step: &Step) {
        let id = &step.id;
        if step.repeat.is_none()
            && (matches!(step.op, Op::Input(_)) || step.retry.attempts.unwrap_or(0) == 0)
        {
            return;
        }
        let p = self
            .repetitions
            .entry(id.clone())
            .or_insert_with(|| Progress::new(step));
        let Some(next) = p.next.take() else { return };
        match next {
            Next::Iteration => {
                p.iteration += 1;
                p.attempt = 1;
                p.predicate_result = None;
                p.matched_conditions.clear();
                p.check_passed = None;
            }
            Next::Retry(_) => p.attempt += 1,
        }
        if let Some(local) = &step.local {
            self.partial.remove(&local.id);
            self.executions.remove(&local.id);
        }
        self.executions.remove(id);
        self.diagnostics.remove(id);
        if let Some(binding) = self.bindings.remove(id) {
            let launch = self
                .launches
                .iter_mut()
                .find(|l| l.step == *id)
                .expect("accepted Task has a launch");
            let nonce =
                std::mem::replace(&mut launch.nonce, uuid::Uuid::new_v4().simple().to_string());
            p.previous.push(PreviousTask { nonce, binding });
        }
    }

    fn park_invocation(&mut self, id: &str, status: Status, code: Option<&str>) {
        self.transition_at(id, status, code);
        if self.status == Status::Pausing && self.branches().is_none() {
            self.status = Status::Paused;
        }
    }

    pub(super) fn continue_loop(&mut self, plan: &Plan, step: &Step, value: &Value) -> bool {
        let Some(spec) = &step.repeat else {
            return false;
        };
        let mut ctx = plan.predicate_context(&self.input, &self.outputs, Some(value));
        let values = self.data.lookup(&step.id);
        ctx.extra = Some(&values);
        ctx.results.insert(&spec.body_id, value);
        let matched = ctx.matches(&spec.predicate);
        let p = self.repetitions.get_mut(&step.id).expect("loop admission");
        p.predicate_result = Some(matched);
        // A recheck may finish on its count clause with a failing check.
        // Only expose readiness when the author actually tests this boolean.
        let tests_ready =
            |arg: &Value| arg["op"] == "truthy" && arg["value"]["path"] == "inputData.ready";
        if tests_ready(&spec.predicate)
            || spec.predicate["args"]
                .as_array()
                .is_some_and(|args| args.iter().any(tests_ready))
        {
            p.check_passed = value["ready"].as_bool();
        }
        // Retain condition indexes without copying operands or payloads.
        if let Some(args) = spec.predicate["args"].as_array() {
            p.matched_conditions = args
                .iter()
                .enumerate()
                .filter_map(|(i, arg)| ctx.matches(arg).then_some(i))
                .collect();
        }
        if matched == (spec.loop_type == LoopMode::DoUntil) {
            p.feedback = Value::Null;
            p.exit_reason = Some("author_condition".into());
            return false;
        }
        p.feedback = value.clone();
        p.next = Some(Next::Iteration);
        self.park_invocation(&step.id, Status::Succeeded, None);
        true
    }

    pub(super) fn failed_invocation(&mut self, step: &Step, status: Status, code: &str) {
        // Never replay an ambiguous effect, permission decision or user cancellation.
        if matches!(
            code,
            "temporarily_unavailable" | "sandbox_start_failed" | "task_timed_out"
        ) && !self.cancel_requested
            && self.error.is_none()
            && let Some(p) = self.repetitions.get_mut(&step.id)
            && p.attempt <= step.retry.attempts.unwrap_or(0)
        {
            let mut delay = step.retry.delay.unwrap_or(0);
            if matches!(step.retry.backoff, Some(Backoff::Exponential)) && delay != 0 {
                delay = delay.saturating_mul(
                    1u64.checked_shl((p.attempt - 1).try_into().unwrap_or(u32::MAX))
                        .unwrap_or(u64::MAX),
                );
            }
            p.next = Some(Next::Retry(execution::now_ms().saturating_add(delay)));
            self.park_invocation(&step.id, status, Some(code));
        } else {
            self.reject(&step.id, status, code);
        }
    }

    pub(super) fn stop_repetitions(&mut self) {
        let stopping = self.status.terminal() || self.cancel_requested;
        for (id, p) in &mut self.repetitions {
            if p.exit_reason.is_some() {
                continue;
            }
            let reason = self.executions.get(id).and_then(|e| e.stop_reason());
            if p.next.is_none()
                && let Some(reason) = reason
            {
                p.exit_reason = Some(reason.to_owned());
            } else if stopping {
                if p.next.take().is_some()
                    && let Some(exec) = self.executions.get_mut(id)
                {
                    // A completed iteration isn't an inheritable branch output.
                    exec.transition(Status::Cancelled, None);
                }
                p.exit_reason = Some(
                    if self.cancel_requested {
                        "cancelled_by_request"
                    } else {
                        "workflow_stopped"
                    }
                    .into(),
                );
            }
            if p.exit_reason.is_some() {
                p.feedback = Value::Null;
            }
        }
    }
}
