//! Triggers are versioned independently of the graph. Runtime progress and
//! operator edits use the same CAS, but only edits change the public generation.
//! A firing, its cursor, provenance and the new run are committed together.
use super::*;
use anyhow::{Context, bail, ensure};
use pioneer_crud::{CrudStore, WORKFLOW_PAGE};
use pioneer_protocol::{WorkflowOverlapPolicy as OverlapPolicy, WorkflowSchedule, WorkflowTimer};
use pioneer_triggers::{CatchUpPolicy, Schedule, Scheduler, TriggerSpec};
use service::{load, string};
use std::sync::Mutex;

type Writes = Vec<(Record, Option<i64>)>;

pub(super) fn transition(row: Record, event: Record) -> Result<Writes> {
    let mut writes = vec![];
    let body: Value = serde_json::from_str(&event.body)?;
    if let Some(outcome) = body.get("outcome") {
        let mut outcome = outcome.clone();
        if let Some(via) = body.get("via") {
            outcome["via"] = via.clone();
        }
        writes.push((
            record(
                &Scope::of(&row),
                "outcome",
                "",
                &row.workflow_id,
                0,
                outcome.to_string(),
                false,
            ),
            None,
        ));
    }
    let prev = row.version - 1;
    writes.extend([(row, Some(prev)), (event, None)]);
    Ok(writes)
}

#[derive(Serialize, Deserialize, Clone)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
enum Spec {
    ScheduledAt {
        scheduled_at: i64,
        timezone: Option<String>,
        catch_up_policy: Option<CatchUpPolicy>,
    },
    Interval {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        end_at: Option<i64>,
        interval_seconds: i64,
        interval_anchor_at: Option<i64>,
        catch_up_policy: Option<CatchUpPolicy>,
    },
    Cron {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        end_at: Option<i64>,
        cron_expr: String,
        timezone: String,
        catch_up_policy: Option<CatchUpPolicy>,
    },
    External {
        source: String,
    },
    Dependency {
        policy: pioneer_protocol::TaskDependencyTriggerPolicy,
    },
    WorkflowEvents {
        workflow_ids: Vec<String>,
        events: Vec<Status>,
        schedule: Option<Schedule>,
    },
}

impl Spec {
    fn end_at(&self) -> Option<i64> {
        match self {
            Self::Interval { end_at, .. } | Self::Cron { end_at, .. } => *end_at,
            _ => None,
        }
    }
    fn timer(&self) -> Option<TriggerSpec> {
        match self {
            Self::ScheduledAt {
                scheduled_at,
                timezone,
                catch_up_policy,
            } => Some(TriggerSpec::ScheduledAt {
                scheduled_at: *scheduled_at,
                timezone: timezone.clone(),
                catch_up_policy: *catch_up_policy,
            }),
            Self::Interval {
                interval_seconds,
                interval_anchor_at,
                catch_up_policy,
                ..
            } => Some(TriggerSpec::Interval {
                interval_seconds: *interval_seconds,
                interval_anchor_at: *interval_anchor_at,
                catch_up_policy: *catch_up_policy,
            }),
            Self::Cron {
                cron_expr,
                timezone,
                catch_up_policy,
                ..
            } => Some(TriggerSpec::Cron {
                cron_expr: cron_expr.clone(),
                timezone: timezone.clone(),
                catch_up_policy: *catch_up_policy,
            }),
            Self::Dependency { policy } => policy.schedule.as_ref().map(Into::into),
            Self::WorkflowEvents { schedule, .. } => schedule.as_ref().map(Into::into),
            Self::External { .. } => None,
        }
    }
    fn recurring(&self) -> bool {
        matches!(
            self.timer(),
            Some(TriggerSpec::Interval { .. } | TriggerSpec::Cron { .. })
        )
    }
    fn timer_context(&self) -> Option<Value> {
        // Event subscriptions can have their own independent calendar.
        match self.timer()? {
            TriggerSpec::ScheduledAt { timezone, .. } => {
                Some(json!({"kind":"scheduled_at","timezone":timezone}))
            }
            TriggerSpec::Interval {
                interval_seconds, ..
            } => Some(json!({"kind":"interval","intervalSeconds":interval_seconds})),
            TriggerSpec::Cron {
                cron_expr,
                timezone,
                ..
            } => Some(json!({"kind":"cron","cronExpr":cron_expr,"timezone":timezone})),
            _ => None,
        }
    }
    fn events(&self) -> bool {
        matches!(self, Self::WorkflowEvents { .. } | Self::Dependency { .. })
    }
    fn task_sources(&self) -> Option<&pioneer_protocol::TaskDependencyTriggerPolicy> {
        match self {
            Self::Dependency { policy } => Some(policy),
            _ => None,
        }
    }
    fn webhook(&self) -> bool {
        matches!(self, Self::External { .. })
    }
    fn validate(&self) -> Result<()> {
        match self {
            Self::WorkflowEvents {
                workflow_ids,
                events,
                ..
            } => {
                ensure!(
                    !workflow_ids.is_empty()
                        && !events.is_empty()
                        && events.iter().all(|s| s.terminal() || *s == Status::Blocked),
                    "invalid_trigger"
                );
            }
            Self::Dependency { policy } => {
                let spec = TriggerSpec::Dependency {
                    policy: policy.clone(),
                };
                ensure!(
                    spec.subscription().is_some() && Scheduler::validate(&spec).is_ok(),
                    "invalid_trigger"
                );
            }
            Self::External { source } => ensure!(source == "webhook", "invalid_trigger"),
            _ => {}
        }
        ensure!(self.end_at().is_none_or(|end| end >= 0), "invalid_trigger");
        if let Some(spec) = self.timer() {
            Scheduler::validate(&spec).map_err(|_| {
                Issue::new(
                    "invalid_trigger",
                    "trigger",
                    "Check the time, timezone and catch-up settings against the trigger schema.",
                )
            })?;
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum State {
    Active,
    Paused,
    Finished,
    Deleted,
}

#[derive(Deserialize)]
struct CalendarRun {
    status: Status,
    trigger: Option<Value>,
}

#[derive(Serialize, Deserialize)]
struct Trigger {
    spec: Spec,
    #[serde(default)]
    overlap_policy: OverlapPolicy,
    // At most one under a guarded policy. Switching from allow may inherit
    // several unfinished runs. Manual starts never replace their IDs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    calendar_runs: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    queued_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    metadata: Option<serde_json::Map<String, Value>>,
    state: State,
    generation: i64,
    next: Option<i64>,
    cursors: BTreeMap<String, i64>,
    template: Run,
    admission: Value,
    key: Option<String>,
    last: Option<Value>,
    count: u64,
}

// Only needed on an explicit transition from allow. The latest occurrence
// alone is insufficient: an older run may still be waiting for an answer.
// A concurrent admission changes the trigger version, fencing the edit.
async fn unfinished_calendar_runs(
    store: &CrudStore,
    scope: &Scope,
    wf: &str,
    schedule: &str,
) -> Result<Vec<String>> {
    let mut ids = Vec::new();
    let mut cursor = String::new();
    loop {
        let page = store
            .workflow_history(scope, "run", Some(wf), &cursor)
            .await?;
        let more = page.len() == WORKFLOW_PAGE as usize;
        for row in page {
            let run: CalendarRun = serde_json::from_str(&row.body)?;
            cursor = row.id;
            if !run.status.terminal()
                && run.trigger.is_some_and(|origin| {
                    origin["kind"] == "schedule" && origin["scheduleId"] == schedule
                })
            {
                ids.push(cursor.clone());
            }
        }
        if !more {
            return Ok(ids);
        }
        tokio::task::yield_now().await;
    }
}

fn now() -> i64 {
    (execution::now_ms() / 1000) as i64
}
fn trigger_id(key: &str) -> String {
    hash(&["workflow-trigger", key])[..21].to_owned()
}
impl Trigger {
    fn enforce_end(&mut self) {
        if self
            .next
            .zip(self.spec.end_at())
            .is_some_and(|(next, end)| next > end)
        {
            self.next = None;
        }
        // endAt bounds scheduled times. An eligible slot may still be
        // waiting for its predecessor after the last calendar deadline.
        if self.state == State::Active
            && self.next.is_none()
            && self.queued_at.is_none()
            && !self.spec.events()
            && !self.spec.webhook()
        {
            self.state = State::Finished;
        }
    }
    fn view(&self, row: &Record) -> Value {
        json!({"scheduleId":row.id,"workflowId":row.workflow_id,"revision":self.template.revision,
            "generation":self.generation,"state":self.state,"trigger":self.spec,"metadata":self.metadata,
            "overlapPolicy":self.overlap_policy,"queuedAt":self.queued_at,
            "nextFireAt":self.next,"lastOccurrence":self.last,"runCount":self.count})
    }
    fn row(&self, scope: &Scope, id: &str, wf: &str, version: i64) -> Result<Record> {
        let mut row = record(
            scope,
            "trigger",
            id,
            wf,
            version,
            serde_json::to_string(self)?,
            self.state == State::Active && !self.spec.webhook(),
        );
        row.pending_card = true;
        Ok(row)
    }
    async fn reset(&mut self, service: &WorkflowService, scope: &Scope) -> Result<()> {
        self.cursors.clear();
        match &self.spec {
            Spec::Dependency { policy } => {
                for id in &policy.depends_on_task_ids {
                    service
                        .host
                        .authorize_binding(
                            &service.origin,
                            &Binding {
                                task: id.clone(),
                                run: None,
                            },
                            "workflow_run_get",
                        )
                        .await?;
                    self.cursors
                        .insert(id.clone(), service.store.task_event_frontier(id).await?);
                }
            }
            Spec::WorkflowEvents { workflow_ids, .. } => {
                for id in workflow_ids {
                    load(&service.store, scope, id, "workflow").await?;
                    let seq = service
                        .store
                        .workflow_history(scope, "outcome", Some(id), "")
                        .await?
                        .first()
                        .map_or(0, |r| r.version);
                    self.cursors.insert(id.clone(), seq);
                }
            }
            _ => {}
        }
        ensure!(
            service
                .host
                .check_trigger(
                    scope,
                    &self.admission,
                    self.spec.events(),
                    self.spec.task_sources()
                )
                .await?,
            "access_denied"
        );
        self.next = self
            .spec
            .timer()
            .map(|t| Scheduler::initial_next_fire_at(&t, now()))
            .transpose()?
            .flatten();
        self.state = State::Active;
        Ok(())
    }
}

#[derive(Debug)]
struct ConcurrentFire;
impl std::fmt::Display for ConcurrentFire {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("concurrent firing")
    }
}
impl std::error::Error for ConcurrentFire {}
// Deleted bindings are retained for idempotent management and audit.
// Use the last visible ID as a cursor when a page crosses tombstones.
async fn binding_page(
    store: &CrudStore,
    scope: &Scope,
    wf: Option<&str>,
    cursor: &str,
) -> Result<(Vec<(Record, Trigger)>, Option<String>)> {
    let mut before = cursor.to_owned();
    let mut items = Vec::new();
    loop {
        let rows = store
            .workflow_history(scope, "trigger", wf, &before)
            .await?;
        let more = rows.len() == WORKFLOW_PAGE as usize;
        for row in rows {
            before = row.id.clone();
            let binding: Trigger = serde_json::from_str(&row.body)?;
            if binding.state == State::Deleted {
                continue;
            }
            items.push((row, binding));
            if items.len() == WORKFLOW_PAGE as usize {
                return Ok((items, Some(before)));
            }
        }
        if !more {
            return Ok((items, None));
        }
    }
}
/// Project the calendar only. Never return the trigger view or the run template.
pub(super) async fn viewer_schedules(
    store: &CrudStore,
    scope: &Scope,
    workflow: &str,
    revision: i64,
) -> Result<Vec<WorkflowSchedule>> {
    let mut schedules = Vec::new();
    let mut cursor = String::new();
    loop {
        let (page, next) = binding_page(store, scope, Some(workflow), &cursor).await?;
        for (_, binding) in page {
            if binding.template.revision != revision {
                continue;
            }
            let overlap = binding.overlap_policy;
            let timer = match binding.spec.timer() {
                Some(TriggerSpec::ScheduledAt {
                    scheduled_at,
                    timezone,
                    ..
                }) => WorkflowTimer::ScheduledAt {
                    at: scheduled_at,
                    timezone,
                },
                Some(TriggerSpec::Interval {
                    interval_seconds, ..
                }) => WorkflowTimer::Interval {
                    seconds: interval_seconds,
                    overlap,
                },
                Some(TriggerSpec::Cron {
                    cron_expr,
                    timezone,
                    ..
                }) => WorkflowTimer::Cron {
                    expression: cron_expr,
                    timezone,
                    overlap,
                },
                _ => continue,
            };
            let state = match binding.state {
                State::Active => "active",
                State::Paused => "paused",
                State::Finished => "finished",
                State::Deleted => continue,
            };
            let title = binding.metadata.as_ref().and_then(|m| {
                ["title", "name"].into_iter().find_map(|k| {
                    m.get(k)?
                        .as_str()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                })
            });
            schedules.push(WorkflowSchedule {
                title,
                state: state.into(),
                timer,
            });
        }
        let Some(next) = next else { break };
        cursor = next;
    }
    Ok(schedules)
}

impl WorkflowService {
    // URLs are issued only for explicit management/detail, never stored in
    // receipts, cards, graph revisions or the schedule collection.
    async fn endpoint(&self, scope: &Scope, mut result: Value) -> Result<Value> {
        if result["trigger"]["kind"] == "external" && result["state"] == "active" {
            let id = string(&result, "scheduleId")?;
            let row = load(&self.store, scope, id, "trigger").await?;
            let current: Trigger = serde_json::from_str(&row.body)?;
            if current.state == State::Active
                && result["generation"] == current.generation
                && let Some(key) = &current.key
            {
                let (url, network) = self.host.webhook_endpoint(id, key, false).await?;
                result["webhookUrl"] = json!(url);
                result["webhookScope"] = json!(network);
            }
        }
        Ok(result)
    }

    pub(super) async fn schedules(&self, scope: &Scope, args: &Value) -> Result<Value> {
        let id = args["scheduleId"].as_str();
        let wf = args["workflowId"].as_str();
        let cursor = args["cursor"].as_str().unwrap_or("");
        let history = args["view"] == "history";
        if let Some(id) = id {
            let row = load(&self.store, scope, id, "trigger").await?;
            let t: Trigger = serde_json::from_str(&row.body)?;
            ensure!(
                (history || t.state != State::Deleted) && wf.is_none_or(|f| f == row.workflow_id),
                "not_found"
            );
            if !history {
                let view = t.view(&row);
                if t.spec.webhook() && self.allowed.iter().any(|n| n == "workflow_schedule_set") {
                    ensure!(
                        self.host
                            .authorize(&self.origin, "workflow_schedule_set")
                            .await?
                            == *scope,
                        "access_denied"
                    );
                    return self.endpoint(scope, view).await;
                }
                return Ok(view);
            }
        }
        if !history {
            let (bindings, next) = binding_page(&self.store, scope, wf, cursor).await?;
            let items = bindings
                .iter()
                .map(|(row, t)| t.view(row))
                .collect::<Vec<_>>();
            return Ok(json!({"items":items,"nextCursor":next}));
        }
        let id = id.context("invalid_trigger")?;
        let rows = self
            .store
            .workflow_history(scope, "occurrence", Some(id), cursor)
            .await?;
        let mut items = vec![];
        for row in &rows {
            let mut occurrence = serde_json::from_str::<Value>(&row.body)?;
            if let Some(rid) = occurrence["runId"].as_str()
                && let Some(run) = self.store.workflow_record(scope, rid).await?
            {
                occurrence["runStatus"] = json!(serde_json::from_str::<Run>(&run.body)?.status);
            }
            items.push(occurrence);
        }
        let next = (rows.len() == WORKFLOW_PAGE as usize).then(|| &rows[rows.len() - 1].id);
        Ok(json!({"items":items,"nextCursor":next}))
    }

    pub(super) async fn set_schedule(&self, scope: &Scope, args: &Value) -> Result<Value> {
        // The dispatcher increments the storage version, never the user's
        // generation. Re-read an intervening firing before applying an edit.
        let mut retries_left = 2;
        loop {
            match self.try_set_schedule(scope, args).await {
                Err(e) if e.is::<ConcurrentFire>() && retries_left > 0 => {
                    retries_left -= 1;
                    tokio::task::yield_now().await;
                }
                Err(e) => {
                    let (key, signature) =
                        service::request_identity(scope, "workflow_schedule_set", args)?;
                    if let Some(view) = self.receipt(scope, &key, &signature).await? {
                        return self.endpoint(scope, view).await;
                    }
                    if e.is::<ConcurrentFire>() {
                        bail!("revision_conflict");
                    }
                    return Err(e);
                }
                other => return other,
            }
        }
    }
    async fn try_set_schedule(&self, scope: &Scope, args: &Value) -> Result<Value> {
        let wf = string(args, "workflowId")?;
        let (key, signature) = service::request_identity(scope, "workflow_schedule_set", args)?;
        if let Some(view) = self.receipt(scope, &key, &signature).await? {
            return self.endpoint(scope, view).await;
        }
        let action = string(args, "action")?;
        let head = load(&self.store, scope, wf, "workflow").await?;
        let meta: Head = serde_json::from_str(&head.body)?;
        let mut grants = vec![];
        let id = if action == "create" {
            ensure!(args.get("scheduleId").is_none(), "invalid_trigger");
            match args["scheduleKey"].as_str() {
                Some(stable) => trigger_id(&hash(&[
                    "schedule-key",
                    &scope.workspace,
                    &scope.root,
                    &scope.owner,
                    wf,
                    stable,
                ])),
                None => trigger_id(&key),
            }
        } else {
            string(args, "scheduleId")?.to_owned()
        };
        let (mut prior, expected) = if action == "create" {
            (None, None)
        } else {
            let row = load(&self.store, scope, &id, "trigger").await?;
            let mut prior: Trigger = serde_json::from_str(&row.body)?;
            ensure!(
                row.workflow_id == wf && prior.state != State::Deleted,
                "not_found"
            );
            if let Some(g) = args["expectedGeneration"].as_i64() {
                ensure!(g == prior.generation, "revision_conflict");
            }
            if action == "run_now" {
                ensure!(
                    prior.state == State::Active
                        && prior.spec.timer().is_some()
                        && !prior.spec.events()
                        && prior.spec.end_at().is_none_or(|end| now() <= end),
                    "invalid_transition"
                );
                let fire = Fire {
                    origin: json!({"kind":"manual"}),
                    data: None,
                    via: vec![],
                };
                // Preserve the armed deadline, cursor and public generation. The
                // receipt and occurrence must commit with the new run.
                let ids = prior
                    .dispatch(
                        &self.store,
                        &*self.host,
                        &row,
                        vec![fire],
                        vec![],
                        Some((&key, &signature)),
                    )
                    .await?;
                if let Some(ids) = ids {
                    return prior.manual_result(&row, &ids);
                }
                return Err(ConcurrentFire.into());
            }
            (Some(prior), Some(row.version))
        };
        let generation = prior.as_ref().map_or(1, |t| t.generation + 1);
        let mut t = match action {
            "create" | "update" => {
                ensure!(!meta.archived, "archived");
                let rev = args["revision"]
                    .as_i64()
                    .or_else(|| prior.as_ref().map(|t| t.template.revision))
                    .context("revision required")?;
                let spec: Spec = if let Some(v) = args.get("trigger") {
                    serde_json::from_value(v.clone())
                        .map_err(|_| anyhow::anyhow!("invalid_trigger"))?
                } else {
                    prior.as_ref().context("invalid_trigger")?.spec.clone()
                };
                spec.validate()?;
                let overlap_policy = match args.get("overlapPolicy") {
                    Some(value) => {
                        ensure!(spec.recurring(), "invalid_trigger");
                        serde_json::from_value(value.clone())
                            .map_err(|_| anyhow::anyhow!("invalid_trigger"))?
                    }
                    None if spec.recurring() => prior
                        .as_ref()
                        .filter(|old| old.spec.recurring())
                        .map_or(OverlapPolicy::Skip, |old| old.overlap_policy),
                    None => OverlapPolicy::Allow,
                };
                let input = args
                    .get("inputData")
                    .cloned()
                    .or_else(|| prior.as_ref().map(|t| t.template.input.clone()))
                    .unwrap_or_else(|| json!({}));
                let plan = service::definition(&self.store, scope, wf, rev).await?;
                plan.require_resources(&*self.host)?;
                if spec.timer().is_some() {
                    plan.check_input(&input)?;
                }
                let title = plan
                    .doc
                    .description
                    .clone()
                    .unwrap_or_else(|| plan.doc.id.clone());
                let mut template = plan
                    .prepare_run(
                        &*self.host,
                        &self.origin,
                        rev,
                        title,
                        input,
                        &mut grants,
                        None,
                    )
                    .await?;
                template
                    .data
                    .configure(&plan, args, prior.as_ref().map(|p| &p.template.data))?;
                let admission = self.host.program_authority(&self.origin).await?;
                let secret = if spec.webhook() {
                    let secret = prior
                        .as_ref()
                        .and_then(|t| t.key.clone())
                        .unwrap_or_else(|| hash(&["workflow-webhook", &key]));
                    self.host.webhook_endpoint(&id, &secret, true).await?;
                    Some(secret)
                } else {
                    None
                };
                let mut t = Trigger {
                    spec,
                    overlap_policy,
                    calendar_runs: Vec::new(),
                    queued_at: None,
                    metadata: args["metadata"]
                        .as_object()
                        .cloned()
                        .or_else(|| prior.as_ref().and_then(|t| t.metadata.clone())),
                    template,
                    admission,
                    key: secret,
                    generation,
                    state: State::Active,
                    next: None,
                    cursors: Default::default(),
                    last: prior.as_ref().and_then(|t| t.last.clone()),
                    count: prior.as_ref().map_or(0, |t| t.count),
                };
                t.reset(self, scope).await?;
                if let Some(old) = prior.as_ref() {
                    if overlap_policy != OverlapPolicy::Allow {
                        t.calendar_runs =
                            if old.overlap_policy == OverlapPolicy::Allow && old.count > 0 {
                                unfinished_calendar_runs(&self.store, scope, wf, &id).await?
                            } else {
                                old.calendar_runs.clone()
                            };
                    }
                    // Never replay an old slot against a replacement graph or input.
                    if overlap_policy == OverlapPolicy::QueueLatest
                        && old.spec.timer() == t.spec.timer()
                        && old.spec.end_at() == t.spec.end_at()
                        && old.template.revision == rev
                        && old.template.input == t.template.input
                        && old.template.data.request == t.template.data.request
                        && old.template.data.initial == t.template.data.initial
                    {
                        t.queued_at = old.queued_at;
                    }
                    // Editing only the input or pinned revision must not discard
                    // pending events or move an interval's anchor to edit time.
                    if old.state == State::Active {
                        if old.spec.timer() == t.spec.timer()
                            && (old.next.is_some() || old.spec.end_at() == t.spec.end_at())
                        {
                            t.next = old.next;
                        }
                        if std::mem::discriminant(&old.spec) == std::mem::discriminant(&t.spec) {
                            for (source, seq) in &mut t.cursors {
                                if let Some(previous) = old.cursors.get(source) {
                                    *seq = *previous;
                                }
                            }
                        }
                    } else if old.state == State::Paused {
                        t.state = State::Paused;
                        t.next = None;
                    } else if args.get("trigger").is_none() {
                        // A revision-only edit cannot re-arm a consumed one-shot.
                        t.state = State::Finished;
                        t.next = None;
                    }
                }
                t
            }
            "pause" | "resume" | "finish" | "delete" => {
                ensure!(
                    args.get("revision").is_none()
                        && args.get("trigger").is_none()
                        && args.get("inputData").is_none(),
                    "invalid_trigger"
                );
                let mut t = prior.take().context("not_found")?;
                match action {
                    "pause" if t.state == State::Active => {
                        t.state = State::Paused;
                        t.next = None;
                    }
                    "resume" if t.state == State::Paused => {
                        ensure!(!meta.archived, "archived");
                        t.reset(self, scope).await?;
                    }
                    "finish" => {
                        t.state = State::Finished;
                        t.queued_at = None;
                        t.next = None;
                    }
                    "delete" => {
                        t.state = State::Deleted;
                        t.queued_at = None;
                        t.key = None;
                        t.next = None;
                    }
                    _ => bail!("invalid_transition"),
                }
                t
            }
            _ => bail!("invalid_trigger"),
        };
        t.enforce_end();
        t.generation = generation;
        let row = t.row(scope, &id, wf, expected.unwrap_or(0) + 1)?;
        let result = t.view(&row);
        let receipt = record(
            scope,
            "receipt",
            &key,
            wf,
            1,
            json!({"signature":signature,"result":result}).to_string(),
            false,
        );
        let applied = self
            .store
            .publish_workflow(
                scope,
                Some((wf, head.version)),
                vec![(row, expected), (receipt, None)],
                &grants,
            )
            .await?;
        let result = if applied {
            result
        } else if let Some(replayed) = self.receipt(scope, &key, &signature).await? {
            replayed
        } else {
            if let Some(version) = expected {
                let latest = load(&self.store, scope, &id, "trigger").await?;
                let current: Trigger = serde_json::from_str(&latest.body)?;
                if current.generation == generation - 1 && latest.version != version {
                    return Err(ConcurrentFire.into());
                }
            }
            bail!("revision_conflict")
        };
        self.endpoint(scope, result).await
    }
}

// An observation of a future deadline arms it for this live dispatcher.
// Process-local state affects lateness only. Durable CAS decides ownership.
#[derive(Default)]
pub(super) struct Clocks(Mutex<BTreeMap<String, (i64, i64)>>);
impl Clocks {
    fn armed(&self, row: &Record, t: &Trigger, now: i64) -> bool {
        let mut clocks = self.0.lock().unwrap_or_else(|poison| poison.into_inner());
        let Some(at) = t.next else {
            clocks.remove(&row.id);
            return false;
        };
        let slot = (t.generation, at);
        if at > now {
            clocks.insert(row.id.clone(), slot);
            false
        } else {
            clocks.get(&row.id) == Some(&slot)
        }
    }
    pub fn retain(&self, ids: &BTreeSet<String>) {
        self.0
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .retain(|id, _| ids.contains(id));
    }
}

struct Fire {
    origin: Value,
    data: Option<(&'static str, Value)>,
    via: Vec<String>,
}

impl Trigger {
    // A parked run can have active=false. Only a terminal status releases
    // the slot. History cleanup may already have removed a terminal run.
    async fn calendar_busy(&mut self, store: &CrudStore, scope: &Scope) -> Result<bool> {
        while let Some(id) = self.calendar_runs.last() {
            if let Some(record) = store.workflow_record(scope, id).await? {
                let run: CalendarRun = serde_json::from_str(&record.body)?;
                if !run.status.terminal() {
                    return Ok(true);
                }
            }
            self.calendar_runs.pop();
        }
        Ok(false)
    }

    fn defer_slot(&mut self, row: &Record, at: i64, writes: &mut Writes) {
        let mut origin = json!({"kind":"schedule","scheduledAt":at,"scheduleId":row.id,
            "generation":self.generation,"reason":"overlap","blockingRunId":self.calendar_runs.last()});
        let outcome = if self.overlap_policy == OverlapPolicy::QueueLatest {
            if let Some(previous) = self.queued_at.replace(at) {
                origin["replacesScheduledAt"] = json!(previous);
            }
            "queued"
        } else {
            "skipped"
        };
        self.log(row, origin, outcome, None, writes);
    }

    // Read only committed source events, never reconstruct a missed firing
    // from the latest status. Advance the cursor even over unmatched events.
    async fn collect(
        &mut self,
        store: &CrudStore,
        scope: &Scope,
        events: &mut Vec<Fire>,
    ) -> Result<bool> {
        let mut changed = false;
        for (id, seq) in &mut self.cursors {
            match &self.spec {
                Spec::Dependency { policy } => {
                    let page = store
                        .get_task_events_page(id, Some(*seq), WORKFLOW_PAGE as usize)
                        .await?;
                    for event in page.events {
                        *seq = event.sequence;
                        changed = true;
                        if let Some(mut src) =
                            pioneer_crud::task_subscription_source(&event.id, &event.payload)
                            && policy.events.contains(&src.event)
                        {
                            store.resolve_task_subscription_candidate(&mut src).await?;
                            events.push(Fire {
                                origin: json!({"kind":"task_event","eventId":event.id,"taskId":id,
                                    "sourceRunId":src.run_id,"event":src.event}),
                                via: vec![],
                                data: Some(("event", json!(src))),
                            });
                            break;
                        }
                    }
                }
                Spec::WorkflowEvents { events: filter, .. } => {
                    if let Some(row) = store.workflow_next_outcome(scope, id, *seq).await? {
                        changed = true;
                        *seq = row.version;
                        let mut data: Value = serde_json::from_str(&row.body)?;
                        let via = match data.as_object_mut().and_then(|obj| obj.remove("via")) {
                            Some(v) => serde_json::from_value(v)?,
                            None => vec![],
                        };
                        let status: Status = serde_json::from_value(data["status"].clone())?;
                        if filter.contains(&status) {
                            events.push(Fire{
                                origin:json!({"kind":"workflow_event","eventId":row.id,"sourceWorkflowId":id,
                                    "sourceRunId":data["runId"],"event":status}),
                                via,
                                data:Some(("event",data)),
                            });
                        }
                    }
                }
                _ => bail!("invalid_trigger"),
            }
        }
        Ok(changed)
    }
    fn log(
        &mut self,
        row: &Record,
        mut origin: Value,
        outcome: &str,
        run: Option<&str>,
        writes: &mut Writes,
    ) {
        origin["outcome"] = json!(outcome);
        origin["recordedAtMs"] = json!(execution::now_ms());
        origin["revision"] = json!(self.template.revision);
        origin["runId"] = json!(run);
        let id = format!("occ_{}_{:020}_{:020}", row.id, row.version, writes.len());
        writes.push((
            record(
                &Scope::of(row),
                "occurrence",
                &id,
                &row.id,
                row.version,
                origin.to_string(),
                false,
            ),
            None,
        ));
        self.last = Some(origin);
    }
    fn manual_result(&self, row: &Record, ids: &[String]) -> Result<Value> {
        let mut result = self.view(row);
        result["runId"] = json!(ids.first().context("missing manual run")?);
        Ok(result)
    }
    async fn dispatch(
        &mut self,
        store: &CrudStore,
        host: &dyn Host,
        row: &Record,
        fires: Vec<Fire>,
        mut writes: Writes,
        receipt: Option<(&str, &str)>,
    ) -> Result<Option<Vec<String>>> {
        let scope = Scope::of(row);
        let wf = &row.workflow_id;
        let visible = !fires.is_empty() || !writes.is_empty();
        let mut guards = None;
        let mut run_ids = vec![];
        if !fires.is_empty() {
            let head = load(store, &scope, wf, "workflow").await?;
            let meta: Head = serde_json::from_str(&head.body)?;
            guards = Some((wf.as_str(), head.version));
            let plan = service::definition(store, &scope, wf, self.template.revision).await?;
            let denied = if meta.archived {
                Some("archived")
            } else if !host
                .check_trigger(
                    &scope,
                    &self.admission,
                    self.spec.events(),
                    self.spec.task_sources(),
                )
                .await?
            {
                Some("access_denied")
            } else if plan.require_resources(host).is_err() {
                Some("resource_unavailable")
            } else {
                None
            };
            for mut fire in fires {
                // A recovery batch can contain several slots. The first
                // successful admission also fences later slots in this CAS.
                if fire.origin["kind"] == "schedule" && !self.calendar_runs.is_empty() {
                    self.defer_slot(
                        row,
                        fire.origin["scheduledAt"]
                            .as_i64()
                            .context("missing slot")?,
                        &mut writes,
                    );
                    continue;
                }
                fire.origin["scheduleId"] = json!(row.id);
                fire.origin["generation"] = json!(self.generation);
                let mut run = self.template.clone();
                if let Some((field, data)) = fire.data {
                    if !run.input.is_object() {
                        run.input = json!({"inputData":run.input});
                    }
                    run.input[field] = data;
                }
                if let Some(code) = denied.or_else(|| {
                    plan.check_input(&run.input)
                        .is_err()
                        .then_some("input_schema_failed")
                }) {
                    if self.spec.webhook() || receipt.is_some() {
                        bail!(code)
                    }
                    if code == "access_denied" {
                        fire.origin = json!({"scheduleId":row.id,"kind":fire.origin["kind"],"generation":self.generation});
                    }
                    self.log(row, fire.origin, code, None, &mut writes);
                    continue;
                }
                // Tickets pin the selection, not the identity of a dispatch.
                // Child instances also receive fresh nonces in batch::poll_group.
                for launch in &mut run.launches {
                    launch.nonce = uuid::Uuid::new_v4().simple().to_string();
                }
                // A single event must not feed back into its own subscription.
                // Independent deliveries (including identical POSTs) start new chains.
                if fire.via.contains(&row.id) {
                    fire.origin["reason"] = json!("event_feedback");
                    self.log(row, fire.origin, "skipped", None, &mut writes);
                    continue;
                }
                run.trigger_path = fire.via;
                run.trigger_path.push(row.id.clone());
                run.trigger = Some(fire.origin.clone());
                if run.data.key.is_empty() {
                    run.data.key = plan.doc.id.clone();
                }
                if fire.origin["kind"] == "schedule" {
                    run.data.trigger_details = self.spec.timer_context();
                }
                let refresh = async {
                    run.resolve_decisions(host, &plan).await?;
                    for (slot, child) in &mut run.batch.templates {
                        if let Some(dep) = plan.children.get(slot) {
                            child.resolve_decisions(host, dep).await?;
                        }
                    }
                    Ok::<_, anyhow::Error>(())
                }
                .await;
                if refresh.is_err() {
                    if self.spec.webhook() || receipt.is_some() {
                        bail!("decision_unavailable")
                    }
                    self.log(row, fire.origin, "decision_unavailable", None, &mut writes);
                    continue;
                }
                let result = service::add_run(&scope, wf, run, &mut writes)?;
                let rid = string(&result, "runId")?;
                if fire.origin["kind"] == "schedule" && self.overlap_policy != OverlapPolicy::Allow
                {
                    self.calendar_runs.push(rid.to_owned());
                }
                self.count += 1;
                self.log(row, fire.origin, "published", Some(rid), &mut writes);
                run_ids.push(rid.to_owned());
            }
        }
        if let Some((key, signature)) = receipt {
            let result = self.manual_result(row, &run_ids)?;
            writes.push((
                record(
                    &scope,
                    "receipt",
                    key,
                    wf,
                    1,
                    json!({"signature":signature,"result":result}).to_string(),
                    false,
                ),
                None,
            ));
        }
        self.enforce_end();
        let mut changed = self.row(&scope, &row.id, wf, row.version + 1)?;
        changed.pending_card = visible || row.pending_card;
        writes.push((changed, Some(row.version)));
        Ok(store
            .workflow_commit(&scope, guards, writes)
            .await?
            .then_some(run_ids))
    }
}

pub(super) async fn advance(
    store: &CrudStore,
    host: &dyn Host,
    row: &Record,
    clocks: &Clocks,
    deadline: &mut Option<u64>,
) -> Result<()> {
    advance_at(store, host, row, clocks, deadline, now()).await
}

pub(super) async fn advance_at(
    store: &CrudStore,
    host: &dyn Host,
    row: &Record,
    clocks: &Clocks,
    deadline: &mut Option<u64>,
    now: i64,
) -> Result<()> {
    let mut t: Trigger = serde_json::from_str(&row.body)?;
    if t.state != State::Active || t.spec.webhook() {
        return Ok(());
    }
    let scope = Scope::of(row);
    let mut slots = vec![];
    let mut fires = vec![];
    let mut writes = vec![];
    let armed = clocks.armed(row, &t, now);
    if let Some(at) = t.next {
        if at > now {
            let ms = (at as u64).saturating_mul(1000);
            *deadline = Some(deadline.map_or(ms, |v| v.min(ms)));
        } else {
            let spec = t.spec.timer().context("missing timer")?;
            let due = Scheduler::due_until(
                &spec,
                at,
                now,
                armed,
                WORKFLOW_PAGE as usize,
                t.spec.end_at(),
            )?;
            t.next = due.next_fire_at;
            if due.fire_times.first().copied() != Some(at) {
                let mut skipped = json!({"kind":"schedule","scheduledAt":at,"scheduleId":row.id,"generation":t.generation});
                if let Some(next) = due.fire_times.first() {
                    skipped["before"] = json!(next);
                } else {
                    skipped["through"] = json!(due.last_fire_at);
                }
                t.log(row, skipped, "skipped", None, &mut writes);
            }
            slots = due.fire_times;
        }
    }
    if !slots.is_empty() || t.queued_at.is_some() {
        let busy = t.calendar_busy(store, &scope).await?;
        if busy || t.queued_at.is_some() {
            for at in slots {
                t.defer_slot(row, at, &mut writes);
            }
            // Finish coalescing any paged catch-up backlog before release.
            // No write or timer is needed while parked: the terminal run
            // commit wakes the same workflow worker, including after restart.
            if !busy
                && t.next.is_none_or(|next| next > now)
                && let Some(at) = t.queued_at.take()
            {
                fires.push(Fire {
                    origin: json!({"kind":"schedule","scheduledAt":at,"fromQueue":true}),
                    via: vec![],
                    data: None,
                });
            }
        } else {
            fires.extend(slots.into_iter().map(|at| Fire {
                origin: json!({"kind":"schedule","scheduledAt":at}),
                via: vec![],
                data: None,
            }));
        }
    }
    let moved = t.collect(store, &scope, &mut fires).await?;
    if moved || !fires.is_empty() || !writes.is_empty() {
        t.dispatch(store, host, row, fires, writes, None).await?;
    }
    Ok(())
}

// Only the HTTP adapter uses this lookup. Never return the raw binding or
// launch authority to a remote caller. Authentication precedes body reads.
pub async fn webhook_binding(store: &CrudStore, id: &str) -> Result<Option<String>> {
    let Some(row) = store.workflow_webhook_binding(id).await? else {
        return Ok(None);
    };
    let t: Trigger = serde_json::from_str(&row.body)?;
    Ok(t.key)
}

pub async fn accept_webhook(
    store: &CrudStore,
    host: &dyn Host,
    id: &str,
    key: &str,
    input: &pioneer_protocol::WebhookInput,
) -> Result<String> {
    let mut payload = json!(input);
    if input.encoding == pioneer_protocol::WebhookEncoding::Utf8
        && let Ok(parsed) = parse_json(input.body.as_bytes())
    {
        payload["json"] = parsed;
    }
    let received = chrono::Utc::now().to_rfc3339();
    let request = uuid::Uuid::new_v4().simple().to_string();
    loop {
        let row = store
            .workflow_webhook_binding(id)
            .await?
            .context("not_found")?;
        let mut t: Trigger = serde_json::from_str(&row.body)?;
        ensure!(
            t.key.as_deref() == Some(key) && t.spec.webhook(),
            "not_found"
        );
        ensure!(t.state == State::Active, "invalid_transition");
        let fire = Fire {
            origin: json!({"kind":"webhook","requestId":request,"receivedAt":received}),
            via: vec![],
            data: Some(("webhook", payload.clone())),
        };
        if let Some(mut runs) = t
            .dispatch(store, host, &row, vec![fire], vec![], None)
            .await?
        {
            return runs.pop().context("missing webhook run");
        }
        tokio::task::yield_now().await;
    }
}

// Keep a compact projection on the definition, including the actual run
// outcome. The history endpoint owns full keyset pagination.
pub(super) async fn summary(store: &CrudStore, scope: &Scope, wf: &str) -> Result<Value> {
    let (bindings, next) = binding_page(store, scope, Some(wf), "").await?;
    if bindings.is_empty() {
        return Ok(Value::Null);
    }
    let mut items = vec![];
    for (row, trigger) in bindings {
        let mut item = json!({"scheduleId":row.id,"generation":trigger.generation,
            "revision":trigger.template.revision,"kind":json!(trigger.spec)["kind"],
            "state":trigger.state,"nextFireAt":trigger.next,"runCount":trigger.count,
            "overlapPolicy":trigger.overlap_policy,"queuedAt":trigger.queued_at,
            "lastOccurrence":trigger.last});
        if let Some(id) = item["lastOccurrence"]["runId"]
            .as_str()
            .or_else(|| item["lastOccurrence"]["blockingRunId"].as_str())
            && let Some(record) = store.workflow_record(scope, id).await?
        {
            let run: Run = serde_json::from_str(&record.body)?;
            item["lastStatus"] = json!(run.status);
            item["wakeAtMs"] = run.view(&record)["wakeAtMs"].clone();
        }
        items.push(item);
    }
    Ok(json!({"items":items,"nextCursor":next}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_event_subscriptions_share_the_calendar_and_preserve_all_five_event_types() {
        let mut spec = json!({"kind":"dependency","policy":{
            "mode":"task_events","dependsOnTaskIds":["source"],
            "events":["review_required","run_succeeded","run_failed","run_blocked","run_cancelled"],
            "schedule":{"kind":"cron","cronExpr":"0 9 * * 1-5","timezone":"Europe/Moscow"}
        }});
        let subscription: Spec = serde_json::from_value(spec.clone()).unwrap();
        subscription.validate().unwrap();
        assert_eq!(subscription.task_sources().unwrap().events.len(), 5);
        let calendar: Spec = serde_json::from_value(spec["policy"]["schedule"].clone()).unwrap();
        assert_eq!(subscription.timer(), calendar.timer());
        assert_eq!(
            subscription.timer_context(),
            Some(spec["policy"]["schedule"].clone())
        );
        spec["policy"].as_object_mut().unwrap().remove("schedule");
        let only_events: Spec = serde_json::from_value(spec.clone()).unwrap();
        only_events.validate().unwrap();
        assert!(only_events.timer().is_none());
        spec["policy"]["events"] = json!([]);
        assert!(
            serde_json::from_value::<Spec>(spec)
                .unwrap()
                .validate()
                .is_err()
        );
    }
}
