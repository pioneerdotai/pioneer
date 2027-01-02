//! Closed opening facts. Local phases share the existing scenario/work/live
//! owners; none of these confirmations means content presentation or receipt.
use crate::{
    live,
    scenario::{Boundary, Correlation, Observation, Outcome, Scenario},
    work::{ExecutorRole, Trigger, WorkCarrier, WorkKind},
};
use opentelemetry::{
    KeyValue,
    metrics::{Counter, Histogram, Meter},
};
use std::{sync::OnceLock, time::Instant};

static STARTS: OnceLock<Counter<u64>> = OnceLock::new();
static ENDS: OnceLock<Counter<u64>> = OnceLock::new();
static FACTS: OnceLock<Counter<u64>> = OnceLock::new();
static ELAPSED: OnceLock<Histogram<f64>> = OnceLock::new();
pub(crate) fn init(meter: &Meter) {
    let _ = STARTS.set(meter.u64_counter("pioneer.opening.starts").with_description("Enabled opening phase ingress; Intent is the logical caller denominator, including early refusal; not sampled trace counts").build());
    let _ = ENDS.set(meter.u64_counter("pioneer.opening.outcomes").build());
    let _ = FACTS.set(meter.u64_counter("pioneer.opening.facts").build());
    let _ = ELAPSED.set(meter.f64_histogram("pioneer.opening.elapsed").with_unit("ms").with_description("Process-local elapsed for an opening phase, milestone or stage. Nested and parallel samples overlap.").build());
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Phase {
    Intent,
    SubscriptionFlight,
    SubscriptionWait,
    SubscriptionPrerequisite,
    Prepare,
    Apply,
    Hydration,
    InitialHistory,
    NewestHistoryFlight,
    HistoryDependency,
    Core,
    Native,
    ReplayReservation,
    SnapshotFence,
    ReplyAdmission,
    Acknowledge,
    ReplayTail,
    TimelinePage,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Result {
    Confirmed,
    Rejected,
    Noop,
    Superseded,
    Cancelled,
    Deadline,
    TransportLost,
    AuthorizationDenied,
    Failed,
    Unconfirmed,
    CoreObserved,
    NativeObserved,
    Returned,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fact {
    IdOnly,
    CachedHint,
    Navigation,
    Workspace,
    Task,
    NewFlight,
    Join,
    ReadyReceipt,
    Retry,
    ColdStaged,
    ColdDropped,
    ColdOverflow,
    ColdRetired,
    SubscriptionAcknowledged,
    HistoryEmpty,
    HistoryNonempty,
    CoreReady,
    SetupRequired,
    ReadOnly,
    AuthRequired,
    Busy,
    VoiceDisabled,
    Degraded,
    NativeApplied,
    PresentationUnknown,
    HistoryJoined,
    HistoryRejected,
    CoverageRetired,
}
macro_rules! labels { ($ty:ident { $($variant:ident),* $(,)? }) => { impl $ty { pub fn label(self) -> &'static str { match self { $(Self::$variant => stringify!($variant)),* } } } }; }
labels!(Phase {
    Intent,
    SubscriptionFlight,
    SubscriptionWait,
    SubscriptionPrerequisite,
    Prepare,
    Apply,
    Hydration,
    InitialHistory,
    NewestHistoryFlight,
    HistoryDependency,
    Core,
    Native,
    ReplayReservation,
    SnapshotFence,
    ReplyAdmission,
    Acknowledge,
    ReplayTail,
    TimelinePage
});
labels!(Result {
    Confirmed,
    Rejected,
    Noop,
    Superseded,
    Cancelled,
    Deadline,
    TransportLost,
    AuthorizationDenied,
    Failed,
    Unconfirmed,
    CoreObserved,
    NativeObserved,
    Returned
});
labels!(Fact {
    IdOnly,
    CachedHint,
    Navigation,
    Workspace,
    Task,
    NewFlight,
    Join,
    ReadyReceipt,
    Retry,
    ColdStaged,
    ColdDropped,
    ColdOverflow,
    ColdRetired,
    SubscriptionAcknowledged,
    HistoryEmpty,
    HistoryNonempty,
    CoreReady,
    SetupRequired,
    ReadOnly,
    AuthRequired,
    Busy,
    VoiceDisabled,
    Degraded,
    NativeApplied,
    PresentationUnknown,
    HistoryJoined,
    HistoryRejected,
    CoverageRetired
});

/// Captured producer provenance, distinct from optional links on shared work.
#[derive(Clone, Copy, Debug)]
pub struct Consent {
    epoch: Option<u64>,
    origin: u64,
}
impl Consent {
    pub fn capture(parent: &Correlation) -> Self {
        let (enabled, epoch) = crate::telemetry_consent_snapshot();
        Self {
            origin: parent.origin_epoch().unwrap_or(epoch),
            epoch: (enabled && parent.origin_epoch().is_none_or(|origin| origin == epoch))
                .then_some(epoch),
        }
    }
    pub fn current(self) -> bool {
        crate::telemetry_sample_allowed(self.epoch)
    }
    pub fn fact(self, fact: Fact) {
        if self.current() {
            if let Some(metric) = FACTS.get() {
                metric.add(1, &[KeyValue::new("fact", fact.label())]);
            }
        }
    }
}

pub struct Measure {
    observation: Option<Observation>,
    correlation: Correlation,
    consent: Consent,
    started: Instant,
    phase: Phase,
    work: WorkCarrier,
    live: live::WorkGuard,
    wait: Option<live::WaitGuard>,
    finished: bool,
}
impl Measure {
    pub fn start(phase: Phase, parent: &Correlation, links: &[Correlation]) -> Self {
        Self::start_with_consent(phase, parent, links, Consent::capture(parent))
    }
    /// Delayed shared work carries its own producer consent, independently of
    /// waiter links. A fresh independent batch with stale links remains valid.
    pub fn start_with_consent(
        phase: Phase,
        parent: &Correlation,
        links: &[Correlation],
        consent: Consent,
    ) -> Self {
        let independent_origin = Correlation::empty_in_epoch(consent.origin);
        let parent = if parent.origin_epoch().is_none() {
            &independent_origin
        } else {
            parent
        };
        let observation = consent.current().then(|| {
            Observation::start(
                Scenario::Opening,
                if phase == Phase::Intent {
                    Boundary::Episode
                } else {
                    Boundary::Attempt
                },
                parent,
                links,
            )
        });
        if let Some(observation) = &observation {
            observation.annotate("opening.phase", phase.label());
        }
        let correlation = observation
            .as_ref()
            .map(Observation::correlation)
            .unwrap_or_else(|| Correlation::empty_in_epoch(consent.origin));
        let work = if consent.current() {
            correlation.run(|| {
                WorkCarrier::child(
                    crate::work::Boundary::ClientCommand,
                    WorkKind::ClientCommand,
                    Trigger::Event,
                    if matches!(
                        phase,
                        Phase::ReplayReservation
                            | Phase::SnapshotFence
                            | Phase::ReplyAdmission
                            | Phase::Acknowledge
                            | Phase::ReplayTail
                            | Phase::TimelinePage
                    ) {
                        ExecutorRole::Gateway
                    } else {
                        ExecutorRole::ClientController
                    },
                )
            })
        } else {
            WorkCarrier::default()
        };
        let live = live::WorkGuard::start(work.context(), false);
        crate::live::opening_phase(work.context(), phase);
        let mut result = Self {
            observation,
            correlation,
            consent,
            started: Instant::now(),
            phase,
            work,
            live,
            wait: None,
            finished: false,
        };
        if consent.current() {
            if let Some(metric) = STARTS.get() {
                metric.add(1, &[KeyValue::new("phase", phase.label())]);
            }
        }
        result.wait_for(live::WaitKind::Unknown);
        result
    }
    pub fn correlation(&self) -> Correlation {
        self.correlation.clone()
    }
    pub fn consent(&self) -> Consent {
        self.consent
    }
    pub fn fact(&self, fact: Fact) {
        if let Some(observation) = &self.observation {
            let key = match fact {
                Fact::IdOnly
                | Fact::CachedHint
                | Fact::Navigation
                | Fact::Workspace
                | Fact::Task => "opening.origin",
                Fact::HistoryEmpty | Fact::HistoryNonempty => "opening.history",
                Fact::NewFlight | Fact::Join | Fact::ReadyReceipt => "opening.subscription",
                Fact::CoreReady
                | Fact::SetupRequired
                | Fact::AuthRequired
                | Fact::Degraded
                | Fact::ReadOnly
                | Fact::VoiceDisabled
                | Fact::Busy => "opening.readiness",
                _ => "opening.fact",
            };
            observation.annotate(key, fact.label());
        }
        if self.consent.current() {
            if let Some(metric) = FACTS.get() {
                metric.add(
                    1,
                    &[
                        KeyValue::new("phase", self.phase.label()),
                        KeyValue::new("fact", fact.label()),
                    ],
                );
            }
        }
    }
    pub fn milestone(&self, fact: Fact) {
        if !self.consent.current() {
            return;
        }
        self.fact(fact);
        if let Some(metric) = ELAPSED.get() {
            metric.record(
                self.started.elapsed().as_secs_f64() * 1000.,
                &[KeyValue::new("milestone", fact.label())],
            );
        }
    }
    pub fn working(&mut self) {
        self.wait.take();
        if !self.finished {
            self.work.run(|| live::progress(live::Stage::Executing));
        }
    }
    pub fn wait_for(&mut self, kind: live::WaitKind) {
        self.wait.take();
        if !self.finished {
            self.wait = Some(self.work.run(|| live::WaitGuard::new(kind)));
        }
    }
    pub fn finish(&mut self, result: Result) {
        if self.finished {
            return;
        }
        self.finished = true;
        self.wait.take();
        let outcome = match result {
            Result::Confirmed => Outcome::Confirmed,
            Result::Rejected | Result::AuthorizationDenied | Result::Failed => Outcome::Failed,
            Result::Superseded => Outcome::Superseded,
            Result::Cancelled => Outcome::CancelledWaiter,
            Result::Deadline => Outcome::DeadlineExceeded,
            Result::TransportLost => Outcome::TransportLost,
            Result::Noop | Result::Returned => Outcome::Returned,
            Result::CoreObserved | Result::NativeObserved | Result::Unconfirmed => {
                Outcome::Unconfirmed
            }
        };
        if let Some(mut observation) = self.observation.take() {
            observation.annotate("opening.result", result.label());
            observation.finish(outcome);
        }
        self.live.finish(match result {
            Result::Confirmed
            | Result::Noop
            | Result::Returned
            | Result::CoreObserved
            | Result::NativeObserved => crate::work::Outcome::Completed,
            Result::Rejected
            | Result::AuthorizationDenied
            | Result::Failed
            | Result::Deadline
            | Result::TransportLost => crate::work::Outcome::Failed,
            _ => crate::work::Outcome::Cancelled,
        });
        if self.consent.current() {
            let labels = [
                KeyValue::new("phase", self.phase.label()),
                KeyValue::new("result", result.label()),
            ];
            if let Some(metric) = ENDS.get() {
                metric.add(1, &labels);
            }
            if let Some(metric) = ELAPSED.get() {
                metric.record(self.started.elapsed().as_secs_f64() * 1000., &labels);
            }
        }
    }
}
impl Drop for Measure {
    fn drop(&mut self) {
        self.finish(Result::Unconfirmed);
    }
}

// Only closed names enter metrics. Connection ordinals and span links are trace-only.
macro_rules! timings {
    ($($name:ident => $key:literal),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum Timing { $($name),+ }
        impl Timing {
            fn queries_key(self)-> &'static str {match self {$(Self::$name => concat!("opening.",$key,"_queries")),+}}
            fn count_key(self)-> &'static str {match self {$(Self::$name => concat!("opening.",$key,"_count")),+}}
            fn peak_key(self)-> &'static str {match self {$(Self::$name => concat!("opening.",$key,"_max_ms")),+}}
            pub fn key(self)-> &'static str {match self {$(Self::$name => concat!("opening.",$key,"_ms")),+}}
        }
    }
}
timings! {
    Handler => "handler",
    Admission => "authorization_check",
    DraftEncode => "draft_encode",
    ReplyAdmission => "reply_admission",
    DbAdmission => "db_admission",
    DbExecute => "db_call",
    DbQuery => "query",
    Users => "user_batch",
    Actions => "actions",
    Assistants => "assistant_batch",
    Authors => "authors",
    WorkSummary => "work_summary",
    WorkGraph => "work_graph",
    TaskRow => "task_row",
    Approvals => "approvals",
    RetryNotices => "retry_notices",
    ClientQueue => "client_queue",
    ClientWrite => "client_write",
    ClientReply => "client_reply",
    SubscriptionQueue => "subscription_queue",
    HistoryQueue => "history_queue",
    GatewayQueue => "gateway_queue",
    CatalogQueue => "catalog_queue",
    GatewayLease => "gateway_lease",
    GatewayBeforeDispatch => "gateway_before_dispatch",
    OutboundQueue => "outbound_queue",
    SocketWrite => "socket_write",
    FirstRows => "first_rows",
    FirstEmpty => "first_empty",
    ComposerReady => "composer_ready",
    ActionDispatch => "action_dispatch",
    InputReady => "input_ready",
    Route => "route",
    Snapshot => "snapshot",
    Authorization => "authorization",
    Runtime => "runtime",
    Selection => "selection",
    BridgeBegin => "bridge_begin",
    BridgeEnd => "bridge_end",
    PageReady => "page_ready",
    Structure => "structure",
    HistoryApply => "history_apply",
}
pub(crate) fn record_timing(stage: Timing, ms: f64) {
    if let Some(metric) = ELAPSED.get() {
        metric.record(ms, &[KeyValue::new("stage", stage.key())]);
    }
}
pub fn method_label(method: &str) -> &'static str {
    macro_rules! known { ($($s:literal),+) => { match method { $($s => $s,)+ _=>"other" } } }
    known!(
        "thread/open",
        "thread/start",
        "thread/timeline/page",
        "task/inbox/list",
        "task/inbox/get",
        "task/inbox/read",
        "task/inbox/viewed",
        "task/inbox/read_all",
        "workspace/push",
        "thread/tree",
        "thread/get",
        "turn/work/page",
        "turn/work/items/get",
        "provider/models/list",
        "provider/list",
        "provider/decision_models/list",
        "provider/embedding_models/list",
        "provider/transcription_models/list",
        "cli_runtime/get",
        "cli_runtime/status",
        "cli_runtime/refresh",
        "thread/agents_doc/get",
        "artifact/list/thread",
        "cli_runtime/list",
        "cli_runtime/list_models",
        "cli_runtime/thread_binding/get",
        "turn/targets",
        "turn/target_capabilities",
        "skills/list",
        "thread/participants/list",
        "authorization/capabilities",
        "workspace/member/list",
        "member/list",
        "settings/get",
        "artifact/capabilities"
    )
}
#[derive(Clone, Copy)]
struct ActionStart(Instant, Consent);
struct MobileAttempt(u64);

/// Only covers synchronous navigation dispatch. No global "last click", so
/// abandoned actions and other windows cannot supply an unrelated timestamp.
#[must_use]
pub fn desktop_action() -> impl Drop {
    let context = opentelemetry::Context::current();
    context
        .with_value(ActionStart(
            Instant::now(),
            Consent::capture(&Correlation::default()),
        ))
        .attach()
}

impl Measure {
    pub fn action_start(&self, fallback: Instant) -> Instant {
        let context = opentelemetry::Context::current();
        let start = context
            .get::<ActionStart>()
            .filter(|start| start.1.current());
        if let Some(obs) = &self.observation {
            if let Some(key) = context.get::<MobileAttempt>() {
                obs.attribute("opening.attempt", key.0 as i64);
            } else {
                obs.attribute("opening.action_observed", start.is_some());
            }
            if let Some(start) = start {
                obs.opening_timing(
                    Timing::ActionDispatch,
                    fallback.saturating_duration_since(start.0),
                );
            }
        }
        start.map_or(fallback, |start| start.0)
    }
    pub fn history_scheduler(&self, queued: usize, active: usize, binding: bool) {
        if let Some(obs) = &self.observation {
            obs.attribute("opening.binding_pending", binding);
            obs.attribute("opening.history_pending", queued as i64);
            obs.attribute("opening.history_active", active as i64);
        }
    }
    pub fn history_applied(&self, duration: std::time::Duration) {
        if let Some(obs) = &self.observation {
            obs.opening_timing(Timing::HistoryApply, duration);
        }
    }
    pub fn elapsed_stage(&self, stage: Timing) {
        if let Some(obs) = &self.observation {
            obs.opening_elapsed(stage);
        }
    }
}

/// Local receipt metadata follows the bounded socket FIFO, never the protocol.
#[derive(Clone, Debug)]
pub struct IngressTiming {
    received: Instant,
    consent: Consent,
    queue: std::time::Duration,
    lease: std::time::Duration,
    depth: usize,
    behind: &'static str,
    connection: u64,
    sequence: u64,
    head: u64,
}
impl IngressTiming {
    pub fn sequence(&self) -> u64 {
        self.sequence
    }
    pub fn received(connection: u64, sequence: u64, depth: usize, behind: &str, head: u64) -> Self {
        Self {
            received: Instant::now(),
            consent: Consent::capture(&Correlation::default()),
            queue: Default::default(),
            lease: Default::default(),
            depth,
            connection,
            sequence,
            head,
            behind: match behind {
                "idle" => "idle",
                "read_group" => "read_group",
                "binary" => "binary",
                other => method_label(other),
            },
        }
    }
    pub fn bypass_queue(&mut self) {
        self.depth = 0;
        self.behind = "idle";
        self.head = 0;
    }
    pub fn admitted(&mut self) {
        self.queue = self.received.elapsed().saturating_sub(self.lease);
    }
    pub fn checked(&mut self, elapsed: std::time::Duration) {
        self.lease += elapsed;
    }
    pub fn publish(&self, observation: &Observation) {
        if !self.consent.current() {
            return;
        }
        observation.opening_connection(self.connection);
        observation.attribute("opening.sequence", self.sequence as i64);
        observation.attribute("opening.head_sequence", self.head as i64);
        observation.attribute("opening.ahead", self.depth as i64);
        observation.annotate("opening.behind", self.behind);
        observation.opening_timing(Timing::GatewayQueue, self.queue);
        observation.opening_timing(Timing::GatewayLease, self.lease);
        observation.opening_timing(Timing::GatewayBeforeDispatch, self.received.elapsed());
    }
}

/// One bounded entry per observed stage, regardless of page size. Query
/// deltas are inclusive for nested stages within this request's poll scope.
#[derive(Default)]
struct Totals {
    entries: Vec<StageTotal>,
    queries: u64,
}
struct StageTotal {
    stage: Timing,
    count: u64,
    sum: std::time::Duration,
    peak: std::time::Duration,
    queries: u64,
}
impl Totals {
    fn add(&mut self, stage: Timing, elapsed: std::time::Duration, queries: u64) {
        if let Some(entry) = self.entries.iter_mut().find(|e| e.stage == stage) {
            entry.count += 1;
            entry.sum += elapsed;
            entry.peak = entry.peak.max(elapsed);
            entry.queries += queries;
        } else {
            self.entries.push(StageTotal {
                stage,
                count: 1,
                sum: elapsed,
                peak: elapsed,
                queries,
            });
        }
    }
}
tokio::task_local! {
    static RPC: (Correlation, std::cell::RefCell<Totals>);
}
/// Inclusive SQL count for the current opening. Unobserved requests have no count.
pub(crate) fn current_query_count() -> Option<u64> {
    RPC.try_with(|(_, totals)| totals.borrow().queries).ok()
}

#[cfg(test)]
pub(crate) fn with_test_rpc<T>(run: impl FnOnce() -> T) -> T {
    RPC.sync_scope((Correlation::default(), Default::default()), run)
}

pub fn query(elapsed: std::time::Duration) {
    let _ = RPC.try_with(|(_, totals)| {
        let mut totals = totals.borrow_mut();
        totals.queries += 1;
        totals.add(Timing::DbQuery, elapsed, 0);
    });
}
#[must_use]
pub struct Segment(Option<(Timing, Instant, u64)>);
pub fn segment(stage: Timing) -> Segment {
    Segment(current_query_count().map(|queries| (stage, Instant::now(), queries)))
}
impl Drop for Segment {
    fn drop(&mut self) {
        if let Some((stage, start, before)) = self.0 {
            let _ = RPC.try_with(|(_, totals)| {
                let mut totals = totals.borrow_mut();
                let queries = totals.queries.saturating_sub(before);
                totals.add(stage, start.elapsed(), queries);
            });
        }
    }
}
/// Keep concurrent siblings out of each other's SQL counts while preserving
/// inclusive counts for the parent RPC and any enclosing materialization stage.
pub async fn parallel_branch<F: std::future::Future>(future: F) -> F::Output {
    let Ok(parent) = RPC.try_with(|(c, _)| c.clone()) else {
        return future.await;
    };
    let mut scoped = Box::pin(RPC.scope((parent, Default::default()), future));
    let result = scoped.as_mut().await;
    if let Some((_, totals)) = scoped.as_mut().take_value() {
        let child = totals.into_inner();
        RPC.with(|(_, parent)| {
            let mut parent = parent.borrow_mut();
            parent.queries += child.queries;
            for entry in child.entries {
                if let Some(other) = parent.entries.iter_mut().find(|e| e.stage == entry.stage) {
                    other.count += entry.count;
                    other.sum += entry.sum;
                    other.peak = other.peak.max(entry.peak);
                    other.queries += entry.queries;
                } else {
                    parent.entries.push(entry)
                }
            }
        });
    }
    result
}

pub async fn gateway_scope<F: std::future::Future>(
    observation: &Observation,
    future: F,
) -> F::Output {
    let mut future = Box::pin(future);
    if !observation.is_recording() {
        return future.as_mut().await;
    }
    let scope = RPC.scope(
        (observation.correlation(), Default::default()),
        async move {
            let result = future.await;
            let totals = RPC.with(|(_, t)| t.take());
            (result, totals)
        },
    );
    let (result, totals) = scope.await;
    for StageTotal {
        stage,
        count,
        sum,
        peak,
        queries,
    } in totals.entries
    {
        if queries > 0 {
            observation.attribute(stage.queries_key(), queries as i64);
        }
        observation.opening_timing(stage, sum);
        observation.attribute(stage.count_key(), count as i64);
        observation.attribute(stage.peak_key(), peak.as_secs_f64() * 1000.);
    }
    result
}
pub struct Reply {
    observation: Observation,
    write: Option<Instant>,
}
impl Reply {
    pub fn queued(bytes: usize, depth: usize) -> Option<Self> {
        RPC.try_with(|(correlation, _)| {
            let observation =
                Observation::start(Scenario::Opening, Boundary::Delivery, correlation, &[]);
            observation.attribute("opening.response_bytes", bytes as i64);
            observation.attribute("opening.outbound_depth", depth as i64);
            Self {
                observation,
                write: None,
            }
        })
        .ok()
    }
    pub fn writing(&mut self) {
        self.observation.opening_elapsed(Timing::OutboundQueue);
        self.write = Some(Instant::now());
    }
    pub fn finish(mut self, ok: bool) {
        if let Some(write) = self.write {
            self.observation
                .opening_timing(Timing::SocketWrite, write.elapsed());
        }
        self.observation.finish(if ok {
            Outcome::Confirmed
        } else {
            Outcome::TransportLost
        });
    }
}

pub fn presented(
    correlation: &Correlation,
    stage: Timing,
    elapsed: std::time::Duration,
    cached: bool,
) {
    if !correlation.is_current() {
        return;
    }
    let mut obs = Observation::start(Scenario::Opening, Boundary::Presentation, correlation, &[]);
    obs.attribute("opening.cached", cached);
    obs.opening_timing(stage, elapsed);
    obs.finish(Outcome::Confirmed);
}

/// Process-local navigation nonce. It is never a metric dimension or a wire parameter.
pub fn mobile_bridge<T, E>(
    key: Option<u64>,
    f: impl FnOnce() -> std::result::Result<T, E>,
) -> std::result::Result<T, E> {
    let Some(key) = key.filter(|key| (1..(1u64 << 53)).contains(key)) else {
        return f();
    };
    if !crate::telemetry_enabled() {
        return f();
    }
    let mut obs = Observation::start(
        Scenario::Opening,
        Boundary::Attempt,
        &Correlation::capture(),
        &[],
    );
    obs.annotate("opening.phase", "Bridge");
    obs.attribute("opening.attempt", key as i64);
    let result = obs.correlation().run(|| {
        let _attempt = opentelemetry::Context::current()
            .with_value(MobileAttempt(key))
            .attach();
        f()
    });
    obs.finish(if result.is_ok() {
        Outcome::Returned
    } else {
        Outcome::Failed
    });
    result
}
#[derive(serde::Deserialize, Debug)]
#[serde(deny_unknown_fields)]
pub struct MobileDetail {
    pub(crate) key: u64,
    pub(crate) origin: MobileOrigin,
    pub(crate) mode: Option<MobileMode>,
    pub(crate) surface: Option<MobileSurface>,
    pub(crate) cached: Option<bool>,
    pub(crate) timings: std::collections::BTreeMap<String, f64>,
}
#[derive(serde::Deserialize, Debug)]
#[serde(rename_all = "snake_case")]
pub(crate) enum MobileOrigin {
    Tap,
    Focus,
}
#[derive(serde::Deserialize, Debug)]
#[serde(rename_all = "snake_case")]
pub(crate) enum MobileMode {
    Message,
    Cli,
    Api,
}
#[derive(serde::Deserialize, Debug)]
#[serde(rename_all = "snake_case")]
pub(crate) enum MobileSurface {
    Root,
    Child,
    Pioneer,
    Draft,
}
impl MobileDetail {
    pub(crate) fn stage(name: &str) -> Option<Timing> {
        Some(match name {
            "route" => Timing::Route,
            "bridge_begin" => Timing::BridgeBegin,
            "bridge_end" => Timing::BridgeEnd,
            "snapshot" => Timing::Snapshot,
            "authorization" => Timing::Authorization,
            "selection" => Timing::Selection,
            "runtime" => Timing::Runtime,
            "page_ready" => Timing::PageReady,
            "first_rows" => Timing::FirstRows,
            "first_empty" => Timing::FirstEmpty,
            "input_ready" => Timing::InputReady,
            "composer_ready" => Timing::ComposerReady,
            _ => return None,
        })
    }
    pub fn valid(&self) -> bool {
        (1..(1u64 << 53)).contains(&self.key)
            && self.timings.len() <= 12
            && !(self.timings.contains_key("first_rows")
                && self.timings.contains_key("first_empty"))
            && self
                .timings
                .iter()
                .all(|(key, ms)| Self::stage(key).is_some() && (0.0..=590_000.).contains(ms))
    }
}

#[cfg(test)]
mod timing_tests {
    use super::*;
    use serde_json::json;
    use std::time::Duration;

    #[tokio::test]
    async fn parallel_reads_contribute_to_the_parent_without_counting_siblings() {
        RPC.scope((Correlation::default(), Default::default()), async {
            let outer = segment(Timing::Handler);
            let read = |stage, count| {
                parallel_branch(async move {
                    let _segment = segment(stage);
                    for _ in 0..count {
                        query(Duration::from_millis(1));
                        tokio::task::yield_now().await;
                    }
                })
            };
            tokio::join!(read(Timing::Users, 2), read(Timing::Assistants, 3));
            drop(outer);
            let totals = RPC.with(|(_, totals)| totals.take());
            let queries = |stage| {
                totals
                    .entries
                    .iter()
                    .find(|e| e.stage == stage)
                    .unwrap()
                    .queries
            };
            assert_eq!(queries(Timing::Users), 2);
            assert_eq!(queries(Timing::Assistants), 3);
            assert_eq!(queries(Timing::Handler), 5);
        })
        .await;
    }

    #[test]
    fn query_counts_are_inclusive_and_do_not_leak_between_requests() {
        let collect = || RPC.with(|(_, t)| t.take());
        with_test_rpc(|| {
            let outer = segment(Timing::Handler);
            for ms in [2, 7] {
                let _child = segment(Timing::WorkGraph);
                query(Duration::from_millis(ms));
            }
            with_test_rpc(|| {
                query(Duration::from_millis(100));
                assert_eq!(collect().queries, 1);
            });
            query(Duration::from_millis(1));
            drop(outer);
            let totals = collect();
            let get = |stage| totals.entries.iter().find(|v| v.stage == stage).unwrap();
            assert_eq!(get(Timing::Handler).queries, 3);
            assert_eq!(get(Timing::WorkGraph).count, 2);
            assert_eq!(get(Timing::WorkGraph).queries, 2);
            assert_eq!(get(Timing::DbQuery).sum, Duration::from_millis(10));
            assert_eq!(get(Timing::DbQuery).peak, Duration::from_millis(7));
        });
        assert!(segment(Timing::Admission).0.is_none());
    }

    #[test]
    fn shared_request_stages_have_one_owner() {
        use crate::scenario::RequestStageGuard;

        with_test_rpc(|| {
            let observe = || {
                drop(RequestStageGuard::authorization());
                drop(RequestStageGuard::db_admission());
                drop(RequestStageGuard::db_execute());
            };
            crate::turn_startup::scope_sync(Some("test-turn".to_owned()), observe);
            assert!(RPC.with(|(_, totals)| totals.borrow().entries.is_empty()));
            observe();
            let totals = RPC.with(|(_, totals)| totals.take());
            assert_eq!(totals.entries.len(), 3);
            for stage in [Timing::Admission, Timing::DbAdmission, Timing::DbExecute] {
                assert!(
                    totals
                        .entries
                        .iter()
                        .any(|v| v.stage == stage && v.count == 1)
                );
            }
        });
    }

    #[test]
    fn ingress_never_exports_unknown_names_or_attributes_bypassed_waits() {
        let mut queued = IngressTiming::received(1, 3, 2, "private/name", 1);
        assert_eq!(queued.behind, "other");
        queued.checked(Duration::from_secs(10));
        queued.admitted();
        assert_eq!(queued.queue, Duration::ZERO);
        queued.bypass_queue();
        assert_eq!((queued.head, queued.depth, queued.behind), (0, 0, "idle"));
        assert_eq!(
            method_label("cli_runtime/list_models"),
            "cli_runtime/list_models"
        );
    }

    #[test]
    fn mobile_report_is_closed_bounded_and_has_at_most_one_first_frame() {
        let valid = |value| {
            serde_json::from_value::<MobileDetail>(value).is_ok_and(|detail| detail.valid())
        };
        let mut sample = json!({"key":42,"origin":"tap","surface":"child","mode":"cli","timings":{"first_empty":120.5}});
        assert!(valid(sample.clone()));
        for timings in [
            json!({"first_rows":1,"first_empty":2}),
            json!({"text":12}),
            json!({"runtime":-1}),
            json!({"runtime":590001}),
        ] {
            sample["timings"] = timings;
            assert!(!valid(sample.clone()));
        }
        sample["timings"] = json!({});
        sample["key"] = json!(1u64 << 53);
        assert!(!valid(sample));
    }
}
