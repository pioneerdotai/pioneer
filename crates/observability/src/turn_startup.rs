//! Bounded, consent-gated startup observations. Keys are process-local only;
//! request contents, database identifiers and error strings are never exported.
use opentelemetry::{
    Context, KeyValue,
    metrics::{Counter, Histogram, Meter},
    trace::{
        SpanBuilder, SpanContext, SpanId, SpanKind, Status, TraceContextExt, TraceFlags, TraceId,
        TraceState, Tracer as _,
    },
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};

const LIMIT: usize = 1024;
const STAGE_LIMIT: usize = 128;
mod diagnostics;
mod history_sql;
#[cfg(test)]
mod history_sql_integration_tests;
use diagnostics::Diagnostics;
pub use diagnostics::Work;
pub use history_sql::{HistorySqlContext, record_history_sql};
const TTL: Duration = Duration::from_secs(15 * 60);
const BOUNDS: &[f64] = &[
    5., 10., 25., 50., 100., 250., 500., 1000., 2000., 3000., 5000., 8000., 10000., 15000., 30000.,
    60000., 120000., 300000.,
];
/// Optional JSON-RPC params extension, removed before business deserialization.
/// Old peers ignore it. It is never an authorization or idempotency input.
pub const WIRE_FIELD: &str = "_pioneer_telemetry";

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Input {
    Text,
    Voice,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Runtime {
    Unknown,
    Native,
    Codex,
    Claude,
    OpenCode,
    Acp,
}
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Platform {
    #[default]
    Unknown,
    Desktop,
    Mobile,
}
#[derive(Clone, Copy, Debug)]
pub enum Output {
    Text,
    Reasoning,
    ToolCall,
    BufferedText,
    BufferedReasoning,
}
#[derive(Clone, Copy, Debug)]
pub enum Outcome {
    OutputReceived,
    Rejected,
    Failed,
    Cancelled,
    DeadlineExceeded,
    Blocked,
    NoSpeech,
    CompletedWithoutOutput,
    ObservationLost,
}
impl Outcome {
    fn name(self) -> &'static str {
        match self {
            Self::OutputReceived => "output_received",
            Self::Rejected => "rejected",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::DeadlineExceeded => "deadline_exceeded",
            Self::Blocked => "blocked",
            Self::NoSpeech => "no_speech",
            Self::CompletedWithoutOutput => "completed_without_output",
            Self::ObservationLost => "observation_lost",
        }
    }
}
macro_rules! stages { ($($variant:ident => $name:literal),* $(,)?) => {
    #[derive(Clone,Copy,Debug)] pub enum Stage { $($variant),* }
    impl Stage { pub fn name(self)-> &'static str { match self { $(Self::$variant=>$name),* } } }
}; }
stages! {
 CompactionBatchWait=>"compaction.batch.wait",
 CompactionPublishWait=>"compaction.publish.wait",
 CompactionSummaryAccess=>"compaction.summary.access",
 CompactionReproject=>"compaction.checkpoint.reproject",
 ComposerPrepare=>"task.composer.prepare",
 ComposerMaterialize=>"task.composer.materialize",
 SkillsNormalize=>"turn.skills.normalize",
 SecurityResolve=>"turn.security.resolve",
 HistoryArtifacts=>"history.artifacts.materialize",
 CliPreflightJoin=>"cli.preflight.join",
 StartPublish=>"turn.start.publish",
 CliListen=>"cli.server.listen",
 CliJoin=>"cli.session.join",
 CliBindingWait=>"cli.session.binding_wait",
 ProviderPrepare=>"native.provider.prepare",
 ProviderInputs=>"provider.inputs.prepare",
 ProviderHttpHeaders=>"native.http.headers",
 ProviderTransportPrepare=>"native.http.prepare",
 ProviderRequest=>"native.request.prepare",
 CliPrompt=>"cli.prompt.send",
 CliTransitionWait=>"cli.transition.wait",
 GatewayWorkerWait=>"gateway.worker.wait",
 TaskCliPrepare=>"task.cli.prepare",
 CliTurnPrepare=>"cli.turn.prepare",
 CliMaterialize=>"cli.materialize",
 ClientPrepare=>"client.prepare", ClientSessionWait=>"client.session.wait", ClientUpload=>"client.attachments.upload", ClientQueue=>"client.transport.queue", ClientWrite=>"client.transport.write", ClientBridge=>"client.bridge", ClientApply=>"client.apply", ClientEventQueue=>"client.events.queue", ClientWorkerWait=>"client.worker.wait",
 VoiceFinish=>"voice.capture.finish", VoiceFinalize=>"voice.finalize", VoiceVad=>"voice.vad", VoiceWorkerWait=>"voice.worker.wait", VoiceTranscriberWait=>"voice.transcriber.wait", VoiceTranscribe=>"voice.transcribe", VoiceInput=>"voice.transcript_to_input",
 DelegationCreate=>"task.create", DelegationWait=>"task.handoff.wait", ChildPrepare=>"task.child.prepare",
 GatewayDispatch=>"gateway.dispatch", Admission=>"turn.admission", Persist=>"turn.persist", History=>"turn.history", Artifacts=>"turn.artifacts", Skills=>"turn.skills", Security=>"turn.security", Environment=>"turn.environment",
 NativePrepare=>"native.prepare", ContextPrepare=>"native.context.prepare", Hooks=>"native.hooks", HookPolicy=>"native.hooks.policy", HookContext=>"native.hooks.context", HookCompile=>"native.hooks.compile", HookTools=>"native.hooks.tools", CompactionWait=>"native.compaction.wait", CompactionWork=>"native.compaction.work", ProviderConnect=>"native.provider.connect", RuntimeFirstOutput=>"runtime.wait_first_output",
 CliSessionWait=>"cli.session.wait", CliPrestart=>"cli.session.prestart", CliAcquire=>"cli.session.acquire", CliInitialize=>"cli.session.start", CliSpawn=>"cli.process.spawn", CliHandshake=>"cli.initialize", CliThread=>"cli.thread.start_resume", CliMcp=>"cli.mcp.prepare", CliDispatch=>"cli.dispatch", ReadinessWait=>"runtime.readiness.wait",
 ChildAuthority=>"task.child.authority",
 ChildReserve=>"task.child.reserve",
 ChildParent=>"task.child.parent",
 ChildLocks=>"task.child.locks",
 ChildOccurrence=>"task.child.occurrence",
 ChildAction=>"task.child.action_binding",
 ChildThread=>"task.child.thread",
 ChildSecurity=>"task.child.security",
 ChildGraph=>"task.child.graph",
 ChildPersist=>"task.child.persist",
 ChildLink=>"task.child.link",
 ChildValidate=>"task.child.validate",
 ChildActivate=>"task.child.activate",
 TaskHistory=>"task.history.prepare",
 TaskSnapshotPublish=>"task.history.snapshot.publish",
 TaskSnapshotRestore=>"task.history.snapshot.restore",
 HistoryAuthority=>"history.authority",
 HistoryOutputs=>"history.outputs.authorize",
 HistoryMetadata=>"history.metadata.prepare",
 HistoryCapture=>"history.capture",
 HistoryLoad=>"history.load",
 HistoryBasis=>"history.basis.restore",
 HistoryCompose=>"history.compose",
 HistoryOutputsRestore=>"history.outputs.restore",
 HistoryCheckpoint=>"history.checkpoint.project",
 HistoryFreeze=>"history.freeze",
 HistoryFreezeBuild=>"history.freeze.build",
 HistoryFreezeVerify=>"history.freeze.verify",
 HistoryFreezePersist=>"history.freeze.persist",
 HistoryRestore=>"history.restore",
 HistoryRestoreModel=>"history.restore.model",
 HistoryBasisHydrate=>"history.basis.hydrate",
 HistoryCheckpointCompatible=>"history.checkpoint.compatible",
 CliPrepare=>"cli.prepare",
 CliAdmission=>"cli.admission",
 CliPreflight=>"cli.preflight",
 CliMcpResolve=>"cli.mcp.resolve",
 CliSkillsPlan=>"cli.skills.plan",
 CliSkillsInstall=>"cli.skills.install",
 CliSecurity=>"cli.security",
 CliPersist=>"cli.persist",
 CliHistory=>"cli.history.capture",
 CliDeliveryPlan=>"cli.context.delivery_plan",
 CliContextBuild=>"cli.context.build",
 CliContextValidate=>"cli.context.validate",
 CliContextRevalidate=>"cli.context.revalidate",
 CliContinuation=>"cli.continuation.prepare",
 CliFork=>"cli.continuation.fork",
 CliCompaction=>"cli.history.compact",
 Projection=>"first_output.projection", Fanout=>"first_output.fanout", SocketWrite=>"first_output.socket_write", OutboundQueue=>"first_output.outbound.queue", DbAdmission=>"db.admission.wait", DbAcquire=>"db.pool.acquire", DbExecute=>"db.execute", DbCommit=>"db.commit"
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WireContext {
    pub version: u8,
    pub traceparent: String,
    pub input: Input,
    pub runtime: Runtime,
    #[serde(default)]
    pub platform: Platform,
}
impl WireContext {
    fn parent(&self) -> Option<Context> {
        if self.version != 1 || self.traceparent.len() != 55 {
            return None;
        }
        let s = self.traceparent.as_bytes();
        if &s[..3] != b"00-" || s[35] != b'-' || s[52] != b'-' {
            return None;
        }
        if s.iter()
            .enumerate()
            .any(|(i, b)| ![2, 35, 52].contains(&i) && !b.is_ascii_hexdigit())
        {
            return None;
        }
        let trace = TraceId::from_hex(&self.traceparent[3..35]).ok()?;
        let span = SpanId::from_hex(&self.traceparent[36..52]).ok()?;
        let flags = u8::from_str_radix(&self.traceparent[53..55], 16).ok()?;
        let sc = SpanContext::new(
            trace,
            span,
            TraceFlags::new(flags & 1),
            true,
            TraceState::default(),
        );
        sc.is_valid()
            .then(|| Context::new().with_remote_span_context(sc))
    }
}
struct Metrics {
    first: Histogram<f64>,
    text: Histogram<f64>,
    presented: Histogram<f64>,
    presented_text: Histogram<f64>,
    gateway: Histogram<f64>,
    runtime: Histogram<f64>,
    delivery: Histogram<f64>,
    stage: Histogram<f64>,
    observation: Histogram<f64>,
    unattributed: Histogram<f64>,
    attempts: Counter<u64>,
    outcomes: Counter<u64>,
    losses: Counter<u64>,
    ingress: Counter<u64>,
}
static METRICS: OnceLock<Metrics> = OnceLock::new();
static ACTIVE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
type Entry = Arc<Mutex<Observation>>;
static REGISTRY: OnceLock<Mutex<HashMap<String, Entry>>> = OnceLock::new();
fn registry() -> &'static Mutex<HashMap<String, Entry>> {
    REGISTRY.get_or_init(Default::default)
}

pub(crate) fn init(meter: &Meter) {
    let histogram = |name| {
        meter
            .f64_histogram(name)
            .with_unit("ms")
            .with_boundaries(BOUNDS.to_vec())
            .build()
    };
    let _ = METRICS.set(Metrics {
        ingress: meter.u64_counter("pioneer.turn.startup.ingress").build(),
        first: histogram("pioneer.turn.startup.first_output.duration"),
        text: histogram("pioneer.turn.startup.first_text.duration"),
        presented: histogram("pioneer.turn.startup.first_presented.duration"),
        presented_text: histogram("pioneer.turn.startup.first_text_presented.duration"),
        gateway: histogram("pioneer.turn.startup.gateway.first_output.duration"),
        runtime: histogram("pioneer.turn.startup.runtime.first_output.duration"),
        delivery: histogram("pioneer.turn.startup.first_output.delivery.duration"),
        stage: histogram("pioneer.turn.startup.stage.duration"),
        observation: histogram("pioneer.turn.startup.observation.duration"),
        unattributed: histogram("pioneer.turn.startup.unattributed.duration"),
        attempts: meter.u64_counter("pioneer.turn.startup.attempts").build(),
        outcomes: meter.u64_counter("pioneer.turn.startup.outcomes").build(),
        losses: meter
            .u64_counter("pioneer.turn.startup.observation.losses")
            .build(),
    });
    meter
        .u64_observable_gauge("pioneer.turn.startup.inflight")
        .with_callback(|observer| {
            sweep();
            let entries = entries();
            let count = entries
                .iter()
                .filter(|e| e.lock().is_ok_and(|o| !o.closed))
                .count();
            if super::telemetry_enabled() {
                observer.observe(count as u64, &[]);
            }
        })
        .build();
    meter
        .f64_observable_gauge("pioneer.turn.startup.oldest.age")
        .with_unit("ms")
        .with_callback(|observer| {
            let age = entries()
                .iter()
                .filter_map(|e| {
                    e.lock()
                        .ok()
                        .and_then(|o| (!o.closed).then(|| o.start.elapsed().as_secs_f64() * 1000.))
                })
                .fold(0., f64::max);
            if super::telemetry_enabled() {
                observer.observe(age, &[]);
            }
        })
        .build();
}
fn entries() -> Vec<Entry> {
    let Ok(map) = registry().lock() else {
        return Vec::new();
    };
    let mut entries = Vec::new();
    let mut seen = HashSet::new();
    for entry in map.values() {
        if seen.insert(Arc::as_ptr(entry)) {
            entries.push(entry.clone());
        }
    }
    entries
}
fn sweep() {
    let expired: Vec<_> = entries()
        .into_iter()
        .filter(|e| {
            e.lock()
                .is_ok_and(|o| o.start.elapsed() > TTL || !super::telemetry_enabled())
        })
        .collect();
    if let Ok(mut map) = registry().lock() {
        map.retain(|_, e| !expired.iter().any(|x| Arc::ptr_eq(x, e)));
    }
    for entry in expired {
        if let Ok(mut o) = entry.lock() {
            o.finish(Outcome::ObservationLost);
        }
    }
}
fn get(key: &str) -> Option<Entry> {
    if !super::telemetry_enabled() {
        return None;
    }
    let entry = registry().lock().ok()?.get(key).cloned()?;
    if !entry.lock().ok()?.eligible() {
        return None;
    }
    Some(entry)
}
struct Observation {
    cx: Context,
    start: Instant,
    input: Input,
    runtime: Runtime,
    gateway: bool,
    registered: bool,
    consent_epoch: u64,
    closed: bool,
    first: bool,
    text: bool,
    presented: bool,
    output_at: Option<Instant>,
    dispatched: Option<Instant>,
    stages: usize,
    db_stages: usize,
    db_dropped: usize,
    connection: Option<u64>,
    turn_key: Option<String>,
    delegation_parent: Option<String>,
    delegation_child: Option<String>,
    delegated_first_forwarded: bool,
    delegated_text_forwarded: bool,
    delegated_terminal_forwarded: bool,
    delegation_queued_at: Option<Instant>,
    thread_role: &'static str,
    mobile_presented: bool,
    mobile_text: bool,
    mobile_received: bool,
    mobile_received_text: bool,
    queued_at: Option<Instant>,
    applied: bool,
    prepared: bool,
    outbound_at: Option<Instant>,
    platform: Platform,
    model_family: &'static str,
    reasoning: &'static str,
    session: &'static str,
    runtime_span: Option<Context>,
    intervals: Vec<(Instant, Option<Instant>)>,
}
impl Observation {
    fn eligible(&self) -> bool {
        crate::telemetry_consent_snapshot() == (true, self.consent_epoch)
    }
    fn attrs(&self) -> Vec<KeyValue> {
        vec![
            KeyValue::new(
                "input.kind",
                match self.input {
                    Input::Text => "text",
                    Input::Voice => "voice",
                },
            ),
            KeyValue::new(
                "runtime.kind",
                match self.runtime {
                    Runtime::Unknown => "unknown",
                    Runtime::Native => "native",
                    Runtime::Codex => "codex",
                    Runtime::Claude => "claude",
                    Runtime::OpenCode => "opencode",
                    Runtime::Acp => "acp",
                },
            ),
            KeyValue::new(
                "runtime.family",
                match self.runtime {
                    Runtime::Unknown => "unknown",
                    Runtime::Native => "native",
                    _ => "cli",
                },
            ),
            KeyValue::new(
                "observation.scope",
                if self.gateway { "gateway" } else { "client" },
            ),
            KeyValue::new("receive_boundary", "rust_transport"),
            KeyValue::new(
                "start_boundary",
                if self.gateway {
                    "gateway_ingress"
                } else {
                    "rust_intent"
                },
            ),
            KeyValue::new(
                "client.platform",
                match self.platform {
                    Platform::Desktop => "desktop",
                    Platform::Mobile => "mobile",
                    Platform::Unknown => "unknown",
                },
            ),
            KeyValue::new("model.family", self.model_family),
            KeyValue::new("reasoning.effort", self.reasoning),
            KeyValue::new("session.state", self.session),
            KeyValue::new(
                "launch.path",
                if self.delegation_parent.is_some() {
                    "delegated"
                } else {
                    "direct"
                },
            ),
            KeyValue::new("thread.role", self.thread_role),
        ]
    }
    fn finish(&mut self, outcome: Outcome) {
        if self.closed {
            return;
        }
        self.closed = true;
        if self.registered {
            ACTIVE.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        }
        let now = Instant::now();
        let total = now.duration_since(self.start).as_secs_f64() * 1000.;
        let mut intervals: Vec<_> = self
            .intervals
            .iter()
            .map(|(start, end)| {
                (
                    start.saturating_duration_since(self.start).as_secs_f64() * 1000.,
                    end.unwrap_or(now)
                        .saturating_duration_since(self.start)
                        .as_secs_f64()
                        * 1000.,
                )
            })
            .collect();
        if let Some(start) = self.dispatched {
            intervals.push((
                start.saturating_duration_since(self.start).as_secs_f64() * 1000.,
                self.output_at
                    .unwrap_or(now)
                    .saturating_duration_since(self.start)
                    .as_secs_f64()
                    * 1000.,
            ));
        }
        let unattributed = (total - covered_duration(total, &mut intervals)).max(0.);
        self.cx
            .span()
            .set_attribute(KeyValue::new("startup.unattributed_ms", unattributed));
        if self.eligible() {
            let mut attrs = self.attrs();
            attrs.push(KeyValue::new("outcome", outcome.name()));
            if let Some(m) = METRICS.get() {
                m.outcomes.add(1, &attrs);
                m.unattributed.record(unattributed, &attrs);
                m.observation.record(total, &attrs);
            }
            self.cx.span().set_attributes(attrs);
            self.cx
                .span()
                .set_attribute(KeyValue::new("startup.duration_ms", total));
            self.cx.span().set_attribute(KeyValue::new(
                "startup.stage_limit_reached",
                self.stages > STAGE_LIMIT,
            ));
            if self.gateway && self.cx.span().is_recording() {
                let span = self.cx.span();
                span.set_attribute(KeyValue::new(
                    "startup.db.spans_dropped",
                    self.db_dropped as i64,
                ));
                if let Some(sent) = self.dispatched {
                    span.set_attribute(KeyValue::new(
                        "startup.ingress_to_dispatch_ms",
                        sent.saturating_duration_since(self.start).as_secs_f64() * 1000.,
                    ));
                }
            }
            if matches!(
                outcome,
                Outcome::Failed | Outcome::Rejected | Outcome::DeadlineExceeded
            ) {
                self.cx.span().set_status(Status::error(outcome.name()));
            }
        }
        if let Some(cx) = self.runtime_span.take() {
            cx.span()
                .set_attribute(KeyValue::new("outcome", outcome.name()));
            cx.span().end();
        }
        self.cx.span().end();
    }
}
/// Start at the user action. A duplicate key never resets the clock.
pub fn begin(key: &str, input: Input, runtime: Runtime) {
    begin_inner(key, input, runtime, None, false);
    if let Some(e) = get(key) {
        if let Ok(mut o) = e.lock() {
            o.platform = match crate::telemetry::state().map(|s| s.target) {
                Some(crate::telemetry::TelemetryTarget::Desktop) => Platform::Desktop,
                Some(crate::telemetry::TelemetryTarget::Mobile) => Platform::Mobile,
                _ => Platform::Unknown,
            };
        }
    }
}
fn begin_inner(key: &str, input: Input, runtime: Runtime, parent: Option<Context>, gateway: bool) {
    if key.is_empty() || key.len() > 512 || !super::telemetry_enabled() {
        return;
    }
    let Some(state) = crate::telemetry::state() else {
        return;
    };
    let consent_epoch = crate::telemetry_consent_snapshot().1;
    let start = Instant::now();
    sweep();
    let Ok(mut map) = registry().lock() else {
        return;
    };
    if crate::telemetry_consent_snapshot() != (true, consent_epoch) {
        return;
    }
    if map.contains_key(key) {
        return;
    }
    if map.len() >= LIMIT {
        if let Some(m) = METRICS.get() {
            m.losses.add(1, &[KeyValue::new("reason", "registry_full")]);
        }
        return;
    }
    let span = build_span_with_consent(
        &state.tracer,
        SpanBuilder::from_name(if gateway {
            "gateway.turn.startup"
        } else {
            "client.turn.startup"
        })
        .with_kind(if gateway {
            SpanKind::Server
        } else {
            SpanKind::Internal
        }),
        &parent.unwrap_or_default(),
    );
    let cx = Context::new()
        .with_value(StartupEpoch(consent_epoch))
        .with_span(span);
    let o = Observation {
        cx,
        start,
        input,
        runtime,
        gateway,
        registered: true,
        consent_epoch,
        closed: false,
        first: false,
        text: false,
        presented: false,
        output_at: None,
        dispatched: None,
        stages: 0,
        db_stages: 0,
        db_dropped: 0,
        connection: None,
        turn_key: None,
        delegation_parent: None,
        delegation_child: None,
        delegated_first_forwarded: false,
        delegated_text_forwarded: false,
        delegated_terminal_forwarded: false,
        delegation_queued_at: None,
        thread_role: "unknown",
        mobile_presented: false,
        mobile_text: false,
        mobile_received: false,
        mobile_received_text: false,
        queued_at: None,
        applied: false,
        prepared: false,
        outbound_at: None,
        platform: Platform::Unknown,
        model_family: "unknown",
        reasoning: "unknown",
        session: "unknown",
        runtime_span: None,
        intervals: Vec::new(),
    };
    o.cx.span().set_attributes(o.attrs());
    if let Some(m) = METRICS.get() {
        let attrs: Vec<_> = o
            .attrs()
            .into_iter()
            .filter(|a| matches!(a.key.as_str(), "input.kind" | "observation.scope"))
            .collect();
        m.attempts.add(1, &attrs);
    }
    ACTIVE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    map.insert(key.to_owned(), Arc::new(Mutex::new(o)));
}
/// Add a process-local alias after the canonical turn ID becomes available.
pub fn bind(key: &str, turn: &str) {
    let Some(entry) = get(key) else {
        return;
    };
    if turn.is_empty() || turn.len() > 512 {
        return;
    }
    if let Ok(mut o) = entry.lock() {
        o.turn_key = Some(turn.to_owned());
    }
    if let Ok(mut map) = registry().lock() {
        if map.len() < LIMIT {
            map.entry(turn.to_owned()).or_insert(entry);
        }
    }
}
/// The role describes the thread where the user submitted the operation.
pub fn thread_role(key: &str, child: bool) {
    if let Some(e) = get(key) {
        if let Ok(mut o) = e.lock() {
            o.thread_role = if child { "child" } else { "root" };
        }
    }
}
impl Observation {
    fn mark_delegated(&mut self, parent: &str) {
        if !self.closed && self.delegation_parent.is_none() {
            self.delegation_parent = Some(parent.to_owned());
            self.delegation_queued_at = Some(Instant::now());
        }
    }
    fn accepts_child(&self, parent: &str, child: &str) -> bool {
        !self.closed
            && parent != child
            && !child.is_empty()
            && child.len() <= 512
            && self.delegation_parent.as_deref() == Some(parent)
            && self
                .delegation_child
                .as_deref()
                .is_none_or(|bound| bound == child)
    }
    fn finish_for(&mut self, key: &str, outcome: Outcome) {
        if !self.ignores_terminal(key, outcome) {
            self.finish(outcome);
        }
    }
    fn ignores_terminal(&self, key: &str, outcome: Outcome) -> bool {
        matches!(outcome, Outcome::CompletedWithoutOutput)
            && self.delegation_parent.as_deref() == Some(key)
    }
}
pub fn delegated(parent: &str) {
    if parent.is_empty() || parent.len() > 512 {
        return;
    }
    if let Some(e) = get(parent) {
        if let Ok(mut o) = e.lock() {
            o.mark_delegated(parent);
        }
    }
}
/// Bind only the first execution child, never retries, reviewers or nested tasks.
pub fn delegated_child(parent: &str, child: &str) {
    let Some(e) = get(parent) else {
        return;
    };
    let Ok(mut map) = registry().lock() else {
        return;
    };
    bind_delegated_entry(&mut map, &e, parent, child);
}
fn bind_delegated_entry(map: &mut HashMap<String, Entry>, e: &Entry, parent: &str, child: &str) {
    if map.len() >= LIMIT || map.get(child).is_some_and(|other| !Arc::ptr_eq(other, e)) {
        return;
    }
    let Ok(mut o) = e.lock() else {
        return;
    };
    if !o.accepts_child(parent, child) {
        return;
    }
    o.delegation_child = Some(child.to_owned());
    o.turn_key = Some(child.to_owned());
    map.insert(child.to_owned(), e.clone());
}
/// Called in the executor's explicit startup scope, before preparation.
pub fn delegation_picked_up(parent: &str) {
    let elapsed = get(parent).and_then(|e| {
        e.lock()
            .ok()?
            .delegation_queued_at
            .take()
            .map(|t| t.elapsed())
    });
    if let Some(elapsed) = elapsed {
        record_current_duration(Stage::DelegationWait, elapsed);
    }
}
/// Bounded forwarding of actual first model events to the initiating connection.
/// Authorization and subscriber deduplication are owned by the gateway.
pub fn delegated_delivery_candidate(method: &str, params: &serde_json::Value) -> Option<u64> {
    let key = request_key(params)?;
    let e = get(&key)?;
    let mut o = e.lock().ok()?;
    o.delegated_delivery(
        &key,
        notification_output(method, params),
        notification_outcome(method, params),
    )
}
impl Observation {
    fn delegated_delivery(
        &mut self,
        key: &str,
        output: Option<Output>,
        terminal: Option<Outcome>,
    ) -> Option<u64> {
        if self.closed && self.output_at.is_none() {
            return None;
        }
        if self.delegation_child.as_deref() != Some(key) || !self.gateway {
            return None;
        }
        let connection = self.connection?;
        if let Some(output) = output {
            let text = matches!(output, Output::Text | Output::BufferedText);
            if self.delegated_first_forwarded && (!text || self.delegated_text_forwarded) {
                return None;
            }
            self.delegated_first_forwarded = true;
            self.delegated_text_forwarded |= text;
            Some(connection)
        } else if terminal.is_some() && !self.delegated_terminal_forwarded && !self.closed {
            self.delegated_terminal_forwarded = true;
            Some(connection)
        } else {
            None
        }
    }
}
pub fn delegation_requeued(parent: &str) {
    if let Some(e) = get(parent) {
        if let Ok(mut o) = e.lock() {
            if !o.closed && o.delegation_parent.as_deref() == Some(parent) {
                o.delegation_queued_at.get_or_insert_with(Instant::now);
            }
        }
    }
}
pub fn delegated_owner(parent: &str) -> Option<u64> {
    let e = get(parent)?;
    let o = e.lock().ok()?;
    if o.closed || o.delegation_parent.as_deref() != Some(parent) {
        return None;
    }
    o.connection
}
pub fn current_is_delegated() -> bool {
    current_key().and_then(|key| get(&key)).is_some_and(|e| {
        e.lock().is_ok_and(|o| {
            o.delegation_parent.is_some()
                && (!o.closed || o.output_at.is_some())
                && (!o.delegated_first_forwarded || !o.delegated_text_forwarded)
        })
    })
}
const NOTIFICATION_FIELD: &str = "_pioneer_startup";
/// Transport-only metadata; added after authorization, never persisted in domain events.
pub fn decorate_notification(params: &mut serde_json::Value) {
    let Some(key) = request_key(params) else {
        return;
    };
    let Some(e) = get(&key) else {
        return;
    };
    let Ok(o) = e.lock() else {
        return;
    };
    let metadata = serde_json::json!({"parent": o.delegation_parent, "role": o.thread_role});
    if let Some(params) = params.as_object_mut() {
        params.insert(NOTIFICATION_FIELD.into(), metadata);
    }
}
fn observe_notification_metadata(params: &serde_json::Value) {
    let Some(key) = request_key(params) else {
        return;
    };
    let Some(metadata) = params.get(NOTIFICATION_FIELD) else {
        return;
    };
    let parent = metadata
        .get("parent")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty() && s.len() <= 512);
    if let Some(parent) = parent {
        delegated(parent);
        if parent != key {
            delegated_child(parent, &key);
        }
    }
    match metadata.get("role").and_then(|v| v.as_str()) {
        Some("child") => thread_role(&key, true),
        Some("root") => thread_role(&key, false),
        _ => {}
    }
}
pub fn strip_notification_metadata(params: &mut serde_json::Value) {
    if let Some(params) = params.as_object_mut() {
        params.remove(NOTIFICATION_FIELD);
    }
}

pub fn set_runtime(key: &str, runtime: Runtime) {
    if let Some(e) = get(key) {
        if let Ok(mut o) = e.lock() {
            o.runtime = runtime;
        }
    }
}
/// Caller supplies a source-code operation name only, never an error string.
pub fn failure_operation(key: &str, operation: &'static str) {
    if let Some(entry) = get(key) {
        if let Ok(o) = entry.lock() {
            if !o.closed {
                o.cx.span()
                    .set_attribute(KeyValue::new("startup.failure_operation", operation));
            }
        }
    }
}
pub fn finish(key: &str, outcome: Outcome) {
    if let Some(e) = get(key) {
        if let Ok(mut o) = e.lock() {
            o.finish_for(key, outcome);
        }
    }
}
/// Gateway has prepared the turn input. Keep the local offset independent
/// of the selected runtime and the spans that ran in parallel.
pub fn inputs_ready(key: &str) {
    if let Some(entry) = get(key)
        && let Ok(o) = entry.lock()
        && o.gateway
        && !o.closed
        && o.eligible()
        && o.cx.span().is_recording()
    {
        o.cx.span().set_attribute(KeyValue::new(
            "startup.ingress_to_ready_ms",
            o.start.elapsed().as_secs_f64() * 1000.,
        ));
    }
}

/// Immediately before attempting a prompt write / RPC (including deferred
/// activation). This is not an acknowledgement or a measurement of wire time.
pub fn cli_prompt() -> StageGuard {
    if let Some(key) = current_key() {
        dispatched(&key);
        return stage(&key, Stage::CliPrompt);
    }
    current_stage(Stage::CliPrompt)
}

pub fn dispatched(key: &str) {
    if let Some(e) = get(key) {
        if let Ok(mut o) = e.lock() {
            if !o.closed && o.dispatched.is_none() {
                o.dispatched = Some(Instant::now());
                if let Some(state) = crate::telemetry::state() {
                    let span = build_span_with_consent(
                        &state.tracer,
                        SpanBuilder::from_name(Stage::RuntimeFirstOutput.name())
                            .with_attributes(o.attrs()),
                        &o.cx,
                    );
                    o.runtime_span = Some(Context::new().with_span(span));
                }
            }
        }
    }
}
pub fn wire(key: &str) -> Option<WireContext> {
    let entry = get(key)?;
    let o = entry.lock().ok()?;
    if !o.eligible() {
        return None;
    }
    let span = o.cx.span();
    let sc = span.span_context();
    Some(WireContext {
        version: 1,
        traceparent: format!(
            "00-{}-{}-{:02x}",
            sc.trace_id(),
            sc.span_id(),
            sc.trace_flags().to_u8()
        ),
        input: o.input,
        runtime: o.runtime,
        platform: o.platform,
    })
}
/// Malformed/unsupported metadata is ignored, never an RPC error.
pub fn accept(key: &str, value: &serde_json::Value) {
    // Reject oversized metadata before cloning any caller-controlled strings/maps.
    let Some(map) = value.as_object() else {
        return;
    };
    if map
        .keys()
        .any(|k| !["version", "traceparent", "input", "runtime", "platform"].contains(&k.as_str()))
        || map.get("version").and_then(|v| v.as_u64()) != Some(1)
        || !(4..=5).contains(&map.len())
        || !map
            .get("traceparent")
            .and_then(|v| v.as_str())
            .is_some_and(|s| s.len() == 55)
        || !map
            .get("input")
            .and_then(|v| v.as_str())
            .is_some_and(|s| s.len() <= 5)
        || !map
            .get("runtime")
            .and_then(|v| v.as_str())
            .is_some_and(|s| s.len() <= 7)
    {
        return;
    }
    if map
        .get("platform")
        .is_some_and(|v| !v.as_str().is_some_and(|s| s.len() <= 7))
    {
        return;
    }
    let Ok(wire) = serde_json::from_value::<WireContext>(value.clone()) else {
        return;
    };
    let Some(parent) = wire.parent() else {
        return;
    };
    begin_inner(key, wire.input, wire.runtime, Some(parent), true);
    if let Some(e) = get(key) {
        if let Ok(mut o) = e.lock() {
            o.platform = wire.platform;
        }
    }
}
/// Every RPC carries its own context. Only model turn ingress is accepted.
pub fn inject_params(method: &str, params: &mut serde_json::Value) {
    if !matches!(method, "turn/start" | "voice/session/finalize") {
        return;
    }
    let key = params
        .get("turn_id")
        .or_else(|| params.get("context").and_then(|c| c.get("turn_id")))
        .and_then(|v| v.as_str())
        .map(str::to_owned);
    if let Some(key) = key.as_deref() {
        configure_request(key, params);
    }
    if let Some(wire) = key.as_deref().and_then(wire) {
        if let Some(entry) = key.as_deref().and_then(get) {
            if let Ok(mut o) = entry.lock() {
                if !o.closed {
                    o.queued_at = Some(Instant::now());
                }
            }
        }
        if let Some(map) = params.as_object_mut() {
            if let Ok(value) = serde_json::to_value(wire) {
                map.insert(WIRE_FIELD.into(), value);
            }
        }
    }
}
pub fn accept_params(method: &str, params: &mut serde_json::Value) {
    let wire = params.as_object_mut().and_then(|p| p.remove(WIRE_FIELD));
    if !matches!(method, "turn/start" | "voice/session/finalize") {
        return;
    }
    let key = params
        .get("turn_id")
        .or_else(|| params.get("context").and_then(|c| c.get("turn_id")))
        .and_then(|v| v.as_str());
    if let Some(key) = key {
        let supplied = wire.is_some();
        if let Some(wire) = wire {
            accept(key, &wire);
        }
        let correlated = get(key).is_some();
        if super::telemetry_enabled() {
            if let Some(m) = METRICS.get() {
                m.ingress.add(
                    1,
                    &[KeyValue::new(
                        "correlation",
                        if correlated {
                            "remote"
                        } else if supplied {
                            "invalid"
                        } else {
                            "missing"
                        },
                    )],
                );
            }
        }
        if !correlated {
            begin_inner(
                key,
                if method == "voice/session/finalize" {
                    Input::Voice
                } else {
                    Input::Text
                },
                Runtime::Unknown,
                None,
                true,
            );
        }
        configure_request(key, params);
    }
}
/// Observation at the provider/CLI boundary, before projection and fanout.
pub fn runtime_output(key: &str, output: Output) {
    let Some(entry) = get(key) else {
        return;
    };
    let Ok(mut o) = entry.lock() else {
        return;
    };
    if o.output_at.is_some() || o.closed {
        return;
    }
    let now = Instant::now();
    o.output_at = Some(now);
    if let Some(cx) = o.runtime_span.take() {
        cx.span()
            .set_attribute(KeyValue::new("first_output.kind", output_name(output)));
        cx.span().end();
    }
    let mut attrs = o.attrs();
    attrs.push(KeyValue::new("first_output.kind", output_name(output)));
    attrs.push(KeyValue::new(
        "output.delivery",
        if matches!(output, Output::BufferedText | Output::BufferedReasoning) {
            "buffered"
        } else {
            "streamed"
        },
    ));
    if let Some(m) = METRICS.get() {
        m.gateway
            .record(now.duration_since(o.start).as_secs_f64() * 1000., &attrs);
        if let Some(start) = o.dispatched {
            m.runtime
                .record(now.duration_since(start).as_secs_f64() * 1000., &attrs);
        }
    }
    attrs.push(KeyValue::new(
        "runtime.observation",
        match o.runtime {
            Runtime::Native => "provider_chunk",
            _ => "cli_projection",
        },
    ));
    o.cx.span().set_attributes(attrs.clone());
    o.cx.span().add_event("runtime.first_output", attrs);
}
fn output_name(output: Output) -> &'static str {
    match output {
        Output::Text | Output::BufferedText => "assistant_text",
        Output::Reasoning | Output::BufferedReasoning => "reasoning",
        Output::ToolCall => "tool_call",
    }
}
pub fn received(key: &str, output: Output) {
    let Some(entry) = get(key) else {
        return;
    };
    let Ok(mut o) = entry.lock() else {
        return;
    };
    o.observe_received(output);
}
impl Observation {
    fn observe_received(&mut self, output: Output) {
        if self.gateway || (self.registered && !self.eligible()) {
            return;
        }
        let mut attrs = self.attrs();
        attrs.push(KeyValue::new("first_output.kind", output_name(output)));
        attrs.push(KeyValue::new(
            "output.delivery",
            if matches!(output, Output::BufferedText | Output::BufferedReasoning) {
                "buffered"
            } else {
                "streamed"
            },
        ));
        let elapsed = self.start.elapsed().as_secs_f64() * 1000.;
        if !self.first && !self.closed {
            self.first = true;
            self.output_at = Some(Instant::now());
            self.cx.span().set_attributes(attrs.clone());
            if let Some(m) = METRICS.get() {
                m.first.record(elapsed, &attrs);
            }
            self.finish(Outcome::OutputReceived);
        }
        if self.first && !self.text && matches!(output, Output::Text | Output::BufferedText) {
            self.text = true;
            if let Some(m) = METRICS.get() {
                m.text.record(elapsed, &attrs);
            }
        }
    }
}

pub fn presented(key: &str) {
    let Some(entry) = get(key) else {
        return;
    };
    let Ok(mut o) = entry.lock() else {
        return;
    };
    if !o.eligible() || o.gateway || !o.first || o.presented {
        return;
    }
    o.presented = true;
    let mut attrs = o.attrs();
    attrs.push(KeyValue::new("presentation.observation", "gpui_render"));
    if let Some(m) = METRICS.get() {
        m.presented
            .record(o.start.elapsed().as_secs_f64() * 1000., &attrs);
    }
}
pub fn sent(key: &str) {
    let Some(entry) = get(key) else {
        return;
    };
    let Ok(mut o) = entry.lock() else {
        return;
    };
    if !o.gateway || o.closed {
        return;
    }
    if let Some(start) = o.output_at {
        if let Some(m) = METRICS.get() {
            m.delivery
                .record(start.elapsed().as_secs_f64() * 1000., &o.attrs());
        }
        o.finish(Outcome::OutputReceived);
    }
}
/// Guards are Send and never attach thread-local context across await points.
pub struct StageGuard {
    inner: Option<(Context, Instant, Vec<KeyValue>)>,
    coverage: Option<(std::sync::Weak<Mutex<Observation>>, usize)>,
    consent_epoch: u64,
    db: Option<(Stage, Instant, Diagnostics)>,
    completion: Option<bool>,
    history_sql: Option<HistorySqlContext>,
}
/// A timer never installs its context. Only scoped work can own child counters.
pub fn stage(key: &str, stage: Stage) -> StageGuard {
    open_stage(key, stage, false)
}

fn open_stage(key: &str, stage: Stage, scoped: bool) -> StageGuard {
    let mut coverage = None;
    let mut consent_epoch = crate::telemetry_consent_snapshot().1;
    let mut db = None;
    let mut history_sql = None;
    let inherits = shares_observation(current_key().as_deref(), Some(key));
    let inner = (|| {
        let e = get(key)?;
        let mut o = e.lock().ok()?;
        consent_epoch = o.consent_epoch;
        if o.closed {
            return None;
        }
        let parent = if inherits && Context::current().span().span_context().is_valid() {
            Context::current()
        } else {
            o.cx.clone()
        };
        if diagnostics::is_db(stage) && (o.stages >= STAGE_LIMIT || o.db_stages >= 24) {
            o.db_dropped += 1;
        }
        // Keep accumulating DB work even after the individual DB span budget
        // is exhausted. No SQL, fingerprints or local identifiers are retained.
        if diagnostics::is_db(stage) {
            db = parent
                .get::<Diagnostics>()
                .cloned()
                .map(|d| (stage, Instant::now(), d));
        }
        if o.stages >= STAGE_LIMIT {
            if o.stages == STAGE_LIMIT {
                o.stages += 1;
                if let Some(m) = METRICS.get() {
                    m.losses.add(1, &[KeyValue::new("reason", "stage_limit")]);
                }
            }
            return None;
        }
        if stage.name().starts_with("db.") {
            if o.db_stages >= 24 {
                return None;
            }
            o.db_stages += 1;
        }
        o.stages += 1;
        coverage = Some((Arc::downgrade(&e), o.intervals.len()));
        o.intervals.push((Instant::now(), None));
        let mut attrs = o.attrs();
        attrs.push(KeyValue::new("stage", stage.name()));
        let span = build_span_with_consent(
            &crate::telemetry::state()?.tracer,
            SpanBuilder::from_name(stage.name()).with_attributes(attrs.clone()),
            &parent,
        );
        if !scoped {
            // The parent is already recorded on the SDK span. Do not inherit
            // and close the parent's diagnostic state when this timer ends.
            return Some((Context::new().with_span(span), Instant::now(), attrs));
        }
        let diagnostics = Diagnostics::new(parent.get::<Diagnostics>().cloned());
        let mut context = parent.with_span(span).with_value(diagnostics);
        if matches!(stage, Stage::HistoryCapture) && context.span().is_recording() {
            let sql = HistorySqlContext::start(
                consent_epoch,
                context
                    .get::<HistorySqlContext>()
                    .cloned()
                    .unwrap_or_default(),
            );
            context = context.with_value(sql.clone());
            history_sql = Some(sql);
        }
        Some((context, Instant::now(), attrs))
    })();
    StageGuard {
        inner,
        coverage,
        consent_epoch,
        db,
        history_sql,
        completion: None,
    }
}
impl Drop for StageGuard {
    fn drop(&mut self) {
        if crate::telemetry_consent_snapshot() == (true, self.consent_epoch) {
            if let Some((stage, start, diagnostics)) = self.db.take() {
                diagnostics.record_db(stage, start.elapsed());
            }
        }
        if let Some((entry, index)) = self.coverage.take() {
            if let Some(entry) = entry.upgrade() {
                if let Ok(mut o) = entry.lock() {
                    if let Some(interval) = o.intervals.get_mut(index) {
                        interval.1 = Some(Instant::now());
                    }
                }
            }
        }
        if let Some((cx, start, attrs)) = self.inner.take() {
            let sql_attrs = self.history_sql.take().map(|sql| sql.finish());
            if let Some(diagnostics) = cx.get::<Diagnostics>() {
                cx.span().set_attributes(diagnostics.finish());
            }
            if let Some(returned) = self.completion {
                cx.span().set_attribute(KeyValue::new(
                    "stage.completion",
                    if returned { "returned" } else { "dropped" },
                ));
            }
            if crate::telemetry_consent_snapshot() == (true, self.consent_epoch) {
                if let Some(m) = METRICS.get() {
                    m.stage
                        .record(start.elapsed().as_secs_f64() * 1000., &attrs);
                }
            }
            cx.span().set_attribute(KeyValue::new(
                "stage.duration_ms",
                start.elapsed().as_secs_f64() * 1000.,
            ));
            // Preserve existing diagnostic slots before appending the bounded
            // SQL summary, including when operators lower SDK attribute limits.
            if let Some(attrs) = sql_attrs {
                cx.span().set_attributes(attrs);
            }
            cx.span().end();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn trace_context_validation_never_accepts_zero_or_malformed_ids() {
        let mut w = WireContext {
            version: 1,
            traceparent: "00-12345678901234567890123456789012-1234567890123456-01".into(),
            input: Input::Text,
            runtime: Runtime::Native,
            platform: Platform::Desktop,
        };
        assert!(w.parent().is_some());
        for bad in [
            "",
            "00-00000000000000000000000000000000-1234567890123456-01",
            "00-12345678901234567890123456789012-0000000000000000-01",
            "00-12345678901234567890123456789012-1234567890123456-zz",
            "éééééééééééééééééééééééééééa",
        ] {
            w.traceparent = bad.into();
            assert!(w.parent().is_none());
        }
    }
    #[test]
    fn malformed_extension_is_removed_without_changing_business_input() {
        let mut params = serde_json::json!({"turn_id":"turn",WIRE_FIELD:{"version":999},"input":[{"text":"private"}]});
        accept_params("turn/start", &mut params);
        assert_eq!(
            params,
            serde_json::json!({"turn_id":"turn","input":[{"text":"private"}]})
        );
    }
}

/// Classifies only model-authored content; lifecycle/usage/tool stdout is excluded.
pub fn notification_output(method: &str, params: &serde_json::Value) -> Option<Output> {
    if params.get("replay").and_then(|v| v.as_bool()) == Some(true) {
        return None;
    }
    if method == "item/agent_message/delta" {
        if params.get("delta")?.as_str()?.is_empty() {
            return None;
        }
        return match params.get("stream").and_then(|v| v.as_str()) {
            Some("agent_message") => Some(
                if params
                    .pointer("/payload/startup_output_kind")
                    .and_then(|v| v.as_str())
                    == Some("buffered_text")
                {
                    Output::BufferedText
                } else {
                    Output::Text
                },
            ),
            Some("generic") => match params
                .pointer("/payload/startup_output_kind")
                .or_else(|| params.pointer("/payload/runtimeDeltaKind"))
                .and_then(|v| v.as_str())
            {
                Some("buffered_reasoning") => Some(Output::BufferedReasoning),
                Some("reasoning" | "reasoning_text" | "reasoning_summary") => {
                    Some(Output::Reasoning)
                }
                _ => None,
            },
            _ => None,
        };
    }
    if method == "item/started"
        && matches!(
            params.pointer("/item/type").and_then(|v| v.as_str()),
            Some("commandExecution" | "fileChange" | "dynamicToolCall" | "webSearch")
        )
    {
        return Some(Output::ToolCall);
    }
    if method == "item/completed"
        && params.pointer("/item/type").and_then(|v| v.as_str()) == Some("agentMessage")
        && params
            .pointer("/item/text")
            .and_then(|v| v.as_str())
            .is_some_and(|s| !s.is_empty())
    {
        return Some(Output::BufferedText);
    }
    if method == "item/completed"
        && params.pointer("/item/type").and_then(|v| v.as_str()) == Some("reasoning")
        && ["/item/summary", "/item/content"].iter().any(|path| {
            params
                .pointer(path)
                .and_then(|v| v.as_array())
                .is_some_and(|parts| {
                    parts
                        .iter()
                        .any(|v| v.as_str().is_some_and(|s| !s.is_empty()))
                })
        })
    {
        return Some(Output::BufferedReasoning);
    }
    None
}
pub fn observe_notification(method: &str, params: &serde_json::Value) {
    observe_notification_metadata(params);
    let key = params
        .get("turn_id")
        .or_else(|| params.pointer("/turn/id"))
        .and_then(|v| v.as_str());
    let Some(key) = key else {
        return;
    };
    if let Some(output) = notification_output(method, params) {
        received(key, output);
    }
    if let Some(outcome) = notification_outcome(method, params) {
        finish(key, outcome);
    }
}
pub fn notification_outcome(method: &str, params: &serde_json::Value) -> Option<Outcome> {
    match method {
        "turn/startup/outcome" => match params.get("outcome").and_then(|v| v.as_str()) {
            Some("failed") => Some(Outcome::Failed),
            Some("cancelled") => Some(Outcome::Cancelled),
            Some("blocked") => Some(Outcome::Blocked),
            Some("rejected") => Some(Outcome::Rejected),
            _ => None,
        },
        "voice/session/result" => match params.get("outcome").and_then(|v| v.as_str()) {
            Some("no_speech") => Some(Outcome::NoSpeech),
            Some("cancelled") => Some(Outcome::Cancelled),
            Some("failed") => Some(Outcome::Failed),
            _ => None,
        },
        "turn/completed" | "turn/failed" | "turn/blocked" => {
            if params.pointer("/turn/status").and_then(|v| v.as_str()) == Some("interrupted") {
                return Some(Outcome::Cancelled);
            }
            Some(match method {
                "turn/failed" => Outcome::Failed,
                "turn/blocked" => Outcome::Blocked,
                _ => Outcome::CompletedWithoutOutput,
            })
        }
        _ => None,
    }
}

thread_local! { static CURRENT: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) }; }
/// Captures context for an explicitly spawned task or synchronous worker.
pub fn current_key() -> Option<String> {
    CURRENT.with(|v| v.borrow().clone())
}
pub fn current_stage(stage_name: Stage) -> StageGuard {
    current_key()
        .map(|key| stage(&key, stage_name))
        .unwrap_or(StageGuard {
            inner: None,
            coverage: None,
            consent_epoch: crate::telemetry_consent_snapshot().1,
            db: None,
            history_sql: None,
            completion: None,
        })
}
// Alias-aware: parent and delegated child share a recorder but have different
// local keys. Comparing registry pointers never exports either key.
fn shares_observation(first: Option<&str>, second: Option<&str>) -> bool {
    match (first, second) {
        (Some(first), Some(second)) if first == second => true,
        (Some(first), Some(second)) => registry().lock().is_ok_and(|map| {
            map.get(first)
                .zip(map.get(second))
                .is_some_and(|(a, b)| Arc::ptr_eq(a, b))
        }),
        _ => false,
    }
}
struct CurrentGuard(Option<String>);
impl CurrentGuard {
    fn enter(key: Option<String>) -> Self {
        Self(CURRENT.with(|v| v.replace(key)))
    }
}
impl Drop for CurrentGuard {
    fn drop(&mut self) {
        CURRENT.with(|v| v.replace(self.0.take()));
    }
}
/// Installs context only for a single poll; Pending never leaks a thread-local guard.
pub fn scope<F: std::future::Future>(key: Option<String>, future: F) -> Scoped<F> {
    Scoped {
        parent: shares_observation(current_key().as_deref(), key.as_deref()).then(Context::current),
        key,
        inner: Box::pin(future),
    }
}
pub struct Scoped<F> {
    key: Option<String>,
    parent: Option<Context>,
    inner: std::pin::Pin<Box<F>>,
}
impl<F: std::future::Future> std::future::Future for Scoped<F> {
    type Output = F::Output;
    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let this = self.get_mut();
        let _guard = CurrentGuard::enter(this.key.clone());
        let parent = this
            .parent
            .clone()
            .or_else(|| this.key.as_deref().and_then(observation_context))
            .unwrap_or_default();
        let _parent = parent.attach();
        this.inner.as_mut().poll(cx)
    }
}
pub fn scope_sync<T>(key: Option<String>, work: impl FnOnce() -> T) -> T {
    let parent = if shares_observation(current_key().as_deref(), key.as_deref()) {
        Context::current()
    } else {
        key.as_deref()
            .and_then(observation_context)
            .unwrap_or_default()
    };
    let _guard = CurrentGuard::enter(key);
    let _parent = parent.attach();
    work()
}
pub fn request_key(params: &serde_json::Value) -> Option<String> {
    params
        .get("turn_id")
        .or_else(|| params.pointer("/context/turn_id"))
        .or_else(|| params.pointer("/turn/id"))
        .and_then(|v| v.as_str())
        .filter(|s| s.len() <= 512)
        .map(str::to_owned)
}

/// Only the initiating connection owns gateway delivery latency.
pub fn connection_owner(key: &str, connection: u64) {
    if let Some(e) = get(key) {
        if let Ok(mut o) = e.lock() {
            o.connection.get_or_insert(connection);
        }
    }
}
pub fn sent_on_connection(key: &str, connection: u64) {
    let matches =
        get(key).is_some_and(|e| e.lock().is_ok_and(|o| o.connection == Some(connection)));
    if matches {
        sent(key);
    }
}
/// Records a measured SDK duration without SQL text or SQL fingerprints.
pub fn record_current_duration(stage_name: Stage, elapsed: Duration) {
    if let Some(key) = current_key() {
        let Some(entry) = get(&key) else {
            return;
        };
        let Ok(mut o) = entry.lock() else {
            return;
        };
        if !o.closed && diagnostics::is_db(stage_name) {
            if o.stages >= STAGE_LIMIT || o.db_stages >= 24 {
                o.db_dropped += 1;
            }
            if let Some(diagnostics) = Context::current().get::<Diagnostics>() {
                diagnostics.record_db(stage_name, elapsed);
            }
        }
        if !o.closed && o.stages == STAGE_LIMIT {
            o.stages += 1;
            if let Some(m) = METRICS.get() {
                m.losses.add(1, &[KeyValue::new("reason", "stage_limit")]);
            }
        }
        if o.closed
            || o.stages >= STAGE_LIMIT
            || (stage_name.name().starts_with("db.") && o.db_stages >= 24)
        {
            return;
        }
        o.stages += 1;
        if stage_name.name().starts_with("db.") {
            o.db_stages += 1;
        }
        let now = Instant::now();
        o.intervals
            .push((now.checked_sub(elapsed).unwrap_or(now), Some(now)));
        let Some(state) = crate::telemetry::state() else {
            return;
        };
        let mut attrs = o.attrs();
        attrs.push(KeyValue::new("stage", stage_name.name()));
        let end = std::time::SystemTime::now();
        let start = end.checked_sub(elapsed).unwrap_or(end);
        let span = build_span_with_consent(
            &state.tracer,
            SpanBuilder::from_name(stage_name.name())
                .with_start_time(start)
                .with_attributes(attrs.clone()),
            &if shares_observation(current_key().as_deref(), Some(&key)) {
                Context::current()
            } else {
                o.cx.clone()
            },
        );
        use opentelemetry::trace::Span as _;
        let mut span = span;
        span.set_attribute(KeyValue::new(
            "stage.duration_ms",
            elapsed.as_secs_f64() * 1000.,
        ));
        span.end_with_timestamp(end);
        if let Some(m) = METRICS.get() {
            m.stage.record(elapsed.as_secs_f64() * 1000., &attrs);
        }
    }
}

/// Bridge lookup uses only a local alias, never a exported thread identifier.
pub fn canonical_key(key: &str) -> Option<String> {
    get(key)?.lock().ok()?.turn_key.clone()
}
/// JS supplies a JS→JS duration. No subtraction between JS and Rust clocks.
pub fn mobile_presented(key: &str, elapsed_ms: f64, text: bool) -> bool {
    if !elapsed_ms.is_finite() || !(0.0..=900_000.).contains(&elapsed_ms) {
        return false;
    }
    let Some(e) = get(key) else {
        return false;
    };
    let Ok(mut o) = e.lock() else {
        return false;
    };
    if !o.eligible() || o.gateway || !o.first {
        return false;
    }
    let mut attrs = o.attrs();
    attrs.retain(|a| !matches!(a.key.as_str(), "receive_boundary" | "start_boundary"));
    attrs.push(KeyValue::new("start_boundary", "js_intent"));
    attrs.push(KeyValue::new("receive_boundary", "js_commit"));
    attrs.push(KeyValue::new("presentation.observation", "react_commit"));
    if !o.mobile_presented {
        o.mobile_presented = true;
        if let Some(m) = METRICS.get() {
            m.presented.record(elapsed_ms, &attrs);
        }
        if let Some(state) = crate::telemetry::state() {
            let mut span = build_span_with_consent(
                &state.tracer,
                SpanBuilder::from_name("client.first_content.present")
                    .with_attributes(attrs.clone()),
                &o.cx,
            );
            use opentelemetry::trace::Span as _;
            span.set_attribute(KeyValue::new("startup.elapsed_ms", elapsed_ms));
            span.end();
        }
    }
    if text && !o.mobile_text {
        o.mobile_text = true;
        if let Some(m) = METRICS.get() {
            m.presented_text.record(elapsed_ms, &attrs);
        }
    }
    true
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionState {
    Reused,
    New,
    Replaced,
    Resumed,
}
pub fn session_state(state: SessionState) {
    if let Some(key) = current_key() {
        if let Some(e) = get(&key) {
            if let Ok(mut o) = e.lock() {
                o.session = match state {
                    SessionState::Reused => "reused",
                    SessionState::New => "new",
                    SessionState::Replaced => "replaced",
                    SessionState::Resumed => "resumed",
                };
                o.cx.span()
                    .set_attribute(KeyValue::new("session.state", o.session));
            }
        }
    }
}

/// A connection loss is censored explicitly; it is not a successful latency sample.
pub fn connection_lost(connection: u64) {
    for entry in entries() {
        if let Ok(mut o) = entry.lock() {
            if o.connection == Some(connection) {
                o.finish(Outcome::ObservationLost);
            }
        }
    }
}
/// Only parse outbound envelopes while there are eligible observations.
pub fn active() -> bool {
    super::telemetry_enabled() && ACTIVE.load(std::sync::atomic::Ordering::Relaxed) != 0
}

#[cfg(test)]
mod regression_tests {
    use super::*;
    fn observation() -> Observation {
        Observation {
            cx: Context::new(),
            start: Instant::now(),
            input: Input::Text,
            runtime: Runtime::Native,
            gateway: false,
            registered: false,
            consent_epoch: crate::telemetry_consent_snapshot().1,
            closed: false,
            first: false,
            text: false,
            presented: false,
            output_at: None,
            dispatched: None,
            stages: 0,
            db_stages: 0,
            db_dropped: 0,
            connection: None,
            turn_key: None,
            delegation_parent: None,
            delegation_child: None,
            delegated_first_forwarded: false,
            delegated_text_forwarded: false,
            delegated_terminal_forwarded: false,
            delegation_queued_at: None,
            thread_role: "unknown",
            mobile_presented: false,
            mobile_text: false,
            mobile_received: false,
            mobile_received_text: false,
            queued_at: None,
            applied: false,
            prepared: false,
            outbound_at: None,
            platform: Platform::Unknown,
            model_family: "unknown",
            reasoning: "unknown",
            session: "unknown",
            runtime_span: None,
            intervals: Vec::new(),
        }
    }
    #[derive(Debug, Clone, Default)]
    struct Capture(std::sync::Arc<std::sync::Mutex<Vec<opentelemetry_sdk::trace::SpanData>>>);
    impl opentelemetry_sdk::trace::SpanExporter for Capture {
        async fn export(
            &self,
            spans: Vec<opentelemetry_sdk::trace::SpanData>,
        ) -> opentelemetry_sdk::error::OTelSdkResult {
            self.0.lock().unwrap().extend(spans);
            Ok(())
        }
    }
    #[test]
    fn completed_startup_exports_one_span_with_the_remote_trace_parent() {
        use opentelemetry::trace::TracerProvider;
        let capture = Capture::default();
        let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
            .with_simple_exporter(capture.clone())
            .build();
        let tracer = provider.tracer("startup-test");
        let parent = WireContext {
            version: 1,
            traceparent: "00-12345678901234567890123456789012-1234567890123456-01".into(),
            input: Input::Voice,
            runtime: Runtime::Claude,
            platform: Platform::Mobile,
        }
        .parent()
        .unwrap();
        let mut o = observation();
        o.cx = Context::new().with_span(
            tracer.build_with_context(SpanBuilder::from_name("client.turn.startup"), &parent),
        );
        o.observe_received(Output::Text);
        o.observe_received(Output::Text);
        provider.force_flush().unwrap();
        let spans = capture.0.lock().unwrap();
        assert_eq!(spans.len(), 1);
        assert_eq!(
            spans[0].span_context.trace_id(),
            parent.span().span_context().trace_id()
        );
        assert_eq!(
            spans[0].parent_span_id,
            parent.span().span_context().span_id()
        );
        assert!(spans[0].end_time >= spans[0].start_time);
    }
    #[test]
    fn reasoning_then_text_closes_start_once_but_preserves_first_text() {
        let mut o = observation();
        o.observe_received(Output::Reasoning);
        assert!(o.first && o.closed && !o.text);
        let started = o.start;
        o.observe_received(Output::Reasoning);
        o.observe_received(Output::Text);
        assert!(o.text);
        assert_eq!(o.start, started);
    }
    #[test]
    fn late_content_after_failure_never_becomes_a_success() {
        for outcome in [
            Outcome::Cancelled,
            Outcome::Failed,
            Outcome::DeadlineExceeded,
            Outcome::NoSpeech,
            Outcome::ObservationLost,
            Outcome::Blocked,
        ] {
            let mut o = observation();
            o.finish(outcome);
            o.observe_received(Output::Text);
            assert!(o.closed && !o.first && !o.text);
        }
    }
    #[test]
    fn delegated_parent_completion_waits_for_child_and_preserves_click_clock() {
        let mut o = observation();
        let start = o.start;
        o.mark_delegated("parent");
        o.finish_for("parent", Outcome::CompletedWithoutOutput);
        assert!(!o.closed);
        let e = Arc::new(Mutex::new(o));
        let mut map = HashMap::from([("parent".to_owned(), e.clone())]);
        bind_delegated_entry(&mut map, &e, "parent", "child");
        assert!(Arc::ptr_eq(&map["parent"], &map["child"]));
        let mut o = map["child"].lock().unwrap();
        assert_eq!(o.start, start);
        assert_eq!(o.turn_key.as_deref(), Some("child"));
        o.observe_received(Output::Reasoning);
        o.finish_for("parent", Outcome::CompletedWithoutOutput);
        o.observe_received(Output::Text);
        assert!(o.closed && o.first && o.text);
    }
    #[test]
    fn direct_child_followup_and_other_operations_cannot_be_rebound() {
        let delegated = Arc::new(Mutex::new(observation()));
        delegated.lock().unwrap().mark_delegated("parent");
        let followup = Arc::new(Mutex::new(observation()));
        let mut map = HashMap::from([("followup".into(), followup.clone())]);
        bind_delegated_entry(&mut map, &delegated, "parent", "followup");
        assert!(Arc::ptr_eq(&map["followup"], &followup));
        bind_delegated_entry(&mut map, &delegated, "parent", "child");
        bind_delegated_entry(&mut map, &delegated, "parent", "retry");
        bind_delegated_entry(&mut map, &delegated, "child", "grandchild");
        assert!(!map.contains_key("retry") && !map.contains_key("grandchild"));
        assert!(!followup.lock().unwrap().closed);
        map["child"].lock().unwrap().observe_received(Output::Text);
        assert!(!followup.lock().unwrap().first);
        followup.lock().unwrap().observe_received(Output::Text);
        assert!(followup.lock().unwrap().first);
    }
    #[test]
    fn delegated_forwarding_is_bounded_and_never_routes_another_turn() {
        let mut o = observation();
        o.gateway = true;
        o.connection = Some(42);
        o.mark_delegated("parent");
        o.delegation_child = Some("child".into());
        assert_eq!(
            o.delegated_delivery("other", Some(Output::Text), None),
            None
        );
        assert_eq!(
            o.delegated_delivery("parent", None, Some(Outcome::CompletedWithoutOutput)),
            None
        );
        assert_eq!(o.delegated_delivery("child", None, None), None);
        assert_eq!(
            o.delegated_delivery("child", Some(Output::Reasoning), None),
            Some(42)
        );
        assert_eq!(
            o.delegated_delivery("child", Some(Output::Reasoning), None),
            None
        );
        assert_eq!(
            o.delegated_delivery("child", Some(Output::Text), None),
            Some(42)
        );
        assert_eq!(
            o.delegated_delivery("child", Some(Output::BufferedText), None),
            None
        );
    }

    #[test]
    fn delegated_failure_or_empty_child_ends_observation_without_success() {
        for (key, outcome) in [
            ("parent", Outcome::Cancelled),
            ("parent", Outcome::Failed),
            ("child", Outcome::CompletedWithoutOutput),
        ] {
            let mut o = observation();
            o.mark_delegated("parent");
            o.finish_for(key, outcome);
            assert!(o.closed && !o.first);
            o.observe_received(Output::Text);
            assert!(!o.first);
        }
        let mut direct = observation();
        direct.finish_for("child", Outcome::CompletedWithoutOutput);
        assert!(direct.closed);
    }
    #[test]
    fn startup_outcome_never_counts_as_model_output_and_metadata_is_transport_only() {
        let mut params = serde_json::json!({"turn_id":"parent","outcome":"cancelled","_pioneer_startup":{"parent":"parent","role":"root"}});
        assert!(notification_output("turn/startup/outcome", &params).is_none());
        assert!(matches!(
            notification_outcome("turn/startup/outcome", &params),
            Some(Outcome::Cancelled)
        ));
        strip_notification_metadata(&mut params);
        assert_eq!(
            params,
            serde_json::json!({"turn_id":"parent","outcome":"cancelled"})
        );
    }

    #[test]
    fn gateway_content_cannot_record_client_latency() {
        let mut o = observation();
        o.gateway = true;
        o.observe_received(Output::Text);
        assert!(!o.first && !o.closed);
    }
    #[test]
    fn content_classifier_excludes_ack_empty_stdout_unknown_generic_and_replay() {
        for (method, params) in [
            ("turn/started", serde_json::json!({"turn_id":"t"})),
            (
                "item/agent_message/delta",
                serde_json::json!({"delta":"", "stream":"agent_message"}),
            ),
            (
                "item/agent_message/delta",
                serde_json::json!({"delta":"tool output", "stream":"stdout"}),
            ),
            (
                "item/agent_message/delta",
                serde_json::json!({"delta":"status", "stream":"generic"}),
            ),
            (
                "item/agent_message/delta",
                serde_json::json!({"delta":"old", "stream":"agent_message", "replay":true}),
            ),
            (
                "item/completed",
                serde_json::json!({"item":{"type":"agentMessage","text":""}}),
            ),
        ] {
            assert!(
                notification_output(method, &params).is_none(),
                "{method}: {params}"
            );
        }
        assert!(matches!(
            notification_output(
                "item/agent_message/delta",
                &serde_json::json!({"delta":"x","stream":"generic","payload":{"runtimeDeltaKind":"reasoning_text"}})
            ),
            Some(Output::Reasoning)
        ));
        assert!(matches!(
            notification_output(
                "item/completed",
                &serde_json::json!({"item":{"type":"agentMessage","text":"buffered"}})
            ),
            Some(Output::BufferedText)
        ));
        assert!(matches!(
            notification_output(
                "item/started",
                &serde_json::json!({"item":{"type":"commandExecution"}})
            ),
            Some(Output::ToolCall)
        ));
    }
    #[test]
    fn buffered_output_is_distinct_from_streamed_output() {
        for (stream, kind) in [
            ("agent_message", "buffered_text"),
            ("generic", "buffered_reasoning"),
        ] {
            let output = notification_output(
                "item/agent_message/delta",
                &serde_json::json!({"delta":"content","stream":stream,"payload":{"startup_output_kind":kind}}),
            );
            assert!(matches!(
                (kind, output),
                ("buffered_text", Some(Output::BufferedText))
                    | ("buffered_reasoning", Some(Output::BufferedReasoning))
            ));
        }
        for field in ["summary", "content"] {
            let mut item = serde_json::json!({"type":"reasoning", "summary":[], "content":[]});
            assert!(
                notification_output("item/completed", &serde_json::json!({"item":item})).is_none()
            );
            item[field] = serde_json::json!(["", "reasoning"]);
            assert!(matches!(
                notification_output("item/completed", &serde_json::json!({"item":item})),
                Some(Output::BufferedReasoning)
            ));
        }
    }

    #[test]
    fn interleaved_future_polls_restore_context_on_pending_ready_and_unwind() {
        use std::future::Future;
        use std::task::{Poll, Waker};
        let waker = Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        let mut polls = 0;
        let first = std::future::poll_fn(move |_| {
            assert_eq!(current_key().as_deref(), Some("first"));
            polls += 1;
            if polls == 1 {
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        });
        let mut first = Box::pin(scope(Some("first".into()), first));
        scope_sync(Some("outer".into()), || {
            assert!(first.as_mut().poll(&mut cx).is_pending());
            assert_eq!(current_key().as_deref(), Some("outer"));
            let mut second = Box::pin(scope(Some("second".into()), async {
                assert_eq!(current_key().as_deref(), Some("second"));
            }));
            assert!(second.as_mut().poll(&mut cx).is_ready());
            assert_eq!(current_key().as_deref(), Some("outer"));
            assert!(first.as_mut().poll(&mut cx).is_ready());
        });
        assert!(current_key().is_none());
        let _ = std::panic::catch_unwind(|| scope_sync(Some("panic".into()), || panic!("test")));
        assert!(current_key().is_none());
    }
    #[test]
    fn sync_worker_scope_restores_key_and_parent_on_return_error_and_unwind() {
        // No tracer/exporter/observation setup: typed Context values demonstrate
        // parent attachment and restoration independently of span recording.
        #[derive(Clone, Debug, PartialEq)]
        struct Parent(&'static str);
        let initial_key = current_key();
        let base = Context::new().with_value(Parent("base"));
        let _base = base.attach();
        scope_sync(Some("outer-worker".to_owned()), || {
            let parent = Context::new().with_value(Parent("outer"));
            let _parent = parent.attach();
            let assert_outer = || {
                assert_eq!(current_key().as_deref(), Some("outer-worker"));
                assert_eq!(Context::current().get::<Parent>(), Some(&Parent("outer")));
            };
            scope_sync(Some("outer-worker".to_owned()), || {
                assert_outer(); // Same key preserves the current parent.
            });
            for key in [Some("other-worker".to_owned()), None] {
                scope_sync(key.clone(), || {
                    assert_eq!(current_key(), key);
                    assert!(Context::current().get::<Parent>().is_none());
                });
                assert_outer();
                let result: Result<(), ()> = scope_sync(key.clone(), || {
                    assert_eq!(current_key(), key);
                    assert!(Context::current().get::<Parent>().is_none());
                    Err(())
                });
                assert_eq!(result, Err(()));
                assert_outer();
                let panic = std::panic::catch_unwind(|| {
                    scope_sync(key.clone(), || {
                        assert_eq!(current_key(), key);
                        assert!(Context::current().get::<Parent>().is_none());
                        panic!("controlled synchronous worker unwind");
                    })
                });
                assert!(panic.is_err());
                assert_outer();
            }
        });
        assert_eq!(current_key(), initial_key);
        assert_eq!(Context::current().get::<Parent>(), Some(&Parent("base")));
    }

    #[test]
    fn exported_dimensions_never_include_local_identifiers() {
        let mut o = observation();
        o.turn_key = Some("private-turn".into());
        o.connection = Some(123);
        let attrs = format!("{:?}", o.attrs());
        assert!(!attrs.contains("private-turn") && !attrs.contains("123"));
    }

    fn captured_phase(
        tracer: &opentelemetry_sdk::trace::SdkTracer,
        name: Stage,
        parent: &Context,
    ) -> StageGuard {
        let span = tracer.build_with_context(SpanBuilder::from_name(name.name()), parent);
        let diagnostics = Diagnostics::new(parent.get::<Diagnostics>().cloned());
        let sql = matches!(name, Stage::HistoryCapture).then(|| {
            HistorySqlContext::start(
                crate::telemetry_consent_snapshot().1,
                HistorySqlContext::default(),
            )
        });
        let mut context = parent.with_span(span).with_value(diagnostics);
        if let Some(sql) = &sql {
            context = context.with_value(sql.clone());
        }
        StageGuard {
            inner: Some((context, Instant::now(), vec![])),
            coverage: None,
            consent_epoch: crate::telemetry_consent_snapshot().1,
            db: None,
            history_sql: sql,
            completion: None,
        }
    }

    fn run_stage<F: std::future::Future>(
        key: Option<String>,
        guard: Option<StageGuard>,
        future: F,
    ) -> Staged<F> {
        let mut phase = staged(key, None, Box::pin(future));
        phase.guard = guard;
        phase
    }

    #[test]
    fn phase_wrapper_size_does_not_include_the_inner_future_state() {
        fn large_future() -> impl std::future::Future<Output = ()> {
            async {
                let payload = [0_u8; 64 * 1024];
                std::future::pending::<()>().await;
                std::hint::black_box(payload);
            }
        }

        let work = large_future();
        assert!(std::mem::size_of_val(&work) >= 64 * 1024);
        let large = scope_current_stage(Stage::HistoryFreeze, work);
        let small = scope_current_stage(Stage::HistoryFreeze, std::future::ready(()));
        let keyed = scope_stage(None, Stage::HistoryFreeze, large_future());
        assert_eq!(std::mem::size_of_val(&large), std::mem::size_of_val(&small));
        assert_eq!(std::mem::size_of_val(&keyed), std::mem::size_of_val(&small));
        assert!(std::mem::size_of_val(&large) < 1024);
    }

    #[test]
    fn nested_phase_and_alias_parent_survive_an_owned_worker_future() {
        use opentelemetry::trace::TracerProvider;
        use std::future::Future;
        let _lock = crate::telemetry::tests::TELEMETRY_TEST_LOCK.lock().unwrap();
        let capture = Capture::default();
        let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
            .with_simple_exporter(capture.clone())
            .build();
        let tracer = provider.tracer("startup-phase-test");
        let entry = Arc::new(Mutex::new(observation()));
        registry().lock().unwrap().extend([
            ("phase-parent".into(), entry.clone()),
            ("phase-child".into(), entry),
        ]);
        let outer = captured_phase(&tracer, Stage::ChildPrepare, &Context::new());
        let mut future = Box::pin(run_stage(Some("phase-parent".into()), Some(outer), async {
            let tracer = tracer.clone();
            let worker = scope(Some("phase-child".into()), async move {
                let guard = captured_phase(&tracer, Stage::HistoryMetadata, &Context::current());
                run_stage(Some("phase-child".into()), Some(guard), async {
                    let diagnostics = Context::current().get::<Diagnostics>().unwrap().clone();
                    diagnostics.record_db(Stage::DbExecute, Duration::from_millis(12));
                    diagnostics.record_work(Work::Quanta, 3);
                })
                .await;
            });
            std::thread::spawn(move || {
                assert!(
                    Box::pin(worker)
                        .as_mut()
                        .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                        .is_ready()
                );
                assert!(current_key().is_none());
            })
            .join()
            .unwrap();
        }));
        assert!(
            future
                .as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_ready()
        );
        registry()
            .lock()
            .unwrap()
            .retain(|key, _| !matches!(key.as_str(), "phase-parent" | "phase-child"));
        provider.force_flush().unwrap();
        let spans = capture.0.lock().unwrap();
        // Ready closes the phase even while its completed future is retained.
        assert_eq!(spans.len(), 2);
        let child = spans
            .iter()
            .find(|s| s.name == Stage::HistoryMetadata.name())
            .unwrap();
        let outer = spans
            .iter()
            .find(|s| s.name == Stage::ChildPrepare.name())
            .unwrap();
        assert_eq!(child.parent_span_id, outer.span_context.span_id());
        for span in [child, outer] {
            assert!(
                span.attributes
                    .contains(&KeyValue::new("stage.db.execute.count", 1_i64))
            );
            assert!(
                span.attributes
                    .contains(&KeyValue::new("stage.db.execute_ms", 12.))
            );
            assert!(
                span.attributes
                    .contains(&KeyValue::new("stage.completion", "returned"))
            );
        }
        assert!(
            child
                .attributes
                .contains(&KeyValue::new("stage.work.quanta", 3_i64))
        );
        drop(spans);
        drop(future);
        assert_eq!(capture.0.lock().unwrap().len(), 2);
        assert!(current_key().is_none());
    }

    #[test]
    fn db_summary_continues_after_both_span_limits_without_extra_observations() {
        use opentelemetry::trace::TracerProvider;
        let _lock = crate::telemetry::tests::TELEMETRY_TEST_LOCK.lock().unwrap();
        let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder().build();
        let tracer = provider.tracer("startup-db-cap-test");
        for stages in [24, STAGE_LIMIT] {
            let diagnostics = Diagnostics::default();
            let sql = HistorySqlContext::start(
                crate::telemetry_consent_snapshot().1,
                HistorySqlContext::default(),
            );
            let mut o = observation();
            o.stages = stages;
            o.db_stages = 24;
            o.cx = Context::new()
                .with_span(tracer.start("phase"))
                .with_value(diagnostics.clone())
                .with_value(sql.clone());
            let entry = Arc::new(Mutex::new(o));
            registry()
                .lock()
                .unwrap()
                .insert("phase-db-cap".into(), entry.clone());
            scope_sync(Some("phase-db-cap".into()), || {
                for _ in 0..40 {
                    let guard = current_stage(Stage::DbExecute);
                    assert!(guard.inner.is_none());
                    record_history_sql(Some(u64::MAX), Duration::from_millis(3));
                    drop(guard);
                    record_current_duration(Stage::DbAcquire, Duration::from_millis(2));
                }
            });
            let sql_attrs = sql.finish();
            assert!(sql_attrs.contains(&KeyValue::new("history.sql.observed.count", 40_i64)));
            assert!(sql_attrs.contains(&KeyValue::new("history.sql.exported.elapsed_ms", 120.)));
            let attrs = diagnostics.finish();
            assert!(attrs.contains(&KeyValue::new("stage.db.execute.count", 40_i64)));
            assert!(attrs.contains(&KeyValue::new("stage.db.pool.count", 40_i64)));
            assert!(attrs.contains(&KeyValue::new("stage.db.pool_ms", 80.)));
            assert_eq!(entry.lock().unwrap().db_stages, 24);
            assert!(entry.lock().unwrap().intervals.is_empty());
            registry().lock().unwrap().remove("phase-db-cap");
        }
    }

    #[test]
    fn suppressed_phase_keeps_the_nearest_parent_summary() {
        use opentelemetry::trace::TracerProvider;
        use std::future::Future;
        let _lock = crate::telemetry::tests::TELEMETRY_TEST_LOCK.lock().unwrap();
        let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder().build();
        let tracer = provider.tracer("startup-suppressed-phase-test");
        let mut o = observation();
        o.stages = STAGE_LIMIT;
        registry()
            .lock()
            .unwrap()
            .insert("suppressed-phase".into(), Arc::new(Mutex::new(o)));
        let outer = captured_phase(&tracer, Stage::ChildPrepare, &Context::new());
        let diagnostics = outer
            .inner
            .as_ref()
            .unwrap()
            .0
            .get::<Diagnostics>()
            .unwrap()
            .clone();
        let mut future = Box::pin(run_stage(
            Some("suppressed-phase".into()),
            Some(outer),
            async {
                scope_current_stage(Stage::HistoryLoad, async {
                    record_current_duration(Stage::DbAcquire, Duration::from_millis(7));
                })
                .await;
            },
        ));
        assert!(
            future
                .as_mut()
                .poll(&mut std::task::Context::from_waker(
                    std::task::Waker::noop(),
                ))
                .is_ready()
        );
        drop(future);
        registry().lock().unwrap().remove("suppressed-phase");
        assert!(
            diagnostics
                .finish()
                .contains(&KeyValue::new("stage.db.pool_ms", 7.))
        );
        assert!(current_key().is_none());
    }

    #[test]
    fn dropping_a_pending_phase_closes_its_span_and_restores_the_callers_context() {
        use opentelemetry::trace::TracerProvider;
        use std::future::Future;
        let _lock = crate::telemetry::tests::TELEMETRY_TEST_LOCK.lock().unwrap();
        let capture = Capture::default();
        let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
            .with_simple_exporter(capture.clone())
            .build();
        let tracer = provider.tracer("startup-cancel-test");
        let phase = captured_phase(&tracer, Stage::HistoryCapture, &Context::new());
        let diagnostics = phase
            .inner
            .as_ref()
            .unwrap()
            .0
            .get::<Diagnostics>()
            .unwrap()
            .clone();
        let sql = phase.history_sql.as_ref().unwrap().clone();
        struct PendingDb(Diagnostics, HistorySqlContext);
        impl Drop for PendingDb {
            fn drop(&mut self) {
                self.0.record_db(Stage::DbExecute, Duration::from_millis(7));
                // Mirrors the saved poll/drop SQL adapter context on cancellation.
                let _saved = self.1.enter();
                record_history_sql(Some(7), Duration::from_millis(7));
            }
        }
        let work = PendingDb(diagnostics.clone(), sql.clone());
        let mut future = Box::pin(run_stage(
            Some("cancel-phase".into()),
            Some(phase),
            async move {
                let _work = work;
                std::future::pending::<()>().await;
            },
        ));
        assert!(
            future
                .as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        assert!(current_key().is_none());
        drop(future);
        diagnostics.record_db(Stage::DbExecute, Duration::from_secs(1));
        assert!(
            diagnostics
                .finish()
                .contains(&KeyValue::new("stage.db.execute.count", 1_i64))
        );
        {
            let _late = sql.enter();
            record_history_sql(Some(7), Duration::from_secs(1));
        }
        provider.force_flush().unwrap();
        let spans = capture.0.lock().unwrap();
        assert_eq!(spans.len(), 1);
        assert!(
            spans[0]
                .attributes
                .contains(&KeyValue::new("history.sql.observed.count", 1_i64))
        );
        assert!(
            spans[0]
                .attributes
                .contains(&KeyValue::new("history.sql.observed.elapsed_ms", 7.))
        );
        assert!(
            spans[0]
                .attributes
                .contains(&KeyValue::new("stage.db.execute_ms", 7.))
        );
        assert!(
            spans[0]
                .attributes
                .contains(&KeyValue::new("stage.completion", "dropped"))
        );
        assert!(current_key().is_none());
    }
}

/// Boxes work at construction; phase timing starts on its first poll.
/// Nested stage parentage is installed per poll, so concurrent turns cannot inherit it.
pub fn scope_stage<F: std::future::Future>(
    key: Option<String>,
    name: Stage,
    future: F,
) -> impl std::future::Future<Output = F::Output> {
    staged(key, Some(name), Box::pin(future))
}

// Accept only the pointer here: carrying F through async forwarding functions
// embeds the complete, potentially large state machine in their own state.
fn staged<F: std::future::Future>(
    key: Option<String>,
    name: Option<Stage>,
    future: std::pin::Pin<Box<F>>,
) -> Staged<F> {
    Staged {
        inner: Some(Scoped {
            key,
            parent: None,
            inner: future,
        }),
        name,
        guard: None,
        initialized: false,
    }
}

struct Staged<F> {
    // Drop work before closing its phase so child DB guards can finish their
    // summaries on cancellation. Work is also released immediately on Ready.
    inner: Option<Scoped<F>>,
    name: Option<Stage>,
    guard: Option<StageGuard>,
    initialized: bool,
}

impl<F: std::future::Future> std::future::Future for Staged<F> {
    type Output = F::Output;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let this = self.get_mut();
        let inner = this
            .inner
            .as_mut()
            .expect("startup phase polled after completion");
        if !this.initialized {
            if let Some(name) = this.name.take() {
                this.guard = inner.key.as_deref().map(|key| open_stage(key, name, true));
            }
            if let Some(guard) = this.guard.as_mut() {
                guard.completion = Some(false);
            }
            inner.parent = this
                .guard
                .as_ref()
                .and_then(|g| g.inner.as_ref().map(|(cx, _, _)| cx.clone()))
                .or_else(|| {
                    shares_observation(current_key().as_deref(), inner.key.as_deref())
                        .then(Context::current)
                });
            this.initialized = true;
        }
        let result = std::future::Future::poll(std::pin::Pin::new(inner), cx);
        if result.is_ready() {
            drop(this.inner.take());
            if let Some(guard) = this.guard.as_mut() {
                guard.completion = Some(true);
            }
            drop(this.guard.take());
        }
        result
    }
}

/// Measures a phase in the current startup and installs its parent per poll.
/// Outside startup (or after first output/opt-out) this creates no observation.
pub fn scope_current_stage<F: std::future::Future>(
    name: Stage,
    future: F,
) -> impl std::future::Future<Output = F::Output> {
    staged(current_key(), Some(name), Box::pin(future))
}

/// Time a leaf operation without boxing its future or installing context
/// on each poll. Use scope_current_stage when child work needs a parent.
pub async fn time_current_stage<F: std::future::Future>(name: Stage, work: F) -> F::Output {
    let mut guard = active().then(|| current_stage(name));
    if let Some(guard) = &mut guard {
        guard.completion = Some(false);
    }
    let output = work.await;
    if let Some(guard) = &mut guard {
        guard.completion = Some(true);
    }
    output
}

/// Adds a bounded numeric work count to the current phase's span only.
pub fn record_work(work: Work, count: u64) {
    if !active() {
        return;
    }
    let Some(entry) = current_key().as_deref().and_then(get) else {
        return;
    };
    if entry.lock().is_ok_and(|o| !o.closed) {
        if let Some(diagnostics) = Context::current().get::<Diagnostics>() {
            diagnostics.record_work(work, count);
        }
    }
}

/// Synchronous CPU/filesystem preparation gets its own phase without attaching
/// an OpenTelemetry context across an await point.
pub fn stage_sync<T>(name: Stage, work: impl FnOnce() -> T) -> T {
    let key = current_key();
    let mut guard = key.as_deref().map(|key| open_stage(key, name, true));
    if let Some(guard) = guard.as_mut() {
        guard.completion = Some(false);
    }
    let parent = guard
        .as_ref()
        .and_then(|g| g.inner.as_ref().map(|(cx, _, _)| cx.clone()));
    let _parent = parent.map(|parent| parent.attach());
    let result = work();
    if let Some(guard) = guard.as_mut() {
        guard.completion = Some(true);
    }
    result
}
/// The queue marker is local monotonic time, never an RPC timestamp.
pub fn client_write(payload: &str, connection: u64) -> Option<StageGuard> {
    if !active() {
        return None;
    }
    let value: serde_json::Value = serde_json::from_str(payload).ok()?;
    let key = request_key(value.get("params")?)?;
    connection_owner(&key, connection);
    let entry = get(&key)?;
    let queued = {
        let mut o = entry.lock().ok()?;
        if !o.closed && !o.gateway {
            o.cx.span().set_attribute(KeyValue::new(
                "startup.intent_to_write_ms",
                o.start.elapsed().as_secs_f64() * 1000.,
            ));
        }
        o.queued_at.take()
    };
    if let Some(queued) = queued {
        scope_sync(Some(key.clone()), || {
            record_current_duration(Stage::ClientQueue, queued.elapsed())
        });
    }
    Some(stage(&key, Stage::ClientWrite))
}

fn configure_request(key: &str, params: &serde_json::Value) {
    if let Some(e) = get(key) {
        if let Ok(mut o) = e.lock() {
            let params = params.get("context").unwrap_or(params);
            o.model_family = model_family(params.get("model").and_then(|v| v.as_str()));
            o.reasoning = match params.pointer("/reasoning/effort").and_then(|v| v.as_str()) {
                Some("none") => "none",
                Some("minimal") => "minimal",
                Some("low") => "low",
                Some("medium") => "medium",
                Some("high") => "high",
                Some("xhigh") => "xhigh",
                Some("max") => "max",
                Some("ultra") => "ultra",
                Some(_) => "other",
                None => "default",
            };
        }
    }
}
fn model_family(model: Option<&str>) -> &'static str {
    match model {
        Some(s) if s.starts_with("gpt-") => "gpt",
        Some(s) if s.starts_with("claude-") => "claude",
        Some(s) if s.starts_with("gemini-") => "gemini",
        Some(s) if s.starts_with("o3") || s.starts_with("o4") => "o_series",
        Some(_) => "other",
        None => "default",
    }
}

/// UI observation was interrupted. Export only a bounded reason, never a caller string.
pub fn mobile_lost(key: &str, reason: &str) -> bool {
    let reason = match reason {
        "background" => "mobile_background",
        "expired" => "mobile_expired",
        "registry_full" => "mobile_registry_full",
        _ => return false,
    };
    let Some(entry) = get(key) else {
        return false;
    };
    let Ok(mut o) = entry.lock() else {
        return false;
    };
    if !o.eligible() {
        return false;
    }
    if let Some(m) = METRICS.get() {
        m.losses.add(1, &[KeyValue::new("reason", reason)]);
    }
    o.finish(Outcome::ObservationLost);
    true
}

pub fn finish_on_connection(key: &str, connection: u64, outcome: Outcome) {
    if get(key).is_some_and(|e| e.lock().is_ok_and(|o| o.connection == Some(connection))) {
        finish(key, outcome);
    }
}

/// First JS observation following native receipt. Both endpoints use the JS clock;
/// this explicitly includes publication scheduling, and is not wire-arrival time.
pub fn mobile_received(key: &str, elapsed_ms: f64, text: bool) -> bool {
    if !elapsed_ms.is_finite() || !(0.0..=900_000.).contains(&elapsed_ms) {
        return false;
    }
    let Some(entry) = get(key) else {
        return false;
    };
    let Ok(mut o) = entry.lock() else {
        return false;
    };
    if !o.eligible() || o.gateway || !o.first || (text && !o.text) {
        return false;
    }
    let mut attrs = o.attrs();
    attrs.retain(|a| !matches!(a.key.as_str(), "receive_boundary" | "start_boundary"));
    attrs.push(KeyValue::new("receive_boundary", "js_publication"));
    attrs.push(KeyValue::new("start_boundary", "js_intent"));
    if !o.mobile_received {
        o.mobile_received = true;
        if let Some(m) = METRICS.get() {
            m.first.record(elapsed_ms, &attrs);
        }
        if let Some(state) = crate::telemetry::state() {
            let cx = Context::new().with_span(build_span_with_consent(
                &state.tracer,
                SpanBuilder::from_name("client.first_output.observe")
                    .with_attributes(attrs.clone()),
                &o.cx,
            ));
            cx.span()
                .set_attribute(KeyValue::new("startup.duration_ms", elapsed_ms));
            cx.span().end();
        }
    }
    if text && !o.mobile_received_text {
        o.mobile_received_text = true;
        if let Some(m) = METRICS.get() {
            m.text.record(elapsed_ms, &attrs);
        }
    }
    true
}

/// Union of process-local intervals, clipped to startup. Nested/parallel spans
/// count once; this is coverage, not an estimate of exclusive CPU work.
fn covered_duration(total: f64, intervals: &mut [(f64, f64)]) -> f64 {
    intervals.sort_by(|a, b| a.0.total_cmp(&b.0));
    let mut covered = 0.;
    let mut until: f64 = 0.;
    for (start, end) in intervals {
        let start = start.max(0.).min(total);
        let end = end.max(start).min(total);
        covered += (end - start.max(until)).max(0.);
        until = until.max(end);
    }
    covered
}
#[cfg(test)]
mod coverage_tests {
    #[test]
    fn overlapping_nested_and_out_of_bounds_intervals_count_once() {
        assert_eq!(
            super::covered_duration(
                100.,
                &mut [(10., 40.), (20., 30.), (35., 60.), (90., 150.), (-10., 5.)]
            ),
            65.
        );
        assert_eq!(super::covered_duration(100., &mut []), 0.);
        assert_eq!(
            super::covered_duration(100., &mut [(0., 200.), (1., 99.)]),
            100.
        );
    }
}

pub fn outgoing_key(serialized: &str) -> Option<String> {
    if !active() {
        return None;
    }
    let v: serde_json::Value = serde_json::from_str(serialized).ok()?;
    let params = v.get("params")?;
    notification_output(v.get("method")?.as_str()?, params)?;
    request_key(params)
}
pub fn queued_on_connection(key: &str, connection: u64) {
    if let Some(entry) = get(key) {
        if let Ok(mut o) = entry.lock() {
            if !o.closed && o.connection == Some(connection) {
                o.outbound_at.get_or_insert_with(Instant::now);
            }
        }
    }
}
pub fn socket_write_started(key: &str, connection: u64) {
    let queued = get(key).and_then(|e| {
        let mut o = e.lock().ok()?;
        if o.closed || o.connection != Some(connection) {
            return None;
        }
        o.outbound_at.take()
    });
    if let Some(queued) = queued {
        scope_sync(Some(key.to_owned()), || {
            record_current_duration(Stage::OutboundQueue, queued.elapsed())
        });
    }
}

fn observation_context(key: &str) -> Option<Context> {
    Some(get(key)?.lock().ok()?.cx.clone())
}

#[cfg(test)]
mod parent_context_tests {
    use super::*;
    #[test]
    fn switching_turns_cannot_inherit_another_turns_otel_parent() {
        use std::future::Future;
        let outer = WireContext {
            version: 1,
            traceparent: "00-12345678901234567890123456789012-1234567890123456-01".into(),
            input: Input::Text,
            runtime: Runtime::Native,
            platform: Platform::Desktop,
        }
        .parent()
        .unwrap();
        let id = outer.span().span_context().trace_id();
        let _outer = outer.attach();
        let mut future = Box::pin(scope(Some("unregistered-other-turn".into()), async {
            assert!(!Context::current().span().span_context().is_valid());
        }));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(future.as_mut().poll(&mut cx).is_ready());
        assert_eq!(Context::current().span().span_context().trace_id(), id);
    }
}

pub fn client_preparing(key: &str) {
    let elapsed = get(key).and_then(|e| {
        let mut o = e.lock().ok()?;
        if o.prepared || o.closed {
            return None;
        }
        o.prepared = true;
        Some(o.start.elapsed())
    });
    if let Some(elapsed) = elapsed {
        scope_sync(Some(key.to_owned()), || {
            record_current_duration(Stage::ClientWorkerWait, elapsed)
        });
    }
}
/// First state application follows receipt, so it is a linked child of the
/// already finished startup. Later deltas do not produce per-token spans.
pub fn client_apply(key: &str) -> Option<StageGuard> {
    let entry = get(key)?;
    let mut o = entry.lock().ok()?;
    if !o.eligible() || o.gateway || !o.first || o.applied {
        return None;
    }
    o.applied = true;
    let elapsed = o.output_at?.elapsed();
    let state = crate::telemetry::state()?;
    let mut attrs = o.attrs();
    attrs.push(KeyValue::new("stage", Stage::ClientEventQueue.name()));
    if let Some(m) = METRICS.get() {
        m.stage.record(elapsed.as_secs_f64() * 1000., &attrs);
    }
    let end = std::time::SystemTime::now();
    let mut span = build_span_with_consent(
        &state.tracer,
        SpanBuilder::from_name(Stage::ClientEventQueue.name())
            .with_start_time(end.checked_sub(elapsed).unwrap_or(end))
            .with_attributes(attrs),
        &o.cx,
    );
    use opentelemetry::trace::Span as _;
    span.end_with_timestamp(end);
    let mut attrs = o.attrs();
    attrs.push(KeyValue::new("stage", Stage::ClientApply.name()));
    let span = build_span_with_consent(
        &state.tracer,
        SpanBuilder::from_name(Stage::ClientApply.name()).with_attributes(attrs.clone()),
        &o.cx,
    );
    Some(StageGuard {
        inner: Some((Context::new().with_span(span), Instant::now(), attrs)),
        coverage: None,
        consent_epoch: o.consent_epoch,
        db: None,
        history_sql: None,
        completion: None,
    })
}

pub(crate) const CONSENT_EPOCH_ATTRIBUTE: &str = "_pioneer.startup.consent_epoch";
#[derive(Clone)]
struct StartupEpoch(u64);
fn build_span_with_consent(
    tracer: &opentelemetry_sdk::trace::SdkTracer,
    mut builder: SpanBuilder,
    parent: &Context,
) -> opentelemetry_sdk::trace::Span {
    builder
        .attributes
        .get_or_insert_with(Vec::new)
        .push(KeyValue::new(
            CONSENT_EPOCH_ATTRIBUTE,
            parent
                .get::<StartupEpoch>()
                .map_or_else(|| crate::telemetry_consent_snapshot().1, |v| v.0) as i64,
        ));
    tracer.build_with_context(builder, parent)
}
/// Runs with the exporter gate closed. Late child spans are fenced by epoch in
/// the exporter; stage metrics are independently fenced in StageGuard::drop.
pub(crate) fn discard_on_opt_out() {
    let entries: Vec<_> = registry()
        .lock()
        .map(|mut m| m.drain().map(|(_, e)| e).collect())
        .unwrap_or_default();
    for entry in entries {
        if let Ok(mut o) = entry.lock() {
            o.finish(Outcome::ObservationLost);
        }
    }
}

/// JS measures the synchronous bridge call on its own clock. Keep it as a
/// duration/event; no cross-clock wall-time interval is manufactured.
pub fn mobile_bridge(key: &str, elapsed_ms: f64) -> bool {
    if !elapsed_ms.is_finite() || !(0.0..=900_000.).contains(&elapsed_ms) {
        return false;
    }
    let Some(entry) = get(key) else {
        return false;
    };
    let Ok(o) = entry.lock() else {
        return false;
    };
    if !o.eligible() || o.gateway || o.closed {
        return false;
    }
    let mut attrs = o.attrs();
    attrs.retain(|a| !matches!(a.key.as_str(), "receive_boundary" | "start_boundary"));
    attrs.push(KeyValue::new("start_boundary", "js_intent"));
    attrs.push(KeyValue::new("receive_boundary", "js_bridge_return"));
    attrs.push(KeyValue::new("stage", Stage::ClientBridge.name()));
    if let Some(m) = METRICS.get() {
        m.stage.record(elapsed_ms, &attrs);
    }
    attrs.push(KeyValue::new("stage.duration_ms", elapsed_ms));
    o.cx.span().add_event("client.bridge.call", attrs);
    true
}
