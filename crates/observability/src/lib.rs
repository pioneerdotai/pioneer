//! Shared Sentry, tracing, and consent-gated OpenTelemetry setup for Pioneer runtime binaries.
//!
//! `PIONEER_SENTRY_DSN` is used by non-desktop binaries. `PIONEER_DESKTOP_SENTRY_DSN`
//! is used by the desktop app. Sentry reads these settings from a local `.env`
//! without exporting them into the process. Runtime environment variables take
//! precedence over `.env` and build-time values. Sentry is initialized only when
//! `PIONEER_SENTRY_ENVIRONMENT` is exactly `production`.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};

use sentry::integrations::tracing::{BreadcrumbLayer, ErrorLayer, SpanLayer};
use sentry::{ClientInitGuard, ClientOptions};
use tracing::field::{Field, Visit};
use tracing_subscriber::Layer as _;
use tracing_subscriber::filter::{LevelFilter, Targets, filter_fn};
use tracing_subscriber::layer::Context as TracingContext;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::util::SubscriberInitExt;

pub use telemetry::stop_local_observers;
pub mod app_startup;
pub mod closing;
mod database_workload;
mod desktop_gateway;
pub mod diagnostics;
pub mod identity;
pub mod live;
mod metrics;
pub mod opening;
mod operations;
mod patch_telemetry;
mod performance;
pub mod pool_context;
pub mod portable_payload;
#[cfg(feature = "qualification-diagnostics")]
mod qualification_diagnostics;
pub mod query_cpu;
pub mod queues;
pub mod resources;
pub mod runtime;
pub mod scenario;
mod startup;
pub mod symbols;
mod telemetry;
pub mod tool_call;
pub mod turn_startup;
pub mod updates;
pub mod work;

pub use database_workload::{
    DatabaseOperationSite, DatabaseQueryKind, DatabaseWorkload, DatabaseWorkloadContext,
    DatabaseWorkloadOutcome, DatabaseWorkloadTrace,
};
pub use desktop_gateway::{DesktopGatewayLifecycleOperation, DesktopGatewayLifecycleTrace};
pub use metrics::{
    DatabaseAdmissionMetric, DatabaseOperation, DatabaseOperationMetric, DatabaseOperationSeries,
    DatabasePoolSnapshot, DatabaseReadAdmissionMetric, DatabaseReadMetric, DatabaseRole,
    NativeLifecycleDepthKind, NativeLifecycleEventMetric, NativeLifecycleOutcome,
    NativeLifecycleStage, NativeProviderClass, NativeReadinessComponent, NativeReadinessState,
    PatchOperationMetric, record_database_admission, record_database_admission_for_consent,
    record_database_operation, record_database_read, record_database_read_admission,
    record_database_read_admission_for_consent, record_database_read_for_consent,
    record_gateway_active_connections, record_gateway_database_size_bytes,
    record_native_lifecycle_depth, record_native_lifecycle_event,
    record_native_readiness_component, record_patch_mutation_fallback, record_patch_operation,
    register_database_pool_observer,
};
pub use operations::{
    GatewayCliRuntimeKind, GatewayOperation, GatewayOperationItemKind, GatewayOperationStage,
    GatewayOperationStageGuard, GatewayOperationTrace, GatewayOperationVariant,
    GatewayProviderReadinessState, GatewayProviderType, GatewayProviderWarmupScope,
    GatewayProviderWarmupStage, GatewayProviderWarmupStageGuard, GatewayProviderWarmupTrace,
};
pub use patch_telemetry::{PatchTelemetrySnapshot, register_patch_telemetry_snapshot_provider};
pub use performance::{
    DesktopCodeHighlightCacheStatus, DesktopCodeHighlightFallbackReason,
    DesktopCodeHighlightMetric, DesktopCodeHighlightOutcome, DesktopCodeHighlightTheme,
    DesktopTimelineCacheStatus, DesktopTimelineContentKind, DesktopTimelineOutcome,
    DesktopTimelineStage, DesktopTimelineStageMetric, GatewayMarkdownMessageMetric,
    GatewayMarkdownMessageOutcome, GatewayMarkdownOutcome, GatewayMarkdownStage,
    GatewayMarkdownStageMetric, GatewayMarkdownStreamKind, record_desktop_code_highlight,
    record_desktop_timeline_stage, record_gateway_markdown_message, record_gateway_markdown_stage,
};
#[cfg(feature = "qualification-diagnostics")]
pub use qualification_diagnostics::*;
pub use startup::{
    DesktopGatewayConnectFailureClass, DesktopPostUpdateContext, DesktopPostUpdateStage,
    DesktopPostUpdateStageGuard, DesktopStartupOutcome, DesktopStartupStage,
    DesktopStartupStageGuard, DesktopStartupTrace, GatewayStartupStage, GatewayStartupStageGuard,
    GatewayStartupTrace, MobileStartupOutcome, MobileStartupReport, MobileStartupStage,
    MobileStartupStageTiming, record_mobile_startup, record_mobile_thread_open,
    record_mobile_thread_open_detailed,
};
pub use telemetry::{
    OtlpTelemetryConfig, TelemetryTarget, force_flush_observability, init_otlp_observability,
    init_otlp_observability_for, schedule_observability_flush, shutdown_observability,
};

/// Compiles a diagnostic call out at its consumer unless that consumer's
/// explicit qualification feature is enabled. Arguments are not evaluated in
/// ordinary builds.
#[macro_export]
macro_rules! record_qualification_diagnostic {
    ($function:ident($($argument:expr),* $(,)?)) => {
        #[cfg(feature = "qualification-diagnostics")]
        {
            $crate::$function($($argument),*);
        }
    };
}

#[cfg(all(test, not(feature = "qualification-diagnostics")))]
mod qualification_diagnostics_disabled_tests {
    #[test]
    fn diagnostic_macro_does_not_evaluate_arguments_when_disabled() {
        let evaluated = std::cell::Cell::new(false);
        crate::record_qualification_diagnostic!(unavailable_diagnostic_recorder({
            evaluated.set(true);
        }));
        assert!(!evaluated.get());
    }
}

/// DSN for non-desktop runtime binaries.
pub const SENTRY_DSN_ENV: &str = "PIONEER_SENTRY_DSN";
/// DSN for the desktop app.
pub const DESKTOP_SENTRY_DSN_ENV: &str = "PIONEER_DESKTOP_SENTRY_DSN";
/// Optional Sentry environment value shared by all targets.
pub const SENTRY_ENVIRONMENT_ENV: &str = "PIONEER_SENTRY_ENVIRONMENT";

const BUILD_SENTRY_DSN: Option<&str> = option_env!("PIONEER_SENTRY_DSN");
const BUILD_DESKTOP_SENTRY_DSN: Option<&str> = option_env!("PIONEER_DESKTOP_SENTRY_DSN");
const BUILD_SENTRY_ENVIRONMENT: Option<&str> = option_env!("PIONEER_SENTRY_ENVIRONMENT");
const PRODUCTION_SENTRY_ENVIRONMENT: &str = "production";

static LOCAL_SENTRY_VALUES: OnceLock<BTreeMap<String, String>> = OnceLock::new();
// Runtime binaries participate by default. The gateway explicitly closes this
// gate before Sentry initialization and reopens it only after loading consent.
// One atomic value keeps consent and its generation consistent. Bit zero is
// the current gate; upper bits change on every actual opt-in/opt-out
// transition so a long-running operation cannot be exported after consent was
// revoked and later re-enabled.
static TELEMETRY_CONSENT: AtomicU64 = AtomicU64::new(1);
static TELEMETRY_CONSENT_TRANSITION: Mutex<TelemetryConsentTransition> =
    Mutex::new(TelemetryConsentTransition {
        desired_enabled: true,
        revision: 0,
        enable_worker_running: false,
    });

#[derive(Debug)]
struct TelemetryConsentTransition {
    desired_enabled: bool,
    revision: u64,
    enable_worker_running: bool,
}

#[derive(Clone, Copy, Debug)]
pub enum SentryTarget {
    Shared,
    Desktop,
}

impl SentryTarget {
    fn dsn_env(self) -> &'static str {
        match self {
            Self::Shared => SENTRY_DSN_ENV,
            Self::Desktop => DESKTOP_SENTRY_DSN_ENV,
        }
    }

    fn build_dsn(self) -> Option<&'static str> {
        match self {
            Self::Shared => BUILD_SENTRY_DSN,
            Self::Desktop => BUILD_DESKTOP_SENTRY_DSN,
        }
    }

    fn tag(self) -> &'static str {
        match self {
            Self::Shared => "shared",
            Self::Desktop => "desktop",
        }
    }
}

#[must_use]
pub fn init_sentry(target: SentryTarget) -> Option<ClientInitGuard> {
    let environment = configured_value(SENTRY_ENVIRONMENT_ENV, BUILD_SENTRY_ENVIRONMENT);
    if !sentry_enabled_for_environment(environment.as_deref()) {
        return None;
    }

    let dsn = configured_value(target.dsn_env(), target.build_dsn())?;
    let dsn = dsn.parse::<sentry::types::Dsn>().ok()?;

    let mut options = ClientOptions::new()
        .release(format!("pioneer@{}", env!("CARGO_PKG_VERSION")))
        .before_send(|event| telemetry_enabled().then_some(event));
    if let Some(environment) = environment {
        options = options.environment(Cow::Owned(environment));
    }
    let guard = sentry::init((dsn, options));

    sentry::configure_scope(|scope| {
        scope.set_tag("pioneer.target", target.tag());
    });

    Some(guard)
}

fn sentry_enabled_for_environment(environment: Option<&str>) -> bool {
    environment == Some(PRODUCTION_SENTRY_ENVIRONMENT)
}

pub fn init_tracing(sentry_enabled: bool) {
    init_tracing_with_writer(sentry_enabled, std::io::stdout);
}

/// Initializes tracing while reserving stdout for a machine-readable protocol.
pub fn init_tracing_to_stderr(sentry_enabled: bool) {
    init_tracing_with_writer(sentry_enabled, std::io::stderr);
}

fn init_tracing_with_writer<W>(sentry_enabled: bool, make_writer: W)
where
    W: for<'writer> tracing_subscriber::fmt::MakeWriter<'writer> + Send + Sync + 'static,
{
    let filter = Targets::new()
        .with_default(LevelFilter::INFO)
        .with_target("rmcp::service", LevelFilter::WARN)
        .with_target(query_cpu::TARGET, LevelFilter::OFF);
    // The OTLP crate deliberately keeps the concrete reqwest failure at DEBUG
    // and returns a redacted `network error` to the SDK. Send only that target
    // through the Sentry mapper so the first outage event has a useful DNS,
    // TLS, connect, or timeout breadcrumb. The formatter remains at INFO.
    let sentry_filter = filter
        .clone()
        .with_target("opentelemetry-otlp", LevelFilter::DEBUG);

    let format_layer = tracing_subscriber::fmt::layer()
        .with_writer(make_writer)
        .with_target(false)
        .without_time()
        .with_filter(filter.clone());
    // This filter is deliberately dynamic. Telemetry consent can change while
    // the process is running, and disabled telemetry must not pay the cost of
    // creating one attribution span and visiting one SQLx event per query.
    let database_metrics_filter = filter_fn(|metadata| {
        database_metrics_target_enabled(metadata.target(), telemetry_enabled())
    });
    let subscriber = tracing_subscriber::registry()
        .with(query_cpu::QueryCpuLayer.with_filter(filter_fn(|metadata| {
            metadata.is_span() && query_cpu::target_enabled(metadata.target())
        })))
        .with(metrics::DatabasePoolAcquireMetricsLayer.with_filter(database_metrics_filter))
        .with(format_layer);

    if sentry_enabled {
        let _ = subscriber
            .with(sentry_tracing_layer().with_filter(sentry_filter))
            .try_init();
    } else {
        let _ = subscriber.try_init();
    }
}

fn database_metrics_target_enabled(target: &str, consent_enabled: bool) -> bool {
    consent_enabled && target == "sqlx::pool::acquire"
}

pub fn capture_anyhow(error: &anyhow::Error) {
    if telemetry_enabled() {
        sentry::integrations::anyhow::capture_anyhow(error);
    }
}

pub fn set_telemetry_enabled(enabled: bool) {
    let mut transition = TELEMETRY_CONSENT_TRANSITION
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);

    if transition.desired_enabled != enabled {
        transition.desired_enabled = enabled;
        transition.revision = transition.revision.wrapping_add(1);
    }

    if !enabled {
        set_telemetry_gate(false);
        return;
    }

    if telemetry_enabled() {
        return;
    }

    // During process startup no SDK buffers exist yet, so consent can be
    // applied synchronously without delaying initialization. At runtime the
    // old buffers must be drained while the exporter gate is still closed;
    // do that in one coalesced worker so a settings UI or Gateway request is
    // never blocked by an exporter timeout.
    if telemetry::state().is_none() {
        set_telemetry_gate(true);
        return;
    }

    if transition.enable_worker_running {
        return;
    }
    transition.enable_worker_running = true;
    drop(transition);

    if let Err(error) = std::thread::Builder::new()
        .name("pioneer-telemetry-consent".to_owned())
        .spawn(enable_telemetry_after_buffer_discard)
    {
        let mut transition = TELEMETRY_CONSENT_TRANSITION
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        transition.enable_worker_running = false;
        tracing::error!(
            error = %error,
            "telemetry remains disabled because the consent transition worker could not start"
        );
    }
}

fn enable_telemetry_after_buffer_discard() {
    loop {
        let revision = {
            let mut transition = TELEMETRY_CONSENT_TRANSITION
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !transition.desired_enabled {
                transition.enable_worker_running = false;
                return;
            }
            transition.revision
        };

        // Metrics and spans recorded before an opt-out can still be buffered
        // by the SDK. Drain them through the closed exporter gate before
        // reopening consent; otherwise a quick off -> on transition could
        // export data that predates the new opt-in.
        let flush_result = telemetry::force_flush_observability();

        let mut transition = TELEMETRY_CONSENT_TRANSITION
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !transition.desired_enabled {
            transition.enable_worker_running = false;
            return;
        }
        if transition.revision != revision {
            // Consent changed while buffers were being discarded. Keep the
            // gate closed and flush once more for the latest opt-in request.
            continue;
        }
        if let Err(error) = flush_result {
            transition.enable_worker_running = false;
            drop(transition);
            tracing::error!(
                error = %format!("{error:#}"),
                "telemetry remains disabled because buffered signals could not be discarded"
            );
            return;
        }

        set_telemetry_gate(true);
        transition.enable_worker_running = false;
        return;
    }
}

fn set_telemetry_gate(enabled: bool) {
    let current = TELEMETRY_CONSENT.load(Ordering::Acquire);
    if current & 1 == u64::from(enabled) {
        return;
    }
    let generation = (current >> 1).wrapping_add(1);
    let next = (generation << 1) | u64::from(enabled);
    TELEMETRY_CONSENT.store(next, Ordering::Release);
    if !enabled {
        query_cpu::close_on_opt_out();
        turn_startup::discard_on_opt_out();
        resources::discard(generation);
        live::discard(generation);
        runtime::discard();
    }
}

pub fn telemetry_enabled() -> bool {
    TELEMETRY_CONSENT.load(Ordering::Acquire) & 1 == 1
}

/// Atomic recording gate and generation for native owner snapshots. Consumers
/// must fence this same generation at mutation/delivery; observing it is not a
/// lock or authorization to transmit after a later consent change.
pub fn telemetry_consent_snapshot() -> (bool, u64) {
    let state = TELEMETRY_CONSENT.load(Ordering::Acquire);
    (state & 1 == 1, state >> 1)
}

pub(crate) fn telemetry_sample_allowed(started_generation: Option<u64>) -> bool {
    let (enabled, current_generation) = telemetry_consent_snapshot();
    telemetry_sample_allowed_for_state(started_generation, enabled, current_generation)
}

fn telemetry_sample_allowed_for_state(
    started_generation: Option<u64>,
    enabled: bool,
    current_generation: u64,
) -> bool {
    enabled && started_generation == Some(current_generation)
}

fn read_local_sentry_values() -> BTreeMap<String, String> {
    let mut values = BTreeMap::new();
    match dotenvy::dotenv_iter() {
        Ok(entries) => {
            for entry in entries {
                let Ok((key, value)) = entry else {
                    eprintln!("failed to load Sentry configuration from .env");
                    break;
                };
                if matches!(
                    key.as_str(),
                    SENTRY_DSN_ENV | DESKTOP_SENTRY_DSN_ENV | SENTRY_ENVIRONMENT_ENV
                ) {
                    values.entry(key).or_insert(value);
                }
            }
        }
        Err(error) if error.not_found() => {}
        Err(_) => eprintln!("failed to load Sentry configuration from .env"),
    }
    values
}

/// Sentry spans and routed error/breadcrumb events, also usable for local capture.
#[doc(hidden)]
pub fn sentry_tracing_layer<S>() -> impl tracing_subscriber::Layer<S>
where
    S: tracing::Subscriber + for<'span> tracing_subscriber::registry::LookupSpan<'span>,
{
    SpanLayer::new()
        .with_filter(filter_fn(|metadata| {
            metadata.is_span()
                && matches!(
                    *metadata.level(),
                    tracing::Level::ERROR | tracing::Level::WARN | tracing::Level::INFO
                )
        }))
        .and_then(SentryEventLayer)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SentryEventKind {
    Ignore,
    Breadcrumb,
    Error,
}

struct SentryEventLayer;

impl<S> tracing_subscriber::Layer<S> for SentryEventLayer
where
    S: tracing::Subscriber + for<'span> LookupSpan<'span>,
{
    fn on_event(&self, event: &tracing::Event<'_>, cx: TracingContext<'_, S>) {
        if !telemetry_enabled() {
            return;
        }
        let fields = tracing_event_fields(event);
        match sentry_event_kind(event, &fields) {
            SentryEventKind::Ignore => {}
            SentryEventKind::Breadcrumb => BreadcrumbLayer::new().on_event(event, cx),
            SentryEventKind::Error => {
                if effective_event_target(event.metadata().target(), fields.log_target.as_deref())
                    == "pioneer::memory_post_turn_extractor"
                    && let Some(root_error_code) = fields.root_error_code
                {
                    // Keep grouping local to this error; do not modify the shared scope.
                    sentry::with_scope(
                        |scope| {
                            scope.add_event_processor(move |mut event| {
                                event.fingerprint = vec![
                                    Cow::Borrowed("memory-post-turn-extractor"),
                                    Cow::Owned(root_error_code.clone()),
                                ]
                                .into();
                                Some(event)
                            });
                        },
                        || ErrorLayer::new().on_event(event, cx),
                    );
                } else {
                    ErrorLayer::new().on_event(event, cx);
                }
            }
        }
    }
}

fn sentry_event_kind(event: &tracing::Event<'_>, fields: &EventFieldVisitor) -> SentryEventKind {
    if !telemetry_enabled() {
        return SentryEventKind::Ignore;
    }
    if should_ignore_otlp_internal_event(
        event.metadata().level(),
        event.metadata().target(),
        fields.name.as_deref(),
    ) {
        return SentryEventKind::Ignore;
    }
    if should_keep_otlp_network_diagnostic(
        event.metadata().level(),
        event.metadata().target(),
        fields.name.as_deref(),
    ) {
        return SentryEventKind::Breadcrumb;
    }
    if should_demote_rmcp_transport_worker_failure(
        event.metadata().level(),
        event.metadata().target(),
        fields.message.as_deref(),
    ) || should_demote_rmcp_common_stream_request_failure(
        event.metadata().level(),
        event.metadata().target(),
        fields.message.as_deref(),
    ) || should_demote_tantivy_reader_commit_reload_not_found(
        event.metadata().level(),
        event.metadata().target(),
        fields.log_target.as_deref(),
        fields.message.as_deref(),
    ) || should_demote_gpui_asset_cache_http_not_found(
        event.metadata().level(),
        event.metadata().target(),
        fields.log_target.as_deref(),
        fields.message.as_deref(),
    ) || should_demote_gpui_closed_window_activation_event(
        event.metadata().level(),
        event.metadata().target(),
        fields.log_target.as_deref(),
        fields.log_file.as_deref(),
        fields.log_line,
        fields.message.as_deref(),
    ) || should_demote_gpui_closed_window_teardown_error(
        event.metadata().level(),
        event.metadata().target(),
        fields.log_target.as_deref(),
        fields.log_file.as_deref(),
        fields.log_line,
        fields.message.as_deref(),
    ) || should_demote_rathole_client_control_channel_retry(
        event.metadata().level(),
        event.metadata().target(),
        fields.log_target.as_deref(),
        fields.message.as_deref(),
    ) {
        return SentryEventKind::Breadcrumb;
    }

    sentry_event_filter(event.metadata().level())
}

fn sentry_event_filter(level: &tracing::Level) -> SentryEventKind {
    match *level {
        tracing::Level::ERROR => SentryEventKind::Error,
        tracing::Level::TRACE => SentryEventKind::Ignore,
        _ => SentryEventKind::Breadcrumb,
    }
}

fn effective_event_target<'a>(target: &'a str, log_target: Option<&'a str>) -> &'a str {
    log_target.unwrap_or(target)
}

fn should_ignore_otlp_internal_event(
    level: &tracing::Level,
    target: &str,
    name: Option<&str>,
) -> bool {
    (*level == tracing::Level::ERROR
        && target == "opentelemetry_sdk"
        && name == Some("BatchSpanProcessor.ExportError"))
        || (*level == tracing::Level::DEBUG
            && target == "opentelemetry-otlp"
            && name != Some("HttpClient.NetworkError"))
}

fn should_keep_otlp_network_diagnostic(
    level: &tracing::Level,
    target: &str,
    name: Option<&str>,
) -> bool {
    *level == tracing::Level::DEBUG
        && target == "opentelemetry-otlp"
        && name == Some("HttpClient.NetworkError")
}

fn should_demote_rmcp_transport_worker_failure(
    level: &tracing::Level,
    target: &str,
    message: Option<&str>,
) -> bool {
    *level == tracing::Level::ERROR
        && target == "rmcp::transport::worker"
        && message.is_some_and(|message| {
            is_rmcp_streamable_http_initialize_response_failure(message)
                || is_rmcp_streamable_http_auth_rejection(message)
                || is_rmcp_streamable_http_transport_connect_failure(message)
                || is_rmcp_streamable_http_initialized_notification_send_failure(message)
        })
}

// rmcp 3.5.0 reports this common GET/SSE opening failure from a task with
// request_id=None. Its worker then warns and continues; retain the diagnostic
// as a breadcrumb without changing the SDK's local ERROR or transport behavior.
fn should_demote_rmcp_common_stream_request_failure(
    level: &tracing::Level,
    target: &str,
    message: Option<&str>,
) -> bool {
    const PREFIX: &str = "fail to get common stream: Client error: error sending request for url (";
    *level == tracing::Level::ERROR
        && target == "rmcp::transport::streamable_http_client"
        && message.is_some_and(|message| {
            message
                .strip_prefix(PREFIX)
                .and_then(|rest| rest.strip_suffix(')'))
                .is_some_and(|address| {
                    !address.is_empty()
                        && !address
                            .chars()
                            .any(|c| c.is_whitespace() || matches!(c, '(' | ')'))
                })
        })
}

fn should_demote_tantivy_reader_commit_reload_not_found(
    level: &tracing::Level,
    target: &str,
    log_target: Option<&str>,
    message: Option<&str>,
) -> bool {
    *level == tracing::Level::ERROR
        && effective_event_target(target, log_target) == "tantivy::reader"
        && message.is_some_and(is_tantivy_reader_commit_reload_not_found)
}

fn should_demote_gpui_asset_cache_http_not_found(
    level: &tracing::Level,
    target: &str,
    log_target: Option<&str>,
    message: Option<&str>,
) -> bool {
    *level == tracing::Level::ERROR
        && effective_event_target(target, log_target) == "gpui::asset_cache"
        && message.is_some_and(is_gpui_asset_cache_http_not_found)
}

fn should_demote_gpui_closed_window_activation_event(
    level: &tracing::Level,
    target: &str,
    log_target: Option<&str>,
    log_file: Option<&str>,
    log_line: Option<u64>,
    message: Option<&str>,
) -> bool {
    *level == tracing::Level::ERROR
        && target == "log"
        && log_target.is_none_or(str::is_empty)
        && log_file.is_some_and(|file| {
            file.ends_with("gpui-pre-0.3.5/src/window.rs")
                || file.ends_with(r"gpui-pre-0.3.5\src\window.rs")
        })
        && log_line == Some(1899)
        && message == Some("window not found")
}

fn should_demote_gpui_closed_window_teardown_error(
    level: &tracing::Level,
    target: &str,
    log_target: Option<&str>,
    log_file: Option<&str>,
    log_line: Option<u64>,
    message: Option<&str>,
) -> bool {
    *level == tracing::Level::ERROR
        && target == "log"
        && log_target == Some("gpui_windows::window")
        && log_file.is_some_and(|file| {
            file.ends_with("gpui-pre-windows-0.3.5/src/window.rs")
                || file.ends_with(r"gpui-pre-windows-0.3.5\src\window.rs")
        })
        && matches!(
            (log_line, message),
            (Some(618), Some("Invalid window handle (0x80040102)"))
                | (Some(619), Some("Invalid window handle. (0x80070578)"))
        )
}

fn should_demote_rathole_client_control_channel_retry(
    level: &tracing::Level,
    target: &str,
    log_target: Option<&str>,
    message: Option<&str>,
) -> bool {
    *level == tracing::Level::ERROR
        && effective_event_target(target, log_target) == "rathole::client"
        && message.is_some_and(is_rathole_client_control_channel_retry)
}

fn is_rathole_client_control_channel_retry(message: &str) -> bool {
    message.starts_with("Failed to run the control channel:")
        && message.contains(". Retry in ")
        && !message.contains("Incorrect token")
        && !message.contains("Authentication failed")
        && !message.contains("Service not exist")
        && !message.contains("Service does not exist")
}

fn is_gpui_asset_cache_http_not_found(message: &str) -> bool {
    const PREFIX: &str = "Failed to load asset: unexpected http status for ";
    let Some(rest) = message.strip_prefix(PREFIX) else {
        return false;
    };
    let Some((uri, _)) = rest.split_once(": 404 Not Found") else {
        return false;
    };

    uri.starts_with("http://") || uri.starts_with("https://")
}

fn is_tantivy_reader_commit_reload_not_found(message: &str) -> bool {
    is_tantivy_reader_commit_reload_error(message)
        && (is_tantivy_reader_commit_reload_lock_not_found(message)
            || is_tantivy_reader_commit_reload_meta_json_missing(message))
}

fn is_tantivy_reader_commit_reload_error(message: &str) -> bool {
    message.contains("Error while loading searcher after commit was detected.")
}

fn is_tantivy_reader_commit_reload_lock_not_found(message: &str) -> bool {
    message.contains("LockFailure")
        && message.contains("kind: NotFound")
        && message.contains("No such file or directory")
}

fn is_tantivy_reader_commit_reload_meta_json_missing(message: &str) -> bool {
    message.contains("OpenReadError")
        && message.contains("FileDoesNotExist")
        && message.contains("meta.json")
}

fn is_rmcp_streamable_http_initialize_response_failure(message: &str) -> bool {
    message.contains("worker quit with fatal: unexpected server response")
        && message.contains("expect initialized, accepted")
        && message.contains("process initialize response")
}

fn is_rmcp_streamable_http_auth_rejection(message: &str) -> bool {
    message.contains("worker quit with fatal: Transport channel closed")
        && (message.contains("UnexpectedServerResponse(\"HTTP 401")
            || message.contains("UnexpectedServerResponse(\"HTTP 403")
            || message.contains("AuthRequired")
            || message.contains("InsufficientScope"))
}

fn is_rmcp_streamable_http_transport_connect_failure(message: &str) -> bool {
    message.contains("worker quit with fatal: Transport channel closed")
        && message.contains("reqwest::Error")
        && message.contains("kind: Request")
        && message.contains("hyper_util::client::legacy::Error(Connect")
}

fn is_rmcp_streamable_http_initialized_notification_send_failure(message: &str) -> bool {
    message.contains("worker quit with fatal: Client error:")
        && message.contains("error sending request for url (")
        && message.contains("), when send initialized notification")
}

fn tracing_event_fields(event: &tracing::Event<'_>) -> EventFieldVisitor {
    let mut visitor = EventFieldVisitor::default();
    event.record(&mut visitor);
    visitor
}

#[derive(Default)]
struct EventFieldVisitor {
    message: Option<String>,
    log_target: Option<String>,
    log_file: Option<String>,
    log_line: Option<u64>,
    name: Option<String>,
    root_error_code: Option<String>,
}

impl Visit for EventFieldVisitor {
    fn record_str(&mut self, field: &Field, value: &str) {
        match field.name() {
            "message" => self.message = Some(value.to_owned()),
            "log.target" => self.log_target = Some(value.to_owned()),
            "log.file" => self.log_file = Some(value.to_owned()),
            "name" => self.name = Some(value.to_owned()),
            "root_error_code" => self.root_error_code = Some(value.to_owned()),
            _ => {}
        }
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        if field.name() == "log.line" {
            self.log_line = Some(value);
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        match field.name() {
            "message" => self.message = Some(format!("{value:?}")),
            "log.target" => {
                self.log_target = Some(format!("{value:?}").trim_matches('"').to_owned())
            }
            "log.file" => self.log_file = Some(format!("{value:?}").trim_matches('"').to_owned()),
            "name" => self.name = Some(format!("{value:?}").trim_matches('"').to_owned()),
            "root_error_code" => {
                self.root_error_code = Some(format!("{value:?}").trim_matches('"').to_owned())
            }
            _ => {}
        }
    }
}

fn configured_value(env_name: &str, build_value: Option<&str>) -> Option<String> {
    let runtime_value = match std::env::var(env_name) {
        Ok(value) => non_empty(&value).map(str::to_owned),
        Err(std::env::VarError::NotPresent) => LOCAL_SENTRY_VALUES
            .get_or_init(read_local_sentry_values)
            .get(env_name)
            .and_then(|value| non_empty(value))
            .map(str::to_owned),
        Err(std::env::VarError::NotUnicode(_)) => None,
    };
    runtime_value.or_else(|| build_value.and_then(non_empty).map(str::to_owned))
}

fn non_empty(value: &str) -> Option<&str> {
    let trimmed = value.trim();
    (!trimmed.is_empty()).then_some(trimmed)
}

#[cfg(test)]
mod tests {
    use super::SentryEventKind;
    use super::{
        database_metrics_target_enabled, sentry_enabled_for_environment, sentry_event_filter,
        should_demote_gpui_asset_cache_http_not_found,
        should_demote_gpui_closed_window_activation_event,
        should_demote_gpui_closed_window_teardown_error,
        should_demote_rathole_client_control_channel_retry,
        should_demote_rmcp_common_stream_request_failure,
        should_demote_rmcp_transport_worker_failure,
        should_demote_tantivy_reader_commit_reload_not_found, should_ignore_otlp_internal_event,
        should_keep_otlp_network_diagnostic,
    };
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tracing::{Event, Subscriber};
    use tracing_subscriber::filter::{LevelFilter, Targets};
    use tracing_subscriber::layer::{Context as TracingContext, Layer, SubscriberExt};

    struct CountingLayer(Arc<AtomicUsize>);

    #[test]
    fn sentry_is_enabled_only_for_production() {
        assert!(sentry_enabled_for_environment(Some("production")));
        assert!(!sentry_enabled_for_environment(Some("development")));
        assert!(!sentry_enabled_for_environment(Some("staging")));
        assert!(!sentry_enabled_for_environment(Some("Production")));
        assert!(!sentry_enabled_for_environment(None));
    }

    #[test]
    fn sentry_dotenv_does_not_set_process_configuration() {
        const IN_CHILD: &str = "PIONEER_TEST_SENTRY_DOTENV_CHILD";
        if std::env::var_os(IN_CHILD).is_some() {
            assert!(super::init_sentry(super::SentryTarget::Shared).is_none());
            assert_eq!(
                super::configured_value(super::SENTRY_ENVIRONMENT_ENV, None).as_deref(),
                Some("development")
            );
            assert!(std::env::var_os("DATABASE_URL").is_none());
            return;
        }

        let directory = tempfile::tempdir().unwrap();
        std::fs::write(
            directory.path().join(".env"),
            "PIONEER_SENTRY_ENVIRONMENT=development\nDATABASE_URL=sqlite:legacy.db?mode=rwc\n",
        )
        .unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::sentry_dotenv_does_not_set_process_configuration",
            ])
            .current_dir(directory.path())
            .env(IN_CHILD, "1")
            .env_remove("DATABASE_URL")
            .env_remove(super::SENTRY_ENVIRONMENT_ENV)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "child test failed:\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
    }

    impl<S> Layer<S> for CountingLayer
    where
        S: Subscriber,
    {
        fn on_event(&self, _event: &Event<'_>, _ctx: TracingContext<'_, S>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn database_metrics_filter_does_not_suppress_normal_logs() {
        let events = Arc::new(AtomicUsize::new(0));
        let database_metrics_filter = Targets::new()
            .with_default(LevelFilter::OFF)
            .with_target("sqlx::pool::acquire", LevelFilter::TRACE);
        let log_filter = Targets::new().with_default(LevelFilter::INFO);
        let subscriber = tracing_subscriber::registry()
            .with(
                super::metrics::DatabasePoolAcquireMetricsLayer
                    .with_filter(database_metrics_filter),
            )
            .with(CountingLayer(events.clone()).with_filter(log_filter));

        tracing::subscriber::with_default(subscriber, || {
            tracing::info!(target: "pioneer::test", "normal log event");
        });

        assert_eq!(events.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn database_metrics_attribution_is_consent_gated_and_target_bounded() {
        assert!(!database_metrics_target_enabled(
            "sqlx::pool::acquire",
            false
        ));
        assert!(!database_metrics_target_enabled(
            "pioneer_postgres_pools::pool",
            false
        ));
        assert!(database_metrics_target_enabled("sqlx::pool::acquire", true));
        assert!(!database_metrics_target_enabled(
            "pioneer_postgres_pools::pool",
            true
        ));
        assert!(!database_metrics_target_enabled("pioneer::other", true));
    }

    #[test]
    fn rmcp_transport_worker_failure_classification_preserves_matching_and_neighboring_events() {
        for (case, level, target, message, expected) in [
            (
                "demotes_expected_rmcp_streamable_http_initialize_response_failure",
                &tracing::Level::ERROR,
                "rmcp::transport::worker",
                Some(
                    "worker quit with fatal: unexpected server response: expect initialized, accepted, when process initialize response",
                ),
                true,
            ),
            (
                "demotes_expected_rmcp_streamable_http_auth_rejection",
                &tracing::Level::ERROR,
                "rmcp::transport::worker",
                Some(
                    "worker quit with fatal: Transport channel closed, when UnexpectedServerResponse(\"HTTP 403 Forbidden: forbidden: access denied\\n\")",
                ),
                true,
            ),
            (
                "demotes_expected_rmcp_streamable_http_transport_connect_failure",
                &tracing::Level::ERROR,
                "rmcp::transport::worker",
                Some(
                    "worker quit with fatal: Transport channel closed, when Client(reqwest::Error { kind: Request, url: \"https://mcp.posthog.com/mcp\", source: hyper_util::client::legacy::Error(Connect, Error { code: -9806, message: \"connection closed via error\" }) })",
                ),
                true,
            ),
            (
                "demotes_expected_rmcp_streamable_http_initialized_notification_send_failure",
                &tracing::Level::ERROR,
                "rmcp::transport::worker",
                Some(
                    "worker quit with fatal: Client error: error sending request for url (https://mcp.posthog.com/mcp), when send initialized notification",
                ),
                true,
            ),
            (
                "keeps_rmcp_client_errors_from_other_stages_as_events",
                &tracing::Level::ERROR,
                "rmcp::transport::worker",
                Some(
                    "worker quit with fatal: Client error: error sending request for url (https://mcp.posthog.com/mcp), when call tools/list",
                ),
                false,
            ),
            (
                "keeps_other_rmcp_worker_errors_as_events",
                &tracing::Level::ERROR,
                "rmcp::transport::worker",
                Some("worker quit with fatal: transport channel closed"),
                false,
            ),
            (
                "keeps_same_message_from_other_targets_as_events",
                &tracing::Level::ERROR,
                "pioneer_gateway",
                Some(
                    "worker quit with fatal: unexpected server response: expect initialized, accepted, when process initialize response",
                ),
                false,
            ),
        ] {
            assert_eq!(
                should_demote_rmcp_transport_worker_failure(level, target, message),
                expected,
                "{case}"
            );
        }
    }

    const COMMON_STREAM_TARGET: &str = "rmcp::transport::streamable_http_client";
    const POSTHOG_COMMON_STREAM_FAILURE: &str = "fail to get common stream: Client error: error sending request for url (https://mcp.posthog.com/mcp)";

    #[test]
    fn demotes_only_the_fixed_rmcp_common_stream_request_failure_template() {
        for message in [
            POSTHOG_COMMON_STREAM_FAILURE,
            "fail to get common stream: Client error: error sending request for url (https://mcp.axiom.co/mcp)",
            "fail to get common stream: Client error: error sending request for url (http://localhost:8123/other/path?mode=sse)",
        ] {
            assert!(
                should_demote_rmcp_common_stream_request_failure(
                    &tracing::Level::ERROR,
                    COMMON_STREAM_TARGET,
                    Some(message),
                ),
                "{message}"
            );
        }
    }

    #[test]
    fn keeps_common_stream_request_failure_with_other_metadata() {
        for target in [
            "pioneer_gateway",
            "rmcp::transport::worker",
            "rmcp::transport::streamable_http_client::other",
        ] {
            assert!(!should_demote_rmcp_common_stream_request_failure(
                &tracing::Level::ERROR,
                target,
                Some(POSTHOG_COMMON_STREAM_FAILURE),
            ));
        }
        for level in [
            tracing::Level::WARN,
            tracing::Level::INFO,
            tracing::Level::DEBUG,
            tracing::Level::TRACE,
        ] {
            assert!(!should_demote_rmcp_common_stream_request_failure(
                &level,
                COMMON_STREAM_TARGET,
                Some(POSTHOG_COMMON_STREAM_FAILURE),
            ));
        }
        assert!(!should_demote_rmcp_common_stream_request_failure(
            &tracing::Level::ERROR,
            COMMON_STREAM_TARGET,
            None,
        ));
    }

    #[test]
    fn keeps_other_rmcp_streamable_http_failures_outside_the_new_rule() {
        for message in [
            "fail to send initialized notification: Client error: error sending request for url (https://mcp.posthog.com/mcp)",
            "prefix: fail to get common stream: Client error: error sending request for url (https://mcp.posthog.com/mcp)",
            "fail to get common stream: Client error: error sending request for url (https://mcp.posthog.com/mcp), when call tools/list",
            "fail to get common stream: Client error: error sending request for url (https://mcp.posthog.com/mcp) (diagnostic tail)",
            "fail to get common stream: Client error: error sending request for url (https://mcp.posthog.com/mcp),diagnostic)",
            "fail to get common stream: Client error: error sending request for url ()",
            "fail to get common stream: Client error: error sending request for url (https://mcp.posthog.com/mcp",
            "fail to get common stream: AuthRequired(www-authenticate)",
            "fail to get common stream: InsufficientScope(read)",
            "fail to get common stream: Client error: HTTP status client error (401 Unauthorized) for url (https://mcp.posthog.com/mcp)",
            "fail to get common stream: Client error: HTTP status client error (403 Forbidden) for url (https://mcp.posthog.com/mcp)",
            "fail to get common stream: UnexpectedServerResponse(HTTP 403 Forbidden)",
            "fail to get common stream: unexpected server response: HTTP 401 Unauthorized",
            "fail to get common stream: UnexpectedContentType(text/html)",
            "fail to get common stream: Unexpected content type: Some(\"text/html\")",
            "fail to get common stream: Deserialize error: expected value at line 1 column 1",
            "fail to get common stream: TokioJoinError(task panicked)",
            "fail to get common stream: Tokio join error: task panicked",
            "fail to get common stream: unknown failure",
            "fail to get common stream: Client error: unknown failure",
            "Client error: error sending request for url (https://mcp.posthog.com/mcp), when call tools/list",
            "Client error: error sending request for url (https://mcp.posthog.com/mcp), when call tools/call",
            "streamable HTTP response stream closed before its final response",
            "fail to get common stream: unexpected end of stream",
        ] {
            assert!(
                !should_demote_rmcp_common_stream_request_failure(
                    &tracing::Level::ERROR,
                    COMMON_STREAM_TARGET,
                    Some(message),
                ),
                "{message}"
            );
        }
    }

    #[test]
    fn real_sentry_mapper_retains_common_stream_breadcrumb_and_neighboring_error() {
        // Share the existing consent-test lock without mutating consent or
        // installing a global subscriber/client. The test helper creates a fresh
        // hub and replaces the transport with TestTransport (no network sends).
        let _guard = super::telemetry::tests::TELEMETRY_TEST_LOCK
            .lock()
            .expect("telemetry test lock");
        let events = sentry::test::with_captured_events(|| {
            let subscriber = tracing_subscriber::registry().with(super::sentry_tracing_layer());
            tracing::subscriber::with_default(subscriber, || {
                tracing::error!(target: "rmcp::transport::streamable_http_client",
                    "fail to get common stream: Client error: error sending request for url ({})",
                    "https://mcp.posthog.com/mcp"
                );
                tracing::error!(target: "rmcp::transport::streamable_http_client",
                    "fail to get common stream: unexpected server response: HTTP 401 Unauthorized"
                );
            });
        });

        assert_eq!(
            events.len(),
            1,
            "only the neighboring ERROR is a Sentry event"
        );
        let event = &events[0];
        assert_eq!(event.level, sentry::Level::Error);
        assert_eq!(event.logger.as_deref(), Some(COMMON_STREAM_TARGET));
        assert_eq!(
            event.message.as_deref(),
            Some("fail to get common stream: unexpected server response: HTTP 401 Unauthorized")
        );
        assert_eq!(event.breadcrumbs.len(), 1);
        let breadcrumb = &event.breadcrumbs.values[0];
        assert_eq!(breadcrumb.level, sentry::Level::Error);
        assert_eq!(breadcrumb.category.as_deref(), Some(COMMON_STREAM_TARGET));
        assert_eq!(
            breadcrumb.message.as_deref(),
            Some(POSTHOG_COMMON_STREAM_FAILURE)
        );
    }

    #[test]
    fn tantivy_reader_commit_reload_not_found_classification_preserves_matching_and_neighboring_events()
     {
        for (case, level, target, log_target, message, expected) in [
            (
                "demotes_tantivy_reader_commit_reload_lock_not_found_from_log_target",
                &tracing::Level::ERROR,
                "log",
                Some("tantivy::reader"),
                Some(
                    "Error while loading searcher after commit was detected. LockFailure(IoError(Os { code: 2, kind: NotFound, message: \"No such file or directory\" }), None)",
                ),
                true,
            ),
            (
                "demotes_tantivy_reader_commit_reload_meta_json_missing_from_log_target",
                &tracing::Level::ERROR,
                "log",
                Some("tantivy::reader"),
                Some(
                    "Error while loading searcher after commit was detected. OpenReadError(FileDoesNotExist(\"meta.json\"))",
                ),
                true,
            ),
            (
                "keeps_other_tantivy_reader_commit_reload_errors_as_events",
                &tracing::Level::ERROR,
                "log",
                Some("tantivy::reader"),
                Some(
                    "Error while loading searcher after commit was detected. LockFailure(IoError(Os { code: 13, kind: PermissionDenied, message: \"Permission denied\" }), None)",
                ),
                false,
            ),
            (
                "keeps_other_tantivy_reader_missing_files_as_events",
                &tracing::Level::ERROR,
                "log",
                Some("tantivy::reader"),
                Some(
                    "Error while loading searcher after commit was detected. OpenReadError(FileDoesNotExist(\"segment_1.store\"))",
                ),
                false,
            ),
            (
                "keeps_tantivy_lock_not_found_message_from_other_targets_as_events",
                &tracing::Level::ERROR,
                "pioneer_memory",
                None,
                Some(
                    "Error while loading searcher after commit was detected. LockFailure(IoError(Os { code: 2, kind: NotFound, message: \"No such file or directory\" }), None)",
                ),
                false,
            ),
        ] {
            assert_eq!(
                should_demote_tantivy_reader_commit_reload_not_found(
                    level, target, log_target, message
                ),
                expected,
                "{case}"
            );
        }
    }

    #[test]
    fn gpui_asset_cache_http_not_found_classification_preserves_matching_and_neighboring_events() {
        for (case, level, target, log_target, message, expected) in [
            (
                "demotes_gpui_asset_cache_http_not_found_from_log_target",
                &tracing::Level::ERROR,
                "log",
                Some("gpui::asset_cache"),
                Some(
                    "Failed to load asset: unexpected http status for https://icons.duckduckgo.com/ip3/api.github.com.ico: 404 Not Found, body: PNG",
                ),
                true,
            ),
            (
                "demotes_gpui_asset_cache_generic_http_not_found",
                &tracing::Level::ERROR,
                "gpui::asset_cache",
                None,
                Some(
                    "Failed to load asset: unexpected http status for https://example.com/missing.png: 404 Not Found, body: not found",
                ),
                true,
            ),
            (
                "keeps_gpui_asset_cache_http_server_error_as_event",
                &tracing::Level::ERROR,
                "log",
                Some("gpui::asset_cache"),
                Some(
                    "Failed to load asset: unexpected http status for https://example.com/favicon.ico: 500 Internal Server Error, body: error",
                ),
                false,
            ),
            (
                "keeps_gpui_asset_cache_not_found_from_other_targets_as_event",
                &tracing::Level::ERROR,
                "pioneer_desktop",
                None,
                Some(
                    "Failed to load asset: unexpected http status for https://example.com/favicon.ico: 404 Not Found, body: not found",
                ),
                false,
            ),
        ] {
            assert_eq!(
                should_demote_gpui_asset_cache_http_not_found(level, target, log_target, message),
                expected,
                "{case}"
            );
        }
    }

    #[test]
    fn gpui_closed_window_activation_event_classification_preserves_matching_and_neighboring_events()
     {
        for (case, level, target, log_target, log_file, log_line, message, expected) in [
            (
                "demotes_gpui_closed_window_activation_event_on_windows",
                &tracing::Level::ERROR,
                "log",
                Some(""),
                Some(
                    r"C:\Users\runneradmin\.cargo\registry\src\index.crates.io-1949cf8c6b5b557f\gpui-pre-0.3.5\src\window.rs",
                ),
                Some(1899),
                Some("window not found"),
                true,
            ),
            (
                "keeps_gpui_window_not_found_from_other_callbacks_as_event",
                &tracing::Level::ERROR,
                "log",
                Some(""),
                Some(
                    r"C:\Users\runneradmin\.cargo\registry\src\index.crates.io-1949cf8c6b5b557f\gpui-pre-0.3.5\src\window.rs",
                ),
                Some(1900),
                Some("window not found"),
                false,
            ),
            (
                "keeps_window_not_found_from_application_code_as_event",
                &tracing::Level::ERROR,
                "pioneer_desktop",
                None,
                Some("crates/desktop/src/window.rs"),
                Some(1899),
                Some("window not found"),
                false,
            ),
        ] {
            assert_eq!(
                should_demote_gpui_closed_window_activation_event(
                    level, target, log_target, log_file, log_line, message
                ),
                expected,
                "{case}"
            );
        }
    }

    #[test]
    fn gpui_closed_window_teardown_error_classification_preserves_matching_and_neighboring_events()
    {
        for (case, level, target, log_target, log_file, log_line, message, expected) in [
            (
                "demotes_gpui_closed_window_drag_drop_teardown_error",
                &tracing::Level::ERROR,
                "log",
                Some("gpui_windows::window"),
                Some(
                    r"C:\Users\runneradmin\.cargo\registry\src\index.crates.io-1949cf8c6b5b557f\gpui-pre-windows-0.3.5\src\window.rs",
                ),
                Some(618),
                Some("Invalid window handle (0x80040102)"),
                true,
            ),
            (
                "demotes_gpui_closed_window_destroy_teardown_error",
                &tracing::Level::ERROR,
                "log",
                Some("gpui_windows::window"),
                Some(
                    r"C:\Users\runneradmin\.cargo\registry\src\index.crates.io-1949cf8c6b5b557f\gpui-pre-windows-0.3.5\src\window.rs",
                ),
                Some(619),
                Some("Invalid window handle. (0x80070578)"),
                true,
            ),
            (
                "keeps_gpui_invalid_window_handle_from_other_calls_as_event",
                &tracing::Level::ERROR,
                "log",
                Some("gpui_windows::window"),
                Some(
                    r"C:\Users\runneradmin\.cargo\registry\src\index.crates.io-1949cf8c6b5b557f\gpui-pre-windows-0.3.5\src\window.rs",
                ),
                Some(620),
                Some("Invalid window handle (0x80040102)"),
                false,
            ),
            (
                "keeps_gpui_invalid_window_handle_from_other_versions_as_event",
                &tracing::Level::ERROR,
                "log",
                Some("gpui_windows::window"),
                Some(
                    r"C:\Users\runneradmin\.cargo\registry\src\index.crates.io-1949cf8c6b5b557f\gpui-pre-windows-0.3.6\src\window.rs",
                ),
                Some(618),
                Some("Invalid window handle (0x80040102)"),
                false,
            ),
        ] {
            assert_eq!(
                should_demote_gpui_closed_window_teardown_error(
                    level, target, log_target, log_file, log_line, message
                ),
                expected,
                "{case}"
            );
        }
    }

    #[test]
    fn rathole_client_control_channel_retry_classification_preserves_matching_and_neighboring_events()
     {
        for (case, level, target, log_target, message, expected) in [
            (
                "demotes_rathole_client_control_channel_network_retry",
                &tracing::Level::ERROR,
                "rathole::client",
                None,
                Some(
                    "Failed to run the control channel: Failed to read cmd: Connection reset by peer (os error 54). Retry in 507.880488ms...",
                ),
                true,
            ),
            (
                "demotes_rathole_client_control_channel_network_retry",
                &tracing::Level::ERROR,
                "rathole::client",
                None,
                Some(
                    "Failed to run the control channel: Failed to read cmd: early eof. Retry in 470.57167ms...",
                ),
                true,
            ),
            (
                "demotes_rathole_client_control_channel_network_retry",
                &tracing::Level::ERROR,
                "rathole::client",
                None,
                Some(
                    "Failed to run the control channel: Heartbeat timed out. Retry in 539.863684ms...",
                ),
                true,
            ),
            (
                "keeps_rathole_client_control_channel_auth_failure_as_event",
                &tracing::Level::ERROR,
                "rathole::client",
                None,
                Some(
                    "Failed to run the control channel: Authentication failed: pioneer_gateway: Incorrect token. Retry in 1s...",
                ),
                false,
            ),
            (
                "keeps_single_typed_rathole_rejection_as_event",
                &tracing::Level::ERROR,
                "rathole::client",
                None,
                Some("Remote access control channel rejected"),
                false,
            ),
            (
                "keeps_rathole_client_control_channel_retry_from_other_targets_as_event",
                &tracing::Level::ERROR,
                "pioneer_gateway",
                None,
                Some(
                    "Failed to run the control channel: Failed to read cmd: Connection reset by peer (os error 54). Retry in 507.880488ms...",
                ),
                false,
            ),
        ] {
            assert_eq!(
                should_demote_rathole_client_control_channel_retry(
                    level, target, log_target, message
                ),
                expected,
                "{case}"
            );
        }
    }

    #[test]
    fn preserves_default_event_filtering() {
        assert_eq!(
            sentry_event_filter(&tracing::Level::ERROR),
            SentryEventKind::Error
        );
        assert_eq!(
            sentry_event_filter(&tracing::Level::TRACE),
            SentryEventKind::Ignore
        );
        assert_eq!(
            sentry_event_filter(&tracing::Level::INFO),
            SentryEventKind::Breadcrumb
        );
    }

    #[test]
    fn replaces_repeated_otlp_sdk_export_errors_with_one_owned_outage_event() {
        assert!(should_ignore_otlp_internal_event(
            &tracing::Level::ERROR,
            "opentelemetry_sdk",
            Some("BatchSpanProcessor.ExportError"),
        ));
        assert!(!should_ignore_otlp_internal_event(
            &tracing::Level::ERROR,
            "opentelemetry_sdk",
            Some("TracerProvider.ShutdownError"),
        ));
    }

    #[test]
    fn retains_only_the_detailed_otlp_network_debug_breadcrumb() {
        assert!(should_keep_otlp_network_diagnostic(
            &tracing::Level::DEBUG,
            "opentelemetry-otlp",
            Some("HttpClient.NetworkError"),
        ));
        assert!(should_ignore_otlp_internal_event(
            &tracing::Level::DEBUG,
            "opentelemetry-otlp",
            Some("HttpClient.ExportStarted"),
        ));
    }
}

// Sampling/capture emission is infrequent. Serialize ONLY its SDK recording
// against consent transitions, never poll/query/channel hot paths or FS/tool IO.
pub(crate) fn record_in_epoch<T>(epoch: u64, callback: impl FnOnce() -> T) -> Option<T> {
    let _transition = TELEMETRY_CONSENT_TRANSITION
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    telemetry_sample_allowed(Some(epoch)).then(callback)
}

#[cfg(test)]
mod read_outcome_tests;

// Compile the exact production adapter into this unit-test target so its TLS
// and the private SDK fixture have one identity; no second observability lib.
#[cfg(test)]
extern crate self as pioneer_observability;
#[cfg(test)]
mod db_pool_integration_tests;
#[cfg(test)]
#[path = "../../postgres-pools/src/query_scope.rs"]
mod postgres_query_scope;

// Exercise Gateway's exact private admission owner against this target's SDK fixture.
#[cfg(test)]
#[path = "../../gateway/src/database/query_fingerprint.rs"]
mod query_fingerprint_fixture;

// Same Gateway callback installer and limiter as connection.rs; tests do not
// register the returned pool observer or reproduce the callback's SQL bridge.
#[cfg(test)]
use query_fingerprint_fixture as query_fingerprint;
#[cfg(test)]
#[path = "../../gateway/src/database/query_observer.rs"]
mod gateway_query_observer_fixture;
