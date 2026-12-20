//! Effective-selection factory for independent API and CLI summary attempts.
use crate::cli_runtime::acp_provider::AcpSummaryService;
use anyhow::{Result, ensure};
use async_trait::async_trait;
use pioneer_agent::compaction::NativeSummarizer;
use pioneer_cli_agent_runtime::{
    claude::service::{ClaudeService, ClaudeServiceConfig, ClaudeServiceRequest},
    codex::service::{CodexService, CodexServiceConfig, CodexServiceRequest},
    service::ServiceFailure,
};
use pioneer_compaction::{
    ModelBudget, ModelSelection, Transport,
    runner::FailureKind,
    summary::{CompletionKind, Summarizer, SummaryCompletion, SummaryFailure, SummaryRequest},
};
use pioneer_config::GatewayCliAgentRuntimeKindConfig;
use pioneer_protocol::ProviderFailureClass;
use pioneer_provider::ProviderRegistry;
use std::{sync::Arc, time::Duration};

pub(super) async fn make_summarizer(
    providers: &ProviderRegistry,
    store: &pioneer_crud::CrudStore,
    processor: Option<&crate::message::MessageProcessor>,
    workspace: &str,
    thread: &str,
    selection: ModelSelection,
    cli_working: Option<(&ModelSelection, &ModelBudget)>,
    saved: Option<&pioneer_protocol::NativeContextBudget>,
) -> Result<Arc<dyn Summarizer>> {
    if selection.transport == Transport::Api {
        let provider = providers.get_or_create_for_workspace(workspace, &selection.instance)?;
        let provider = crate::usage_journal::observe(provider, store, workspace, "summary", thread);
        let saved = saved.filter(|_| cli_working.is_none());
        if saved.is_none() {
            super::native_budget::validate_manual_authority(
                provider.as_ref(),
                &selection.model,
                selection.context_window,
                selection.context_authority.as_deref(),
            )?;
        }
        let budget = super::native_budget::effective(
            provider.as_ref(),
            &selection.instance,
            &selection.model,
            saved,
            selection.context_window,
        )
        .await?;
        // effective() already validates any persisted service plan. CLI-owned
        // requests retain their standard service mode and selection identity.
        let plan = if cli_working.is_some() {
            None
        } else if let Some(plan) = saved.and_then(|budget| budget.service_mode.clone()) {
            Some(plan)
        } else {
            Some(
                pioneer_provider::catalog::service::capture_plan(
                    provider.as_ref(),
                    &selection.model,
                    None,
                )
                .await?,
            )
        };
        return Ok(Arc::new(
            NativeSummarizer::new(provider, selection, budget)?.with_service_mode(plan),
        ));
    }

    let processor =
        processor.ok_or_else(|| anyhow::anyhow!("CLI service instance catalog is unavailable"))?;
    let instance = processor
        .load_cli_runtime_instances()?
        .into_iter()
        .find(|instance| instance.id == selection.instance)
        .ok_or_else(|| anyhow::anyhow!("selected CLI service instance is unavailable"))?;
    let proxy = processor
        .prepare_cli_runtime_proxy_url(workspace, &instance.id)
        .await?;
    let opencode_data_home = (selection.transport == Transport::OpenCode)
        .then(|| processor.opencode_managed_data_home(&instance));
    let budget = match cli_working {
        Some((current, budget))
            if current.transport == selection.transport
                && current.instance == selection.instance
                && current.model == selection.model =>
        {
            budget.clone()
        }
        _ => super::native_budget::cli(processor, workspace, &selection).await?,
    };
    make_cli_summarizer(
        budget,
        instance,
        selection,
        crate::cli_runtime::config::proxy_env(proxy.as_deref()),
        Some((store.clone(), workspace.into(), thread.into())),
        opencode_data_home,
    )
}

fn make_cli_summarizer(
    budget: ModelBudget,
    instance: pioneer_config::EffectiveGatewayCliAgentRuntimeInstanceConfig,
    selection: ModelSelection,
    environment: pioneer_cli_agent_runtime::process::SensitiveEnvironment,
    usage_scope: Option<(pioneer_crud::CrudStore, String, String)>,
    opencode_data_home: Option<std::path::PathBuf>,
) -> Result<Arc<dyn Summarizer>> {
    ensure!(
        instance.id == selection.instance,
        "CLI service instance changed after selection"
    );
    ensure!(
        instance.enabled,
        "selected CLI service instance is disabled"
    );
    let kind = match instance.kind {
        GatewayCliAgentRuntimeKindConfig::Codex => Transport::Codex,
        GatewayCliAgentRuntimeKindConfig::Claude => Transport::Claude,
        GatewayCliAgentRuntimeKindConfig::OpenCode => Transport::OpenCode,
        GatewayCliAgentRuntimeKindConfig::Acp => Transport::Acp,
    };
    ensure!(
        kind == selection.transport,
        "selected CLI service instance changed kind"
    );
    let home = crate::cli_runtime::config::service_home(&instance)?;
    // Each adapter owns its own process and cleanup handle. Constructing it
    // starts no process and performs no additional discovery.
    let adapter = || -> Result<CliService> {
        Ok(match kind {
            Transport::Codex => CliService::Codex(CodexService::new(CodexServiceConfig {
                executable: instance.binary_path.clone(),
                home_path: home.clone(),
                environment: environment.clone(),
            })),
            Transport::Claude => CliService::Claude(ClaudeService::new(ClaudeServiceConfig {
                executable: instance.binary_path.clone(),
                config_dir: home.clone(),
                environment: environment.clone(),
            })),
            Transport::OpenCode => CliService::OpenCode(
                crate::cli_runtime::opencode_session::OpenCodeSummaryService::new(
                    instance.clone(),
                    environment.clone(),
                    opencode_data_home.clone().ok_or_else(|| {
                        anyhow::anyhow!("OpenCode V2 summary data home is unavailable")
                    })?,
                ),
            ),
            Transport::Acp => CliService::Acp(AcpSummaryService::new(
                instance.clone(),
                environment.clone(),
            )),
            Transport::Api => unreachable!(),
        })
    };
    let secondary = Box::new(CliSummarizer {
        secondary: None,
        usage_scope: usage_scope.clone(),
        selection: selection.clone(),
        service: adapter()?,
        budget: budget.clone(),
    });
    Ok(Arc::new(CliSummarizer {
        secondary: Some(secondary),
        usage_scope,
        selection,
        service: adapter()?,
        budget,
    }))
}

enum CliService {
    Acp(AcpSummaryService),
    Codex(CodexService),
    Claude(ClaudeService),
    OpenCode(crate::cli_runtime::opencode_session::OpenCodeSummaryService),
}
struct CliSummarizer {
    secondary: Option<Box<CliSummarizer>>,
    usage_scope: Option<(pioneer_crud::CrudStore, String, String)>,
    selection: ModelSelection,
    budget: ModelBudget,
    service: CliService,
}
impl CliSummarizer {
    fn input(&self, request: &SummaryRequest) -> Result<String> {
        ensure!(
            request.selection == self.selection,
            "summary selection changed after admission"
        );
        ensure!(
            request.output_cap > 0 && request.output_cap <= self.budget.summarizer_cap(u64::MAX)?,
            "invalid service output cap"
        );
        request.data_json()
    }
    fn framed_tokens(
        &self,
        request: &SummaryRequest,
        instructions: &str,
        input: &str,
    ) -> Result<u64> {
        #[derive(serde::Serialize)]
        struct Frame<'a> {
            model: &'a str,
            effort: &'a Option<String>,
            instructions: &'a str,
            input: &'a str,
            output_cap: u64,
        }
        Ok(pioneer_compaction::estimator::json_size(&Frame {
            model: &request.selection.model,
            effort: &request.selection.effort,
            instructions,
            input,
            output_cap: request.output_cap,
        })?
        .tokens()
        .saturating_add(32))
    }
}
fn service_diagnostic(error: &anyhow::Error) -> pioneer_compaction::runner::FailureDiagnostic {
    use pioneer_cli_agent_runtime::codex::CodexJsonlRpcClientError;
    use pioneer_cli_agent_runtime::service::ServiceStage;
    use pioneer_compaction::runner::FailureDiagnostic;
    let stage = error
        .downcast_ref::<ServiceStage>()
        .map(|s| s.0)
        .unwrap_or("cli_service");
    // Only known fixed messages may become stored explanations. Unknown errors
    // retain the stage and typed transport classification, never their text.
    let known = error
        .chain()
        .find_map(|cause| match cause.to_string().as_str() {
            "Codex service isolation was not applied" => Some((
                "cli_isolation_rejected",
                "Codex config/read did not confirm the required isolated service profile",
            )),
            "Codex service model changed" => Some((
                "cli_model_changed",
                "Codex opened a different model than requested",
            )),
            "Codex service opened a persistent thread" => Some((
                "cli_thread_persistent",
                "Codex did not confirm an ephemeral service thread",
            )),
            "service input exceeds transport capacity" | "service input exceeds capacity" => {
                Some((
                    "cli_input_capacity",
                    "Service input exceeds transport capacity",
                ))
            }
            "Codex service ended without completion" => Some((
                "cli_completion_missing",
                "Codex transport closed before a completion",
            )),
            "Codex service requested interaction or transport closed" => Some((
                "cli_interaction_requested",
                "Isolated service requested an interaction",
            )),
            "Codex service transport lost alignment" => Some((
                "cli_transport_alignment",
                "Codex transport lost protocol alignment",
            )),
            "codex service deadline exceeded"
            | "Codex service deadline exceeded"
            | "Claude service deadline exceeded" => {
                Some(("cli_deadline", "CLI service exceeded the attempt deadline"))
            }
            "Codex service process failed" => {
                Some(("cli_process_failed", "Codex exec exited unsuccessfully"))
            }
            "invalid Codex service event" | "Codex service emitted events after completion" => {
                Some((
                    "cli_response_invalid",
                    "Codex exec returned an invalid event stream",
                ))
            }
            "Codex service output exceeds capacity" => Some((
                "cli_output_capacity",
                "Codex exec output exceeded the service capacity",
            )),
            "Codex service attempted a working action" => Some((
                "cli_working_action_rejected",
                "Codex exec attempted an action outside the summary service",
            )),
            _ => None,
        });
    let mut diagnostic = if let Some(process) =
        error.downcast_ref::<pioneer_cli_agent_runtime::service::ServiceProcessFailure>()
    {
        FailureDiagnostic::new(
            stage,
            "cli_process_failed",
            &format!(
                "CLI process class={}, exit={:?}, signal={:?}",
                process.class, process.exit_code, process.signal,
            ),
        )
    } else if let Some((code, explanation)) = known {
        FailureDiagnostic::new(stage, code, explanation)
    } else if let Some(failure) = error.downcast_ref::<ServiceFailure>() {
        FailureDiagnostic::new(
            stage,
            "cli_provider_failure",
            &format!("Provider failure class: {:?}", failure.class),
        )
    } else if let Some(rpc) = error.downcast_ref::<CodexJsonlRpcClientError>() {
        let code = match rpc {
            CodexJsonlRpcClientError::Native(_) => "cli_rpc_rejected",
            CodexJsonlRpcClientError::RequestTimeout { .. } => "cli_rpc_timeout",
            CodexJsonlRpcClientError::TransportClosed { .. } => "cli_transport_closed",
            CodexJsonlRpcClientError::Decode { .. } => "cli_response_invalid",
            CodexJsonlRpcClientError::Encode { .. } => "cli_request_invalid",
            _ => "cli_rpc_state_invalid",
        };
        FailureDiagnostic::new(
            stage,
            code,
            "CLI protocol operation failed at the recorded stage",
        )
    } else if let Some(io) = error.downcast_ref::<std::io::Error>() {
        FailureDiagnostic::new(
            stage,
            "cli_io_failure",
            &format!("Operating system failure: {:?}", io.kind()),
        )
    } else {
        FailureDiagnostic::new(
            stage,
            "cli_service_rejected",
            "Unclassified CLI service failure; raw error omitted",
        )
    };
    if let Some(CodexJsonlRpcClientError::Native(rpc)) =
        error.downcast_ref::<CodexJsonlRpcClientError>()
    {
        diagnostic.rpc_code = Some(rpc.code);
    } else if let Some(rpc) = error.downcast_ref::<pioneer_cli_agent_runtime::acp::AcpRpcError>() {
        diagnostic.rpc_code = Some(rpc.code);
    }
    diagnostic
}
// Keep process interruptions distinct from provider rejections. An exec
// failure may wrap a more precise provider class, which takes precedence.
pub(super) const CLI_INTERRUPTED: &str = "summary_cli_interrupted";

fn cli_interrupted(error: &anyhow::Error) -> bool {
    use pioneer_cli_agent_runtime::codex::CodexJsonlRpcClientError;
    use pioneer_cli_agent_runtime::service::ServiceProcessFailure;
    if let Some(process) = error.downcast_ref::<ServiceProcessFailure>() {
        return process.class == "process_exit";
    }
    if error.is::<pioneer_cli_agent_runtime::service::CodexServiceDeadline>()
        || error.is::<pioneer_cli_agent_runtime::service::ClaudeServiceDeadline>()
    {
        return true;
    }
    if let Some(rpc) = error.downcast_ref::<CodexJsonlRpcClientError>() {
        return matches!(
            rpc,
            CodexJsonlRpcClientError::RequestTimeout { .. }
                | CodexJsonlRpcClientError::TransportClosed { .. }
        );
    }
    error.downcast_ref::<std::io::Error>().is_some_and(|io| {
        matches!(
            io.kind(),
            std::io::ErrorKind::BrokenPipe
                | std::io::ErrorKind::ConnectionReset
                | std::io::ErrorKind::ConnectionAborted
                | std::io::ErrorKind::TimedOut
                | std::io::ErrorKind::Interrupted
                | std::io::ErrorKind::UnexpectedEof
        )
    })
}

fn failure(error: anyhow::Error) -> SummaryFailure {
    let typed = error.downcast_ref::<ServiceFailure>();
    let transient = typed.is_some_and(|failure| {
        matches!(
            failure.class,
            ProviderFailureClass::NetworkTransient
                | ProviderFailureClass::RateLimit
                | ProviderFailureClass::Provider5xx
        )
    });
    let overflow = typed.is_some_and(|failure| {
        matches!(
            failure.class,
            ProviderFailureClass::PromptTooLong | ProviderFailureClass::ContextTooLarge
        )
    });
    SummaryFailure {
        diagnostic: Some(service_diagnostic(&error)),
        kind: if overflow {
            FailureKind::InputOverflow
        } else if transient {
            FailureKind::Transient
        } else {
            FailureKind::Permanent
        },
        retry_after_ms: typed.and_then(|failure| failure.retry_after_ms),
        code: if overflow {
            "summary_cli_input_overflow"
        } else if transient {
            "summary_cli_transient"
        } else if typed.is_none_or(|failure| failure.class == ProviderFailureClass::Unknown)
            && cli_interrupted(&error)
        {
            CLI_INTERRUPTED
        } else {
            "summary_cli_rejected"
        },
    }
}
#[async_trait]
impl Summarizer for CliSummarizer {
    fn independent(&self) -> Option<&dyn Summarizer> {
        self.secondary
            .as_deref()
            .map(|lane| lane as &dyn Summarizer)
    }
    fn model_budget(&self) -> ModelBudget {
        self.budget.clone()
    }
    fn input_tokens(&self, request: &SummaryRequest) -> Result<u64> {
        let input = self.input(request)?;
        self.framed_tokens(request, &request.instructions(), &input)
    }
    async fn summarize(
        &self,
        request: SummaryRequest,
    ) -> Result<SummaryCompletion, SummaryFailure> {
        let input = self.input(&request).map_err(failure)?;
        let instructions = request.instructions();
        let input_tokens = self
            .framed_tokens(&request, &instructions, &input)
            .map_err(failure)?;
        if !self.budget.fits(input_tokens, request.output_cap, false) {
            return Err(SummaryFailure {
                diagnostic: None,
                kind: FailureKind::Permanent,
                retry_after_ms: None,
                code: "summary_cli_input_overflow",
            });
        }
        // Runner owns the tighter remaining operation/attempt deadline and drops
        // this call on Stop. The service retains its owner for awaitable cleanup.
        let timeout = Duration::from_millis(pioneer_compaction::ATTEMPT_MILLIS);
        let mut observed = pioneer_provider::TokenUsage {
            provider: Some(
                match self.selection.transport {
                    Transport::Codex => "codex-cli",
                    Transport::OpenCode => "opencode-cli",
                    Transport::Acp => "acp-cli",
                    _ => "claude-cli",
                }
                .into(),
            ),
            model: Some(request.selection.model.clone()),
            api: Some(
                match self.selection.transport {
                    Transport::Codex => "codex_exec_json",
                    Transport::OpenCode => "opencode_http",
                    Transport::Acp => "acp_stdio",
                    _ => "claude_print_json",
                }
                .into(),
            ),
            ..Default::default()
        };
        let call = if let Some((store, workspace, thread)) = &self.usage_scope {
            Some(
                crate::usage_journal::Call::start(store, workspace, "summary", thread, &observed)
                    .await
                    .map_err(failure)?,
            )
        } else {
            None
        };
        let completion = async {
        let (text, input_tokens, output_tokens, raw) = match &self.service {
            CliService::Acp(service) => {
                let result = service
                    .summarize(
                        &request.selection.model,
                        request.selection.effort.as_deref(),
                        &instructions,
                        input,
                        timeout,
                    )
                    .await
                    .map_err(|error| {
                        if let Some(usage) = error.downcast_ref::<pioneer_cli_agent_runtime::service::ObservedServiceUsage>() {
                            apply_cli_usage(&mut observed, &usage.0);
                        }
                        failure(error)
                    })?;
                (
                    result.text,
                    result.usage["input_tokens"].as_u64(),
                    result.usage["output_tokens"].as_u64(),
                    result.usage,
                )
            }
            CliService::OpenCode(service) => service.summarize(request.selection.model, request.selection.effort, &instructions, input, timeout).await.map_err(|error| {
                if let Some(usage)=error.downcast_ref::<pioneer_cli_agent_runtime::service::ObservedServiceUsage>() { apply_cli_usage(&mut observed,&usage.0); }
                failure(error)
            })?,
            CliService::Codex(service) => {
                let result = service
                    .summarize(
                        CodexServiceRequest {
                            model: request.selection.model,
                            effort: request.selection.effort,
                            instructions: instructions.into_owned(),
                            input,
                        },
                        timeout,
                    )
                    .await
                    .map_err(|error| {
                        if let Some(usage)=error.downcast_ref::<pioneer_cli_agent_runtime::service::ObservedServiceUsage>() { apply_cli_usage(&mut observed,&usage.0); }
                        failure(error)
                    })?;
                (result.text, result.input_tokens, result.output_tokens, result.observed_usage)
            }
            CliService::Claude(service) => {
                let result = service
                    .summarize(
                        ClaudeServiceRequest {
                            model: request.selection.model,
                            effort: request.selection.effort,
                            instructions: instructions.into_owned(),
                            input,
                            output_cap: request.output_cap,
                        },
                        timeout,
                    )
                    .await
                    .map_err(|error| {
                        if let Some(usage)=error.downcast_ref::<pioneer_cli_agent_runtime::service::ObservedServiceUsage>() { apply_cli_usage(&mut observed,&usage.0); }
                        failure(error)
                    })?;
                (result.text, result.input_tokens, result.output_tokens, result.observed_usage)
            }
        };
        Ok(finish_cli_summary(&mut observed, text, input_tokens, output_tokens, &raw))
        }.await;
        if let Some(call) = call {
            if call
                .record(
                    if completion.is_ok() {
                        "completed"
                    } else {
                        "failed"
                    },
                    &observed,
                )
                .await
                .is_err()
            {
                tracing::warn!("external summary usage settlement commit unconfirmed");
            }
        }
        completion
    }
    async fn cleanup(&self) -> Result<(), SummaryFailure> {
        let primary = match &self.service {
            CliService::Codex(service) => service.cleanup().await,
            CliService::Claude(service) => service.cleanup().await,
            CliService::OpenCode(service) => service.cleanup().await,
            CliService::Acp(service) => service.cleanup().await,
        }
        .map_err(failure);
        if let Some(other) = &self.secondary {
            let secondary = other.cleanup().await;
            primary.and(secondary)
        } else {
            primary
        }
    }
}

// OpenCode supplies normalized Pioneer totals and the exclusive native
// breakdown together. Keep SummaryCompletion and the journal on that boundary.
pub(crate) fn finish_cli_summary(
    observed: &mut pioneer_provider::TokenUsage,
    text: String,
    input_tokens: Option<u64>,
    output_tokens: Option<u64>,
    raw: &serde_json::Value,
) -> SummaryCompletion {
    apply_cli_usage(observed, raw);
    if !matches!(
        observed.provider.as_deref(),
        Some("opencode-cli" | "claude-cli")
    ) {
        observed.input_tokens = input_tokens;
        observed.output_tokens = output_tokens;
    }
    SummaryCompletion {
        text,
        kind: CompletionKind::Complete,
        input_tokens: observed.input_tokens,
        output_tokens: observed.output_tokens,
    }
}

pub(crate) fn apply_cli_usage(
    observed: &mut pioneer_provider::TokenUsage,
    raw: &serde_json::Value,
) {
    // An error/final envelope may be partial. Enrich the previous observation;
    // missing counters must not erase usage already reported by this attempt.
    let previous = observed;
    let mut snapshot = pioneer_provider::TokenUsage {
        provider: previous.provider.clone(),
        ..Default::default()
    };
    let observed = &mut snapshot;
    let opencode = observed.provider.as_deref() == Some("opencode-cli");
    observed.uncached_input_tokens = if opencode {
        raw["uncached_input_tokens"].as_u64()
    } else {
        raw["input_tokens"].as_u64()
    };
    observed.cache_read_input_tokens = raw["cache_read_input_tokens"]
        .as_u64()
        .or_else(|| raw["cached_input_tokens"].as_u64());
    observed.cache_write_input_tokens = raw["cache_creation_input_tokens"]
        .as_u64()
        .or_else(|| raw["cache_write_input_tokens"].as_u64());
    let claude = observed.provider.as_deref() == Some("claude-cli");
    observed.input_tokens = if claude {
        observed.uncached_input_tokens.and_then(|input| {
            input
                .checked_add(observed.cache_read_input_tokens?)?
                .checked_add(observed.cache_write_input_tokens?)
        })
    } else {
        raw["input_tokens"].as_u64()
    };
    if !claude && !opencode {
        observed.uncached_input_tokens = None;
    }
    observed.output_tokens = raw["output_tokens"].as_u64();
    // Native Codex reasoning is already included in output. Prefer the valid
    // documented name, including zero; retain a valid legacy alias separately.
    // Claude/other profiles do not acquire Codex field semantics.
    let codex_reasoning = (observed.provider.as_deref() == Some("codex-cli"))
        .then(|| raw["reasoning_output_tokens"].as_u64())
        .flatten();
    observed.reasoning_tokens = codex_reasoning.or_else(|| raw["reasoning_tokens"].as_u64());
    observed.semantics = Some(
        if opencode {
            "opencode_v2_exclusive_cache_separate_reasoning"
        } else if claude {
            "exclusive_cache"
        } else {
            "cli_native"
        }
        .into(),
    );
    observed.accounting = Some(
        serde_json::json!({"reported_cost":null,"sdk_estimated_cost":raw["total_cost_usd"].as_f64().filter(|amount|claude && amount.is_finite() && *amount >= 0.).map(|amount|serde_json::json!({"amount":amount,"currency":"USD","provenance":"cli_sdk_price_table_estimate","source":"https://code.claude.com/docs/en/agent-sdk/cost-tracking","scope":"isolated_cli_summary_result","sdk_version":null})),"estimated_cost":null,"price_status":"external_cli_route_not_attested"}),
    );
    if observed.provider.as_deref() == Some("codex-cli") {
        let accounting = observed.accounting.as_mut().unwrap();
        accounting["reasoning_source"] = if codex_reasoning.is_some() {
            serde_json::json!("codex_exec.usage.reasoning_output_tokens")
        } else if observed.reasoning_tokens.is_some() {
            serde_json::json!("codex_exec.usage.reasoning_tokens")
        } else {
            serde_json::Value::Null
        };
        accounting["reasoning_alias_conflict"] =
            match (codex_reasoning, raw["reasoning_tokens"].as_u64()) {
                (Some(native), Some(legacy)) => serde_json::json!(native != legacy),
                _ => serde_json::Value::Null,
            };
    }
    let mut bounded = pioneer_provider::usage::bounded_usage(raw);
    bounded["cli_statistics"] = pioneer_provider::usage::bounded_cli_statistics(raw);
    observed.raw_usage = Some(bounded);
    if let (Some(accounting), Some(prior)) =
        (observed.accounting.as_mut(), previous.accounting.as_ref())
    {
        for key in [
            "sdk_estimated_cost",
            "reasoning_source",
            "reasoning_alias_conflict",
        ] {
            if accounting[key].is_null() && !prior[key].is_null() {
                accounting[key] = prior[key].clone();
            }
        }
    }
    previous.update(&snapshot);
    // TokenUsage.update recomputes exclusive-cache input from the merged
    // native categories (including zero and checked overflow).
}

#[cfg(all(test, unix))]
mod tests {
    #[test]
    fn background_process_retry_never_overrides_an_explicit_provider_or_configuration_error() {
        use pioneer_cli_agent_runtime::service::ServiceProcessFailure;
        let process = |class: &'static str| ServiceProcessFailure {
            exit_code: Some(1),
            signal: None,
            class,
        };
        let interrupted = super::failure(anyhow::Error::new(process("process_exit")));
        assert_eq!(interrupted.code, super::CLI_INTERRUPTED);
        assert_eq!(
            interrupted.kind,
            FailureKind::Permanent,
            "foreground policy stays unchanged"
        );
        for class in [
            "authentication",
            "configuration",
            "unsupported_arguments",
            "invalid_completion",
        ] {
            let failure = super::failure(anyhow::Error::new(process(class)));
            assert_eq!(failure.kind, FailureKind::Permanent);
            assert_ne!(failure.code, super::CLI_INTERRUPTED);
        }
        for class in [
            ProviderFailureClass::AuthOrPermission,
            ProviderFailureClass::InvalidRequest,
            ProviderFailureClass::PromptTooLong,
            ProviderFailureClass::RateLimit,
        ] {
            let failure = super::failure(
                anyhow::Error::new(ServiceFailure {
                    class,
                    retry_after_ms: Some(450_000),
                })
                .context(process("process_exit")),
            );
            assert_ne!(failure.code, super::CLI_INTERRUPTED);
            if class == ProviderFailureClass::RateLimit {
                assert_eq!(failure.kind, FailureKind::Transient);
                assert_eq!(
                    super::super::background_history::cli_retry_delay(0, failure.retry_after_ms),
                    450_000
                );
            }
        }
    }

    #[test]
    fn process_status_survives_missing_completion_in_stored_diagnostic() {
        let error = anyhow::anyhow!("Codex service ended without completion").context(
            pioneer_cli_agent_runtime::service::ServiceProcessFailure {
                exit_code: Some(23),
                signal: None,
                class: "authentication",
            },
        );
        let diagnostic = super::service_diagnostic(&error);
        assert_eq!(diagnostic.code, "cli_process_failed");
        let stored = serde_json::to_string(&diagnostic).unwrap();
        assert!(stored.contains("authentication"));
        assert!(stored.contains("23"));
    }

    #[test]
    fn cli_service_usage_preserves_partial_counters_and_cost_provenance() {
        let mut codex = pioneer_provider::TokenUsage {
            provider: Some("codex-cli".into()),
            ..Default::default()
        };
        super::apply_cli_usage(
            &mut codex,
            &serde_json::json!({"input_tokens":100,"cached_input_tokens":80,"cache_write_input_tokens":4,"output_tokens":10,"reasoning_output_tokens":3}),
        );
        super::apply_cli_usage(&mut codex, &serde_json::json!({"output_tokens":12}));
        assert_eq!(codex.input_tokens, Some(100));
        assert_eq!(codex.cache_write_input_tokens, Some(4));
        assert_eq!(codex.output_tokens, Some(12));
        assert_eq!(codex.reasoning_tokens, Some(3));
        let mut claude = pioneer_provider::TokenUsage {
            provider: Some("claude-cli".into()),
            ..Default::default()
        };
        super::apply_cli_usage(
            &mut claude,
            &serde_json::json!({"input_tokens":1,"cache_read_input_tokens":2,"cache_creation_input_tokens":3,"output_tokens":0,"total_cost_usd":0.1}),
        );
        super::apply_cli_usage(&mut claude, &serde_json::json!({"duration_ms":20}));
        assert_eq!(claude.input_tokens, Some(6));
        assert_eq!(claude.output_tokens, Some(0));
        super::apply_cli_usage(
            &mut claude,
            &serde_json::json!({"cache_read_input_tokens":4}),
        );
        assert_eq!(claude.input_tokens, Some(8));
        let completion = super::finish_cli_summary(
            &mut claude,
            "summary".into(),
            None,
            None,
            &serde_json::json!({"duration_ms":21}),
        );
        assert_eq!(completion.input_tokens, Some(8));
        assert_eq!(completion.output_tokens, Some(0));
        // A new isolated call cannot borrow missing categories from another call.
        let mut partial = pioneer_provider::TokenUsage {
            provider: Some("claude-cli".into()),
            ..Default::default()
        };
        for (fragment, expected) in [
            (serde_json::json!({"input_tokens":1}), None),
            (serde_json::json!({"cache_read_input_tokens":0}), None),
            (
                serde_json::json!({"cache_creation_input_tokens":3}),
                Some(4),
            ),
            (serde_json::json!({"cache_read_input_tokens":4}), Some(8)),
            (serde_json::json!({"input_tokens":u64::MAX}), None),
            (
                serde_json::json!({"input_tokens":0,"cache_creation_input_tokens":0,"cache_read_input_tokens":0}),
                Some(0),
            ),
        ] {
            super::apply_cli_usage(&mut partial, &fragment);
            assert_eq!(partial.input_tokens, expected);
        }
        let accounting = claude.accounting.unwrap();
        assert_eq!(accounting["sdk_estimated_cost"]["amount"], 0.1);
        assert_eq!(
            accounting["sdk_estimated_cost"]["provenance"],
            "cli_sdk_price_table_estimate"
        );
        assert!(accounting["reported_cost"].is_null());
    }

    #[test]
    fn nonzero_terminal_usage_preserves_gateway_failure_contract() {
        use pioneer_cli_agent_runtime::{
            claude::service::ensure_process_outcome, codex::service::decode_exec_outcome,
        };
        let transcript = concat!(
            "{\"type\":\"thread.started\",\"thread_id\":\"SECRET_SESSION\"}\n",
            "{\"type\":\"turn.started\"}\n",
            "{\"type\":\"item.completed\",\"item\":{\"type\":\"agent_message\",\"text\":\"SECRET_SUMMARY\"}}\n",
            "{\"type\":\"turn.completed\",\"usage\":{\"input_tokens\":100,\"output_tokens\":13,\"reasoning_output_tokens\":7}}\n"
        );
        let error = decode_exec_outcome(transcript.as_bytes(), false)
            .err()
            .unwrap();
        let mut observed = pioneer_provider::TokenUsage {
            provider: Some("codex-cli".into()),
            ..Default::default()
        };
        super::apply_cli_usage(
            &mut observed,
            &error
                .downcast_ref::<pioneer_cli_agent_runtime::service::ObservedServiceUsage>()
                .unwrap()
                .0,
        );
        let after = super::failure(error);
        let before = super::failure(anyhow::anyhow!("Codex service process failed"));
        assert_eq!(after.kind, before.kind);
        assert_eq!(after.code, before.code);
        assert_eq!(after.retry_after_ms, before.retry_after_ms);
        let diagnostic = after.diagnostic.unwrap();
        assert_eq!(diagnostic.stage, before.diagnostic.as_ref().unwrap().stage);
        assert_eq!(diagnostic.code, "cli_process_failed");
        assert!(
            !serde_json::to_string(&diagnostic)
                .unwrap()
                .contains("SECRET")
        );
        assert_eq!(observed.output_tokens, Some(13));
        assert_eq!(observed.reasoning_tokens, Some(7));
        let terminal = serde_json::json!({"type":"result","error":{"type":"rate_limit_error","message":"SECRET"},"retry_after_ms":3000,"usage":{"input_tokens":10,"output_tokens":0},"total_cost_usd":0.2});
        let error = ensure_process_outcome(terminal.to_string().as_bytes(), false)
            .err()
            .unwrap();
        let mut observed = pioneer_provider::TokenUsage {
            provider: Some("claude-cli".into()),
            ..Default::default()
        };
        super::apply_cli_usage(
            &mut observed,
            &error
                .downcast_ref::<pioneer_cli_agent_runtime::service::ObservedServiceUsage>()
                .unwrap()
                .0,
        );
        let after = super::failure(error);
        let before = super::failure(
            pioneer_cli_agent_runtime::service::ServiceFailure {
                class: pioneer_protocol::ProviderFailureClass::RateLimit,
                retry_after_ms: Some(3000),
            }
            .into(),
        );
        assert_eq!(after.kind, before.kind);
        assert_eq!(after.code, before.code);
        assert_eq!(after.retry_after_ms, Some(3000));
        assert_eq!(
            after.diagnostic.as_ref().unwrap().stage,
            before.diagnostic.as_ref().unwrap().stage
        );
        assert_eq!(
            after.diagnostic.as_ref().unwrap().code,
            before.diagnostic.as_ref().unwrap().code
        );
        assert!(
            !serde_json::to_string(&after.diagnostic.unwrap())
                .unwrap()
                .contains("SECRET")
        );
        assert_eq!(observed.output_tokens, Some(0));
        assert_eq!(
            observed.accounting.unwrap()["sdk_estimated_cost"]["amount"],
            0.2
        );
    }

    #[test]
    fn cli_sdk_estimate_and_partial_error_counts_are_not_provider_billing() {
        let mut usage = pioneer_provider::TokenUsage {
            provider: Some("claude-cli".into()),
            ..Default::default()
        };
        super::apply_cli_usage(
            &mut usage,
            &serde_json::json!({"input_tokens":10,"cache_read_input_tokens":20,"output_tokens":0,"total_cost_usd":0.02}),
        );
        assert_eq!(usage.input_tokens, None);
        assert_eq!(usage.uncached_input_tokens, Some(10));
        assert_eq!(usage.cache_read_input_tokens, Some(20));
        assert_eq!(usage.cache_write_input_tokens, None);
        assert!(usage.accounting.as_ref().unwrap()["reported_cost"].is_null());
        assert_eq!(
            usage.accounting.as_ref().unwrap()["sdk_estimated_cost"]["provenance"],
            "cli_sdk_price_table_estimate"
        );
    }
    use super::*;
    use pioneer_cli_agent_runtime::process::SensitiveEnvironment;
    use pioneer_compaction::{
        CompactionMode, SourceRef,
        summary::{HEADINGS, SummaryInput, SummaryPart, validate_summary},
    };
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn cli_shrinking_requires_a_confirmed_input_failure() {
        for (class, expected) in [
            (
                ProviderFailureClass::PromptTooLong,
                FailureKind::InputOverflow,
            ),
            (
                ProviderFailureClass::ContextTooLarge,
                FailureKind::InputOverflow,
            ),
            (
                ProviderFailureClass::AuthOrPermission,
                FailureKind::Permanent,
            ),
            (ProviderFailureClass::InvalidRequest, FailureKind::Permanent),
            (ProviderFailureClass::RateLimit, FailureKind::Transient),
        ] {
            let failure = super::failure(anyhow::Error::new(ServiceFailure {
                class,
                retry_after_ms: None,
            }));
            assert_eq!(failure.kind, expected);
        }
        assert_eq!(
            super::failure(anyhow::anyhow!("context too large")).kind,
            FailureKind::Permanent
        );
    }

    #[test]
    fn cli_failure_diagnostic_preserves_stage_and_rpc_code_without_raw_payloads() {
        use pioneer_cli_agent_runtime::codex::{
            CodexJsonlRpcClientError, CodexJsonlRpcNativeError,
        };
        use pioneer_cli_agent_runtime::service::ServiceStage;
        let error =
            anyhow::Error::new(CodexJsonlRpcClientError::Native(CodexJsonlRpcNativeError {
                id: None,
                code: -32602,
                message: "secret request payload /private/path token=credential".into(),
                data: None,
            }))
            .context(ServiceStage("cli_thread_start"));
        let failure = failure(error);
        let diagnostic = failure.diagnostic.unwrap();
        assert_eq!(diagnostic.stage, "cli_thread_start");
        assert_eq!(diagnostic.code, "cli_rpc_rejected");
        assert_eq!(diagnostic.rpc_code, Some(-32602));
        let stored = serde_json::to_string(&diagnostic).unwrap();
        assert!(
            !stored.contains("credential")
                && !stored.contains("private/path")
                && !stored.contains("secret")
        );
        let profile =
            service_diagnostic(&anyhow::anyhow!("Codex service isolation was not applied"));
        assert_eq!(profile.code, "cli_isolation_rejected");
        for (message, code) in [
            ("Codex service process failed", "cli_process_failed"),
            ("invalid Codex service event", "cli_response_invalid"),
            (
                "Codex service output exceeds capacity",
                "cli_output_capacity",
            ),
            (
                "Codex service attempted a working action",
                "cli_working_action_rejected",
            ),
            ("Codex service deadline exceeded", "cli_deadline"),
        ] {
            let diagnostic = service_diagnostic(
                &anyhow::anyhow!(message).context(ServiceStage("cli_exec_decode")),
            );
            assert_eq!(diagnostic.code, code);
            assert_eq!(diagnostic.stage, "cli_exec_decode");
        }
    }

    #[test]
    fn cli_owned_api_summary_retains_legacy_selection_identity() {
        let api: ModelSelection = serde_json::from_value(serde_json::json!({
            "transport":"api", "instance":"fixture", "model":"fixture-model", "effort":"high"
        }))
        .unwrap();
        let legacy_identity = serde_json::to_vec(&api).unwrap();
        let mut settings = pioneer_compaction::CompactionSettings {
            selection: Some(api.clone()),
        };
        settings.selection.as_mut().unwrap().service_mode =
            Some(pioneer_protocol::NativeServiceModeSelection {
                id: "pro".into(),
                authority: "native-scope".into(),
            });
        let mut current = api;
        current.transport = Transport::Codex;
        let mut cli_override = None;
        crate::compaction::isolate_cli_summary_service_modes(
            &mut current,
            &mut settings,
            &mut cli_override,
        );
        let admission = settings.admit(&current, None, 0).unwrap();
        assert_eq!(
            serde_json::to_vec(&admission.selection).unwrap(),
            legacy_identity
        );
        assert!(current.service_mode.is_none());
    }

    #[test]
    fn cli_summary_input_keeps_projected_command_output_once() {
        let selection = ModelSelection {
            service_mode: None,
            context_authority: None,
            context_window: None,
            transport: Transport::Claude,
            instance: "fixture".into(),
            model: "fixture-model".into(),
            effort: None,
        };
        let summarizer = CliSummarizer {
            secondary: None,
            usage_scope: None,
            selection: selection.clone(),
            budget: ModelBudget::new(Some(128_000), None, None),
            service: CliService::Claude(ClaudeService::new(ClaudeServiceConfig {
                executable: "unused-fixture".into(),
                config_dir: "unused-fixture".into(),
                environment: SensitiveEnvironment::new(),
            })),
        };
        let marker = "cli-summary-command-output \"\\\n🌍\u{0}".repeat(32);
        let request = SummaryRequest {
            selection,
            output_cap: 512,
            retry_feedback: None,
            input: SummaryInput {
                mode: CompactionMode::Normal,
                coverage_domain: pioneer_compaction::CoverageDomain::OwnContribution,
                previous_summary: String::new(),
                compact_units: vec![SummaryPart {
                    sources: vec![SourceRef {
                        scope: "item:turn".into(),
                        id: "command".into(),
                        version: "item-revision:1".into(),
                    }],
                    unit: 0,
                    part: 0,
                    last_part: true,
                    text: marker.clone(),
                }],
                reference_only: vec![],
                target_tokens: 512,
            },
        };
        let input = summarizer.input(&request).unwrap();
        let decoded: SummaryInput = serde_json::from_str(&input).unwrap();
        assert_eq!(decoded.compact_units.len(), 1);
        assert_eq!(decoded.compact_units[0].text, marker);
        let actual = summarizer.input_tokens(&request).unwrap();
        let mut fixed = request.clone();
        fixed.input.compact_units.clear();
        let sizing = super::super::PortionSizing::new(summarizer.input_tokens(&fixed).unwrap());
        let estimate = sizing
            .with(super::super::summary_component_units(&request.input.compact_units[0]).unwrap());
        assert!(actual <= estimate && estimate <= actual + 1);
    }

    #[tokio::test]
    async fn selected_cli_factory_passes_summary_contract_to_owned_print_adapter() {
        crate::compaction::load_test_catalog();
        let fixture = tempfile::tempdir().unwrap();
        let executable = fixture.path().join("mock-claude");
        let script = r#"#!/usr/bin/env python3
import json, os, pathlib, sys
if sys.argv[1:] == ['--version']:
    print('2.1.79 (Claude Code)'); sys.exit(0)
args = sys.argv[1:]
assert '--no-session-persistence' in args
assert args[args.index('--model')+1] == 'claude-sonnet-4-6'
assert args[args.index('--effort')+1] == 'high'
assert args[args.index('--tools')+1] == ''
instructions = args[args.index('--system-prompt')+1]
assert '## Goal and constraints' in instructions
request = json.load(sys.stdin)
assert request['previous_summary'] == 'previous Pioneer checkpoint'
assert request['compact_units'] == []
assert request['reference_only'] == []
assert request['target_tokens'] == 1024
pathlib.Path(os.environ['CLAUDE_CONFIG_DIR'], 'called').write_text('called')
headings = ['Goal and constraints','Decisions and rationale','Completed work and results','Failed attempts and unknowns','Current work and next step','Source references']
text = '\n\n'.join('## '+h+'\nfixture body' for h in headings)
assert '--verbose' in args
print(json.dumps([{'type':'system','subtype':'init','model':'claude-sonnet-4-6'}, {'type':'result','subtype':'success','is_error':False,'stop_reason':'end_turn','result':text,'modelUsage':{'claude-sonnet-4-6':{}},'usage':{'input_tokens':32,'output_tokens':100}}]))
"#;
        std::fs::write(&executable, script).unwrap();
        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
        let instance = pioneer_config::EffectiveGatewayCliAgentRuntimeInstanceConfig {
            id: "selected-cli".into(),
            kind: GatewayCliAgentRuntimeKindConfig::Claude,
            display_name: "fixture".into(),
            enabled: true,
            binary_path: executable.to_string_lossy().into_owned(),
            home_path: fixture.path().to_string_lossy().into_owned(),
            shadow_home_path: None,
            custom_models: vec![],
            app_server_args: vec![],
            startup_probe_timeout_ms: 1000,
            request_timeout_ms: 1000,
            idle_session_ttl_secs: 60,
            event_channel_capacity: 32,
            stderr_ring_lines: 32,
            debug_native_events: false,
        };
        let selection = ModelSelection {
            service_mode: None,
            context_authority: None,
            context_window: None,
            transport: Transport::Claude,
            instance: "selected-cli".into(),
            model: "claude-sonnet-4-6".into(),
            effort: Some("high".into()),
        };
        let summarizer = make_cli_summarizer(
            ModelBudget::new(None, None, None),
            instance.clone(),
            selection.clone(),
            SensitiveEnvironment::new(),
            None,
            None,
        )
        .unwrap();
        let request = SummaryRequest {
            selection: selection.clone(),
            output_cap: 1024,
            retry_feedback: None,
            input: SummaryInput {
                mode: CompactionMode::Normal,
                coverage_domain: pioneer_compaction::CoverageDomain::OwnContribution,
                previous_summary: "previous Pioneer checkpoint".into(),
                compact_units: vec![],
                reference_only: vec![],
                target_tokens: 1024,
            },
        };
        assert!(summarizer.input_tokens(&request).unwrap() > 0);
        let result = summarizer.summarize(request.clone()).await.unwrap();
        assert!(
            validate_summary(&result, 1024)
                .unwrap()
                .contains(HEADINGS[5])
        );
        summarizer.cleanup().await.unwrap();
        assert!(fixture.path().join("called").exists());
        std::fs::remove_file(fixture.path().join("called")).unwrap();
        let mut changed = request;
        changed.selection.effort = Some("low".into());
        assert!(summarizer.summarize(changed).await.is_err());
        assert!(
            !fixture.path().join("called").exists(),
            "changed admitted selection must not launch a process"
        );
        let mut wrong = selection;
        wrong.transport = Transport::Codex;
        assert!(
            make_cli_summarizer(
                ModelBudget::new(None, None, None),
                instance,
                wrong,
                SensitiveEnvironment::new(),
                None,
                None
            )
            .is_err()
        );
    }
}
